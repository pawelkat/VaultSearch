//! The hub: an embedded Zenoh router (or client in standby mode) plus the
//! note storage that answers catch-up queries, and (optionally) the one-way
//! Drive backup.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, Mutex};
use tokio::task::JoinHandle;
use zenoh::key_expr::KeyExpr;
use zenoh::Session;

use crate::ack::{self, AckReceipt, AckStore, TransferAck};
use crate::blob::{self, BlobServer, TransferOpts, ZenohSource};
use crate::event::{now_ms, NoteEvent};
use crate::history::{History, HistoryEntry, HistoryReply};
use crate::key;
use crate::net::{self, AccessReply, AccessStatus, BoxError, IndexReply};
use crate::policy::{self, HubAudiences, Policy};
use crate::presence;
use crate::standby::{
    self, HubRole, PromotionRefusal, ReplicaMarker, ReplicaMeta, ReplicaServer, StandbyOpts,
    StandbyState,
};
use crate::store::HubStore;
use crate::vault::is_synced_path;

pub use crate::standby::{HubRole as Role, StandbyOpts as StandbyConfig};

#[derive(Debug, Clone)]
pub struct HubOpts {
    pub data_dir: PathBuf,
    pub listen: Vec<String>,
    /// Other routers to link to (e.g. a later Note 4 replica).
    pub connect: Vec<String>,
    pub name: String,
    /// Fixed hub role: `Primary` (default) or `Standby`.
    pub role: HubRole,
    /// Standby replication, failover, and reconciliation timers.
    pub standby: StandbyOpts,
    /// vault-rclone config for the Drive backup; `None` = no backup.
    pub backup_config: Option<PathBuf>,
    pub backup_interval: Duration,
    pub backup_dry_run: bool,
    /// Inline limit / chunk size for the blob store and pulls.
    pub transfer: TransferOpts,
    /// Start the callback bridge from this host's doorbell config
    /// (`VAULT_DOORBELL_BRIDGE`). The binary sets `true`. Tests set `false`
    /// so the host's config cannot leak into them.
    pub host_doorbell: bool,
    /// Optional Ontology/ directory for security policy. When `None`, the hub
    /// loads `Ontology/instances/*.ttl` from its own store and reloads on updates.
    pub policy_dir: Option<PathBuf>,
}

/// Active serving handles for a hub: catch-up queryables, `src=hub` blob
/// server, and the `vault/hub/presence` liveliness token.
///
/// Dropping `HubServing` aborts all query tasks and undeclares every queryable
/// and the liveliness token immediately.
pub(crate) struct HubServing {
    _hub_alive: Option<zenoh::liveliness::LivelinessToken>,
    _blob_server: BlobServer,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for HubServing {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
    }
}

impl HubServing {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn start(
        session: &Session,
        name: String,
        hub_build: String,
        store: Arc<Mutex<HubStore>>,
        history: Arc<History>,
        audiences: Arc<Mutex<HubAudiences>>,
        acks: Arc<Mutex<AckStore>>,
        registry: Arc<Mutex<presence::Registry>>,
    ) -> Result<Self, BoxError> {
        let notes_q = session
            .declare_queryable(key::NOTES_WILDCARD)
            .complete(true)
            .await?;
        let index_q = session
            .declare_queryable(key::INDEX_KEY)
            .complete(true)
            .await?;
        let history_q = session
            .declare_queryable(key::HISTORY_WILDCARD)
            .complete(true)
            .await?;
        let access_q = session
            .declare_queryable(key::ACCESS_WILDCARD)
            .complete(true)
            .await?;
        let presence_q = session
            .declare_queryable(presence::HUB_PRESENCE_KEY)
            .complete(true)
            .await?;

        // Chunk queries are answered on their own task (never behind the store
        // lock or a slow note query) and only when asked as `src=hub`/`any`.
        let blob_server = {
            let blobs = store.lock().await.blobs().clone();
            let names = store.clone();
            let auth_store = store.clone();
            let auth_aud = audiences.clone();
            blob::serve_with_auth(
                session,
                blob::Role::Hub,
                move |sha, i, cs| blobs.read_chunk_sized(sha, i, cs).ok().flatten(),
                move |sha| {
                    let names = names.clone();
                    async move {
                        let s = names.lock().await;
                        let p = s
                            .stamps()
                            .find(|st| st.sha256 == sha)
                            .map(|st| st.path.clone());
                        p
                    }
                },
                move |requester, sha| {
                    let auth_store = auth_store.clone();
                    let auth_aud = auth_aud.clone();
                    async move {
                        let s = auth_store.lock().await;
                        let paths: Vec<String> = s
                            .stamps()
                            .filter(|st| !st.deleted && st.sha256 == sha)
                            .map(|st| st.path.clone())
                            .collect();
                        let aud = auth_aud.lock().await;
                        paths.iter().any(|p| aud.is_allowed(&requester, p))
                    }
                },
            )
            .await?
        };

        let mut tasks = Vec::with_capacity(5);

        // 1. vault/notes/**
        {
            let store = store.clone();
            let audiences = audiences.clone();
            tasks.push(tokio::spawn(async move {
                while let Ok(query) = notes_q.recv_async().await {
                    let qk = query.key_expr().clone();
                    let req = net::requester(&query);
                    tracing::debug!("note query {} from {req}", qk.as_str());
                    let replies: Vec<(String, Vec<u8>)> = {
                        let s = store.lock().await;
                        let aud = audiences.lock().await;
                        let mut v = Vec::new();
                        if let Ok(p) = key::key_to_path(qk.as_str()) {
                            if aud.is_allowed(&req, &p) {
                                if let Ok(Some(ev)) = s.get(&p) {
                                    v.push((qk.as_str().to_string(), ev.encode()));
                                }
                            }
                        } else {
                            let paths: Vec<String> = s.stamps().map(|st| st.path.clone()).collect();
                            for p in paths {
                                if !aud.is_allowed(&req, &p) {
                                    continue;
                                }
                                let Ok(k) = key::path_to_key(&p) else {
                                    continue;
                                };
                                let Ok(ke) = KeyExpr::try_from(k.clone()) else {
                                    continue;
                                };
                                if ke.intersects(&qk) {
                                    if let Ok(Some(ev)) = s.get(&p) {
                                        v.push((k, ev.encode()));
                                    }
                                }
                            }
                        }
                        v
                    };
                    for (k, b) in replies {
                        if let Err(e) = query.reply(k, b).await {
                            tracing::warn!("reply failed: {e}");
                        }
                    }
                }
            }));
        }

        // 2. vault/hub/index
        {
            let name = name.clone();
            let store = store.clone();
            let audiences = audiences.clone();
            tasks.push(tokio::spawn(async move {
                while let Ok(query) = index_q.recv_async().await {
                    let req = net::requester(&query);
                    let body = {
                        let s = store.lock().await;
                        let aud = audiences.lock().await;
                        IndexReply {
                            format: 1,
                            hub: name.clone(),
                            stamps: s
                                .stamps()
                                .filter(|st| aud.is_allowed(&req, &st.path))
                                .cloned()
                                .collect(),
                        }
                    };
                    tracing::info!("catch-up from {req}: {} listed", body.stamps.len());
                    if let Ok(bytes) = serde_json::to_vec(&body) {
                        if let Err(e) = query.reply(key::INDEX_KEY, bytes).await {
                            tracing::warn!("index reply failed: {e}");
                        }
                    }
                }
            }));
        }

        // 3. vault/hub/history/**
        {
            let name = name.clone();
            let store = store.clone();
            let history = history.clone();
            let audiences = audiences.clone();
            let acks = acks.clone();
            tasks.push(tokio::spawn(async move {
                while let Ok(query) = history_q.recv_async().await {
                    let qk = query.key_expr().as_str().to_string();
                    let req = net::requester(&query);
                    tracing::debug!("history query {qk} from {req}");
                    let limit: usize = query
                        .parameters()
                        .get("limit")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(50);
                    match key::history_key_to_path(&qk) {
                        Ok(path) => {
                            let allowed = audiences.lock().await.is_allowed(&req, &path);
                            if !allowed {
                                tracing::debug!("history query {qk} denied for {req}");
                                continue;
                            }
                            let entries = match history.query(&path, limit) {
                                Ok(e) => e,
                                Err(e) => {
                                    tracing::warn!("history read failed: {e}");
                                    Vec::new()
                                }
                            };
                            let current_sha = {
                                let s = store.lock().await;
                                s.stamp(&path).and_then(|st| {
                                    if st.deleted {
                                        None
                                    } else {
                                        Some(st.sha256.clone())
                                    }
                                })
                            };
                            let ack_list = match current_sha {
                                Some(sha) => {
                                    let raw = acks.lock().await.confirmed(&sha);
                                    let aud = audiences.lock().await;
                                    raw.into_iter()
                                        .filter(|r| aud.is_allowed(&r.device, &path))
                                        .collect()
                                }
                                None => Vec::new(),
                            };
                            let body = HistoryReply {
                                format: 1,
                                hub: name.clone(),
                                path,
                                entries,
                                acks: ack_list,
                            };
                            if let Ok(bytes) = serde_json::to_vec(&body) {
                                if let Err(e) = query.reply(qk.as_str(), bytes).await {
                                    tracing::warn!("history reply failed: {e}");
                                }
                            }
                        }
                        Err(e) => tracing::debug!("history query on {qk} ignored: {e}"),
                    }
                }
            }));
        }

        // 4. vault/hub/access/**
        {
            let store = store.clone();
            let history = history.clone();
            let audiences = audiences.clone();
            tasks.push(tokio::spawn(async move {
                while let Ok(query) = access_q.recv_async().await {
                    let qk = query.key_expr().as_str().to_string();
                    let req = net::requester(&query);
                    let claimed_sha = query.parameters().get("sha").unwrap_or("").to_string();
                    match key::access_key_to_path(&qk) {
                        Ok(path) => {
                            let access = {
                                let s = store.lock().await;
                                let aud = audiences.lock().await;
                                let live_and_denied = s
                                    .stamp(&path)
                                    .is_some_and(|st| !st.deleted && !aud.is_allowed(&req, &path));
                                if live_and_denied {
                                    let hide = aud.hide_paths(&path);
                                    if !hide {
                                        AccessStatus::Revoked
                                    } else if !claimed_sha.is_empty() {
                                        let had_prior = history
                                            .query(&path, 500)
                                            .map(|entries| {
                                                entries.iter().any(|e| {
                                                    e.sha256 == claimed_sha
                                                        || e.prev_sha256.as_deref()
                                                            == Some(claimed_sha.as_str())
                                                })
                                            })
                                            .unwrap_or(false);
                                        if had_prior {
                                            AccessStatus::Revoked
                                        } else {
                                            AccessStatus::Absent
                                        }
                                    } else {
                                        AccessStatus::Absent
                                    }
                                } else {
                                    AccessStatus::Absent
                                }
                            };
                            let body = AccessReply { format: 1, access };
                            if let Ok(bytes) = serde_json::to_vec(&body) {
                                if let Err(e) = query.reply(qk.as_str(), bytes).await {
                                    tracing::warn!("access reply failed: {e}");
                                }
                            }
                        }
                        Err(e) => tracing::debug!("access query on {qk} ignored: {e}"),
                    }
                }
            }));
        }

        // 5. vault/hub/presence queryable
        {
            let name = name.clone();
            let hub_build = hub_build.clone();
            let registry = registry.clone();
            tasks.push(tokio::spawn(async move {
                while let Ok(query) = presence_q.recv_async().await {
                    tracing::debug!("presence query from {}", net::requester(&query));
                    let now = now_ms();
                    let peers = registry.lock().await.snapshot(now);
                    let body = presence::PresenceReply {
                        hub: name.clone(),
                        hub_build: hub_build.clone(),
                        now_ms: now,
                        peers,
                    };
                    if let Ok(bytes) = serde_json::to_vec(&body) {
                        if let Err(e) = query.reply(presence::HUB_PRESENCE_KEY, bytes).await {
                            tracing::warn!("presence reply failed: {e}");
                        }
                    }
                }
            }));
        }

        // Declare the hub liveliness token LAST so agents that trigger catch-up
        // when it appears always find the queryables already registered.
        let hub_alive = match session
            .liveliness()
            .declare_token(presence::HUB_PRESENCE_KEY)
            .await
        {
            Ok(tok) => Some(tok),
            Err(e) => {
                tracing::warn!("hub liveliness token not declared: {e}");
                None
            }
        };

        Ok(HubServing {
            _hub_alive: hub_alive,
            _blob_server: blob_server,
            tasks,
        })
    }
}

/// Store `ev` (if it wins) and log it. Returns `true` if stored.
async fn ingest(
    store: &Mutex<HubStore>,
    history: &History,
    audiences: &Mutex<HubAudiences>,
    meta: &Mutex<ReplicaMeta>,
    policy_dir: Option<&PathBuf>,
    ev: &NoteEvent,
) -> bool {
    let (stored, replaced, inline_max, pol_status) = {
        let mut st = store.lock().await;
        if crate::secret_sync::is_secret_path(&ev.stamp.path) {
            let allowed = {
                let aud = audiences.lock().await;
                crate::secret_sync::allow(
                    &ev.stamp.path,
                    aud.policy.check_stored_secret(ev, &st),
                    "hub",
                )
            };
            if !allowed {
                return false;
            }
        }
        let replaced = st.stamp(&ev.stamp.path).cloned();
        let res = st.offer(ev);
        let mut pol_status: Option<(bool, usize)> = None;
        if matches!(res, Ok(true)) {
            let mut aud = audiences.lock().await;
            if policy_dir.is_none() && policy::is_policy_path(&ev.stamp.path) {
                match Policy::load_from_store_strict(&st) {
                    Ok(Some((pol, count))) => {
                        aud.policy = pol;
                        aud.rebuild_from_store(&st);
                        pol_status = Some((true, count));
                        tracing::info!("hub policy reloaded after {}", ev.stamp.path);
                    }
                    Ok(None) => {
                        pol_status = Some((false, 0));
                        aud.on_stored(ev, &st);
                    }
                    Err(e) => {
                        tracing::warn!("hub policy reload after {} failed: {e}", ev.stamp.path);
                        pol_status = Some((false, 0));
                        aud.on_stored(ev, &st);
                    }
                }
            } else {
                aud.on_stored(ev, &st);
            }
        }
        (res, replaced, st.inline_max(), pol_status)
    };
    match stored {
        Ok(true) => {
            {
                let mut m = meta.lock().await;
                if let Some((loaded, count)) = pol_status {
                    m.policy_loaded = loaded;
                    m.policy_files = count;
                }
                m.record_failover_path(&ev.stamp.path);
            }
            tracing::info!("{}", stored_line(ev));
            if ev
                .content
                .as_ref()
                .is_some_and(|c| c.len() as u64 > inline_max)
            {
                tracing::info!(
                    "{}: {} B arrived inline (older sender); kept as a blob, served in chunks",
                    ev.stamp.path,
                    ev.size()
                );
            }
            if let Some(c) = &ev.conflict {
                if c.kept_smaller() {
                    tracing::warn!(
                        "conflict on {}: kept the smaller side ({} B {} from {}) at the live path, saved the larger ({} B {} from {}) as {}",
                        c.of, c.winner_size, short(&c.winner_sha256), c.winner_origin,
                        c.loser_size, short(&c.loser_sha256), c.loser_origin, ev.stamp.path
                    );
                }
            }
            let entry = HistoryEntry::new(ev, replaced.as_ref(), now_ms());
            if let Err(e) = history.append(&entry) {
                tracing::warn!("history append for {} failed: {e}", ev.stamp.path);
            }
            true
        }
        Ok(false) => {
            tracing::debug!("kept newer state for {}", ev.stamp.path);
            false
        }
        Err(e) => {
            tracing::error!("store {} failed: {e}", ev.stamp.path);
            false
        }
    }
}

/// Run the hub until `shutdown` flips (or forever).
pub async fn run(
    opts: HubOpts,
    mut shutdown: Option<tokio::sync::watch::Receiver<bool>>,
) -> Result<(), BoxError> {
    if opts.listen.is_empty() && opts.connect.is_empty() {
        return Err("hub needs at least one --listen or --connect endpoint".into());
    }

    let store = Arc::new(Mutex::new(HubStore::open_with(
        &opts.data_dir,
        opts.transfer.inline_max,
        opts.transfer.chunk_size,
    )?));
    {
        let s = store.lock().await;
        tracing::info!(
            "hub {} ({}): {} notes stored ({} live) under {}",
            opts.name,
            opts.role,
            s.len(),
            s.live_count(),
            opts.data_dir.join("store").display()
        );
    }

    let (audiences, initial_policy_loaded, initial_policy_files) = {
        let s = store.lock().await;
        let strict_res = match &opts.policy_dir {
            Some(dir) => Policy::load_from_dir_strict(dir),
            None => Policy::load_from_store_strict(&s),
        };
        let (pol, loaded, count) = match strict_res {
            Ok(Some((pol, count))) => (pol, true, count),
            Ok(None) => (Policy::allow_all(), false, 0),
            Err(e) => {
                tracing::warn!("hub policy load failed: {e}; using allow-all");
                (Policy::allow_all(), false, 0)
            }
        };
        let mut aud = HubAudiences::new(pol);
        aud.rebuild_from_store(&s);
        (Arc::new(Mutex::new(aud)), loaded, count)
    };

    let initial_state = match opts.role {
        HubRole::Primary => "reconciling",
        HubRole::Standby => StandbyState::Bootstrap.as_str(),
    };
    let meta = Arc::new(Mutex::new({
        let mut m = ReplicaMeta::new(opts.role, initial_state, false);
        m.policy_loaded = initial_policy_loaded;
        m.policy_files = initial_policy_files;
        m
    }));

    let history = Arc::new(History::open(&opts.data_dir));
    tracing::info!(
        "hub {}: provenance history in {}",
        opts.name,
        history.file().display()
    );
    let acks = Arc::new(Mutex::new(AckStore::open(&opts.data_dir)?));
    let ack_file = acks.lock().await.file().to_path_buf();
    tracing::info!("hub {}: transfer acks in {}", opts.name, ack_file.display());

    let session_cfg = if opts.listen.is_empty() {
        net::client_config(&opts.connect)?
    } else {
        net::router_config(&opts.listen, &opts.connect)?
    };
    let session = zenoh::open(session_cfg).await?;
    if opts.listen.is_empty() {
        tracing::info!(
            "hub client {} ({}) connecting to {:?}",
            session.zid(),
            opts.role,
            opts.connect
        );
    } else {
        tracing::info!(
            "hub router {} ({}) listening on {:?}",
            session.zid(),
            opts.role,
            opts.listen
        );
    }

    {
        let session = session.clone();
        let connect = opts.connect.clone();
        tokio::spawn(async move {
            log_link_events(session, connect).await;
        });
    }

    // Unfiltered hub-to-hub replication endpoints (active in every state on
    // both primary and standby).
    let _replica_server = ReplicaServer::start(
        &session,
        opts.name.clone(),
        store.clone(),
        audiences.clone(),
        history.clone(),
        acks.clone(),
        meta.clone(),
    )
    .await?;

    let sub = session.declare_subscriber(key::NOTES_WILDCARD).await?;
    let presence_sub = session
        .liveliness()
        .declare_subscriber(presence::PRESENCE_WILDCARD)
        .history(true)
        .await?;
    let ack_sub = session.declare_subscriber(ack::ACK_WILDCARD).await?;
    let registry = Arc::new(Mutex::new(presence::Registry::default()));
    let (info_tx, mut info_rx) = mpsc::unbounded_channel::<presence::PresenceInfo>();
    let mut online_tick = tokio::time::interval_at(
        tokio::time::Instant::now() + ONLINE_LOG_EVERY,
        ONLINE_LOG_EVERY,
    );
    let hub_build = format!("vault-events {}", net::build_version());
    tracing::info!("hub {} build {hub_build}", opts.name);

    // Sync status on vault/caps/<name>-hub (HubSyncStatus, caps v3).
    let _hub_caps =
        match crate::sync_status::serve_hub(&session, &opts.name, hub_build.clone(), store.clone())
            .await
        {
            Ok(guard) => guard,
            Err(e) => {
                tracing::warn!("hub caps queryable not declared: {e}");
                None
            }
        };

    let partial_dir = opts.data_dir.join("partial");

    // Phase 3: Primary reconciles from any reachable standby BEFORE declaring
    // vault/hub/primary, hub queryables, or vault/hub/presence.
    let mut standby_reconciled = false;
    let (_primary_token, mut serving): (
        Option<zenoh::liveliness::LivelinessToken>,
        Option<HubServing>,
    ) = if opts.role == HubRole::Primary {
        let mut had_active_standby = false;
        if !opts.connect.is_empty() && !opts.standby.reconcile_wait.is_zero() {
            // Wait briefly for outbound router link(s) to establish before probing.
            let link_deadline =
                Instant::now() + opts.standby.reconcile_wait.min(Duration::from_secs(5));
            while net::router_count(&session).await == 0 && Instant::now() < link_deadline {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }

        let probe_timeout = if opts.connect.is_empty() {
            opts.standby.query_timeout.min(Duration::from_millis(250))
        } else {
            opts.standby.query_timeout
        };
        let deadline = Instant::now() + opts.standby.reconcile_wait;
        loop {
            match standby::reconcile_primary_from_standbys(
                &session,
                &opts.name,
                &store,
                &history,
                &audiences,
                &acks,
                opts.policy_dir.as_ref(),
                &partial_dir,
                &opts.transfer,
                probe_timeout,
            )
            .await
            {
                Ok((true, active, _stored, failed)) => {
                    had_active_standby = active;
                    standby_reconciled = failed == 0;
                    tracing::info!(
                        "primary {}: startup standby reconciliation finished (standbyReconciled={standby_reconciled}, active_standby={active})",
                        opts.name
                    );
                    break;
                }
                Ok((false, _, _, _)) => {
                    // Only keep waiting if an Active standby presence token is live
                    // on the network and we still have budget.
                    let presence_live = !opts.connect.is_empty()
                        && Instant::now() < deadline
                        && standby::hub_presence_token_live(&session, Duration::from_millis(400))
                            .await;
                    if presence_live {
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        continue;
                    }
                    if !opts.connect.is_empty() {
                        tracing::warn!(
                            "primary {}: standby not reconciled (no standby answered); will reconcile when standby appears",
                            opts.name
                        );
                    }
                    break;
                }
                Err(e) => {
                    tracing::warn!("primary {}: startup reconcile error: {e}", opts.name);
                    break;
                }
            }
        }

        // Declare vault/hub/primary so an Active standby transitions to Demoting.
        let primary_tok = match session
            .liveliness()
            .declare_token(presence::HUB_PRIMARY_KEY)
            .await
        {
            Ok(tok) => Some(tok),
            Err(e) => {
                tracing::warn!("primary liveliness token not declared: {e}");
                None
            }
        };

        // Wait for an Active standby to undeclare its vault/hub/presence token,
        // then run one final delta reconcile so zero writes are lost during demote.
        if had_active_standby
            || (!opts.connect.is_empty()
                && standby::hub_presence_token_live(&session, Duration::from_millis(300)).await)
        {
            let demote_deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < demote_deadline
                && standby::hub_presence_token_live(&session, Duration::from_millis(250)).await
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let _ = standby::reconcile_primary_from_standbys(
                &session,
                &opts.name,
                &store,
                &history,
                &audiences,
                &acks,
                opts.policy_dir.as_ref(),
                &partial_dir,
                &opts.transfer,
                probe_timeout,
            )
            .await;
        }

        let srv = HubServing::start(
            &session,
            opts.name.clone(),
            hub_build.clone(),
            store.clone(),
            history.clone(),
            audiences.clone(),
            acks.clone(),
            registry.clone(),
        )
        .await?;
        {
            let mut m = meta.lock().await;
            m.state = "serving".to_string();
            m.serving = true;
        }
        (primary_tok, Some(srv))
    } else {
        (None, None)
    };

    // Standby watches both vault/hub/primary and vault/hub/presence tokens.
    let primary_sub = if opts.role == HubRole::Standby {
        Some(
            session
                .liveliness()
                .declare_subscriber(presence::HUB_PRIMARY_KEY)
                .history(true)
                .await?,
        )
    } else {
        None
    };
    let hub_pres_sub = if opts.role == HubRole::Standby {
        Some(
            session
                .liveliness()
                .declare_subscriber(presence::HUB_PRESENCE_KEY)
                .history(true)
                .await?,
        )
    } else {
        None
    };

    // Callback bridge shares this session when VAULT_DOORBELL_BRIDGE=1 (primary only).
    let _doorbell_bridge = if !opts.host_doorbell || opts.role != HubRole::Primary {
        None
    } else {
        match vault_doorbell::start_bridge(&session).await {
            Ok(handle) => handle,
            Err(e) => {
                tracing::warn!("doorbell callback bridge not started: {e}");
                None
            }
        }
    };

    let (pulled_tx, mut pulled_rx) = mpsc::unbounded_channel::<(String, Option<NoteEvent>)>();
    let mut pulling: HashSet<String> = HashSet::new();
    tracing::info!(
        "hub {}: files > {} B travel as blobs ({} B chunks) under {}",
        opts.name,
        opts.transfer.inline_max,
        opts.transfer.chunk_size,
        opts.data_dir.join("blobs").display()
    );

    let mut backup_due: Option<Instant> = None;
    let mut backup_tick = tokio::time::interval(Duration::from_secs(5));
    let mut primary_reconcile_tick = tokio::time::interval_at(
        tokio::time::Instant::now() + opts.standby.replication_interval,
        opts.standby.replication_interval,
    );

    // Standby state machine & timers (Phases 1-2).
    let mut standby_state = StandbyState::Bootstrap;
    let mut primary_tokens: u32 = 0;
    let mut hub_presence_tokens: u32 = 0;
    let mut both_absent_since: Option<Instant> = None;
    let mut was_mirroring_until_loss = false;
    let mut last_demoted_at: Option<Instant> = None;
    let mut last_refusal: Option<PromotionRefusal> = None;
    let mut reconciling_since: Option<Instant> = None;
    let mut state_tick = tokio::time::interval(Duration::from_millis(200));
    let mut next_replication = if opts.role == HubRole::Standby {
        Some(tokio::time::Instant::now())
    } else {
        None
    };

    loop {
        tokio::select! {
            s = sub.recv_async() => {
                let Ok(sample) = s else { break };
                let k = sample.key_expr().as_str().to_string();
                match NoteEvent::decode(&sample.payload().to_bytes(), Some(&k)) {
                    Ok(ev) if !is_synced_path(&ev.stamp.path) => {
                        tracing::debug!("not storing non-synced path {}", ev.stamp.path);
                    }
                    Ok(ev) if ev.is_blob_ref() => {
                        let (want, have, blobs) = {
                            let st = store.lock().await;
                            {
                                let secret_ok = if crate::secret_sync::is_secret_path(&ev.stamp.path) {
                                    let aud = audiences.lock().await;
                                    crate::secret_sync::allow(
                                        &ev.stamp.path,
                                        aud.policy.check_secret(&ev.stamp.path, None, false),
                                        "hub",
                                    )
                                } else {
                                    true
                                };
                                (secret_ok && st.would_store(&ev.stamp), st.blobs().has(&ev.stamp.sha256), st.blobs().clone())
                            }
                        };
                        let sha = ev.stamp.sha256.clone();
                        if !want {
                            tracing::debug!("kept newer state for {}", ev.stamp.path);
                        } else if have {
                            if ingest(&store, &history, &audiences, &meta, opts.policy_dir.as_ref(), &ev).await
                                && opts.backup_config.is_some()
                                && backup_due.is_none()
                            {
                                backup_due = Some(Instant::now() + opts.backup_interval);
                            }
                        } else if pulling.insert(sha.clone()) {
                            let info = ev.blob.expect("blob ref");
                            tracing::info!(
                                "pulling blob {} for {} v{} from {}: {} B in {} chunks of {} B",
                                short(&sha), ev.stamp.path, ev.stamp.version, ev.stamp.origin,
                                info.size, info.chunks, info.chunk_size
                            );
                            let src = ZenohSource::for_hub(session.clone(), &opts.transfer, &ev.stamp.origin, "hub");
                            let (tx, dir, topts) = (pulled_tx.clone(), partial_dir.clone(), opts.transfer.clone());
                            tokio::spawn(async move {
                                let res = blob::fetch_file(&src, &dir, &sha, &info, &topts).await;
                                let done = match res {
                                    Ok(f)
                                        if crate::secret_sync::is_secret_path(&ev.stamp.path)
                                            && !crate::secret_sync::allow(
                                                &ev.stamp.path,
                                                crate::secret_sync::check_content(
                                                    crate::secret_sync::file_head(&f.path).as_deref()
                                                ),
                                                "hub blob",
                                            ) =>
                                    {
                                        f.discard();
                                        None
                                    }
                                    Ok(f) => match blobs.put_file(&sha, &f.path, false) {
                                        Ok(_) => {
                                            tracing::info!(
                                                "pulled blob {} for {}: {} B, {} chunks in {} ms ({} resumed, {} retried), sha256 ok",
                                                short(&sha), ev.stamp.path, f.size, f.chunks,
                                                f.elapsed.as_millis(), f.resumed, f.retries
                                            );
                                            f.discard();
                                            Some(ev)
                                        }
                                        Err(e) => {
                                            tracing::error!("saving blob {} failed: {e}", short(&sha));
                                            f.discard();
                                            None
                                        }
                                    },
                                    Err(e) => {
                                        tracing::warn!(
                                            "pulling blob {} for {} failed: {e}; the sender republishes on catch-up",
                                            short(&sha), ev.stamp.path
                                        );
                                        None
                                    }
                                };
                                let _ = tx.send((sha, done));
                            });
                        } else {
                            tracing::debug!("blob {} already being pulled", short(&sha));
                        }
                    }
                    Ok(ev) => {
                        if ingest(&store, &history, &audiences, &meta, opts.policy_dir.as_ref(), &ev).await
                            && opts.backup_config.is_some()
                            && backup_due.is_none()
                        {
                            backup_due = Some(Instant::now() + opts.backup_interval);
                        }
                    }
                    Err(e) => tracing::warn!("dropping bad event on {k}: {e}"),
                }
            }
            Some((sha, done)) = pulled_rx.recv() => {
                pulling.remove(&sha);
                if let Some(ev) = done {
                    if ingest(&store, &history, &audiences, &meta, opts.policy_dir.as_ref(), &ev).await
                        && opts.backup_config.is_some()
                        && backup_due.is_none()
                    {
                        backup_due = Some(Instant::now() + opts.backup_interval);
                    }
                }
            }
            s = ack_sub.recv_async() => {
                let Ok(sample) = s else { break };
                let k = sample.key_expr().as_str().to_string();
                match (ack::parse_ack_key(&k), serde_json::from_slice::<TransferAck>(&sample.payload().to_bytes())) {
                    (Some((sha, dev)), Ok(mut ack)) => {
                        let resolved_path = if !ack.path.is_empty() {
                            Some(ack.path.clone())
                        } else {
                            let s = store.lock().await;
                            let p = s
                                .stamps()
                                .find(|st| st.sha256 == sha)
                                .map(|st| st.path.clone());
                            p
                        };
                        let allowed = match &resolved_path {
                            Some(p) => audiences.lock().await.is_allowed(&dev, p),
                            None => false,
                        };
                        if !allowed {
                            tracing::debug!("ignoring ack from unauthorized peer {dev} for {sha}");
                            continue;
                        }
                        if ack.path.is_empty() {
                            if let Some(p) = resolved_path {
                                ack.path = p;
                            }
                        }
                        tracing::info!("{}", ack::log_line(&dev, &ack));
                        let receipt = AckReceipt::from_ack(dev, &ack, now_ms());
                        if let Err(e) = acks.lock().await.record(&sha, receipt) {
                            tracing::warn!("ack store failed for {k}: {e}");
                        }
                    }
                    (None, _) => tracing::debug!("ignoring ack on unparseable key {k}"),
                    (_, Err(e)) => tracing::warn!("dropping bad ack on {k}: {e}"),
                }
            }
            s = presence_sub.recv_async() => {
                let Ok(sample) = s else { break };
                let Some(dev) = presence::device_of_key(sample.key_expr().as_str()) else { continue };
                let now = now_ms();
                match sample.kind() {
                    zenoh::sample::SampleKind::Put => {
                        if registry.lock().await.join(&dev, now) {
                            tracing::info!("device online: {dev}");
                            let (s, tx) = (session.clone(), info_tx.clone());
                            tokio::spawn(async move {
                                if let Some(i) = presence::fetch_info(&s, &dev, "hub", Duration::from_secs(5)).await {
                                    let _ = tx.send(i);
                                }
                            });
                        }
                    }
                    zenoh::sample::SampleKind::Delete => {
                        if registry.lock().await.leave(&dev, now) {
                            tracing::info!("device offline: {dev}");
                        }
                    }
                }
            }
            Some(info) = info_rx.recv() => {
                tracing::info!("device {}: {} {}", info.device, info.role, info.build);
                registry.lock().await.set_info(info);
            }
            s = async {
                match primary_sub.as_ref() {
                    Some(sub) => sub.recv_async().await.ok(),
                    None => std::future::pending().await,
                }
            } => {
                let Some(sample) = s else { break };
                match sample.kind() {
                    zenoh::sample::SampleKind::Put => {
                        primary_tokens = primary_tokens.saturating_add(1);
                        both_absent_since = None;
                        if standby_state == StandbyState::Passive {
                            was_mirroring_until_loss = true;
                            last_refusal = None;
                            // Trigger a fresh replication pass whenever primary appears.
                            next_replication = Some(tokio::time::Instant::now());
                        } else if standby_state == StandbyState::Active {
                            tracing::info!(
                                "standby {}: Active -> Demoting (vault/hub/primary appeared)",
                                opts.name
                            );
                            standby_state = StandbyState::Demoting;
                            meta.lock().await.state = standby_state.as_str().to_string();
                            // Undeclare hub queryables, src=hub blob server, and vault/hub/presence FIRST.
                            serving = None;
                            meta.lock().await.serving = false;
                            last_demoted_at = Some(Instant::now());
                            standby_state = StandbyState::Reconciling;
                            reconciling_since = Some(Instant::now());
                            meta.lock().await.state = standby_state.as_str().to_string();
                            tracing::info!(
                                "standby {}: Demoting -> Reconciling (hub queryables undeclared)",
                                opts.name
                            );
                        }
                    }
                    zenoh::sample::SampleKind::Delete => {
                        primary_tokens = primary_tokens.saturating_sub(1);
                        if standby_state == StandbyState::Passive
                            && primary_tokens == 0
                            && hub_presence_tokens == 0
                            && both_absent_since.is_none()
                        {
                            both_absent_since = Some(Instant::now());
                        }
                    }
                }
            }
            s = async {
                match hub_pres_sub.as_ref() {
                    Some(sub) => sub.recv_async().await.ok(),
                    None => std::future::pending().await,
                }
            } => {
                let Some(sample) = s else { break };
                match sample.kind() {
                    zenoh::sample::SampleKind::Put => {
                        hub_presence_tokens = hub_presence_tokens.saturating_add(1);
                        if standby_state == StandbyState::Passive {
                            both_absent_since = None;
                        }
                    }
                    zenoh::sample::SampleKind::Delete => {
                        hub_presence_tokens = hub_presence_tokens.saturating_sub(1);
                        if standby_state == StandbyState::Passive
                            && primary_tokens == 0
                            && hub_presence_tokens == 0
                            && both_absent_since.is_none()
                        {
                            both_absent_since = Some(Instant::now());
                        }
                    }
                }
            }
            _ = state_tick.tick(), if opts.role == HubRole::Standby => {
                match standby_state {
                    StandbyState::Passive => {
                        if primary_tokens > 0 || hub_presence_tokens > 0 {
                            both_absent_since = None;
                            last_refusal = None;
                        } else {
                            let since = *both_absent_since.get_or_insert_with(Instant::now);
                            if since.elapsed() >= opts.standby.promote_grace {
                                let marker = ReplicaMarker::load(&opts.data_dir);
                                let policy_loaded_now = meta.lock().await.policy_loaded;
                                let cooldown_rem = last_demoted_at.and_then(|t| {
                                    opts.standby.promote_cooldown.checked_sub(t.elapsed())
                                });
                                match standby::check_promotion_allowed(
                                    &opts.standby,
                                    marker.as_ref(),
                                    policy_loaded_now,
                                    was_mirroring_until_loss,
                                    cooldown_rem,
                                    now_ms(),
                                ) {
                                    Err(reason) => {
                                        if last_refusal.as_ref() != Some(&reason) {
                                            tracing::warn!(
                                                "standby {}: refusing promotion: {reason}",
                                                opts.name
                                            );
                                            last_refusal = Some(reason);
                                        }
                                    }
                                    Ok(()) => {
                                        tracing::info!(
                                            "standby {}: Passive -> Promoting (primary absent {}s)",
                                            opts.name,
                                            since.elapsed().as_secs()
                                        );
                                        standby_state = StandbyState::Promoting;
                                        meta.lock().await.state = standby_state.as_str().to_string();

                                        // Re-check before declaring anything.
                                        let tok_live = primary_tokens > 0
                                            || standby::primary_token_live(
                                                &session,
                                                opts.standby.query_timeout,
                                            )
                                            .await;
                                        let idx_live = if tok_live {
                                            false
                                        } else {
                                            net::fetch_index(
                                                &session,
                                                &opts.name,
                                                opts.standby.query_timeout,
                                            )
                                            .await
                                            .ok()
                                            .flatten()
                                            .is_some_and(|i| i.hub != opts.name)
                                        };
                                        if tok_live || idx_live {
                                            tracing::info!(
                                                "standby {}: Promoting -> Passive (primary answered re-check)",
                                                opts.name
                                            );
                                            standby_state = StandbyState::Passive;
                                            meta.lock().await.state =
                                                standby_state.as_str().to_string();
                                            both_absent_since = None;
                                            next_replication = Some(tokio::time::Instant::now());
                                        } else {
                                            match HubServing::start(
                                                &session,
                                                opts.name.clone(),
                                                hub_build.clone(),
                                                store.clone(),
                                                history.clone(),
                                                audiences.clone(),
                                                acks.clone(),
                                                registry.clone(),
                                            )
                                            .await
                                            {
                                                Ok(s) => {
                                                    serving = Some(s);
                                                    standby_state = StandbyState::Active;
                                                    last_refusal = None;
                                                    {
                                                        let mut m = meta.lock().await;
                                                        m.state =
                                                            standby_state.as_str().to_string();
                                                        m.serving = true;
                                                        m.failover_since_ms = Some(now_ms());
                                                        m.failover_paths.clear();
                                                    }
                                                    tracing::info!(
                                                        "standby {}: Promoting -> Active (now serving catch-up)",
                                                        opts.name
                                                    );
                                                }
                                                Err(e) => {
                                                    tracing::error!(
                                                        "standby {}: failed to declare serving queryables: {e}; returning to Passive",
                                                        opts.name
                                                    );
                                                    standby_state = StandbyState::Passive;
                                                    meta.lock().await.state =
                                                        standby_state.as_str().to_string();
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    StandbyState::Reconciling => {
                        let waited = reconciling_since
                            .map(|t| t.elapsed())
                            .unwrap_or_default();
                        let primary_serving = hub_presence_tokens > 0
                            || waited >= Duration::from_secs(10);
                        if primary_serving {
                            let _ = standby::replicate_from_primary(
                                &session,
                                &opts.name,
                                &store,
                                &history,
                                &audiences,
                                &acks,
                                opts.policy_dir.as_ref(),
                                &partial_dir,
                                &opts.transfer,
                                opts.standby.query_timeout,
                            )
                            .await;
                            {
                                let mut m = meta.lock().await;
                                m.failover_since_ms = None;
                                m.failover_paths.clear();
                                m.state = StandbyState::Passive.as_str().to_string();
                            }
                            standby_state = StandbyState::Passive;
                            reconciling_since = None;
                            both_absent_since = None;
                            was_mirroring_until_loss = true;
                            next_replication = Some(
                                tokio::time::Instant::now() + opts.standby.replication_interval,
                            );
                            tracing::info!(
                                "standby {}: Reconciling -> Passive (failback complete)",
                                opts.name
                            );
                        }
                    }
                    _ => {}
                }
            }
            _ = async {
                match next_replication {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                if matches!(
                    standby_state,
                    StandbyState::Active | StandbyState::Demoting | StandbyState::Reconciling
                ) {
                    next_replication =
                        Some(tokio::time::Instant::now() + opts.standby.replication_interval);
                    continue;
                }
                match standby::replicate_from_primary(
                    &session,
                    &opts.name,
                    &store,
                    &history,
                    &audiences,
                    &acks,
                    opts.policy_dir.as_ref(),
                    &partial_dir,
                    &opts.transfer,
                    opts.standby.query_timeout,
                )
                .await
                {
                    Ok(Some(sum)) => {
                        let entry_count = store.lock().await.len();
                        tracing::info!(
                            "standby {} replication pass from {}: listed={}, needed={}, stored={}, failed={}, blobs={}, history={}, acks={}, policy={} ({} files)",
                            opts.name,
                            sum.peer_name,
                            sum.listed,
                            sum.needed,
                            sum.stored,
                            sum.failed,
                            sum.blobs_pulled,
                            sum.history_merged,
                            sum.acks_merged,
                            sum.policy_loaded,
                            sum.policy_files,
                        );
                        {
                            let mut m = meta.lock().await;
                            m.policy_loaded = sum.policy_loaded;
                            m.policy_files = sum.policy_files;
                        }
                        if sum.failed == 0 {
                            let marker = ReplicaMarker {
                                format: 1,
                                last_pass_ms: now_ms(),
                                primary_name: sum.peer_name.clone(),
                                entry_count,
                                policy_loaded: sum.policy_loaded,
                                policy_files: sum.policy_files,
                            };
                            if let Err(e) = marker.save(&opts.data_dir) {
                                tracing::warn!("saving replica marker failed: {e}");
                            }
                            if standby_state == StandbyState::Bootstrap {
                                if !opts.standby.require_policy || sum.policy_loaded {
                                    standby_state = StandbyState::Passive;
                                    was_mirroring_until_loss = true;
                                    meta.lock().await.state = standby_state.as_str().to_string();
                                    tracing::info!(
                                        "standby {}: Bootstrap -> Passive (initial sync complete: {} entries, policy_loaded={})",
                                        opts.name,
                                        entry_count,
                                        sum.policy_loaded
                                    );
                                } else {
                                    tracing::warn!(
                                        "standby {}: staying in Bootstrap (no policy files replicated yet)",
                                        opts.name
                                    );
                                }
                            }
                        }
                        let delay = if standby_state == StandbyState::Bootstrap {
                            opts.standby.replication_interval.min(Duration::from_secs(2))
                        } else {
                            opts.standby.replication_interval
                        };
                        next_replication = Some(tokio::time::Instant::now() + delay);
                    }
                    Ok(None) => {
                        tracing::debug!(
                            "standby {}: no primary reachable for replication pass",
                            opts.name
                        );
                        if standby_state == StandbyState::Bootstrap {
                            let marker = ReplicaMarker::load(&opts.data_dir);
                            let pol_ok = meta.lock().await.policy_loaded;
                            if standby::check_promotion_allowed(
                                &opts.standby,
                                marker.as_ref(),
                                pol_ok,
                                false,
                                None,
                                now_ms(),
                            )
                            .is_ok()
                            {
                                standby_state = StandbyState::Passive;
                                was_mirroring_until_loss = false;
                                both_absent_since = Some(Instant::now());
                                meta.lock().await.state = standby_state.as_str().to_string();
                                tracing::info!(
                                    "standby {}: Bootstrap -> Passive (using fresh replica.json while primary absent)",
                                    opts.name
                                );
                            }
                        }
                        let delay = if standby_state == StandbyState::Bootstrap {
                            opts.standby.replication_interval.min(Duration::from_secs(2))
                        } else {
                            opts.standby.replication_interval
                        };
                        next_replication = Some(tokio::time::Instant::now() + delay);
                    }
                    Err(e) => {
                        tracing::warn!("standby {}: replication pass error: {e}", opts.name);
                        let delay = if standby_state == StandbyState::Bootstrap {
                            opts.standby.replication_interval.min(Duration::from_secs(2))
                        } else {
                            opts.standby.replication_interval
                        };
                        next_replication = Some(tokio::time::Instant::now() + delay);
                    }
                }
            }
            _ = primary_reconcile_tick.tick(), if opts.role == HubRole::Primary && !opts.connect.is_empty() => {
                if !standby_reconciled {
                    if let Ok((true, _, _, failed)) = standby::reconcile_primary_from_standbys(
                        &session,
                        &opts.name,
                        &store,
                        &history,
                        &audiences,
                        &acks,
                        opts.policy_dir.as_ref(),
                        &partial_dir,
                        &opts.transfer,
                        opts.standby.query_timeout,
                    )
                    .await
                    {
                        standby_reconciled = failed == 0;
                        tracing::info!(
                            "primary {}: deferred standby reconcile done (standbyReconciled={standby_reconciled})",
                            opts.name
                        );
                    }
                }
            }
            _ = online_tick.tick() => {
                let online = registry.lock().await.online();
                tracing::info!("{}", online_line(&online));
            }
            _ = backup_tick.tick() => {
                if let (Some(due), Some(cfg)) = (backup_due, opts.backup_config.clone()) {
                    if Instant::now() >= due {
                        backup_due = None;
                        let dry = opts.backup_dry_run;
                        let res = tokio::task::spawn_blocking(move || run_backup(&cfg, dry)).await;
                        match res {
                            Ok(Ok(0)) => tracing::info!("drive backup ok"),
                            Ok(Ok(code)) => tracing::warn!("drive backup exit {code}"),
                            Ok(Err(e)) => tracing::warn!("drive backup failed: {e}"),
                            Err(e) => tracing::warn!("drive backup task failed: {e}"),
                        }
                    }
                }
            }
            _ = async {
                match shutdown.as_mut() {
                    Some(s) => { let _ = s.changed().await; }
                    None => std::future::pending::<()>().await,
                }
            } => break,
        }
    }
    drop(serving);
    session.close().await?;
    Ok(())
}

/// How often the hub logs who is online.
pub const ONLINE_LOG_EVERY: Duration = Duration::from_secs(600);

/// `online: box, s24, towerx` (or `online: none`).
pub fn online_line(devs: &[String]) -> String {
    if devs.is_empty() {
        "online: none".to_string()
    } else {
        format!("online: {}", devs.join(", "))
    }
}

fn short(sha: &str) -> &str {
    &sha[..sha.len().min(8)]
}

/// Log line for one stored event: `stored <path> v<n> from <origin> by <writer> (<cause>)[ (delete)]`.
pub fn stored_line(ev: &NoteEvent) -> String {
    let del = if ev.stamp.deleted { " (delete)" } else { "" };
    format!(
        "stored {} v{} from {} by {} ({}){del}",
        ev.stamp.path,
        ev.stamp.version,
        ev.stamp.origin,
        ev.stamp.writer.as_deref().unwrap_or("-"),
        ev.stamp.cause.as_deref().unwrap_or("-"),
    )
}

fn run_backup(config: &PathBuf, dry_run: bool) -> std::io::Result<i32> {
    let mut cmd = std::process::Command::new("vault-rclone");
    cmd.arg("--config").arg(config).arg("backup");
    if dry_run {
        cmd.arg("--dry-run");
    }
    Ok(cmd.status()?.code().unwrap_or(-1))
}

/// Log router/peer link up/down in plain words. Zenoh's transport-event
/// API needs the `unstable` crate feature; we poll `routers_zid` /
/// `peers_zid` instead and include the hub's `--connect` list so a drop
/// can be matched to note4c vs another endpoint.
async fn log_link_events(session: zenoh::Session, connect: Vec<String>) {
    let hint = if connect.is_empty() {
        String::new()
    } else {
        format!(", hub connects to [{}]", connect.join(", "))
    };
    let mut prev: HashMap<String, String> = HashMap::new();
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(2));
    loop {
        tick.tick().await;
        let mut now: HashMap<String, String> = HashMap::new();
        for z in session.info().routers_zid().await {
            now.insert(z.to_string(), "router".into());
        }
        for z in session.info().peers_zid().await {
            now.entry(z.to_string()).or_insert_with(|| "peer".into());
        }
        for (zid, kind) in &now {
            if !prev.contains_key(zid) {
                tracing::info!("link up: {kind} {zid}{hint}");
            }
        }
        for (zid, kind) in &prev {
            if !now.contains_key(zid) {
                tracing::warn!("link down: {kind} {zid}{hint}");
            }
        }
        prev = now;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::cause;

    #[test]
    fn stored_line_names_writer_and_cause() {
        let e = NoteEvent::put("Daily/x.md", b"a".to_vec(), "box", 3, None, 1)
            .by("box/galanonim", cause::LOCAL_EDIT);
        assert_eq!(
            stored_line(&e),
            "stored Daily/x.md v3 from box by box/galanonim (local-edit)"
        );
        let old = NoteEvent::delete("a.md", "s24", 2, None, 1);
        assert_eq!(
            stored_line(&old),
            "stored a.md v2 from s24 by - (-) (delete)"
        );
    }

    #[test]
    fn hub_ingest_refuses_unknown_zones_and_plaintext_secrets() {
        let t = tempfile::tempdir().unwrap();
        let store = Mutex::new(HubStore::open_with(t.path(), 100, 4096).unwrap());
        let history = History::open(t.path());
        let audiences = Mutex::new(HubAudiences::new(crate::secret_sync::tests::policy()));
        let meta = Mutex::new(ReplicaMeta::new(HubRole::Primary, "test", true));
        let dir = t.path().to_path_buf();
        let cipher = crate::secret_sync::tests::CIPHER;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let send = |ev: NoteEvent| {
                let (store, history, audiences, meta, dir) =
                    (&store, &history, &audiences, &meta, &dir);
                async move { ingest(store, history, audiences, meta, Some(dir), &ev).await }
            };
            let good = "Secrets/zone-pawel/good.age";
            assert!(send(NoteEvent::put(good, cipher.to_vec(), "s24", 1, None, 1)).await);
            let refused = [
                NoteEvent::put("Secrets/unknown/x.age", cipher.to_vec(), "s24", 1, None, 1),
                NoteEvent::put(
                    "Secrets/zone-pawel/plain.age",
                    b"dummy".to_vec(),
                    "s24",
                    1,
                    None,
                    1,
                ),
                NoteEvent::put(good, b"dummy".to_vec(), "s24", 2, None, 2),
                NoteEvent::delete("Secrets/unknown/x.age", "s24", 2, None, 2),
            ];
            for ev in &refused {
                assert!(!send(ev.clone()).await, "{}", ev.stamp.path);
            }
            let mut big = cipher.to_vec();
            big.resize(300, 3);
            let good_blob =
                NoteEvent::put("Secrets/zone-pawel/big.age", big.clone(), "s24", 1, None, 1)
                    .to_blob_ref(100, 4096)
                    .unwrap();
            let bad_bytes = vec![9u8; 300];
            let bad_blob = NoteEvent::put(
                "Secrets/zone-pawel/bad.age",
                bad_bytes.clone(),
                "s24",
                1,
                None,
                1,
            )
            .to_blob_ref(100, 4096)
            .unwrap();
            {
                let s = store.lock().await;
                s.blobs().put(&big).unwrap();
                s.blobs().put(&bad_bytes).unwrap();
            }
            assert!(send(good_blob).await);
            assert!(!send(bad_blob.clone()).await);
            assert!(
                send(NoteEvent::put(
                    "Notes/public.md",
                    b"public".to_vec(),
                    "s24",
                    1,
                    None,
                    1
                ))
                .await
            );

            let s = store.lock().await;
            assert!(s.stamp("Secrets/unknown/x.age").is_none());
            assert!(s.stamp("Secrets/zone-pawel/plain.age").is_none());
            assert!(s.stamp(&bad_blob.stamp.path).is_none());
            assert_eq!(
                s.get(good).unwrap().unwrap().content.as_deref(),
                Some(cipher)
            );
            assert_eq!(history.query(good, 10).unwrap().len(), 1);
            assert!(history
                .query("Secrets/unknown/x.age", 10)
                .unwrap()
                .is_empty());
            drop(s);
            assert!(
                send(NoteEvent::delete(good, "s24", 3, None, 3)).await,
                "deletions in known zones propagate"
            );
        });
    }
}
