//! The hub: an embedded Zenoh router plus the note storage that answers
//! catch-up queries, and (optionally) the one-way Drive backup.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, Mutex};
use zenoh::key_expr::KeyExpr;

use crate::ack::{self, AckReceipt, AckStore, TransferAck};
use crate::blob::{self, TransferOpts, ZenohSource};
use crate::event::{now_ms, NoteEvent};
use crate::history::{History, HistoryEntry, HistoryReply};
use crate::key;
use crate::net::{self, AccessReply, AccessStatus, BoxError, IndexReply};
use crate::policy::{self, HubAudiences, Policy};
use crate::presence;
use crate::store::HubStore;
use crate::vault::is_synced_path;

#[derive(Debug, Clone)]
pub struct HubOpts {
    pub data_dir: PathBuf,
    pub listen: Vec<String>,
    /// Other routers to link to (e.g. a later Note 4 replica).
    pub connect: Vec<String>,
    pub name: String,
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

/// Store `ev` (if it wins) and log it. Returns `true` if stored.
async fn ingest(
    store: &Mutex<HubStore>,
    history: &History,
    audiences: &Mutex<HubAudiences>,
    policy_dir: Option<&PathBuf>,
    ev: &NoteEvent,
) -> bool {
    let (stored, replaced, inline_max) = {
        let mut st = store.lock().await;
        let replaced = st.stamp(&ev.stamp.path).cloned();
        let res = st.offer(ev);
        if matches!(res, Ok(true)) {
            let mut aud = audiences.lock().await;
            if policy_dir.is_none() && policy::is_policy_path(&ev.stamp.path) {
                match Policy::load_from_store(&st) {
                    Ok(pol) => {
                        aud.policy = pol;
                        aud.rebuild_from_store(&st);
                        tracing::info!("hub policy reloaded after {}", ev.stamp.path);
                    }
                    Err(e) => {
                        tracing::warn!("hub policy reload after {} failed: {e}", ev.stamp.path);
                        aud.on_stored(ev, &st);
                    }
                }
            } else {
                aud.on_stored(ev, &st);
            }
        }
        (res, replaced, st.inline_max())
    };
    match stored {
        Ok(true) => {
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
    let store = Arc::new(Mutex::new(HubStore::open_with(
        &opts.data_dir,
        opts.transfer.inline_max,
        opts.transfer.chunk_size,
    )?));
    {
        let s = store.lock().await;
        tracing::info!(
            "hub {}: {} notes stored ({} live) under {}",
            opts.name,
            s.len(),
            s.live_count(),
            opts.data_dir.join("store").display()
        );
    }
    let audiences = {
        let s = store.lock().await;
        let pol = match &opts.policy_dir {
            Some(dir) => Policy::load_from_dir(dir).unwrap_or_else(|e| {
                tracing::warn!(
                    "hub policy load from {} failed: {e}; using allow-all",
                    dir.display()
                );
                Policy::allow_all()
            }),
            None => Policy::load_from_store(&s).unwrap_or_else(|e| {
                tracing::warn!("hub policy load from store failed: {e}; using allow-all");
                Policy::allow_all()
            }),
        };
        let mut aud = HubAudiences::new(pol);
        aud.rebuild_from_store(&s);
        Arc::new(Mutex::new(aud))
    };
    let history = History::open(&opts.data_dir);
    tracing::info!(
        "hub {}: provenance history in {}",
        opts.name,
        history.file().display()
    );
    let acks = Arc::new(Mutex::new(AckStore::open(&opts.data_dir)?));
    let ack_file = acks.lock().await.file().to_path_buf();
    tracing::info!("hub {}: transfer acks in {}", opts.name, ack_file.display());
    let session = zenoh::open(net::router_config(&opts.listen, &opts.connect)?).await?;
    tracing::info!(
        "hub router {} listening on {:?}",
        session.zid(),
        opts.listen
    );
    let _hub_alive = match session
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
    {
        let session = session.clone();
        let connect = opts.connect.clone();
        tokio::spawn(async move {
            log_link_events(session, connect).await;
        });
    }

    let sub = session.declare_subscriber(key::NOTES_WILDCARD).await?;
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
    // Chunk queries are answered on their own task (never behind the store
    // lock or a slow note query) and only when asked as `src=hub`/`any`.
    let _blob_server = {
        let blobs = store.lock().await.blobs().clone();
        let names = store.clone();
        let auth_store = store.clone();
        let auth_aud = audiences.clone();
        blob::serve_with_auth(
            &session,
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
    // Presence: `vault/presence/<device>` liveliness tokens.
    let presence_sub = session
        .liveliness()
        .declare_subscriber(presence::PRESENCE_WILDCARD)
        .history(true)
        .await?;
    let presence_q = session
        .declare_queryable(presence::HUB_PRESENCE_KEY)
        .complete(true)
        .await?;
    let ack_sub = session.declare_subscriber(ack::ACK_WILDCARD).await?;
    let mut registry = presence::Registry::default();
    let (info_tx, mut info_rx) = mpsc::unbounded_channel::<presence::PresenceInfo>();
    let mut online_tick = tokio::time::interval_at(
        tokio::time::Instant::now() + ONLINE_LOG_EVERY,
        ONLINE_LOG_EVERY,
    );
    let hub_build = format!("vault-events {}", net::build_version());
    tracing::info!("hub {} build {hub_build}", opts.name);
    // Sync status on vault/caps/<name>-hub (HubSyncStatus). A failure must
    // not stop the hub.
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
    // Callback bridge shares this session when VAULT_DOORBELL_BRIDGE=1. A
    // lock keeps only one of the hub or the agent running it. A failure
    // must not stop the hub.
    let _doorbell_bridge = if !opts.host_doorbell {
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
    let partial_dir = opts.data_dir.join("partial");
    // Finished pulls: (sha256, the reference to store if the pull worked).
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
                            (st.would_store(&ev.stamp), st.blobs().has(&ev.stamp.sha256), st.blobs().clone())
                        };
                        let sha = ev.stamp.sha256.clone();
                        if !want {
                            tracing::debug!("kept newer state for {}", ev.stamp.path);
                        } else if have {
                            if ingest(&store, &history, &audiences, opts.policy_dir.as_ref(), &ev).await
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
                        if ingest(&store, &history, &audiences, opts.policy_dir.as_ref(), &ev).await
                            && opts.backup_config.is_some()
                            && backup_due.is_none()
                        {
                            backup_due = Some(Instant::now() + opts.backup_interval);
                        }
                    }
                    Err(e) => tracing::warn!("dropping bad event on {k}: {e}"),
                }
            }
            q = notes_q.recv_async() => {
                let Ok(query) = q else { break };
                let qk = query.key_expr().clone();
                let req = net::requester(&query);
                tracing::debug!("note query {} from {req}", qk.as_str());
                let replies: Vec<(String, Vec<u8>)> = {
                    let s = store.lock().await;
                    let aud = audiences.lock().await;
                    let mut v = Vec::new();
                    // Exact key: direct lookup. Wildcard: scan.
                    if let Ok(p) = key::key_to_path(qk.as_str()) {
                        if aud.is_allowed(&req, &p) {
                            if let Ok(Some(ev)) = s.get(&p) { v.push((qk.as_str().to_string(), ev.encode())); }
                        }
                    } else {
                        let paths: Vec<String> = s.stamps().map(|st| st.path.clone()).collect();
                        for p in paths {
                            if !aud.is_allowed(&req, &p) { continue; }
                            let Ok(k) = key::path_to_key(&p) else { continue };
                            let Ok(ke) = KeyExpr::try_from(k.clone()) else { continue };
                            if ke.intersects(&qk) {
                                if let Ok(Some(ev)) = s.get(&p) { v.push((k, ev.encode())); }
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
            Some((sha, done)) = pulled_rx.recv() => {
                pulling.remove(&sha);
                if let Some(ev) = done {
                    if ingest(&store, &history, &audiences, opts.policy_dir.as_ref(), &ev).await
                        && opts.backup_config.is_some()
                        && backup_due.is_none()
                    {
                        backup_due = Some(Instant::now() + opts.backup_interval);
                    }
                }
            }
            q = index_q.recv_async() => {
                let Ok(query) = q else { break };
                let req = net::requester(&query);
                let body = {
                    let s = store.lock().await;
                    let aud = audiences.lock().await;
                    IndexReply {
                        format: 1,
                        hub: opts.name.clone(),
                        stamps: s
                            .stamps()
                            .filter(|st| aud.is_allowed(&req, &st.path))
                            .cloned()
                            .collect(),
                    }
                };
                tracing::info!("catch-up from {req}: {} listed", body.stamps.len());
                if let Err(e) = query.reply(key::INDEX_KEY, serde_json::to_vec(&body)?).await {
                    tracing::warn!("index reply failed: {e}");
                }
            }
            q = history_q.recv_async() => {
                let Ok(query) = q else { break };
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
                                if st.deleted { None } else { Some(st.sha256.clone()) }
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
                        let body = HistoryReply { format: 1, hub: opts.name.clone(), path, entries, acks: ack_list };
                        if let Err(e) = query.reply(qk.as_str(), serde_json::to_vec(&body)?).await {
                            tracing::warn!("history reply failed: {e}");
                        }
                    }
                    Err(e) => tracing::debug!("history query on {qk} ignored: {e}"),
                }
            }
            q = access_q.recv_async() => {
                let Ok(query) = q else { break };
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
                        if let Err(e) = query.reply(qk.as_str(), serde_json::to_vec(&body)?).await {
                            tracing::warn!("access reply failed: {e}");
                        }
                    }
                    Err(e) => tracing::debug!("access query on {qk} ignored: {e}"),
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
                        if registry.join(&dev, now) {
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
                        if registry.leave(&dev, now) {
                            tracing::info!("device offline: {dev}");
                        }
                    }
                }
            }
            Some(info) = info_rx.recv() => {
                tracing::info!("device {}: {} {}", info.device, info.role, info.build);
                registry.set_info(info);
            }
            q = presence_q.recv_async() => {
                let Ok(query) = q else { break };
                tracing::debug!("presence query from {}", net::requester(&query));
                let body = presence::PresenceReply {
                    hub: opts.name.clone(),
                    hub_build: hub_build.clone(),
                    now_ms: now_ms(),
                    peers: registry.snapshot(now_ms()),
                };
                if let Err(e) = query.reply(presence::HUB_PRESENCE_KEY, serde_json::to_vec(&body)?).await {
                    tracing::warn!("presence reply failed: {e}");
                }
            }
            _ = online_tick.tick() => {
                tracing::info!("{}", online_line(&registry.online()));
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
    &sha[..12.min(sha.len())]
}

/// `stored <path> vN from <origin> by <writer> (<cause>)[ (delete)][ [blob N B, sha256 <12>]]`
pub fn stored_line(ev: &NoteEvent) -> String {
    let s = &ev.stamp;
    let blob = match &ev.blob {
        Some(b) => format!(" [blob {} B, sha256 {}]", b.size, short(&s.sha256)),
        None => String::new(),
    };
    format!(
        "stored {} v{} from {} by {} ({}){}{}",
        s.path,
        s.version,
        s.origin,
        s.writer_str(),
        s.cause_str(),
        if s.deleted { " (delete)" } else { "" },
        blob
    )
}

/// One-way `vault-rclone backup` (rclone copy --update, local -> Drive).
fn run_backup(cfg_file: &std::path::Path, dry_run: bool) -> Result<i32, BoxError> {
    let cfg = vault_rclone::Config::load(Some(cfg_file))?;
    let host = vault_rclone::commands::Host::from_process();
    let mut out = Vec::new();
    let code =
        vault_rclone::sync::backup(&cfg, &host, &vault_rclone::SystemRunner, dry_run, &mut out)?;
    for l in String::from_utf8_lossy(&out).lines() {
        tracing::info!("{l}");
    }
    Ok(code)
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
}
