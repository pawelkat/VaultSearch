//! Active-passive standby hub: unfiltered hub-to-hub replication endpoints,
//! persistent bootstrap marker (`replica.json`), replication pass logic, and
//! failover state types.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use zenoh::key_expr::KeyExpr;
use zenoh::query::{ConsolidationMode, QueryTarget};
use zenoh::sample::Locality;
use zenoh::Session;

use crate::ack::{AckReceipt, AckStore};
use crate::blob::{self, ChunkSource, TransferOpts, ZenohSource};
use crate::event::{now_ms, NoteEvent, Stamp};
use crate::history::{History, HistoryEntry, HistoryReply};
use crate::key;
use crate::net::{self, BoxError};
use crate::policy::{self, HubAudiences, Policy};
use crate::store::HubStore;
use crate::vault::is_synced_path;

/// Persistent marker file written in the standby's data dir after a complete
/// replication pass.
pub const REPLICA_MARKER_FILE: &str = "replica.json";

/// Fixed role of a `vault-events hub` process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum HubRole {
    #[default]
    Primary,
    Standby,
}

impl HubRole {
    pub fn as_str(self) -> &'static str {
        match self {
            HubRole::Primary => "primary",
            HubRole::Standby => "standby",
        }
    }
}

impl std::fmt::Display for HubRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Lifecycle state of a standby hub.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StandbyState {
    Bootstrap,
    Passive,
    Promoting,
    Active,
    Demoting,
    Reconciling,
}

impl StandbyState {
    pub fn as_str(self) -> &'static str {
        match self {
            StandbyState::Bootstrap => "bootstrap",
            StandbyState::Passive => "passive",
            StandbyState::Promoting => "promoting",
            StandbyState::Active => "active",
            StandbyState::Demoting => "demoting",
            StandbyState::Reconciling => "reconciling",
        }
    }
}

impl std::fmt::Display for StandbyState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Configurable timers and guardrails for standby replication, failover, and
/// failback reconciliation.
#[derive(Debug, Clone)]
pub struct StandbyOpts {
    /// Periodic replication pass interval while `Passive`.
    pub replication_interval: Duration,
    /// How long both `vault/hub/primary` and `vault/hub/presence` must be
    /// continuously absent before the standby promotes.
    pub promote_grace: Duration,
    /// Minimum wait after a demotion before promoting again (anti-flap).
    pub promote_cooldown: Duration,
    /// Maximum age of the last successful replication pass when the standby
    /// was not continuously mirroring the primary; older refuses promotion.
    pub stale_limit: Duration,
    /// Bounded wait on primary startup when looking for a standby to reconcile.
    pub reconcile_wait: Duration,
    /// Timeout for individual hub-to-hub Zenoh queries.
    pub query_timeout: Duration,
    /// Fail closed unless security policy Turtle files are present and parse
    /// cleanly (never promote with allow-all).
    pub require_policy: bool,
}

impl Default for StandbyOpts {
    fn default() -> Self {
        StandbyOpts {
            replication_interval: Duration::from_secs(60),
            promote_grace: Duration::from_secs(45),
            promote_cooldown: Duration::from_secs(120),
            stale_limit: Duration::from_secs(600),
            reconcile_wait: Duration::from_secs(60),
            query_timeout: Duration::from_secs(5),
            require_policy: true,
        }
    }
}

/// Persistent marker written to `<data_dir>/replica.json` after each complete
/// replication pass (zero failed items). Promotion requires this marker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaMarker {
    pub format: u32,
    pub last_pass_ms: u64,
    pub primary_name: String,
    pub entry_count: usize,
    pub policy_loaded: bool,
    #[serde(default)]
    pub policy_files: usize,
}

impl ReplicaMarker {
    pub fn path(data_dir: &Path) -> PathBuf {
        data_dir.join(REPLICA_MARKER_FILE)
    }

    pub fn load(data_dir: &Path) -> Option<Self> {
        let bytes = fs::read(Self::path(data_dir)).ok()?;
        match serde_json::from_slice(&bytes) {
            Ok(m) => Some(m),
            Err(e) => {
                tracing::warn!("replica marker unreadable ({e}); ignoring");
                None
            }
        }
    }

    pub fn save(&self, data_dir: &Path) -> io::Result<()> {
        fs::create_dir_all(data_dir)?;
        let path = Self::path(data_dir);
        let tmp = path.with_extension("json.tmp");
        fs::write(&tmp, serde_json::to_vec_pretty(self)?)?;
        fs::rename(&tmp, &path)
    }
}

/// Reply body of `vault/hub/replica/<hub>`: hub-to-hub status plus full
/// unfiltered index of stored stamps.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicaStatus {
    pub format: u32,
    pub hub: String,
    /// `"primary"` or `"standby"`.
    pub role: String,
    /// `"serving"`, `"bootstrap"`, `"passive"`, `"promoting"`, `"active"`,
    /// `"demoting"`, or `"reconciling"`.
    pub state: String,
    pub serving: bool,
    pub entry_count: usize,
    pub policy_loaded: bool,
    #[serde(default)]
    pub failover_since_ms: Option<u64>,
    #[serde(default)]
    pub failover_paths: Vec<String>,
    pub stamps: Vec<Stamp>,
}

/// Reply body of `vault/hub/replica/<hub>/acks`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicaAcksReply {
    pub format: u32,
    pub hub: String,
    pub acks: BTreeMap<String, BTreeMap<String, AckReceipt>>,
}

/// Mutable runtime metadata exposed through `ReplicaServer`.
#[derive(Debug, Clone)]
pub struct ReplicaMeta {
    pub role: HubRole,
    pub state: String,
    pub serving: bool,
    pub policy_loaded: bool,
    pub policy_files: usize,
    pub failover_since_ms: Option<u64>,
    pub failover_paths: Vec<String>,
}

impl ReplicaMeta {
    pub fn new(role: HubRole, state: impl Into<String>, serving: bool) -> Self {
        ReplicaMeta {
            role,
            state: state.into(),
            serving,
            policy_loaded: false,
            policy_files: 0,
            failover_since_ms: None,
            failover_paths: Vec::new(),
        }
    }

    pub fn record_failover_path(&mut self, path: &str) {
        if self.failover_since_ms.is_some() && !self.failover_paths.iter().any(|p| p == path) {
            self.failover_paths.push(path.to_string());
        }
    }
}

/// Unfiltered hub-to-hub replication queryables (`vault/hub/replica/<name>` and
/// subkeys). Dropping stops all tasks and undeclares the queryables.
pub struct ReplicaServer {
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for ReplicaServer {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
    }
}

impl ReplicaServer {
    pub async fn start(
        session: &Session,
        name: String,
        store: Arc<Mutex<HubStore>>,
        audiences: Arc<Mutex<HubAudiences>>,
        history: Arc<History>,
        acks: Arc<Mutex<AckStore>>,
        meta: Arc<Mutex<ReplicaMeta>>,
    ) -> Result<Self, BoxError> {
        let status_key = key::replica_key(&name);
        let notes_wild = key::replica_notes_wildcard(&name);
        let history_wild = key::replica_history_wildcard(&name);
        let acks_key = key::replica_acks_key(&name);
        let blob_wild = key::replica_blob_wildcard(&name);

        let status_q = session
            .declare_queryable(&status_key)
            .complete(true)
            .await?;
        let notes_q = session
            .declare_queryable(&notes_wild)
            .complete(true)
            .await?;
        let history_q = session
            .declare_queryable(&history_wild)
            .complete(true)
            .await?;
        let acks_q = session.declare_queryable(&acks_key).complete(true).await?;
        let blob_q = session.declare_queryable(&blob_wild).complete(true).await?;

        let mut tasks = Vec::with_capacity(5);

        // 1. Status + full unfiltered index
        {
            let name = name.clone();
            let store = store.clone();
            let audiences = audiences.clone();
            let meta = meta.clone();
            let reply_key = status_key.clone();
            tasks.push(tokio::spawn(async move {
                while let Ok(query) = status_q.recv_async().await {
                    let body = {
                        let s = store.lock().await;
                        let stamps: Vec<Stamp> = {
                            let aud = audiences.lock().await;
                            s.stamps()
                                .filter(|st| replica_secret_allowed(&aud.policy, &s, &st.path))
                                .cloned()
                                .collect()
                        };
                        let m = meta.lock().await;
                        ReplicaStatus {
                            format: 1,
                            hub: name.clone(),
                            role: m.role.as_str().to_string(),
                            state: m.state.clone(),
                            serving: m.serving,
                            entry_count: stamps.len(),
                            policy_loaded: m.policy_loaded,
                            failover_since_ms: m.failover_since_ms,
                            failover_paths: m.failover_paths.clone(),
                            stamps,
                        }
                    };
                    if let Ok(bytes) = serde_json::to_vec(&body) {
                        if let Err(e) = query.reply(&reply_key, bytes).await {
                            tracing::warn!("replica status reply failed: {e}");
                        }
                    }
                }
            }));
        }

        // 2. Unfiltered notes
        {
            let name = name.clone();
            let store = store.clone();
            let audiences = audiences.clone();
            tasks.push(tokio::spawn(async move {
                while let Ok(query) = notes_q.recv_async().await {
                    let qk = query.key_expr().clone();
                    let replies: Vec<(String, Vec<u8>)> = {
                        let s = store.lock().await;
                        let aud = audiences.lock().await;
                        let mut v = Vec::new();
                        if let Ok(p) = key::replica_note_key_to_path(&name, qk.as_str()) {
                            if let Ok(Some(ev)) = s.get(&p) {
                                if replica_secret_allowed(&aud.policy, &s, &p) {
                                    v.push((qk.as_str().to_string(), ev.encode()));
                                }
                            }
                        } else {
                            let paths: Vec<String> = s.stamps().map(|st| st.path.clone()).collect();
                            for p in paths {
                                let Ok(k) = key::replica_note_key(&name, &p) else {
                                    continue;
                                };
                                let Ok(ke) = KeyExpr::try_from(k.clone()) else {
                                    continue;
                                };
                                if ke.intersects(&qk) {
                                    if let Ok(Some(ev)) = s.get(&p) {
                                        if replica_secret_allowed(&aud.policy, &s, &p) {
                                            v.push((k, ev.encode()));
                                        }
                                    }
                                }
                            }
                        }
                        v
                    };
                    for (k, b) in replies {
                        if let Err(e) = query.reply(k, b).await {
                            tracing::warn!("replica note reply failed: {e}");
                        }
                    }
                }
            }));
        }

        // 3. Unfiltered history
        {
            let name = name.clone();
            let history = history.clone();
            let audiences = audiences.clone();
            let acks = acks.clone();
            let store = store.clone();
            tasks.push(tokio::spawn(async move {
                while let Ok(query) = history_q.recv_async().await {
                    let qk = query.key_expr().as_str().to_string();
                    let limit: usize = query
                        .parameters()
                        .get("limit")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(100);
                    let Ok(path) = key::replica_history_key_to_path(&name, &qk) else {
                        continue;
                    };
                    if crate::secret_sync::is_secret_path(&path) {
                        let s = store.lock().await;
                        let aud = audiences.lock().await;
                        if !replica_secret_allowed(&aud.policy, &s, &path) {
                            continue;
                        }
                    }
                    let entries = history.query(&path, limit).unwrap_or_default();
                    let current_sha = {
                        let s = store.lock().await;
                        s.stamp(&path)
                            .and_then(|st| (!st.deleted).then(|| st.sha256.clone()))
                    };
                    let ack_list = match current_sha {
                        Some(sha) => acks.lock().await.confirmed(&sha),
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
                            tracing::warn!("replica history reply failed: {e}");
                        }
                    }
                }
            }));
        }

        // 4. Full acks snapshot
        {
            let name = name.clone();
            let acks = acks.clone();
            let reply_key = acks_key.clone();
            tasks.push(tokio::spawn(async move {
                while let Ok(query) = acks_q.recv_async().await {
                    let body = ReplicaAcksReply {
                        format: 1,
                        hub: name.clone(),
                        acks: acks.lock().await.snapshot(),
                    };
                    if let Ok(bytes) = serde_json::to_vec(&body) {
                        if let Err(e) = query.reply(&reply_key, bytes).await {
                            tracing::warn!("replica acks reply failed: {e}");
                        }
                    }
                }
            }));
        }

        // 5. Unfiltered blob chunks
        {
            let blobs = store.lock().await.blobs().clone();
            let store = store.clone();
            let audiences = audiences.clone();
            let name = name.clone();
            tasks.push(tokio::spawn(async move {
                while let Ok(query) = blob_q.recv_async().await {
                    let qk = query.key_expr().as_str().to_string();
                    let Some((sha, idx)) = key::parse_replica_blob_key(&name, &qk) else {
                        continue;
                    };
                    let cs: u64 = query
                        .parameters()
                        .get("cs")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(blob::DEFAULT_CHUNK_SIZE);
                    let secret_blocked = {
                        let s = store.lock().await;
                        let paths: Vec<&str> = s
                            .stamps()
                            .filter(|st| !st.deleted && st.sha256 == sha)
                            .map(|st| st.path.as_str())
                            .collect();
                        if paths.iter().any(|p| crate::secret_sync::is_secret_path(p)) {
                            let aud = audiences.lock().await;
                            !paths
                                .iter()
                                .any(|p| replica_secret_allowed(&aud.policy, &s, p))
                        } else {
                            false
                        }
                    };
                    if secret_blocked {
                        continue;
                    }
                    if let Ok(Some((bytes, _total))) = blobs.read_chunk_sized(&sha, idx, cs) {
                        if let Err(e) = query.reply(qk.as_str(), bytes).await {
                            tracing::warn!("replica blob reply failed: {e}");
                        }
                    }
                }
            }));
        }

        tracing::info!("replica endpoint declared on {status_key}");
        Ok(ReplicaServer { tasks })
    }
}

/// Replica endpoints skip zone membership (trusted hub-to-hub replication),
/// but still refuse secrets that may not be distributed at all.
fn replica_secret_allowed(policy: &Policy, store: &HubStore, path: &str) -> bool {
    if !crate::secret_sync::is_secret_path(path) {
        return true;
    }
    let result = match store.stamp(path) {
        Some(_) => match store.get(path) {
            Ok(Some(ev)) => policy.check_stored_secret(&ev, store),
            _ => Err("stored event is unavailable"),
        },
        None => policy.check_secret(path, None, false),
    };
    crate::secret_sync::allow(path, result, "replica")
}

/// Chunk source that pulls unfiltered chunks from a peer hub's
/// `vault/hub/replica/<peer>/blob/<sha>/<i>`, falling back to normal Zenoh
/// holders (`ZenohSource::for_hub`) if the peer does not answer.
pub struct ReplicaBlobSource {
    session: Session,
    peer_hub: String,
    timeout: Duration,
    fallback: ZenohSource,
}

impl ReplicaBlobSource {
    pub fn new(
        session: Session,
        peer_hub: String,
        opts: &TransferOpts,
        origin: &str,
        from: &str,
    ) -> Self {
        let fallback = ZenohSource::for_hub(session.clone(), opts, origin, from);
        ReplicaBlobSource {
            session,
            peer_hub,
            timeout: opts.chunk_timeout,
            fallback,
        }
    }
}

impl ChunkSource for ReplicaBlobSource {
    async fn chunk(&self, sha: &str, i: u64, chunk_size: u64) -> Option<Vec<u8>> {
        let k = key::replica_blob_key(&self.peer_hub, sha, i);
        let selector = format!("{k}?cs={chunk_size}");
        if let Ok(replies) = self
            .session
            .get(&selector)
            .target(QueryTarget::All)
            .consolidation(ConsolidationMode::None)
            .allowed_destination(Locality::Remote)
            .timeout(self.timeout)
            .await
        {
            while let Ok(reply) = replies.recv_async().await {
                if let Ok(sample) = reply.result() {
                    return Some(sample.payload().to_bytes().to_vec());
                }
            }
        }
        self.fallback.chunk(sha, i, chunk_size).await
    }
}

/// Discover all remote hubs answering `vault/hub/replica/*`.
pub async fn discover_replicas(
    session: &Session,
    timeout: Duration,
) -> Result<Vec<ReplicaStatus>, BoxError> {
    let replies = session
        .get(key::REPLICA_WILDCARD)
        .target(QueryTarget::All)
        .consolidation(ConsolidationMode::None)
        .allowed_destination(Locality::Remote)
        .timeout(timeout)
        .await?;
    let mut out = Vec::new();
    while let Ok(reply) = replies.recv_async().await {
        if let Ok(sample) = reply.result() {
            match serde_json::from_slice::<ReplicaStatus>(&sample.payload().to_bytes()) {
                Ok(st) => out.push(st),
                Err(e) => tracing::warn!("bad replica status reply: {e}"),
            }
        }
    }
    Ok(out)
}

/// Fetch one peer's unfiltered note event from `vault/hub/replica/<hub>/notes/<path>`.
pub async fn fetch_replica_note(
    session: &Session,
    peer_hub: &str,
    path: &str,
    timeout: Duration,
) -> Result<Option<NoteEvent>, BoxError> {
    let k = key::replica_note_key(peer_hub, path)?;
    let replies = session
        .get(&k)
        .target(QueryTarget::All)
        .consolidation(ConsolidationMode::None)
        .allowed_destination(Locality::Remote)
        .timeout(timeout)
        .await?;
    let mut best: Option<NoteEvent> = None;
    while let Ok(reply) = replies.recv_async().await {
        if let Ok(sample) = reply.result() {
            let bytes = sample.payload().to_bytes();
            match NoteEvent::decode(&bytes, None) {
                Ok(ev) if ev.stamp.path == path => {
                    if best.as_ref().is_none_or(|b| ev.stamp.beats(&b.stamp)) {
                        best = Some(ev);
                    }
                }
                Ok(ev) => tracing::warn!(
                    "replica note path mismatch: asked {path}, got {}",
                    ev.stamp.path
                ),
                Err(e) => tracing::warn!("bad replica note reply for {path}: {e}"),
            }
        }
    }
    Ok(best)
}

/// Fetch one peer's unfiltered history for `path`.
pub async fn fetch_replica_history(
    session: &Session,
    peer_hub: &str,
    path: &str,
    limit: usize,
    timeout: Duration,
) -> Result<Option<HistoryReply>, BoxError> {
    let k = key::replica_history_key(peer_hub, path)?;
    let replies = session
        .get(format!("{k}?limit={limit}"))
        .target(QueryTarget::All)
        .consolidation(ConsolidationMode::None)
        .allowed_destination(Locality::Remote)
        .timeout(timeout)
        .await?;
    while let Ok(reply) = replies.recv_async().await {
        if let Ok(sample) = reply.result() {
            if let Ok(r) = serde_json::from_slice::<HistoryReply>(&sample.payload().to_bytes()) {
                return Ok(Some(r));
            }
        }
    }
    Ok(None)
}

/// Fetch one peer's full ack map.
pub async fn fetch_replica_acks(
    session: &Session,
    peer_hub: &str,
    timeout: Duration,
) -> Result<Option<ReplicaAcksReply>, BoxError> {
    let k = key::replica_acks_key(peer_hub);
    let replies = session
        .get(&k)
        .target(QueryTarget::All)
        .consolidation(ConsolidationMode::None)
        .allowed_destination(Locality::Remote)
        .timeout(timeout)
        .await?;
    while let Ok(reply) = replies.recv_async().await {
        if let Ok(sample) = reply.result() {
            if let Ok(r) = serde_json::from_slice::<ReplicaAcksReply>(&sample.payload().to_bytes())
            {
                return Ok(Some(r));
            }
        }
    }
    Ok(None)
}

/// Summary of one hub-to-hub replication or reconciliation pass.
#[derive(Debug, Clone, Default)]
pub struct ReplicationSummary {
    pub peer_name: String,
    pub listed: usize,
    pub needed: usize,
    pub fetched: usize,
    pub stored: usize,
    pub failed: usize,
    pub blobs_pulled: usize,
    pub history_merged: usize,
    pub acks_merged: usize,
    pub policy_loaded: bool,
    pub policy_files: usize,
}

/// Reload policy strictly from `policy_dir` (if set) or from `store`.
/// Returns `(policy_loaded, policy_files)` and updates `audiences` when valid.
pub fn refresh_policy_strict(
    store: &HubStore,
    audiences: &mut HubAudiences,
    policy_dir: Option<&PathBuf>,
) -> (bool, usize) {
    let res = match policy_dir {
        Some(dir) => Policy::load_from_dir_strict(dir),
        None => Policy::load_from_store_strict(store),
    };
    match res {
        Ok(Some((pol, count))) => {
            audiences.policy = pol;
            audiences.rebuild_from_store(store);
            (true, count)
        }
        Ok(None) => (false, 0),
        Err(e) => {
            tracing::warn!("strict policy load failed: {e}");
            (false, 0)
        }
    }
}

/// Pull every entry where `remote_stamps` beats our `store`, using unfiltered
/// replica endpoints when `use_replica_endpoints` is true (or normal hub
/// endpoints when talking to an older primary).
///
/// Strictly preserves the `a2f225a` anti-resurrection invariant: only ever
/// calls `HubStore::offer`, and never deletes a local path because it is
/// missing from `remote_stamps`.
#[allow(clippy::too_many_arguments)]
pub async fn replicate_stamps(
    session: &Session,
    local_name: &str,
    peer_name: &str,
    remote_stamps: &[Stamp],
    use_replica_endpoints: bool,
    store: &Arc<Mutex<HubStore>>,
    history: &History,
    audiences: &Arc<Mutex<HubAudiences>>,
    acks: &Arc<Mutex<AckStore>>,
    policy_dir: Option<&PathBuf>,
    partial_dir: &Path,
    transfer: &TransferOpts,
    query_timeout: Duration,
    override_cause: Option<&str>,
) -> ReplicationSummary {
    let mut sum = ReplicationSummary {
        peer_name: peer_name.to_string(),
        listed: remote_stamps.len(),
        ..Default::default()
    };

    // Determine which paths need fetching (only where remote beats local).
    let mut needed: Vec<Stamp> = {
        let s = store.lock().await;
        remote_stamps
            .iter()
            .filter(|st| is_synced_path(&st.path) && s.would_store(st))
            .cloned()
            .collect()
    };
    // Policy files first so audience evaluation is up to date for later notes.
    needed.sort_by(|a, b| {
        policy::is_policy_path(&b.path)
            .cmp(&policy::is_policy_path(&a.path))
            .then_with(|| a.path.cmp(&b.path))
    });
    sum.needed = needed.len();

    for stamp in &needed {
        let fetched_ev = if use_replica_endpoints {
            fetch_replica_note(session, peer_name, &stamp.path, query_timeout).await
        } else {
            net::fetch_note(session, &stamp.path, local_name, query_timeout).await
        };
        let ev = match fetched_ev {
            Ok(Some(ev)) => ev,
            Ok(None) => {
                tracing::warn!(
                    "replication from {peer_name}: missing note {} v{}",
                    stamp.path,
                    stamp.version
                );
                sum.failed += 1;
                continue;
            }
            Err(e) => {
                tracing::warn!(
                    "replication from {peer_name}: fetch {} failed: {e}",
                    stamp.path
                );
                sum.failed += 1;
                continue;
            }
        };
        sum.fetched += 1;

        // Refuse secrets in unknown zones (and invalid inline content) before
        // pulling any blob bytes.
        if crate::secret_sync::is_secret_path(&ev.stamp.path) {
            let allowed = {
                let aud = audiences.lock().await;
                let result = if ev.is_blob_ref() {
                    aud.policy.check_secret(&ev.stamp.path, None, false)
                } else {
                    aud.policy.check_secret(
                        &ev.stamp.path,
                        ev.content.as_deref(),
                        !ev.stamp.deleted,
                    )
                };
                crate::secret_sync::allow(&ev.stamp.path, result, "replication")
            };
            if !allowed {
                // Deliberate refusal: don't prevent the standby from finishing.
                continue;
            }
        }

        // Pull blob bytes before offering a blob ref.
        if ev.is_blob_ref() {
            let (have, blobs) = {
                let s = store.lock().await;
                (s.blobs().has(&ev.stamp.sha256), s.blobs().clone())
            };
            if !have {
                let Some(info) = ev.blob else {
                    sum.failed += 1;
                    continue;
                };
                let sha = ev.stamp.sha256.clone();
                let res = if use_replica_endpoints {
                    let src = ReplicaBlobSource::new(
                        session.clone(),
                        peer_name.to_string(),
                        transfer,
                        &ev.stamp.origin,
                        local_name,
                    );
                    blob::fetch_file(&src, partial_dir, &sha, &info, transfer).await
                } else {
                    let src = ZenohSource::for_hub(
                        session.clone(),
                        transfer,
                        &ev.stamp.origin,
                        local_name,
                    );
                    blob::fetch_file(&src, partial_dir, &sha, &info, transfer).await
                };
                match res {
                    Ok(f) => match blobs.put_file(&sha, &f.path, false) {
                        Ok(_) => {
                            f.discard();
                            sum.blobs_pulled += 1;
                        }
                        Err(e) => {
                            tracing::error!(
                                "replication: saving blob {} failed: {e}",
                                &sha[..sha.len().min(8)]
                            );
                            f.discard();
                            sum.failed += 1;
                            continue;
                        }
                    },
                    Err(e) => {
                        tracing::warn!(
                            "replication: pulling blob {} for {} failed: {e}",
                            &sha[..sha.len().min(8)],
                            ev.stamp.path
                        );
                        sum.failed += 1;
                        continue;
                    }
                }
            }
        }

        // Offer into local HubStore (never deletes missing paths).
        let (stored, replaced) = {
            let mut s = store.lock().await;
            if crate::secret_sync::is_secret_path(&ev.stamp.path) {
                let aud = audiences.lock().await;
                if !crate::secret_sync::allow(
                    &ev.stamp.path,
                    aud.policy.check_stored_secret(&ev, &s),
                    "replication",
                ) {
                    continue;
                }
            }
            let replaced = s.stamp(&ev.stamp.path).cloned();
            let res = s.offer(&ev);
            if matches!(res, Ok(true)) {
                let mut aud = audiences.lock().await;
                if policy_dir.is_none() && policy::is_policy_path(&ev.stamp.path) {
                    match Policy::load_from_store(&s) {
                        Ok(pol) => {
                            aud.policy = pol;
                            aud.rebuild_from_store(&s);
                        }
                        Err(e) => {
                            tracing::warn!(
                                "policy reload during replication after {} failed: {e}",
                                ev.stamp.path
                            );
                            aud.on_stored(&ev, &s);
                        }
                    }
                } else {
                    aud.on_stored(&ev, &s);
                }
            }
            (res, replaced)
        };
        match stored {
            Ok(true) => {
                sum.stored += 1;
                let mut entry = HistoryEntry::new(&ev, replaced.as_ref(), now_ms());
                if let Some(c) = override_cause {
                    entry.cause = Some(c.to_string());
                }
                if let Err(e) = history.append(&entry) {
                    tracing::warn!("history append for {} failed: {e}", ev.stamp.path);
                }
                // Backfill prior history for this path so access/revoked checks
                // have full provenance.
                let hist_res = if use_replica_endpoints {
                    fetch_replica_history(session, peer_name, &ev.stamp.path, 200, query_timeout)
                        .await
                } else {
                    net::fetch_history(session, &ev.stamp.path, 200, local_name, query_timeout)
                        .await
                };
                if let Ok(Some(hr)) = hist_res {
                    match history.merge_entries(&ev.stamp.path, &hr.entries) {
                        Ok(n) => sum.history_merged += n,
                        Err(e) => tracing::warn!("history merge for {} failed: {e}", ev.stamp.path),
                    }
                }
            }
            Ok(false) => {}
            Err(e) => {
                tracing::error!("replication store {} failed: {e}", ev.stamp.path);
                sum.failed += 1;
            }
        }
    }

    // Merge ack receipts from peer when using replica endpoints.
    if use_replica_endpoints {
        if let Ok(Some(reply)) = fetch_replica_acks(session, peer_name, query_timeout).await {
            match acks.lock().await.merge(&reply.acks) {
                Ok(n) => sum.acks_merged = n,
                Err(e) => tracing::warn!("ack merge from {peer_name} failed: {e}"),
            }
        }
    }

    // Re-evaluate strict policy status against our store.
    let (pol_ok, pol_files) = {
        let s = store.lock().await;
        let mut aud = audiences.lock().await;
        refresh_policy_strict(&s, &mut aud, policy_dir)
    };
    sum.policy_loaded = pol_ok;
    sum.policy_files = pol_files;
    sum
}

/// Run one replication pass from the primary hub (prefers unfiltered
/// `vault/hub/replica/<primary>`, falling back to `vault/hub/index` for an
/// older primary). Returns `Ok(None)` if no primary answered.
#[allow(clippy::too_many_arguments)]
pub async fn replicate_from_primary(
    session: &Session,
    local_name: &str,
    store: &Arc<Mutex<HubStore>>,
    history: &History,
    audiences: &Arc<Mutex<HubAudiences>>,
    acks: &Arc<Mutex<AckStore>>,
    policy_dir: Option<&PathBuf>,
    partial_dir: &Path,
    transfer: &TransferOpts,
    query_timeout: Duration,
) -> Result<Option<ReplicationSummary>, BoxError> {
    // 1. Prefer unfiltered primary replica endpoint.
    let replicas = discover_replicas(session, query_timeout).await?;
    if let Some(primary) = replicas
        .into_iter()
        .find(|r| r.role == HubRole::Primary.as_str() && r.hub != local_name)
    {
        let sum = replicate_stamps(
            session,
            local_name,
            &primary.hub,
            &primary.stamps,
            true,
            store,
            history,
            audiences,
            acks,
            policy_dir,
            partial_dir,
            transfer,
            query_timeout,
            None,
        )
        .await;
        return Ok(Some(sum));
    }

    // 2. Fallback: older primary answering only vault/hub/index.
    if let Some(idx) = net::fetch_index(session, local_name, query_timeout).await? {
        if idx.hub != local_name {
            let sum = replicate_stamps(
                session,
                local_name,
                &idx.hub,
                &idx.stamps,
                false,
                store,
                history,
                audiences,
                acks,
                policy_dir,
                partial_dir,
                transfer,
                query_timeout,
                None,
            )
            .await;
            return Ok(Some(sum));
        }
    }

    Ok(None)
}

/// Why a standby refused to promote to `Active`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromotionRefusal {
    NoBootstrapMarker,
    MissingPolicy,
    InCooldown { remaining_secs: u64 },
    StaleReplica { age_secs: u64, limit_secs: u64 },
}

impl std::fmt::Display for PromotionRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PromotionRefusal::NoBootstrapMarker => {
                f.write_str("no completed bootstrap marker (replica.json)")
            }
            PromotionRefusal::MissingPolicy => {
                f.write_str("security policy files not loaded (fail-closed: never serve allow-all)")
            }
            PromotionRefusal::InCooldown { remaining_secs } => {
                write!(f, "anti-flap cooldown active ({remaining_secs}s remaining)")
            }
            PromotionRefusal::StaleReplica {
                age_secs,
                limit_secs,
            } => write!(
                f,
                "replica is stale ({age_secs}s since last pass > {limit_secs}s limit and was not continuously mirroring)"
            ),
        }
    }
}

/// Fail-closed check run before transitioning `Passive -> Promoting`.
pub fn check_promotion_allowed(
    opts: &StandbyOpts,
    marker: Option<&ReplicaMarker>,
    policy_loaded_now: bool,
    was_mirroring_until_loss: bool,
    cooldown_remaining: Option<Duration>,
    now_unix_ms: u64,
) -> Result<(), PromotionRefusal> {
    let Some(m) = marker else {
        return Err(PromotionRefusal::NoBootstrapMarker);
    };
    if opts.require_policy && (!m.policy_loaded || !policy_loaded_now) {
        return Err(PromotionRefusal::MissingPolicy);
    }
    if let Some(rem) = cooldown_remaining {
        if !rem.is_zero() {
            return Err(PromotionRefusal::InCooldown {
                remaining_secs: rem.as_secs().max(1),
            });
        }
    }
    let age_ms = now_unix_ms.saturating_sub(m.last_pass_ms);
    let limit_ms = opts.stale_limit.as_millis() as u64;
    if !was_mirroring_until_loss && age_ms > limit_ms {
        return Err(PromotionRefusal::StaleReplica {
            age_secs: age_ms / 1000,
            limit_secs: opts.stale_limit.as_secs(),
        });
    }
    Ok(())
}

/// One-shot liveliness query checking whether `vault/hub/primary` is currently live.
pub async fn primary_token_live(session: &Session, timeout: Duration) -> bool {
    let Ok(replies) = session
        .liveliness()
        .get(crate::presence::HUB_PRIMARY_KEY)
        .timeout(timeout)
        .await
    else {
        return false;
    };
    while let Ok(reply) = replies.recv_async().await {
        if reply.result().is_ok() {
            return true;
        }
    }
    false
}

/// Check whether any remote `vault/hub/presence` liveliness token is currently live.
pub async fn hub_presence_token_live(session: &Session, timeout: Duration) -> bool {
    let Ok(replies) = session
        .liveliness()
        .get(crate::presence::HUB_PRESENCE_KEY)
        .timeout(timeout)
        .await
    else {
        return false;
    };
    while let Ok(reply) = replies.recv_async().await {
        if reply.result().is_ok() {
            return true;
        }
    }
    false
}

/// Pull all winning writes, deletes (tombstones), blobs, history, and acks
/// from every reachable standby hub on `vault/hub/replica/*`.
///
/// Returns `(reconciled_any, had_active_standby, total_stored, total_failed)`.
#[allow(clippy::too_many_arguments)]
pub async fn reconcile_primary_from_standbys(
    session: &Session,
    local_name: &str,
    store: &Arc<Mutex<HubStore>>,
    history: &History,
    audiences: &Arc<Mutex<HubAudiences>>,
    acks: &Arc<Mutex<AckStore>>,
    policy_dir: Option<&PathBuf>,
    partial_dir: &Path,
    transfer: &TransferOpts,
    query_timeout: Duration,
) -> Result<(bool, bool, usize, usize), BoxError> {
    let replicas = discover_replicas(session, query_timeout).await?;
    let standbys: Vec<ReplicaStatus> = replicas
        .into_iter()
        .filter(|r| r.role == HubRole::Standby.as_str() && r.hub != local_name)
        .collect();
    if standbys.is_empty() {
        return Ok((false, false, 0, 0));
    }

    let mut had_active = false;
    let mut total_stored = 0usize;
    let mut total_failed = 0usize;

    for sb in &standbys {
        if sb.serving || sb.state == StandbyState::Active.as_str() {
            had_active = true;
        }
        tracing::info!(
            "primary {local_name}: reconciling from standby {} (state={}, serving={}, entries={}, failover_paths={})",
            sb.hub,
            sb.state,
            sb.serving,
            sb.entry_count,
            sb.failover_paths.len()
        );
        let sum = replicate_stamps(
            session,
            local_name,
            &sb.hub,
            &sb.stamps,
            true,
            store,
            history,
            audiences,
            acks,
            policy_dir,
            partial_dir,
            transfer,
            query_timeout,
            Some(crate::event::cause::STANDBY_RECONCILE),
        )
        .await;
        tracing::info!(
            "primary {local_name}: reconcile from {} done: listed={}, needed={}, stored={}, failed={}, blobs={}, history={}, acks={}",
            sb.hub,
            sum.listed,
            sum.needed,
            sum.stored,
            sum.failed,
            sum.blobs_pulled,
            sum.history_merged,
            sum.acks_merged
        );
        total_stored += sum.stored;
        total_failed += sum.failed;
    }

    Ok((true, had_active, total_stored, total_failed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replica_marker_roundtrip() {
        let t = tempfile::tempdir().unwrap();
        assert!(ReplicaMarker::load(t.path()).is_none());
        let m = ReplicaMarker {
            format: 1,
            last_pass_ms: 1_700_000_000_000,
            primary_name: "box".into(),
            entry_count: 42,
            policy_loaded: true,
            policy_files: 3,
        };
        m.save(t.path()).unwrap();
        assert_eq!(ReplicaMarker::load(t.path()), Some(m));
    }

    #[test]
    fn standby_state_and_role_strings() {
        assert_eq!(HubRole::Primary.as_str(), "primary");
        assert_eq!(HubRole::Standby.as_str(), "standby");
        assert_eq!(StandbyState::Bootstrap.as_str(), "bootstrap");
        assert_eq!(StandbyState::Passive.as_str(), "passive");
        assert_eq!(StandbyState::Promoting.as_str(), "promoting");
        assert_eq!(StandbyState::Active.as_str(), "active");
        assert_eq!(StandbyState::Demoting.as_str(), "demoting");
        assert_eq!(StandbyState::Reconciling.as_str(), "reconciling");
    }

    #[test]
    fn promotion_guard_enforces_marker_policy_cooldown_and_staleness() {
        let opts = StandbyOpts::default();
        let now = 1_700_001_000_000u64;
        let good_marker = ReplicaMarker {
            format: 1,
            last_pass_ms: now - 10_000,
            primary_name: "box".into(),
            entry_count: 10,
            policy_loaded: true,
            policy_files: 2,
        };

        assert_eq!(
            check_promotion_allowed(&opts, None, true, true, None, now),
            Err(PromotionRefusal::NoBootstrapMarker)
        );
        assert_eq!(
            check_promotion_allowed(&opts, Some(&good_marker), false, true, None, now),
            Err(PromotionRefusal::MissingPolicy)
        );
        let no_pol = ReplicaMarker {
            policy_loaded: false,
            ..good_marker.clone()
        };
        assert_eq!(
            check_promotion_allowed(&opts, Some(&no_pol), true, true, None, now),
            Err(PromotionRefusal::MissingPolicy)
        );
        assert_eq!(
            check_promotion_allowed(
                &opts,
                Some(&good_marker),
                true,
                true,
                Some(Duration::from_secs(30)),
                now,
            ),
            Err(PromotionRefusal::InCooldown { remaining_secs: 30 })
        );
        let stale = ReplicaMarker {
            last_pass_ms: now - 700_000, // 700s > 600s default stale_limit
            ..good_marker.clone()
        };
        assert_eq!(
            check_promotion_allowed(&opts, Some(&stale), true, false, None, now),
            Err(PromotionRefusal::StaleReplica {
                age_secs: 700,
                limit_secs: 600,
            })
        );
        // Stale pass is allowed if standby was continuously mirroring until primary disappeared.
        assert!(check_promotion_allowed(&opts, Some(&stale), true, true, None, now).is_ok());
        // Fresh marker + loaded policy + no cooldown passes.
        assert!(check_promotion_allowed(&opts, Some(&good_marker), true, false, None, now).is_ok());
    }
}
