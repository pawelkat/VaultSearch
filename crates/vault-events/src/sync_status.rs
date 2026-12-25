//! Sync status and software inventory nodes for caps v3 (vault-ontology
//! PR #20, slice 7: AgentSyncStatus, HubSyncStatus, SoftwareInventory,
//! InstalledSoftware).
//!
//! The agent keeps a Tracker that the event loop and catch-up update.
//! Each caps query turns it into one AgentSyncStatus node, probes the local
//! programs (vault-events, vault-searchd, the Qwen chat proxy, llama-server)
//! and adds one SoftwareInventory with an InstalledSoftware entry per
//! program it could see. The hub answers its own key
//! (vault/caps/<hub name>-hub) with one HubSyncStatus node.
//!
//! Rules from the ontology: unknown values are omitted, never null; a
//! release is named only when the build carries a clean short git sha; a
//! program whose state is unknown is left out of the inventory.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::caps::ID_BASE;
use crate::event::now_ms;
use crate::state::AgentState;

/// Aborts a spawned task when dropped.
pub struct TaskGuard(pub tokio::task::JoinHandle<()>);

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Why the last catch-up did not finish: vault:SyncErrorReason (a closed
/// list, so a viewer can translate it). The detail is a fixed phrase, never
/// a log line or exception text, so no path or address reaches the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatchUpError {
    /// No hub answered the index query.
    NoHubAnswered,
    /// A catch-up query could not be sent or its reply could not be read.
    ReplyUnreadable,
    /// Applying a fetched note to the vault failed (I/O).
    ApplyFailed,
    /// The agent state file could not be saved.
    StateNotSaved,
    /// Anything else.
    Other,
}

impl CatchUpError {
    /// catchUpErrorReason value (a vault:SyncErrorReason individual).
    pub fn reason(self) -> &'static str {
        match self {
            CatchUpError::NoHubAnswered => "SyncErrorNoHubAnswered",
            CatchUpError::ReplyUnreadable => "SyncErrorReplyUnreadable",
            CatchUpError::ApplyFailed => "SyncErrorApplyFailed",
            CatchUpError::StateNotSaved => "SyncErrorStateNotSaved",
            CatchUpError::Other => "SyncErrorOther",
        }
    }

    /// Fixed detail for catchUpErrorMessage. No / \ = @ or line break.
    pub fn phrase(self) -> &'static str {
        match self {
            CatchUpError::NoHubAnswered => "No hub answered the catch-up query",
            CatchUpError::ReplyUnreadable => "A catch-up query or its reply could not be read",
            CatchUpError::ApplyFailed => "A fetched note could not be written to the vault",
            CatchUpError::StateNotSaved => "The sync state file could not be saved",
            CatchUpError::Other => "Catch-up stopped with an error on this device",
        }
    }

    pub const ALL: [CatchUpError; 5] = [
        CatchUpError::NoHubAnswered,
        CatchUpError::ReplyUnreadable,
        CatchUpError::ApplyFailed,
        CatchUpError::StateNotSaved,
        CatchUpError::Other,
    ];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatchUp {
    Running { done: u64, total: u64 },
    Idle,
    Error(CatchUpError),
}

/// What the agent knows about its own sync right now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentSync {
    pub started_ms: u64,
    pub last_sync_ms: Option<u64>,
    pub last_publish_ms: Option<u64>,
    pub catch_up: CatchUp,
    pub behind_hub: Option<u64>,
    pub pending: Option<u64>,
    pub notes: Option<u64>,
    pub files: Option<u64>,
    /// Reason noted while the current catch-up runs, used if it fails.
    pub noted_error: Option<CatchUpError>,
    /// Local > hub states skipped during the last catch-up (e.g. blocked by
    /// anti-resurrection). Internal/local counter; not advertised in caps v3.
    pub skipped_divergence: u64,
}

impl Default for AgentSync {
    fn default() -> Self {
        AgentSync {
            started_ms: now_ms(),
            last_sync_ms: None,
            last_publish_ms: None,
            // Until the first catch-up ends the agent is catching up.
            catch_up: CatchUp::Running { done: 0, total: 0 },
            behind_hub: None,
            pending: None,
            notes: None,
            files: None,
            noted_error: None,
            skipped_divergence: 0,
        }
    }
}

/// Shared, cheap to clone. A poisoned lock is ignored: status is best effort.
#[derive(Debug, Clone, Default)]
pub struct Tracker(Arc<Mutex<AgentSync>>);

impl Tracker {
    pub fn new() -> Self {
        Self::default()
    }

    fn update(&self, f: impl FnOnce(&mut AgentSync)) {
        if let Ok(mut s) = self.0.lock() {
            f(&mut s);
        }
    }

    pub fn snapshot(&self) -> AgentSync {
        self.0.lock().map(|s| s.clone()).unwrap_or_default()
    }

    pub fn started_ms(&self) -> u64 {
        self.snapshot().started_ms
    }

    pub fn catch_up_started(&self) {
        self.update(|s| {
            s.catch_up = CatchUp::Running { done: 0, total: 0 };
            s.noted_error = None;
        });
    }

    /// Remember why the running catch-up is about to fail (first one wins).
    pub fn note_error(&self, why: CatchUpError) {
        self.update(|s| {
            s.noted_error.get_or_insert(why);
        });
    }

    /// The catch-up returned an error: the noted reason, else Other.
    pub fn catch_up_failed_noted(&self) {
        self.update(|s| {
            let why = s.noted_error.take().unwrap_or(CatchUpError::Other);
            s.catch_up = CatchUp::Error(why);
        });
    }

    pub fn catch_up_progress(&self, done: usize, total: usize) {
        let (done, total) = (done as u64, total as u64);
        self.update(|s| {
            s.catch_up = CatchUp::Running {
                done: done.min(total),
                total,
            }
        });
    }

    pub fn catch_up_finished(&self, failed: usize, at_ms: u64) {
        self.update(|s| {
            s.catch_up = CatchUp::Idle;
            s.behind_hub = Some(failed as u64);
            s.last_sync_ms = Some(at_ms);
        });
    }

    /// Record how many local > hub states were skipped on the last catch-up.
    pub fn set_skipped_divergence(&self, count: u64) {
        self.update(|s| s.skipped_divergence = count);
    }

    pub fn catch_up_failed(&self, why: CatchUpError) {
        self.update(|s| s.catch_up = CatchUp::Error(why));
    }

    /// An incoming change was applied.
    pub fn applied(&self, at_ms: u64) {
        self.update(|s| s.last_sync_ms = Some(at_ms));
    }

    /// A change of this device's own was sent.
    pub fn published(&self, at_ms: u64) {
        self.update(|s| s.last_publish_ms = Some(at_ms));
    }

    pub fn set_pending(&self, n: usize) {
        self.update(|s| s.pending = Some(n as u64));
    }

    /// noteCount / fileCount: synced paths the agent tracks that exist
    /// (deletions left out), so fileCount compares with the hub's liveCount.
    pub fn set_counts(&self, state: &AgentState) {
        let (notes, files) = counts(state);
        self.update(|s| {
            s.notes = Some(notes);
            s.files = Some(files);
        });
    }
}

/// (notes, files) of an agent state, deletions left out.
pub fn counts(state: &AgentState) -> (u64, u64) {
    let mut notes = 0u64;
    let mut files = 0u64;
    for (path, entry) in &state.entries {
        if entry.stamp.deleted {
            continue;
        }
        files += 1;
        if path.ends_with(".md") {
            notes += 1;
        }
    }
    (notes, files)
}

/// RFC 3339 UTC, whole seconds: 2026-12-12T12:05:00Z.
pub fn iso_utc(ms: u64) -> String {
    let secs = (ms / 1000) as i64;
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

fn iri(local: &str) -> String {
    format!("{ID_BASE}{local}")
}

/// vid:<device>-<program>-installed
pub fn installed_iri(device: &str, software: &str) -> String {
    iri(&format!("{device}-{software}-installed"))
}

/// One AgentSyncStatus node (vid:<device>-agent-sync).
pub fn agent_sync_node(
    device: &str,
    s: &AgentSync,
    sync_program: Option<&str>,
    observed_ms: u64,
) -> Value {
    let mut n = Map::new();
    n.insert("@id".into(), json!(iri(&format!("{device}-agent-sync"))));
    n.insert("@type".into(), json!("AgentSyncStatus"));
    n.insert("label".into(), json!(format!("Vault sync on {device}")));
    n.insert("snapshotOf".into(), json!(iri(&format!("{device}-agent"))));
    n.insert("publishedOn".into(), json!(iri(device)));
    if let Some(p) = sync_program {
        n.insert("syncProgram".into(), json!(p));
    }
    n.insert("observedAt".into(), json!(iso_utc(observed_ms)));
    if let Some(t) = s.last_sync_ms {
        n.insert("lastSyncAt".into(), json!(iso_utc(t)));
    }
    if let Some(t) = s.last_publish_ms {
        n.insert("lastPublishAt".into(), json!(iso_utc(t)));
    }
    match s.catch_up {
        CatchUp::Idle => {
            n.insert("catchUpState".into(), json!("CatchUpIdle"));
        }
        CatchUp::Running { done, total } => {
            n.insert("catchUpState".into(), json!("CatchUpRunning"));
            n.insert("catchUpDone".into(), json!(done.min(total)));
            n.insert("catchUpTotal".into(), json!(total));
        }
        CatchUp::Error(why) => {
            n.insert("catchUpState".into(), json!("CatchUpError"));
            n.insert("catchUpErrorReason".into(), json!(why.reason()));
            n.insert("catchUpErrorMessage".into(), json!(why.phrase()));
        }
    }
    let counts = [
        ("behindHubCount", s.behind_hub),
        ("pendingChangeCount", s.pending),
        ("noteCount", s.notes),
        ("fileCount", s.files),
    ];
    for (k, v) in counts {
        if let Some(v) = v {
            n.insert(k.into(), json!(v));
        }
    }
    Value::Object(n)
}

/// What the hub reports about its store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HubStatus {
    pub format: u32,
    pub hub: String,
    pub build: String,
    pub stored: u64,
    pub live: u64,
    #[serde(default)]
    pub last_stored_ms: Option<u64>,
}

/// One HubSyncStatus node (vid:<hub>-hub-sync, published on vid:<hub>).
/// No syncProgram: the hub document carries no software inventory, because
/// the box agent already publishes vid:<device>-software for that device.
pub fn hub_sync_node(h: &HubStatus, observed_ms: u64) -> Value {
    let mut n = Map::new();
    n.insert("@id".into(), json!(iri(&format!("{}-hub-sync", h.hub))));
    n.insert("@type".into(), json!("HubSyncStatus"));
    n.insert(
        "label".into(),
        json!(format!("Vault storage on the {} hub", h.hub)),
    );
    n.insert("snapshotOf".into(), json!(iri(&format!("{}-hub", h.hub))));
    n.insert("publishedOn".into(), json!(iri(&h.hub)));
    n.insert("observedAt".into(), json!(iso_utc(observed_ms)));
    if let Some(t) = h.last_stored_ms {
        n.insert("lastSyncAt".into(), json!(iso_utc(t)));
    }
    let live = h.live.min(h.stored);
    n.insert("storedCount".into(), json!(h.stored));
    n.insert("liveCount".into(), json!(live));
    n.insert("tombstoneCount".into(), json!(h.stored - live));
    Value::Object(n)
}

/// One program seen on this device.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Installed {
    /// vault:Software local name: vault-events, vault-searchd,
    /// qwen-chat-proxy, llama-server, vaulthome.
    pub software: &'static str,
    /// SoftwareRelease local name (release-vault-searchd-f10d3a4).
    pub release: Option<String>,
    pub running: bool,
    pub started_ms: Option<u64>,
}

/// SoftwareInventory plus its InstalledSoftware entries, sorted by program.
/// Empty when nothing is known (the ontology says: publish no inventory).
pub fn inventory_nodes(device: &str, entries: &[Installed], observed_ms: u64) -> Vec<Value> {
    if entries.is_empty() {
        return Vec::new();
    }
    let mut entries: Vec<&Installed> = entries.iter().collect();
    entries.sort_by_key(|e| e.software);
    entries.dedup_by_key(|e| e.software);
    let ids: Vec<String> = entries
        .iter()
        .map(|e| installed_iri(device, e.software))
        .collect();
    let mut out = vec![json!({
        "@id": iri(&format!("{device}-software")),
        "@type": "SoftwareInventory",
        "label": format!("Installed software on {device}"),
        "snapshotOf": iri(device),
        "publishedOn": iri(device),
        "observedAt": iso_utc(observed_ms),
        "installedSoftware": ids,
    })];
    for (e, id) in entries.iter().zip(ids) {
        let mut n = Map::new();
        n.insert("@id".into(), json!(id));
        n.insert("@type".into(), json!("InstalledSoftware"));
        n.insert("installedOn".into(), json!(iri(device)));
        n.insert("software".into(), json!(iri(e.software)));
        if let Some(r) = &e.release {
            n.insert("release".into(), json!(iri(r)));
        }
        n.insert("running".into(), json!(e.running));
        if e.running {
            if let Some(t) = e.started_ms {
                n.insert("startedAt".into(), json!(iso_utc(t)));
            }
        }
        out.push(Value::Object(n));
    }
    out
}

/// release-<program>-<sha> from a build string ending in +<short sha>
/// (vault-events 0.1.0+f10d3a4, 0.1.0+f10d3a4). A dirty or unknown build
/// names no release.
pub fn release_from_build(program: &str, build: &str) -> Option<String> {
    let sha = build.trim().rsplit_once('+')?.1;
    let ok = (7..=40).contains(&sha.len())
        && sha
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    ok.then(|| format!("release-{program}-{sha}"))
}

/// release-llama-server-b<build> from /props build_info (b12977-1579b0254).
pub fn llama_release(build_info: &str) -> Option<String> {
    let build = build_info.trim().split('-').next()?;
    let digits = build.strip_prefix('b')?;
    (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
        .then(|| format!("release-llama-server-{build}"))
}

/// Where to look for the local programs.
#[derive(Debug, Clone)]
pub struct SoftwareProbe {
    pub llama_url: String,
    pub search_socket: PathBuf,
    /// Loopback URL of the Qwen chat proxy (http://127.0.0.1:8082).
    pub proxy_url: String,
    /// The host advertises the vault search provider (--caps-endpoint), so
    /// vault-searchd, the chat proxy and llama-server are expected there:
    /// one that does not answer is listed as stopped. Elsewhere a program
    /// that does not answer is left out (not installed, or unknown).
    pub expect_search_stack: bool,
    pub timeout: Duration,
    /// When this vault-events process started.
    pub started_ms: u64,
}

pub const DEFAULT_PROXY_URL: &str = "http://127.0.0.1:8082";

/// Probe each program. Blocking: call from spawn_blocking.
pub fn probe_software(p: &SoftwareProbe) -> Vec<Installed> {
    let mut out = vec![Installed {
        software: "vault-events",
        release: release_from_build("vault-events", &crate::net::build_version()),
        running: true,
        started_ms: Some(p.started_ms),
    }];
    let expected = p.expect_search_stack;
    let mut push = |software: &'static str, seen: Option<Option<String>>| match seen {
        Some(release) => out.push(Installed {
            software,
            release,
            running: true,
            started_ms: None,
        }),
        None if expected => out.push(Installed {
            software,
            release: None,
            running: false,
            started_ms: None,
        }),
        None => {}
    };
    push(
        "vault-searchd",
        searchd_build(&p.search_socket, p.timeout)
            .map(|b| b.and_then(|b| release_from_build("vault-searchd", &b))),
    );
    push("qwen-chat-proxy", proxy_build(&p.proxy_url, p.timeout));
    push("llama-server", llama_build(&p.llama_url, p.timeout));
    out
}

/// None: not answering. Some(build): answering, build if it reports one.
pub fn searchd_build(socket: &std::path::Path, timeout: Duration) -> Option<Option<String>> {
    let mut stream = UnixStream::connect(socket).ok()?;
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));
    if stream.write_all(b"{\"op\":\"status\"}\n").is_err() {
        return Some(None);
    }
    let mut line = String::new();
    if BufReader::new(&stream).read_line(&mut line).is_err() {
        return Some(None);
    }
    let build = serde_json::from_str::<Value>(&line)
        .ok()
        .and_then(|v| v.get("build").and_then(Value::as_str).map(str::to_string));
    Some(build)
}

/// None: no HTTP answer. Some(release) when it answered.
fn proxy_build(url: &str, timeout: Duration) -> Option<Option<String>> {
    let reply = crate::caps::http_get(&crate::caps::join_url(url, "/health"), timeout).ok()?;
    let build = serde_json::from_slice::<Value>(&reply.body)
        .ok()
        .and_then(|v| v.get("build").and_then(Value::as_str).map(str::to_string));
    Some(build.and_then(|b| release_from_build("qwen-chat-proxy", &b)))
}

fn llama_build(url: &str, timeout: Duration) -> Option<Option<String>> {
    crate::caps::http_get(&crate::caps::join_url(url, "/health"), timeout).ok()?;
    let release = crate::caps::http_get(&crate::caps::join_url(url, "/props"), timeout)
        .ok()
        .filter(|r| r.status == 200)
        .and_then(|r| serde_json::from_slice::<Value>(&r.body).ok())
        .and_then(|v| {
            v.get("build_info")
                .and_then(Value::as_str)
                .map(llama_release)
        })
        .flatten();
    Some(release)
}

/// What a caps reply of the agent adds: sync status plus software inventory.
#[derive(Debug, Clone)]
pub struct StatusSource {
    pub device: String,
    pub tracker: Tracker,
    pub software: SoftwareProbe,
}

/// Nodes for one caps reply. Blocking probes run on the blocking pool.
pub async fn agent_nodes(src: &StatusSource) -> Vec<Value> {
    let probe = src.software.clone();
    let entries = tokio::task::spawn_blocking(move || probe_software(&probe))
        .await
        .unwrap_or_default();
    let now = now_ms();
    let program = entries
        .iter()
        .any(|e| e.software == "vault-events")
        .then(|| installed_iri(&src.device, "vault-events"));
    let mut nodes = vec![agent_sync_node(
        &src.device,
        &src.tracker.snapshot(),
        program.as_deref(),
        now,
    )];
    nodes.extend(inventory_nodes(&src.device, &entries, now));
    nodes
}

/// Appends agent_nodes to the document's @graph.
pub async fn append_agent_nodes(doc: &mut Value, src: Option<&StatusSource>) {
    let Some(src) = src else { return };
    let nodes = agent_nodes(src).await;
    if let Some(graph) = doc.get_mut("@graph").and_then(Value::as_array_mut) {
        graph.extend(nodes);
    }
}

/// Caps document the hub serves on vault/caps/<hub>-hub.
pub fn hub_caps_document(h: &HubStatus, observed_ms: u64) -> Value {
    json!({
        "@context": crate::caps::CONTEXT_URL,
        "schemaVersion": crate::caps::SCHEMA_VERSION,
        "@graph": [hub_sync_node(h, observed_ms)],
    })
}

/// vault/caps/<hub>-hub
pub fn hub_caps_key(hub: &str) -> String {
    crate::caps::caps_key(&format!("{hub}-hub"))
}

/// Answer vault/caps/<hub>-hub with one HubSyncStatus node, read from the
/// store on each query. None when the hub name is not a caps device id.
pub async fn serve_hub(
    session: &zenoh::Session,
    name: &str,
    build: String,
    store: Arc<tokio::sync::Mutex<crate::store::HubStore>>,
) -> Result<Option<TaskGuard>, crate::net::BoxError> {
    if !crate::caps::device_id_ok(name) {
        tracing::warn!("hub name {name:?} is not a caps device id; no hub caps");
        return Ok(None);
    }
    let key = hub_caps_key(name);
    let queryable = session.declare_queryable(&key).complete(true).await?;
    let hub = name.to_string();
    let reply_key = key.clone();
    let task = tokio::spawn(async move {
        while let Ok(query) = queryable.recv_async().await {
            let status = {
                let s = store.lock().await;
                HubStatus {
                    format: 1,
                    hub: hub.clone(),
                    build: build.clone(),
                    stored: s.len() as u64,
                    live: s.live_count() as u64,
                    last_stored_ms: s.last_stored_ms(),
                }
            };
            let doc = hub_caps_document(&status, now_ms());
            let body = serde_json::to_vec(&doc).unwrap_or_default();
            let _ = query.reply(reply_key.clone(), body).await;
        }
    });
    tracing::info!("caps queryable {key} (HubSyncStatus)");
    Ok(Some(TaskGuard(task)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::Stamp;
    use crate::state::Entry;

    fn wrap(nodes: Vec<Value>) -> Value {
        json!({
            "@context": crate::caps::CONTEXT_URL,
            "schemaVersion": crate::caps::SCHEMA_VERSION,
            "@graph": nodes,
        })
    }

    fn entries() -> Vec<Installed> {
        vec![
            Installed {
                software: "vault-events",
                release: Some("release-vault-events-4827632".into()),
                running: true,
                started_ms: Some(1_765_537_200_000),
            },
            Installed {
                software: "vault-searchd",
                release: release_from_build("vault-searchd", "vault-searchd 0.1.0+f10d3a4"),
                running: true,
                started_ms: None,
            },
            Installed {
                software: "qwen-chat-proxy",
                release: None,
                running: false,
                started_ms: Some(1),
            },
            Installed {
                software: "llama-server",
                release: llama_release("b12977-1579b0254"),
                running: true,
                started_ms: None,
            },
        ]
    }

    #[test]
    fn iso_utc_formats_rfc3339() {
        assert_eq!(iso_utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(iso_utc(1_765_541_100_000), "2025-12-12T12:05:00Z");
    }

    #[test]
    fn releases_need_a_clean_sha_or_a_llama_build() {
        assert_eq!(
            release_from_build("vault-searchd", "vault-searchd 0.1.0+f10d3a4").as_deref(),
            Some("release-vault-searchd-f10d3a4")
        );
        assert_eq!(
            release_from_build("vault-events", "0.1.0+f10d3a4-dirty"),
            None
        );
        assert_eq!(release_from_build("vault-events", "0.1.0+unknown"), None);
        assert_eq!(release_from_build("vault-events", "0.1.0"), None);
        assert_eq!(
            llama_release("b12977-1579b0254").as_deref(),
            Some("release-llama-server-b12977")
        );
        assert_eq!(llama_release("1.1.1-dev"), None);
    }

    #[test]
    fn agent_sync_in_each_state_is_valid_caps_v2() {
        let device = "towerx";
        let inv = inventory_nodes(device, &entries(), 1_765_541_100_000);
        let program = installed_iri(device, "vault-events");
        for state in [CatchUp::Idle, CatchUp::Running { done: 5, total: 3 }]
            .into_iter()
            .chain(CatchUpError::ALL.map(CatchUp::Error))
        {
            let s = AgentSync {
                started_ms: 1,
                last_sync_ms: Some(1_765_541_000_000),
                last_publish_ms: None,
                catch_up: state,
                behind_hub: Some(0),
                pending: Some(2),
                notes: Some(806),
                files: Some(1169),
                noted_error: None,
                skipped_divergence: 2,
            };
            let mut nodes = vec![agent_sync_node(
                device,
                &s,
                Some(&program),
                1_765_541_100_000,
            )];
            nodes.extend(inv.clone());
            let doc = wrap(nodes);
            vault_doorbell::validate_caps(&doc)
                .unwrap_or_else(|e| panic!("{state:?}: {e}\n{doc:#}"));
            let n = &doc["@graph"][0];
            assert!(n.get("lastPublishAt").is_none(), "unknown is omitted");
            if let CatchUp::Running { .. } = state {
                assert_eq!(n["catchUpDone"], 3, "done is never above total");
            }
        }
    }

    #[test]
    fn inventory_is_sorted_and_stopped_entries_have_no_start() {
        let nodes = inventory_nodes("s24", &entries(), 0);
        assert_eq!(nodes.len(), 5);
        let ids: Vec<&str> = nodes[0]["installedSoftware"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert!(ids[0].ends_with("s24-llama-server-installed"));
        assert!(ids[1].ends_with("s24-qwen-chat-proxy-installed"));
        let proxy = &nodes[2];
        assert_eq!(proxy["running"], false);
        assert!(proxy.get("startedAt").is_none());
        assert!(proxy.get("release").is_none(), "never invented");
        assert!(inventory_nodes("s24", &[], 0).is_empty());
    }

    #[test]
    fn hub_document_is_valid_and_counts_add_up() {
        let h = HubStatus {
            format: 1,
            hub: "box".into(),
            build: "vault-events 0.1.0+4827632".into(),
            stored: 1327,
            live: 1169,
            last_stored_ms: Some(1_765_541_092_000),
        };
        let doc = hub_caps_document(&h, 1_765_541_110_000);
        vault_doorbell::validate_caps(&doc).unwrap_or_else(|e| panic!("{e}\n{doc:#}"));
        let n = &doc["@graph"][0];
        assert_eq!(n["@id"], iri("box-hub-sync"));
        assert_eq!(n["publishedOn"], iri("box"));
        assert_eq!(n["tombstoneCount"], 158);
        assert_eq!(hub_caps_key("box"), "vault/caps/box-hub");
    }

    #[test]
    fn counts_skip_deletions() {
        let mut st = AgentState::new("t", std::path::Path::new("/v"));
        for (p, del) in [("a.md", false), ("b.md", true), ("c.png", false)] {
            let stamp: Stamp = serde_json::from_value(json!({
                "path": p, "version": 1, "ts_ms": 1, "origin": "t",
                "deleted": del, "sha256": if del { "" } else { "ab" },
            }))
            .unwrap();
            st.entries.insert(
                p.into(),
                Entry {
                    stamp,
                    mtime_ms: None,
                    size: None,
                },
            );
        }
        assert_eq!(counts(&st), (1, 2));
    }

    #[test]
    fn tracker_moves_through_a_catch_up() {
        let t = Tracker::new();
        assert!(matches!(t.snapshot().catch_up, CatchUp::Running { .. }));
        t.catch_up_progress(1, 4);
        assert_eq!(
            t.snapshot().catch_up,
            CatchUp::Running { done: 1, total: 4 }
        );
        t.catch_up_finished(1, 99);
        let s = t.snapshot();
        assert_eq!(s.catch_up, CatchUp::Idle);
        assert_eq!((s.behind_hub, s.last_sync_ms), (Some(1), Some(99)));
        t.catch_up_failed(CatchUpError::NoHubAnswered);
        assert_eq!(
            t.snapshot().catch_up,
            CatchUp::Error(CatchUpError::NoHubAnswered)
        );
        t.catch_up_started();
        t.note_error(CatchUpError::StateNotSaved);
        t.note_error(CatchUpError::Other);
        t.catch_up_failed_noted();
        assert_eq!(
            t.snapshot().catch_up,
            CatchUp::Error(CatchUpError::StateNotSaved),
            "first noted reason wins"
        );
        t.catch_up_started();
        t.catch_up_failed_noted();
        assert_eq!(t.snapshot().catch_up, CatchUp::Error(CatchUpError::Other));
        assert_eq!(t.snapshot().last_sync_ms, Some(99), "kept after an error");
    }

    #[test]
    fn searchd_build_reads_the_status_reply() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("s.sock");
        let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
        let h = std::thread::spawn(move || {
            let (s, _) = listener.accept().unwrap();
            let mut line = String::new();
            BufReader::new(&s).read_line(&mut line).unwrap();
            assert_eq!(line.trim(), "{\"op\":\"status\"}");
            (&s).write_all(b"{\"ok\":true,\"build\":\"vault-searchd 0.1.0+abcdef1\"}\n")
                .unwrap();
        });
        let got = searchd_build(&sock, Duration::from_secs(2));
        h.join().unwrap();
        assert_eq!(got, Some(Some("vault-searchd 0.1.0+abcdef1".into())));
        assert_eq!(
            searchd_build(&dir.path().join("none"), Duration::from_millis(100)),
            None
        );
    }
}
