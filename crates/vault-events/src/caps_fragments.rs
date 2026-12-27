//! Caps fragments from local programs (`--caps-dir`, default
//! `~/.config/vault-events/caps.d`).
//!
//! vault-events is the only process that answers `vault/caps/<device>`.
//! Another program on the same device that wants to be advertised (the
//! Strands coding agent, `strands-agent caps --write`) drops a caps v3
//! fragment there instead of declaring its own queryable. A fragment is a
//! complete caps v3 document (`@context`, `schemaVersion: 3`, `@graph`); its
//! nodes are appended to every caps reply, after the built-in nodes and
//! before the `ZenohSession` node.
//!
//! Nothing here knows about any one program. The rules are:
//!
//! - Only `*.json` files, not starting with `.` (writers rename a dot temp
//!   file into place), at most [`MAX_FILE_BYTES`], at most [`MAX_FILES`],
//!   read in file-name order on every query.
//! - A file must parse, have `schemaVersion` 3 and a non-empty `@graph`, and
//!   pass `vault_doorbell::validate_caps` (the bundled caps v3 schema).
//! - Every node must have an allowed `@type` ([`ALLOWED_TYPES`]) and belong to
//!   this device. `ChatProvider`, `SearchIndex`, `CodingAgent`, `ChatModel`,
//!   `WorkerRuntime` and `WorkerSnapshot` belong here when `hostedOn` is this
//!   device, or `publishedOn` is. Camera fragments (`Place`, `Camera`,
//!   `CameraStream`, plain `Device`, `Software`, `SoftwareRelease`, and a
//!   standalone camera whose `@type` is `["Device", "Camera"]`) belong here
//!   by reference inside the same fragment; see [`check_graph`].
//! - One bad node rejects the whole file. A rejected file is skipped, and
//!   logged once per (file, mtime); the reply is still served.
//! - Stale: a file not rewritten for `live_secs` loses its live values
//!   ([`LIVE_KEYS`]); the static description stays.
//! - Duplicate `@id`: the built-in node wins, then the first fragment.

use std::collections::{BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use serde_json::Value;

#[cfg(test)]
use crate::caps::CONTEXT_URL;
use crate::caps::{ID_BASE, SCHEMA_VERSION};
#[cfg(test)]
use serde_json::json;

pub const MAX_FILE_BYTES: u64 = 64 * 1024;
pub const MAX_FILES: usize = 32;
/// Default for `--caps-fragment-live-secs`.
pub const DEFAULT_LIVE_SECS: u64 = 180;
/// Node types a fragment may contribute. Not `ZenohSession` (vault-events'
/// own). `Device` is the plain device node of a camera fragment, not a Zorg
/// member (`@type` array of `Device` plus a nature and a role class).
pub const ALLOWED_TYPES: &[&str] = &[
    "ChatProvider",
    "SearchIndex",
    "CodingAgent",
    "ChatModel",
    "WorkerRuntime",
    "WorkerSnapshot",
    "Place",
    "Camera",
    "CameraStream",
    "Device",
    "Software",
    "SoftwareRelease",
];
/// Types that still use the `hostedOn` / `publishedOn` ownership rule.
const HOSTED_TYPES: &[&str] = &[
    "ChatProvider",
    "SearchIndex",
    "CodingAgent",
    "ChatModel",
    "WorkerRuntime",
    "WorkerSnapshot",
];
/// Values that describe the moment, dropped from a stale fragment.
pub const LIVE_KEYS: &[&str] = &[
    "ready",
    "activeSessions",
    "nCtx",
    "maxTokensSuggest",
    "servesModel",
];

/// `$XDG_CONFIG_HOME/vault-events/caps.d`, else `~/.config/vault-events/caps.d`.
pub fn default_dir() -> Option<PathBuf> {
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")))?;
    Some(base.join("vault-events").join("caps.d"))
}

/// A file and its mtime: a rejection is logged once per version.
type FileVersion = (PathBuf, Option<SystemTime>);

/// One drop-in directory. Cheap to clone; clones share the warn-once set.
#[derive(Debug, Clone)]
pub struct FragmentDir {
    pub dir: PathBuf,
    pub device: String,
    pub live_after: Duration,
    warned: Arc<Mutex<HashSet<FileVersion>>>,
}

/// What one read of the directory produced.
#[derive(Debug, Default)]
pub struct Loaded {
    /// Accepted nodes, in file order, live keys stripped where stale.
    pub nodes: Vec<Value>,
    /// Accepted file names.
    pub files: Vec<String>,
    /// File names whose live values were stripped.
    pub stale: Vec<String>,
    /// Rejected files and why.
    pub rejected: Vec<(String, String)>,
}

impl FragmentDir {
    pub fn new(dir: PathBuf, device: &str, live_after: Duration) -> Self {
        Self {
            dir,
            device: device.to_owned(),
            live_after,
            warned: Arc::default(),
        }
    }

    /// Reads the directory now. Rejections are logged once per file version.
    pub fn load(&self) -> Loaded {
        let loaded = load_dir(&self.dir, &self.device, self.live_after, SystemTime::now());
        if !loaded.rejected.is_empty() {
            let mut warned = self.warned.lock().unwrap_or_else(|e| e.into_inner());
            for (name, why) in &loaded.rejected {
                let path = self.dir.join(name);
                let mtime = std::fs::metadata(&path).and_then(|m| m.modified()).ok();
                if warned.insert((path, mtime)) {
                    tracing::warn!("caps fragment {name} skipped: {why}");
                }
            }
        }
        loaded
    }

    /// [`load`](Self::load) off the async runtime.
    pub async fn load_async(&self) -> Loaded {
        let this = self.clone();
        tokio::task::spawn_blocking(move || this.load())
            .await
            .unwrap_or_default()
    }
}

/// Reads every fragment in `dir` as of `now`. A missing directory is empty.
pub fn load_dir(dir: &Path, device: &str, live_after: Duration, now: SystemTime) -> Loaded {
    let mut out = Loaded::default();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return out;
    };
    let mut names: Vec<String> = entries
        .filter_map(|e| e.ok())
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|n| !n.starts_with('.') && n.ends_with(".json"))
        .collect();
    names.sort();
    if names.len() > MAX_FILES {
        for name in names.split_off(MAX_FILES) {
            out.rejected
                .push((name, format!("more than {MAX_FILES} fragment files")));
        }
    }
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for name in names {
        let path = dir.join(&name);
        match read_fragment(&path, device, live_after, now) {
            Ok((nodes, stale)) => {
                if let Some(dup) = nodes
                    .iter()
                    .filter_map(node_id)
                    .find(|id| seen.contains(*id))
                {
                    out.rejected.push((
                        name,
                        format!("@id {dup} already given by an earlier fragment"),
                    ));
                    continue;
                }
                seen.extend(nodes.iter().filter_map(node_id).map(str::to_owned));
                if stale {
                    out.stale.push(name.clone());
                }
                out.nodes.extend(nodes);
                out.files.push(name);
            }
            Err(why) => out.rejected.push((name, why)),
        }
    }
    out
}

fn node_id(node: &Value) -> Option<&str> {
    node.get("@id").and_then(Value::as_str)
}

/// One file: its nodes and whether its live values were stripped.
fn read_fragment(
    path: &Path,
    device: &str,
    live_after: Duration,
    now: SystemTime,
) -> Result<(Vec<Value>, bool), String> {
    let meta = std::fs::metadata(path).map_err(|e| e.to_string())?;
    if !meta.is_file() {
        return Err("not a regular file".into());
    }
    if meta.len() > MAX_FILE_BYTES {
        return Err(format!("larger than {MAX_FILE_BYTES} bytes"));
    }
    let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
    let mut doc: Value = serde_json::from_slice(&bytes).map_err(|e| format!("not JSON: {e}"))?;
    if doc.get("schemaVersion").and_then(Value::as_u64) != Some(SCHEMA_VERSION) {
        return Err(format!("schemaVersion is not {SCHEMA_VERSION}"));
    }
    match doc.get("@graph").and_then(Value::as_array) {
        Some(g) if !g.is_empty() => {}
        _ => return Err("@graph is missing or empty".into()),
    }
    vault_doorbell::validate_caps(&doc).map_err(|e| format!("not caps v3: {e}"))?;
    let device_iri = format!("{ID_BASE}{device}");
    let graph = doc["@graph"].as_array().cloned().unwrap_or_default();
    check_graph(&graph, device, &device_iri)?;
    let age = meta
        .modified()
        .ok()
        .and_then(|m| now.duration_since(m).ok())
        .unwrap_or_default();
    let stale = age > live_after;
    if stale {
        for node in doc["@graph"].as_array_mut().into_iter().flatten() {
            if let Some(obj) = node.as_object_mut() {
                for key in LIVE_KEYS {
                    obj.remove(*key);
                }
            }
        }
        // Still valid without them (they are optional); check anyway.
        vault_doorbell::validate_caps(&doc).map_err(|e| format!("invalid once stale: {e}"))?;
    }
    let Value::Array(nodes) = doc["@graph"].take() else {
        return Err("@graph is not an array".into());
    };
    Ok((nodes, stale))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NodeKind {
    Hosted,
    Place,
    Device,
    BuiltInCamera,
    StandaloneCamera,
    CameraStream,
    Software,
    SoftwareRelease,
}

/// `@type` as a string, or as the standalone-camera array `["Device", "Camera"]`
/// (either order). Any other array is rejected, including a Zorg member node
/// and an array that mixes an allowed type with a forbidden one.
fn node_kind(node: &Value) -> Result<NodeKind, String> {
    let id = node_id(node).unwrap_or("?");
    match node.get("@type") {
        Some(Value::String(ty)) => {
            if !ALLOWED_TYPES.contains(&ty.as_str()) {
                return Err(format!(
                    "node {id}: @type {ty:?} is not accepted from a fragment"
                ));
            }
            Ok(match ty.as_str() {
                "Place" => NodeKind::Place,
                "Device" => NodeKind::Device,
                "Camera" => NodeKind::BuiltInCamera,
                "CameraStream" => NodeKind::CameraStream,
                "Software" => NodeKind::Software,
                "SoftwareRelease" => NodeKind::SoftwareRelease,
                other if HOSTED_TYPES.contains(&other) => NodeKind::Hosted,
                _ => {
                    return Err(format!(
                        "node {id}: @type {ty:?} is not accepted from a fragment"
                    ));
                }
            })
        }
        Some(Value::Array(items)) => {
            let types: Option<Vec<&str>> = items.iter().map(Value::as_str).collect();
            let Some(types) = types else {
                return Err(format!(
                    "node {id}: @type {items:?} is not accepted from a fragment"
                ));
            };
            let standalone = types.len() == 2
                && types.contains(&"Device")
                && types.contains(&"Camera")
                && types[0] != types[1];
            if standalone {
                Ok(NodeKind::StandaloneCamera)
            } else {
                Err(format!(
                    "node {id}: @type {types:?} is not accepted from a fragment"
                ))
            }
        }
        other => Err(format!(
            "node {id}: @type {other:?} is not accepted from a fragment"
        )),
    }
}

fn hosted_owned(node: &Value, device: &str, device_iri: &str) -> bool {
    let hosted = node.get("hostedOn");
    let published = node.get("publishedOn").and_then(Value::as_str);
    match (hosted, published) {
        (Some(h), _) => {
            h.get("deviceId").and_then(Value::as_str) == Some(device)
                && h.get("@id").and_then(Value::as_str) == Some(device_iri)
                && published.is_none_or(|p| p == device_iri)
        }
        (None, Some(p)) => p == device_iri,
        (None, None) => false,
    }
}

/// One IRI or an array of IRIs.
fn iri_values(node: &Value, key: &str) -> Vec<String> {
    match node.get(key) {
        Some(Value::String(s)) => vec![s.clone()],
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        _ => Vec::new(),
    }
}

fn mentions(node: &Value, key: &str, device_iri: &str) -> bool {
    iri_values(node, key).iter().any(|v| v == device_iri)
}

/// Every node must be an allowed type and belong to this device.
///
/// Hosted types keep `hostedOn` / `publishedOn`. Camera-fragment types are
/// owned by reference, computed as a fixed point over the fragment so a
/// chain does not depend on `@graph` order:
///
/// - `CameraStream`: `servedBy` is this device, or `proxiedBy` contains it.
/// - built-in `Camera`: `builtInto` is this device, or an owned stream's `streamOf`.
/// - standalone `["Device", "Camera"]`: `@id` is this device, or an owned stream's `streamOf`.
/// - plain `Device`: `@id` is this device, or an owned stream or camera names it
///   (`servedBy`, `proxiedBy`, `builtInto`).
/// - `Place`: an owned node names it (`locatedIn`, `plannedSubnetRouterFor`),
///   or an owned place names it with `withinPlace` (transitive).
/// - `Software` / `SoftwareRelease`: an owned stream names it (`streamSoftware`,
///   `streamRelease`), or an owned release names the software with `releaseOf`.
///
/// One unowned or disallowed node rejects the whole file.
fn check_graph(graph: &[Value], device: &str, device_iri: &str) -> Result<(), String> {
    let mut kinds = Vec::with_capacity(graph.len());
    for node in graph {
        kinds.push(node_kind(node)?);
    }
    let mut owned = vec![false; graph.len()];
    for (i, node) in graph.iter().enumerate() {
        owned[i] = match kinds[i] {
            NodeKind::Hosted => {
                if !hosted_owned(node, device, device_iri) {
                    let id = node_id(node).unwrap_or("?");
                    return Err(format!(
                        "node {id}: not hostedOn or publishedOn this device ({device})"
                    ));
                }
                true
            }
            NodeKind::CameraStream => {
                node.get("servedBy").and_then(Value::as_str) == Some(device_iri)
                    || mentions(node, "proxiedBy", device_iri)
            }
            NodeKind::BuiltInCamera => {
                node.get("builtInto").and_then(Value::as_str) == Some(device_iri)
            }
            NodeKind::StandaloneCamera | NodeKind::Device => node_id(node) == Some(device_iri),
            NodeKind::Place | NodeKind::Software | NodeKind::SoftwareRelease => false,
        };
    }

    loop {
        let mut stream_of = HashSet::new();
        let mut device_refs = HashSet::new();
        let mut place_refs = HashSet::new();
        let mut software_refs = HashSet::new();
        let mut release_refs = HashSet::new();
        for (i, node) in graph.iter().enumerate() {
            if !owned[i] {
                continue;
            }
            match kinds[i] {
                NodeKind::CameraStream => {
                    stream_of.extend(iri_values(node, "streamOf"));
                    device_refs.extend(iri_values(node, "servedBy"));
                    device_refs.extend(iri_values(node, "proxiedBy"));
                    software_refs.extend(iri_values(node, "streamSoftware"));
                    release_refs.extend(iri_values(node, "streamRelease"));
                }
                NodeKind::BuiltInCamera | NodeKind::StandaloneCamera => {
                    device_refs.extend(iri_values(node, "builtInto"));
                }
                NodeKind::SoftwareRelease => {
                    software_refs.extend(iri_values(node, "releaseOf"));
                }
                _ => {}
            }
            place_refs.extend(iri_values(node, "locatedIn"));
            place_refs.extend(iri_values(node, "plannedSubnetRouterFor"));
            if kinds[i] == NodeKind::Place {
                place_refs.extend(iri_values(node, "withinPlace"));
            }
        }
        let mut changed = false;
        for (i, node) in graph.iter().enumerate() {
            if owned[i] {
                continue;
            }
            let Some(id) = node_id(node) else {
                continue;
            };
            let now = match kinds[i] {
                NodeKind::BuiltInCamera | NodeKind::StandaloneCamera => stream_of.contains(id),
                NodeKind::Device => device_refs.contains(id),
                NodeKind::Place => place_refs.contains(id),
                NodeKind::Software => software_refs.contains(id),
                NodeKind::SoftwareRelease => release_refs.contains(id),
                NodeKind::Hosted | NodeKind::CameraStream => false,
            };
            if now {
                owned[i] = true;
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }

    for (i, node) in graph.iter().enumerate() {
        if owned[i] {
            continue;
        }
        let id = node_id(node).unwrap_or("?");
        if kinds[i] == NodeKind::Hosted {
            return Err(format!(
                "node {id}: not hostedOn or publishedOn this device ({device})"
            ));
        }
        return Err(format!("node {id}: not owned by this device ({device})"));
    }
    Ok(())
}

/// Appends `nodes` to `doc["@graph"]`, skipping any whose `@id` is already
/// there (built-in nodes win). Returns how many were added.
pub fn merge_into(doc: &mut Value, nodes: &[Value]) -> usize {
    let Some(graph) = doc.get_mut("@graph").and_then(Value::as_array_mut) else {
        return 0;
    };
    let mut ids: HashSet<String> = graph
        .iter()
        .filter_map(node_id)
        .map(str::to_owned)
        .collect();
    let mut added = 0;
    for node in nodes {
        if let Some(id) = node_id(node) {
            if !ids.insert(id.to_owned()) {
                tracing::debug!("caps fragment node {id} shadowed by a built-in node");
                continue;
            }
        }
        graph.push(node.clone());
        added += 1;
    }
    added
}

#[cfg(test)]
fn test_id(local: &str) -> String {
    format!("{ID_BASE}{local}")
}

#[cfg(test)]
/// The fragment `strands-agent caps` writes (same shape as vault-ontology
/// PR #19's example).
pub(crate) fn sample_coding_agent_fragment(device: &str, ready: bool) -> Value {
    json!({
        "@context": CONTEXT_URL,
        "schemaVersion": SCHEMA_VERSION,
        "@graph": [
            {
                "@id": test_id(&format!("agent-{device}-coding-agent")),
                "@type": "CodingAgent",
                "label": format!("{device} coding agent"),
                "comment": "Strands coding agent. Phase 2: caps only.",
                "hostedOn": {"@id": test_id(device), "@type": "Device", "deviceId": device},
                "providesSkill": ["CodingAgentSkill"],
                "transport": "Doorbell",
                "scope": "Tailnet",
                "accessMode": "ReadWrite",
                "requiresService": ["LlamaServer"],
                "usesChatProvider": test_id(&format!("agent-{device}-qwen")),
                "handledByWorker": test_id(&format!("worker-{device}-coding-agent")),
                "providesToolKind": ["ToolFileRead", "ToolFileWrite", "ToolShell", "ToolMcp"],
                "approvalMode": "ApprovalNone",
                "workspaceScoped": false,
                "resumableSessions": false,
                "ready": ready
            },
            {
                "@id": test_id(&format!("worker-{device}-coding-agent-runtime")),
                "@type": "WorkerSnapshot",
                "runtimeOf": test_id(&format!("worker-{device}-coding-agent")),
                "snapshotOf": test_id(&format!("worker-{device}-coding-agent")),
                "workerId": format!("{device}-coding-agent"),
                "publishedOn": test_id(device),
                "observedAt": "2026-12-10T16:30:00Z",
                "binaryVersion": "strands-agent 0.1.0+abcdef0",
                "gitCommit": "abcdef0",
                "ontologyVersion": "0.1.0+ee5e6e5",
                "runsRelease": [test_id("release-strands-0.1.0"), test_id("release-strands-agent-0.1.0")]
            }
        ]
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    const DEV: &str = "towerx";

    fn id(local: &str) -> String {
        format!("{ID_BASE}{local}")
    }

    fn coding_agent(device: &str, ready: bool) -> Value {
        sample_coding_agent_fragment(device, ready)
    }

    fn write(dir: &Path, name: &str, doc: &Value) {
        fs::write(dir.join(name), serde_json::to_vec_pretty(doc).unwrap()).unwrap();
    }

    fn live() -> Duration {
        Duration::from_secs(DEFAULT_LIVE_SECS)
    }

    #[test]
    fn coding_agent_fragment_is_valid_caps_v2() {
        vault_doorbell::validate_caps(&coding_agent(DEV, true)).unwrap();
    }

    #[test]
    fn missing_dir_is_empty_not_an_error() {
        let l = load_dir(
            Path::new("/nonexistent/caps.d"),
            DEV,
            live(),
            SystemTime::now(),
        );
        assert!(l.nodes.is_empty() && l.rejected.is_empty());
    }

    #[test]
    fn good_fragment_is_loaded_and_merged_into_a_caps_reply() {
        let tmp = tempfile::tempdir().unwrap();
        write(
            tmp.path(),
            "towerx-coding-agent.json",
            &coding_agent(DEV, true),
        );
        let l = load_dir(tmp.path(), DEV, live(), SystemTime::now());
        assert_eq!(l.files, ["towerx-coding-agent.json"]);
        assert!(l.rejected.is_empty() && l.stale.is_empty());
        assert_eq!(l.nodes.len(), 2);
        assert_eq!(l.nodes[0]["ready"], true);

        // Merged into the real vault search document, it stays valid.
        let identity = crate::caps::identity(
            DEV,
            "http://towerx.example.ts.net:8080/v1/chat/completions",
            None,
            None,
        )
        .unwrap();
        let mut doc =
            crate::caps::vault_caps_document(&identity, &crate::caps::VaultCapsLive::default());
        let before = doc["@graph"].as_array().unwrap().len();
        assert_eq!(merge_into(&mut doc, &l.nodes), 2);
        assert_eq!(doc["@graph"].as_array().unwrap().len(), before + 2);
        vault_doorbell::validate_caps(&doc).unwrap();
        let st = crate::zenoh_caps::for_agent(DEV, &[], &["tcp/n910c.example.ts.net:7447".into()]);
        crate::zenoh_caps::append_session(&mut doc, &st, &[]);
        vault_doorbell::validate_caps(&doc).unwrap();
        let types: Vec<&str> = doc["@graph"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| n["@type"].as_str().unwrap())
            .collect();
        let agent = types.iter().position(|t| *t == "CodingAgent").unwrap();
        let session = types.iter().position(|t| *t == "ZenohSession").unwrap();
        assert!(
            agent < session,
            "fragments come before the ZenohSession: {types:?}"
        );
    }

    #[test]
    fn fragment_alone_merges_into_a_zenoh_only_document() {
        let tmp = tempfile::tempdir().unwrap();
        write(tmp.path(), "a.json", &coding_agent(DEV, false));
        let l = load_dir(tmp.path(), DEV, live(), SystemTime::now());
        let st = crate::zenoh_caps::for_agent(DEV, &[], &["tcp/n910c.example.ts.net:7447".into()]);
        let mut doc = crate::zenoh_caps::zenoh_only_document(&st, &[]);
        merge_into(&mut doc, &l.nodes);
        vault_doorbell::validate_caps(&doc).unwrap();
        assert_eq!(doc["@graph"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn malformed_and_foreign_files_are_skipped_without_losing_good_ones() {
        let tmp = tempfile::tempdir().unwrap();
        let d = tmp.path();
        write(d, "b-good.json", &coding_agent(DEV, true));
        fs::write(d.join("a-broken.json"), b"{ not json").unwrap();
        fs::write(d.join("c-empty.json"), b"").unwrap();
        write(
            d,
            "d-v1.json",
            &json!({"@context": CONTEXT_URL, "schemaVersion": 1, "@graph": []}),
        );
        write(
            d,
            "e-nograph.json",
            &json!({"@context": CONTEXT_URL, "schemaVersion": SCHEMA_VERSION, "@graph": []}),
        );
        let mut bad = coding_agent(DEV, true);
        bad["@graph"][0]["approvalMode"] = json!("ApprovalMaybe");
        write(d, "f-schema.json", &bad);
        let mut nulled = coding_agent(DEV, true);
        nulled["@graph"][0]["ready"] = Value::Null;
        write(d, "g-null.json", &nulled);
        write(d, "h-other-device.json", &coding_agent("nitro5", true));
        let session = crate::zenoh_caps::zenoh_only_document(
            &crate::zenoh_caps::for_agent(DEV, &[], &["tcp/n910c.example.ts.net:7447".into()]),
            &[],
        );
        write(d, "i-session.json", &session);
        let mut extra = coding_agent(DEV, true);
        extra["secret"] = json!("x");
        write(d, "j-extra-top.json", &extra);
        fs::write(
            d.join("k-big.json"),
            vec![b' '; (MAX_FILE_BYTES + 1) as usize],
        )
        .unwrap();
        fs::create_dir(d.join("l-dir.json")).unwrap();
        write(d, ".m-tmp.json", &coding_agent(DEV, true)); // dot temp file: ignored
        write(d, "n-notes.txt", &coding_agent(DEV, true)); // not *.json: ignored
        let mut half = coding_agent(DEV, true);
        half["@graph"][1]["publishedOn"] = json!(id("nitro5"));
        write(d, "o-mixed.json", &half);
        // A fragment from a strands-agent build before caps v3 (schemaVersion 2, old type name).
        let mut v2 = coding_agent(DEV, true);
        v2["schemaVersion"] = json!(2);
        v2["@graph"][0]["@type"] = json!("CodingAgentProvider");
        write(d, "p-v2.json", &v2);

        let l = load_dir(d, DEV, live(), SystemTime::now());
        assert_eq!(l.files, ["b-good.json"]);
        assert_eq!(l.nodes.len(), 2);
        let rejected: Vec<&str> = l.rejected.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(
            rejected,
            [
                "a-broken.json",
                "c-empty.json",
                "d-v1.json",
                "e-nograph.json",
                "f-schema.json",
                "g-null.json",
                "h-other-device.json",
                "i-session.json",
                "j-extra-top.json",
                "k-big.json",
                "l-dir.json",
                "o-mixed.json",
                "p-v2.json"
            ]
        );
        let why = |n: &str| l.rejected.iter().find(|(f, _)| f == n).unwrap().1.clone();
        assert!(why("h-other-device.json").contains("this device"));
        assert!(why("i-session.json").contains("not accepted"));
        assert!(why("k-big.json").contains("larger"));
        assert!(why("p-v2.json").contains("schemaVersion is not 3"));
    }

    #[test]
    fn stale_fragment_loses_live_values_but_keeps_its_description() {
        let tmp = tempfile::tempdir().unwrap();
        write(tmp.path(), "a.json", &coding_agent(DEV, true));
        let later = SystemTime::now() + Duration::from_secs(DEFAULT_LIVE_SECS + 60);
        let l = load_dir(tmp.path(), DEV, live(), later);
        assert_eq!(l.stale, ["a.json"]);
        assert_eq!(l.nodes.len(), 2);
        assert!(l.nodes[0].get("ready").is_none());
        assert_eq!(l.nodes[0]["approvalMode"], "ApprovalNone");
        assert_eq!(l.nodes[1]["observedAt"], "2026-12-10T16:30:00Z");
        let doc =
            json!({"@context": CONTEXT_URL, "schemaVersion": SCHEMA_VERSION, "@graph": l.nodes});
        vault_doorbell::validate_caps(&doc).unwrap();

        // Fresh: kept.
        let l = load_dir(tmp.path(), DEV, live(), SystemTime::now());
        assert!(l.stale.is_empty());
        assert_eq!(l.nodes[0]["ready"], true);
    }

    #[test]
    fn duplicate_ids_built_in_wins_then_first_fragment() {
        let tmp = tempfile::tempdir().unwrap();
        let mut first = coding_agent(DEV, true);
        first["@graph"][0]["label"] = json!("first");
        write(tmp.path(), "a.json", &first);
        write(tmp.path(), "b.json", &coding_agent(DEV, false));
        let l = load_dir(tmp.path(), DEV, live(), SystemTime::now());
        assert_eq!(l.files, ["a.json"]);
        assert_eq!(l.rejected.len(), 1);
        assert!(l.rejected[0].1.contains("earlier fragment"));
        assert_eq!(l.nodes[0]["label"], "first");

        // A fragment cannot replace a built-in node.
        let identity = crate::caps::identity(
            DEV,
            "http://towerx.example.ts.net:8080/v1/chat/completions",
            None,
            None,
        )
        .unwrap();
        let mut doc =
            crate::caps::vault_caps_document(&identity, &crate::caps::VaultCapsLive::default());
        let builtin = doc["@graph"][0].clone();
        let mut impostor = builtin.clone();
        impostor["label"] = json!("impostor");
        let added = merge_into(&mut doc, &[impostor]);
        assert_eq!(added, 0);
        assert_eq!(doc["@graph"][0], builtin);
    }

    #[test]
    fn too_many_files_are_capped() {
        let tmp = tempfile::tempdir().unwrap();
        for i in 0..(MAX_FILES + 2) {
            let mut doc = coding_agent(DEV, true);
            doc["@graph"][0]["@id"] = json!(id(&format!("agent-towerx-agent-{i:02}")));
            doc["@graph"][1]["@id"] = json!(id(&format!("worker-w{i:02}-runtime")));
            doc["@graph"][1]["workerId"] = json!(format!("w{i:02}"));
            doc["@graph"][1]["runtimeOf"] = json!(id(&format!("worker-w{i:02}")));
            doc["@graph"][1]["snapshotOf"] = json!(id(&format!("worker-w{i:02}")));
            write(tmp.path(), &format!("f{i:02}.json"), &doc);
        }
        let l = load_dir(tmp.path(), DEV, live(), SystemTime::now());
        assert_eq!(l.files.len(), MAX_FILES);
        assert_eq!(l.rejected.len(), 2);
    }

    #[test]
    fn fragment_dir_load_warns_once_and_keeps_serving() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("bad.json"), b"nope").unwrap();
        write(tmp.path(), "good.json", &coding_agent(DEV, true));
        let fd = FragmentDir::new(tmp.path().to_path_buf(), DEV, live());
        for _ in 0..3 {
            let l = fd.load();
            assert_eq!(l.nodes.len(), 2);
            assert_eq!(l.rejected.len(), 1);
        }
        assert_eq!(fd.warned.lock().unwrap().len(), 1);
    }

    const PILOT: &str = include_str!("../tests/fixtures/caps-v3-cameras-xperia-m2-opole.json");

    fn pilot() -> Value {
        serde_json::from_str(PILOT).unwrap()
    }

    fn node_by_id<'a>(doc: &'a Value, local: &str) -> &'a Value {
        let want = id(local);
        doc["@graph"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["@id"] == want)
            .unwrap_or_else(|| panic!("missing {local}"))
    }

    fn load_one(doc: &Value, device: &str) -> Loaded {
        let tmp = tempfile::tempdir().unwrap();
        write(tmp.path(), "frag.json", doc);
        load_dir(tmp.path(), device, live(), SystemTime::now())
    }

    #[test]
    fn xperia_m2_camera_pilot_fragment_is_accepted() {
        let doc = pilot();
        vault_doorbell::validate_caps(&doc).unwrap();
        let l = load_one(&doc, "xperia-m2");
        assert!(l.rejected.is_empty(), "{:?}", l.rejected);
        assert_eq!(l.files, ["frag.json"]);
        assert_eq!(l.nodes.len(), doc["@graph"].as_array().unwrap().len());
        let standalone = l
            .nodes
            .iter()
            .find(|n| n["@id"] == id("eufy-indoorcam-e220-1"))
            .unwrap();
        assert_eq!(standalone["@type"], json!(["Device", "Camera"]));

        // Stale: streamState is a recorded plan, not a live value.
        let tmp = tempfile::tempdir().unwrap();
        write(tmp.path(), "frag.json", &doc);
        let later = SystemTime::now() + Duration::from_secs(DEFAULT_LIVE_SECS + 60);
        let stale = load_dir(tmp.path(), "xperia-m2", live(), later);
        assert_eq!(stale.stale, ["frag.json"]);
        assert!(stale.rejected.is_empty(), "{:?}", stale.rejected);
        assert_eq!(stale.nodes.len(), l.nodes.len());
        for node in &stale.nodes {
            if node["@type"] == "CameraStream" {
                assert_eq!(node["streamState"], "StreamPlanned", "{}", node["@id"]);
            }
        }
    }

    #[test]
    fn camera_ownership_follows_references_regardless_of_graph_order() {
        let mut doc = pilot();
        // Drop direct streamSoftware so Software is reached only through
        // streamRelease -> releaseOf, and reverse the graph.
        for node in doc["@graph"].as_array_mut().unwrap() {
            if node["@type"] == "CameraStream" {
                node.as_object_mut().unwrap().remove("streamSoftware");
            }
        }
        doc["@graph"].as_array_mut().unwrap().reverse();
        vault_doorbell::validate_caps(&doc).unwrap();
        let l = load_one(&doc, "xperia-m2");
        assert!(l.rejected.is_empty(), "{:?}", l.rejected);
        assert_eq!(l.nodes.len(), 12);
        assert!(l.nodes.iter().any(|n| n["@id"] == id("android-ip-camera")));
        assert!(l.nodes.iter().any(|n| n["@id"] == id("place-opole")));
        assert!(l
            .nodes
            .iter()
            .any(|n| n["@type"] == json!(["Device", "Camera"])));
    }

    #[test]
    fn proxied_by_array_owns_the_stream_and_its_camera() {
        let mut doc = pilot();
        let stream = node_by_id(&doc, "stream-eufy-e220-rtsp").clone();
        let mut stream = stream;
        stream["proxiedBy"] = json!([id("someone-else"), id("xperia-m2")]);
        // Keep only the pieces this stream needs, plus the places it reaches.
        let keep = [
            id("place-opole"),
            id("place-pomaranczowa-7"),
            id("eufy-indoorcam-e220-1"),
        ];
        let mut graph: Vec<Value> = doc["@graph"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|n| keep.iter().any(|k| n["@id"] == *k))
            .cloned()
            .collect();
        graph.push(stream);
        doc["@graph"] = Value::Array(graph);
        vault_doorbell::validate_caps(&doc).unwrap();
        let l = load_one(&doc, "xperia-m2");
        assert!(l.rejected.is_empty(), "{:?}", l.rejected);
        assert_eq!(l.nodes.len(), 4);
    }

    #[test]
    fn unowned_camera_nodes_reject_the_whole_file() {
        // Stream neither served nor proxied by this device.
        let mut foreign = pilot();
        for node in foreign["@graph"].as_array_mut().unwrap() {
            if node["@id"] == id("stream-eufy-e220-rtsp") {
                node["servedBy"] = json!(id("eufy-indoorcam-e220-1"));
                node.as_object_mut().unwrap().remove("proxiedBy");
            }
        }
        // The other eufy stream is still proxied by xperia, so drop it and
        // keep the foreign one. Simpler: point every stream away from xperia.
        for node in foreign["@graph"].as_array_mut().unwrap() {
            if node["@type"] == "CameraStream" {
                node["servedBy"] = json!(id("other-device"));
                node.as_object_mut().unwrap().remove("proxiedBy");
            }
        }
        let l = load_one(&foreign, "xperia-m2");
        assert!(l.files.is_empty());
        assert_eq!(l.rejected.len(), 1);
        assert!(l.rejected[0].1.contains("not owned"), "{}", l.rejected[0].1);

        // Unreferenced place.
        let mut place = pilot();
        place["@graph"].as_array_mut().unwrap().push(json!({
            "@id": id("place-elsewhere"),
            "@type": "Place",
            "label": "Elsewhere"
        }));
        let l = load_one(&place, "xperia-m2");
        assert!(l.files.is_empty(), "{:?}", l.files);
        assert!(
            l.rejected[0].1.contains("place-elsewhere"),
            "{}",
            l.rejected[0].1
        );

        // Unreferenced camera.
        let mut camera = pilot();
        camera["@graph"].as_array_mut().unwrap().push(json!({
            "@id": id("other-rear-camera"),
            "@type": "Camera",
            "label": "Other built-in camera",
            "cameraMount": "BuiltInCamera",
            "builtInto": id("other-device")
        }));
        let l = load_one(&camera, "xperia-m2");
        assert!(l.files.is_empty());
        assert!(
            l.rejected[0].1.contains("other-rear-camera"),
            "{}",
            l.rejected[0].1
        );

        // Unreferenced plain device.
        let mut device = pilot();
        device["@graph"].as_array_mut().unwrap().push(json!({
            "@id": id("other-device"),
            "@type": "Device",
            "deviceId": "other-device",
            "label": "Other device"
        }));
        let l = load_one(&device, "xperia-m2");
        assert!(l.files.is_empty());
        assert!(
            l.rejected[0].1.contains("other-device"),
            "{}",
            l.rejected[0].1
        );

        // Unreferenced software.
        let mut software = pilot();
        software["@graph"].as_array_mut().unwrap().push(json!({
            "@id": id("unused-software"),
            "@type": "Software",
            "label": "Unused software"
        }));
        let l = load_one(&software, "xperia-m2");
        assert!(l.files.is_empty());
        assert!(
            l.rejected[0].1.contains("unused-software"),
            "{}",
            l.rejected[0].1
        );
    }

    #[test]
    fn forbidden_type_arrays_are_rejected() {
        let mut mixed = pilot();
        let eufy = mixed["@graph"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|n| n["@id"] == id("eufy-indoorcam-e220-1"))
            .unwrap();
        eufy["@type"] = json!(["Device", "ZenohSession"]);
        let l = load_one(&mixed, "xperia-m2");
        assert!(l.files.is_empty(), "mixed forbidden type accepted");
        assert_eq!(l.rejected.len(), 1);

        let mut zorg = pilot();
        zorg["@graph"].as_array_mut().unwrap().push(json!({
            "@id": id("xperia-m2-zorg"),
            "@type": ["Device", "Phone", "ZorgEdgeDevice"],
            "deviceId": "xperia-m2",
            "assimilationStatus": "Assimilated"
        }));
        let l = load_one(&zorg, "xperia-m2");
        assert!(l.files.is_empty(), "zorg member array accepted");
    }

    #[test]
    fn credential_bearing_camera_fragments_are_rejected() {
        let mut url = pilot();
        let stream = url["@graph"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|n| n["@id"] == id("stream-xperia-m2-rear-live"))
            .unwrap();
        stream["label"] = json!("rtsp://user:pass@192.168.1.8:8554/live");
        assert!(vault_doorbell::validate_caps(&url).is_err());
        let l = load_one(&url, "xperia-m2");
        assert!(l.files.is_empty());
        assert!(
            l.rejected[0].1.contains("not caps v3"),
            "{}",
            l.rejected[0].1
        );

        let mut password = pilot();
        let stream = password["@graph"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|n| n["@id"] == id("stream-xperia-m2-rear-live"))
            .unwrap();
        stream["password"] = json!("secret");
        assert!(vault_doorbell::validate_caps(&password).is_err());
        let l = load_one(&password, "xperia-m2");
        assert!(l.files.is_empty());

        let mut token = pilot();
        let cam = token["@graph"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|n| n["@id"] == id("xperia-m2-rear-camera"))
            .unwrap();
        cam["comment"] = json!("token=abc123");
        assert!(vault_doorbell::validate_caps(&token).is_err());
        let l = load_one(&token, "xperia-m2");
        assert!(l.files.is_empty());
    }

    #[test]
    fn fragment_device_node_does_not_replace_a_built_in_device() {
        let doc = pilot();
        let l = load_one(&doc, "xperia-m2");
        assert!(l.rejected.is_empty(), "{:?}", l.rejected);
        let device = l
            .nodes
            .iter()
            .find(|n| n["@id"] == id("xperia-m2"))
            .unwrap()
            .clone();
        let mut reply = json!({
            "@context": CONTEXT_URL,
            "schemaVersion": SCHEMA_VERSION,
            "@graph": [{
                "@id": id("xperia-m2"),
                "@type": ["Device", "Phone", "ZorgEdgeDevice"],
                "deviceId": "xperia-m2",
                "label": "built-in"
            }]
        });
        let before = reply["@graph"][0].clone();
        let added = merge_into(&mut reply, std::slice::from_ref(&device));
        assert_eq!(added, 0);
        assert_eq!(reply["@graph"][0], before);
        let added = merge_into(&mut reply, &l.nodes);
        assert_eq!(added, l.nodes.len() - 1);
        assert_eq!(reply["@graph"][0]["label"], "built-in");
    }
}
