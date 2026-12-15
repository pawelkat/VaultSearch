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
//!   this device: `hostedOn` is this device, or `publishedOn` is.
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
/// own) and not `Device`.
pub const ALLOWED_TYPES: &[&str] = &[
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
    for node in doc["@graph"].as_array().into_iter().flatten() {
        check_node(node, device, &device_iri)?;
    }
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

fn check_node(node: &Value, device: &str, device_iri: &str) -> Result<(), String> {
    let id = node_id(node).unwrap_or("?");
    let ty = node.get("@type").and_then(Value::as_str).unwrap_or("");
    if !ALLOWED_TYPES.contains(&ty) {
        return Err(format!(
            "node {id}: @type {ty:?} is not accepted from a fragment"
        ));
    }
    let hosted = node.get("hostedOn");
    let published = node.get("publishedOn").and_then(Value::as_str);
    let ours = match (hosted, published) {
        (Some(h), _) => {
            h.get("deviceId").and_then(Value::as_str) == Some(device)
                && h.get("@id").and_then(Value::as_str) == Some(device_iri)
                && published.is_none_or(|p| p == device_iri)
        }
        (None, Some(p)) => p == device_iri,
        (None, None) => false,
    };
    if !ours {
        return Err(format!(
            "node {id}: not hostedOn or publishedOn this device ({device})"
        ));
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
        let agent = types
            .iter()
            .position(|t| *t == "CodingAgent")
            .unwrap();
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
        let doc = json!({"@context": CONTEXT_URL, "schemaVersion": SCHEMA_VERSION, "@graph": l.nodes});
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
}
