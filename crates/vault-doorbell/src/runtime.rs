//! `WorkerRuntime` nodes of caps v2 (vault-ontology 59e370c).
//!
//! One node per doorbell worker: the settings the process is running with
//! right now, read from the parsed host config. The same nodes go on
//! `vault/caps/<device>` and out of `vault-events doorbell-settings --json`
//! (the notes-only worker has no Zenoh).
//!
//! Rules from the ontology: report the effective value after defaults, omit
//! what cannot be read, never `null`, never a key, token or path. Every
//! field here is a fixed enum, a number, a slug list or a version string,
//! so none of those can reach the wire. `trustedSenders` is informational:
//! nothing compares it against anything.

use serde_json::{json, Map, Value};

use crate::config::{GrokWorker, Host, Settings};

pub const CAPS_CONTEXT_URL: &str =
    "https://pawelkat.github.io/vault-ontology/context/caps-v2.jsonld";
pub const CAPS_ID_BASE: &str = "https://pawelkat.github.io/vault-ontology/id/";
/// `owl:versionInfo` of the bundled ontology plus the vault-ontology commit
/// the files in `schema/` were copied from. Update both on a refresh.
pub const ONTOLOGY_VERSION: &str = "0.1.0+59e370c";

/// What this build is. Fields the build cannot vouch for stay `None`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BuildInfo {
    /// `vault-events 0.1.0+5cc72be`.
    pub binary_version: Option<String>,
    /// Full or short hex commit of a clean checkout.
    pub git_commit: Option<String>,
}

impl BuildInfo {
    /// `short` is the 7-digit sha the build script embedded (`unknown`, or
    /// with a `-dirty` suffix when it could not be read or the tree had
    /// changes); `full` is the full sha. A dirty or unknown build does not
    /// claim a commit: it reports the bare version and no `gitCommit`.
    pub fn new(name: &str, version: &str, short: &str, full: &str) -> Self {
        let name_ok = !name.is_empty()
            && name.starts_with(|c: char| c.is_ascii_lowercase())
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
        if !name_ok || !semver_ok(version) {
            return Self::default();
        }
        let short_ok = hex_ok(short);
        let binary_version = if short_ok {
            format!("{name} {version}+{short}")
        } else {
            format!("{name} {version}")
        };
        // The full sha must agree with the short one in the build string.
        let git_commit = (short_ok && hex_ok(full) && full.starts_with(short)).then(|| full.into());
        Self {
            binary_version: Some(binary_version),
            git_commit,
        }
    }
}

fn hex_ok(text: &str) -> bool {
    (7..=40).contains(&text.len())
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn semver_ok(text: &str) -> bool {
    let parts: Vec<&str> = text.split('.').collect();
    parts.len() == 3
        && parts
            .iter()
            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
}

/// The node for one worker. `grok` is only given for a `GrokCli` worker.
fn node(settings: &Settings, build: &BuildInfo, grok: Option<&GrokWorker>) -> Value {
    let id = &settings.worker_id;
    let mut out = Map::new();
    out.insert("@id".into(), json!(format!("{CAPS_ID_BASE}worker-{id}-runtime")));
    out.insert("@type".into(), json!("WorkerRuntime"));
    out.insert("runtimeOf".into(), json!(format!("{CAPS_ID_BASE}worker-{id}")));
    out.insert("workerId".into(), json!(id));
    if let Some(version) = &build.binary_version {
        out.insert("binaryVersion".into(), json!(version));
    }
    if let Some(commit) = &build.git_commit {
        out.insert("gitCommit".into(), json!(commit));
    }
    out.insert("ontologyVersion".into(), json!(ONTOLOGY_VERSION));
    if let Some(grok) = grok {
        out.insert(
            "outputMode".into(),
            json!(if grok.exec.stream_json {
                "stream-json"
            } else {
                "plain"
            }),
        );
        out.insert("diagMode".into(), json!(grok.diag_mode));
        let grace = grok.exec.finish_grace.as_secs();
        if (1..=3600).contains(&grace) {
            out.insert("finishGraceSecs".into(), json!(grace));
        }
        out.insert("permissionMode".into(), json!(grok.permission.as_str()));
        // A string, not an array: an empty list vanishes in RDF.
        out.insert(
            "trustedSenders".into(),
            json!(grok.trusted_senders.join(",")),
        );
    }
    Value::Object(out)
}

/// One node per worker the host config starts: Qwen, Grok, llama. A worker
/// whose config is rejected (`grok_skip`, `llama_skip`) has no node.
pub fn runtime_nodes(host: &Host, build: &BuildInfo) -> Vec<Value> {
    let mut nodes = Vec::new();
    if let Some(qwen) = &host.qwen {
        nodes.push(node(qwen, build, None));
    }
    if let Some(grok) = &host.grok {
        nodes.push(node(&grok.settings, build, Some(grok)));
    }
    if let Some(llama) = &host.llama {
        nodes.push(node(&llama.settings, build, None));
    }
    nodes
}

/// A caps v2 document that holds only `WorkerRuntime` nodes, for a device
/// without a search provider.
pub fn runtime_document(nodes: &[Value]) -> Value {
    json!({
        "@context": CAPS_CONTEXT_URL,
        "schemaVersion": 2,
        "@graph": nodes,
    })
}

/// A node's `workerId`, when it has one.
pub fn node_worker_id(node: &Value) -> Option<&str> {
    node.get("workerId").and_then(Value::as_str)
}
