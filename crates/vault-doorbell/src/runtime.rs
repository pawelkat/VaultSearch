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
    out.insert(
        "@id".into(),
        json!(format!("{CAPS_ID_BASE}worker-{id}-runtime")),
    );
    out.insert("@type".into(), json!("WorkerRuntime"));
    out.insert(
        "runtimeOf".into(),
        json!(format!("{CAPS_ID_BASE}worker-{id}")),
    );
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

/// What `vault-events doorbell-settings` prints. Rejected workers are named
/// in `skipped` and left out of the document.
#[derive(Debug)]
pub enum DoorbellSettings {
    /// The module is on, but no worker's config was accepted.
    Empty { skipped: Vec<String> },
    Ready {
        document: Value,
        skipped: Vec<String>,
    },
}

/// The runtime-only caps document for a resolved host, plus rejection reasons.
pub fn doorbell_settings_of(host: &Host, build: &BuildInfo) -> DoorbellSettings {
    let skipped: Vec<String> = host
        .grok_skip
        .iter()
        .cloned()
        .chain(host.llama_skip.iter().cloned())
        .collect();
    let nodes = runtime_nodes(host, build);
    if nodes.is_empty() {
        DoorbellSettings::Empty { skipped }
    } else {
        DoorbellSettings::Ready {
            document: runtime_document(&nodes),
            skipped,
        }
    }
}

/// `<workerId>: key=value ...` for one node. `@id`, `@type` and `runtimeOf`
/// stay off the line; they are the same on every node of that worker.
pub fn runtime_line(node: &Value) -> String {
    let id = node
        .get("workerId")
        .and_then(Value::as_str)
        .unwrap_or("worker");
    let Some(obj) = node.as_object() else {
        return format!("{id}:");
    };
    let mut parts = Vec::new();
    for (key, value) in obj {
        if matches!(key.as_str(), "@id" | "@type" | "runtimeOf" | "workerId") {
            continue;
        }
        let text = match value {
            Value::String(text) => text.clone(),
            Value::Number(number) => number.to_string(),
            Value::Bool(flag) => flag.to_string(),
            other => other.to_string(),
        };
        parts.push(format!("{key}={text}"));
    }
    format!("{id}: {}", parts.join(" "))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;
    use std::time::Duration;

    use serde_json::{json, Value};

    use super::*;
    use crate::config::{host_from, Host, Settings};
    use crate::runner::{GrokExec, GrokPermission};
    use crate::validate::validate_caps;

    const FULL: &str = "abcdef1aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    fn clean_build() -> BuildInfo {
        let build = BuildInfo::new("vault-events", "0.1.0", "abcdef1", FULL);
        assert_eq!(FULL.len(), 40);
        build
    }

    fn bare_build() -> BuildInfo {
        BuildInfo::new("vault-events", "0.1.0", "abcdef1-dirty", FULL)
    }

    fn write_models(dir: &Path) -> String {
        let models = dir.join("models.toml");
        std::fs::write(
            &models,
            "[[model]]\nid = \"qwen3\"\npath = \"/m/MARKER_MODELPATH_caps.gguf\"\nctx = 2048\n",
        )
        .unwrap();
        models.display().to_string()
    }

    fn host_map(dir: &Path) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("VAULT_DOORBELL_ENABLE".into(), "1".into()),
            ("VAULT_DOORBELL_DEVICE".into(), "towerx".into()),
            ("VAULT_DOORBELL_WORKER".into(), "towerx-qwen".into()),
            ("VAULT_DOORBELL_RUNNER".into(), "QwenProxy".into()),
            (
                "VAULT_DOORBELL_PROXY".into(),
                "http://127.0.0.1:9/MARKER_PROXY_caps".into(),
            ),
            (
                "VAULT_DOORBELL_STATE_DIR".into(),
                "/var/MARKER_STATEDIR_caps".into(),
            ),
            ("VAULT_DOORBELL_GROK_ENABLE".into(), "1".into()),
            ("VAULT_DOORBELL_GROK_WORKER".into(), "towerx-grok".into()),
            (
                "VAULT_DOORBELL_GROK_WORKDIR".into(),
                "/tmp/MARKER_WORKDIR_caps".into(),
            ),
            (
                "VAULT_DOORBELL_GROK_BIN".into(),
                "/opt/MARKER_BIN_caps/grok".into(),
            ),
            (
                "VAULT_DOORBELL_GROK_ALLOW_DIRS".into(),
                "/data/MARKER_ALLOWDIR_caps".into(),
            ),
            (
                "VAULT_DOORBELL_GROK_ALLOW_RULES".into(),
                "Read(/data/MARKER_ALLOWRULE_caps/**)".into(),
            ),
            (
                "VAULT_DOORBELL_GROK_TRUSTED_SENDERS".into(),
                "koder,grok-bot,ontek,embruster".into(),
            ),
            ("VAULT_DOORBELL_LLAMA_ENABLE".into(), "1".into()),
            ("VAULT_DOORBELL_LLAMA_MODELS".into(), write_models(dir)),
            (
                "VAULT_DOORBELL_LLAMA_MODEL_ENV".into(),
                dir.join("model.env").display().to_string(),
            ),
        ])
    }

    fn host_in(dir: &Path) -> Host {
        host_from(&host_map(dir)).unwrap().unwrap()
    }

    fn by_id<'a>(nodes: &'a [Value], id: &str) -> &'a Value {
        nodes
            .iter()
            .find(|node| node["workerId"] == id)
            .unwrap_or_else(|| panic!("missing {id}"))
    }

    fn assert_no_null(value: &Value) {
        assert!(!value.is_null());
        match value {
            Value::Array(items) => {
                for item in items {
                    assert_no_null(item);
                }
            }
            Value::Object(map) => {
                for (key, item) in map {
                    if !matches!(key.as_str(), "@id" | "runtimeOf")
                        && item.as_str().is_some_and(|text| text.contains('/'))
                    {
                        panic!("path in {key}: {item}");
                    }
                    assert_no_null(item);
                }
            }
            _ => {}
        }
    }

    const VERSION_KEYS: &[&str] = &[
        "@id",
        "@type",
        "runtimeOf",
        "workerId",
        "binaryVersion",
        "gitCommit",
        "ontologyVersion",
    ];
    const GROK_KEYS: &[&str] = &[
        "outputMode",
        "diagMode",
        "finishGraceSecs",
        "permissionMode",
        "trustedSenders",
    ];

    #[test]
    fn worker_runtime_reports_effective_settings_and_omits_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let host = host_in(dir.path());
        let nodes = runtime_nodes(&host, &clean_build());
        assert_eq!(nodes.len(), 3);
        let grok = by_id(&nodes, "towerx-grok");
        assert_eq!(grok["@type"], "WorkerRuntime");
        assert_eq!(
            grok["@id"],
            "https://pawelkat.github.io/vault-ontology/id/worker-towerx-grok-runtime"
        );
        assert_eq!(
            grok["runtimeOf"],
            "https://pawelkat.github.io/vault-ontology/id/worker-towerx-grok"
        );
        assert_eq!(grok["binaryVersion"], "vault-events 0.1.0+abcdef1");
        assert_eq!(grok["gitCommit"], FULL);
        assert_eq!(grok["ontologyVersion"], ONTOLOGY_VERSION);
        assert_eq!(grok["outputMode"], "stream-json");
        assert_eq!(grok["diagMode"], "off");
        assert_eq!(grok["finishGraceSecs"], 20);
        assert_eq!(grok["permissionMode"], "restricted");
        assert_eq!(grok["trustedSenders"], "koder,grok-bot,ontek,embruster");
        let mut grok_keys: Vec<&str> = grok
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        grok_keys.sort_unstable();
        let mut expect: Vec<&str> = VERSION_KEYS
            .iter()
            .copied()
            .chain(GROK_KEYS.iter().copied())
            .collect();
        expect.sort_unstable();
        assert_eq!(grok_keys, expect);

        for id in ["towerx-qwen", "towerx-llama"] {
            let node = by_id(&nodes, id);
            let mut keys: Vec<&str> = node
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect();
            keys.sort_unstable();
            let mut expect = VERSION_KEYS.to_vec();
            expect.sort_unstable();
            assert_eq!(keys, expect, "{id}");
            assert_eq!(node["binaryVersion"], "vault-events 0.1.0+abcdef1");
            assert_eq!(node["ontologyVersion"], ONTOLOGY_VERSION);
        }

        let dirty = runtime_nodes(&host, &bare_build());
        let grok = by_id(&dirty, "towerx-grok");
        assert_eq!(grok["binaryVersion"], "vault-events 0.1.0");
        assert!(grok.get("gitCommit").is_none());
        assert!(!grok["binaryVersion"].as_str().unwrap().contains('+'));

        let unknown = runtime_nodes(&host, &BuildInfo::default());
        let grok = by_id(&unknown, "towerx-grok");
        assert!(grok.get("binaryVersion").is_none());
        assert!(grok.get("gitCommit").is_none());
        assert_eq!(grok["ontologyVersion"], ONTOLOGY_VERSION);

        let mut unread = host;
        let grok_worker = unread.grok.as_mut().unwrap();
        grok_worker.exec.finish_grace = Duration::ZERO;
        let omitted = runtime_nodes(&unread, &clean_build());
        let node = by_id(&omitted, "towerx-grok");
        assert!(node.get("finishGraceSecs").is_none());
        assert_no_null(node);
        for built in [&dirty, &unknown] {
            for node in built {
                assert_no_null(node);
            }
        }
    }

    #[test]
    fn worker_runtime_nodes_carry_no_secrets_or_paths() {
        let dir = tempfile::tempdir().unwrap();
        let nodes = runtime_nodes(&host_in(dir.path()), &clean_build());
        let text = serde_json::to_string(&nodes).unwrap();
        for marker in [
            "MARKER_PROXY_caps",
            "MARKER_STATEDIR_caps",
            "MARKER_WORKDIR_caps",
            "MARKER_BIN_caps",
            "MARKER_ALLOWDIR_caps",
            "MARKER_ALLOWRULE_caps",
            "MARKER_MODELPATH_caps",
        ] {
            assert!(!text.contains(marker), "{marker} leaked");
        }
        for node in &nodes {
            assert_no_null(node);
        }
    }

    #[test]
    fn worker_runtime_documents_match_the_schema() {
        let dir = tempfile::tempdir().unwrap();
        let host = host_in(dir.path());
        let nodes = runtime_nodes(&host, &clean_build());
        let doc = runtime_document(&nodes);
        validate_caps(&doc).unwrap();
        for node in &nodes {
            validate_caps(&runtime_document(std::slice::from_ref(node))).unwrap();
        }
        let mut extra = doc.clone();
        extra["@graph"][0]
            .as_object_mut()
            .unwrap()
            .insert("workdir".into(), json!("/tmp/nope"));
        assert!(validate_caps(&extra).is_err(), "extra key");
        let mut nulled = doc;
        nulled["@graph"][0]
            .as_object_mut()
            .unwrap()
            .insert("gitCommit".into(), Value::Null);
        assert!(validate_caps(&nulled).is_err(), "null");
    }

    #[test]
    fn worker_runtime_keys_are_context_terms() {
        let context: Value =
            serde_json::from_str(include_str!("../schema/caps-v2.context.jsonld")).unwrap();
        let terms = context["@context"].as_object().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let nodes = runtime_nodes(&host_in(dir.path()), &clean_build());
        let grok = by_id(&nodes, "towerx-grok");
        for key in grok.as_object().unwrap().keys() {
            if key == "@id" || key == "@type" {
                continue;
            }
            assert!(
                terms.contains_key(key),
                "{key} is not a term in caps-v2.context.jsonld"
            );
        }
    }

    #[test]
    fn doorbell_settings_from_a_config_map_validates() {
        let dir = tempfile::tempdir().unwrap();
        let host = host_in(dir.path());
        let DoorbellSettings::Ready { document, skipped } =
            doorbell_settings_of(&host, &clean_build())
        else {
            panic!("expected a document");
        };
        assert!(skipped.is_empty(), "{skipped:?}");
        validate_caps(&document).unwrap();
        let grok = document["@graph"]
            .as_array()
            .unwrap()
            .iter()
            .find(|node| node["workerId"] == "towerx-grok")
            .unwrap();
        let line = runtime_line(grok);
        assert!(line.starts_with("towerx-grok: "));
        assert!(line.contains("outputMode=stream-json"));
        assert!(line.contains("permissionMode=restricted"));
        assert!(line.contains("trustedSenders=koder,grok-bot,ontek,embruster"));
        assert!(line.contains("diagMode=off"));
        assert!(line.contains("finishGraceSecs=20"));
        assert!(!line.contains("MARKER_"));
        assert!(!line.contains('/'));

        let mut off = host_map(dir.path());
        off.insert("VAULT_DOORBELL_ENABLE".into(), "0".into());
        assert!(host_from(&off).unwrap().is_none());

        let broken = BTreeMap::from([
            ("VAULT_DOORBELL_ENABLE".into(), "1".into()),
            ("VAULT_DOORBELL_DEVICE".into(), "s24".into()),
            ("VAULT_DOORBELL_GROK_ENABLE".into(), "1".into()),
            ("VAULT_DOORBELL_GROK_WORKER".into(), "s24-grok".into()),
        ]);
        let host = host_from(&broken).unwrap().unwrap();
        match doorbell_settings_of(&host, &clean_build()) {
            DoorbellSettings::Empty { skipped } => {
                assert!(skipped.iter().any(|reason| reason.contains("WORKDIR")));
            }
            DoorbellSettings::Ready { .. } => panic!("rejected grok should not be a node"),
        }
    }

    #[test]
    fn an_out_of_range_grace_is_omitted_not_null() {
        let host = Host {
            qwen: None,
            grok: Some(crate::config::GrokWorker {
                settings: Settings {
                    worker_id: "s24-grok4".into(),
                    device_id: "s24".into(),
                    runner_kind: "GrokCli".into(),
                    proxy_url: String::new(),
                    state_dir: "/var/state".into(),
                    default_timeout: Duration::from_secs(30),
                    note_scan: None,
                },
                bin: "/opt/grok".into(),
                workdir: "/tmp/work".into(),
                max_turns_approved: 30,
                trusted_senders: vec!["koder".into()],
                allow_dirs: vec!["/data/proj".into()],
                allow_rules: vec!["Bash(git*)".into()],
                permission: GrokPermission::Full,
                exec: GrokExec {
                    stream_json: false,
                    finish_grace: Duration::ZERO,
                },
                diag_mode: "1",
            }),
            grok_skip: None,
            llama: None,
            llama_skip: None,
        };
        let nodes = runtime_nodes(&host, &clean_build());
        let node = &nodes[0];
        assert!(node.get("finishGraceSecs").is_none());
        assert_eq!(node["outputMode"], "plain");
        assert_eq!(node["permissionMode"], "full");
        assert_eq!(node["diagMode"], "1");
        assert_eq!(node["trustedSenders"], "koder");
        assert_no_null(node);
    }
}
