//! Caps v3 for vault search, served on `vault/caps/<device>`.
//!
//! The document is JSON-LD. Keys are ontology local names from
//! `Ontology/caps-v3.schema.json`. This slice advertises `VaultSkill` only.
//! `CodeSkill`, `codeRoot`, and `maxTokensSuggest` are left out until a later
//! iteration. `ready` and `nCtx` are filled when a query arrives.
//!
//! When the host selects its llama model through the doorbell `LlamaSwitch`
//! env file (`~/.config/llama-server/model.env`), the provider also gets
//! `servesModel` (`id/<device>-<model id>`) and the comment names the live
//! model. Both appear only when `/props` `model_path` matches that file.
//!
//! When the allowlist `~/.config/llama-server/models.toml` can be read, the
//! provider also gets `availableModel` (those IRIs) and `@graph` holds a
//! typed `ChatModel` node for each entry (`label`, `fileName` basename only,
//! `configuredContext`, `hostedOn`). Paths, args and binaries stay off those
//! nodes and off the document fields. A missing or unreadable allowlist
//! omits `availableModel`.
//!
//! The same `comment` may also append a path-free `Command: llama-server …`
//! sentence taken from the process listening on the llama URL. The same line
//! is advertised structured as `launchCommand` (ontology #10), and each
//! `ChatModel` node carries its allowlist `modelId`. That line
//! keeps public flags and drops the binary path, the model path, `--host`,
//! `--port`, `--mcp-servers-config`, secrets, and any other value that looks
//! like a path. `LD_LIBRARY_PATH` is not advertised. If that process cannot
//! be read, the command sentence is omitted.
//!
//! `nCtx` is `default_generation_settings.n_ctx` from llama-server `GET /props`
//! (TowerX, 2026-11-27: 16384). There is no recorded `maxTokensSuggest` formula,
//! so that key is omitted.
//!
//! Doorbell workers that actually started append one `WorkerRuntime` node
//! each to `@graph`. With no `--caps-endpoint`, [`serve_runtime`] publishes
//! a document that holds only those nodes. Every agent also appends one
//! `ZenohSession` node. [`serve_zenoh`] publishes that node alone when the
//! process has neither a search provider nor a worker.
//!
//! All three also append the nodes of local caps fragments (`--caps-dir`,
//! see [`crate::caps_fragments`]), read again on every query, before the
//! `ZenohSession` node. That is how another program on the device (the
//! Strands coding agent) is advertised without a queryable of its own.

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::time::Duration;

use serde_json::{json, Map, Value};
use zenoh::Session;

use crate::caps_fragments::FragmentDir;
use crate::net::BoxError;

pub const CAPS_PREFIX: &str = "vault/caps";
/// Caps v3 (vault-ontology PR #25): Ask providers are Zorg agents with IRI
/// `id/agent-<workerId>`; a v2 document is treated as outdated by consumers.
pub const SCHEMA_VERSION: u64 = 3;
pub const CONTEXT_URL: &str = "https://pawelkat.github.io/vault-ontology/context/caps-v3.jsonld";
pub const ID_BASE: &str = "https://pawelkat.github.io/vault-ontology/id/";

/// Static facts for one host's vault-search chat provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VaultCapsIdentity {
    pub device: String,
    pub label: String,
    pub comment: String,
    /// Chat completions URL. Tailnet, not loopback.
    pub endpoint_url: String,
}

/// Values read at query time. `n_ctx` and `model` are omitted from the
/// document when `None`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct VaultCapsLive {
    pub ready: bool,
    pub n_ctx: Option<u64>,
    pub model: Option<LiveModel>,
    pub available: Vec<AvailableModel>,
    /// Path-free `llama-server` flags from the live process, if readable.
    pub launch: Option<String>,
}

/// The allowlisted model llama-server is serving now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveModel {
    pub id: String,
    pub label: String,
}

/// One allowlisted chat model, advertised without host paths or flags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvailableModel {
    pub id: String,
    pub label: String,
    pub file_name: String,
    pub ctx: u64,
}

/// Where to read readiness. Llama URL must be loopback HTTP.
#[derive(Debug, Clone)]
pub struct CapsProbe {
    pub llama_url: String,
    pub search_socket: PathBuf,
    pub timeout: Duration,
    /// `LlamaSwitch` model env file. A missing file leaves the model out.
    pub model_env: Option<PathBuf>,
    /// `LlamaSwitch` allowlist. A missing or unreadable file leaves
    /// `availableModel` out of the document.
    pub allowlist: Option<PathBuf>,
}

/// `~/.config/llama-server/model.env`.
pub fn default_model_env() -> Option<PathBuf> {
    std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".config/llama-server/model.env"))
}

/// `~/.config/llama-server/models.toml`.
pub fn default_allowlist() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .map(|home| PathBuf::from(home).join(".config/llama-server/models.toml"))
}

/// `vault/caps/<device>`
pub fn caps_key(device: &str) -> String {
    format!("{CAPS_PREFIX}/{device}")
}

pub fn default_label(device: &str) -> String {
    format!("{device} vault search")
}

pub fn default_comment() -> &'static str {
    "Chat proxy over llama-server with vault search. Read-only."
}

pub fn default_search_socket() -> PathBuf {
    if let Some(dir) = std::env::var_os("XDG_RUNTIME_DIR") {
        return PathBuf::from(dir).join("vault-search.sock");
    }
    let uid = std::fs::metadata("/proc/self")
        .ok()
        .map(|meta| {
            use std::os::unix::fs::MetadataExt;
            meta.uid()
        })
        .unwrap_or(0);
    PathBuf::from(format!("/tmp/vault-search-{uid}.sock"))
}

pub fn identity(
    device: &str,
    endpoint_url: &str,
    label: Option<&str>,
    comment: Option<&str>,
) -> Result<VaultCapsIdentity, String> {
    if !device_id_ok(device) {
        return Err(format!(
            "device {device:?} is not a caps device id (lowercase letters, digits, hyphens)"
        ));
    }
    if !endpoint_ok(endpoint_url) {
        return Err(format!(
            "caps endpoint is not an http(s) URL: {endpoint_url}"
        ));
    }
    let label = match label.map(str::trim).filter(|text| !text.is_empty()) {
        Some(text) => text.to_string(),
        None => default_label(device),
    };
    let comment = match comment.map(str::trim).filter(|text| !text.is_empty()) {
        Some(text) => text.to_string(),
        None => default_comment().to_string(),
    };
    Ok(VaultCapsIdentity {
        device: device.to_string(),
        label,
        comment,
        endpoint_url: endpoint_url.to_string(),
    })
}

/// IRI of this host's chat provider: the Zorg agent behind the doorbell worker
/// `<device>-qwen`, i.e. `id/agent-<device>-qwen` (one IRI per agent, caps v3).
pub fn chat_provider_iri(device: &str) -> String {
    format!("{ID_BASE}agent-{device}-qwen")
}

/// Caps v3 document. No `CodeSkill`, no `codeRoot`, no `maxTokensSuggest`, no nulls.
pub fn vault_caps_document(identity: &VaultCapsIdentity, live: &VaultCapsLive) -> Value {
    let mut provider = Map::new();
    provider.insert(
        "@id".into(),
        json!(chat_provider_iri(&identity.device)),
    );
    provider.insert("@type".into(), json!("ChatProvider"));
    provider.insert("label".into(), json!(identity.label));
    provider.insert("comment".into(), json!(provider_comment(identity, live)));
    provider.insert(
        "hostedOn".into(),
        json!({
            "@id": format!("{ID_BASE}{}", identity.device),
            "@type": "Device",
            "deviceId": identity.device,
        }),
    );
    provider.insert("providesSkill".into(), json!(["VaultSkill"]));
    if let Some(model) = &live.model {
        provider.insert(
            "servesModel".into(),
            json!(format!("{ID_BASE}{}-{}", identity.device, model.id)),
        );
    }
    if !live.available.is_empty() {
        provider.insert(
            "availableModel".into(),
            json!(live
                .available
                .iter()
                .map(|m| format!("{ID_BASE}{}-{}", identity.device, m.id))
                .collect::<Vec<_>>()),
        );
    }
    provider.insert("endpointUrl".into(), json!(identity.endpoint_url));
    provider.insert("transport".into(), json!("ChatProxy"));
    provider.insert("scope".into(), json!("Tailnet"));
    provider.insert("accessMode".into(), json!("ReadOnly"));
    provider.insert("requiresService".into(), json!(["LlamaServer"]));
    provider.insert("ready".into(), json!(live.ready));
    if let Some(n_ctx) = live.n_ctx.filter(|n| *n >= 1) {
        provider.insert("nCtx".into(), json!(n_ctx));
    }
    if let Some(launch) = live
        .launch
        .as_deref()
        .filter(|text| launch_command_ok(text))
    {
        provider.insert("launchCommand".into(), json!(launch));
    }
    let mut graph = vec![Value::Object(provider)];
    for model in &live.available {
        graph.push(chat_model_node(&identity.device, model));
    }
    json!({
        "@context": CONTEXT_URL,
        "schemaVersion": SCHEMA_VERSION,
        "@graph": graph,
    })
}

fn chat_model_node(device: &str, model: &AvailableModel) -> Value {
    json!({
        "@id": format!("{ID_BASE}{device}-{}", model.id),
        "@type": "ChatModel",
        "label": model.label,
        "modelId": model.id,
        "fileName": model.file_name,
        "configuredContext": model.ctx,
        "hostedOn": {
            "@id": format!("{ID_BASE}{device}"),
            "@type": "Device",
            "deviceId": device,
        },
    })
}

/// Read llama-server and the vault-searchd socket. Failure becomes `ready: false`
/// and an omitted `nCtx`, not an error, so a query still gets a document.
pub fn probe_vault_caps(probe: &CapsProbe) -> VaultCapsLive {
    let health = http_get(&join_url(&probe.llama_url, "/health"), probe.timeout).ok();
    let props = http_get(&join_url(&probe.llama_url, "/props"), probe.timeout).ok();
    let llama_ok = health.as_ref().is_some_and(|reply| reply.status == 200);
    let search_ok = UnixStream::connect(&probe.search_socket).is_ok();
    let n_ctx = props
        .as_ref()
        .and_then(|reply| n_ctx_from_props(&reply.body));
    let model = match (&probe.model_env, &props) {
        (Some(path), Some(reply)) if reply.status == 200 => live_model(path, &reply.body),
        _ => None,
    };
    let available = probe
        .allowlist
        .as_ref()
        .map(|path| load_available(path))
        .unwrap_or_default();
    let launch = parse_loopback(&probe.llama_url)
        .ok()
        .and_then(|target| launch_params_for_port(target.addr.port()));
    VaultCapsLive {
        ready: llama_ok && search_ok,
        n_ctx,
        model,
        available,
        launch,
    }
}

/// One comment. The live model name and the path-free command are sentences
/// on the end. Either is left out when it could not be read.
fn provider_comment(identity: &VaultCapsIdentity, live: &VaultCapsLive) -> String {
    let launch = live.launch.as_deref().filter(|text| !text.is_empty());
    if live.model.is_none() && launch.is_none() {
        return identity.comment.clone();
    }
    let mut text = identity.comment.trim_end().to_string();
    if let Some(model) = &live.model {
        text.push_str(&format!(" Live model: {}.", model.label));
    }
    if let Some(launch) = launch {
        text.push_str(&format!(" Command: {launch}."));
    }
    text
}

/// Ontology `launchCommand`: one line, no `/`, so no path can reach the wire.
fn launch_command_ok(text: &str) -> bool {
    !text.is_empty() && text.len() <= 1024 && !text.contains('/') && !text.contains('\n')
}

/// `llama-server` argv for the loopback listener on `port`, with local paths
/// and the bind address removed. `None` when the process is not `llama-server`
/// or its command line cannot be read.
fn launch_params_for_port(port: u16) -> Option<String> {
    let pid = listener_pid(port)?;
    let raw = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    let argv: Vec<String> = raw
        .split(|byte| *byte == 0)
        .filter(|part| !part.is_empty())
        .map(|part| String::from_utf8_lossy(part).into_owned())
        .collect();
    public_launch_line(&argv)
}

fn listener_pid(port: u16) -> Option<u32> {
    let inodes = listen_inodes(port);
    if inodes.is_empty() {
        return None;
    }
    let entries = std::fs::read_dir("/proc").ok()?;
    for entry in entries.flatten() {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        let Ok(fds) = std::fs::read_dir(entry.path().join("fd")) else {
            continue;
        };
        for fd in fds.flatten() {
            let Ok(target) = std::fs::read_link(fd.path()) else {
                continue;
            };
            let text = target.to_string_lossy();
            let Some(inode) = text
                .strip_prefix("socket:[")
                .and_then(|rest| rest.strip_suffix(']'))
            else {
                continue;
            };
            if inodes.iter().any(|want| want == inode) {
                return Some(pid);
            }
        }
    }
    None
}

fn listen_inodes(port: u16) -> Vec<String> {
    let mut out = Vec::new();
    for table in ["/proc/net/tcp", "/proc/net/tcp6"] {
        let Ok(text) = std::fs::read_to_string(table) else {
            continue;
        };
        out.extend(inodes_in_table(&text, port));
    }
    out
}

fn inodes_in_table(text: &str, port: u16) -> Vec<String> {
    let mut out = Vec::new();
    for line in text.lines().skip(1) {
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() < 10 || cols[3] != "0A" {
            continue;
        }
        let Some((addr, port_hex)) = cols[1].rsplit_once(':') else {
            continue;
        };
        let Ok(found) = u16::from_str_radix(port_hex, 16) else {
            continue;
        };
        if found == port && loopback_hex(addr) {
            out.push(cols[9].to_string());
        }
    }
    out
}

/// `127.0.0.1`, `::1`, and the wildcard binds that still accept loopback.
fn loopback_hex(addr: &str) -> bool {
    matches!(
        addr,
        "0100007F"
            | "00000000"
            | "00000000000000000000000001000000"
            | "00000000000000000000000000000000"
    )
}

/// Basename plus the flags a client can repeat. Drops argv0's directory,
/// model and config paths, `--host`, `--port`, and any value that is not a
/// short token (so a path cannot sneak through an unknown flag).
fn public_launch_line(argv: &[String]) -> Option<String> {
    let bin = argv.first()?.rsplit('/').next().unwrap_or("");
    if bin != "llama-server" {
        return None;
    }
    let flags = public_flags(&argv[1..]);
    if flags.is_empty() {
        return None;
    }
    Some(format!("{bin} {flags}"))
}

fn public_flags(args: &[String]) -> String {
    let mut out = Vec::new();
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if arg == "--" {
            break;
        }
        if hides_its_value(arg) {
            index += 1;
            if index < args.len() && !is_flag(&args[index]) {
                index += 1;
            }
            continue;
        }
        if is_flag(arg) && flag_ok(arg) {
            if index + 1 < args.len() && !is_flag(&args[index + 1]) {
                if value_ok(&args[index + 1]) {
                    out.push(arg.clone());
                    out.push(args[index + 1].clone());
                }
                index += 2;
                continue;
            }
            out.push(arg.clone());
        }
        index += 1;
    }
    out.join(" ")
}

fn hides_its_value(flag: &str) -> bool {
    matches!(
        flag,
        "-m" | "--model"
            | "--mmproj"
            | "--lora"
            | "--log-file"
            | "--mcp-servers-config"
            | "--models-dir"
            | "--chat-template-file"
            | "--ssl-cert-file"
            | "--ssl-key-file"
            | "--secret-file"
            | "--host"
            | "--port"
            | "--api-key"
            | "--hf-token"
    )
}

fn is_flag(arg: &str) -> bool {
    let Some(rest) = arg.strip_prefix('-') else {
        return false;
    };
    let rest = rest.strip_prefix('-').unwrap_or(rest);
    !rest.is_empty() && rest.parse::<f64>().is_err()
}

fn flag_ok(flag: &str) -> bool {
    let name = flag.trim_start_matches('-');
    !name.is_empty()
        && name.len() <= 40
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

fn value_ok(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 48
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b'+'))
}

fn load_available(path: &std::path::Path) -> Vec<AvailableModel> {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/"));
    let Ok(entries) = vault_doorbell::load_allowlist(path, &home) else {
        return Vec::new();
    };
    entries
        .into_iter()
        .map(|e| AvailableModel {
            id: e.id,
            label: e.label,
            file_name: e
                .path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("")
                .to_string(),
            ctx: u64::from(e.ctx),
        })
        .filter(|m| !m.file_name.is_empty() && vault_doorbell::model_id_ok(&m.id))
        .collect()
}

/// The model env selection, but only when `/props` `model_path` names the
/// same file. A stale or hand-edited env file is not advertised.
pub fn live_model(model_env: &std::path::Path, props_body: &[u8]) -> Option<LiveModel> {
    let selected = vault_doorbell::read_selected(model_env);
    let id = selected.id.filter(|id| vault_doorbell::model_id_ok(id))?;
    let want = selected.path?;
    let props: Value = serde_json::from_slice(props_body).ok()?;
    let have = props.get("model_path").and_then(Value::as_str)?;
    let base = |p: &str| p.rsplit('/').next().unwrap_or(p).to_string();
    if base(have) != base(&want) {
        return None;
    }
    let label = selected
        .label
        .filter(|l| !l.is_empty() && l.len() <= 80 && !l.contains('\n'))
        .unwrap_or_else(|| id.clone());
    Some(LiveModel { id, label })
}

pub fn n_ctx_from_props(body: &[u8]) -> Option<u64> {
    let value: Value = serde_json::from_slice(body).ok()?;
    value
        .pointer("/default_generation_settings/n_ctx")
        .and_then(Value::as_u64)
        .filter(|n| *n >= 1)
}

/// Answer `vault/caps/<device>`. The device id is the one the agent was
/// started with, so the same binary serves TowerX and Nitro. Each query
/// probes again. `runtime` nodes, from workers that actually started, are
/// appended to `@graph`, then one `ZenohSession` with the routers linked
/// at that moment. Dropping the guard stops it.
pub async fn serve(
    session: &Session,
    identity: VaultCapsIdentity,
    probe: CapsProbe,
    runtime: Vec<Value>,
    zenoh: crate::zenoh_caps::ZenohStatic,
    fragments: Option<FragmentDir>,
    status: Option<crate::sync_status::StatusSource>,
) -> Result<CapsGuard, BoxError> {
    let key = caps_key(&identity.device);
    let queryable = session.declare_queryable(&key).complete(true).await?;
    let reply_key = key.clone();
    let runtime_count = runtime.len();
    let live_session = session.clone();
    log_fragment_dir(fragments.as_ref());
    let task = tokio::spawn(async move {
        while let Ok(query) = queryable.recv_async().await {
            let identity = identity.clone();
            let probe = probe.clone();
            let live = tokio::task::spawn_blocking(move || probe_vault_caps(&probe))
                .await
                .unwrap_or_default();
            let mut doc = vault_caps_document(&identity, &live);
            append_runtime_nodes(&mut doc, &runtime);
            crate::sync_status::append_agent_nodes(&mut doc, status.as_ref()).await;
            append_fragments(&mut doc, fragments.as_ref()).await;
            let linked = crate::zenoh_caps::linked_router_ids(&live_session).await;
            crate::zenoh_caps::append_session(&mut doc, &zenoh, &linked);
            let body = serde_json::to_vec(&doc).unwrap_or_default();
            // A wildcard query still comes back on this device's own key.
            let _ = query.reply(reply_key.clone(), body).await;
        }
    });
    if runtime_count == 0 {
        tracing::info!("caps queryable {key} (VaultSkill only)");
    } else {
        tracing::info!(
            "caps queryable {key} (VaultSkill plus {runtime_count} WorkerRuntime node(s))"
        );
    }
    Ok(CapsGuard { task })
}

/// Appends the nodes of the local fragment directory, if any.
async fn append_fragments(doc: &mut Value, fragments: Option<&FragmentDir>) {
    if let Some(dir) = fragments {
        let loaded = dir.load_async().await;
        crate::caps_fragments::merge_into(doc, &loaded.nodes);
    }
}

fn log_fragment_dir(fragments: Option<&FragmentDir>) {
    if let Some(dir) = fragments {
        tracing::info!(
            "caps fragments read from {} on each query",
            dir.dir.display()
        );
    }
}

fn append_runtime_nodes(doc: &mut Value, nodes: &[Value]) {
    if nodes.is_empty() {
        return;
    }
    if let Some(graph) = doc.get_mut("@graph").and_then(Value::as_array_mut) {
        graph.extend(nodes.iter().cloned());
    }
}

/// Answer `vault/caps/<device>` with `WorkerRuntime` nodes plus the
/// `ZenohSession`. Used when doorbell workers are running and
/// `--caps-endpoint` is unset.
pub async fn serve_runtime(
    session: &Session,
    device: &str,
    nodes: Vec<Value>,
    zenoh: crate::zenoh_caps::ZenohStatic,
    fragments: Option<FragmentDir>,
    status: Option<crate::sync_status::StatusSource>,
) -> Result<CapsGuard, BoxError> {
    if nodes.is_empty() {
        return Err("no WorkerRuntime nodes to serve".into());
    }
    let key = caps_key(device);
    let queryable = session.declare_queryable(&key).complete(true).await?;
    let reply_key = key.clone();
    let count = nodes.len();
    let live_session = session.clone();
    log_fragment_dir(fragments.as_ref());
    let task = tokio::spawn(async move {
        while let Ok(query) = queryable.recv_async().await {
            let mut doc = vault_doorbell::runtime_document(&nodes);
            crate::sync_status::append_agent_nodes(&mut doc, status.as_ref()).await;
            append_fragments(&mut doc, fragments.as_ref()).await;
            let linked = crate::zenoh_caps::linked_router_ids(&live_session).await;
            crate::zenoh_caps::append_session(&mut doc, &zenoh, &linked);
            let body = serde_json::to_vec(&doc).unwrap_or_default();
            let _ = query.reply(reply_key.clone(), body).await;
        }
    });
    tracing::info!(
        "caps queryable {key} (WorkerRuntime plus ZenohSession, {count} worker node(s))"
    );
    Ok(CapsGuard { task })
}

/// Answer `vault/caps/<device>` with the `ZenohSession` plus any local
/// fragments. Used when the agent has neither a search provider nor a
/// running doorbell worker. A query that would get an empty `@graph` gets
/// no reply.
pub async fn serve_zenoh(
    session: &Session,
    zenoh: crate::zenoh_caps::ZenohStatic,
    fragments: Option<FragmentDir>,
    status: Option<crate::sync_status::StatusSource>,
) -> Result<CapsGuard, BoxError> {
    let publish_session = crate::zenoh_caps::publishable(&zenoh);
    if !publish_session && fragments.is_none() && status.is_none() {
        return Err("zenoh session not advertised".into());
    }
    let key = caps_key(&zenoh.device);
    let queryable = session.declare_queryable(&key).complete(true).await?;
    let reply_key = key.clone();
    let live_session = session.clone();
    let task_fragments = fragments.clone();
    let task = tokio::spawn(async move {
        while let Ok(query) = queryable.recv_async().await {
            let mut doc = json!({
                "@context": CONTEXT_URL,
                "schemaVersion": SCHEMA_VERSION,
                "@graph": [],
            });
            crate::sync_status::append_agent_nodes(&mut doc, status.as_ref()).await;
            append_fragments(&mut doc, task_fragments.as_ref()).await;
            if publish_session {
                let linked = crate::zenoh_caps::linked_router_ids(&live_session).await;
                crate::zenoh_caps::append_session(&mut doc, &zenoh, &linked);
            }
            if doc["@graph"].as_array().is_none_or(|g| g.is_empty()) {
                continue;
            }
            let body = serde_json::to_vec(&doc).unwrap_or_default();
            let _ = query.reply(reply_key.clone(), body).await;
        }
    });
    if publish_session {
        tracing::info!("caps queryable {key} (ZenohSession plus local fragments)");
    } else {
        tracing::info!("caps queryable {key} (local fragments only)");
    }
    log_fragment_dir(fragments.as_ref());
    Ok(CapsGuard { task })
}

pub struct CapsGuard {
    task: tokio::task::JoinHandle<()>,
}

impl Drop for CapsGuard {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) fn device_id_ok(device: &str) -> bool {
    let mut parts = device.split('-');
    match parts.next() {
        Some(first) if part_ok(first) => parts.all(part_ok),
        _ => false,
    }
}

fn part_ok(part: &str) -> bool {
    !part.is_empty()
        && part
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

fn endpoint_ok(url: &str) -> bool {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"));
    matches!(
        rest,
        Some(rest) if !rest.is_empty() && !url.chars().any(char::is_whitespace)
    )
}

pub(crate) fn join_url(base: &str, path: &str) -> String {
    format!("{}{}", base.trim_end_matches('/'), path)
}

pub(crate) struct HttpReply {
    pub(crate) status: u16,
    pub(crate) body: Vec<u8>,
}

pub(crate) fn http_get(url: &str, timeout: Duration) -> Result<HttpReply, String> {
    let target = parse_loopback(url)?;
    let mut stream = TcpStream::connect_timeout(&target.addr, timeout)
        .map_err(|err| format!("connect {}: {err}", target.addr))?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|err| err.to_string())?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|err| err.to_string())?;
    let request = format!(
        "GET {} HTTP/1.0\r\nHost: {}\r\nConnection: close\r\n\r\n",
        target.path, target.host_header
    );
    stream
        .write_all(request.as_bytes())
        .map_err(|err| err.to_string())?;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if buf.len() > 1_000_000 {
                    return Err("caps probe response is over 1 MB".into());
                }
            }
            Err(err)
                if err.kind() == std::io::ErrorKind::TimedOut
                    || err.kind() == std::io::ErrorKind::WouldBlock =>
            {
                if buf.is_empty() {
                    return Err(format!("read {url}: {err}"));
                }
                break;
            }
            Err(err) => return Err(format!("read {url}: {err}")),
        }
    }
    let header_end = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| format!("no HTTP headers from {url}"))?;
    let head = String::from_utf8_lossy(&buf[..header_end]);
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| format!("bad status line from {url}"))?;
    Ok(HttpReply {
        status,
        body: buf[header_end + 4..].to_vec(),
    })
}

struct LoopbackTarget {
    addr: std::net::SocketAddr,
    host_header: String,
    path: String,
}

fn parse_loopback(url: &str) -> Result<LoopbackTarget, String> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| format!("caps probe refuses non-http URL {url}"))?;
    let (authority, path) = match rest.split_once('/') {
        Some((authority, path)) => (authority, format!("/{path}")),
        None => (rest, "/".to_string()),
    };
    if authority.is_empty() || authority.contains('@') {
        return Err(format!("caps probe refuses URL {url}"));
    }
    let host_port = if let Some(host) = authority.strip_prefix('[') {
        let (host, port) = host
            .split_once("]:")
            .ok_or_else(|| format!("caps probe refuses URL {url}"))?;
        (host.to_string(), port.to_string())
    } else if let Some((host, port)) = authority.rsplit_once(':') {
        (host.to_string(), port.to_string())
    } else {
        (authority.to_string(), "80".to_string())
    };
    if !matches!(host_port.0.as_str(), "127.0.0.1" | "localhost" | "::1") {
        return Err(format!(
            "caps probe refuses non-loopback host {}",
            host_port.0
        ));
    }
    let addr = format!("{}:{}", host_port.0, host_port.1)
        .to_socket_addrs()
        .map_err(|err| err.to_string())?
        .next()
        .ok_or_else(|| format!("no address for {url}"))?;
    Ok(LoopbackTarget {
        addr,
        host_header: authority.to_string(),
        path,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> VaultCapsIdentity {
        identity(
            "towerx",
            "https://towerx.tailf52603.ts.net/v1/chat/completions",
            Some("TowerX chat proxy"),
            Some("Qwen3.5-9B Q5_K_M on llama-server behind the chat proxy. Vault search only."),
        )
        .unwrap()
    }

    #[test]
    fn vault_skill_document_omits_code_and_unknown_live_fields() {
        let doc = vault_caps_document(
            &sample(),
            &VaultCapsLive {
                ready: true,
                n_ctx: Some(16384),
                model: None,
                available: vec![],
                launch: None,
            },
        );
        assert_eq!(doc["schemaVersion"], 3);
        assert_eq!(doc["@context"], CONTEXT_URL);
        let provider = &doc["@graph"][0];
        assert_eq!(
            provider["@id"],
            "https://pawelkat.github.io/vault-ontology/id/agent-towerx-qwen"
        );
        assert_eq!(provider["@type"], "ChatProvider");
        assert_eq!(provider["providesSkill"], json!(["VaultSkill"]));
        assert_eq!(provider["requiresService"], json!(["LlamaServer"]));
        assert_eq!(provider["transport"], "ChatProxy");
        assert_eq!(provider["scope"], "Tailnet");
        assert_eq!(provider["accessMode"], "ReadOnly");
        assert_eq!(provider["hostedOn"]["deviceId"], "towerx");
        assert_eq!(provider["hostedOn"]["@type"], "Device");
        assert_eq!(provider["ready"], true);
        assert_eq!(provider["nCtx"], 16384);
        let text = doc.to_string();
        assert!(!text.contains("CodeSkill"));
        assert!(!text.contains("codeRoot"));
        assert!(!text.contains("maxTokensSuggest"));
        assert!(!text.contains("null"));
        assert!(!text.contains("\"tools\""));
        assert!(provider.get("servesModel").is_none());
        assert!(provider.get("availableModel").is_none());
        assert_eq!(doc["@graph"].as_array().unwrap().len(), 1);
        assert_eq!(caps_key("towerx"), "vault/caps/towerx");
    }

    #[test]
    fn omits_n_ctx_when_the_probe_cannot_read_it() {
        let doc = vault_caps_document(
            &sample(),
            &VaultCapsLive {
                ready: false,
                n_ctx: None,
                model: None,
                available: vec![],
                launch: None,
            },
        );
        let provider = &doc["@graph"][0];
        assert_eq!(provider["ready"], false);
        assert!(provider.get("nCtx").is_none());
    }

    #[test]
    fn live_model_adds_serves_model_and_names_it_in_the_comment() {
        let doc = vault_caps_document(
            &sample(),
            &VaultCapsLive {
                ready: true,
                n_ctx: Some(8192),
                model: Some(LiveModel {
                    id: "gemma-4-12b-it-q4_k_m".into(),
                    label: "Gemma 4 12B-it Q4_K_M".into(),
                }),
                available: vec![],
                launch: None,
            },
        );
        let provider = &doc["@graph"][0];
        assert_eq!(
            provider["servesModel"],
            "https://pawelkat.github.io/vault-ontology/id/towerx-gemma-4-12b-it-q4_k_m"
        );
        assert_eq!(provider["nCtx"], 8192);
        assert!(provider["comment"]
            .as_str()
            .unwrap()
            .ends_with("Live model: Gemma 4 12B-it Q4_K_M."));
        assert!(!provider["comment"].as_str().unwrap().contains("Command:"));
    }

    #[test]
    fn comment_states_the_path_free_command() {
        let doc = vault_caps_document(
            &sample(),
            &VaultCapsLive {
                ready: true,
                n_ctx: Some(32768),
                model: Some(LiveModel {
                    id: "bonsai-2.5-27b-q2_0".into(),
                    label: "Ternary Bonsai 2.5 27B Q2_0".into(),
                }),
                available: vec![],
                launch: Some(
                    "llama-server -ngl 99 -c 32768 --parallel 1 --cache-type-k q4_0 --min-p 0"
                        .into(),
                ),
            },
        );
        let comment = doc["@graph"][0]["comment"].as_str().unwrap();
        assert!(comment.contains("Live model: Ternary Bonsai 2.5 27B Q2_0."));
        assert!(comment.ends_with(
            "Command: llama-server -ngl 99 -c 32768 --parallel 1 --cache-type-k q4_0 --min-p 0."
        ));
        assert!(!comment.contains('/'));
        assert_eq!(
            doc["@graph"][0]["launchCommand"],
            "llama-server -ngl 99 -c 32768 --parallel 1 --cache-type-k q4_0 --min-p 0"
        );
    }

    #[test]
    fn launch_command_is_omitted_when_unknown_or_not_path_free() {
        let mut live = VaultCapsLive {
            ready: true,
            ..VaultCapsLive::default()
        };
        let doc = vault_caps_document(&sample(), &live);
        assert!(doc["@graph"][0].get("launchCommand").is_none());
        live.launch = Some("llama-server -m /home/pawel/models/x.gguf".into());
        let doc = vault_caps_document(&sample(), &live);
        assert!(doc["@graph"][0].get("launchCommand").is_none());
    }

    #[test]
    fn public_launch_line_keeps_flags_and_drops_local_paths() {
        let argv = [
            "/home/pawel/llama.cpp-upstream-build/bin/llama-server",
            "-m",
            "/home/pawel/models/Ternary-Bonsai-2.5-27B-Q2_0.gguf",
            "-ngl",
            "99",
            "-fa",
            "on",
            "-c",
            "32768",
            "--parallel",
            "1",
            "--cache-type-k",
            "q4_0",
            "--cache-type-v",
            "q4_0",
            "-b",
            "256",
            "-ub",
            "64",
            "--temp",
            "1.0",
            "--top-p",
            "0.95",
            "--top-k",
            "20",
            "--min-p",
            "0",
            "--jinja",
            "--host",
            "127.0.0.1",
            "--port",
            "8090",
            "--mcp-servers-config",
            "/home/pawel/projects/VaultSearch/contrib/mcp.json",
            "--secret-file",
            "/home/pawel/.config/token",
        ]
        .map(str::to_string);
        let line = public_launch_line(&argv).unwrap();
        assert_eq!(
            line,
            "llama-server -ngl 99 -fa on -c 32768 --parallel 1 --cache-type-k q4_0 --cache-type-v q4_0 -b 256 -ub 64 --temp 1.0 --top-p 0.95 --top-k 20 --min-p 0 --jinja"
        );
        assert!(!line.contains('/'));
        assert!(!line.contains("127.0.0.1"));
        assert!(!line.contains("8090"));
        assert!(!line.contains("LD_LIBRARY_PATH"));
        assert!(public_launch_line(&["/usr/bin/python3".to_string()]).is_none());
    }

    #[test]
    fn tcp_table_inode_matches_loopback_listen() {
        let text = "\
  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0100007F:1F90 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 4826546 1 0000000000000000 100 0 0 10 0
   1: 0100007F:0050 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 99 1 0000000000000000 100 0 0 10 0
   2: 58304F64:01BB 00000000:0000 01 00000000:00000000 00:00000000 00000000     0        0 7 1 0000000000000000 100 0 0 10 0
";
        assert_eq!(inodes_in_table(text, 8080), vec!["4826546".to_string()]);
        assert!(inodes_in_table(text, 443).is_empty());
    }

    #[test]
    fn live_model_needs_props_to_match_the_env_file() {
        let dir = tempfile::tempdir().unwrap();
        let env = dir.path().join("model.env");
        std::fs::write(
            &env,
            "LLAMA_MODEL_ID=qwen3.5-9b-q5_k_m\nLLAMA_MODEL_LABEL=\"Qwen3.5-9B Q5_K_M\"\nLLAMA_MODEL=/home/pawel/models/Qwen3.5-9B-Q5_K_M.gguf\nLLAMA_CTX=16384\n",
        )
        .unwrap();
        let same = br#"{"model_path":"/home/pawel/models/Qwen3.5-9B-Q5_K_M.gguf"}"#;
        let model = live_model(&env, same).unwrap();
        assert_eq!(model.id, "qwen3.5-9b-q5_k_m");
        assert_eq!(model.label, "Qwen3.5-9B Q5_K_M");
        let other = br#"{"model_path":"/home/pawel/models/Other.gguf"}"#;
        assert!(live_model(&env, other).is_none());
        assert!(live_model(&env, b"{}").is_none());
        assert!(live_model(&dir.path().join("missing.env"), same).is_none());
    }

    #[test]
    fn allowlist_adds_available_models_and_chat_model_nodes() {
        let dir = tempfile::tempdir().unwrap();
        let toml = dir.path().join("models.toml");
        std::fs::write(
            &toml,
            "[[model]]\n\
id = \"qwen3.5-9b-q5_k_m\"\n\
label = \"Qwen3.5-9B Q5_K_M\"\n\
path = \"/home/pawel/models/Qwen3.5-9B-Q5_K_M.gguf\"\n\
ctx = 16384\n\
[[model]]\n\
id = \"bonsai-2.5-27b-q2_0\"\n\
label = \"Ternary Bonsai 2.5 27B Q2_0\"\n\
path = \"/home/pawel/models/Ternary-Bonsai-2.5-27B-Q2_0.gguf\"\n\
ctx = 32768\n\
binary = \"/home/pawel/llama.cpp-upstream-build/bin/llama-server\"\n\
ld_library_path = \"/home/pawel/cuda-13.2.0/lib64\"\n",
        )
        .unwrap();
        let available = load_available(&toml);
        assert_eq!(available.len(), 2);
        assert_eq!(available[0].file_name, "Qwen3.5-9B-Q5_K_M.gguf");
        assert_eq!(available[1].id, "bonsai-2.5-27b-q2_0");
        let doc = vault_caps_document(
            &sample(),
            &VaultCapsLive {
                ready: true,
                n_ctx: Some(16384),
                model: Some(LiveModel {
                    id: "qwen3.5-9b-q5_k_m".into(),
                    label: "Qwen3.5-9B Q5_K_M".into(),
                }),
                available,
                launch: None,
            },
        );
        let graph = doc["@graph"].as_array().unwrap();
        assert_eq!(graph.len(), 3);
        let provider = &graph[0];
        assert_eq!(
            provider["servesModel"],
            "https://pawelkat.github.io/vault-ontology/id/towerx-qwen3.5-9b-q5_k_m"
        );
        assert_eq!(
            provider["availableModel"],
            json!([
                "https://pawelkat.github.io/vault-ontology/id/towerx-qwen3.5-9b-q5_k_m",
                "https://pawelkat.github.io/vault-ontology/id/towerx-bonsai-2.5-27b-q2_0"
            ])
        );
        let bonsai = &graph[2];
        assert_eq!(
            bonsai["@id"],
            "https://pawelkat.github.io/vault-ontology/id/towerx-bonsai-2.5-27b-q2_0"
        );
        assert_eq!(bonsai["@type"], "ChatModel");
        assert_eq!(bonsai["label"], "Ternary Bonsai 2.5 27B Q2_0");
        assert_eq!(bonsai["modelId"], "bonsai-2.5-27b-q2_0");
        assert_eq!(graph[1]["modelId"], "qwen3.5-9b-q5_k_m");
        assert_eq!(bonsai["fileName"], "Ternary-Bonsai-2.5-27B-Q2_0.gguf");
        assert_eq!(bonsai["configuredContext"], 32768);
        assert_eq!(bonsai["hostedOn"]["deviceId"], "towerx");
        let text = doc.to_string();
        assert!(!text.contains("/home/pawel"));
        assert!(!text.contains("llama.cpp-upstream"));
        assert!(!text.contains("LD_LIBRARY_PATH"));
        assert!(!text.contains("cuda-13"));
        assert!(!text.contains("null"));
    }

    #[test]
    fn missing_allowlist_omits_available_model() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("models.toml");
        assert!(load_available(&missing).is_empty());
        let doc = vault_caps_document(
            &sample(),
            &VaultCapsLive {
                ready: true,
                n_ctx: Some(16384),
                model: None,
                available: load_available(&missing),
                launch: None,
            },
        );
        let provider = &doc["@graph"][0];
        assert!(provider.get("availableModel").is_none());
        assert_eq!(doc["@graph"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn rejects_a_bad_device_or_endpoint() {
        assert!(identity("TowerX", "https://towerx.example/v1", None, None).is_err());
        assert!(identity("towerx", "not a url", None, None).is_err());
        assert!(parse_loopback("http://192.168.1.10:8080/props").is_err());
        assert!(parse_loopback("https://127.0.0.1:8080/props").is_err());
    }

    #[test]
    fn runtime_nodes_on_a_full_provider_document_validate() {
        let dir = tempfile::tempdir().unwrap();
        let models = dir.path().join("models.toml");
        std::fs::write(
            &models,
            "[[model]]\nid = \"qwen3\"\npath = \"/m/q.gguf\"\nctx = 2048\n",
        )
        .unwrap();
        let map = std::collections::BTreeMap::from([
            ("VAULT_DOORBELL_ENABLE".into(), "1".into()),
            ("VAULT_DOORBELL_DEVICE".into(), "towerx".into()),
            ("VAULT_DOORBELL_WORKER".into(), "towerx-qwen".into()),
            ("VAULT_DOORBELL_RUNNER".into(), "QwenProxy".into()),
            (
                "VAULT_DOORBELL_PROXY".into(),
                "http://127.0.0.1:8082".into(),
            ),
            ("VAULT_DOORBELL_GROK_ENABLE".into(), "1".into()),
            ("VAULT_DOORBELL_GROK_WORKER".into(), "towerx-grok".into()),
            (
                "VAULT_DOORBELL_GROK_WORKDIR".into(),
                "/tmp/grok-work".into(),
            ),
            ("VAULT_DOORBELL_LLAMA_ENABLE".into(), "1".into()),
            (
                "VAULT_DOORBELL_LLAMA_MODELS".into(),
                models.display().to_string(),
            ),
            (
                "VAULT_DOORBELL_LLAMA_MODEL_ENV".into(),
                dir.path().join("model.env").display().to_string(),
            ),
        ]);
        let host = vault_doorbell::host_from(&map).unwrap().unwrap();
        let build = vault_doorbell::BuildInfo::new(
            "vault-events",
            "0.1.0",
            "5cc72be",
            "5cc72be941874b82d459127a873d29b2f1440044",
        );
        let nodes = vault_doorbell::runtime_nodes(&host, &build);
        assert_eq!(nodes.len(), 3);
        let mut doc = vault_caps_document(
            &sample(),
            &VaultCapsLive {
                ready: true,
                n_ctx: Some(16384),
                model: Some(LiveModel {
                    id: "qwen3".into(),
                    label: "Qwen3".into(),
                }),
                available: vec![AvailableModel {
                    id: "qwen3".into(),
                    label: "Qwen3".into(),
                    file_name: "q.gguf".into(),
                    ctx: 2048,
                }],
                launch: Some("llama-server -ngl 99 -c 16384".into()),
            },
        );
        append_runtime_nodes(&mut doc, &nodes);
        let types: Vec<&str> = doc["@graph"]
            .as_array()
            .unwrap()
            .iter()
            .map(|node| node["@type"].as_str().unwrap())
            .collect();
        assert!(types.contains(&"ChatProvider"));
        assert!(types.contains(&"ChatModel"));
        assert!(types.contains(&"WorkerRuntime"));
        vault_doorbell::validate_caps(&doc).unwrap();
    }

    #[test]
    fn reads_n_ctx_from_the_towerx_props_shape() {
        let body = br#"{"n_ctx": null, "default_generation_settings": {"n_ctx": 16384}}"#;
        assert_eq!(n_ctx_from_props(body), Some(16384));
        assert_eq!(
            n_ctx_from_props(br#"{"default_generation_settings": {}}"#),
            None
        );
        assert_eq!(
            n_ctx_from_props(br#"{"default_generation_settings": {"n_ctx": 0}}"#),
            None
        );
    }

    /// `vault/caps/**` must be answered on each configured device key.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wildcard_query_is_answered_on_each_device_key() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let listen = format!("tcp/127.0.0.1:{port}");
        let endpoint = std::slice::from_ref(&listen);
        let _router = zenoh::open(crate::net::router_config(endpoint, &[]).unwrap())
            .await
            .unwrap();
        let agent = zenoh::open(crate::net::client_config(endpoint).unwrap())
            .await
            .unwrap();
        let querier = zenoh::open(crate::net::client_config(endpoint).unwrap())
            .await
            .unwrap();
        let probe = CapsProbe {
            llama_url: "http://127.0.0.1:9".into(),
            search_socket: PathBuf::from("/tmp/vault-search-caps-key-test.sock"),
            timeout: Duration::from_millis(50),
            model_env: None,
            allowlist: None,
        };
        let devices = ["nitro5", "towerx"];
        let mut _guards = Vec::new();
        for device in devices {
            let identity = identity(
                device,
                &format!("https://{device}.example/v1/chat/completions"),
                None,
                None,
            )
            .unwrap();
            _guards.push(
                serve(
                    &agent,
                    identity,
                    probe.clone(),
                    Vec::new(),
                    crate::zenoh_caps::ZenohStatic {
                        device: device.into(),
                        role: "client".into(),
                        listen: vec![],
                        connect: vec![listen.clone()],
                    },
                    None,
                    None,
                )
                .await
                .unwrap(),
            );
        }

        let mut keys = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while keys.len() < devices.len() && tokio::time::Instant::now() < deadline {
            keys.clear();
            let replies = querier
                .get("vault/caps/**")
                .target(zenoh::query::QueryTarget::All)
                .consolidation(zenoh::query::ConsolidationMode::None)
                .timeout(Duration::from_secs(2))
                .await
                .unwrap();
            while let Ok(reply) = replies.recv_async().await {
                let sample = reply.result().unwrap();
                let key = sample.key_expr().as_str().to_string();
                let doc: Value = serde_json::from_slice(&sample.payload().to_bytes()).unwrap();
                let device = doc["@graph"][0]["hostedOn"]["deviceId"]
                    .as_str()
                    .unwrap()
                    .to_string();
                assert_eq!(key, caps_key(&device));
                let session = doc["@graph"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|node| node["@type"] == "ZenohSession")
                    .expect("ZenohSession");
                assert_eq!(session["zenohRole"], "client");
                assert_eq!(session["hostedOn"]["deviceId"], device);
                keys.push(key);
            }
            keys.sort();
            keys.dedup();
            if keys.len() < devices.len() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        assert_eq!(
            keys,
            vec![
                "vault/caps/nitro5".to_string(),
                "vault/caps/towerx".to_string()
            ]
        );
    }

    /// Fragments in `--caps-dir` reach a real Zenoh GET of
    /// `vault/caps/<device>`, are read again on each query, and a malformed
    /// file does not break the reply.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn caps_reply_over_zenoh_carries_local_fragments() {
        use crate::caps_fragments::{sample_coding_agent_fragment, FragmentDir};
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let listen = format!("tcp/127.0.0.1:{port}");
        let endpoint = std::slice::from_ref(&listen);
        let _router = zenoh::open(crate::net::router_config(endpoint, &[]).unwrap())
            .await
            .unwrap();
        let agent = zenoh::open(crate::net::client_config(endpoint).unwrap())
            .await
            .unwrap();
        let querier = zenoh::open(crate::net::client_config(endpoint).unwrap())
            .await
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, doc: &Value| {
            std::fs::write(dir.path().join(name), serde_json::to_vec(doc).unwrap()).unwrap()
        };
        write(
            "towerx-coding-agent.json",
            &sample_coding_agent_fragment("towerx", true),
        );
        std::fs::write(dir.path().join("broken.json"), b"{").unwrap();
        let fragments =
            FragmentDir::new(dir.path().to_path_buf(), "towerx", Duration::from_secs(180));
        let zenoh_static = |device: &str| crate::zenoh_caps::ZenohStatic {
            device: device.into(),
            role: "client".into(),
            listen: vec![],
            connect: vec![listen.clone()],
        };
        let probe = CapsProbe {
            llama_url: "http://127.0.0.1:9".into(),
            search_socket: PathBuf::from("/tmp/vault-search-caps-fragment-test.sock"),
            timeout: Duration::from_millis(50),
            model_env: None,
            allowlist: None,
        };
        let identity = identity(
            "towerx",
            "https://towerx.example/v1/chat/completions",
            None,
            None,
        )
        .unwrap();
        let _towerx = serve(
            &agent,
            identity,
            probe,
            Vec::new(),
            zenoh_static("towerx"),
            Some(fragments.clone()),
            None,
        )
        .await
        .unwrap();
        // A device with neither provider nor worker: fragments plus session.
        let other_dir = tempfile::tempdir().unwrap();
        std::fs::write(
            other_dir.path().join("a.json"),
            serde_json::to_vec(&sample_coding_agent_fragment("nitro5", false)).unwrap(),
        )
        .unwrap();
        let _nitro = serve_zenoh(
            &agent,
            zenoh_static("nitro5"),
            Some(FragmentDir::new(
                other_dir.path().to_path_buf(),
                "nitro5",
                Duration::from_secs(180),
            )),
            None,
        )
        .await
        .unwrap();

        async fn get(querier: &Session, key: &str) -> Option<Value> {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while tokio::time::Instant::now() < deadline {
                let replies = querier
                    .get(key)
                    .timeout(Duration::from_secs(2))
                    .await
                    .unwrap();
                if let Ok(reply) = replies.recv_async().await {
                    let sample = reply.result().unwrap();
                    return Some(serde_json::from_slice(&sample.payload().to_bytes()).unwrap());
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            None
        }
        let node = |doc: &Value, ty: &str| {
            doc["@graph"]
                .as_array()
                .unwrap()
                .iter()
                .find(|n| n["@type"] == ty)
                .cloned()
        };

        let doc = get(&querier, "vault/caps/towerx")
            .await
            .expect("towerx reply");
        vault_doorbell::validate_caps(&doc).unwrap();
        let types: Vec<&str> = doc["@graph"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| n["@type"].as_str().unwrap())
            .collect();
        assert_eq!(
            types,
            [
                "ChatProvider",
                "CodingAgent",
                "WorkerSnapshot",
                "ZenohSession"
            ]
        );
        let coding = node(&doc, "CodingAgent").unwrap();
        assert_eq!(coding["ready"], true);
        assert_eq!(
            coding["handledByWorker"],
            format!("{ID_BASE}worker-towerx-coding-agent")
        );

        // Rewritten fragment: the next query sees it.
        write(
            "towerx-coding-agent.json",
            &sample_coding_agent_fragment("towerx", false),
        );
        let doc = get(&querier, "vault/caps/towerx").await.unwrap();
        assert_eq!(node(&doc, "CodingAgent").unwrap()["ready"], false);

        // Removed fragment: gone from the reply, the rest still served.
        std::fs::remove_file(dir.path().join("towerx-coding-agent.json")).unwrap();
        let doc = get(&querier, "vault/caps/towerx").await.unwrap();
        assert!(node(&doc, "CodingAgent").is_none());
        vault_doorbell::validate_caps(&doc).unwrap();

        let doc = get(&querier, "vault/caps/nitro5")
            .await
            .expect("nitro5 reply");
        vault_doorbell::validate_caps(&doc).unwrap();
        assert_eq!(
            node(&doc, "CodingAgent").unwrap()["hostedOn"]["deviceId"],
            "nitro5"
        );
        assert!(node(&doc, "ZenohSession").is_some());
    }
}
