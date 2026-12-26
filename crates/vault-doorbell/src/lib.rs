//! Doorbell worker and callback bridge, loaded by the `vault-events` binary.
//!
//! Both modules use the process's Zenoh session ([`vault_common`]). They do
//! not open a second session and they do not run as their own process.
//!
//! - Worker: `VAULT_DOORBELL_ENABLE=1` in `~/.config/vault-doorbell/config.env`.
//! - Callback bridge: `VAULT_DOORBELL_BRIDGE=1` in the same file. Webhook
//!   URLs live in `~/.config/vault-doorbell/webhooks.env`, never in the vault.
//! - `VAULT_DOORBELL_GROK_ENABLE=1` also starts the Grok worker on the same
//!   session.
//! - `VAULT_DOORBELL_LLAMA_ENABLE=1` also starts the `LlamaSwitch` worker
//!   (list or switch the one llama-server model from a host allowlist).

mod bridge;
mod config;
mod context;
mod deliver;
mod diag;
mod duration;
mod grok_io;
mod keys;
mod llama;
mod model;
mod notes;
mod plan;
mod policy;
pub mod profile;
mod result;
mod runner;
mod runtime;
mod spool;
mod validate;
mod webhooks;
mod worker;

pub use bridge::Handle as BridgeHandle;
pub use config::{
    config_path, grok_diag_mode, host_from, load, load_bridge, load_llama, webhooks_path,
    BridgeSettings, Host, LlamaWorker, Settings,
};
pub use diag::{redact_env_value, report as diag_report, DiagOptions};
pub use llama::{
    load_allowlist, model_id_ok, parse_allowlist, parse_op, read_selected, render_model_env,
    LlamaOp, LlamaSwitch, ModelEntry, QuietHours, Selected,
};
pub use model::{callback_document, worker_snapshot, CONTEXT_URL};
pub use notes::{frontmatter, result_status, NoteJob, REQUESTS_DIR};
pub use result::{owned_in_progress, walk_md, DirNoteWriter, NoteWriter, SharedWriter};
pub use runner::{GrokExec, RunError, Runner};
pub use runtime::{
    doorbell_settings_of, node_worker_id, runtime_document, runtime_line, runtime_nodes, BuildInfo,
    DoorbellSettings, CAPS_CONTEXT_URL, CAPS_ID_BASE, ONTOLOGY_VERSION,
};
pub use validate::{
    validate_callback, validate_caps, validate_request, validate_request_note,
    validate_result_note, validate_worker,
};
pub use worker::{
    callback_bot_for_request, list_workers, put_request, put_request_and_wait, spawn,
    wait_callback, CallbackWaiter, Handle, NoteTrigger, WorkerSight, REQUEST_NOTES_KEY,
};

use std::sync::Arc;
use std::time::Duration;

use vault_common::session::BoxError;
use zenoh::Session;

/// Start the workers when this host's doorbell config enables them.
/// `Ok(None)` means the module is off. Each handle owns one liveliness
/// token; drop the vec to take every worker offline.
///
/// `VAULT_DOORBELL_ENABLE=1` starts the Qwen worker. `VAULT_DOORBELL_GROK_ENABLE=1`
/// also starts the Grok worker on the same session. A Grok config problem
/// is logged and does not stop the Qwen worker.
///
/// Each handle carries the worker's caps v3 `WorkerRuntime` node
/// ([`Handle::runtime`]), built from the parsed config and `build`.
pub async fn start(
    session: &Session,
    writer: SharedWriter,
    build: &BuildInfo,
) -> Result<Option<Vec<Handle>>, BoxError> {
    let Some(host) = load()? else {
        tracing::debug!("doorbell module off");
        return Ok(None);
    };
    let nodes = runtime_nodes(&host, build);
    let with_node = |handle: Handle, worker_id: &str| -> Handle {
        match nodes.iter().find(|n| node_worker_id(n) == Some(worker_id)) {
            Some(node) => {
                tracing::info!(target: "doorbell_runtime", "{node}");
                handle.with_runtime(node.clone())
            }
            None => handle,
        }
    };
    if let Some(reason) = &host.grok_skip {
        tracing::warn!("grok doorbell worker not started: {reason}");
    }
    let mut handles = Vec::new();
    if let Some(qwen) = host.qwen {
        let qwen_runner = Runner::QwenProxy {
            base_url: qwen.proxy_url.clone(),
        };
        let id = qwen.worker_id.clone();
        let handle = spawn(session.clone(), qwen, qwen_runner, Arc::clone(&writer)).await?;
        handles.push(with_node(handle, &id));
    }
    if let Some(reason) = &host.llama_skip {
        tracing::warn!("llama doorbell worker not started: {reason}");
    }
    if let Some(llama) = host.llama {
        let runner = Runner::LlamaSwitch(Arc::new(llama.switch));
        let id = llama.settings.worker_id.clone();
        match spawn(session.clone(), llama.settings, runner, Arc::clone(&writer)).await {
            Ok(handle) => handles.push(with_node(handle, &id)),
            Err(err) => tracing::warn!("llama doorbell worker not started: {err}"),
        }
    }
    if let Some(grok) = host.grok {
        if let Some(mode) = config::grok_diag_mode() {
            // Same process, same environment as every grok job.
            let opts = DiagOptions {
                env: false,
                net: true,
                pong: mode == "pong",
                // A hung startup pong must not hold the worker back for long.
                pong_timeout: grok.settings.default_timeout.min(Duration::from_secs(120)),
            };
            // Before the worker starts scanning, so the diagnostics and a
            // job never run grok at the same time. Jobs are also serialized
            // by the runner itself.
            for line in diag::report(opts).await {
                tracing::info!(target: "doorbell_diag", "{line}");
            }
        }
        let runner = Runner::GrokCli {
            bin: grok.bin,
            workdir: grok.workdir,
            max_turns_approved: grok.max_turns_approved,
            trusted_senders: grok.trusted_senders,
            allow_dirs: grok.allow_dirs,
            allow_rules: grok.allow_rules,
            permission: grok.permission,
            exec: grok.exec,
            profile: grok.profile,
        };
        let id = grok.settings.worker_id.clone();
        match spawn(session.clone(), grok.settings, runner, writer).await {
            Ok(handle) => handles.push(with_node(handle, &id)),
            Err(err) => tracing::warn!("grok doorbell worker not started: {err}"),
        }
    }
    if handles.is_empty() {
        return Err(
            "no doorbell worker could start (no Qwen worker; Grok worker not configured)".into(),
        );
    }
    Ok(Some(handles))
}

/// Start the callback bridge when `VAULT_DOORBELL_BRIDGE=1`.
/// `Ok(None)` means it is off, or another process already holds the lock.
/// A failure here must not stop the hub or agent.
pub async fn start_bridge(session: &Session) -> Result<Option<BridgeHandle>, BoxError> {
    bridge::start(session).await
}

/// Start the callback bridge with explicit settings (tests and the example).
pub async fn spawn_bridge(
    session: Session,
    settings: BridgeSettings,
) -> Result<Option<BridgeHandle>, BoxError> {
    bridge::spawn(session, settings).await
}
