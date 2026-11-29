//! Doorbell worker loaded by the `vault-events` agent.
//!
//! The module uses the agent's Zenoh session ([`vault_common`]). It does not
//! open a second session and it does not run as its own process. Enable it
//! with `VAULT_DOORBELL_ENABLE=1` in `~/.config/vault-doorbell/config.env`.

mod config;
mod context;
mod duration;
mod keys;
mod model;
mod plan;
mod policy;
mod runner;
mod validate;
mod worker;

pub use config::{config_path, load, Settings};
pub use model::{callback_document, worker_snapshot, CONTEXT_URL};
pub use runner::{RunError, Runner};
pub use validate::{validate_callback, validate_request, validate_worker};
pub use worker::{list_workers, put_request, spawn, wait_callback, Handle, WorkerSight};

use vault_common::session::BoxError;
use zenoh::Session;

/// Start the worker when this host's doorbell config enables it.
/// `Ok(None)` means the module is off. The returned handle owns the
/// liveliness token; drop it to go offline.
pub async fn start(session: &Session) -> Result<Option<Handle>, BoxError> {
    match load()? {
        None => {
            tracing::debug!("doorbell module off");
            Ok(None)
        }
        Some(settings) => {
            let runner = Runner::QwenProxy {
                base_url: settings.proxy_url.clone(),
            };
            tracing::info!(
                worker = %settings.worker_id,
                "doorbell module enabled"
            );
            Ok(Some(spawn(session.clone(), settings, runner).await?))
        }
    }
}
