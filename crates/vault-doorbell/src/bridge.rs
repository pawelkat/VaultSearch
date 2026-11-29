//! Callback bridge loaded by the vault-events hub or agent.
//!
//! Subscribes to `vault/callback/**`, validates each payload against the
//! bundled schema and local JSON-LD context, dedupes by request id, and
//! POSTs to the bot's webhook from `webhooks.env`. Failed or unconfigured
//! deliveries stay in a local spool for retry. Webhook URLs and secrets
//! are never logged.

use std::fs::{self, File};
use std::sync::Arc;

use serde_json::Value;
use zenoh::sample::Locality;
use zenoh::Session;

use crate::config::{load_bridge, BridgeSettings};
use crate::deliver::{self, Delivered, Poster, UreqPoster};
use crate::keys::{callback_bot_of_key, CALLBACK_WILDCARD};
use crate::spool;
use crate::validate::validate_callback;
use vault_common::session::BoxError;

/// Keeps the subscriber and sweeper alive. Dropping it stops the bridge.
pub struct Handle {
    tasks: Vec<tokio::task::JoinHandle<()>>,
    _lock: Option<File>,
    /// Last clone of the session; dropping it would close the subscriber.
    _session: Session,
}

impl Drop for Handle {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Start the bridge when `VAULT_DOORBELL_BRIDGE=1`. `Ok(None)` means it is
/// off, or another process already holds the lock.
pub async fn start(session: &Session) -> Result<Option<Handle>, BoxError> {
    match load_bridge()? {
        None => {
            tracing::debug!("doorbell callback bridge off");
            Ok(None)
        }
        Some(settings) => spawn(session.clone(), settings).await,
    }
}

pub async fn spawn(session: Session, settings: BridgeSettings) -> Result<Option<Handle>, BoxError> {
    fs::create_dir_all(&settings.state_dir)?;
    fs::create_dir_all(settings.spool_dir())?;
    fs::create_dir_all(settings.seen_dir())?;
    let Some(lock) = try_lock(&settings.lock_path())? else {
        tracing::info!("doorbell callback bridge already running in another process");
        return Ok(None);
    };

    let poster: Arc<dyn Poster> = Arc::new(UreqPoster::new(settings.request_timeout));
    let posted = deliver::retry_due(&settings, poster.as_ref());
    if posted > 0 {
        tracing::info!(posted, "doorbell callback bridge drained spool entries");
    }

    let sub = session
        .declare_subscriber(CALLBACK_WILDCARD)
        .allowed_origin(Locality::Remote)
        .await?;
    tracing::info!("doorbell callback bridge is listening on {CALLBACK_WILDCARD}");

    let sub_settings = settings.clone();
    let sub_poster = Arc::clone(&poster);
    let sub_task = tokio::spawn(async move {
        while let Ok(sample) = sub.recv_async().await {
            let key = sample.key_expr().as_str().to_string();
            let bytes = sample.payload().to_bytes().to_vec();
            let poster = Arc::clone(&sub_poster);
            let settings = sub_settings.clone();
            // Validation and HTTP stay off the subscriber task so a slow
            // webhook cannot stall the next sample.
            tokio::task::spawn_blocking(move || accept(&settings, poster.as_ref(), &key, &bytes));
        }
    });

    let sweep_settings = settings.clone();
    let sweep_poster = Arc::clone(&poster);
    let interval = settings.retry_interval;
    let sweep_task = tokio::spawn(async move {
        let mut tick = tokio::time::interval(interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            let settings = sweep_settings.clone();
            let poster = Arc::clone(&sweep_poster);
            let _ =
                tokio::task::spawn_blocking(move || deliver::retry_due(&settings, poster.as_ref()))
                    .await;
        }
    });

    Ok(Some(Handle {
        tasks: vec![sub_task, sweep_task],
        _lock: Some(lock),
        _session: session,
    }))
}

pub fn accept(
    settings: &BridgeSettings,
    poster: &dyn Poster,
    key: &str,
    bytes: &[u8],
) -> Delivered {
    let Some(bot) = callback_bot_of_key(key) else {
        tracing::warn!("doorbell bridge dropped a callback with a bad key");
        return Delivered::Invalid;
    };
    let doc: Value = match serde_json::from_slice(bytes) {
        Ok(doc) => doc,
        Err(_) => {
            tracing::warn!(bot, "doorbell bridge dropped a callback that is not JSON");
            return Delivered::Invalid;
        }
    };
    if let Err(err) = validate_callback(&doc) {
        let id = doc.get("id").and_then(Value::as_str).unwrap_or("unknown");
        tracing::warn!(
            bot,
            id,
            "doorbell bridge dropped an invalid callback: {err}"
        );
        return Delivered::Invalid;
    }
    let id = doc
        .get("id")
        .and_then(Value::as_str)
        .expect("validated callback has id");
    match spool::claim_seen(&settings.seen_dir(), id) {
        Ok(false) => {
            tracing::debug!(bot, id, "doorbell bridge ignored a duplicate callback");
            return Delivered::Duplicate;
        }
        Ok(true) => {}
        Err(_) => {
            tracing::warn!(bot, id, "doorbell bridge could not record a seen id");
            return Delivered::Invalid;
        }
    }
    deliver::deliver(settings, poster, bot, id, &doc, bytes, true)
}

fn try_lock(path: &std::path::Path) -> Result<Option<File>, BoxError> {
    let file = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(path)?;
    if flock_exclusive_nb(&file) {
        Ok(Some(file))
    } else {
        Ok(None)
    }
}

#[cfg(unix)]
fn flock_exclusive_nb(file: &File) -> bool {
    use std::os::unix::io::AsRawFd;
    // SAFETY: `file` is open for the lifetime of the handle; LOCK_NB makes
    // this return immediately when another process holds the lock.
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    rc == 0
}

#[cfg(not(unix))]
fn flock_exclusive_nb(_file: &File) -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deliver::PostError;
    use crate::model::{callback_document, CONTEXT_URL};
    use crate::webhooks::Webhook;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingPoster {
        posts: AtomicUsize,
        fail: bool,
    }

    impl Poster for CountingPoster {
        fn post(&self, _hook: &Webhook, _body: &[u8]) -> Result<(), PostError> {
            self.posts.fetch_add(1, Ordering::SeqCst);
            if self.fail {
                Err(PostError::Http(500))
            } else {
                Ok(())
            }
        }
    }

    fn settings(tmp: &std::path::Path) -> BridgeSettings {
        let path = tmp.join("webhooks.env");
        std::fs::write(&path, "KODER_URL=http://127.0.0.1:9/hook\n").unwrap();
        let mut s = BridgeSettings::production(path, tmp.to_path_buf());
        s.burst = 1;
        s.initial_backoff = std::time::Duration::from_millis(1);
        s.max_backoff = std::time::Duration::from_millis(1);
        s
    }

    #[test]
    fn validates_dedupes_and_drops_invalid() {
        let tmp = tempfile::tempdir().unwrap();
        let settings = settings(tmp.path());
        let poster = CountingPoster {
            posts: AtomicUsize::new(0),
            fail: false,
        };
        let doc = callback_document(
            "req-bridge-1",
            "towerx-qwen",
            "Done",
            None,
            "2026-11-29T21:00:00Z",
            None,
        );
        let body = serde_json::to_vec(&doc).unwrap();
        assert_eq!(
            accept(&settings, &poster, "vault/callback/koder", &body),
            Delivered::Posted
        );
        assert_eq!(
            accept(&settings, &poster, "vault/callback/koder", &body),
            Delivered::Duplicate
        );
        assert_eq!(poster.posts.load(Ordering::SeqCst), 1);

        let mut bad = doc.clone();
        bad["status"] = json!("Queued");
        let bad_body = serde_json::to_vec(&bad).unwrap();
        assert_eq!(
            accept(&settings, &poster, "vault/callback/koder", &bad_body),
            Delivered::Invalid
        );

        let missing_ctx = json!({
            "schemaVersion": 1,
            "@id": "https://pawelkat.github.io/vault-ontology/id/callback-x",
            "@type": "DoorbellCallback",
            "id": "req-no-ctx",
            "from": "towerx-qwen",
            "status": "Done",
            "ts": "2026-11-29T21:00:00Z"
        });
        assert_eq!(
            accept(
                &settings,
                &poster,
                "vault/callback/koder",
                &serde_json::to_vec(&missing_ctx).unwrap()
            ),
            Delivered::Invalid
        );
        assert_eq!(
            accept(&settings, &poster, "vault/callback/Koder", &body),
            Delivered::Invalid
        );
        assert_eq!(poster.posts.load(Ordering::SeqCst), 1);
        let _ = CONTEXT_URL;
    }
}
