//! POST a callback document to a bot webhook, with retries and spooling.

use std::fmt;
use std::time::Duration;

use serde_json::Value;

use crate::config::BridgeSettings;
use crate::spool::{self, SpoolEntry};
use crate::webhooks::{self, LookupError, Webhook};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostError {
    Network,
    Http(u16),
}

impl PostError {
    pub fn as_str(self) -> String {
        match self {
            Self::Network => "network error".into(),
            Self::Http(code) => format!("http {code}"),
        }
    }
}

impl fmt::Display for PostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.as_str())
    }
}

pub trait Poster: Send + Sync {
    fn post(&self, hook: &Webhook, body: &[u8]) -> Result<(), PostError>;
}

pub struct UreqPoster {
    timeout: Duration,
}

impl UreqPoster {
    pub fn new(timeout: Duration) -> Self {
        Self { timeout }
    }
}

impl Poster for UreqPoster {
    fn post(&self, hook: &Webhook, body: &[u8]) -> Result<(), PostError> {
        // Map every ureq error to a kind. ureq's Display often includes the
        // URL, which must never appear in logs.
        let agent = ureq::AgentBuilder::new().timeout(self.timeout).build();
        let mut req = agent
            .post(hook.url())
            .set("Content-Type", "application/json")
            .set("User-Agent", "vault-doorbell-bridge/0.1");
        if let Some((header, value)) = hook.secret_header() {
            req = req.set(header, &value);
        }
        match req.send_bytes(body) {
            Ok(resp) if (200..300).contains(&resp.status()) => Ok(()),
            Ok(resp) => Err(PostError::Http(resp.status())),
            Err(ureq::Error::Status(code, _)) => Err(PostError::Http(code)),
            Err(_) => Err(PostError::Network),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivered {
    Posted,
    Spooled,
    Duplicate,
    Invalid,
}

pub fn deliver(
    settings: &BridgeSettings,
    poster: &dyn Poster,
    bot: &str,
    id: &str,
    payload: &Value,
    body: &[u8],
    burst: bool,
) -> Delivered {
    let hook = match webhooks::load_file(&settings.webhooks_path) {
        Ok(file) => match webhooks::lookup(&file, bot) {
            Ok(hook) => hook,
            Err(err @ LookupError::BadScheme | err @ LookupError::BadHeader) => {
                tracing::warn!(bot, id, "{}", err.as_str());
                spool_failure(settings, bot, id, payload, err.as_str());
                return Delivered::Spooled;
            }
        },
        Err(err) => {
            // A missing file is an empty map (no webhook). Other I/O is
            // treated the same: spool and try again later.
            if err.kind() != std::io::ErrorKind::NotFound {
                tracing::warn!(bot, id, "doorbell bridge could not read webhooks file");
            }
            spool_failure(settings, bot, id, payload, "no webhook");
            return Delivered::Spooled;
        }
    };

    let Some(hook) = hook else {
        tracing::info!(
            bot,
            id,
            "doorbell bridge has no webhook; spooling for retry"
        );
        // typo: spoiling -> spooling. Fix below if I write this. I'll fix.
        spool_failure(settings, bot, id, payload, "no webhook");
        return Delivered::Spooled;
    };

    let tries = if burst { settings.burst.max(1) } else { 1 };
    let mut last = "network error".to_string();
    for i in 0..tries {
        if i > 0 {
            let shift = (i - 1).min(16);
            let wait = settings
                .initial_backoff
                .saturating_mul(2u32.saturating_pow(shift));
            let wait = wait.min(settings.max_backoff);
            std::thread::sleep(wait);
        }
        match poster.post(&hook, body) {
            Ok(()) => {
                spool::remove_entry(&settings.spool_dir(), id);
                tracing::info!(bot, id, "doorbell bridge posted callback");
                return Delivered::Posted;
            }
            Err(err) => last = err.as_str(),
        }
    }
    tracing::warn!(bot, id, error = %last, "doorbell bridge post failed; spooling for retry");
    spool_failure(settings, bot, id, payload, &last);
    Delivered::Spooled
}

fn spool_failure(settings: &BridgeSettings, bot: &str, id: &str, payload: &Value, error: &str) {
    let dir = settings.spool_dir();
    let mut entry = spool::load_all(&dir)
        .into_iter()
        .find(|e| e.id == id)
        .unwrap_or_else(|| SpoolEntry::new(bot, id, payload.clone(), error));
    spool::schedule_next(&mut entry, settings, error);
    if spool::write_entry(&dir, &entry).is_err() {
        tracing::warn!(id, "doorbell bridge could not write a spool entry");
    }
    spool::prune(settings);
}

/// Retry every due spool entry once (no burst). Reloads webhooks first.
pub fn retry_due(settings: &BridgeSettings, poster: &dyn Poster) -> usize {
    spool::prune(settings);
    let now = time::OffsetDateTime::now_utc();
    let mut posted = 0;
    for entry in spool::load_all(&settings.spool_dir()) {
        if !entry.due(now) {
            continue;
        }
        let Ok(body) = serde_json::to_vec(&entry.payload) else {
            continue;
        };
        if deliver(
            settings,
            poster,
            &entry.bot,
            &entry.id,
            &entry.payload,
            &body,
            false,
        ) == Delivered::Posted
        {
            posted += 1;
        }
    }
    posted
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{callback_document, CONTEXT_URL};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FailThenOk {
        remain: AtomicUsize,
        posts: AtomicUsize,
        last_header: std::sync::Mutex<Option<(String, String)>>,
    }

    impl Poster for FailThenOk {
        fn post(&self, hook: &Webhook, body: &[u8]) -> Result<(), PostError> {
            self.posts.fetch_add(1, Ordering::SeqCst);
            if let Some((h, v)) = hook.secret_header() {
                *self.last_header.lock().unwrap() = Some((h.to_string(), v));
            }
            let _ = serde_json::from_slice::<Value>(body).unwrap();
            if self.remain.load(Ordering::SeqCst) > 0 {
                self.remain.fetch_sub(1, Ordering::SeqCst);
                return Err(PostError::Http(503));
            }
            Ok(())
        }
    }

    fn settings(tmp: &std::path::Path, hooks: &str) -> BridgeSettings {
        let path = tmp.join("webhooks.env");
        std::fs::write(&path, hooks).unwrap();
        let mut s = BridgeSettings::production(path, tmp.to_path_buf());
        s.burst = 3;
        s.initial_backoff = Duration::from_millis(5);
        s.max_backoff = Duration::from_millis(20);
        s.request_timeout = Duration::from_secs(1);
        s.retry_interval = Duration::from_millis(20);
        s
    }

    fn payload(id: &str) -> Value {
        callback_document(
            id,
            "towerx-qwen",
            "Done",
            None,
            "2026-11-29T21:00:00Z",
            None,
        )
    }

    #[test]
    fn burst_retries_then_posts_and_clears_spool() {
        let tmp = tempfile::tempdir().unwrap();
        let settings = settings(
            tmp.path(),
            "KODER_URL=http://127.0.0.1:9/hook\nKODER_SECRET=s3cret\n",
        );
        let poster = FailThenOk {
            remain: AtomicUsize::new(2),
            posts: AtomicUsize::new(0),
            last_header: std::sync::Mutex::new(None),
        };
        let doc = payload("req-ok");
        let body = serde_json::to_vec(&doc).unwrap();
        assert_eq!(
            deliver(&settings, &poster, "koder", "req-ok", &doc, &body, true),
            Delivered::Posted
        );
        assert_eq!(poster.posts.load(Ordering::SeqCst), 3);
        assert!(spool::load_all(&settings.spool_dir()).is_empty());
        let header = poster.last_header.lock().unwrap().clone().unwrap();
        assert_eq!(header.0, "X-Webhook-Secret");
        assert_eq!(header.1, "s3cret");
    }

    #[test]
    fn exhausted_burst_spools_and_sweeper_retries() {
        let tmp = tempfile::tempdir().unwrap();
        let settings = settings(tmp.path(), "KODER_URL=http://127.0.0.1:9/hook\n");
        let poster = FailThenOk {
            remain: AtomicUsize::new(4),
            posts: AtomicUsize::new(0),
            last_header: std::sync::Mutex::new(None),
        };
        let doc = payload("req-later");
        let body = serde_json::to_vec(&doc).unwrap();
        assert_eq!(
            deliver(&settings, &poster, "koder", "req-later", &doc, &body, true),
            Delivered::Spooled
        );
        assert_eq!(poster.posts.load(Ordering::SeqCst), 3);
        let entries = spool::load_all(&settings.spool_dir());
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].id, "req-later");
        assert_eq!(entries[0].last_error, "http 503");
        assert!(!serde_json::to_string(&entries[0]).unwrap().contains("body"));
        assert_eq!(entries[0].payload["@context"], CONTEXT_URL);

        // Make it due and succeed on the next sweeper pass.
        let mut entry = entries.into_iter().next().unwrap();
        entry.next_attempt = "1970-01-01T00:00:00Z".into();
        poster.remain.store(0, Ordering::SeqCst);
        spool::write_entry(&settings.spool_dir(), &entry).unwrap();
        assert_eq!(retry_due(&settings, &poster), 1);
        assert!(spool::load_all(&settings.spool_dir()).is_empty());
    }

    #[test]
    fn missing_webhook_spools_without_posting() {
        let tmp = tempfile::tempdir().unwrap();
        let settings = settings(tmp.path(), "# empty\n");
        let poster = FailThenOk {
            remain: AtomicUsize::new(0),
            posts: AtomicUsize::new(0),
            last_header: std::sync::Mutex::new(None),
        };
        let doc = payload("req-none");
        let body = serde_json::to_vec(&doc).unwrap();
        assert_eq!(
            deliver(&settings, &poster, "koder", "req-none", &doc, &body, true),
            Delivered::Spooled
        );
        assert_eq!(poster.posts.load(Ordering::SeqCst), 0);
        let entries = spool::load_all(&settings.spool_dir());
        assert_eq!(entries[0].last_error, "no webhook");
        assert_eq!(entries[0].payload["id"], "req-none");
        assert!(entries[0].payload.get("body").is_none());
    }

    #[test]
    fn post_error_display_has_no_url() {
        assert_eq!(PostError::Network.to_string(), "network error");
        assert_eq!(PostError::Http(502).to_string(), "http 502");
    }
}
