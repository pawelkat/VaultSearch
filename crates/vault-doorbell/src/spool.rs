//! Durable callback spool and seen-id markers. Files hold the callback
//! JSON only (no request body, no webhook URL, no secret).

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::config::BridgeSettings;
use crate::keys::safe_file_stem;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpoolEntry {
    pub bot: String,
    pub id: String,
    pub attempts: u32,
    #[serde(rename = "nextAttempt")]
    pub next_attempt: String,
    #[serde(rename = "lastError")]
    pub last_error: String,
    #[serde(rename = "enqueuedAt")]
    pub enqueued_at: String,
    pub payload: Value,
}

impl SpoolEntry {
    pub fn new(bot: &str, id: &str, payload: Value, error: &str) -> Self {
        let now = now_rfc3339();
        Self {
            bot: bot.to_string(),
            id: id.to_string(),
            attempts: 0,
            next_attempt: now.clone(),
            last_error: error.to_string(),
            enqueued_at: now,
            payload,
        }
    }

    pub fn due(&self, now: OffsetDateTime) -> bool {
        match OffsetDateTime::parse(&self.next_attempt, &Rfc3339) {
            Ok(when) => when <= now,
            Err(_) => true,
        }
    }

    pub fn age(&self, now: OffsetDateTime) -> Option<Duration> {
        let start = OffsetDateTime::parse(&self.enqueued_at, &Rfc3339).ok()?;
        let delta = now - start;
        if delta.is_positive() {
            Some(Duration::from_secs(delta.whole_seconds().max(0) as u64))
        } else {
            Some(Duration::ZERO)
        }
    }
}

pub fn claim_seen(dir: &Path, id: &str) -> Result<bool, std::io::Error> {
    fs::create_dir_all(dir)?;
    match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(dir.join(safe_file_stem(id)))
    {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(err) => Err(err),
    }
}

pub fn write_entry(dir: &Path, entry: &SpoolEntry) -> Result<PathBuf, std::io::Error> {
    fs::create_dir_all(dir)?;
    let path = dir.join(format!("{}.json", safe_file_stem(&entry.id)));
    let bytes = serde_json::to_vec_pretty(entry)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, &path)?;
    Ok(path)
}

pub fn remove_entry(dir: &Path, id: &str) {
    let path = dir.join(format!("{}.json", safe_file_stem(id)));
    let _ = fs::remove_file(path);
}

pub fn load_all(dir: &Path) -> Vec<SpoolEntry> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for ent in entries.flatten() {
        let path = ent.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Ok(bytes) = fs::read(&path) else {
            continue;
        };
        match serde_json::from_slice::<SpoolEntry>(&bytes) {
            Ok(entry) => out.push(entry),
            Err(_) => {
                tracing::warn!("doorbell bridge dropped an unreadable spool file");
            }
        }
    }
    out
}

pub fn prune(settings: &BridgeSettings) {
    let dir = settings.spool_dir();
    let mut entries = load_all(&dir);
    if entries.is_empty() {
        return;
    }
    let now = OffsetDateTime::now_utc();
    let mut stale = Vec::new();
    entries.retain(|e| {
        let too_old = e.age(now).is_some_and(|age| age > settings.max_age);
        if too_old {
            stale.push(e.id.clone());
            false
        } else {
            true
        }
    });
    for id in &stale {
        tracing::warn!(
            id,
            "doorbell bridge dropped a spool entry older than max age"
        );
        remove_entry(&dir, id);
    }
    if entries.len() <= settings.max_spool {
        return;
    }
    entries.sort_by(|a, b| a.enqueued_at.cmp(&b.enqueued_at));
    let drop = entries.len() - settings.max_spool;
    for entry in entries.into_iter().take(drop) {
        tracing::warn!(id = %entry.id, "doorbell bridge dropped a spool entry (spool full)");
        remove_entry(&dir, &entry.id);
    }
}

pub fn schedule_next(entry: &mut SpoolEntry, settings: &BridgeSettings, error: &str) {
    entry.attempts = entry.attempts.saturating_add(1);
    entry.last_error = error.to_string();
    let shift = entry.attempts.saturating_sub(1).min(16);
    let mut wait = settings
        .initial_backoff
        .saturating_mul(2u32.saturating_pow(shift));
    if wait > settings.max_backoff {
        wait = settings.max_backoff;
    }
    let wait = time::Duration::try_from(wait).unwrap_or(time::Duration::seconds(1));
    let when = OffsetDateTime::now_utc() + wait;
    entry.next_attempt = when.format(&Rfc3339).unwrap_or_else(|_| now_rfc3339());
}

fn now_rfc3339() -> String {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn writes_reads_schedules_and_prunes() {
        let tmp = tempfile::tempdir().unwrap();
        let mut settings =
            BridgeSettings::production(tmp.path().join("hooks"), tmp.path().to_path_buf());
        settings.max_spool = 2;
        settings.max_age = Duration::from_secs(60);
        settings.initial_backoff = Duration::from_secs(1);
        settings.max_backoff = Duration::from_secs(8);

        let dir = settings.spool_dir();
        let payload = json!({"id": "req-1"});
        let mut a = SpoolEntry::new("koder", "req-1", payload.clone(), "no webhook");
        a.enqueued_at = "2020-01-01T00:00:00Z".into();
        write_entry(&dir, &a).unwrap();
        let b = SpoolEntry::new("koder", "req-2", json!({"id": "req-2"}), "http 502");
        write_entry(&dir, &b).unwrap();
        let c = SpoolEntry::new("koder", "req-3", json!({"id": "req-3"}), "network error");
        write_entry(&dir, &c).unwrap();

        prune(&settings);
        let left = load_all(&dir);
        let ids: Vec<_> = left.iter().map(|e| e.id.as_str()).collect();
        assert!(!ids.contains(&"req-1"), "stale entry must be pruned");
        assert_eq!(left.len(), 2);

        let mut entry = load_all(&dir)
            .into_iter()
            .find(|e| e.id == "req-2")
            .unwrap();
        schedule_next(&mut entry, &settings, "http 503");
        assert_eq!(entry.attempts, 1);
        assert_eq!(entry.last_error, "http 503");
        assert!(entry.last_error.find("http://").is_none());
        write_entry(&dir, &entry).unwrap();

        assert!(claim_seen(&settings.seen_dir(), "req-2").unwrap());
        assert!(!claim_seen(&settings.seen_dir(), "req-2").unwrap());
        remove_entry(&dir, "req-2");
        assert!(load_all(&dir).iter().all(|e| e.id != "req-2"));
    }
}
