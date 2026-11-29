//! Zenoh keys for the doorbell protocol.
//!
//! Documented in the ontology: `vault/workers/<worker>` and
//! `vault/callback/<bot>`. The registrar's forward path has no key yet, so
//! a worker takes requests on `vault/request/<worker>`.

/// One path segment: `towerx-qwen`, `grok-bot`.
pub fn is_slug(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !s.starts_with('-')
        && !s.ends_with('-')
        && !s.contains("--")
}

pub fn worker_key(worker_id: &str) -> String {
    format!("vault/workers/{worker_id}")
}

pub fn request_key(worker_id: &str) -> String {
    format!("vault/request/{worker_id}")
}

pub fn callback_key(bot: &str) -> String {
    format!("vault/callback/{bot}")
}

pub fn worker_id_of_key(key: &str) -> Option<&str> {
    let id = key.strip_prefix("vault/workers/")?;
    is_slug(id).then_some(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slugs_match_the_schema() {
        assert!(is_slug("towerx-qwen"));
        assert!(is_slug("grok-bot"));
        assert!(!is_slug("TowerX"));
        assert!(!is_slug("-a"));
        assert!(!is_slug("a--b"));
        assert_eq!(
            worker_id_of_key("vault/workers/towerx-qwen"),
            Some("towerx-qwen")
        );
        assert_eq!(worker_id_of_key("vault/workers/a/b"), None);
    }
}
