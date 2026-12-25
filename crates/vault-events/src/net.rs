//! Zenoh plumbing: session configs, publish, and catch-up queries.
//!
//! Session configs, `from=` selectors, and router counting live in
//! [`vault_common::session`]. This module re-exports them and keeps the
//! note-event queries.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, QueryTarget};
use zenoh::sample::Locality;
use zenoh::Session;

use crate::event::{NoteEvent, Stamp};
use crate::history::HistoryReply;
use crate::key;

pub use vault_common::session::{
    clean_device, client_config, requester, router_config, router_count, router_zids, with_from,
    BoxError, CLI_REQUESTER, DEFAULT_PORT, UNKNOWN_REQUESTER,
};

/// `<crate version>+<git short sha>` of this build. Presence keeps a
/// `-dirty` suffix. Caps does not: see [`doorbell_build`].
pub fn build_version() -> String {
    format!("{}+{}", env!("CARGO_PKG_VERSION"), env!("VAULT_EVENTS_GIT"))
}

/// Build identity for caps `WorkerRuntime` nodes. A dirty or unknown
/// checkout reports `vault-events <version>` and no `gitCommit`.
pub fn doorbell_build() -> vault_doorbell::BuildInfo {
    vault_doorbell::BuildInfo::new(
        "vault-events",
        env!("CARGO_PKG_VERSION"),
        env!("VAULT_EVENTS_GIT"),
        env!("VAULT_EVENTS_GIT_FULL"),
    )
}

/// Publish one event, blocking under congestion instead of dropping it, and
/// not delivering it back to subscribers of the same session.
pub async fn publish(session: &Session, ev: &NoteEvent) -> Result<(), BoxError> {
    let k = ev.key()?;
    session
        .put(k, ev.encode())
        .congestion_control(CongestionControl::Block)
        .allowed_destination(Locality::Remote)
        .await?;
    Ok(())
}

/// Reply body of the hub's `vault/hub/index` queryable.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexReply {
    pub format: u32,
    pub hub: String,
    pub stamps: Vec<Stamp>,
}

/// Ask the hub for the stamp of every stored note. `Ok(None)` = no hub
/// answered within `timeout` (offline / unreachable).
pub async fn fetch_index(
    session: &Session,
    from: &str,
    timeout: Duration,
) -> Result<Option<IndexReply>, BoxError> {
    let replies = session
        .get(with_from(key::INDEX_KEY, from))
        .target(QueryTarget::All)
        .consolidation(ConsolidationMode::None)
        .allowed_destination(Locality::Remote)
        .timeout(timeout)
        .await?;
    while let Ok(reply) = replies.recv_async().await {
        match reply.result() {
            Ok(sample) => {
                let bytes = sample.payload().to_bytes();
                let r: IndexReply = serde_json::from_slice(&bytes)?;
                return Ok(Some(r));
            }
            Err(e) => {
                tracing::warn!(
                    "index query error reply: {}",
                    e.payload().try_to_string().unwrap_or_default()
                );
            }
        }
    }
    Ok(None)
}

/// Fetch the stored event for one path from the hub.
pub async fn fetch_note(
    session: &Session,
    path: &str,
    from: &str,
    timeout: Duration,
) -> Result<Option<NoteEvent>, BoxError> {
    let k = key::path_to_key(path)?;
    let replies = session
        .get(with_from(&k, from))
        .target(QueryTarget::All)
        .consolidation(ConsolidationMode::None)
        .allowed_destination(Locality::Remote)
        .timeout(timeout)
        .await?;
    let mut best: Option<NoteEvent> = None;
    while let Ok(reply) = replies.recv_async().await {
        if let Ok(sample) = reply.result() {
            let bytes = sample.payload().to_bytes();
            match NoteEvent::decode(&bytes, Some(sample.key_expr().as_str())) {
                Ok(ev) => {
                    if best.as_ref().is_none_or(|b| ev.stamp.beats(&b.stamp)) {
                        best = Some(ev);
                    }
                }
                Err(e) => tracing::warn!("bad catch-up reply for {path}: {e}"),
            }
        }
    }
    Ok(best)
}

/// Ask the hub for the provenance history of `path` (newest first).
/// `Ok(None)` = no hub answered.
pub async fn fetch_history(
    session: &Session,
    path: &str,
    limit: usize,
    from: &str,
    timeout: Duration,
) -> Result<Option<HistoryReply>, BoxError> {
    let k = key::path_to_history_key(path)?;
    let replies = session
        .get(with_from(&format!("{k}?limit={limit}"), from))
        .target(QueryTarget::All)
        .consolidation(ConsolidationMode::None)
        .allowed_destination(Locality::Remote)
        .timeout(timeout)
        .await?;
    while let Ok(reply) = replies.recv_async().await {
        if let Ok(sample) = reply.result() {
            let r: HistoryReply = serde_json::from_slice(&sample.payload().to_bytes())?;
            return Ok(Some(r));
        }
    }
    Ok(None)
}

/// Result of a `vault/hub/access/<path>` query during catch-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AccessStatus {
    /// The note still exists on the hub, this peer previously held it, and its
    /// audience was narrowed so this peer is no longer allowed to hold it.
    Revoked,
    /// Either the note is absent from the hub, or this peer has no proof of
    /// prior possession (never leaks restricted paths).
    Absent,
}

/// Reply body of the hub's `vault/hub/access/<path>` queryable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccessReply {
    pub format: u32,
    pub access: AccessStatus,
}

/// Ask the hub whether a locally tracked note absent from `vault/hub/index`
/// was narrowed away from `from` (proof of prior possession via `local_sha`).
/// Returns `Ok(None)` if no hub answers (e.g. older hub without access checks).
pub async fn fetch_access(
    session: &Session,
    path: &str,
    from: &str,
    local_sha: &str,
    timeout: Duration,
) -> Result<Option<AccessStatus>, BoxError> {
    let k = key::path_to_access_key(path)?;
    let selector = format!("{};sha={}", with_from(&k, from), local_sha);
    let replies = session
        .get(selector)
        .target(QueryTarget::All)
        .consolidation(ConsolidationMode::None)
        .allowed_destination(Locality::Remote)
        .timeout(timeout)
        .await?;
    while let Ok(reply) = replies.recv_async().await {
        if let Ok(sample) = reply.result() {
            let bytes = sample.payload().to_bytes();
            let r: AccessReply = serde_json::from_slice(&bytes)?;
            return Ok(Some(r.access));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_parameter_is_added_and_cleaned() {
        assert_eq!(
            with_from("vault/hub/index", "towerx"),
            "vault/hub/index?from=towerx"
        );
        assert_eq!(
            with_from("vault/hub/history/Notes/a.md?limit=5", "s24"),
            "vault/hub/history/Notes/a.md?limit=5;from=s24"
        );
        assert_eq!(
            with_from("vault/blob/x/0?cs=4096;src=hub", "box"),
            "vault/blob/x/0?cs=4096;src=hub;from=box"
        );
        assert_eq!(with_from("k", "bad;name=x"), "k?from=unknown");
        assert_eq!(clean_device(None), "unknown");
        assert_eq!(clean_device(Some("")), "unknown");
        assert_eq!(clean_device(Some("nitro-5_a.b")), "nitro-5_a.b");
        assert_eq!(clean_device(Some("a b")), "unknown");
        assert_eq!(clean_device(Some(&"x".repeat(65))), "unknown");
        // Round trip through Zenoh's own parameter parser.
        let p = zenoh::query::Parameters::from("cs=4096;src=hub;from=towerx");
        assert_eq!(clean_device(p.get("from")), "towerx");
        assert_eq!(
            clean_device(zenoh::query::Parameters::from("cs=1").get("from")),
            "unknown"
        );
        assert!(build_version().starts_with(env!("CARGO_PKG_VERSION")));
    }
}
