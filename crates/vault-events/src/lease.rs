//! Locate the endpoints file for each long-running vault-events process.

use std::path::{Path, PathBuf};

use vault_common::lease::{LeaseConfig, ENDPOINTS_ENV, ENDPOINTS_PATH};

use crate::net::BoxError;
use crate::store::HubStore;

fn resolve(bytes: Option<Vec<u8>>, device: &str) -> Result<LeaseConfig, BoxError> {
    let Some(bytes) = bytes else {
        return Ok(LeaseConfig::default());
    };
    match serde_json::from_slice::<serde_json::Value>(&bytes) {
        Ok(root @ serde_json::Value::Object(_)) => match LeaseConfig::from_value(&root, device) {
            Ok(lease) => Ok(lease),
            Err(e) => {
                // Stay connected so a corrected endpoints file can still arrive through sync.
                tracing::warn!("{e}; using default Zenoh lease");
                Ok(LeaseConfig::default())
            }
        },
        _ => {
            tracing::warn!("{ENDPOINTS_PATH} is not a JSON object; using default Zenoh lease");
            Ok(LeaseConfig::default())
        }
    }
}

fn read_file(path: &Path, required: bool) -> Result<Option<Vec<u8>>, BoxError> {
    match std::fs::read(path) {
        Ok(b) => Ok(Some(b)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && !required => Ok(None),
        Err(e) => Err(format!("{}: {e}", path.display()).into()),
    }
}

fn explicit() -> Option<PathBuf> {
    std::env::var_os(ENDPOINTS_ENV)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// \`VAULT_EVENTS_ENDPOINTS\` wins over the vault's own file when set.
pub fn from_vault(vault: Option<&Path>, device: &str) -> Result<LeaseConfig, BoxError> {
    if let Some(path) = explicit() {
        return resolve(read_file(&path, true)?, device);
    }
    match vault {
        Some(v) => from_file(&v.join(ENDPOINTS_PATH), device),
        None => Ok(LeaseConfig::default()),
    }
}

pub fn from_file(path: &Path, device: &str) -> Result<LeaseConfig, BoxError> {
    resolve(read_file(path, false)?, device)
}

pub fn from_store(store: &HubStore, device: &str) -> Result<LeaseConfig, BoxError> {
    if let Some(path) = explicit() {
        return resolve(read_file(&path, true)?, device);
    }
    stored(store, device)
}

fn stored(store: &HubStore, device: &str) -> Result<LeaseConfig, BoxError> {
    let bytes = match store.get(ENDPOINTS_PATH)? {
        None => None,
        Some(ev) if ev.stamp.deleted => None,
        Some(ev) => match ev.content {
            Some(c) => Some(c),
            None if ev.is_blob_ref() => Some(store.blobs().read(&ev.stamp.sha256)?),
            None => return Err(format!("{ENDPOINTS_PATH}: stored event has no content").into()),
        },
    };
    resolve(bytes, device)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::NoteEvent;

    #[test]
    fn reads_agent_file_and_hub_store() {
        let t = tempfile::tempdir().unwrap();
        let path = t.path().join(ENDPOINTS_PATH);
        let mut store = HubStore::open_with(&t.path().join("hub"), 10, 65536).unwrap();
        assert_eq!(from_file(&path, "box").unwrap(), LeaseConfig::default());
        assert_eq!(stored(&store, "box").unwrap(), LeaseConfig::default());

        let body =
            br#"{"schemaVersion":1,"routers":[{"id":"box","leaseMs":120000,"keepAlive":6}]}"#;
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, body).unwrap();
        store
            .offer(&NoteEvent::put(
                ENDPOINTS_PATH,
                body.to_vec(),
                "box",
                1,
                None,
                1,
            ))
            .unwrap();
        let expected = LeaseConfig {
            lease_ms: 120_000,
            keep_alive: 6,
        };
        assert_eq!(from_file(&path, "box").unwrap(), expected);
        assert_eq!(stored(&store, "box").unwrap(), expected);

        let bad = br#"{"devices":{"box":{"keepAlive":0}}}"#;
        std::fs::write(&path, bad).unwrap();
        store
            .offer(&NoteEvent::put(
                ENDPOINTS_PATH,
                bad.to_vec(),
                "box",
                2,
                None,
                2,
            ))
            .unwrap();
        assert!(LeaseConfig::from_endpoints(bad, "box").is_err());
        assert_eq!(from_file(&path, "box").unwrap(), LeaseConfig::default());
        assert_eq!(stored(&store, "box").unwrap(), LeaseConfig::default());

        store
            .offer(&NoteEvent::delete(ENDPOINTS_PATH, "box", 3, None, 3))
            .unwrap();
        assert_eq!(stored(&store, "box").unwrap(), LeaseConfig::default());

        std::fs::write(&path, b"not json").unwrap();
        assert_eq!(from_file(&path, "box").unwrap(), LeaseConfig::default());
        assert!(read_file(&t.path().join("missing"), true).is_err());
    }
}
