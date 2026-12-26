//! Vault path <-> Zenoh key expression mapping.
//!
//! Every note lives under `vault/notes/<path>`, where `<path>` is the
//! vault-relative path with `/` separators. Zenoh key expressions forbid
//! `#` and `?`, and give `*` and `$` wildcard meaning, so those bytes (and
//! `%`, the escape byte itself) are percent-encoded. Everything else,
//! including spaces and non-ASCII, is passed through unchanged so keys stay
//! readable in `z_get` / admin tools.

use std::path::{Component, Path};

/// Prefix of every note key.
pub const NOTES_PREFIX: &str = "vault/notes";
/// Wildcard over every note key.
pub const NOTES_WILDCARD: &str = "vault/notes/**";
/// Hub queryable that answers with the compact list of stored stamps.
pub const INDEX_KEY: &str = "vault/hub/index";
/// Prefix of the hub's per-path provenance history queryable.
pub const HISTORY_PREFIX: &str = "vault/hub/history";
/// Wildcard the hub declares for history queries.
pub const HISTORY_WILDCARD: &str = "vault/hub/history/**";
/// Prefix of the hub's per-path access-check queryable (offline narrowing).
pub const ACCESS_PREFIX: &str = "vault/hub/access";
/// Wildcard the hub declares for access-check queries.
pub const ACCESS_WILDCARD: &str = "vault/hub/access/**";
/// Prefix of hub-to-hub unfiltered replication endpoints.
pub const REPLICA_PREFIX: &str = "vault/hub/replica";
/// Wildcard over every hub's replication status endpoint.
pub const REPLICA_WILDCARD: &str = "vault/hub/replica/*";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathError {
    Empty,
    Absolute,
    ParentDir,
    EmptyComponent,
    NotUtf8,
    BadEscape,
    NotANoteKey,
}

impl std::fmt::Display for PathError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            PathError::Empty => "empty path",
            PathError::Absolute => "absolute path",
            PathError::ParentDir => "path contains '..' or '.'",
            PathError::EmptyComponent => "path has an empty component",
            PathError::NotUtf8 => "path is not valid UTF-8",
            PathError::BadEscape => "bad percent escape in key",
            PathError::NotANoteKey => "key is not under vault/notes/",
        };
        f.write_str(s)
    }
}

impl std::error::Error for PathError {}

/// Validate a vault-relative path string (`/`-separated) and return it
/// unchanged. Rejects absolute paths, `.`/`..`, empty components and
/// backslashes so a remote event can never escape the vault root.
pub fn validate_rel(path: &str) -> Result<&str, PathError> {
    if path.is_empty() {
        return Err(PathError::Empty);
    }
    if path.starts_with('/') || path.contains('\\') || path.contains('\0') {
        return Err(PathError::Absolute);
    }
    for c in path.split('/') {
        if c.is_empty() {
            return Err(PathError::EmptyComponent);
        }
        if c == "." || c == ".." {
            return Err(PathError::ParentDir);
        }
    }
    Ok(path)
}

/// Relative path (as stored in events) for `abs` under `root`.
pub fn rel_from_fs(root: &Path, abs: &Path) -> Result<String, PathError> {
    let rel = abs.strip_prefix(root).map_err(|_| PathError::Absolute)?;
    let mut parts = Vec::new();
    for c in rel.components() {
        match c {
            Component::Normal(s) => parts.push(s.to_str().ok_or(PathError::NotUtf8)?.to_string()),
            _ => return Err(PathError::ParentDir),
        }
    }
    if parts.is_empty() {
        return Err(PathError::Empty);
    }
    let joined = parts.join("/");
    validate_rel(&joined)?;
    Ok(joined)
}

fn needs_escape(b: u8) -> bool {
    matches!(b, b'%' | b'#' | b'?' | b'*' | b'$')
}

/// `Notes/A #1.md` -> `vault/notes/Notes/A %231.md`
pub fn path_to_key(path: &str) -> Result<String, PathError> {
    validate_rel(path)?;
    let mut out = String::with_capacity(NOTES_PREFIX.len() + 1 + path.len());
    out.push_str(NOTES_PREFIX);
    out.push('/');
    for ch in path.chars() {
        if ch.is_ascii() && needs_escape(ch as u8) {
            out.push_str(&format!("%{:02X}", ch as u8));
        } else {
            out.push(ch);
        }
    }
    Ok(out)
}

/// Inverse of [`path_to_key`].
pub fn key_to_path(key: &str) -> Result<String, PathError> {
    let rest = key
        .strip_prefix(NOTES_PREFIX)
        .and_then(|r| r.strip_prefix('/'))
        .ok_or(PathError::NotANoteKey)?;
    let bytes = rest.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = bytes.get(i + 1..i + 3).ok_or(PathError::BadEscape)?;
            let s = std::str::from_utf8(hex).map_err(|_| PathError::BadEscape)?;
            let v = u8::from_str_radix(s, 16).map_err(|_| PathError::BadEscape)?;
            out.push(v);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    let s = String::from_utf8(out).map_err(|_| PathError::NotUtf8)?;
    validate_rel(&s)?;
    // Only the canonical encoding is accepted (no `%2F`, no lower-case or
    // needless escapes), so one path has exactly one key.
    if path_to_key(&s)? != key {
        return Err(PathError::BadEscape);
    }
    Ok(s)
}

/// `Daily/a #1.md` -> `vault/hub/history/Daily/a %231.md` (same escaping as
/// [`path_to_key`]).
pub fn path_to_history_key(path: &str) -> Result<String, PathError> {
    let k = path_to_key(path)?;
    Ok(format!("{HISTORY_PREFIX}{}", &k[NOTES_PREFIX.len()..]))
}

/// Inverse of [`path_to_history_key`].
pub fn history_key_to_path(key: &str) -> Result<String, PathError> {
    let rest = key
        .strip_prefix(HISTORY_PREFIX)
        .filter(|r| r.starts_with('/'))
        .ok_or(PathError::NotANoteKey)?;
    key_to_path(&format!("{NOTES_PREFIX}{rest}"))
}

/// `Daily/a #1.md` -> `vault/hub/access/Daily/a %231.md`.
pub fn path_to_access_key(path: &str) -> Result<String, PathError> {
    let k = path_to_key(path)?;
    Ok(format!("{ACCESS_PREFIX}{}", &k[NOTES_PREFIX.len()..]))
}

/// Inverse of [`path_to_access_key`].
pub fn access_key_to_path(key: &str) -> Result<String, PathError> {
    let rest = key
        .strip_prefix(ACCESS_PREFIX)
        .filter(|r| r.starts_with('/'))
        .ok_or(PathError::NotANoteKey)?;
    key_to_path(&format!("{NOTES_PREFIX}{rest}"))
}

/// `vault/hub/replica/<hub>`
pub fn replica_key(hub: &str) -> String {
    format!("{REPLICA_PREFIX}/{}", crate::net::clean_device(Some(hub)))
}

/// `vault/hub/replica/<hub>/notes`
pub fn replica_notes_prefix(hub: &str) -> String {
    format!("{}/notes", replica_key(hub))
}

/// `vault/hub/replica/<hub>/notes/**`
pub fn replica_notes_wildcard(hub: &str) -> String {
    format!("{}/**", replica_notes_prefix(hub))
}

/// `vault/hub/replica/<hub>/notes/<path>` (same escaping as [`path_to_key`]).
pub fn replica_note_key(hub: &str, path: &str) -> Result<String, PathError> {
    let k = path_to_key(path)?;
    Ok(format!(
        "{}{}",
        replica_notes_prefix(hub),
        &k[NOTES_PREFIX.len()..]
    ))
}

/// Inverse of [`replica_note_key`].
pub fn replica_note_key_to_path(hub: &str, key: &str) -> Result<String, PathError> {
    let prefix = replica_notes_prefix(hub);
    let rest = key
        .strip_prefix(&prefix)
        .filter(|r| r.starts_with('/'))
        .ok_or(PathError::NotANoteKey)?;
    key_to_path(&format!("{NOTES_PREFIX}{rest}"))
}

/// `vault/hub/replica/<hub>/history`
pub fn replica_history_prefix(hub: &str) -> String {
    format!("{}/history", replica_key(hub))
}

/// `vault/hub/replica/<hub>/history/**`
pub fn replica_history_wildcard(hub: &str) -> String {
    format!("{}/**", replica_history_prefix(hub))
}

/// `vault/hub/replica/<hub>/history/<path>`
pub fn replica_history_key(hub: &str, path: &str) -> Result<String, PathError> {
    let k = path_to_key(path)?;
    Ok(format!(
        "{}{}",
        replica_history_prefix(hub),
        &k[NOTES_PREFIX.len()..]
    ))
}

/// Inverse of [`replica_history_key`].
pub fn replica_history_key_to_path(hub: &str, key: &str) -> Result<String, PathError> {
    let prefix = replica_history_prefix(hub);
    let rest = key
        .strip_prefix(&prefix)
        .filter(|r| r.starts_with('/'))
        .ok_or(PathError::NotANoteKey)?;
    key_to_path(&format!("{NOTES_PREFIX}{rest}"))
}

/// `vault/hub/replica/<hub>/acks`
pub fn replica_acks_key(hub: &str) -> String {
    format!("{}/acks", replica_key(hub))
}

/// `vault/hub/replica/<hub>/blob`
pub fn replica_blob_prefix(hub: &str) -> String {
    format!("{}/blob", replica_key(hub))
}

/// `vault/hub/replica/<hub>/blob/**`
pub fn replica_blob_wildcard(hub: &str) -> String {
    format!("{}/**", replica_blob_prefix(hub))
}

/// `vault/hub/replica/<hub>/blob/<sha256>/<chunk>`
pub fn replica_blob_key(hub: &str, sha256: &str, chunk: u64) -> String {
    format!("{}/{sha256}/{chunk}", replica_blob_prefix(hub))
}

/// Inverse of [`replica_blob_key`]: `(sha256, chunk_index)`.
pub fn parse_replica_blob_key(hub: &str, key: &str) -> Option<(String, u64)> {
    let prefix = replica_blob_prefix(hub);
    let rest = key.strip_prefix(&prefix)?.strip_prefix('/')?;
    let (sha, idx) = rest.split_once('/')?;
    if sha.len() != 64 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let idx: u64 = idx.parse().ok()?;
    Some((sha.to_ascii_lowercase(), idx))
}

#[cfg(test)]
mod tests {
    use super::*;
    use zenoh::key_expr::KeyExpr;

    #[test]
    fn roundtrip_and_valid_keyexpr() {
        for p in [
            "Notes/Vault Event Sync Plan.md",
            "Attachments /img 1.png",
            "Daily/2026-11-18.md",
            "Notes/C# and $HOME ?*%.md",
            "Notes/Zürich ✓.md",
            ".grok/skills/vault-search/SKILL.md",
            ".grok/skills/panel-daily/scripts/after-sync.sh",
            "a",
        ] {
            let k = path_to_key(p).unwrap();
            KeyExpr::try_from(k.clone()).unwrap_or_else(|e| panic!("{k}: {e}"));
            assert!(!k[NOTES_PREFIX.len()..].contains(['#', '?', '*', '$']));
            assert_eq!(key_to_path(&k).unwrap(), p);
        }
    }

    #[test]
    fn rejects_escapes() {
        assert_eq!(path_to_key("../x.md"), Err(PathError::ParentDir));
        assert_eq!(path_to_key("/etc/passwd"), Err(PathError::Absolute));
        assert_eq!(path_to_key("a//b"), Err(PathError::EmptyComponent));
        assert_eq!(path_to_key("a/./b"), Err(PathError::ParentDir));
        assert_eq!(path_to_key("a\\b"), Err(PathError::Absolute));
        assert_eq!(key_to_path("vault/notes/..%2Fx"), Err(PathError::ParentDir));
        assert_eq!(
            key_to_path("vault/notes/a/%2E%2E/b"),
            Err(PathError::ParentDir)
        );
        assert_eq!(key_to_path("vault/other/x"), Err(PathError::NotANoteKey));
        assert_eq!(key_to_path("vault/notes/x%2"), Err(PathError::BadEscape));
        assert_eq!(key_to_path("vault/notes/a%2Fb"), Err(PathError::BadEscape));
        assert_eq!(key_to_path("vault/notes/%61"), Err(PathError::BadEscape));
    }

    #[test]
    fn history_keys_roundtrip() {
        for p in ["Daily/2026-11-19.md", "Notes/C# and $HOME ?*%.md", "a"] {
            let k = path_to_history_key(p).unwrap();
            assert!(k.starts_with("vault/hub/history/"), "{k}");
            KeyExpr::try_from(k.clone()).unwrap();
            assert!(KeyExpr::try_from(HISTORY_WILDCARD)
                .unwrap()
                .intersects(&KeyExpr::try_from(k.clone()).unwrap()));
            assert_eq!(history_key_to_path(&k).unwrap(), p);
        }
        assert!(history_key_to_path("vault/hub/historyX/a").is_err());
        assert!(history_key_to_path("vault/notes/a").is_err());
        assert!(history_key_to_path("vault/hub/history/..%2Fx").is_err());
    }

    #[test]
    fn rel_from_fs_works() {
        let root = Path::new("/v");
        assert_eq!(
            rel_from_fs(root, Path::new("/v/Notes/a.md")).unwrap(),
            "Notes/a.md"
        );
        assert!(rel_from_fs(root, Path::new("/w/a.md")).is_err());
        assert!(rel_from_fs(root, Path::new("/v")).is_err());
    }

    #[test]
    fn replica_keys_roundtrip() {
        let hub = "note4c-standby";
        assert_eq!(replica_key(hub), "vault/hub/replica/note4c-standby");
        assert_eq!(
            replica_acks_key(hub),
            "vault/hub/replica/note4c-standby/acks"
        );
        for p in ["Daily/2026-12-25.md", "Notes/C# and $HOME ?*%.md", "a"] {
            let nk = replica_note_key(hub, p).unwrap();
            KeyExpr::try_from(nk.clone()).unwrap();
            assert_eq!(replica_note_key_to_path(hub, &nk).unwrap(), p);
            let hk = replica_history_key(hub, p).unwrap();
            KeyExpr::try_from(hk.clone()).unwrap();
            assert_eq!(replica_history_key_to_path(hub, &hk).unwrap(), p);
        }
        assert!(replica_note_key_to_path(hub, "vault/hub/replica/other/notes/a.md").is_err());
        assert!(
            replica_note_key_to_path(hub, "vault/hub/replica/note4c-standby/notes/..%2Fx").is_err()
        );
        let sha = "a".repeat(64);
        let bk = replica_blob_key(hub, &sha, 7);
        KeyExpr::try_from(bk.clone()).unwrap();
        assert_eq!(parse_replica_blob_key(hub, &bk), Some((sha, 7)));
        assert_eq!(
            parse_replica_blob_key(hub, "vault/hub/replica/note4c-standby/blob/short/0"),
            None
        );
    }
}
