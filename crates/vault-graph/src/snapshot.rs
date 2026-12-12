//! N-Quads snapshot plus a path/sha256 manifest. The snapshot lives next to
//! the search index, outside the vault.

use sha2::{Digest, Sha256};

use crate::GraphSnapshot;

pub fn sha256_hex(bytes: &[u8]) -> String {
    let dig = Sha256::digest(bytes);
    let mut s = String::with_capacity(dig.len() * 2);
    for b in dig {
        s.push(char::from(b"0123456789abcdef"[(b >> 4) as usize]));
        s.push(char::from(b"0123456789abcdef"[(b & 0xf) as usize]));
    }
    s
}

/// `VG1`, manifest byte length, manifest, then N-Quads. The length keeps a
/// `---` inside a literal from looking like a separator.
pub fn encode_snapshot_file(snap: &GraphSnapshot) -> Vec<u8> {
    let man = snap.manifest.as_bytes();
    let mut out = format!("VG1\n{}\n", man.len()).into_bytes();
    out.extend_from_slice(man);
    out.extend_from_slice(snap.nquads.as_bytes());
    out
}

pub fn decode_snapshot_file(bytes: &[u8]) -> Result<GraphSnapshot, String> {
    let text = std::str::from_utf8(bytes).map_err(|e| e.to_string())?;
    let rest = text
        .strip_prefix("VG1\n")
        .ok_or_else(|| "snapshot does not start with VG1".to_string())?;
    let (len_s, after) = rest
        .split_once('\n')
        .ok_or_else(|| "snapshot is missing the manifest length".to_string())?;
    let len: usize = len_s
        .parse()
        .map_err(|_| format!("bad manifest length {len_s:?}"))?;
    let after_b = after.as_bytes();
    if after_b.len() < len {
        return Err("snapshot manifest is truncated".into());
    }
    let manifest = std::str::from_utf8(&after_b[..len])
        .map_err(|e| e.to_string())?
        .to_string();
    let nquads = std::str::from_utf8(&after_b[len..])
        .map_err(|e| e.to_string())?
        .to_string();
    Ok(GraphSnapshot { manifest, nquads })
}

pub(crate) fn parse_manifest(manifest: &str) -> Result<Vec<(String, String)>, String> {
    let mut out = Vec::new();
    for line in manifest.lines() {
        if line.is_empty() {
            continue;
        }
        let (path, hash) = line
            .split_once('\t')
            .ok_or_else(|| format!("manifest line has no tab: {line:?}"))?;
        if path.is_empty() || hash.is_empty() || path.contains('\t') {
            return Err(format!("bad manifest line: {line:?}"));
        }
        out.push((path.to_string(), hash.to_string()));
    }
    Ok(out)
}
