//! `KEY=VALUE` files. Environment variables win when they are set and
//! non-empty. Values are not written back into the process environment.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

/// Parse `KEY=VALUE` lines. Blank lines and `#` comments are ignored.
/// A matching pair of single or double quotes around the whole value is
/// removed. There is no interpolation.
pub fn parse_env_file(text: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            continue;
        }
        let value = value.trim();
        let value = if value.len() >= 2 {
            let bytes = value.as_bytes();
            if (bytes[0] == b'"' && bytes[value.len() - 1] == b'"')
                || (bytes[0] == b'\'' && bytes[value.len() - 1] == b'\'')
            {
                &value[1..value.len() - 1]
            } else {
                value
            }
        } else {
            value
        };
        if value.is_empty() {
            continue;
        }
        out.insert(key.to_string(), value.to_string());
    }
    out
}

/// Read a config file. A missing file is an empty map. Any other I/O error
/// is returned.
pub fn load_env_file(path: &Path) -> std::io::Result<BTreeMap<String, String>> {
    match fs::read_to_string(path) {
        Ok(text) => Ok(parse_env_file(&text)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
        Err(e) => Err(e),
    }
}

/// The process environment when it is set and non-empty, otherwise the file.
pub fn merged(file: &BTreeMap<String, String>, key: &str) -> Option<String> {
    match std::env::var(key) {
        Ok(v) if !v.is_empty() => Some(v),
        _ => file.get(key).cloned().filter(|v| !v.is_empty()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_comments_quotes_and_skips_bad_lines() {
        let map = parse_env_file(
            r#"
# comment
VAULT_DOORBELL_ENABLE=1
VAULT_DOORBELL_PROXY="http://127.0.0.1:8082"
EMPTY=
not a line
BAD-KEY=1
"#,
        );
        assert_eq!(
            map.get("VAULT_DOORBELL_ENABLE").map(String::as_str),
            Some("1")
        );
        assert_eq!(
            map.get("VAULT_DOORBELL_PROXY").map(String::as_str),
            Some("http://127.0.0.1:8082")
        );
        assert!(!map.contains_key("EMPTY"));
        assert!(!map.contains_key("BAD-KEY"));
    }
}
