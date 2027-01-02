//! Zenoh session configs shared by every vault client.
//!
//! Multicast scouting stays off: peers are reached over explicit tailnet
//! endpoints, never by LAN discovery.

use std::time::Duration;

use zenoh::query::{ConsolidationMode, QueryTarget};
use zenoh::Config;

pub const DEFAULT_PORT: u16 = 7447;

pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Requester label when a query carries no (valid) `from` parameter.
pub const UNKNOWN_REQUESTER: &str = "unknown";
/// `from` value of the command-line tools.
pub const CLI_REQUESTER: &str = "cli";

fn json_list(items: &[String]) -> String {
    // The list is built from strings we control (endpoints). serde_json is
    // not a dependency of this crate; endpoints are JSON strings.
    let mut out = String::from("[");
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push('"');
        for c in item.chars() {
            match c {
                '\\' | '"' => {
                    out.push('\\');
                    out.push(c);
                }
                c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
                c => out.push(c),
            }
        }
        out.push('"');
    }
    out.push(']');
    out
}

/// Hub: a Zenoh router listening on `listen` (e.g. `tcp/0.0.0.0:7447`).
pub fn router_config(listen: &[String], connect: &[String]) -> Result<Config, BoxError> {
    let mut c = Config::default();
    c.insert_json5("mode", "\"router\"")?;
    c.insert_json5("listen/endpoints", &json_list(listen))?;
    c.insert_json5("connect/endpoints", &json_list(connect))?;
    c.insert_json5("scouting/multicast/enabled", "false")?;
    crate::lease::LeaseConfig::default().apply(&mut c)?;
    Ok(c)
}

/// Agent: a Zenoh client of the hub router(s).
pub fn client_config(connect: &[String]) -> Result<Config, BoxError> {
    let mut c = Config::default();
    c.insert_json5("mode", "\"client\"")?;
    c.insert_json5("connect/endpoints", &json_list(connect))?;
    c.insert_json5("scouting/multicast/enabled", "false")?;
    crate::lease::LeaseConfig::default().apply(&mut c)?;
    Ok(c)
}

/// A Zenoh session that talks to no one: peer mode, no listen endpoints, no
/// connect endpoints, no multicast or gossip scouting. For a worker that
/// only scans vault notes (Zenoh messaging off).
pub fn isolated_config() -> Result<Config, BoxError> {
    let mut c = Config::default();
    c.insert_json5("mode", "\"peer\"")?;
    c.insert_json5("listen/endpoints", "[]")?;
    c.insert_json5("connect/endpoints", "[]")?;
    c.insert_json5("scouting/multicast/enabled", "false")?;
    c.insert_json5("scouting/gossip/enabled", "false")?;
    Ok(c)
}

/// Add `from=<device>` to a selector (`key` or `key?a=b`), so the answering
/// side can log who asked. Servers that ignore it answer as before.
pub fn with_from(selector: &str, from: &str) -> String {
    let sep = if selector.contains('?') { ';' } else { '?' };
    format!("{selector}{sep}from={}", clean_device(Some(from)))
}

/// A device label safe for logs and keys: ASCII letters, digits, `-`, `_`,
/// `.`, at most 64 chars; anything else (or nothing) is `unknown`.
pub fn clean_device(v: Option<&str>) -> String {
    match v {
        Some(d)
            if !d.is_empty()
                && d.len() <= 64
                && d.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)) =>
        {
            d.to_string()
        }
        _ => UNKNOWN_REQUESTER.to_string(),
    }
}

/// Who sent `query` (its `from` parameter), or `unknown`.
pub fn requester(query: &zenoh::query::Query) -> String {
    clean_device(query.parameters().get("from"))
}

/// Number of routers this session is connected to right now.
pub async fn router_count(session: &zenoh::Session) -> usize {
    session.info().routers_zid().await.count()
}

/// Zenoh IDs of routers this session is connected to right now.
pub async fn router_zids(session: &zenoh::Session) -> std::collections::BTreeSet<String> {
    session
        .info()
        .routers_zid()
        .await
        .map(|z| z.to_string())
        .collect()
}

/// One remote get. `Ok(None)` means nobody answered before `timeout`.
pub async fn get_bytes(
    session: &zenoh::Session,
    selector: &str,
    timeout: Duration,
) -> Result<Option<Vec<u8>>, BoxError> {
    let replies = session
        .get(selector)
        .target(QueryTarget::All)
        .consolidation(ConsolidationMode::None)
        .timeout(timeout)
        .await?;
    while let Ok(reply) = replies.recv_async().await {
        if let Ok(sample) = reply.result() {
            return Ok(Some(sample.payload().to_bytes().to_vec()));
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
        assert_eq!(with_from("k", "bad;name=x"), "k?from=unknown");
        assert_eq!(clean_device(None), "unknown");
        assert_eq!(clean_device(Some("")), "unknown");
        assert_eq!(clean_device(Some("nitro-5_a.b")), "nitro-5_a.b");
        assert_eq!(clean_device(Some("a b")), "unknown");
        assert_eq!(clean_device(Some(&"x".repeat(65))), "unknown");
    }

    #[test]
    fn endpoint_list_is_json() {
        assert_eq!(
            json_list(&["tcp/127.0.0.1:7447".into()]),
            r#"["tcp/127.0.0.1:7447"]"#
        );
        assert_eq!(json_list(&[]), "[]");
    }
}
