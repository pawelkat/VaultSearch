//! Live Zenoh session advertised on `vault/caps/<device>`.
//!
//! One [`ZenohStatic`] node per device (`ZenohSession`), not one per worker.
//! Listen and connect lists are the process configuration. `linkedRouters`
//! is read from the session at query time. Empty arrays mean none.

use std::collections::BTreeSet;
use std::process::Command;
use std::time::Duration;

use serde_json::{json, Value};
use zenoh::query::{ConsolidationMode, QueryTarget};
use zenoh::Session;

use crate::caps::{CONTEXT_URL, ID_BASE, SCHEMA_VERSION};
use crate::net::BoxError;

/// What this process opened, minus the routers it is linked to right now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ZenohStatic {
    pub device: String,
    /// `client`, `peer`, or `router`.
    pub role: String,
    pub listen: Vec<String>,
    pub connect: Vec<String>,
}

/// One `ZenohSession` node parsed back out of a caps document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ZenohAd {
    pub device: String,
    pub role: String,
    pub listen: Vec<String>,
    pub connect: Vec<String>,
}

/// Configured session for an agent. A non-empty listen list is router mode.
/// A wildcard bind also gains tailnet locators when `tailscale` answers.
pub fn for_agent(device: &str, listen: &[String], connect: &[String]) -> ZenohStatic {
    let extra = if listen.iter().any(|locator| is_wildcard(locator)) {
        tailscale_hosts()
    } else {
        Vec::new()
    };
    if listen.iter().any(|locator| is_wildcard(locator)) && extra.is_empty() {
        tracing::info!("no tailnet locators to add; advertising the bind list only");
    }
    ZenohStatic {
        device: device.to_string(),
        role: if listen.is_empty() {
            "client".into()
        } else {
            "router".into()
        },
        listen: advertised_listen(listen, &extra),
        connect: connect
            .iter()
            .filter(|locator| connect_ok(locator))
            .cloned()
            .collect(),
    }
}

/// Bind locators, plus `proto/host:port` for each extra host when the bind
/// host is a wildcard. Order is the bind list, then extras. Duplicates drop.
pub fn advertised_listen(bind: &[String], extra_hosts: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for locator in bind {
        if !listen_ok(locator) {
            continue;
        }
        push_unique(&mut out, locator.clone());
        if !is_wildcard(locator) {
            continue;
        }
        let Some(parsed) = parse_locator(locator) else {
            continue;
        };
        for host in extra_hosts {
            if !host_ok(host, false) {
                continue;
            }
            push_unique(
                &mut out,
                format!("{}/{}:{}", parsed.proto, host, parsed.port),
            );
        }
    }
    out
}

pub fn session_node(st: &ZenohStatic, linked: &[String]) -> Value {
    json!({
        "@id": format!("{ID_BASE}{}-zenoh", st.device),
        "@type": "ZenohSession",
        "hostedOn": {
            "@id": format!("{ID_BASE}{}", st.device),
            "@type": "Device",
            "deviceId": st.device,
        },
        "zenohRole": st.role,
        "listenEndpoints": st.listen,
        "connectEndpoints": st.connect,
        "linkedRouters": linked,
    })
}

pub fn append_session(doc: &mut Value, st: &ZenohStatic, linked: &[String]) {
    if !publishable(st) {
        tracing::warn!(device = %st.device, role = %st.role, "zenoh session not advertised");
        return;
    }
    let Some(graph) = doc.get_mut("@graph").and_then(Value::as_array_mut) else {
        return;
    };
    graph.push(session_node(st, linked));
}

pub fn zenoh_only_document(st: &ZenohStatic, linked: &[String]) -> Value {
    json!({
        "@context": CONTEXT_URL,
        "schemaVersion": SCHEMA_VERSION,
        "@graph": [session_node(st, linked)],
    })
}

/// Zenoh IDs of routers this session is connected to, Display form.
pub async fn linked_router_ids(session: &Session) -> Vec<String> {
    let mut ids = Vec::new();
    for zid in session.info().routers_zid().await {
        let text = zid.to_string();
        if linked_ok(&text) {
            push_unique(&mut ids, text);
        }
    }
    ids.sort();
    ids
}

pub fn ads_from_document(doc: &Value) -> Vec<ZenohAd> {
    let Some(graph) = doc.get("@graph").and_then(Value::as_array) else {
        return Vec::new();
    };
    graph.iter().filter_map(ad_from_node).collect()
}

/// `vault/caps/**`. A timeout or a bad document contributes nothing.
pub async fn fetch_ads(session: &Session) -> Vec<ZenohAd> {
    let Ok(replies) = session
        .get("vault/caps/**")
        .target(QueryTarget::All)
        .consolidation(ConsolidationMode::None)
        .timeout(Duration::from_secs(5))
        .await
    else {
        return Vec::new();
    };
    let mut ads = Vec::new();
    while let Ok(reply) = replies.recv_async().await {
        let Ok(sample) = reply.result() else {
            continue;
        };
        let Ok(doc) = serde_json::from_slice::<Value>(&sample.payload().to_bytes()) else {
            continue;
        };
        ads.extend(ads_from_document(&doc));
    }
    ads
}

/// Mismatch lines for `vault-events workers` and `peers`.
///
/// A router that is online with an empty listen list is flagged. A router
/// whose dial locator is not equal to any advertised listen locator is
/// flagged. Client dials are not: the check is for a hub, and the hubs that
/// dial are routers.
pub fn mismatch_lines(ads: &[ZenohAd], online: &BTreeSet<String>) -> Vec<String> {
    let mut lines = Vec::new();
    for ad in ads {
        if ad.role != "router" {
            continue;
        }
        if ad.listen.is_empty() && online.contains(&ad.device) {
            lines.push(format!(
                "mismatch: {} is online as router with no listen endpoint",
                ad.device
            ));
        }
        for dial in &ad.connect {
            let advertised = ads
                .iter()
                .any(|other| other.listen.iter().any(|l| l == dial));
            if !advertised {
                lines.push(format!(
                    "mismatch: {} dials {dial} and nobody advertises it",
                    ad.device
                ));
            }
        }
    }
    lines
}

pub async fn print_mismatches(
    session: &Session,
    online: &BTreeSet<String>,
) -> Result<(), BoxError> {
    for line in mismatch_lines(&fetch_ads(session).await, online) {
        println!("{line}");
    }
    Ok(())
}

fn ad_from_node(node: &Value) -> Option<ZenohAd> {
    if node.get("@type").and_then(Value::as_str) != Some("ZenohSession") {
        return None;
    }
    let device = node
        .pointer("/hostedOn/deviceId")
        .and_then(Value::as_str)?
        .to_string();
    let role = node.get("zenohRole").and_then(Value::as_str)?.to_string();
    if !matches!(role.as_str(), "client" | "peer" | "router") {
        return None;
    }
    Some(ZenohAd {
        device,
        role,
        listen: string_array(node, "listenEndpoints"),
        connect: string_array(node, "connectEndpoints"),
    })
}

fn string_array(node: &Value, key: &str) -> Vec<String> {
    node.get(key)
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn push_unique(out: &mut Vec<String>, item: String) {
    if !out.iter().any(|have| have == &item) {
        out.push(item);
    }
}

struct Parsed<'a> {
    proto: &'a str,
    port: u16,
}

fn parse_locator(locator: &str) -> Option<Parsed<'_>> {
    let (proto, rest) = locator.split_once('/')?;
    if !matches!(proto, "tcp" | "udp" | "tls" | "quic" | "ws") {
        return None;
    }
    let port_str = if let Some(body) = rest.strip_prefix('[') {
        let (_, after) = body.split_once("]:")?;
        after
    } else {
        rest.rsplit_once(':')?.1
    };
    if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let port: u16 = port_str.parse().ok()?;
    if port == 0 {
        return None;
    }
    Some(Parsed { proto, port })
}

fn host_of(locator: &str) -> Option<&str> {
    let rest = locator.split_once('/')?.1;
    if let Some(body) = rest.strip_prefix('[') {
        let (inner, _) = body.split_once("]:")?;
        let start = locator.find('[')?;
        Some(&locator[start..start + inner.len() + 2])
    } else {
        Some(rest.rsplit_once(':')?.0)
    }
}

fn is_wildcard(locator: &str) -> bool {
    matches!(host_of(locator), Some("0.0.0.0" | "*" | "[::]" | "::"))
}

fn host_ok(host: &str, allow_star: bool) -> bool {
    if host.starts_with('[') {
        return host.ends_with(']')
            && host.len() > 2
            && host[1..host.len() - 1]
                .bytes()
                .all(|b| b.is_ascii_hexdigit() || b == b':');
    }
    !host.is_empty()
        && host.len() <= 253
        && host.bytes().all(|b| {
            b.is_ascii_alphanumeric() || b == b'.' || b == b'-' || (allow_star && b == b'*')
        })
}

fn listen_ok(locator: &str) -> bool {
    parse_locator(locator).is_some() && host_of(locator).is_some_and(|host| host_ok(host, true))
}

fn connect_ok(locator: &str) -> bool {
    parse_locator(locator).is_some() && host_of(locator).is_some_and(|host| host_ok(host, false))
}

fn ipv4_host(ip: &str) -> bool {
    if ip == "0.0.0.0" {
        return false;
    }
    let mut parts = ip.split('.');
    (0..4).all(|_| {
        parts.next().is_some_and(|part| {
            !part.is_empty()
                && part.len() <= 3
                && part.bytes().all(|b| b.is_ascii_digit())
                && part.parse::<u8>().is_ok()
        })
    }) && parts.next().is_none()
}

fn device_ok(device: &str) -> bool {
    !device.is_empty()
        && device.split('-').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
}

pub(crate) fn publishable(st: &ZenohStatic) -> bool {
    device_ok(&st.device) && matches!(st.role.as_str(), "client" | "peer" | "router")
}

fn linked_ok(text: &str) -> bool {
    (1..=32).contains(&text.len())
        && text
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

/// MagicDNS name, then the tailnet IPv4. Empty when tailscale does not answer.
fn tailscale_hosts() -> Vec<String> {
    let mut hosts = Vec::new();
    if let Some(name) = tailscale_dns_name() {
        push_unique(&mut hosts, name);
    }
    if let Some(ip) = command_stdout(&["ip", "-4"]) {
        let ip = ip.trim();
        if ipv4_host(ip) {
            push_unique(&mut hosts, ip.to_string());
        }
    }
    hosts
}

fn tailscale_dns_name() -> Option<String> {
    let out = Command::new("timeout")
        .args(["2", "tailscale", "status", "--json"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let doc: Value = serde_json::from_slice(&out.stdout).ok()?;
    let name = doc.pointer("/Self/DNSName").and_then(Value::as_str)?;
    let name = name.trim().trim_end_matches('.');
    if host_ok(name, false) && name.contains('.') {
        Some(name.to_string())
    } else {
        None
    }
}

fn command_stdout(args: &[&str]) -> Option<String> {
    let out = Command::new("timeout")
        .arg("2")
        .arg("tailscale")
        .args(args)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8(out.stdout).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn router(device: &str, listen: &[&str], connect: &[&str]) -> ZenohAd {
        ZenohAd {
            device: device.into(),
            role: "router".into(),
            listen: listen.iter().map(|s| (*s).to_string()).collect(),
            connect: connect.iter().map(|s| (*s).to_string()).collect(),
        }
    }

    #[test]
    fn wildcard_bind_gains_tailnet_locators_and_keeps_the_bind() {
        let listen = advertised_listen(
            &[
                "tcp/0.0.0.0:7447".into(),
                "tcp/[::]:7447".into(),
                "tcp/127.0.0.1:7447".into(),
            ],
            &["towerx.tailf52603.ts.net".into(), "100.79.48.88".into()],
        );
        assert_eq!(
            listen,
            vec![
                "tcp/0.0.0.0:7447".to_string(),
                "tcp/towerx.tailf52603.ts.net:7447".to_string(),
                "tcp/100.79.48.88:7447".to_string(),
                "tcp/[::]:7447".to_string(),
                "tcp/127.0.0.1:7447".to_string(),
            ]
        );
    }

    #[test]
    fn a_loopback_bind_does_not_grow_tailnet_names() {
        let listen = advertised_listen(
            &["tcp/127.0.0.1:7447".into()],
            &["towerx.tailf52603.ts.net".into()],
        );
        assert_eq!(listen, vec!["tcp/127.0.0.1:7447".to_string()]);
    }

    #[test]
    fn session_node_validates_and_keeps_an_empty_listen_list() {
        let st = ZenohStatic {
            device: "towerx".into(),
            role: "client".into(),
            listen: vec![],
            connect: vec!["tcp/n910c.tailf52603.ts.net:7447".into()],
        };
        let doc = zenoh_only_document(&st, &[]);
        vault_doorbell::validate_caps(&doc).unwrap();
        assert_eq!(doc["@graph"][0]["listenEndpoints"], json!([]));
        assert_eq!(doc["@graph"][0]["linkedRouters"], json!([]));
        assert!(doc["@graph"][0].get("workdir").is_none());
    }

    #[test]
    fn router_online_without_a_listener_is_flagged() {
        let ads = vec![router("towerx", &[], &[])];
        let online = BTreeSet::from(["towerx".to_string()]);
        assert_eq!(
            mismatch_lines(&ads, &online),
            vec!["mismatch: towerx is online as router with no listen endpoint".to_string()]
        );
        assert!(mismatch_lines(&ads, &BTreeSet::new()).is_empty());
    }

    #[test]
    fn a_router_dial_nobody_advertises_is_flagged() {
        let ads = vec![
            router(
                "box",
                &["tcp/0.0.0.0:7447"],
                &["tcp/towerx.tailf52603.ts.net:7447"],
            ),
            router("towerx", &["tcp/0.0.0.0:7447"], &[]),
        ];
        let online = BTreeSet::from(["box".into(), "towerx".into()]);
        assert_eq!(
            mismatch_lines(&ads, &online),
            vec![
                "mismatch: box dials tcp/towerx.tailf52603.ts.net:7447 and nobody advertises it"
                    .to_string()
            ]
        );
    }

    #[test]
    fn an_advertised_dial_and_a_client_dial_are_quiet() {
        let ads = vec![
            router(
                "towerx",
                &["tcp/0.0.0.0:7447", "tcp/towerx.tailf52603.ts.net:7447"],
                &["tcp/n910c.tailf52603.ts.net:7447"],
            ),
            ZenohAd {
                device: "note4c".into(),
                role: "router".into(),
                listen: vec!["tcp/n910c.tailf52603.ts.net:7447".into()],
                connect: vec![],
            },
            ZenohAd {
                device: "s24".into(),
                role: "client".into(),
                listen: vec![],
                connect: vec!["tcp/nobody.example:7447".into()],
            },
        ];
        assert!(mismatch_lines(&ads, &BTreeSet::from(["towerx".into()])).is_empty());
    }

    #[test]
    fn a_caps_document_yields_its_session() {
        let st = ZenohStatic {
            device: "towerx".into(),
            role: "router".into(),
            listen: vec!["tcp/0.0.0.0:7447".into()],
            connect: vec!["tcp/n910c.tailf52603.ts.net:7447".into()],
        };
        let doc = zenoh_only_document(&st, &["abc".into()]);
        assert_eq!(
            ads_from_document(&doc),
            vec![ZenohAd {
                device: "towerx".into(),
                role: "router".into(),
                listen: st.listen,
                connect: st.connect,
            }]
        );
    }
}
