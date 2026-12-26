//! JSON builders for doorbell payloads. Unknown values are omitted.
//! Builders never emit JSON null.

use serde::Deserialize;
use serde_json::{json, Map, Value};

use crate::keys::is_slug;

pub const CONTEXT_URL: &str =
    "https://pawelkat.github.io/vault-ontology/context/doorbell-v1.jsonld";
pub const ID_PREFIX: &str = "https://pawelkat.github.io/vault-ontology/id/";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum Mode {
    Now,
    At,
    WhenAvailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum OnMiss {
    Wait,
    Fail,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub id: String,
    pub from: String,
    pub to: String,
    pub mode: Mode,
    pub at: Option<String>,
    pub on_miss: Option<OnMiss>,
    pub expires: Option<String>,
    pub timeout: Option<String>,
    pub callback: Option<String>,
    pub approved: Option<bool>,
    /// Optional request cap. The runner clamps it to the worker budget.
    pub max_turns: Option<u32>,
    /// Optional agent session id to resume (ontology sessionRef, #21).
    /// GrokCli resumes this session via `--resume <id>`; callbacks and result notes echo it.
    pub session_ref: Option<String>,
    pub body: String,
}

impl Request {
    pub fn callback_bot(&self) -> &str {
        self.callback.as_deref().unwrap_or(self.from.as_str())
    }
}

/// Fields we can still read when the document fails schema validation,
/// so a bad request can be rejected without echoing its body.
#[derive(Debug, Clone, Deserialize)]
pub struct LooseRequest {
    pub id: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub callback: Option<String>,
}

pub fn worker_snapshot(
    worker_id: &str,
    device_id: &str,
    runner_kind: &str,
    status: Option<&str>,
) -> Value {
    let mut doc = Map::new();
    doc.insert("@context".into(), json!(CONTEXT_URL));
    doc.insert("schemaVersion".into(), json!(1));
    doc.insert(
        "@id".into(),
        json!(format!("{ID_PREFIX}worker-{worker_id}")),
    );
    doc.insert("@type".into(), json!("Worker"));
    doc.insert("workerId".into(), json!(worker_id));
    doc.insert(
        "hostedOn".into(),
        json!({
            "@id": format!("{ID_PREFIX}{device_id}"),
            "@type": "Device",
            "deviceId": device_id,
        }),
    );
    doc.insert("runnerKind".into(), json!(runner_kind));
    doc.insert(
        "requestKey".into(),
        json!(format!("vault/request/{worker_id}")),
    );
    if let Some(status) = status {
        doc.insert("status".into(), json!(status));
    }
    Value::Object(doc)
}

/// Strict validation for an agent `sessionRef` passed to CLI flags such as
/// `grok --resume <id>`: 1..=128 ASCII chars, starting with an alphanumeric
/// character (so it can never look like a CLI flag or dot-path), containing
/// only `[A-Za-z0-9._-]`.
pub fn is_valid_session_ref(id: &str) -> bool {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return false;
    }
    if !bytes[0].is_ascii_alphanumeric() {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

pub fn callback_document(
    request_id: &str,
    worker_id: &str,
    status: &str,
    reason: Option<&str>,
    ts: &str,
    result_ref: Option<&str>,
) -> Value {
    callback_document_with_session(request_id, worker_id, status, reason, ts, result_ref, None)
}

pub fn callback_document_with_session(
    request_id: &str,
    worker_id: &str,
    status: &str,
    reason: Option<&str>,
    ts: &str,
    result_ref: Option<&str>,
    session_ref: Option<&str>,
) -> Value {
    let mut doc = Map::new();
    doc.insert("@context".into(), json!(CONTEXT_URL));
    doc.insert("schemaVersion".into(), json!(1));
    doc.insert(
        "@id".into(),
        json!(format!("{ID_PREFIX}callback-{}", slug_iri(request_id))),
    );
    doc.insert("@type".into(), json!("DoorbellCallback"));
    doc.insert("id".into(), json!(request_id));
    doc.insert("from".into(), json!(worker_id));
    doc.insert("status".into(), json!(status));
    if let Some(reason) = reason.filter(|r| !r.is_empty()) {
        doc.insert("reason".into(), json!(reason));
    }
    if let Some(result_ref) = result_ref.filter(|r| !r.is_empty()) {
        doc.insert("resultRef".into(), json!(result_ref));
    }
    if let Some(session_ref) = session_ref.filter(|s| !s.is_empty()) {
        doc.insert("sessionRef".into(), json!(session_ref));
    }
    doc.insert("ts".into(), json!(ts));
    Value::Object(doc)
}

fn slug_iri(id: &str) -> String {
    let mut out = String::new();
    for c in id.chars() {
        if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
            out.push(c);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() {
        out.push_str("request");
    }
    if out.len() > 160 {
        out.truncate(160);
    }
    out
}

pub fn parse_request(doc: &Value) -> Result<Request, String> {
    let obj = doc.as_object().ok_or("request is not an object")?;
    let id = required_string(obj, "id")?;
    let from = required_string(obj, "from")?;
    let to = required_string(obj, "to")?;
    if !is_slug(&from) || !is_slug(&to) {
        return Err("from or to is not a slug".into());
    }
    let mode = match obj.get("mode").and_then(Value::as_str) {
        Some("Now") => Mode::Now,
        Some("At") => Mode::At,
        Some("WhenAvailable") => Mode::WhenAvailable,
        _ => return Err("mode is missing".into()),
    };
    let on_miss = match obj.get("onMiss").and_then(Value::as_str) {
        Some("Wait") => Some(OnMiss::Wait),
        Some("Fail") => Some(OnMiss::Fail),
        Some(_) => return Err("onMiss is not Wait or Fail".into()),
        None => None,
    };
    let approved = match obj.get("approved") {
        None => None,
        Some(Value::Bool(v)) => Some(*v),
        Some(_) => return Err("approved is not a boolean".into()),
    };
    let max_turns = match obj.get("maxTurns") {
        None => None,
        Some(Value::Number(n)) => {
            let Some(value) = n.as_u64().filter(|v| (1..=u64::from(u32::MAX)).contains(v)) else {
                return Err("maxTurns must be an integer >= 1".into());
            };
            Some(u32::try_from(value).expect("filtered to u32"))
        }
        Some(_) => return Err("maxTurns must be an integer >= 1".into()),
    };
    let session_ref = optional_string(obj, "sessionRef")?;
    let body = required_string(obj, "body")?;
    if body.is_empty() {
        return Err("body is empty".into());
    }
    Ok(Request {
        id,
        from,
        to,
        mode,
        at: optional_string(obj, "at")?,
        on_miss,
        expires: optional_string(obj, "expires")?,
        timeout: optional_string(obj, "timeout")?,
        callback: optional_string(obj, "callback")?,
        approved,
        max_turns,
        session_ref,
        body,
    })
}

fn required_string(obj: &Map<String, Value>, key: &str) -> Result<String, String> {
    obj.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("{key} is missing"))
}

fn optional_string(obj: &Map<String, Value>, key: &str) -> Result<Option<String>, String> {
    match obj.get(key) {
        None => Ok(None),
        Some(Value::String(s)) if !s.is_empty() => Ok(Some(s.clone())),
        Some(_) => Err(format!("{key} is empty or not a string")),
    }
}

pub fn now_rfc3339() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_omits_unknown_status_and_has_no_null() {
        let doc = worker_snapshot("towerx-qwen", "towerx", "QwenProxy", Some("Idle"));
        let text = serde_json::to_string(&doc).unwrap();
        assert!(!text.contains("null"));
        assert_eq!(doc["status"], "Idle");
        assert!(doc.get("rpcKey").is_none());
        assert_eq!(doc["requestKey"], "vault/request/towerx-qwen");
        let bare = worker_snapshot("towerx-qwen", "towerx", "QwenProxy", None);
        assert!(bare.get("status").is_none());
        assert!(!serde_json::to_string(&bare).unwrap().contains("null"));
    }

    #[test]
    fn parse_reads_optional_max_turns() {
        let mut doc = json!({
            "id": "req-1",
            "from": "koder",
            "to": "towerx-grok",
            "mode": "Now",
            "body": "ping",
            "approved": true
        });
        let req = parse_request(&doc).unwrap();
        assert_eq!(req.max_turns, None);
        assert_eq!(req.approved, Some(true));
        doc["maxTurns"] = json!(4);
        assert_eq!(parse_request(&doc).unwrap().max_turns, Some(4));
        doc["maxTurns"] = json!(0);
        assert!(parse_request(&doc).is_err());
        doc["maxTurns"] = json!("4");
        assert!(parse_request(&doc).is_err());
    }

    #[test]
    fn parse_reads_optional_session_ref() {
        let mut doc = json!({
            "id": "req-1",
            "from": "vaulthome",
            "to": "towerx-strands",
            "mode": "Now",
            "body": "continue"
        });
        assert_eq!(parse_request(&doc).unwrap().session_ref, None);
        doc["sessionRef"] = json!("sess-42");
        assert_eq!(
            parse_request(&doc).unwrap().session_ref.as_deref(),
            Some("sess-42")
        );
        doc["sessionRef"] = json!("");
        assert!(parse_request(&doc).is_err());
        doc["sessionRef"] = json!(3);
        assert!(parse_request(&doc).is_err());
    }
}
