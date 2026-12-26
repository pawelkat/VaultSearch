//! JSON Schema checks against the bundled doorbell v1 schemas.
//! The schema documents name the public context URL. Validation does not
//! fetch it.

use std::sync::LazyLock;

use jsonschema::Validator;
use serde_json::Value;

const WORKER_SCHEMA: &str = include_str!("../schema/worker.schema.json");
const REQUEST_SCHEMA: &str = include_str!("../schema/request.schema.json");
const CALLBACK_SCHEMA: &str = include_str!("../schema/callback.schema.json");
const REQUEST_NOTE_SCHEMA: &str = include_str!("../schema/request-note.schema.json");
const RESULT_NOTE_SCHEMA: &str = include_str!("../schema/result-note.schema.json");
const CAPS_SCHEMA: &str = include_str!("../schema/caps-v3.schema.json");

fn compile(text: &str) -> Validator {
    let schema: Value = serde_json::from_str(text).expect("bundled schema is JSON");
    jsonschema::options()
        .with_draft(jsonschema::Draft::Draft202012)
        .should_validate_formats(true)
        .build(&schema)
        .expect("bundled schema compiles")
}

fn worker_validator() -> &'static Validator {
    static V: LazyLock<Validator> = LazyLock::new(|| compile(WORKER_SCHEMA));
    &V
}

fn request_validator() -> &'static Validator {
    static V: LazyLock<Validator> = LazyLock::new(|| compile(REQUEST_SCHEMA));
    &V
}

fn callback_validator() -> &'static Validator {
    static V: LazyLock<Validator> = LazyLock::new(|| compile(CALLBACK_SCHEMA));
    &V
}

fn request_note_validator() -> &'static Validator {
    static V: LazyLock<Validator> = LazyLock::new(|| compile(REQUEST_NOTE_SCHEMA));
    &V
}

fn result_note_validator() -> &'static Validator {
    static V: LazyLock<Validator> = LazyLock::new(|| compile(RESULT_NOTE_SCHEMA));
    &V
}

fn caps_validator() -> &'static Validator {
    static V: LazyLock<Validator> = LazyLock::new(|| compile(CAPS_SCHEMA));
    &V
}

/// Vaultgram note frontmatter is plain JSON (no JSON-LD context).
fn plain(validator: &Validator, doc: &Value) -> Result<(), String> {
    match validator.validate(doc) {
        Ok(()) => Ok(()),
        Err(err) => Err(err.to_string()),
    }
}

/// Frontmatter of `Agents/Requests/YYYY-MM/<id>.md` (request-note.schema.json).
pub fn validate_request_note(frontmatter: &Value) -> Result<(), String> {
    plain(request_note_validator(), frontmatter)
}

/// Frontmatter of `Agents/Results/YYYY-MM/<id>.md` (result-note.schema.json).
pub fn validate_result_note(frontmatter: &Value) -> Result<(), String> {
    plain(result_note_validator(), frontmatter)
}

fn explain(validator: &Validator, doc: &Value) -> Result<(), String> {
    crate::context::check(doc)?;
    match validator.validate(doc) {
        Ok(()) => Ok(()),
        Err(err) => Err(err.to_string()),
    }
}

/// A caps v3 document as served on `vault/caps/<device>` (caps-v3.schema.json).
pub fn validate_caps(doc: &Value) -> Result<(), String> {
    plain(caps_validator(), doc)
}

pub fn validate_worker(doc: &Value) -> Result<(), String> {
    explain(worker_validator(), doc)
}

pub fn validate_request(doc: &Value) -> Result<(), String> {
    explain(request_validator(), doc)
}

pub fn validate_callback(doc: &Value) -> Result<(), String> {
    explain(callback_validator(), doc)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{callback_document, worker_snapshot, CONTEXT_URL};
    use serde_json::json;

    fn request(mode: &str) -> Value {
        json!({
            "@context": CONTEXT_URL,
            "schemaVersion": 1,
            "@id": "https://pawelkat.github.io/vault-ontology/id/request-req-1",
            "@type": "DoorbellRequest",
            "id": "req-1",
            "from": "grok-bot",
            "to": "towerx-qwen",
            "mode": mode,
            "callback": "grok-bot",
            "body": "Reply with the single word pong."
        })
    }

    #[test]
    fn towerx_payloads_match_the_bundled_schemas() {
        let worker = worker_snapshot("towerx-qwen", "towerx", "QwenProxy", Some("Idle"));
        validate_worker(&worker).unwrap();
        let mut bare = worker_snapshot("towerx-qwen", "towerx", "QwenProxy", None);
        validate_worker(&bare).unwrap();
        bare["status"] = Value::Null;
        assert!(validate_worker(&bare).is_err());

        validate_request(&request("Now")).unwrap();
        let mut capped = request("Now");
        capped["maxTurns"] = json!(4);
        capped["approved"] = json!(true);
        validate_request(&capped).unwrap();
        capped["maxTurns"] = json!(0);
        assert!(validate_request(&capped).is_err(), "maxTurns must be >= 1");
        capped["maxTurns"] = json!(1);
        validate_request(&capped).unwrap();
        let mut at = request("At");
        assert!(validate_request(&at).is_err(), "At without at and onMiss");
        at["at"] = json!("2026-11-29T12:00:00Z");
        at["onMiss"] = json!("Fail");
        validate_request(&at).unwrap();

        let callback = callback_document(
            "req-1",
            "towerx-qwen",
            "Done",
            None,
            "2026-11-29T12:00:00Z",
            None,
        );
        validate_callback(&callback).unwrap();
        let mut bad = callback.clone();
        bad["status"] = json!("Queued");
        assert!(validate_callback(&bad).is_err());
    }

    #[test]
    fn bundled_schemas_are_ontology_77eacfa() {
        // LlamaSwitch in the worker enum (towerx-llama snapshot).
        let llama = worker_snapshot("towerx-llama", "towerx", "LlamaSwitch", Some("Idle"));
        validate_worker(&llama).unwrap();
        // deliveredVia on the request message; group only on Zenoh.
        let mut doc = request("Now");
        doc["deliveredVia"] = json!("Both");
        validate_request(&doc).unwrap();
        doc["to"] = json!("any-llm");
        assert!(validate_request(&doc).is_err(), "group with a note");
        doc["deliveredVia"] = json!("ZenohMessage");
        validate_request(&doc).unwrap();
        doc.as_object_mut().unwrap().remove("deliveredVia");
        validate_request(&doc).unwrap();
        // Request note: one named worker, sender status, no requestRef.
        let note = json!({
            "id": "a-20261207-1330", "from": "coordek", "to": "towerx-qwen",
            "mode": "WhenAvailable", "expires": "PT48H", "body": "ping", "status": "Sent"
        });
        validate_request_note(&note).unwrap();
        for (k, v) in [
            ("to", json!("all-workers")),
            ("status", json!("InProgress")),
            ("requestRef", json!("Agents/Requests/2026-12/a.md")),
        ] {
            let mut bad = note.clone();
            bad[k] = v;
            assert!(validate_request_note(&bad).is_err(), "{k}");
        }
        let mut now_expires = note.clone();
        now_expires["mode"] = json!("Now");
        assert!(
            validate_request_note(&now_expires).is_err(),
            "Now with expires"
        );
    }

    #[test]
    fn result_ref_is_only_on_done_or_error() {
        let ok = "Agents/Results/2026-11/req-ok.md";
        let ts = "2026-11-29T12:00:00Z";
        let done = callback_document("req-ok", "towerx-qwen", "Done", None, ts, Some(ok));
        validate_callback(&done).unwrap();
        let err = callback_document(
            "req-ok",
            "towerx-qwen",
            "Error",
            Some("grok exited with an error"),
            ts,
            Some(ok),
        );
        validate_callback(&err).unwrap();
        for status in ["Offline", "Timeout", "Expired", "Rejected"] {
            let doc = callback_document("req-ok", "towerx-qwen", status, Some("no"), ts, Some(ok));
            assert!(validate_callback(&doc).is_err(), "{status}");
        }
        let omitted = callback_document(
            "req-ok",
            "towerx-qwen",
            "Rejected",
            Some("sudo is not approved"),
            ts,
            None,
        );
        validate_callback(&omitted).unwrap();
        assert!(omitted.get("resultRef").is_none());
        let bad_path = callback_document(
            "req-ok",
            "towerx-qwen",
            "Done",
            None,
            ts,
            Some("Notes/x.md"),
        );
        assert!(validate_callback(&bad_path).is_err());
        let llama = worker_snapshot("towerx-llama", "towerx", "LlamaSwitch", Some("Busy"));
        assert!(validate_worker(&llama).is_ok());
        let grok = worker_snapshot("towerx-grok", "towerx", "GrokCli", Some("Idle"));
        validate_worker(&grok).unwrap();
        assert_eq!(grok["requestKey"], "vault/request/towerx-grok");
        assert!(grok.get("rpcKey").is_none());
    }

    #[test]
    fn session_ref_is_optional_and_must_be_a_non_empty_string() {
        // vault-ontology #21 (6c53d60): optional sessionRef, string, minLength 1.
        let plain = request("Now");
        validate_request(&plain).unwrap();
        assert!(plain.get("sessionRef").is_none());

        let mut with = request("Now");
        with["sessionRef"] = json!("who-is-simon-20261130-1349");
        validate_request(&with).unwrap();

        for bad in [json!(""), json!(7), json!(null), json!(["a"])] {
            let mut doc = request("Now");
            doc["sessionRef"] = bad.clone();
            assert!(
                validate_request(&doc).is_err(),
                "sessionRef {bad} must be rejected"
            );
        }

        // Still closed: an unknown field is rejected as before.
        let mut unknown = request("Now");
        unknown["sessionRefs"] = json!("x");
        assert!(validate_request(&unknown).is_err());
    }

    #[test]
    fn request_note_session_ref_is_optional_and_non_empty() {
        let note = json!({
            "id": "a-20261207-1330", "from": "coordek", "to": "towerx-qwen",
            "mode": "WhenAvailable", "expires": "PT48H", "body": "ping", "status": "Sent"
        });
        validate_request_note(&note).unwrap();
        let mut with = note.clone();
        with["sessionRef"] = json!("sess-1");
        validate_request_note(&with).unwrap();
        for bad in [json!(""), json!(7)] {
            let mut doc = note.clone();
            doc["sessionRef"] = bad.clone();
            assert!(validate_request_note(&doc).is_err(), "sessionRef {bad}");
        }
    }

    #[test]
    fn callback_session_ref_is_optional_and_must_be_non_empty_string() {
        let ts = "2026-12-26T14:20:00+01:00";
        let with_sess = crate::model::callback_document_with_session(
            "req-sess",
            "latitude-grok",
            "Done",
            None,
            ts,
            Some("Agents/Results/2026-12/req-sess.md"),
            Some("01a22ce4-f0ab-73a0-a495-c150dfc5e881"),
        );
        validate_callback(&with_sess).expect("callback with sessionRef");
        assert_eq!(
            with_sess["sessionRef"],
            "01a22ce4-f0ab-73a0-a495-c150dfc5e881"
        );

        for bad in [json!(""), json!(null), json!(42)] {
            let mut doc = with_sess.clone();
            doc["sessionRef"] = bad.clone();
            assert!(
                validate_callback(&doc).is_err(),
                "callback sessionRef {bad} must be rejected"
            );
        }
    }
}
