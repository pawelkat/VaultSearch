//! JSON Schema checks against the bundled doorbell v1 schemas.
//! The schema documents name the public context URL. Validation does not
//! fetch it.

use std::sync::LazyLock;

use jsonschema::Validator;
use serde_json::Value;

const WORKER_SCHEMA: &str = include_str!("../schema/worker.schema.json");
const REQUEST_SCHEMA: &str = include_str!("../schema/request.schema.json");
const CALLBACK_SCHEMA: &str = include_str!("../schema/callback.schema.json");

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

fn explain(validator: &Validator, doc: &Value) -> Result<(), String> {
    crate::context::check(doc)?;
    match validator.validate(doc) {
        Ok(()) => Ok(()),
        Err(err) => Err(err.to_string()),
    }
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
}
