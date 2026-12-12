//! Interpret a doorbell JSON document with the bundled JSON-LD context.
//! The public context URL is not fetched.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use serde_json::{Map, Value};

use crate::model::CONTEXT_URL;

const CONTEXT_DOC: &str = include_str!("../schema/doorbell-v1.context.jsonld");
const VOCAB: &str = "https://pawelkat.github.io/vault-ontology/ns#";

static CONTEXT: LazyLock<Map<String, Value>> = LazyLock::new(|| {
    let doc: Value = serde_json::from_str(CONTEXT_DOC).expect("bundled context is JSON");
    doc.get("@context")
        .and_then(Value::as_object)
        .expect("context object")
        .clone()
});

/// Confirm the document uses the bundled doorbell context and that its
/// `@type` expands inside the vault namespace. Callers do not fetch the
/// public context URL.
pub fn check(doc: &Value) -> Result<(), String> {
    let ty = type_iri(doc)?;
    if !ty.starts_with(VOCAB) {
        return Err(format!("type {ty} is outside the vault namespace"));
    }
    let _terms = predicate_iris(doc)?;
    Ok(())
}

/// Predicate IRIs for the document's own keys, using the bundled context
/// and the `@type`-scoped context (Worker status vs callback status).
pub fn predicate_iris(doc: &Value) -> Result<BTreeMap<String, String>, String> {
    let obj = doc.as_object().ok_or("document is not an object")?;
    accept_context(obj.get("@context"))?;
    let type_name = obj
        .get("@type")
        .and_then(Value::as_str)
        .ok_or("@type is missing")?;
    let scoped = scoped_context(type_name);
    let mut out = BTreeMap::new();
    for key in obj.keys() {
        if key == "@context" || key == "@type" || key == "@id" {
            continue;
        }
        if let Some(iri) = term_iri(scoped, key) {
            out.insert(key.clone(), iri);
        }
    }
    Ok(out)
}

/// `@type` value expanded with the bundled context (`Worker` → ns#Worker).
pub fn type_iri(doc: &Value) -> Result<String, String> {
    let obj = doc.as_object().ok_or("document is not an object")?;
    accept_context(obj.get("@context"))?;
    let name = obj
        .get("@type")
        .and_then(Value::as_str)
        .ok_or("@type is missing")?;
    vocab_term(name).ok_or_else(|| format!("unknown type {name}"))
}

fn accept_context(value: Option<&Value>) -> Result<(), String> {
    match value {
        Some(Value::String(url)) if url == CONTEXT_URL => Ok(()),
        Some(Value::Object(obj)) if obj == &*CONTEXT => Ok(()),
        Some(Value::Array(items))
            if items.iter().any(|item| match item {
                Value::String(url) => url == CONTEXT_URL,
                Value::Object(obj) => obj == &*CONTEXT,
                _ => false,
            }) =>
        {
            Ok(())
        }
        _ => Err("document context is not the bundled doorbell v1 context".into()),
    }
}

fn scoped_context(type_name: &str) -> Option<&'static Map<String, Value>> {
    let def = CONTEXT.get(type_name)?;
    let obj = def.as_object()?;
    obj.get("@context")?.as_object()
}

fn term_iri(scoped: Option<&Map<String, Value>>, term: &str) -> Option<String> {
    if let Some(scoped) = scoped {
        if let Some(def) = scoped.get(term) {
            if let Some(iri) = def_iri(def) {
                return Some(iri);
            }
        }
    }
    CONTEXT.get(term).and_then(def_iri)
}

fn def_iri(def: &Value) -> Option<String> {
    match def {
        Value::Null => None,
        Value::String(iri) => Some(iri.clone()),
        Value::Object(obj) => obj.get("@id").and_then(Value::as_str).map(str::to_string),
        _ => None,
    }
}

fn vocab_term(name: &str) -> Option<String> {
    if let Some(def) = CONTEXT.get(name) {
        if let Some(iri) = def_iri(def) {
            return Some(iri);
        }
    }
    // Terms that are not listed still expand with @vocab. `schemaVersion`
    // is mapped to null and is not a type name.
    if CONTEXT.get(name).is_some_and(Value::is_null) {
        return None;
    }
    Some(format!("{VOCAB}{name}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{callback_document, worker_snapshot, CONTEXT_URL};
    use serde_json::json;

    #[test]
    fn worker_terms_use_the_local_context() {
        let doc = worker_snapshot("towerx-qwen", "towerx", "QwenProxy", Some("Idle"));
        assert_eq!(
            type_iri(&doc).unwrap(),
            "https://pawelkat.github.io/vault-ontology/ns#Worker"
        );
        let terms = predicate_iris(&doc).unwrap();
        assert_eq!(
            terms.get("workerId").map(String::as_str),
            Some("https://pawelkat.github.io/vault-ontology/ns#workerId")
        );
        assert_eq!(
            terms.get("runnerKind").map(String::as_str),
            Some("https://pawelkat.github.io/vault-ontology/ns#runnerKind")
        );
        assert_eq!(
            terms.get("status").map(String::as_str),
            Some("https://pawelkat.github.io/vault-ontology/ns#workerStatus")
        );
        assert_eq!(
            terms.get("hostedOn").map(String::as_str),
            Some("https://pawelkat.github.io/vault-ontology/ns#hostedOn")
        );
        assert_eq!(
            terms.get("requestKey").map(String::as_str),
            Some("https://pawelkat.github.io/vault-ontology/ns#requestKey")
        );
        assert!(!terms.contains_key("schemaVersion"));
        assert_eq!(doc["@context"], CONTEXT_URL);
    }

    #[test]
    fn callback_status_is_request_status() {
        let doc = callback_document(
            "2026-11-29-0001",
            "towerx-qwen",
            "Done",
            None,
            "2026-11-29T12:00:00Z",
            Some("Agents/Results/2026-11/2026-11-29-0001.md"),
        );
        let terms = predicate_iris(&doc).unwrap();
        assert_eq!(
            terms.get("status").map(String::as_str),
            Some("https://pawelkat.github.io/vault-ontology/ns#requestStatus")
        );
        assert_eq!(
            terms.get("resultRef").map(String::as_str),
            Some("https://pawelkat.github.io/vault-ontology/ns#resultRef")
        );
        assert_eq!(
            terms.get("id").map(String::as_str),
            Some("https://pawelkat.github.io/vault-ontology/ns#requestId")
        );
    }

    #[test]
    fn embedded_context_object_is_accepted() {
        let mut doc = worker_snapshot("towerx-qwen", "towerx", "QwenProxy", Some("Idle"));
        let ctx: Value = serde_json::from_str(CONTEXT_DOC).unwrap();
        doc["@context"] = ctx["@context"].clone();
        assert!(type_iri(&doc).is_ok());
        assert!(predicate_iris(&doc).is_ok());
    }

    #[test]
    fn session_ref_maps_to_the_ontology_term() {
        let doc = json!({
            "@context": CONTEXT_URL,
            "@type": "DoorbellRequest",
            "id": "req-1",
            "sessionRef": "sess-1"
        });
        let terms = predicate_iris(&doc).unwrap();
        assert_eq!(
            terms.get("sessionRef").map(String::as_str),
            Some("https://pawelkat.github.io/vault-ontology/ns#sessionRef")
        );
    }
}
