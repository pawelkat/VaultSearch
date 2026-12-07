//! JSON questions compiled to SPARQL. The model never writes SPARQL.
//!
//! `group` and any other unknown field are rejected with a one-line fallback.
//! `count`, `order`, and `desc` are supported. Tag matches follow
//! `skos:broader*` so a broader chip also hits narrower tags.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::note::{SKOS, VAULT_NS, XSD};

const CARD: &str = "\
Thing\n\
Doc < Thing\n\
Note < Doc : title str, path str, tag* Tag, about Thing, created date, date date, status str, project str, linksTo Note, inFolder str\n\
Person < Thing : name str\n\
Device < Thing : name str\n\
Host < Device : os str, tailnet str\n\
Tag ~ broader Tag\n\
";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Str,
    Date,
    Int,
    Iri,
    Tag,
}

struct Prop {
    name: String,
    kind: Kind,
}

struct Class {
    parent: Option<String>,
    props: Vec<Prop>,
}

pub struct ShortId {
    pub id: String,
    pub iri: String,
    pub label: String,
}

pub struct QuerySizeCompare {
    pub json_chars: usize,
    pub sparql_chars: usize,
    pub json_ws_tokens: usize,
    pub sparql_ws_tokens: usize,
}

pub fn note_schema_card() -> String {
    CARD.to_string()
}

pub fn compare_query_text(json: &str, sparql: &str) -> QuerySizeCompare {
    QuerySizeCompare {
        json_chars: json.chars().count(),
        sparql_chars: sparql.chars().count(),
        json_ws_tokens: ws_tokens(json),
        sparql_ws_tokens: ws_tokens(sparql),
    }
}

fn ws_tokens(s: &str) -> usize {
    s.split_whitespace().filter(|t| !t.is_empty()).count()
}

/// Labels that occur in `question`, longest-match, left to right, as `h1`...
pub fn lexical_short_ids(question: &str, labels: &[(String, String)]) -> Vec<ShortId> {
    let q = question.to_lowercase();
    let mut hits: Vec<(usize, usize, String, String)> = Vec::new();
    for (iri, label) in labels {
        let needle = label.to_lowercase();
        if needle.chars().count() < 3 {
            continue;
        }
        let Some(start) = q.find(&needle) else {
            continue;
        };
        hits.push((start, needle.len(), iri.clone(), label.clone()));
    }
    hits.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
    let mut taken: Vec<(usize, usize)> = Vec::new();
    let mut out = Vec::new();
    for (start, len, iri, label) in hits {
        let end = start + len;
        if taken.iter().any(|(s, e)| start < *e && end > *s) {
            continue;
        }
        taken.push((start, end));
        out.push(ShortId {
            id: format!("h{}", out.len() + 1),
            iri,
            label,
        });
    }
    out
}

pub fn compile_json_query(json: &str, ids: &[(String, String)]) -> Result<String, String> {
    let value: Value = serde_json::from_str(json).map_err(|e| format!("JSON query: {e}"))?;
    let obj = value
        .as_object()
        .ok_or_else(|| "JSON query: expected an object with \"find\"".to_string())?;
    for key in obj.keys() {
        if !matches!(
            key.as_str(),
            "find" | "where" | "show" | "limit" | "count" | "order" | "desc"
        ) {
            return Err(format!(
                "JSON query does not support {key}; fall back to raw SPARQL"
            ));
        }
    }
    let find = obj
        .get("find")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "JSON query: \"find\" must be a class name".to_string())?
        .to_string();
    let schema = parse_card(CARD)?;
    if !schema.contains_key(&find) {
        return Err(format!(
            "unknown class {find}; known: {}",
            known_classes(&schema)
        ));
    }
    let props = inherited_props(&schema, &find);
    let filter = match obj.get("where") {
        None | Some(Value::Null) => BTreeMap::new(),
        Some(Value::Object(map)) => {
            let mut out = BTreeMap::new();
            for (k, v) in map {
                let Some(s) = v.as_str() else {
                    return Err(format!("where.{k} must be a string"));
                };
                out.insert(k.clone(), s.to_string());
            }
            out
        }
        Some(_) => return Err("where must be an object".into()),
    };
    for key in filter.keys() {
        if !props.iter().any(|p| p.name == *key) {
            return Err(missing_prop(&find, key, &props));
        }
    }
    let show: Vec<String> = match obj.get("show") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| "show entries must be strings".to_string())
            })
            .collect::<Result<Vec<_>, _>>()?,
        Some(_) => return Err("show must be an array".into()),
    };
    for name in &show {
        if !props.iter().any(|p| p.name == *name) {
            return Err(missing_prop(&find, name, &props));
        }
    }
    let count = obj.get("count").and_then(|v| v.as_bool()).unwrap_or(false);
    let order = match obj.get("order") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if !s.is_empty() => {
            if !props.iter().any(|p| p.name == *s) {
                return Err(missing_prop(&find, s, &props));
            }
            Some(s.clone())
        }
        Some(_) => return Err("order must be a property name".into()),
    };
    let desc = obj.get("desc").and_then(|v| v.as_bool()).unwrap_or(false);
    let limit = match obj.get("limit") {
        None | Some(Value::Null) => 50u32,
        Some(Value::Number(n)) => n
            .as_u64()
            .filter(|n| (1..201).contains(n))
            .ok_or_else(|| "limit must be an integer from 1 to 200".to_string())?
            as u32,
        Some(_) => return Err("limit must be an integer".into()),
    };
    let id_map: BTreeMap<&str, &str> = ids.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();

    let mut where_lines = Vec::new();
    where_lines.push(format!(
        "?id a ?cls . ?cls <http://www.w3.org/2000/01/rdf-schema#subClassOf>* <{VAULT_NS}{find}> ."
    ));
    let mut selected = BTreeSet::new();
    for name in &show {
        selected.insert(name.clone());
    }
    if let Some(name) = &order {
        selected.insert(name.clone());
    }
    for name in &selected {
        let prop = props.iter().find(|p| p.name == *name).expect("checked");
        where_lines.push(format!("OPTIONAL {{ ?id {} ?{name} . }}", pred(prop)));
    }
    for (key, value) in &filter {
        let prop = props.iter().find(|p| p.name == *key).expect("checked");
        where_lines.push(filter_line(prop, value, &id_map)?);
    }
    let body = where_lines.join("\n  ");
    let select = if count {
        "SELECT (COUNT(DISTINCT ?id) AS ?n)".to_string()
    } else {
        let mut cols = String::from("SELECT ?id");
        for name in &show {
            cols.push_str(" ?");
            cols.push_str(name);
        }
        cols
    };
    let order_clause = match &order {
        Some(name) if !count => {
            format!("\nORDER BY {}(?{name})", if desc { "DESC" } else { "ASC" })
        }
        _ => String::new(),
    };
    let limit_clause = if count {
        String::new()
    } else {
        format!("\nLIMIT {limit}")
    };
    Ok(format!(
        "PREFIX vault: <{VAULT_NS}>\n\
         PREFIX xsd: <{XSD}>\n\
         PREFIX skos: <{SKOS}>\n\
         {select} WHERE {{ GRAPH ?g {{\n  {body}\n}} }}{order_clause}{limit_clause}\n"
    ))
}

/// Chip search: tagged notes (including narrower tags), notes that link to
/// the exact-matched instance, and notes about instances of a close-matched class.
pub fn chip_sparql(tag: &str) -> Result<String, String> {
    let slug = crate::note::tag_slug(tag).ok_or_else(|| format!("tag {tag:?} is empty"))?;
    let iri = crate::note::tag_iri(&slug);
    Ok(format!(
        "PREFIX vault: <{VAULT_NS}>\n\
         PREFIX skos: <{SKOS}>\n\
         SELECT DISTINCT ?note ?title WHERE {{ GRAPH ?g {{\n  \
           {{ ?note vault:hasTag ?tag ; vault:title ?title . ?tag skos:broader* <{iri}> . }}\n  \
           UNION {{ ?note vault:linksTo ?target ; vault:title ?title . <{iri}> skos:exactMatch ?target . }}\n  \
           UNION {{ ?note vault:about ?inst ; vault:title ?title . ?inst a ?cls . ?cls <http://www.w3.org/2000/01/rdf-schema#subClassOf>* ?mapped . <{iri}> skos:closeMatch ?mapped . }}\n\
         }} }} LIMIT 50\n"
    ))
}

fn filter_line(prop: &Prop, value: &str, ids: &BTreeMap<&str, &str>) -> Result<String, String> {
    match prop.kind {
        Kind::Tag => {
            let slug = crate::note::tag_slug(value)
                .ok_or_else(|| format!("where.{} tag {value:?} is empty", prop.name))?;
            let iri = crate::note::tag_iri(&slug);
            let var = format!("tag_{}", prop.name);
            Ok(format!(
                "?id {} ?{var} . ?{var} skos:broader* <{iri}> .",
                pred(prop)
            ))
        }
        Kind::Iri => {
            let iri = if let Some(found) = ids.get(value) {
                (*found).to_string()
            } else if value.contains(':') {
                value.to_string()
            } else {
                return Err(format!("unknown id {value}"));
            };
            if NamedCheck::bad(&iri) {
                return Err(format!("bad IRI for {value}"));
            }
            Ok(format!("?id {} <{iri}> .", pred(prop)))
        }
        Kind::Date => date_filter(prop, value),
        Kind::Str | Kind::Int => {
            if value.contains('"') || value.contains('\n') {
                return Err(format!("where.{} has a quote or newline", prop.name));
            }
            Ok(format!("?id {} \"{value}\" .", pred(prop)))
        }
    }
}

struct NamedCheck;
impl NamedCheck {
    fn bad(iri: &str) -> bool {
        iri.is_empty() || iri.contains([' ', '<', '>', '"', '{', '}', '\\'])
    }
}

fn date_filter(prop: &Prop, value: &str) -> Result<String, String> {
    let (op, rest) = if let Some(r) = value.strip_prefix(">=") {
        (">=", r)
    } else if let Some(r) = value.strip_prefix("<=") {
        ("<=", r)
    } else if let Some(r) = value.strip_prefix('>') {
        (">", r)
    } else if let Some(r) = value.strip_prefix('<') {
        ("<", r)
    } else {
        ("=", value)
    };
    let rest = rest.trim();
    let (lexical, dtype) = if rest.len() == 10 && rest.as_bytes()[4] == b'-' {
        if prop.name == "created" {
            (format!("{rest}T00:00:00Z"), "dateTime")
        } else {
            (rest.to_string(), "date")
        }
    } else if rest.len() >= 19 && rest.as_bytes().get(4) == Some(&b'-') {
        (rest.replace(' ', "T"), "dateTime")
    } else {
        return Err(format!(
            "where.{} date {:?} is not YYYY-MM-DD",
            prop.name, value
        ));
    };
    let var = &prop.name;
    if op == "=" {
        Ok(format!("?id {} \"{lexical}\"^^xsd:{dtype} .", pred(prop)))
    } else {
        Ok(format!(
            "?id {} ?{var} . FILTER(?{var} {op} \"{lexical}\"^^xsd:{dtype})",
            pred(prop)
        ))
    }
}

fn pred(prop: &Prop) -> String {
    match prop.name.as_str() {
        "name" => "<http://www.w3.org/2000/01/rdf-schema#label>".into(),
        "tag" => format!("<{VAULT_NS}hasTag>"),
        "broader" => format!("<{SKOS}broader>"),
        other => format!("<{VAULT_NS}{other}>"),
    }
}

fn missing_prop(class: &str, prop: &str, props: &[Prop]) -> String {
    let mut names: Vec<&str> = props.iter().map(|p| p.name.as_str()).collect();
    names.sort_unstable();
    names.dedup();
    format!(
        "{class} has no property `{prop}`; options: {}",
        names.join(", ")
    )
}

fn known_classes(schema: &BTreeMap<String, Class>) -> String {
    let mut names: Vec<&str> = schema.keys().map(String::as_str).collect();
    names.sort_unstable();
    names.join(", ")
}

fn inherited_props(schema: &BTreeMap<String, Class>, class: &str) -> Vec<Prop> {
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    let mut cursor = Some(class);
    let mut guard = 0;
    while let Some(name) = cursor {
        if !seen.insert(name.to_string()) || guard > 16 {
            break;
        }
        guard += 1;
        let Some(c) = schema.get(name) else {
            break;
        };
        for p in &c.props {
            if !out.iter().any(|e: &Prop| e.name == p.name) {
                out.push(Prop {
                    name: p.name.clone(),
                    kind: p.kind,
                });
            }
        }
        cursor = c.parent.as_deref();
    }
    out
}

fn parse_card(card: &str) -> Result<BTreeMap<String, Class>, String> {
    let mut schema = BTreeMap::new();
    for line in card.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if let Some((name, _)) = line.split_once(" ~ ") {
            schema.insert(
                name.trim().to_string(),
                Class {
                    parent: None,
                    props: vec![Prop {
                        name: "broader".into(),
                        kind: Kind::Tag,
                    }],
                },
            );
            continue;
        }
        let (head, props_s) = line.split_once(':').unwrap_or((line, ""));
        let (name, parent) = if let Some((n, p)) = head.split_once('<') {
            (n.trim(), Some(p.trim().to_string()))
        } else {
            (head.trim(), None)
        };
        if name.is_empty() {
            return Err(format!("bad schema line {line:?}"));
        }
        let mut props = Vec::new();
        for part in props_s.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            let mut bits = part.split_whitespace();
            let mut pname = bits.next().unwrap_or("").to_string();
            if pname.ends_with('*') {
                pname.pop();
            }
            let ty = bits.next().unwrap_or("str");
            let kind = match ty {
                "str" => Kind::Str,
                "date" => Kind::Date,
                "int" => Kind::Int,
                "Tag" => Kind::Tag,
                _ => Kind::Iri,
            };
            props.push(Prop { name: pname, kind });
        }
        schema.insert(name.to_string(), Class { parent, props });
    }
    Ok(schema)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_compiles_smaller_than_sparql_and_rejects_a_bad_property() {
        let json =
            r#"{"find":"Note","where":{"about":"h1","created":">2026-11-01"},"show":["title"]}"#;
        let sparql = compile_json_query(
            json,
            &[(
                "h1".into(),
                "https://pawelkat.github.io/vault-ontology/id/nitro5".into(),
            )],
        )
        .unwrap();
        assert!(sparql.contains("subClassOf"));
        assert!(sparql.contains("vault-ontology/id/nitro5"));
        assert!(sparql.contains("2026-11-01T00:00:00Z"));
        assert!(sparql.contains("LIMIT 50"));
        let size = compare_query_text(json, &sparql);
        assert!(
            size.json_chars * 2 < size.sparql_chars,
            "json {} sparql {}",
            size.json_chars,
            size.sparql_chars
        );
        let err = compile_json_query(r#"{"find":"Host","where":{"about":"h1"}}"#, &[]).unwrap_err();
        assert!(err.contains("Host has no property `about`"), "{err}");
        assert!(err.contains("os"), "{err}");
        let fallback = compile_json_query(r#"{"find":"Note","group":"tag"}"#, &[]).unwrap_err();
        assert!(fallback.contains("fall back to raw SPARQL"), "{fallback}");
    }

    #[test]
    fn lexical_ids_prefer_the_longer_label() {
        let ids = lexical_short_ids(
            "Which notes about nitro5?",
            &[
                ("urn:nitro".into(), "nitro".into()),
                ("urn:nitro5".into(), "nitro5".into()),
            ],
        );
        assert_eq!(ids.len(), 1);
        assert_eq!(ids[0].id, "h1");
        assert_eq!(ids[0].iri, "urn:nitro5");
    }

    #[test]
    fn chip_query_follows_narrower_tags() {
        let q = chip_sparql("#ESP32").unwrap();
        assert!(q.contains("skos:broader*"));
        assert!(q.contains("/tag/esp32"));
        assert!(q.contains("skos:exactMatch"));
    }
}
