//! Markdown notes and Turtle paths as RDF, one named graph per source file.
//!
//! The note IRI is path-based (`urn:vault:note:<path>`). A rename is a new
//! IRI. Frontmatter keys mapped here: `type`, `date`, `created`, `tags`,
//! `status`, `project`, plus `title` and `about`.
//!
//! Step 1a adds `iri:` (`vault:stableId`), frontmatter ontology links (`vault:<key>`, one
//! `urn:vault:fmlink:` record per position) and their `<key>_id` / `<key>_ids`
//! (`urn:vault:idref:` records). See `resolve.rs`.

use std::collections::{BTreeMap, BTreeSet};

use oxigraph::model::{GraphName, Literal, NamedNode, Quad, Term};

use crate::file_graph_iri;

pub const VAULT_NS: &str = "https://pawelkat.github.io/vault-ontology/ns#";
pub const TAG_NS: &str = "https://pawelkat.github.io/vault-ontology/tag/";
pub const XSD: &str = "http://www.w3.org/2001/XMLSchema#";
pub const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
pub const SKOS: &str = "http://www.w3.org/2004/02/skos/core#";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphSourceKind {
    Markdown,
    Turtle,
}

/// Vault-relative path the graph ingests. Hidden components are rejected.
/// `.ttl` is included. Embedding still uses markdown-only `indexable_path`.
pub fn graph_source_kind(rel: &str) -> Option<GraphSourceKind> {
    // Encrypted secrets are never indexed into the graph.
    if rel == "Secrets" || rel.starts_with("Secrets/") {
        return None;
    }
    if rel.is_empty() || rel.starts_with('/') || rel.contains('\\') || rel.contains('\0') {
        return None;
    }
    let mut saw_file = false;
    for part in rel.split('/') {
        if part.is_empty() || part == "." || part == ".." || part.starts_with('.') {
            return None;
        }
        saw_file = true;
    }
    if !saw_file {
        return None;
    }
    match rel.rsplit('.').next() {
        Some("md" | "markdown") => Some(GraphSourceKind::Markdown),
        Some("ttl") => Some(GraphSourceKind::Turtle),
        _ => None,
    }
}

pub(crate) fn encode_path(path: &str) -> String {
    let mut out = String::new();
    for b in path.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~' | b'/' | b':') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

pub fn note_iri(path: &str) -> String {
    format!("urn:vault:note:{}", encode_path(path))
}

pub fn tag_iri(slug: &str) -> String {
    format!("{TAG_NS}{slug}")
}

/// Lowercase slug, or `None` when there is no leading letter.
pub fn tag_slug(raw: &str) -> Option<String> {
    let t = raw.trim().trim_start_matches('#');
    let mut s = String::new();
    for c in t.chars() {
        if c.is_ascii_alphanumeric() {
            s.push(c.to_ascii_lowercase());
        } else if matches!(c, '-' | '_' | '/') {
            s.push(c);
        }
    }
    match s.chars().next() {
        Some(c) if c.is_ascii_alphabetic() => Some(s),
        _ => None,
    }
}

enum Fm {
    Scalar(String),
    List(Vec<String>),
}

/// Triples for one markdown note, stored in that file's named graph.
pub fn note_quads(path: &str, markdown: &str) -> Result<Vec<Quad>, String> {
    let (fm, body) = split_frontmatter(markdown);
    let graph =
        GraphName::NamedNode(NamedNode::new(file_graph_iri(path)).map_err(|e| e.to_string())?);
    let subject = NamedNode::new(note_iri(path)).map_err(|e| e.to_string())?;
    let mut b = NoteQuads {
        subject,
        graph,
        quads: Vec::new(),
    };

    b.iri(RDF_TYPE, &format!("{VAULT_NS}Note"))?;
    if let Some(class) = folder_class(path) {
        b.iri(RDF_TYPE, &format!("{VAULT_NS}{class}"))?;
    }
    if let Some(Fm::Scalar(t)) = fm.get("type") {
        if let Some(class) = class_token(t) {
            b.iri(RDF_TYPE, &format!("{VAULT_NS}{class}"))?;
        }
        b.lit(
            &format!("{VAULT_NS}noteType"),
            Literal::new_simple_literal(t.trim()),
        )?;
    }
    b.lit(
        &format!("{VAULT_NS}path"),
        Literal::new_simple_literal(path),
    )?;
    let title = fm_scalar(&fm, "title")
        .map(str::to_string)
        .or_else(|| first_heading(body))
        .unwrap_or_else(|| filename_stem(path));
    b.lit(
        &format!("{VAULT_NS}title"),
        Literal::new_simple_literal(title),
    )?;
    if let Some(folder) = parent_folder(path) {
        b.lit(
            &format!("{VAULT_NS}inFolder"),
            Literal::new_simple_literal(folder),
        )?;
    }
    if let Some(v) = fm_scalar(&fm, "status") {
        b.lit(
            &format!("{VAULT_NS}status"),
            Literal::new_simple_literal(v.trim()),
        )?;
    }
    if let Some(v) = fm_scalar(&fm, "project") {
        b.lit(
            &format!("{VAULT_NS}project"),
            Literal::new_simple_literal(unwrap_link(v)),
        )?;
    }
    if let Some(v) = fm_scalar(&fm, "about") {
        b.iri(
            &format!("{VAULT_NS}about"),
            &link_target_iri(&unwrap_link(v)),
        )?;
    }
    if let Some(lit) = fm_scalar(&fm, "date").and_then(date_literal) {
        b.lit(&format!("{VAULT_NS}date"), lit)?;
    } else if let Some(lit) = filename_date(path).and_then(|d| date_literal(&d)) {
        b.lit(&format!("{VAULT_NS}date"), lit)?;
    }
    if let Some(v) = fm_scalar(&fm, "created") {
        if let Some(lit) = created_literal(v) {
            b.lit(&format!("{VAULT_NS}created"), lit)?;
        }
    }

    let prose = strip_fences(body);
    let mut raw_tags = Vec::new();
    if let Some(v) = fm.get("tags") {
        match v {
            Fm::List(items) => raw_tags.extend(items.iter().cloned()),
            Fm::Scalar(s) => raw_tags.extend(split_tag_scalar(s)),
        }
    }
    raw_tags.extend(scan_tags(&prose));
    let mut seen_tags = BTreeSet::new();
    for raw in raw_tags {
        let Some(slug) = tag_slug(&raw) else {
            continue;
        };
        if !seen_tags.insert(slug.clone()) {
            continue;
        }
        let tag = NamedNode::new(tag_iri(&slug)).map_err(|e| e.to_string())?;
        b.term(&format!("{VAULT_NS}hasTag"), Term::NamedNode(tag.clone()))?;
        b.quads.push(Quad::new(
            tag.clone(),
            NamedNode::new(RDF_TYPE).map_err(|e| e.to_string())?,
            Term::NamedNode(NamedNode::new(format!("{SKOS}Concept")).map_err(|e| e.to_string())?),
            b.graph.clone(),
        ));
        b.quads.push(Quad::new(
            tag,
            NamedNode::new(format!("{SKOS}prefLabel")).map_err(|e| e.to_string())?,
            Term::Literal(Literal::new_simple_literal(slug)),
            b.graph.clone(),
        ));
    }

    step1a(&mut b, path, &fm)?;

    let mut seen_links = BTreeSet::new();
    for target in scan_wikilinks(&prose) {
        if !seen_links.insert(target.clone()) {
            continue;
        }
        b.iri(&format!("{VAULT_NS}linksTo"), &link_target_iri(&target))?;
        b.lit(
            &format!("{VAULT_NS}linkText"),
            Literal::new_simple_literal(target),
        )?;
    }
    Ok(b.quads)
}

struct NoteQuads {
    subject: NamedNode,
    graph: GraphName,
    quads: Vec<Quad>,
}

impl NoteQuads {
    fn term(&mut self, pred: &str, object: Term) -> Result<(), String> {
        let p = NamedNode::new(pred).map_err(|e| e.to_string())?;
        self.quads.push(Quad::new(
            self.subject.clone(),
            p,
            object,
            self.graph.clone(),
        ));
        Ok(())
    }

    fn iri(&mut self, pred: &str, iri: &str) -> Result<(), String> {
        self.term(
            pred,
            Term::NamedNode(NamedNode::new(iri).map_err(|e| e.to_string())?),
        )
    }

    fn lit(&mut self, pred: &str, lit: Literal) -> Result<(), String> {
        self.term(pred, Term::Literal(lit))
    }
}

/// One Turtle subject plus the file's prologue (`@prefix`, comments), so a
/// chunk can be parsed on its own. Not used by the embedding index.
pub fn turtle_subject_chunks(ttl: &str) -> Vec<String> {
    let mut prologue = String::new();
    let mut groups: Vec<(String, String)> = Vec::new();
    for line in ttl.lines() {
        let t = line.trim();
        if t.is_empty() || t.starts_with('@') || t.starts_with('#') {
            prologue.push_str(line);
            prologue.push('\n');
            continue;
        }
        let subject = t.split_whitespace().next().unwrap_or("").to_string();
        if let Some((prev, body)) = groups.last_mut() {
            if prev == &subject {
                body.push_str(line);
                body.push('\n');
                continue;
            }
        }
        groups.push((subject, format!("{line}\n")));
    }
    groups
        .into_iter()
        .map(|(_, body)| {
            let mut chunk = prologue.clone();
            chunk.push_str(&body);
            chunk
        })
        .collect()
}

fn folder_class(path: &str) -> Option<&'static str> {
    match path.split('/').next() {
        Some("People") => Some("Person"),
        Some("Inventory") => Some("InventoryItem"),
        Some("Daily") => Some("DailyNote"),
        Some("Agents") => Some("AgentRecord"),
        Some("Ontology") => Some("OntologyDocument"),
        Some("Reviews") => Some("Review"),
        Some("Inbox") => Some("InboxItem"),
        _ => None,
    }
}

fn class_token(value: &str) -> Option<&str> {
    let t = value.trim();
    if !t.is_empty()
        && t.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && t.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
    {
        Some(t)
    } else {
        None
    }
}

fn filename_stem(path: &str) -> String {
    let name = path.rsplit('/').next().unwrap_or(path);
    let stem = name.rsplit_once('.').map(|(s, _)| s).unwrap_or(name);
    if stem.is_empty() {
        "none".to_string()
    } else {
        stem.to_string()
    }
}

fn parent_folder(path: &str) -> Option<String> {
    path.rsplit_once('/')
        .map(|(dir, _)| dir.to_string())
        .filter(|d| !d.is_empty())
}

fn filename_date(path: &str) -> Option<String> {
    let stem = filename_stem(path);
    if is_ymd(&stem) {
        Some(stem)
    } else {
        None
    }
}

fn is_ymd(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 10
        && b[4] == b'-'
        && b[7] == b'-'
        && b.iter()
            .enumerate()
            .all(|(i, c)| i == 4 || i == 7 || c.is_ascii_digit())
}

fn date_literal(value: &str) -> Option<Literal> {
    let v = value.trim();
    if is_ymd(v) {
        let dt = NamedNode::new(format!("{XSD}date")).ok()?;
        return Some(Literal::new_typed_literal(v, dt));
    }
    None
}

/// `created` is always `xsd:dateTime` so a range filter can compare it.
/// A date-only value becomes midnight UTC.
fn created_literal(value: &str) -> Option<Literal> {
    let v = value.trim();
    let text = if is_ymd(v) {
        format!("{v}T00:00:00Z")
    } else if looks_like_datetime(v) {
        v.replace(' ', "T")
    } else {
        return None;
    };
    let dt = NamedNode::new(format!("{XSD}dateTime")).ok()?;
    Some(Literal::new_typed_literal(text, dt))
}

fn looks_like_datetime(v: &str) -> bool {
    let b = v.as_bytes();
    b.len() >= 19 && is_ymd(&v[..10]) && (b[10] == b'T' || b[10] == b' ')
}

fn fm_scalar<'a>(fm: &'a BTreeMap<String, Fm>, key: &str) -> Option<&'a str> {
    match fm.get(key) {
        Some(Fm::Scalar(s)) => Some(s.as_str()),
        _ => None,
    }
}

fn unwrap_link(value: &str) -> String {
    let t = value.trim();
    t.strip_prefix("[[")
        .and_then(|s| s.strip_suffix("]]"))
        .unwrap_or(t)
        .trim()
        .to_string()
}

fn link_target_iri(target: &str) -> String {
    let t = target.trim();
    if t.contains("://") || t.starts_with("urn:") {
        return t.to_string();
    }
    if t.contains('/') || t.ends_with(".md") || t.ends_with(".markdown") {
        let path = if t.ends_with(".md") || t.ends_with(".markdown") {
            t.to_string()
        } else {
            format!("{t}.md")
        };
        return note_iri(&path);
    }
    format!("urn:vault:link:{}", encode_path(t))
}

fn split_frontmatter(src: &str) -> (BTreeMap<String, Fm>, &str) {
    let Some(rest) = src
        .strip_prefix("---\n")
        .or_else(|| src.strip_prefix("---\r\n"))
    else {
        return (BTreeMap::new(), src);
    };
    let (head, body) = if let Some(i) = rest.find("\n---\n") {
        (&rest[..i], &rest[i + 5..])
    } else if let Some(i) = rest.find("\n---\r\n") {
        (&rest[..i], &rest[i + 6..])
    } else {
        return (BTreeMap::new(), src);
    };
    (parse_fm(head), body.trim_start_matches(['\n', '\r']))
}

fn parse_fm(head: &str) -> BTreeMap<String, Fm> {
    let mut map = BTreeMap::new();
    let mut lines = head.lines().peekable();
    while let Some(line) = lines.next() {
        let Some((key, value)) = split_key(line) else {
            continue;
        };
        if value.is_empty() {
            let mut items = Vec::new();
            while let Some(next) = lines.peek() {
                let Some(item) = next.trim().strip_prefix("- ") else {
                    break;
                };
                items.push(unquote(item));
                lines.next();
            }
            map.insert(key, Fm::List(items));
        } else if let Some(inner) = value.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            map.insert(key, Fm::List(split_tag_scalar(inner)));
        } else {
            map.insert(key, Fm::Scalar(unquote(value)));
        }
    }
    map
}

fn split_key(line: &str) -> Option<(String, &str)> {
    let line = line.trim();
    if line.is_empty() || line.starts_with('#') {
        return None;
    }
    let (key, value) = line.split_once(':')?;
    if key.is_empty()
        || !key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return None;
    }
    Some((key.to_string(), value.trim()))
}

fn unquote(s: &str) -> String {
    let t = s.trim().trim_end_matches(',');
    let t = t.trim();
    if t.len() >= 2 {
        let b = t.as_bytes();
        if (b[0] == b'"' && b[t.len() - 1] == b'"') || (b[0] == b'\'' && b[t.len() - 1] == b'\'') {
            return t[1..t.len() - 1].to_string();
        }
    }
    t.to_string()
}

fn split_tag_scalar(s: &str) -> Vec<String> {
    s.split(',')
        .map(|p| unquote(p.trim()))
        .filter(|p| !p.is_empty())
        .collect()
}

fn strip_fences(body: &str) -> String {
    let mut out = String::new();
    let mut fenced = false;
    for line in body.lines() {
        if line.trim_start().starts_with("```") {
            fenced = !fenced;
            out.push('\n');
            continue;
        }
        if fenced {
            out.push('\n');
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

fn first_heading(body: &str) -> Option<String> {
    for line in body.lines() {
        let t = line.trim();
        if let Some(rest) = t.strip_prefix("# ") {
            let title = rest.trim();
            if !title.is_empty() {
                return Some(title.to_string());
            }
        }
    }
    None
}

fn scan_tags(body: &str) -> Vec<String> {
    let chars: Vec<char> = body.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '#' {
            let at_line = i == 0 || chars[i - 1] == '\n';
            let prev_ok = !at_line && (chars[i - 1].is_whitespace() || chars[i - 1] == '(');
            if prev_ok {
                let start = i + 1;
                let mut j = start;
                while j < chars.len()
                    && (chars[j].is_ascii_alphanumeric() || matches!(chars[j], '_' | '-' | '/'))
                {
                    j += 1;
                }
                if j > start {
                    out.push(chars[start..j].iter().collect());
                    i = j;
                    continue;
                }
            }
        }
        i += 1;
    }
    out
}

fn scan_wikilinks(body: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = body;
    while let Some(start) = rest.find("[[") {
        let after = &rest[start + 2..];
        let Some(end) = after.find("]]") else {
            break;
        };
        let inner = &after[..end];
        let target = inner.split('|').next().unwrap_or(inner);
        let target = target.split('#').next().unwrap_or(target).trim();
        if !target.is_empty() {
            out.push(target.to_string());
        }
        rest = &after[end + 2..];
    }
    out
}

/// Frontmatter keys with a meaning of their own; never mapped as ontology link relations.
const RESERVED_KEYS: &[&str] = &[
    "iri", "type", "status", "date", "created", "tags", "title", "about", "project", "aliases",
    "alias",
];

fn clean_value(v: &str) -> String {
    unquote(crate::resolve::strip_inline_comment(v.trim()))
        .trim()
        .to_string()
}

fn values_of(v: &Fm) -> (Vec<String>, bool) {
    match v {
        Fm::Scalar(s) => (vec![clean_value(s)], false),
        Fm::List(items) => (items.iter().map(|i| clean_value(i)).collect(), true),
    }
}

/// The wikilink target inside a property value (`"[[TowerX|T]]"` -> `TowerX`), or `None`.
fn wikilink_in(value: &str) -> Option<String> {
    let t = value.trim();
    let inner = t.strip_prefix("[[")?.strip_suffix("]]")?;
    let target = inner.split('|').next().unwrap_or(inner);
    let target = target.split('#').next().unwrap_or(target).trim();
    (!target.is_empty()).then(|| target.to_string())
}

fn step1a(b: &mut NoteQuads, path: &str, fm: &BTreeMap<String, Fm>) -> Result<(), String> {
    use crate::resolve::{expand_id, fm_link_quads, id_ref_quads, length_issue_quads};

    if let Some(v) = fm.get("aliases").or_else(|| fm.get("alias")) {
        for a in values_of(v).0 {
            if !a.is_empty() {
                b.lit(&format!("{VAULT_NS}alias"), Literal::new_simple_literal(a))?;
            }
        }
    }

    if let Some(v) = fm.get("iri") {
        let raw = values_of(v).0.into_iter().next().unwrap_or_default();
        if !raw.is_empty() {
            match expand_id(&raw) {
                Ok(iri) => b.iri(&format!("{VAULT_NS}stableId"), &iri)?,
                Err(e) => b.quads.extend(id_ref_quads(
                    path,
                    "iri",
                    None,
                    &raw,
                    Err(e.kind()),
                    false,
                    &b.graph,
                )?),
            }
        }
    }

    // Link keys and their `_id` / `_ids` partners.
    let mut link_keys: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut id_keys: BTreeMap<String, (Vec<String>, bool)> = BTreeMap::new();
    for (key, v) in fm {
        if let Some(base) = key.strip_suffix("_ids") {
            if !base.is_empty() {
                id_keys.insert(base.to_string(), (values_of(v).0, true));
            }
            continue;
        }
        if let Some(base) = key.strip_suffix("_id") {
            if !base.is_empty() {
                id_keys.insert(base.to_string(), (values_of(v).0, false));
            }
            continue;
        }
        if RESERVED_KEYS.contains(&key.as_str()) {
            continue;
        }
        let (vals, _) = values_of(v);
        let links: Vec<String> = vals.iter().filter_map(|x| wikilink_in(x)).collect();
        if !links.is_empty() {
            link_keys.insert(key.clone(), links);
        }
    }

    let mut keys: BTreeSet<String> = link_keys.keys().cloned().collect();
    keys.extend(id_keys.keys().cloned());
    for key in keys {
        let links = link_keys.get(&key).cloned().unwrap_or_default();
        for (i, target) in links.iter().enumerate() {
            let iri = link_target_iri(target);
            if NamedNode::new(&iri).is_err() {
                continue;
            }
            b.iri(&format!("{VAULT_NS}{key}"), &iri)?;
            b.quads
                .extend(fm_link_quads(path, &key, i, &iri, &b.graph)?);
        }
        let Some((ids, id_is_list)) = id_keys.get(&key) else {
            continue;
        };
        let ids: Vec<&String> = ids.iter().filter(|x| !x.is_empty()).collect();
        if !links.is_empty() && links.len() != ids.len() {
            let detail = format!(
                "{key} has {} link(s) but {key}_id{} has {} id(s)",
                links.len(),
                if *id_is_list { "s" } else { "" },
                ids.len()
            );
            b.quads
                .extend(length_issue_quads(path, &key, &detail, &b.graph)?);
        }
        for (i, raw) in ids.iter().enumerate() {
            let index = if *id_is_list || ids.len() > 1 {
                Some(i)
            } else {
                None
            };
            match expand_id(raw) {
                Ok(iri) => {
                    b.quads.extend(id_ref_quads(
                        path,
                        &key,
                        index,
                        raw,
                        Ok(&iri),
                        *id_is_list,
                        &b.graph,
                    )?);
                    if links.is_empty() {
                        // ID-only reference: the relation points straight at the entity.
                        b.iri(&format!("{VAULT_NS}{key}"), &iri)?;
                        b.iri(&format!("{VAULT_NS}linksTo"), &iri)?;
                    }
                }
                Err(e) => b.quads.extend(id_ref_quads(
                    path,
                    &key,
                    index,
                    raw,
                    Err(e.kind()),
                    *id_is_list,
                    &b.graph,
                )?),
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slug_and_paths() {
        assert_eq!(tag_slug(" #ESP32 ").as_deref(), Some("esp32"));
        assert_eq!(tag_slug("123"), None);
        assert_eq!(
            graph_source_kind("Notes/A.md"),
            Some(GraphSourceKind::Markdown)
        );
        assert_eq!(
            graph_source_kind("Ontology/core.ttl"),
            Some(GraphSourceKind::Turtle)
        );
        assert_eq!(graph_source_kind(".grok/x.md"), None);
        assert_eq!(graph_source_kind("Notes/.secret.md"), None);
        assert_eq!(graph_source_kind("Notes/A.txt"), None);
        assert_eq!(graph_source_kind("../x.md"), None);
        // Encrypted secrets are never indexed into the graph.
        assert_eq!(graph_source_kind("Secrets/zone-pawel/cameras/x.md"), None);
        assert_eq!(graph_source_kind("Secrets/zone-pawel/x.ttl"), None);
    }

    #[test]
    fn fences_hide_tags_and_turtle_groups_subjects() {
        let prose = strip_fences("see #kept\n```\n#hidden\n```\n");
        assert_eq!(scan_tags(&prose), vec!["kept".to_string()]);
        let chunks = turtle_subject_chunks(
            "@prefix ex: <http://example.org/> .\nex:a ex:p ex:b .\nex:c ex:p ex:d .\n",
        );
        assert_eq!(chunks.len(), 2);
        assert!(chunks[0].contains("@prefix"));
        assert!(chunks[0].contains("ex:a"));
        assert!(!chunks[0].contains("ex:c"));
        assert!(chunks[1].contains("ex:c"));
    }
}
