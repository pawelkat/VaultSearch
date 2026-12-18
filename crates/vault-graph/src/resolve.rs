//! Step 1a: stable ids (`iri:`, `<key>_id` / `<key>_ids`) and link resolution.
//!
//! Notes keep their path-based IRI (`urn:vault:note:<path>`). A note's own `iri:` is linked
//! to it with `vault:stableId`. Frontmatter ontology links become relations named by the key
//! (`host: "[[TowerX]]"` -> `vault:host`), with the wikilink target as written
//! (`urn:vault:note:<path>` or the unresolved `urn:vault:link:<name>`). The ids written next to
//! links are recorded as reified `urn:vault:idref:...` nodes, so pairing and list order survive
//! in RDF. Frontmatter link positions are reified `urn:vault:fmlink:...` nodes.
//!
//! [`resolve`] reads all of that back from the store and writes the derived triples into one
//! named graph, [`RESOLVED_GRAPH`], rebuilt from scratch on every call. Each `load_note` /
//! `load_file` stays independent of load order, and the result is reproducible after a snapshot
//! restore (the resolved graph is part of the snapshot and is rebuilt on restore).

use std::collections::{BTreeMap, BTreeSet};

use oxigraph::model::{GraphName, Literal, NamedNode, NamedOrBlankNode, Quad, Term};
use oxigraph::store::Store;

use crate::note::{encode_path, note_iri, VAULT_NS};

/// Named graph that holds the triples derived by link resolution.
pub const RESOLVED_GRAPH: &str = "urn:vault:graph/resolved";

/// Fixed CURIE prefix map (decided 2026-12-18).
pub const PREFIXES: &[(&str, &str)] = &[
    ("vid", "https://pawelkat.github.io/vault-ontology/id/"),
    ("vault", VAULT_NS),
    ("tag", "https://pawelkat.github.io/vault-ontology/tag/"),
];

const NOTE_PREFIX: &str = "urn:vault:note:";
const LINK_PREFIX: &str = "urn:vault:link:";
const IDREF_PREFIX: &str = "urn:vault:idref:";
const FMLINK_PREFIX: &str = "urn:vault:fmlink:";

/// Why an id could not be turned into an IRI. The names are the mismatch `kind`s.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdError {
    UnknownPrefix(String),
    Malformed(String),
}

impl IdError {
    pub fn kind(&self) -> &'static str {
        match self {
            IdError::UnknownPrefix(_) => "unknown-prefix",
            IdError::Malformed(_) => "malformed-id",
        }
    }
}

impl std::fmt::Display for IdError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IdError::UnknownPrefix(p) => write!(f, "unknown CURIE prefix {p:?}"),
            IdError::Malformed(m) => write!(f, "malformed id: {m}"),
        }
    }
}

fn iri_chars_ok(v: &str) -> bool {
    !v.chars().any(|c| {
        c.is_whitespace()
            || c.is_control()
            || matches!(c, '<' | '>' | '"' | '{' | '}' | '|' | '\\' | '^' | '`')
    })
}

/// Expand a CURIE (`vid:towerx`) or pass a full `https://`, `http://` or `urn:` IRI through.
///
/// A `prefix:local` value whose prefix is not in [`PREFIXES`] is an unknown prefix. A value
/// without a scheme, with an empty local part, or with whitespace or IRI-forbidden characters
/// is malformed.
pub fn expand_id(raw: &str) -> Result<String, IdError> {
    let v = raw.trim();
    if v.is_empty() {
        return Err(IdError::Malformed("empty".into()));
    }
    if !iri_chars_ok(v) {
        return Err(IdError::Malformed(format!(
            "{v:?} contains whitespace or IRI-forbidden characters"
        )));
    }
    for scheme in ["https://", "http://", "urn:"] {
        if let Some(rest) = v.strip_prefix(scheme) {
            if rest.is_empty() || rest.starts_with('/') && scheme != "urn:" {
                return Err(IdError::Malformed(format!("{v:?} has no path")));
            }
            return NamedNode::new(v)
                .map(|_| v.to_string())
                .map_err(|_| IdError::Malformed(format!("{v:?} is not a valid IRI")));
        }
    }
    let Some((prefix, local)) = v.split_once(':') else {
        return Err(IdError::Malformed(format!(
            "{v:?} is neither a CURIE (vid:, vault:, tag:) nor a full https://, http:// or urn: IRI"
        )));
    };
    let Some((_, ns)) = PREFIXES.iter().find(|(p, _)| *p == prefix) else {
        return Err(IdError::UnknownPrefix(prefix.to_string()));
    };
    if local.is_empty() || local.contains(':') {
        return Err(IdError::Malformed(format!("{v:?} has a bad local part")));
    }
    let iri = format!("{ns}{local}");
    NamedNode::new(&iri)
        .map(|_| iri)
        .map_err(|_| IdError::Malformed(format!("{v:?} is not a valid IRI")))
}

/// Strip an inline YAML comment (` # ...`) that is outside quotes.
pub fn strip_inline_comment(value: &str) -> &str {
    let mut quote: Option<char> = None;
    let mut prev_ws = true;
    for (i, c) in value.char_indices() {
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                }
            }
            None => {
                if (c == '"' || c == '\'') && prev_ws {
                    quote = Some(c);
                } else if c == '#' && prev_ws {
                    return value[..i].trim_end();
                }
            }
        }
        prev_ws = c.is_whitespace();
    }
    value.trim_end()
}

/// One problem found while reading ids or resolving links. Never fails a load.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, uniffi::Record)]
pub struct LinkMismatch {
    /// Vault-relative path of the note the problem is in.
    pub path: String,
    /// Frontmatter key (`host`, `projects`, `iri`), or `linksTo` for a body wikilink.
    pub key: String,
    /// `link-id-mismatch`, `list-length-mismatch`, `unknown-prefix`, `malformed-id`,
    /// `ambiguous-link` or `duplicate-iri`.
    pub kind: String,
    /// One-line explanation.
    pub detail: String,
}

/// Outcome of [`crate::VaultGraph::resolve_links`].
#[derive(Debug, Clone, Default, uniffi::Record)]
pub struct ResolveReport {
    /// Triples now in the resolved graph.
    pub triples: u64,
    /// Body and frontmatter wikilinks that resolved to a note.
    pub resolved_links: u64,
    /// Wikilinks that resolved to no note (left as written; an id beside them still applies).
    pub unresolved_links: u64,
    pub mismatches: Vec<LinkMismatch>,
    pub elapsed_ms: f64,
}

fn nn(iri: &str) -> Result<NamedNode, String> {
    NamedNode::new(iri).map_err(|e| format!("bad IRI {iri:?}: {e}"))
}

fn vp(name: &str) -> String {
    format!("{VAULT_NS}{name}")
}

fn decode_path(enc: &str) -> Option<String> {
    let bytes = enc.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Some(v) = enc
                .get(i + 1..i + 3)
                .and_then(|h| u8::from_str_radix(h, 16).ok())
            {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).ok()
}

pub(crate) fn note_path_of(note: &str) -> Option<String> {
    decode_path(note.strip_prefix(NOTE_PREFIX)?)
}

fn stem(path: &str) -> &str {
    let name = path.rsplit('/').next().unwrap_or(path);
    name.rsplit_once('.').map(|(s, _)| s).unwrap_or(name)
}

fn norm(s: &str) -> String {
    s.trim().to_lowercase()
}

fn idx_str(index: Option<usize>) -> String {
    index.map(|i| i.to_string()).unwrap_or_else(|| "-".into())
}

fn xsd(kind: &str) -> Result<NamedNode, String> {
    nn(&format!("http://www.w3.org/2001/XMLSchema#{kind}"))
}

/// Reified record of one `<key>_id` / `<key>_ids` entry, or of an invalid `iri:`.
/// `expanded` is the IRI, or the mismatch kind when the value was unusable.
#[allow(clippy::too_many_arguments)]
pub(crate) fn id_ref_quads(
    path: &str,
    key: &str,
    index: Option<usize>,
    raw: &str,
    expanded: Result<&str, &str>,
    list: bool,
    graph: &GraphName,
) -> Result<Vec<Quad>, String> {
    let subject = nn(&format!(
        "{IDREF_PREFIX}{}/{}/{}",
        encode_path(path),
        encode_path(key),
        idx_str(index)
    ))?;
    let mut out = vec![
        Quad::new(
            subject.clone(),
            nn(&vp("idRefSource"))?,
            nn(&note_iri(path))?,
            graph.clone(),
        ),
        Quad::new(
            subject.clone(),
            nn(&vp("idRefKey"))?,
            Literal::new_simple_literal(key),
            graph.clone(),
        ),
        Quad::new(
            subject.clone(),
            nn(&vp("idRefRaw"))?,
            Literal::new_simple_literal(raw),
            graph.clone(),
        ),
    ];
    if list {
        out.push(Quad::new(
            subject.clone(),
            nn(&vp("idRefList"))?,
            Literal::new_typed_literal("true", xsd("boolean")?),
            graph.clone(),
        ));
    }
    if let Some(i) = index {
        out.push(Quad::new(
            subject.clone(),
            nn(&vp("idRefIndex"))?,
            Literal::new_typed_literal(i.to_string(), xsd("integer")?),
            graph.clone(),
        ));
    }
    match expanded {
        Ok(iri) => out.push(Quad::new(
            subject,
            nn(&vp("idRefId"))?,
            nn(iri)?,
            graph.clone(),
        )),
        Err(kind) => out.push(Quad::new(
            subject,
            nn(&vp("idRefError"))?,
            Literal::new_simple_literal(kind),
            graph.clone(),
        )),
    }
    Ok(out)
}

/// A list-length problem recorded in the note's file graph.
pub(crate) fn length_issue_quads(
    path: &str,
    key: &str,
    detail: &str,
    graph: &GraphName,
) -> Result<Vec<Quad>, String> {
    let subject = nn(&format!(
        "{IDREF_PREFIX}{}/{}/len",
        encode_path(path),
        encode_path(key)
    ))?;
    Ok(vec![
        Quad::new(
            subject.clone(),
            nn(&vp("idRefSource"))?,
            nn(&note_iri(path))?,
            graph.clone(),
        ),
        Quad::new(
            subject.clone(),
            nn(&vp("idRefKey"))?,
            Literal::new_simple_literal(key),
            graph.clone(),
        ),
        Quad::new(
            subject,
            nn(&vp("idRefLengthIssue"))?,
            Literal::new_simple_literal(detail),
            graph.clone(),
        ),
    ])
}

/// One frontmatter wikilink position: `<note> vault:<key> <target>` plus this record for order.
pub(crate) fn fm_link_quads(
    path: &str,
    key: &str,
    index: usize,
    target: &str,
    graph: &GraphName,
) -> Result<Vec<Quad>, String> {
    let subject = nn(&format!(
        "{FMLINK_PREFIX}{}/{}/{index}",
        encode_path(path),
        encode_path(key)
    ))?;
    Ok(vec![
        Quad::new(
            subject.clone(),
            nn(&vp("fmLinkSource"))?,
            nn(&note_iri(path))?,
            graph.clone(),
        ),
        Quad::new(
            subject.clone(),
            nn(&vp("fmLinkKey"))?,
            Literal::new_simple_literal(key),
            graph.clone(),
        ),
        Quad::new(
            subject.clone(),
            nn(&vp("fmLinkIndex"))?,
            Literal::new_typed_literal(index.to_string(), xsd("integer")?),
            graph.clone(),
        ),
        Quad::new(
            subject,
            nn(&vp("fmLinkTarget"))?,
            nn(target)?,
            graph.clone(),
        ),
    ])
}

fn term_iri(t: &Term) -> Option<String> {
    match t {
        Term::NamedNode(n) => Some(n.as_str().to_owned()),
        _ => None,
    }
}

fn lit(t: &Term) -> Option<String> {
    match t {
        Term::Literal(l) => Some(l.value().to_owned()),
        _ => None,
    }
}

#[derive(Default)]
struct NoteInfo {
    path: String,
    stable: BTreeSet<String>,
}

#[derive(Default)]
struct IdRef {
    source: String,
    key: String,
    index: Option<i64>,
    id: Option<String>,
    raw: String,
    error: Option<String>,
    length_issue: Option<String>,
}

#[derive(Default)]
struct FmLink {
    source: String,
    key: String,
    index: i64,
    target: String,
}

enum LinkRes {
    Notes(Vec<String>),
    Ambiguous(Vec<String>),
    None,
}

/// Rebuild the resolved graph from the asserted file graphs.
pub(crate) fn resolve(store: &Store) -> Result<ResolveReport, String> {
    let t0 = std::time::Instant::now();
    let resolved = nn(RESOLVED_GRAPH)?;
    let rg = GraphName::NamedNode(resolved.clone());

    let mut quads: Vec<(String, String, Term)> = Vec::new();
    for q in store.iter() {
        let q = q.map_err(|e| e.to_string())?;
        if let GraphName::NamedNode(g) = &q.graph_name {
            if g.as_str() == RESOLVED_GRAPH || g.as_str() == crate::tags::SUGGESTED_GRAPH {
                continue;
            }
        }
        let NamedOrBlankNode::NamedNode(s) = q.subject else {
            continue;
        };
        quads.push((
            s.as_str().to_owned(),
            q.predicate.as_str().to_owned(),
            q.object,
        ));
    }

    let mut notes: BTreeMap<String, NoteInfo> = BTreeMap::new();
    let mut by_path: BTreeMap<String, String> = BTreeMap::new();
    for (s, p, o) in &quads {
        if p == &vp("path") && s.starts_with(NOTE_PREFIX) {
            if let Some(path) = lit(o) {
                notes.entry(s.clone()).or_default().path = path.clone();
                by_path.insert(path, s.clone());
            }
        }
    }
    let mut names: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut body_links: BTreeSet<(String, String)> = BTreeSet::new();
    let mut refs: BTreeMap<String, IdRef> = BTreeMap::new();
    let mut fm: BTreeMap<String, FmLink> = BTreeMap::new();
    let mut vault_note: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

    for (s, p, o) in &quads {
        if s.starts_with(NOTE_PREFIX) {
            if p == &vp("stableId") {
                if let Some(id) = term_iri(o) {
                    notes.entry(s.clone()).or_default().stable.insert(id);
                }
            } else if p == &vp("title") || p == &vp("alias") {
                if let Some(t) = lit(o) {
                    names.entry(norm(&t)).or_default().insert(s.clone());
                }
            } else if p == &vp("linksTo") {
                if let Some(t) = term_iri(o) {
                    body_links.insert((s.clone(), t));
                }
            }
        } else if s.starts_with(IDREF_PREFIX) {
            let r = refs.entry(s.clone()).or_default();
            if p == &vp("idRefSource") {
                r.source = term_iri(o).unwrap_or_default();
            } else if p == &vp("idRefKey") {
                r.key = lit(o).unwrap_or_default();
            } else if p == &vp("idRefRaw") {
                r.raw = lit(o).unwrap_or_default();
            } else if p == &vp("idRefIndex") {
                r.index = lit(o).and_then(|v| v.parse().ok());
            } else if p == &vp("idRefId") {
                r.id = term_iri(o);
            } else if p == &vp("idRefError") {
                r.error = lit(o);
            } else if p == &vp("idRefLengthIssue") {
                r.length_issue = lit(o);
            }
        } else if s.starts_with(FMLINK_PREFIX) {
            let f = fm.entry(s.clone()).or_default();
            if p == &vp("fmLinkSource") {
                f.source = term_iri(o).unwrap_or_default();
            } else if p == &vp("fmLinkKey") {
                f.key = lit(o).unwrap_or_default();
            } else if p == &vp("fmLinkIndex") {
                f.index = lit(o).and_then(|v| v.parse().ok()).unwrap_or(0);
            } else if p == &vp("fmLinkTarget") {
                f.target = term_iri(o).unwrap_or_default();
            }
        }
        if p == &vp("vaultNote") {
            if let Some(path) = lit(o) {
                vault_note
                    .entry(s.clone())
                    .or_default()
                    .insert(path.trim().to_string());
            }
        }
    }

    for (note, info) in &notes {
        names
            .entry(norm(stem(&info.path)))
            .or_default()
            .insert(note.clone());
    }
    // Instances naming a note by path (`vault:vaultNote "path"`) are stable ids of that note too.
    let mut path_entities: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (entity, paths) in &vault_note {
        for p in paths {
            path_entities
                .entry(p.clone())
                .or_default()
                .insert(entity.clone());
        }
    }
    let stable_of = |note: &str| -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        if let Some(info) = notes.get(note) {
            out.extend(info.stable.iter().cloned());
            if let Some(es) = path_entities.get(&info.path) {
                out.extend(es.iter().cloned());
            }
        }
        out
    };
    let path_of = |note: &str| -> String {
        notes
            .get(note)
            .map(|n| n.path.clone())
            .filter(|p| !p.is_empty())
            .or_else(|| note_path_of(note))
            .unwrap_or_else(|| note.to_string())
    };
    let join_paths =
        |ns: &[String]| -> String { ns.iter().map(|x| path_of(x)).collect::<Vec<_>>().join(", ") };

    let resolve_target = |target: &str| -> LinkRes {
        let pick = |set: Option<&BTreeSet<String>>| -> LinkRes {
            match set {
                Some(s) if s.len() == 1 => LinkRes::Notes(s.iter().cloned().collect()),
                Some(s) if s.len() > 1 => LinkRes::Ambiguous(s.iter().cloned().collect()),
                _ => LinkRes::None,
            }
        };
        if let Some(path) = note_path_of(target) {
            if let Some(n) = by_path.get(&path) {
                return LinkRes::Notes(vec![n.clone()]);
            }
            // Moved: same file name elsewhere, only if unique.
            return pick(names.get(&norm(stem(&path))));
        }
        if let Some(enc) = target.strip_prefix(LINK_PREFIX) {
            let name = decode_path(enc).unwrap_or_else(|| enc.to_string());
            if name.contains('/') {
                let cand = if name.ends_with(".md") || name.ends_with(".markdown") {
                    name.clone()
                } else {
                    format!("{name}.md")
                };
                if let Some(n) = by_path.get(&cand) {
                    return LinkRes::Notes(vec![n.clone()]);
                }
            }
            return pick(names.get(&norm(stem(&name))));
        }
        LinkRes::None
    };

    let mut mismatches: Vec<LinkMismatch> = Vec::new();
    let mut out: BTreeSet<(String, String, String)> = BTreeSet::new();
    let mut resolved_links = 0u64;
    let mut unresolved_links = 0u64;
    let links_to = vp("linksTo");
    let resolves_to = vp("resolvesTo");

    for r in refs.values() {
        if let Some(kind) = &r.error {
            mismatches.push(LinkMismatch {
                path: path_of(&r.source),
                key: r.key.clone(),
                kind: kind.clone(),
                detail: format!("{:?} is not a usable id", r.raw),
            });
        }
        if let Some(detail) = &r.length_issue {
            mismatches.push(LinkMismatch {
                path: path_of(&r.source),
                key: r.key.clone(),
                kind: "list-length-mismatch".into(),
                detail: detail.clone(),
            });
        }
    }

    let mut by_stable: BTreeMap<&String, BTreeSet<&String>> = BTreeMap::new();
    for (note, info) in &notes {
        for id in &info.stable {
            by_stable.entry(id).or_default().insert(note);
        }
    }
    for (id, ns) in &by_stable {
        if ns.len() > 1 {
            let list = ns.iter().map(|n| path_of(n)).collect::<Vec<_>>().join(", ");
            for n in ns {
                mismatches.push(LinkMismatch {
                    path: path_of(n),
                    key: "iri".into(),
                    kind: "duplicate-iri".into(),
                    detail: format!("{id} is the iri: of {} notes: {list}", ns.len()),
                });
            }
        }
    }

    // Body wikilinks (frontmatter links are recorded separately and also appear as linksTo
    // only after resolution, see below).
    let fm_targets: BTreeSet<(String, String)> = fm
        .values()
        .map(|f| (f.source.clone(), f.target.clone()))
        .collect();
    for (note, target) in &body_links {
        if fm_targets.contains(&(note.clone(), target.clone())) {
            continue;
        }
        if !(target.starts_with(NOTE_PREFIX) || target.starts_with(LINK_PREFIX)) {
            continue;
        }
        match resolve_target(target) {
            LinkRes::Notes(ns) => {
                resolved_links += 1;
                for n in ns {
                    if &n != target {
                        out.insert((note.clone(), links_to.clone(), n.clone()));
                    }
                    out.insert((target.clone(), resolves_to.clone(), n.clone()));
                    for id in stable_of(&n) {
                        out.insert((note.clone(), links_to.clone(), id.clone()));
                        out.insert((target.clone(), resolves_to.clone(), id));
                    }
                }
            }
            LinkRes::Ambiguous(ns) => {
                unresolved_links += 1;
                mismatches.push(LinkMismatch {
                    path: path_of(note),
                    key: "linksTo".into(),
                    kind: "ambiguous-link".into(),
                    detail: format!("{target} matches several notes: {}", join_paths(&ns)),
                });
            }
            LinkRes::None => unresolved_links += 1,
        }
    }

    // Frontmatter relations, paired by (note, key, index).
    type Slot = (Option<String>, Option<String>); // (link target, id)
    let mut groups: BTreeMap<(String, String), BTreeMap<i64, Slot>> = BTreeMap::new();
    for f in fm.values() {
        groups
            .entry((f.source.clone(), f.key.clone()))
            .or_default()
            .entry(f.index)
            .or_default()
            .0 = Some(f.target.clone());
    }
    for r in refs.values() {
        if r.key == "iri" || r.length_issue.is_some() {
            continue;
        }
        let slot = groups
            .entry((r.source.clone(), r.key.clone()))
            .or_default()
            .entry(r.index.unwrap_or(0))
            .or_default();
        if let Some(id) = &r.id {
            slot.1 = Some(id.clone());
        } else if r.error.is_some() {
            // keep the slot so a broken id does not look like a missing one
            slot.1.get_or_insert_with(String::new);
        }
    }

    for ((note, key), slots) in &groups {
        let pred = vp(key);
        for (target, id) in slots.values() {
            let id = id.as_deref().filter(|s| !s.is_empty());
            let mut derived: BTreeSet<String> = BTreeSet::new();
            if let Some(target) = target {
                let mut link_notes = Vec::new();
                let mut link_stable = BTreeSet::new();
                match resolve_target(target) {
                    LinkRes::Notes(ns) => {
                        resolved_links += 1;
                        for n in &ns {
                            link_stable.extend(stable_of(n));
                        }
                        link_notes = ns;
                    }
                    LinkRes::Ambiguous(ns) => {
                        unresolved_links += 1;
                        mismatches.push(LinkMismatch {
                            path: path_of(note),
                            key: key.clone(),
                            kind: "ambiguous-link".into(),
                            detail: format!("{target} matches several notes: {}", join_paths(&ns)),
                        });
                    }
                    LinkRes::None => unresolved_links += 1,
                }
                if let Some(id) = id {
                    if !link_notes.is_empty()
                        && !link_stable.is_empty()
                        && !link_stable.contains(id)
                    {
                        mismatches.push(LinkMismatch {
                            path: path_of(note),
                            key: key.clone(),
                            kind: "link-id-mismatch".into(),
                            detail: format!(
                                "{target} resolves to {} ({}), but the id says {id}",
                                join_paths(&link_notes),
                                link_stable.iter().cloned().collect::<Vec<_>>().join(", ")
                            ),
                        });
                    }
                }
                derived.extend(link_notes);
                derived.extend(link_stable);
                // An external IRI written as the link itself stays as written.
            }
            if let Some(id) = id {
                derived.insert(id.to_string());
            }
            for t in derived {
                if t.starts_with(LINK_PREFIX) || Some(t.as_str()) == target.as_deref() {
                    continue;
                }
                out.insert((note.clone(), pred.clone(), t.clone()));
                out.insert((note.clone(), links_to.clone(), t));
            }
        }
    }

    store
        .remove_named_graph(&resolved)
        .map_err(|e| e.to_string())?;
    let built_len = out.len() as u64;
    let mut built = Vec::with_capacity(out.len());
    for (s, p, o) in out {
        let (Ok(s), Ok(p), Ok(o)) = (NamedNode::new(&s), NamedNode::new(&p), NamedNode::new(&o))
        else {
            continue;
        };
        built.push(Quad::new(s, p, o, rg.clone()));
    }
    if !built.is_empty() {
        store
            .insert_named_graph(&resolved)
            .map_err(|e| e.to_string())?;
        store.extend(built).map_err(|e| e.to_string())?;
    }
    mismatches.sort();
    mismatches.dedup();
    Ok(ResolveReport {
        triples: built_len,
        resolved_links,
        unresolved_links,
        mismatches,
        elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn curies_expand_and_full_iris_pass_through() {
        assert_eq!(
            expand_id("vid:towerx").unwrap(),
            "https://pawelkat.github.io/vault-ontology/id/towerx"
        );
        assert_eq!(
            expand_id("vault:Device").unwrap(),
            "https://pawelkat.github.io/vault-ontology/ns#Device"
        );
        assert_eq!(
            expand_id("tag:nitro5").unwrap(),
            "https://pawelkat.github.io/vault-ontology/tag/nitro5"
        );
        for full in [
            "https://example.org/x",
            "http://example.org/x",
            "urn:example:x",
        ] {
            assert_eq!(expand_id(full).unwrap(), full);
        }
        assert_eq!(
            expand_id("zorg:thing"),
            Err(IdError::UnknownPrefix("zorg".into()))
        );
        assert!(matches!(expand_id("towerx"), Err(IdError::Malformed(_))));
        assert!(matches!(expand_id("vid:"), Err(IdError::Malformed(_))));
        assert!(matches!(expand_id("https://"), Err(IdError::Malformed(_))));
        assert!(matches!(
            expand_id("vid:a b"),
            Err(IdError::Malformed(_)) | Err(IdError::UnknownPrefix(_))
        ));
    }

    #[test]
    fn inline_comments() {
        assert_eq!(
            strip_inline_comment("https://x/id/a   # this note's own id"),
            "https://x/id/a"
        );
        assert_eq!(strip_inline_comment("\"vid:a #b\""), "\"vid:a #b\"");
        assert_eq!(strip_inline_comment("vid:a#b"), "vid:a#b");
    }
}
