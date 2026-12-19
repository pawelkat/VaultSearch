//! Compact schema card generated from the ontology Turtle loaded in the graph.
//!
//! One line per class, in the format of the VaultGraph plan:
//!
//! ~~~text
//! Device < Thing : name str, model str, runsOn Host, ip str
//! Host < Device : os str, tailnet str
//! Note < Doc : tag* Tag, about Thing, created date
//! Tag ~ broader Tag
//! ~~~
//!
//! * Class < Parent, Parent2 lists the named rdfs:subClassOf parents.
//! * Properties are those declared with the class in rdfs:domain (a plain class
//!   or a member of an owl:unionOf domain). A trailing * marks a property that is
//!   not owl:FunctionalProperty.
//! * Datatype ranges are short: str, int, num, bool, date, datetime, iri,
//!   duration. Object ranges are class names, A|B for an owl:unionOf range.
//! * = A, B lists the owl:NamedIndividual values of an enumeration class.
//! * vault: names are bare; other namespaces keep a prefix (zorg:, saref:).
//!
//! Lines for the note vocabulary of the built-in card (Doc, Note, Person, Tag)
//! are appended when the ontology declares no class of that name, so the
//! frontmatter fields (tag* Tag, about, linksTo, inFolder, ...) stay on the card.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use oxigraph::model::{GraphNameRef, NamedOrBlankNode, Term};
use oxigraph::store::Store;

use crate::note::VAULT_NS;
use crate::querylang::note_schema_card;

const RDF: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#";
const RDFS: &str = "http://www.w3.org/2000/01/rdf-schema#";
const OWL: &str = "http://www.w3.org/2002/07/owl#";
const XSD: &str = "http://www.w3.org/2001/XMLSchema#";
const ZORG_NS: &str = "https://pawelkat.github.io/vault-ontology/zorg#";
const SAREF_NS: &str = "https://saref.etsi.org/core/";

/// Note classes from the built-in card, kept when the ontology has no such class.
const NOTE_CLASSES: &[&str] = &["Doc", "Note", "Person", "Tag"];

/// A node key: a named IRI, or a blank node written as "_:" plus its label.
type Node = String;

#[derive(Default)]
struct Raw {
    classes: BTreeSet<Node>,
    parents: BTreeMap<Node, BTreeSet<Node>>,
    object_props: BTreeSet<Node>,
    datatype_props: BTreeSet<Node>,
    functional: BTreeSet<Node>,
    domains: BTreeMap<Node, BTreeSet<Node>>,
    ranges: BTreeMap<Node, BTreeSet<Node>>,
    union_of: BTreeMap<Node, Node>,
    first: HashMap<Node, Node>,
    rest: HashMap<Node, Node>,
    individuals: BTreeMap<Node, BTreeSet<Node>>,
    types: BTreeMap<Node, BTreeSet<Node>>,
}

/// One property on a class line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CardProperty {
    pub name: String,
    /// Short datatype (str, date, ...) or target class name(s) (Host, Device|Project).
    pub value: String,
    /// False when the property is owl:FunctionalProperty.
    pub multi: bool,
    pub object: bool,
}

/// One class line of the card.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CardClass {
    pub name: String,
    pub iri: String,
    pub parents: Vec<String>,
    pub props: Vec<CardProperty>,
    /// Named individuals of an enumeration class.
    pub individuals: Vec<String>,
    /// True for a line taken from the built-in note card.
    pub builtin: bool,
}

impl CardClass {
    pub fn line(&self) -> String {
        let mut s = self.name.clone();
        if !self.parents.is_empty() {
            s.push_str(" < ");
            s.push_str(&self.parents.join(", "));
        }
        let mut parts: Vec<String> = self
            .props
            .iter()
            .map(|p| {
                let star = if p.multi { "*" } else { "" };
                if p.value.is_empty() {
                    format!("{}{star}", p.name)
                } else {
                    format!("{}{star} {}", p.name, p.value)
                }
            })
            .collect();
        if !self.individuals.is_empty() {
            parts.push(format!("= {}", self.individuals.join(", ")));
        }
        if !parts.is_empty() {
            s.push_str(" : ");
            s.push_str(&parts.join(", "));
        }
        s
    }

    fn mentions(&self, needle: &str) -> bool {
        let hit = |s: &str| s.to_lowercase().contains(needle);
        hit(&self.name)
            || self.parents.iter().any(|p| hit(p))
            || self.individuals.iter().any(|i| hit(i))
            || self.props.iter().any(|p| hit(&p.name) || hit(&p.value))
    }
}

/// The generated card: structured classes plus where it came from.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchemaCard {
    pub classes: Vec<CardClass>,
    /// "ontology" when built from loaded ontology Turtle, "builtin" when no
    /// ontology class was loaded and the fixed note card is used.
    pub source: &'static str,
    /// Distinct properties shown on the class lines.
    pub property_count: usize,
    /// "Tag ~ broader Tag" style lines kept from the built-in card.
    pub extra_lines: Vec<String>,
}

impl SchemaCard {
    pub fn text(&self) -> String {
        let mut out = String::new();
        for c in &self.classes {
            out.push_str(&c.line());
            out.push('\n');
        }
        for l in &self.extra_lines {
            out.push_str(l);
            out.push('\n');
        }
        out
    }

    /// Classes whose name, parents, properties or individuals contain needle
    /// (case-insensitive), plus their parents.
    pub fn filtered_query(&self, needle: &str) -> SchemaCard {
        let n = needle.trim().to_lowercase();
        if n.is_empty() {
            return self.clone();
        }
        let names: Vec<String> = self
            .classes
            .iter()
            .filter(|c| c.mentions(&n))
            .map(|c| c.name.clone())
            .collect();
        let mut out = self.filtered_classes(&names);
        out.extra_lines = self
            .extra_lines
            .iter()
            .filter(|l| l.to_lowercase().contains(&n))
            .cloned()
            .collect();
        out
    }

    /// The named classes (case-insensitive; "zorg:X" or bare "X") plus their
    /// parents. Unknown names are ignored.
    pub fn filtered_classes(&self, names: &[String]) -> SchemaCard {
        let wanted: Vec<String> = names
            .iter()
            .map(|n| n.trim().to_lowercase())
            .filter(|n| !n.is_empty())
            .collect();
        let matches = |c: &CardClass| {
            let full = c.name.to_lowercase();
            let bare = full.rsplit(':').next().unwrap_or(&full).to_string();
            wanted.iter().any(|w| *w == full || *w == bare)
        };
        let mut keep: BTreeSet<String> = self
            .classes
            .iter()
            .filter(|c| matches(c))
            .map(|c| c.name.clone())
            .collect();
        let mut frontier: Vec<String> = keep.iter().cloned().collect();
        while let Some(name) = frontier.pop() {
            if let Some(c) = self.classes.iter().find(|c| c.name == name) {
                for p in &c.parents {
                    if keep.insert(p.clone()) {
                        frontier.push(p.clone());
                    }
                }
            }
        }
        let classes: Vec<CardClass> = self
            .classes
            .iter()
            .filter(|c| keep.contains(&c.name))
            .cloned()
            .collect();
        let property_count = count_props(&classes);
        SchemaCard {
            classes,
            source: self.source,
            property_count,
            extra_lines: Vec::new(),
        }
    }
}

fn count_props(classes: &[CardClass]) -> usize {
    classes
        .iter()
        .flat_map(|c| c.props.iter().map(|p| p.name.clone()))
        .collect::<BTreeSet<_>>()
        .len()
}

fn node_of(n: &NamedOrBlankNode) -> Node {
    match n {
        NamedOrBlankNode::NamedNode(n) => n.as_str().to_owned(),
        NamedOrBlankNode::BlankNode(b) => format!("_:{}", b.as_str()),
    }
}

fn term_node(t: &Term) -> Option<Node> {
    match t {
        Term::NamedNode(n) => Some(n.as_str().to_owned()),
        Term::BlankNode(b) => Some(format!("_:{}", b.as_str())),
        _ => None,
    }
}

fn is_blank(n: &str) -> bool {
    n.starts_with("_:")
}

fn local(iri: &str) -> &str {
    let cut = iri.rfind(['#', '/']).map(|i| i + 1).unwrap_or(0);
    &iri[cut..]
}

fn collect(store: &Store) -> Result<Raw, String> {
    let mut raw = Raw::default();
    let mut graphs = Vec::new();
    for g in store.named_graphs() {
        let g = g.map_err(|e| e.to_string())?;
        let NamedOrBlankNode::NamedNode(n) = &g else {
            continue;
        };
        // Only Turtle sources: urn:vault:file:<path>.ttl. Notes, the resolved
        // links graph and the suggestion graph do not define the schema.
        let Some(path) = crate::file_path_of(n.as_str()) else {
            continue;
        };
        if path.to_ascii_lowercase().ends_with(".ttl") {
            graphs.push(n.clone());
        }
    }
    let ty = format!("{RDF}type");
    for g in &graphs {
        for q in
            store.quads_for_pattern(None, None, None, Some(GraphNameRef::NamedNode(g.as_ref())))
        {
            let q = q.map_err(|e| e.to_string())?;
            let s = node_of(&q.subject);
            let p = q.predicate.as_str();
            let o = term_node(&q.object);
            if p == ty {
                let Some(o) = o else { continue };
                raw.types.entry(s.clone()).or_default().insert(o.clone());
                if o == format!("{OWL}Class") || o == format!("{RDFS}Class") {
                    if !is_blank(&s) {
                        raw.classes.insert(s.clone());
                    }
                } else if o == format!("{OWL}ObjectProperty") {
                    raw.object_props.insert(s.clone());
                } else if o == format!("{OWL}DatatypeProperty") {
                    raw.datatype_props.insert(s.clone());
                }
                if o == format!("{OWL}FunctionalProperty") {
                    raw.functional.insert(s.clone());
                }
            } else if p == format!("{RDFS}subClassOf") {
                if let Some(o) = o {
                    if !is_blank(&o) && !is_blank(&s) {
                        raw.parents.entry(s).or_default().insert(o);
                    }
                }
            } else if p == format!("{RDFS}domain") {
                if let Some(o) = o {
                    raw.domains.entry(s).or_default().insert(o);
                }
            } else if p == format!("{RDFS}range") {
                if let Some(o) = o {
                    raw.ranges.entry(s).or_default().insert(o);
                }
            } else if p == format!("{OWL}unionOf") {
                if let Some(o) = o {
                    raw.union_of.insert(s, o);
                }
            } else if p == format!("{RDF}first") {
                if let Some(o) = o {
                    raw.first.insert(s, o);
                }
            } else if p == format!("{RDF}rest") {
                if let Some(o) = o {
                    raw.rest.insert(s, o);
                }
            }
        }
    }
    let named_ind = format!("{OWL}NamedIndividual");
    let individuals: Vec<Node> = raw
        .types
        .iter()
        .filter(|(_, t)| t.contains(&named_ind))
        .map(|(s, _)| s.clone())
        .collect();
    for ind in individuals {
        if is_blank(&ind) {
            continue;
        }
        for t in raw.types.get(&ind).cloned().unwrap_or_default() {
            if t == named_ind || t.starts_with(OWL) || t.starts_with(RDFS) || t.contains("skos") {
                continue;
            }
            raw.individuals.entry(t).or_default().insert(ind.clone());
        }
    }
    Ok(raw)
}

fn list_members(raw: &Raw, head: &Node) -> Vec<Node> {
    let mut out = Vec::new();
    let mut cur = head.clone();
    let nil = format!("{RDF}nil");
    for _ in 0..256 {
        if cur == nil {
            break;
        }
        if let Some(f) = raw.first.get(&cur) {
            out.push(f.clone());
        }
        match raw.rest.get(&cur) {
            Some(r) => cur = r.clone(),
            None => break,
        }
    }
    out
}

/// Classes a domain or range node stands for: itself, or the members of a union.
fn expand(raw: &Raw, node: &Node) -> Vec<Node> {
    if is_blank(node) {
        if let Some(head) = raw.union_of.get(node) {
            return list_members(raw, head)
                .iter()
                .flat_map(|m| expand(raw, m))
                .collect();
        }
        return Vec::new();
    }
    vec![node.clone()]
}

struct Names {
    map: HashMap<Node, String>,
}

impl Names {
    fn build(iris: &BTreeSet<Node>) -> Names {
        let mut map = HashMap::new();
        for iri in iris {
            let l = local(iri);
            let prefix = if iri.starts_with(VAULT_NS) {
                Some("vault")
            } else if iri.starts_with(ZORG_NS) {
                Some("zorg")
            } else if iri.starts_with(SAREF_NS) {
                Some("saref")
            } else if iri.starts_with(OWL) {
                Some("owl")
            } else if iri.starts_with(XSD) {
                Some("xsd")
            } else {
                None
            };
            let name = match prefix {
                Some("vault") => l.to_string(),
                Some(p) => format!("{p}:{l}"),
                None => l.to_string(),
            };
            map.insert(iri.clone(), name);
        }
        Names { map }
    }

    fn get(&self, iri: &str) -> String {
        self.map
            .get(iri)
            .cloned()
            .unwrap_or_else(|| local(iri).to_string())
    }
}

fn datatype_short(iri: &str) -> String {
    if let Some(x) = iri.strip_prefix(XSD) {
        return match x {
            "string" | "normalizedString" | "token" => "str".into(),
            "anyURI" => "iri".into(),
            "boolean" => "bool".into(),
            "date" => "date".into(),
            "dateTime" | "dateTimeStamp" => "datetime".into(),
            "integer" | "int" | "long" | "positiveInteger" | "nonNegativeInteger" | "short"
            | "unsignedInt" | "unsignedLong" => "int".into(),
            "decimal" | "float" | "double" => "num".into(),
            other => other.to_string(),
        };
    }
    if iri == format!("{RDF}langString") || iri == format!("{RDFS}Literal") {
        return "str".into();
    }
    local(iri).to_string()
}

fn range_text(raw: &Raw, names: &Names, prop: &Node, object: bool) -> String {
    let Some(ranges) = raw.ranges.get(prop) else {
        return String::new();
    };
    let mut parts: Vec<String> = Vec::new();
    for r in ranges {
        for m in expand(raw, r) {
            let t = if !object || m.starts_with(XSD) {
                datatype_short(&m)
            } else {
                names.get(&m)
            };
            if !parts.contains(&t) {
                parts.push(t);
            }
        }
    }
    parts.join("|")
}

/// Built-in card lines: (class name, line, is a "~" line).
fn parse_builtin() -> Vec<(String, String, bool)> {
    note_schema_card()
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(|l| {
            let is_tag = l.contains(" ~ ");
            let name = l.split_whitespace().next().unwrap_or("").to_string();
            (name, l.to_string(), is_tag)
        })
        .collect()
}

fn fill_builtin(c: &mut CardClass, line: &str) {
    let (head, props_s) = line.split_once(" : ").unwrap_or((line, ""));
    if let Some((_, p)) = head.split_once(" < ") {
        c.parents = p
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
    }
    for part in props_s.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let mut it = part.splitn(2, ' ');
        let mut name = it.next().unwrap_or("").to_string();
        let value = it.next().unwrap_or("").trim().to_string();
        let multi = name.ends_with('*');
        if multi {
            name.pop();
        }
        let object = value.chars().next().is_some_and(|ch| ch.is_uppercase());
        c.props.push(CardProperty {
            name,
            value,
            multi,
            object,
        });
    }
}

fn builtin_class(name: String, line: &str) -> CardClass {
    let mut c = CardClass {
        name,
        iri: String::new(),
        parents: Vec::new(),
        props: Vec::new(),
        individuals: Vec::new(),
        builtin: true,
    };
    fill_builtin(&mut c, line);
    c
}

/// The fixed note card as a SchemaCard (used when no ontology class is loaded).
pub fn builtin() -> SchemaCard {
    let mut classes = Vec::new();
    let mut extra_lines = Vec::new();
    for (name, line, is_tag) in parse_builtin() {
        if is_tag {
            extra_lines.push(line);
            continue;
        }
        classes.push(builtin_class(name, &line));
    }
    let property_count = count_props(&classes);
    SchemaCard {
        classes,
        source: "builtin",
        property_count,
        extra_lines,
    }
}

/// Build the card from the Turtle files loaded in store.
pub fn build(store: &Store) -> Result<SchemaCard, String> {
    let raw = collect(store)?;
    if raw.classes.is_empty() {
        return Ok(builtin());
    }
    // Named parents that are not declared themselves (e.g. saref:DeviceKind) get a line too.
    let mut class_iris = raw.classes.clone();
    for ps in raw.parents.values() {
        class_iris.extend(ps.iter().cloned());
    }
    let mut named: BTreeSet<Node> = class_iris.clone();
    named.extend(raw.object_props.iter().cloned());
    named.extend(raw.datatype_props.iter().cloned());
    for set in raw.individuals.values() {
        named.extend(set.iter().cloned());
    }
    for set in raw.ranges.values() {
        for r in set {
            named.extend(expand(&raw, r));
        }
    }
    let names = Names::build(&named);

    let mut all_props: Vec<(Node, bool)> = raw
        .object_props
        .iter()
        .map(|p| (p.clone(), true))
        .chain(
            raw.datatype_props
                .iter()
                .filter(|p| !raw.object_props.contains(*p))
                .map(|p| (p.clone(), false)),
        )
        .collect();
    all_props.sort();
    let mut props_of: BTreeMap<Node, Vec<CardProperty>> = BTreeMap::new();
    for (prop, object) in all_props {
        let Some(domains) = raw.domains.get(&prop) else {
            continue;
        };
        let mut targets: Vec<Node> = domains.iter().flat_map(|d| expand(&raw, d)).collect();
        targets.sort();
        targets.dedup();
        let cp = CardProperty {
            name: local(&prop).to_string(),
            value: range_text(&raw, &names, &prop, object),
            multi: !raw.functional.contains(&prop),
            object,
        };
        for t in targets {
            props_of.entry(t).or_default().push(cp.clone());
        }
    }

    let mut classes = Vec::new();
    for iri in &class_iris {
        let mut parents: Vec<String> = raw
            .parents
            .get(iri)
            .map(|ps| ps.iter().map(|p| names.get(p)).collect())
            .unwrap_or_default();
        parents.sort();
        parents.dedup();
        let mut props = props_of.get(iri).cloned().unwrap_or_default();
        props.sort_by(|a, b| a.name.cmp(&b.name));
        props.dedup();
        let individuals = raw
            .individuals
            .get(iri)
            .map(|s| s.iter().map(|i| names.get(i)).collect())
            .unwrap_or_default();
        classes.push(CardClass {
            name: names.get(iri),
            iri: iri.clone(),
            parents,
            props,
            individuals,
            builtin: false,
        });
    }

    let present: BTreeSet<String> = classes.iter().map(|c| c.name.to_lowercase()).collect();
    let mut extra_lines = Vec::new();
    for (name, line, is_tag) in parse_builtin() {
        if present.contains(&name.to_lowercase()) || !NOTE_CLASSES.contains(&name.as_str()) {
            continue;
        }
        if is_tag {
            extra_lines.push(line);
        } else {
            classes.push(builtin_class(name, &line));
        }
    }
    classes.sort_by(|a, b| {
        a.name
            .to_lowercase()
            .cmp(&b.name.to_lowercase())
            .then(a.name.cmp(&b.name))
    });
    let property_count = count_props(&classes);
    Ok(SchemaCard {
        classes,
        source: "ontology",
        property_count,
        extra_lines,
    })
}
