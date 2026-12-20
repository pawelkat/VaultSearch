//! Feasibility spike: an Oxigraph SPARQL store over the vault's `Ontology/*.ttl`, callable from
//! Kotlin through UniFFI.
//!
//! Each Turtle file is loaded into its own named graph (`urn:vault:file:<name>`) so that every
//! triple keeps the file it came from. Features:
//! * default: in-memory store only (`Store::new`), no RocksDB.
//! * `rocksdb`: additionally `VaultGraph::open(path)` for the on-disk store.

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use oxigraph::io::{RdfFormat, RdfParser};
use oxigraph::model::{GraphName, NamedNode, Quad, Term};
use oxigraph::sparql::{QueryResults, SparqlEvaluator};
use oxigraph::store::Store;

mod note;
mod querylang;
mod resolve;
mod schema;
mod snapshot;
mod tags;

pub use note::{graph_source_kind, turtle_subject_chunks, GraphSourceKind};
pub use querylang::{
    chip_sparql, compare_query_text, compile_json_query, lexical_short_ids, note_schema_card,
    QuerySizeCompare, ShortId,
};
pub use resolve::{expand_id, LinkMismatch, ResolveReport, RESOLVED_GRAPH};
pub use schema::{CardClass, CardProperty, SchemaCard};
pub use snapshot::{decode_snapshot_file, encode_snapshot_file, sha256_hex};
pub use tags::{cosine, rank_vectors, tags_shacl, SUGGESTED_GRAPH};

uniffi::setup_scaffolding!();

#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum GraphError {
    #[error("{reason}")]
    Graph { reason: String },
}

fn err(e: impl ToString) -> GraphError {
    GraphError::Graph {
        reason: e.to_string(),
    }
}

/// Outcome of loading Turtle into the store.
#[derive(uniffi::Record)]
pub struct LoadReport {
    pub files: u32,
    /// Triples added by this call (store length after minus before).
    pub triples_added: u64,
    pub elapsed_ms: f64,
    /// `name: error` per file that failed to parse; other files still load.
    pub errors: Vec<String>,
}

/// One loaded source file (its named graph) and how many triples it holds.
#[derive(Debug, uniffi::Record)]
pub struct FileInfo {
    /// Vault-relative path as passed to `load_file`.
    pub path: String,
    pub triples: u64,
}

/// N-Quads dump plus `path<TAB>sha256` lines for the files that produced it.
#[derive(Debug, Clone, uniffi::Record)]
pub struct GraphSnapshot {
    pub manifest: String,
    pub nquads: String,
}

/// One Gemma (or other) tag suggestion. Stored only in [`SUGGESTED_GRAPH`].
#[derive(Debug, Clone, uniffi::Record)]
pub struct TagSuggestion {
    pub tag: String,
    pub target_iri: String,
    pub score: f64,
    pub suggested_by: String,
}

/// Outcome of `load_file`.
#[derive(Debug, uniffi::Record)]
pub struct FileLoadReport {
    pub path: String,
    /// Triples now in this file's graph.
    pub triples: u64,
    pub elapsed_ms: f64,
}

/// SELECT/ASK/CONSTRUCT result flattened to strings.
#[derive(uniffi::Record)]
pub struct QueryRows {
    pub vars: Vec<String>,
    pub rows: Vec<Vec<String>>,
    /// Parse + evaluate + drain all rows.
    pub elapsed_ms: f64,
}

#[derive(uniffi::Object)]
pub struct VaultGraph {
    store: Store,
    variant: String,
    hashes: Mutex<BTreeMap<String, String>>,
    questions: Mutex<VecDeque<(String, String)>>,
    /// Mismatches from the last `resolve_links` (also refreshed by `restore`).
    mismatches: Mutex<Vec<resolve::LinkMismatch>>,
    /// Generated schema card, rebuilt after any Turtle file or snapshot change.
    schema_card: Mutex<Option<std::sync::Arc<SchemaCard>>>,
    /// Number of times the schema card was generated (tests, diagnostics).
    schema_builds: std::sync::atomic::AtomicU64,
    /// Bumped on every schema invalidation, so a card built while the store
    /// changed is not cached.
    schema_epoch: std::sync::atomic::AtomicU64,
}

fn assemble(store: Store, variant: String) -> VaultGraph {
    VaultGraph {
        store,
        variant,
        hashes: Mutex::new(BTreeMap::new()),
        questions: Mutex::new(VecDeque::new()),
        mismatches: Mutex::new(Vec::new()),
        schema_card: Mutex::new(None),
        schema_builds: std::sync::atomic::AtomicU64::new(0),
        schema_epoch: std::sync::atomic::AtomicU64::new(0),
    }
}

fn term_str(t: &Term) -> String {
    match t {
        Term::NamedNode(n) => n.as_str().to_owned(),
        Term::BlankNode(b) => format!("_:{}", b.as_str()),
        Term::Literal(l) => l.value().to_owned(),
        #[allow(unreachable_patterns)]
        other => other.to_string(),
    }
}

fn ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

fn normalize_question(question: &str) -> String {
    question
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

const FILE_GRAPH_PREFIX: &str = "urn:vault:file:";

/// Graph IRI for a vault path. Anything outside `[A-Za-z0-9-._~/:]` is percent-encoded so any
/// path (spaces, umlauts, `#`) yields a valid IRI; `file_path_of` reverses it.
fn file_graph_iri(path: &str) -> String {
    format!("{FILE_GRAPH_PREFIX}{}", note::encode_path(path))
}

pub(crate) fn file_path_of(graph_iri: &str) -> Option<String> {
    let enc = graph_iri.strip_prefix(FILE_GRAPH_PREFIX)?;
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

fn check_iri(iri: &str) -> Result<NamedNode, GraphError> {
    NamedNode::new(iri).map_err(|e| err(format!("bad IRI {iri:?}: {e}")))
}

impl VaultGraph {
    fn invalidate_schema(&self) {
        use std::sync::atomic::Ordering;
        if let Ok(mut c) = self.schema_card.lock() {
            self.schema_epoch.fetch_add(1, Ordering::SeqCst);
            *c = None;
        }
    }

    /// The schema card generated from the loaded ontology Turtle, cached until a
    /// Turtle file is loaded, replaced or removed, or a snapshot is restored.
    /// When no ontology class is loaded, the fixed note card is returned
    /// (source = builtin).
    pub fn schema_card_model(&self) -> Result<std::sync::Arc<SchemaCard>, GraphError> {
        use std::sync::atomic::Ordering;
        let mut slot = self.schema_card.lock().map_err(|_| err("schema lock"))?;
        if let Some(card) = slot.as_ref() {
            return Ok(card.clone());
        }
        let epoch = self.schema_epoch.load(Ordering::SeqCst);
        let card = std::sync::Arc::new(schema::build(&self.store).map_err(err)?);
        self.schema_builds.fetch_add(1, Ordering::SeqCst);
        if self.schema_epoch.load(Ordering::SeqCst) == epoch {
            *slot = Some(card.clone());
        }
        Ok(card)
    }

    /// Text of the generated schema card, optionally filtered. classes keeps the
    /// named classes plus their parents; query keeps classes that mention the
    /// keyword (name, parent, property, individual) plus their parents.
    /// Both empty means the whole card.
    pub fn schema_card_filtered(
        &self,
        classes: Vec<String>,
        query: Option<String>,
    ) -> Result<SchemaCard, GraphError> {
        let card = self.schema_card_model()?;
        let mut out: SchemaCard = (*card).clone();
        if !classes.is_empty() {
            out = out.filtered_classes(&classes);
        }
        if let Some(q) = query.filter(|q| !q.trim().is_empty()) {
            out = out.filtered_query(&q);
        }
        Ok(out)
    }

    /// How many times the schema card was generated since this graph was opened.
    pub fn schema_card_builds(&self) -> u64 {
        self.schema_builds.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn load_into(&self, name: &str, ttl: &[u8]) -> Result<(), GraphError> {
        let graph = NamedNode::new(file_graph_iri(name)).map_err(err)?;
        let parser = RdfParser::from_format(RdfFormat::Turtle)
            .with_default_graph(GraphName::NamedNode(graph));
        let mut loader = self.store.bulk_loader();
        loader.load_from_slice(parser, ttl).map_err(err)?;
        loader.commit().map_err(err)?;
        self.remember(name, ttl);
        self.invalidate_schema();
        Ok(())
    }

    fn asserted_graphs(&self) -> Result<Vec<GraphName>, GraphError> {
        let mut out = Vec::new();
        for g in self.store.named_graphs() {
            let g = g.map_err(err)?;
            let oxigraph::model::NamedOrBlankNode::NamedNode(n) = g else {
                continue;
            };
            if n.as_str() == tags::SUGGESTED_GRAPH {
                continue;
            }
            out.push(GraphName::NamedNode(n));
        }
        Ok(out)
    }

    fn remember(&self, path: &str, bytes: &[u8]) {
        if let Ok(mut map) = self.hashes.lock() {
            map.insert(path.to_string(), snapshot::sha256_hex(bytes));
        }
    }

    /// Remove any quads from `SUGGESTED_GRAPH` whose subject tag is no longer
    /// declared as a `skos:Concept` in any remaining asserted graph.
    fn prune_orphan_tag_suggestions(&self) -> Result<u64, GraphError> {
        let suggested = check_iri(tags::SUGGESTED_GRAPH)?;
        let mut stale_quads = Vec::new();
        let mut suggested_quads = Vec::new();
        for q in self.store.quads_for_pattern(
            None,
            None,
            None,
            Some(oxigraph::model::GraphNameRef::NamedNode(suggested.as_ref())),
        ) {
            suggested_quads.push(q.map_err(err)?);
        }
        if suggested_quads.is_empty() {
            return Ok(0);
        }
        let rdf_type = check_iri(note::RDF_TYPE)?;
        let skos_concept = check_iri(&format!("{}Concept", note::SKOS))?;
        let mut live_tags = std::collections::HashSet::new();
        for q in self.store.quads_for_pattern(
            None,
            Some(rdf_type.as_ref()),
            Some(oxigraph::model::TermRef::NamedNode(skos_concept.as_ref())),
            None,
        ) {
            let q = q.map_err(err)?;
            if matches!(
                q.graph_name,
                GraphName::NamedNode(ref g) if g.as_str() == tags::SUGGESTED_GRAPH
            ) {
                continue;
            }
            live_tags.insert(q.subject);
        }
        let mut kept = 0usize;
        for q in suggested_quads {
            if live_tags.contains(&q.subject) {
                kept += 1;
            } else {
                stale_quads.push(q);
            }
        }
        let removed = stale_quads.len() as u64;
        for q in &stale_quads {
            self.store.remove(q).map_err(err)?;
        }
        if kept == 0 {
            self.store.remove_named_graph(&suggested).map_err(err)?;
        }
        Ok(removed)
    }

    fn run(&self, sparql: &str) -> Result<QueryRows, GraphError> {
        self.run_limited(sparql, 10_000)
    }

    fn run_limited(&self, sparql: &str, max_rows: usize) -> Result<QueryRows, GraphError> {
        let t0 = Instant::now();
        let mut prepared = SparqlEvaluator::new().parse_query(sparql).map_err(err)?;
        // Named graphs are the default graph, except the suggestion graph,
        // which must not mix with asserted facts.
        let graphs = self.asserted_graphs()?;
        prepared.dataset_mut().set_default_graph(graphs);
        let results = prepared.on_store(&self.store).execute().map_err(err)?;
        let mut vars = Vec::new();
        let mut rows = Vec::new();
        match results {
            QueryResults::Solutions(solutions) => {
                vars = solutions
                    .variables()
                    .iter()
                    .map(|v| v.as_str().to_owned())
                    .collect();
                for sol in solutions {
                    if rows.len() >= max_rows {
                        break;
                    }
                    let sol = sol.map_err(err)?;
                    rows.push(
                        vars.iter()
                            .map(|v| sol.get(v.as_str()).map(term_str).unwrap_or_default())
                            .collect(),
                    );
                }
            }
            QueryResults::Boolean(b) => {
                vars.push("ask".into());
                rows.push(vec![b.to_string()]);
            }
            QueryResults::Graph(triples) => {
                vars = vec!["s".into(), "p".into(), "o".into()];
                for t in triples {
                    if rows.len() >= max_rows {
                        break;
                    }
                    let t = t.map_err(err)?;
                    rows.push(vec![
                        t.subject.to_string(),
                        t.predicate.as_str().to_owned(),
                        term_str(&t.object),
                    ]);
                }
            }
        }
        Ok(QueryRows {
            vars,
            rows,
            elapsed_ms: ms(t0),
        })
    }
}

#[uniffi::export]
impl VaultGraph {
    /// Generated schema card text (cached; see schema_card_model).
    pub fn schema_card(&self) -> Result<String, GraphError> {
        Ok(self.schema_card_model()?.text())
    }

    /// In-memory store (works in every build).
    #[uniffi::constructor]
    pub fn new_in_memory() -> Result<Arc<Self>, GraphError> {
        let variant = if cfg!(feature = "rocksdb") {
            "in-memory (lib built with rocksdb)".into()
        } else {
            "in-memory (no rocksdb)".into()
        };
        Ok(Arc::new(assemble(Store::new().map_err(err)?, variant)))
    }

    /// RocksDB-backed on-disk store at `path`. Only available when built with `--features rocksdb`.
    #[uniffi::constructor]
    pub fn open_on_disk(path: String) -> Result<Arc<Self>, GraphError> {
        #[cfg(feature = "rocksdb")]
        {
            Ok(Arc::new(assemble(
                Store::open(&path).map_err(err)?,
                "rocksdb on-disk".into(),
            )))
        }
        #[cfg(not(feature = "rocksdb"))]
        {
            let _ = path;
            Err(err("this library was built without the rocksdb feature"))
        }
    }

    pub fn variant(&self) -> String {
        self.variant.clone()
    }

    /// Load one Turtle document (Android path: Kotlin reads the SAF file, passes the text).
    pub fn load_turtle(&self, name: String, ttl: String) -> Result<LoadReport, GraphError> {
        let t0 = Instant::now();
        let before = self.store.len().map_err(err)?;
        self.load_into(&name, ttl.as_bytes())?;
        let after = self.store.len().map_err(err)?;
        Ok(LoadReport {
            files: 1,
            triples_added: (after - before) as u64,
            elapsed_ms: ms(t0),
            errors: vec![],
        })
    }

    /// Load (or replace) one Turtle file as the named graph `urn:vault:file:<path>`.
    ///
    /// The whole document is parsed first; on a parse error the store is left unchanged (a previously
    /// loaded version of the same path stays) and the error carries the parser's line/column message.
    /// On success the file's old graph is dropped and the new triples inserted, so re-loading a changed
    /// file never leaves stale triples. An empty document still registers the (empty) graph.
    pub fn load_file(&self, path: String, ttl: String) -> Result<FileLoadReport, GraphError> {
        let t0 = Instant::now();
        let graph = check_iri(&file_graph_iri(&path))?;
        let gn = GraphName::NamedNode(graph.clone());
        let quads = RdfParser::from_format(RdfFormat::Turtle)
            .with_default_graph(gn)
            .for_slice(ttl.as_bytes())
            .collect::<Result<Vec<Quad>, _>>()
            .map_err(err)?;
        self.store.remove_named_graph(&graph).map_err(err)?;
        self.store.insert_named_graph(&graph).map_err(err)?;
        self.store.extend(quads).map_err(err)?;
        self.remember(&path, ttl.as_bytes());
        self.invalidate_schema();
        // Duplicate triples inside one document collapse, so report what the store really holds.
        let stored = self.file_triple_count(path.clone())?;
        Ok(FileLoadReport {
            path,
            triples: stored,
            elapsed_ms: ms(t0),
        })
    }

    /// Map one markdown note into its named graph (frontmatter, links, tags, folder, dates).
    pub fn load_note(&self, path: String, markdown: String) -> Result<FileLoadReport, GraphError> {
        let t0 = Instant::now();
        let quads = note::note_quads(&path, &markdown).map_err(err)?;
        let graph = check_iri(&file_graph_iri(&path))?;
        self.store.remove_named_graph(&graph).map_err(err)?;
        self.store.insert_named_graph(&graph).map_err(err)?;
        self.store.extend(quads).map_err(err)?;
        self.remember(&path, markdown.as_bytes());
        let stored = self.file_triple_count(path.clone())?;
        Ok(FileLoadReport {
            path,
            triples: stored,
            elapsed_ms: ms(t0),
        })
    }

    /// sha256 of the bytes last loaded for `path`, if any.
    pub fn file_hash(&self, path: String) -> Option<String> {
        self.hashes.lock().ok().and_then(|m| m.get(&path).cloned())
    }

    /// N-Quads of every graph, plus the path/sha256 manifest.
    pub fn snapshot(&self) -> Result<GraphSnapshot, GraphError> {
        let mut buf = Vec::new();
        self.store
            .dump_to_writer(RdfFormat::NQuads, &mut buf)
            .map_err(err)?;
        let nquads = String::from_utf8(buf).map_err(err)?;
        let map = self.hashes.lock().map_err(|_| err("hash lock"))?;
        let mut manifest = String::new();
        for (path, hash) in map.iter() {
            manifest.push_str(path);
            manifest.push('\t');
            manifest.push_str(hash);
            manifest.push('\n');
        }
        Ok(GraphSnapshot { manifest, nquads })
    }

    /// Replace the store with a snapshot. On a bad N-Quads payload the store is left empty.
    pub fn restore(&self, snap: GraphSnapshot) -> Result<(), GraphError> {
        let pairs = snapshot::parse_manifest(&snap.manifest).map_err(err)?;
        self.store.clear().map_err(err)?;
        if !snap.nquads.trim().is_empty() {
            if let Err(e) = self
                .store
                .load_from_slice(RdfFormat::NQuads, snap.nquads.as_bytes())
            {
                let _ = self.store.clear();
                return Err(err(e));
            }
        }
        self.invalidate_schema();
        let mut map = self.hashes.lock().map_err(|_| err("hash lock"))?;
        map.clear();
        map.extend(pairs);
        drop(map);
        // Older snapshots may predate resolution or hold a stale resolved graph.
        self.resolve_links()?;
        Ok(())
    }

    /// Resolve wikilinks and stable ids across all loaded files (Step 1a).
    ///
    /// Rebuilds the named graph [`RESOLVED_GRAPH`] from scratch: body and frontmatter
    /// wikilinks are resolved to the target note (`vault:linksTo` the note, and its stable
    /// id from `iri:` or from an instance's `vault:vaultNote`), frontmatter relations
    /// `vault:<key>` gain the resolved note and the id written beside the link, and an id
    /// is used when the link no longer resolves. Load order does not matter. Problems are
    /// reported, never fatal; see [`VaultGraph::link_mismatches`].
    pub fn resolve_links(&self) -> Result<ResolveReport, GraphError> {
        let report = resolve::resolve(&self.store).map_err(err)?;
        if let Ok(mut m) = self.mismatches.lock() {
            *m = report.mismatches.clone();
        }
        Ok(report)
    }

    /// Link / id problems found by the last [`VaultGraph::resolve_links`] (empty before it).
    pub fn link_mismatches(&self) -> Vec<LinkMismatch> {
        self.mismatches
            .lock()
            .map(|m| m.clone())
            .unwrap_or_default()
    }

    /// Replace the suggestion graph. Asserted note graphs are not touched.
    pub fn replace_tag_suggestions(&self, items: Vec<TagSuggestion>) -> Result<u64, GraphError> {
        let quads = tags::suggestion_quads(&items).map_err(err)?;
        let n = quads.len() as u64;
        let graph = check_iri(tags::SUGGESTED_GRAPH)?;
        self.store.remove_named_graph(&graph).map_err(err)?;
        if !quads.is_empty() {
            self.store.insert_named_graph(&graph).map_err(err)?;
            self.store.extend(quads).map_err(err)?;
        }
        Ok(n)
    }

    /// Remember a question that compiled. At most 32, newest kept.
    pub fn remember_question(&self, question: String, json: String) {
        let key = normalize_question(&question);
        if key.is_empty() || json.trim().is_empty() {
            return;
        }
        let Ok(mut cache) = self.questions.lock() else {
            return;
        };
        cache.retain(|(k, _)| k != &key);
        cache.push_back((key, json));
        while cache.len() > 32 {
            cache.pop_front();
        }
    }

    /// JSON previously remembered for this question, if any.
    pub fn cached_question(&self, question: String) -> Option<String> {
        let key = normalize_question(&question);
        let cache = self.questions.lock().ok()?;
        cache
            .iter()
            .rev()
            .find(|(k, _)| k == &key)
            .map(|(_, v)| v.clone())
    }

    /// Drop a file's graph. Returns how many triples it held (0 if it was not loaded).
    /// Also prunes any tag suggestions in `SUGGESTED_GRAPH` whose tag no longer appears
    /// in any remaining file graph so narrowed/removed notes never leak via suggestions.
    pub fn remove_file(&self, path: String) -> Result<u64, GraphError> {
        let graph = check_iri(&file_graph_iri(&path))?;
        let n = self.file_triple_count(path.clone())?;
        self.store.remove_named_graph(&graph).map_err(err)?;
        self.invalidate_schema();
        if let Ok(mut map) = self.hashes.lock() {
            map.remove(&path);
        }
        self.prune_orphan_tag_suggestions()?;
        Ok(n)
    }

    /// Triples in one file's graph (0 when not loaded).
    pub fn file_triple_count(&self, path: String) -> Result<u64, GraphError> {
        let graph = check_iri(&file_graph_iri(&path))?;
        let mut n = 0u64;
        for q in self.store.quads_for_pattern(
            None,
            None,
            None,
            Some(oxigraph::model::GraphNameRef::NamedNode(graph.as_ref())),
        ) {
            q.map_err(err)?;
            n += 1;
        }
        Ok(n)
    }

    /// Every loaded file graph (from `load_file` or `load_turtle`/`load_dir`) with its triple count,
    /// sorted by path. Graphs that are not `urn:vault:file:` ones (none today) are skipped.
    pub fn loaded_files(&self) -> Result<Vec<FileInfo>, GraphError> {
        let mut paths = std::collections::BTreeSet::new();
        for g in self.store.named_graphs() {
            let g = g.map_err(err)?;
            let oxigraph::model::NamedOrBlankNode::NamedNode(n) = g else {
                continue;
            };
            if let Some(path) = file_path_of(n.as_str()) {
                paths.insert(path);
            }
        }
        if let Ok(map) = self.hashes.lock() {
            for path in map.keys() {
                paths.insert(path.clone());
            }
        }
        let mut out = Vec::with_capacity(paths.len());
        for path in paths {
            let triples = self.file_triple_count(path.clone())?;
            out.push(FileInfo { path, triples });
        }
        Ok(out)
    }

    /// Load every `*.ttl` inside `dir` recursively (host path), supporting flat
    /// `*.ttl` as well as partitioned subdirectories such as `shared/*.ttl` and
    /// `zones/<zone-slug>/*.ttl`. Hidden entries and symlinks are skipped; parse
    /// errors are collected per file.
    pub fn load_dir(&self, dir: String) -> Result<LoadReport, GraphError> {
        let t0 = Instant::now();
        let before = self.store.len().map_err(err)?;
        let mut files = 0u32;
        let mut errors = Vec::new();
        let root = Path::new(&dir);
        let mut entries = Vec::new();
        collect_ttl_files(root, root, &mut entries).map_err(err)?;
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        for (name, path) in entries {
            match fs::read(&path) {
                Ok(bytes) => match self.load_into(&name, &bytes) {
                    Ok(()) => files += 1,
                    Err(x) => errors.push(format!("{name}: {x}")),
                },
                Err(x) => errors.push(format!("{name}: {x}")),
            }
        }
        let after = self.store.len().map_err(err)?;
        Ok(LoadReport {
            files,
            triples_added: (after - before) as u64,
            elapsed_ms: ms(t0),
            errors,
        })
    }

    /// Insert `n` synthetic dated events (`vault:at` as xsd:dateTime, one every 15 minutes from
    /// 2026-01-01T00:00:00Z), to exercise typed-literal FILTERs at a realistic note-metadata scale.
    pub fn synthesize_events(&self, n: u32) -> Result<LoadReport, GraphError> {
        let t0 = Instant::now();
        let before = self.store.len().map_err(err)?;
        let ns = "https://pawelkat.github.io/vault-ontology/ns#";
        let graph = GraphName::NamedNode(NamedNode::new("urn:vault:file:synthetic").map_err(err)?);
        let rdf_type =
            NamedNode::new("http://www.w3.org/1999/02/22-rdf-syntax-ns#type").map_err(err)?;
        let event = NamedNode::new(format!("{ns}Event")).map_err(err)?;
        let at = NamedNode::new(format!("{ns}at")).map_err(err)?;
        let label = NamedNode::new("http://www.w3.org/2000/01/rdf-schema#label").map_err(err)?;
        let dt = NamedNode::new("http://www.w3.org/2001/XMLSchema#dateTime").map_err(err)?;
        let mut quads = Vec::with_capacity(n as usize * 3);
        for i in 0..n {
            let s = NamedNode::new(format!("urn:vault:synthetic:event/{i}")).map_err(err)?;
            let secs = i as u64 * 900;
            let (days, rem) = (secs / 86400, secs % 86400);
            // 2026-01-01 + days, via a simple civil-from-days (valid for the ranges used here).
            let (y, m, d) = civil_from_days(20454 + days as i64);
            let stamp = format!(
                "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
                rem / 3600,
                (rem % 3600) / 60,
                rem % 60
            );
            quads.push(Quad::new(
                s.clone(),
                rdf_type.clone(),
                event.clone(),
                graph.clone(),
            ));
            quads.push(Quad::new(
                s.clone(),
                at.clone(),
                oxigraph::model::Literal::new_typed_literal(stamp, dt.clone()),
                graph.clone(),
            ));
            quads.push(Quad::new(
                s,
                label.clone(),
                oxigraph::model::Literal::new_simple_literal(format!("Event {i}")),
                graph.clone(),
            ));
        }
        let mut loader = self.store.bulk_loader();
        loader.load_quads(quads).map_err(err)?;
        loader.commit().map_err(err)?;
        let after = self.store.len().map_err(err)?;
        Ok(LoadReport {
            files: 0,
            triples_added: (after - before) as u64,
            elapsed_ms: ms(t0),
            errors: vec![],
        })
    }

    pub fn triple_count(&self) -> Result<u64, GraphError> {
        Ok(self.store.len().map_err(err)? as u64)
    }

    /// Run any SPARQL 1.1 query (SELECT / ASK / CONSTRUCT). At most 10_000 rows.
    pub fn query(&self, sparql: String) -> Result<QueryRows, GraphError> {
        self.run(&sparql)
    }

    /// Like [`query`](Self::query), but stops after `max_rows` (capped at 10_000).
    pub fn query_limited(&self, sparql: String, max_rows: u32) -> Result<QueryRows, GraphError> {
        let cap = (max_rows as usize).clamp(1, 10_000);
        self.run_limited(&sparql, cap)
    }

    /// Everything stated about `iri` as subject, with the file (graph) each statement came from.
    pub fn definition_of(&self, iri: String) -> Result<QueryRows, GraphError> {
        let n = check_iri(&iri)?;
        self.run(&format!(
            "SELECT ?g ?p ?o WHERE {{ GRAPH ?g {{ {n} ?p ?o }} FILTER(?g != <{SUGGESTED_GRAPH}>) }} ORDER BY ?g ?p ?o"
        ))
    }

    /// Where `iri` is used as an object or as a predicate.
    pub fn usages(&self, iri: String) -> Result<QueryRows, GraphError> {
        let n = check_iri(&iri)?;
        self.run(&format!(
            "SELECT ?g ?s ?p WHERE {{ GRAPH ?g {{ {{ ?s ?p {n} }} UNION {{ ?s {n} ?o . BIND({n} AS ?p) }} }} FILTER(?g != <{SUGGESTED_GRAPH}>) }} ORDER BY ?g ?s ?p"
        ))
    }

    /// Resident set size of this process in kB (Linux/Android; 0 elsewhere).
    pub fn process_rss_kb(&self) -> u64 {
        fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|l| l.starts_with("VmRSS:"))
                    .and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
            })
            .unwrap_or(0)
    }
}

fn collect_ttl_files(
    root: &Path,
    dir: &Path,
    out: &mut Vec<(String, PathBuf)>,
) -> std::io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') {
            continue;
        }
        let ft = entry.file_type()?;
        if ft.is_symlink() {
            continue;
        }
        let path = entry.path();
        if ft.is_dir() {
            collect_ttl_files(root, &path, out)?;
            continue;
        }
        if !ft.is_file() {
            continue;
        }
        if path.extension().is_none_or(|x| x != "ttl") {
            continue;
        }
        if let Ok(rel) = path.strip_prefix(root) {
            out.push((rel.to_string_lossy().replace('\\', "/"), path));
        }
    }
    Ok(())
}

/// Howard Hinnant's civil_from_days; days since 1970-01-01.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// True when this library was built with the RocksDB-backed on-disk store.
#[uniffi::export]
pub fn graph_has_rocksdb() -> bool {
    cfg!(feature = "rocksdb")
}

#[uniffi::export]
pub fn graph_oxigraph_version() -> String {
    "0.5.13".into()
}

#[derive(uniffi::Record)]
pub struct BenchQuery {
    pub name: String,
    pub sparql: String,
}

const PFX: &str = "PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>\n\
PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>\n\
PREFIX owl: <http://www.w3.org/2002/07/owl#>\n\
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n\
PREFIX vault: <https://pawelkat.github.io/vault-ontology/ns#>\n\
PREFIX vid: <https://pawelkat.github.io/vault-ontology/id/>\n";

/// The representative queries both the host benchmark and the Android check run.
/// The two dated ones need `synthesize_events` (the ontology itself has no dated literals).
#[uniffi::export]
pub fn graph_bench_queries() -> Vec<BenchQuery> {
    let q = |name: &str, body: &str| BenchQuery {
        name: name.into(),
        sparql: format!("{PFX}{body}"),
    };
    vec![
        q(
            "classes with labels",
            "SELECT ?c ?l WHERE { ?c a owl:Class . OPTIONAL { ?c rdfs:label ?l } } ORDER BY ?c",
        ),
        q(
            "devices + note counts (join, aggregate)",
            "SELECT ?d ?l (COUNT(?n) AS ?notes) WHERE { ?d a vault:Device ; rdfs:label ?l . \
             OPTIONAL { ?d vault:vaultNote ?n } } GROUP BY ?d ?l ORDER BY ?l",
        ),
        q(
            "subclass closure (property path)",
            "SELECT ?c ?sup WHERE { ?c rdfs:subClassOf+ ?sup } ORDER BY ?c ?sup",
        ),
        q(
            "label contains 'nitro' (string filter)",
            "SELECT ?s ?l WHERE { ?s rdfs:label ?l . FILTER(CONTAINS(LCASE(STR(?l)), \"nitro\")) }",
        ),
        q(
            "dateTime range count (needs synthetic)",
            "SELECT (COUNT(?e) AS ?n) WHERE { ?e vault:at ?t . \
             FILTER(?t >= \"2026-03-01T00:00:00Z\"^^xsd:dateTime && ?t < \"2026-03-08T00:00:00Z\"^^xsd:dateTime) }",
        ),
        q(
            "dateTime ORDER BY DESC LIMIT 5 (needs synthetic)",
            "SELECT ?e ?t WHERE { ?e a vault:Event ; vault:at ?t } ORDER BY DESC(?t) LIMIT 5",
        ),
    ]
}

/// IRIs the benchmark feeds to `definition_of` / `usages`.
#[uniffi::export]
pub fn graph_bench_iris() -> Vec<String> {
    vec![
        "https://pawelkat.github.io/vault-ontology/id/nitro5".into(),
        "https://pawelkat.github.io/vault-ontology/ns#vaultNote".into(),
        "https://pawelkat.github.io/vault-ontology/ns#Device".into(),
    ]
}
