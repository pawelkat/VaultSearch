//! In-memory vault graph kept next to the embedding index.
//!
//! Markdown and Turtle are loaded here. Only markdown is embedded.
//! The snapshot file sits beside `index.db`, outside the vault.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use vault_graph::{graph_source_kind, sha256_hex, GraphSourceKind, TagSuggestion, VaultGraph};

use crate::embed::HttpEmbedder;

pub struct GraphSync {
    pub loaded: u64,
    pub removed: u64,
    pub unchanged: u64,
    pub errors: Vec<String>,
    /// Triples in the resolved-links graph after this sync.
    pub resolved_triples: u64,
    /// Link / id problems reported by `resolve_links` (`path: kind: detail`).
    pub link_mismatches: Vec<String>,
}

pub fn snapshot_path(index: &Path) -> PathBuf {
    let name = index
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "index".into());
    index.with_file_name(format!("{name}.vault-graph"))
}

pub fn load_snapshot(path: &Path, graph: &VaultGraph) -> Result<bool, String> {
    if !path.is_file() {
        return Ok(false);
    }
    let bytes = fs::read(path).map_err(|e| e.to_string())?;
    let snap = vault_graph::decode_snapshot_file(&bytes)?;
    graph.restore(snap).map_err(|e| e.to_string())?;
    Ok(true)
}

pub fn save_snapshot(path: &Path, graph: &VaultGraph) -> Result<(), String> {
    let snap = graph.snapshot().map_err(|e| e.to_string())?;
    let bytes = vault_graph::encode_snapshot_file(&snap);
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
    }
    let tmp = PathBuf::from(format!("{}.tmp", path.display()));
    fs::write(&tmp, bytes).map_err(|e| e.to_string())?;
    fs::rename(&tmp, path).map_err(|e| e.to_string())?;
    Ok(())
}

/// Reload files whose bytes changed, drop files that are gone.
/// A Turtle parse error is recorded and the previous graph for that path stays.
pub fn sync_graph(vault: &Path, graph: &VaultGraph) -> Result<GraphSync, String> {
    let mut files = Vec::new();
    walk(vault, vault, &mut files)?;
    let mut seen = BTreeSet::new();
    let mut loaded = 0u64;
    let mut unchanged = 0u64;
    let mut errors = Vec::new();
    for (rel, full) in files {
        seen.insert(rel.clone());
        let bytes = match fs::read(&full) {
            Ok(b) => b,
            Err(e) => {
                errors.push(format!("{rel}: {e}"));
                continue;
            }
        };
        if bytes.len() > 1_000_000 || bytes.contains(&0) {
            continue;
        }
        let hash = sha256_hex(&bytes);
        if graph.file_hash(rel.clone()).as_deref() == Some(hash.as_str()) {
            unchanged += 1;
            continue;
        }
        let Some(text) = std::str::from_utf8(&bytes).ok() else {
            errors.push(format!("{rel}: not utf-8"));
            continue;
        };
        let result = match graph_source_kind(&rel) {
            Some(GraphSourceKind::Markdown) => graph.load_note(rel.clone(), text.to_string()),
            Some(GraphSourceKind::Turtle) => graph.load_file(rel.clone(), text.to_string()),
            None => continue,
        };
        match result {
            Ok(_) => loaded += 1,
            Err(e) => errors.push(format!("{rel}: {e}")),
        }
    }
    let mut removed = 0u64;
    for info in graph.loaded_files().map_err(|e| e.to_string())? {
        if seen.contains(&info.path) {
            continue;
        }
        graph.remove_file(info.path).map_err(|e| e.to_string())?;
        removed += 1;
    }
    // Resolution depends on every loaded file, so it runs once after the scan. It is
    // milliseconds and rebuilds the resolved graph from scratch, so it is safe to repeat.
    let mut resolved_triples = 0;
    let mut link_mismatches = Vec::new();
    match graph.resolve_links() {
        Ok(report) => {
            resolved_triples = report.triples;
            link_mismatches = report
                .mismatches
                .iter()
                .map(|m| format!("{}: {} ({}): {}", m.path, m.kind, m.key, m.detail))
                .collect();
        }
        Err(e) => errors.push(format!("resolve_links: {e}")),
    }
    Ok(GraphSync {
        loaded,
        removed,
        unchanged,
        errors,
        resolved_triples,
        link_mismatches,
    })
}

const TAG_QUERY: &str = "\
PREFIX skos: <http://www.w3.org/2004/02/skos/core#>\n\
SELECT DISTINCT ?label WHERE {\n\
  ?tag a skos:Concept ; skos:prefLabel ?label .\n\
  FILTER NOT EXISTS { ?tag skos:exactMatch ?m }\n\
  FILTER NOT EXISTS { ?tag skos:closeMatch ?m }\n\
} LIMIT 64";

const CLASS_QUERY: &str = "\
PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>\n\
PREFIX owl: <http://www.w3.org/2002/07/owl#>\n\
SELECT ?c ?l WHERE { ?c a owl:Class ; rdfs:label ?l } LIMIT 64";

/// Top-3 class matches per unmapped tag, written only to the suggestion graph.
/// No-op when the ontology has no class labels. At most 64 tags.
pub fn suggest_tags(
    graph: &VaultGraph,
    embedder: &HttpEmbedder,
    dim: usize,
) -> Result<u64, String> {
    let tags = graph
        .query_limited(TAG_QUERY.into(), 64)
        .map_err(|e| e.to_string())?;
    let classes = graph
        .query_limited(CLASS_QUERY.into(), 64)
        .map_err(|e| e.to_string())?;
    if tags.rows.is_empty() || classes.rows.is_empty() {
        let _ = graph.replace_tag_suggestions(Vec::new());
        return Ok(0);
    }
    let tag_names: Vec<String> = tags
        .rows
        .iter()
        .filter_map(|r| r.first().cloned())
        .collect();
    let class_iris: Vec<String> = classes
        .rows
        .iter()
        .filter_map(|r| r.first().cloned())
        .collect();
    let class_labels: Vec<String> = classes
        .rows
        .iter()
        .filter_map(|r| r.get(1).cloned())
        .collect();
    if class_iris.len() != class_labels.len() {
        return Err("class query returned uneven rows".into());
    }
    let mut texts: Vec<String> = tag_names.iter().map(|t| format!("tag: {t}")).collect();
    texts.extend(class_labels.iter().map(|l| format!("label: {l}")));
    let mut vectors = Vec::with_capacity(texts.len());
    for batch in texts.chunks(2) {
        vectors.extend(embedder.embed(batch, dim)?);
    }
    let n_tags = tag_names.len();
    let tag_vecs = &vectors[..n_tags];
    let class_vecs: Vec<(String, Vec<f32>)> = class_iris
        .into_iter()
        .zip(vectors[n_tags..].iter().cloned())
        .collect();
    let mut items = Vec::new();
    for (name, vec) in tag_names.iter().zip(tag_vecs.iter()) {
        for (iri, score) in vault_graph::rank_vectors(vec, &class_vecs, 3) {
            items.push(TagSuggestion {
                tag: name.clone(),
                target_iri: iri,
                score,
                suggested_by: "embeddinggemma".into(),
            });
        }
    }
    let n = items.len() as u64;
    graph
        .replace_tag_suggestions(items)
        .map_err(|e| e.to_string())?;
    Ok(n)
}

fn walk(vault: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) -> Result<(), String> {
    for entry in fs::read_dir(dir).map_err(|e| format!("read {}: {e}", dir.display()))? {
        let entry = entry.map_err(|e| e.to_string())?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') {
            continue;
        }
        let file_type = entry.file_type().map_err(|e| e.to_string())?;
        if file_type.is_symlink() {
            continue;
        }
        let path = entry.path();
        if file_type.is_dir() {
            walk(vault, &path, out)?;
            continue;
        }
        if !file_type.is_file() {
            continue;
        }
        let Ok(rel) = path.strip_prefix(vault) else {
            continue;
        };
        let rel = rel.to_string_lossy().replace('\\', "/");
        if graph_source_kind(&rel).is_none() {
            continue;
        }
        out.push((rel, path));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use vault_graph::VaultGraph;

    #[test]
    fn sync_loads_markdown_and_turtle_and_skips_other_files() {
        let dir = tempfile::tempdir().unwrap();
        let vault = dir.path();
        fs::create_dir(vault.join("Notes")).unwrap();
        fs::write(
            vault.join("Notes/A.md"),
            "---\ntags: [esp32]\n---\n# Board\nSee [[Inventory/CYD]].\n",
        )
        .unwrap();
        fs::write(vault.join("Notes/skip.txt"), "nope").unwrap();
        fs::write(
            vault.join("Ontology.ttl"),
            "@prefix owl: <http://www.w3.org/2002/07/owl#> .\n@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .\n<urn:ex:Board> a owl:Class ; rdfs:label \"Board\" .\n",
        )
        .unwrap();
        // Ontology.ttl is at the vault root. graph_source_kind accepts it.
        let graph = VaultGraph::new_in_memory().unwrap();
        let stats = sync_graph(vault, &graph).unwrap();
        assert_eq!(stats.loaded, 2, "{:?}", stats.errors);
        assert!(stats.errors.is_empty(), "{:?}", stats.errors);
        let titles = graph
            .query(
                "PREFIX vault: <https://pawelkat.github.io/vault-ontology/ns#> \
                 SELECT ?t WHERE { ?n vault:title ?t }"
                    .into(),
            )
            .unwrap();
        assert_eq!(titles.rows.len(), 1);
        let classes = graph
            .query(
                "PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#> \
                 SELECT ?l WHERE { ?c rdfs:label ?l }"
                    .into(),
            )
            .unwrap();
        assert_eq!(classes.rows[0][0], "Board");

        fs::remove_file(vault.join("Notes/A.md")).unwrap();
        let again = sync_graph(vault, &graph).unwrap();
        assert_eq!(again.removed, 1);
        assert_eq!(again.unchanged, 1);
        let left = graph.loaded_files().unwrap();
        assert_eq!(left.len(), 1);
        assert!(left[0].path.ends_with(".ttl"));

        let snap = dir.path().join("index.db.vault-graph");
        // snapshot_path is beside the index, not inside the vault in production.
        // This test only checks the file format.
        let index = dir.path().join("index.db");
        assert_eq!(snapshot_path(&index), snap);
        save_snapshot(&snap, &graph).unwrap();
        let fresh = VaultGraph::new_in_memory().unwrap();
        assert!(load_snapshot(&snap, &fresh).unwrap());
        assert_eq!(fresh.loaded_files().unwrap().len(), 1);
    }
}
