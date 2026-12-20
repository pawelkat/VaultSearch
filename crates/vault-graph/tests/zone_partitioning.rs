//! Zone-aware instance partitioning and pruning tests for `vault-graph`.

use std::fs;
use vault_graph::{
    decode_snapshot_file, encode_snapshot_file, TagSuggestion, VaultGraph, SUGGESTED_GRAPH,
};

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let id = N.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!("vg-zone-{tag}-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

const PFX: &str = "\
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .\n\
@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .\n\
@prefix vid: <https://pawelkat.github.io/vault-ontology/id/> .\n";

#[test]
fn load_dir_supports_flat_shared_and_zone_partitions() {
    let dir = TempDir::new("part");
    let instances = dir.path().join("Ontology/instances");
    fs::create_dir_all(instances.join("shared")).unwrap();
    fs::create_dir_all(instances.join("zones/pawel")).unwrap();
    fs::create_dir_all(instances.join("zones/simon-infra")).unwrap();

    // Flat file, shared file, and two zone files (including same basename across dirs).
    fs::write(
        instances.join("legacy.ttl"),
        format!("{PFX}vid:legacy a vault:Device ; rdfs:label \"Legacy Flat\" .\n"),
    )
    .unwrap();
    fs::write(
        instances.join("shared/devices.ttl"),
        format!("{PFX}vid:shared-dev a vault:Device ; rdfs:label \"Shared Device\" .\n"),
    )
    .unwrap();
    fs::write(
        instances.join("zones/pawel/devices.ttl"),
        format!("{PFX}vid:pawel-dev a vault:Device ; rdfs:label \"Pawel Secret Device\" .\n"),
    )
    .unwrap();
    fs::write(
        instances.join("zones/simon-infra/host.ttl"),
        format!("{PFX}vid:simon-host a vault:Device ; rdfs:label \"Simon Host\" .\n"),
    )
    .unwrap();
    // Hidden file must be skipped.
    fs::write(
        instances.join("zones/pawel/.hidden.ttl"),
        format!("{PFX}vid:hidden a vault:Device ; rdfs:label \"Hidden\" .\n"),
    )
    .unwrap();

    let g = VaultGraph::new_in_memory().unwrap();
    let report = g
        .load_dir(instances.to_string_lossy().into_owned())
        .unwrap();
    assert_eq!(report.files, 4, "{:?}", report.errors);
    assert!(report.errors.is_empty(), "{:?}", report.errors);

    let files: Vec<String> = g
        .loaded_files()
        .unwrap()
        .into_iter()
        .map(|f| f.path)
        .collect();
    assert_eq!(
        files,
        vec![
            "legacy.ttl",
            "shared/devices.ttl",
            "zones/pawel/devices.ttl",
            "zones/simon-infra/host.ttl",
        ]
    );

    let rows = g
        .query(
            "PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#> \
             SELECT ?l WHERE { ?s rdfs:label ?l } ORDER BY ?l"
                .into(),
        )
        .unwrap();
    let labels: Vec<&str> = rows.rows.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(
        labels,
        vec![
            "Legacy Flat",
            "Pawel Secret Device",
            "Shared Device",
            "Simon Host"
        ]
    );
}

#[test]
fn load_dir_works_when_zones_dir_is_missing() {
    let dir = TempDir::new("nozones");
    let instances = dir.path().join("Ontology/instances");
    fs::create_dir_all(instances.join("shared")).unwrap();
    fs::write(
        instances.join("shared/security.ttl"),
        format!("{PFX}vid:zone-all a vault:SecurityZone ; rdfs:label \"All\" .\n"),
    )
    .unwrap();

    let g = VaultGraph::new_in_memory().unwrap();
    let report = g
        .load_dir(instances.to_string_lossy().into_owned())
        .unwrap();
    assert_eq!(report.files, 1);
    assert!(report.errors.is_empty());
}

#[test]
fn removing_narrowed_note_and_zone_ttl_prunes_graphs_suggestions_and_snapshot() {
    let g = VaultGraph::new_in_memory().unwrap();

    g.load_file(
        "Ontology/instances/shared/devices.ttl".into(),
        format!("{PFX}vid:shared-dev a vault:Device ; rdfs:label \"Shared\" .\n"),
    )
    .unwrap();
    g.load_file(
        "Ontology/instances/zones/pawel/private.ttl".into(),
        format!("{PFX}vid:private-dev a vault:Device ; rdfs:label \"Private Device\" .\n"),
    )
    .unwrap();
    g.load_note(
        "Notes/Public.md".into(),
        "---\ntags: [publictag]\n---\n# Public\nSee [[Notes/Secret]].\n".into(),
    )
    .unwrap();
    g.load_note(
        "Notes/Secret.md".into(),
        "---\ntags: [secrettag]\n---\n# Secret\nPrivate body.\n".into(),
    )
    .unwrap();
    g.resolve_links().unwrap();

    // Add tag suggestions for both tags.
    g.replace_tag_suggestions(vec![
        TagSuggestion {
            tag: "publictag".into(),
            target_iri: "https://pawelkat.github.io/vault-ontology/ns#Note".into(),
            score: 0.9,
            suggested_by: "test".into(),
        },
        TagSuggestion {
            tag: "secrettag".into(),
            target_iri: "https://pawelkat.github.io/vault-ontology/ns#Note".into(),
            score: 0.95,
            suggested_by: "test".into(),
        },
    ])
    .unwrap();

    // Narrow/revoke: remove Secret.md and the pawel zone TTL.
    assert!(g.remove_file("Notes/Secret.md".into()).unwrap() > 0);
    assert!(
        g.remove_file("Ontology/instances/zones/pawel/private.ttl".into())
            .unwrap()
            > 0
    );
    g.resolve_links().unwrap();

    // Persist snapshot and restore into a brand new graph.
    let bytes = encode_snapshot_file(&g.snapshot().unwrap());
    let fresh = VaultGraph::new_in_memory().unwrap();
    fresh
        .restore(decode_snapshot_file(&bytes).unwrap())
        .unwrap();

    // Neither removed file may appear in loaded_files or hashes.
    let paths: Vec<String> = fresh
        .loaded_files()
        .unwrap()
        .into_iter()
        .map(|f| f.path)
        .collect();
    assert_eq!(
        paths,
        vec!["Notes/Public.md", "Ontology/instances/shared/devices.ttl"]
    );
    assert_eq!(fresh.file_hash("Notes/Secret.md".into()), None);
    assert_eq!(
        fresh.file_hash("Ontology/instances/zones/pawel/private.ttl".into()),
        None
    );

    // No stale triples from Private Device or Secret note.
    let private = fresh
        .query(
            "SELECT ?s ?p ?o WHERE { ?s ?p ?o . FILTER(CONTAINS(STR(?o), \"Private Device\") || CONTAINS(STR(?o), \"Secret\")) }"
                .into(),
        )
        .unwrap();
    // Only Public.md's unresolved wikilink text "Notes/Secret" (cross-zone link kept as-is) may exist,
    // never Secret.md's title or Private Device's label.
    for row in &private.rows {
        assert_ne!(row[2], "Private Device", "stale zone TTL leaked: {row:?}");
        assert_ne!(row[2], "Secret", "stale note title leaked: {row:?}");
    }

    // Tag suggestion for secrettag must be pruned, while publictag stays.
    let sugg = fresh
        .query(format!(
            "SELECT ?tag WHERE {{ GRAPH <{SUGGESTED_GRAPH}> {{ ?tag ?p ?o }} }}"
        ))
        .unwrap();
    let tag_iris: Vec<&str> = sugg.rows.iter().map(|r| r[0].as_str()).collect();
    assert!(
        tag_iris.iter().any(|t| t.ends_with("/publictag")),
        "expected publictag suggestion to remain: {tag_iris:?}"
    );
    assert!(
        !tag_iris.iter().any(|t| t.ends_with("/secrettag")),
        "stale secrettag suggestion leaked: {tag_iris:?}"
    );
}
