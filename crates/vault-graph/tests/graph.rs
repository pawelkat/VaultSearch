use vault_graph::*;

const TTL: &str = r#"
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .
@prefix vid: <https://pawelkat.github.io/vault-ontology/id/> .
vault:Device a owl:Class ; rdfs:label "Device" .
vault:Laptop a owl:Class ; rdfs:subClassOf vault:Device ; rdfs:label "Laptop" .
vid:nitro5 a vault:Laptop ; rdfs:label "Nitro 5" ; vault:vaultNote "Notes/nitro5.md" .
"#;

fn graph() -> std::sync::Arc<VaultGraph> {
    let g = VaultGraph::new_in_memory().unwrap();
    let r = g.load_turtle("t.ttl".into(), TTL.into()).unwrap();
    assert_eq!(r.triples_added, 8);
    g
}

#[test]
fn query_definition_usages() {
    let g = graph();
    let r = g.query("SELECT ?c ?l WHERE { ?c a <http://www.w3.org/2002/07/owl#Class> ; <http://www.w3.org/2000/01/rdf-schema#label> ?l } ORDER BY ?l".into()).unwrap();
    assert_eq!(r.vars, ["c", "l"]);
    assert_eq!(r.rows.len(), 2);
    assert_eq!(r.rows[0][1], "Device");
    let d = g
        .definition_of("https://pawelkat.github.io/vault-ontology/id/nitro5".into())
        .unwrap();
    assert_eq!(d.rows.len(), 3);
    assert_eq!(d.rows[0][0], "urn:vault:file:t.ttl");
    let u = g
        .usages("https://pawelkat.github.io/vault-ontology/ns#Device".into())
        .unwrap();
    assert_eq!(u.rows.len(), 1); // Laptop subClassOf Device
    let p = g
        .usages("https://pawelkat.github.io/vault-ontology/ns#vaultNote".into())
        .unwrap();
    assert_eq!(p.rows.len(), 1);
}

#[test]
fn bad_inputs_are_errors_not_panics() {
    let g = graph();
    assert!(g.query("SELEKT".into()).is_err());
    assert!(g.definition_of("not an iri> } DROP".into()).is_err());
    assert!(g
        .load_turtle("bad.ttl".into(), "this is not turtle".into())
        .is_err());
}

#[test]
fn dated_filter_on_synthetic_events() {
    let g = graph();
    g.synthesize_events(1000).unwrap(); // 1000 * 15 min = ~10.4 days from 2026-01-01
    let r = g.query(
        "PREFIX vault: <https://pawelkat.github.io/vault-ontology/ns#> PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> \
         SELECT (COUNT(?e) AS ?n) WHERE { ?e vault:at ?t . FILTER(?t >= \"2026-01-02T00:00:00Z\"^^xsd:dateTime && ?t < \"2026-01-03T00:00:00Z\"^^xsd:dateTime) }".into(),
    ).unwrap();
    assert_eq!(r.rows[0][0], "96"); // one day of 15-minute events
}

#[test]
fn sha256_and_md5_functions_link() {
    // spareval pulls md-5/sha1/sha2; a mixed digest 0.10/0.11 lockfile fails to compile. Keep it honest.
    let g = graph();
    let r = g
        .query(
            "SELECT (MD5(\"a\") AS ?m) (SHA256(\"a\") AS ?s) (SHA1(\"a\") AS ?h) WHERE {}".into(),
        )
        .unwrap();
    assert_eq!(r.rows[0][0], "0cc175b9c0f1b6a831c399e269772661");
}

#[cfg(feature = "rocksdb")]
#[test]
fn rocksdb_roundtrip() {
    let dir = std::env::temp_dir().join(format!("vg-test-{}", std::process::id()));
    {
        let g = VaultGraph::open_on_disk(dir.to_string_lossy().into()).unwrap();
        g.load_turtle("t.ttl".into(), TTL.into()).unwrap();
    }
    let g = VaultGraph::open_on_disk(dir.to_string_lossy().into()).unwrap();
    assert_eq!(g.triple_count().unwrap(), 8);
    let _ = std::fs::remove_dir_all(dir);
}

const TTL_B: &str = r#"
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix ex: <http://example.org/> .
ex:a rdfs:label "a" .
ex:b rdfs:label "b" .
"#;

#[test]
fn load_file_counts_replaces_and_removes() {
    let g = VaultGraph::new_in_memory().unwrap();
    let r = g.load_file("Ontology/core.ttl".into(), TTL.into()).unwrap();
    assert_eq!((r.path.as_str(), r.triples), ("Ontology/core.ttl", 8));
    g.load_file("Ontology/other.ttl".into(), TTL_B.into())
        .unwrap();
    let files = g.loaded_files().unwrap();
    let got: Vec<_> = files.iter().map(|f| (f.path.as_str(), f.triples)).collect();
    assert_eq!(got, [("Ontology/core.ttl", 8), ("Ontology/other.ttl", 2)]);
    assert_eq!(g.triple_count().unwrap(), 10);

    // Reloading a changed file replaces its triples (no stale ones, no duplicates).
    let r = g
        .load_file(
            "Ontology/other.ttl".into(),
            "@prefix ex: <http://example.org/> . ex:c ex:p ex:d .".into(),
        )
        .unwrap();
    assert_eq!(r.triples, 1);
    assert_eq!(g.file_triple_count("Ontology/other.ttl".into()).unwrap(), 1);
    assert_eq!(g.triple_count().unwrap(), 9);
    let same = g.load_file("Ontology/core.ttl".into(), TTL.into()).unwrap();
    assert_eq!(same.triples, 8);
    assert_eq!(g.triple_count().unwrap(), 9);

    assert_eq!(g.remove_file("Ontology/other.ttl".into()).unwrap(), 1);
    assert_eq!(g.remove_file("Ontology/other.ttl".into()).unwrap(), 0);
    assert_eq!(g.loaded_files().unwrap().len(), 1);
    assert_eq!(g.triple_count().unwrap(), 8);
}

#[test]
fn load_file_error_keeps_previous_version_and_reports_position() {
    let g = VaultGraph::new_in_memory().unwrap();
    g.load_file("a.ttl".into(), TTL_B.into()).unwrap();
    let e = g
        .load_file(
            "a.ttl".into(),
            "@prefix ex: <http://example.org/> .\nex:a ex:p .\nex:b".into(),
        )
        .unwrap_err();
    let msg = e.to_string();
    assert!(msg.contains("line 2"), "expected a line number in {msg:?}");
    assert_eq!(
        g.file_triple_count("a.ttl".into()).unwrap(),
        2,
        "failed load must not change the store"
    );
    // A never-loaded path that fails leaves no graph behind.
    assert!(g.load_file("b.ttl".into(), "nope".into()).is_err());
    assert_eq!(g.loaded_files().unwrap().len(), 1);
}

#[test]
fn empty_file_and_odd_paths_roundtrip() {
    let g = VaultGraph::new_in_memory().unwrap();
    let odd = "Notes/Über uns #1 100%.ttl";
    let r = g.load_file(odd.into(), "# nothing here\n".into()).unwrap();
    assert_eq!(r.triples, 0);
    let files = g.loaded_files().unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].path, odd);
    // load_turtle shares the graph naming, so its files are listed too.
    g.load_turtle("t.ttl".into(), TTL.into()).unwrap();
    assert!(g
        .loaded_files()
        .unwrap()
        .iter()
        .any(|f| f.path == "t.ttl" && f.triples == 8));
}
