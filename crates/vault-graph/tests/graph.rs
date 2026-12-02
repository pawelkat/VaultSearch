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
    let d = g.definition_of("https://pawelkat.github.io/vault-ontology/id/nitro5".into()).unwrap();
    assert_eq!(d.rows.len(), 3);
    assert_eq!(d.rows[0][0], "urn:vault:file:t.ttl");
    let u = g.usages("https://pawelkat.github.io/vault-ontology/ns#Device".into()).unwrap();
    assert_eq!(u.rows.len(), 1); // Laptop subClassOf Device
    let p = g.usages("https://pawelkat.github.io/vault-ontology/ns#vaultNote".into()).unwrap();
    assert_eq!(p.rows.len(), 1);
}

#[test]
fn bad_inputs_are_errors_not_panics() {
    let g = graph();
    assert!(g.query("SELEKT".into()).is_err());
    assert!(g.definition_of("not an iri> } DROP".into()).is_err());
    assert!(g.load_turtle("bad.ttl".into(), "this is not turtle".into()).is_err());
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
    let r = g.query("SELECT (MD5(\"a\") AS ?m) (SHA256(\"a\") AS ?s) (SHA1(\"a\") AS ?h) WHERE {}".into()).unwrap();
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
