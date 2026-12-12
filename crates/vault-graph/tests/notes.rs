use vault_graph::*;

const NOTE: &str = r#"---
type: plan
date: 2026-12-02
created: 2026-12-02T10:00:00Z
tags: [vaultgraph, ontology]
status: proposed
project: VaultGraph
about: "[[VaultHome]]"
---

# VaultGraph plan

See [[VaultHome]] and #sparql in [[Notes/VaultSearch]].

```
#not-a-tag
```
"#;

#[test]
fn note_round_trip_keeps_tags_links_dates_and_drops_suggestions_from_default() {
    let g = VaultGraph::new_in_memory().unwrap();
    let report = g
        .load_note("Notes/VaultGraph plan.md".into(), NOTE.into())
        .unwrap();
    assert!(report.triples > 5, "{}", report.triples);
    let hash = g.file_hash("Notes/VaultGraph plan.md".into()).unwrap();
    assert_eq!(hash.len(), 64);

    let title = g
        .query(
            "PREFIX vault: <https://pawelkat.github.io/vault-ontology/ns#> \
             SELECT ?t ?d ?s WHERE { ?n vault:title ?t ; vault:date ?d ; vault:status ?s }"
                .into(),
        )
        .unwrap();
    assert_eq!(title.rows.len(), 1, "{:?}", title.rows);
    assert_eq!(title.rows[0][0], "VaultGraph plan");
    assert_eq!(title.rows[0][1], "2026-12-02");
    assert_eq!(title.rows[0][2], "proposed");

    let tags = g
        .query(
            "PREFIX vault: <https://pawelkat.github.io/vault-ontology/ns#> \
             PREFIX skos: <http://www.w3.org/2004/02/skos/core#> \
             SELECT ?l WHERE { ?n vault:hasTag ?t . ?t a skos:Concept ; skos:prefLabel ?l } ORDER BY ?l"
                .into(),
        )
        .unwrap();
    let labels: Vec<_> = tags.rows.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(
        labels,
        ["ontology", "sparql", "vaultgraph"],
        "fence tag must be absent: {labels:?}"
    );

    let links = g
        .query(
            "PREFIX vault: <https://pawelkat.github.io/vault-ontology/ns#> \
             SELECT ?o WHERE { ?n vault:linksTo ?o } ORDER BY ?o"
                .into(),
        )
        .unwrap();
    assert!(
        links
            .rows
            .iter()
            .any(|r| r[0].contains("Notes/VaultSearch.md")),
        "{:?}",
        links.rows
    );
    assert!(
        links.rows.iter().any(|r| r[0].contains("urn:vault:link:")),
        "{:?}",
        links.rows
    );

    g.replace_tag_suggestions(vec![TagSuggestion {
        tag: "sparql".into(),
        target_iri: "https://pawelkat.github.io/vault-ontology/ns#Query".into(),
        score: 0.82,
        suggested_by: "embeddinggemma".into(),
    }])
    .unwrap();
    let leaked = g
        .query(
            "PREFIX vault: <https://pawelkat.github.io/vault-ontology/ns#> \
             SELECT ?s WHERE { ?s vault:score ?o }"
                .into(),
        )
        .unwrap();
    assert!(
        leaked.rows.is_empty(),
        "suggestions leaked: {:?}",
        leaked.rows
    );
    let hidden = g
        .query(format!(
            "SELECT ?s WHERE {{ GRAPH <{SUGGESTED_GRAPH}> {{ ?s ?p ?o }} }}"
        ))
        .unwrap();
    assert!(!hidden.rows.is_empty());

    let snap = g.snapshot().unwrap();
    let bytes = encode_snapshot_file(&snap);
    let back = decode_snapshot_file(&bytes).unwrap();
    let g2 = VaultGraph::new_in_memory().unwrap();
    g2.restore(back).unwrap();
    assert_eq!(
        g2.file_hash("Notes/VaultGraph plan.md".into()).as_deref(),
        Some(hash.as_str())
    );
    let again = g2
        .query(
            "PREFIX vault: <https://pawelkat.github.io/vault-ontology/ns#> \
             SELECT ?t WHERE { ?n vault:title ?t }"
                .into(),
        )
        .unwrap();
    assert_eq!(again.rows[0][0], "VaultGraph plan");

    assert!(g2.remove_file("Notes/VaultGraph plan.md".into()).unwrap() > 0);
    assert!(g2.file_hash("Notes/VaultGraph plan.md".into()).is_none());
    assert!(g2.loaded_files().unwrap().is_empty());
}

#[test]
fn daily_note_takes_its_date_from_the_filename_and_people_are_persons() {
    let g = VaultGraph::new_in_memory().unwrap();
    g.load_note("Daily/2026-12-07.md".into(), "# day\n".into())
        .unwrap();
    g.load_note("People/Ada.md".into(), "# Ada\n".into())
        .unwrap();
    let rows = g
        .query(
            "PREFIX vault: <https://pawelkat.github.io/vault-ontology/ns#> \
             SELECT ?p ?d WHERE { ?n vault:path ?p ; vault:date ?d }"
                .into(),
        )
        .unwrap();
    assert_eq!(rows.rows[0][1], "2026-12-07");
    let person = g
        .query(
            "PREFIX vault: <https://pawelkat.github.io/vault-ontology/ns#> \
             ASK { ?n a vault:Person ; vault:title \"Ada\" }"
                .into(),
        )
        .unwrap();
    assert_eq!(person.rows[0][0], "true");
}

#[test]
fn question_cache_and_schema_card() {
    let g = VaultGraph::new_in_memory().unwrap();
    assert!(g.cached_question("Which notes?".into()).is_none());
    g.remember_question("Which notes?".into(), r#"{"find":"Note"}"#.into());
    assert_eq!(
        g.cached_question("  which   notes? ".into()).as_deref(),
        Some(r#"{"find":"Note"}"#)
    );
    assert!(note_schema_card().contains("Note < Doc"));
    assert!(tags_shacl().contains("TagMappingShape"));
}
