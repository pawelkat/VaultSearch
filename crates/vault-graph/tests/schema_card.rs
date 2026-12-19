use std::path::Path;

use vault_graph::{note_schema_card, VaultGraph};

const PREFIXES: &str = r#"
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .
@prefix zorg: <https://pawelkat.github.io/vault-ontology/zorg#> .
"#;

const ONT: &str = r#"
vault:Thing0 a owl:Class .
vault:Device a owl:Class ; rdfs:subClassOf vault:Thing0 .
vault:Host a owl:Class ; rdfs:subClassOf vault:Device .
zorg:Laptop a owl:Class ; rdfs:subClassOf vault:Device, zorg:Computer .
zorg:Computer a owl:Class .
vault:Project a owl:Class .

vault:deviceId a owl:DatatypeProperty, owl:FunctionalProperty ;
    rdfs:domain vault:Device ; rdfs:range xsd:string .
vault:ip a owl:DatatypeProperty ; rdfs:domain vault:Device ; rdfs:range xsd:string .
vault:os a owl:DatatypeProperty, owl:FunctionalProperty ; rdfs:domain vault:Host ; rdfs:range xsd:string .
vault:runsOn a owl:ObjectProperty, owl:FunctionalProperty ; rdfs:domain vault:Host ; rdfs:range vault:Device .
vault:since a owl:DatatypeProperty ; rdfs:domain vault:Host ; rdfs:range xsd:date .
vault:ready a owl:DatatypeProperty ; rdfs:domain vault:Host ; rdfs:range xsd:boolean .
vault:cores a owl:DatatypeProperty ; rdfs:domain vault:Host ; rdfs:range xsd:positiveInteger .
vault:weight a owl:DatatypeProperty ; rdfs:domain vault:Host ; rdfs:range xsd:decimal .

vault:reservedFor a owl:ObjectProperty, owl:FunctionalProperty ;
    rdfs:domain vault:Device ;
    rdfs:range [ a owl:Class ; owl:unionOf ( vault:Device vault:Project ) ] .
vault:hostedOn a owl:ObjectProperty ;
    rdfs:domain [ a owl:Class ; owl:unionOf ( vault:Host zorg:Laptop ) ] ;
    rdfs:range vault:Device .

vault:UsageStatus a owl:Class .
vault:UsageNew a vault:UsageStatus, owl:NamedIndividual .
vault:UsageSpare a vault:UsageStatus, owl:NamedIndividual .
"#;

fn ttl(body: &str) -> String {
    format!("{PREFIXES}{body}")
}

fn graph_with(body: &str) -> std::sync::Arc<VaultGraph> {
    let g = VaultGraph::new_in_memory().unwrap();
    g.load_file("Ontology/ontology/test.ttl".into(), ttl(body))
        .unwrap();
    g
}

fn line<'a>(card: &'a str, class: &str) -> &'a str {
    card.lines()
        .find(|l| l.split_whitespace().next() == Some(class))
        .unwrap_or_else(|| panic!("no line for {class} in\n{card}"))
}

#[test]
fn generates_parents_properties_unions_and_enums() {
    let g = graph_with(ONT);
    let card = g.schema_card_model().unwrap();
    assert_eq!(card.source, "ontology");
    let text = card.text();
    assert_eq!(
        line(&text, "Device"),
        "Device < Thing0 : deviceId str, ip* str, reservedFor Device|Project"
    );
    assert_eq!(
        line(&text, "Host"),
        "Host < Device : cores* int, hostedOn* Device, os str, ready* bool, runsOn Device, since* date, weight* num"
    );
    // Multiple parents, and a union domain puts hostedOn on zorg:Laptop too.
    assert_eq!(
        line(&text, "zorg:Laptop"),
        "zorg:Laptop < Device, zorg:Computer : hostedOn* Device"
    );
    assert_eq!(
        line(&text, "UsageStatus"),
        "UsageStatus : = UsageNew, UsageSpare"
    );
    // Note vocabulary kept from the built-in card.
    assert!(line(&text, "Note").starts_with("Note < Doc : title str"));
    assert!(text.contains("Tag ~ broader Tag"));
}

#[test]
fn falls_back_to_builtin_card_without_ontology() {
    let g = VaultGraph::new_in_memory().unwrap();
    let card = g.schema_card_model().unwrap();
    assert_eq!(card.source, "builtin");
    assert_eq!(card.text(), note_schema_card());

    // Notes alone do not count as ontology.
    g.load_note("Notes/A.md".into(), "---\ntype: Note\n---\n# A\n".into())
        .unwrap();
    assert_eq!(g.schema_card_model().unwrap().source, "builtin");
}

#[test]
fn cache_hits_and_invalidates_on_ttl_change_and_removal() {
    let g = graph_with(ONT);
    let first = g.schema_card().unwrap();
    assert_eq!(g.schema_card_builds(), 1);
    assert_eq!(g.schema_card().unwrap(), first);
    let _ = g.schema_card_model().unwrap();
    assert_eq!(g.schema_card_builds(), 1, "cached");

    // A markdown note does not invalidate.
    g.load_note("Notes/B.md".into(), "# B\n".into()).unwrap();
    let _ = g.schema_card().unwrap();
    assert_eq!(g.schema_card_builds(), 1, "note load keeps the cache");

    // Reload of a changed Turtle file.
    let changed = format!(
        "{ONT}\nvault:extra a owl:DatatypeProperty ; rdfs:domain vault:Project ; rdfs:range xsd:string .\n"
    );
    g.load_file("Ontology/ontology/test.ttl".into(), ttl(&changed))
        .unwrap();
    let second = g.schema_card().unwrap();
    assert_eq!(g.schema_card_builds(), 2);
    assert!(line(&second, "Project").contains("extra* str"), "{second}");

    // New Turtle file.
    g.load_file(
        "Ontology/ontology/more.ttl".into(),
        ttl("vault:Gadget a owl:Class ."),
    )
    .unwrap();
    let third = g.schema_card().unwrap();
    assert_eq!(g.schema_card_builds(), 3);
    assert!(third.lines().any(|l| l == "Gadget"), "{third}");

    // Removal.
    g.remove_file("Ontology/ontology/more.ttl".into()).unwrap();
    let fourth = g.schema_card().unwrap();
    assert_eq!(g.schema_card_builds(), 4);
    assert!(!fourth.lines().any(|l| l == "Gadget"));

    // Removing the last ontology file falls back to the built-in card.
    g.remove_file("Ontology/ontology/test.ttl".into()).unwrap();
    assert_eq!(g.schema_card_model().unwrap().source, "builtin");

    // Snapshot restore invalidates too.
    g.load_file("Ontology/ontology/test.ttl".into(), ttl(ONT))
        .unwrap();
    let snap = g.snapshot().unwrap();
    let fresh = VaultGraph::new_in_memory().unwrap();
    assert_eq!(fresh.schema_card_model().unwrap().source, "builtin");
    fresh.restore(snap).unwrap();
    assert_eq!(fresh.schema_card_model().unwrap().source, "ontology");
    assert!(fresh
        .schema_card()
        .unwrap()
        .contains("UsageStatus : = UsageNew"));
}

#[test]
fn filters_by_class_and_keyword_keep_parents() {
    let g = graph_with(ONT);
    let by_class = g.schema_card_filtered(vec!["host".into()], None).unwrap();
    let names: Vec<&str> = by_class.classes.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, vec!["Device", "Host", "Thing0"]);

    let by_kw = g
        .schema_card_filtered(Vec::new(), Some("RESERVEDFOR".into()))
        .unwrap();
    let text = by_kw.text();
    assert!(text.contains("Device <"), "{text}");
    assert!(!text.contains("UsageStatus"), "{text}");

    // Keyword matching an enum individual.
    let by_ind = g
        .schema_card_filtered(Vec::new(), Some("usagespare".into()))
        .unwrap();
    assert_eq!(by_ind.classes.len(), 1);
    assert_eq!(by_ind.classes[0].name, "UsageStatus");

    let none = g
        .schema_card_filtered(vec!["NoSuchClass".into()], None)
        .unwrap();
    assert!(none.classes.is_empty());
    assert_eq!(none.text(), "");
}

fn load_dir_ttl(g: &VaultGraph, root: &Path, dir: &Path) {
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            load_dir_ttl(g, root, &p);
        } else if p.extension().is_some_and(|x| x == "ttl") {
            let rel = format!("Ontology/{}", p.strip_prefix(root).unwrap().display());
            g.load_file(rel, std::fs::read_to_string(&p).unwrap())
                .unwrap();
        }
    }
}

#[test]
fn real_vault_ontology_card() {
    let root = Path::new("/home/box/Obsidian/Vault/Ontology");
    if !root.is_dir() {
        eprintln!("real vault ontology not present; skipped");
        return;
    }
    let g = VaultGraph::new_in_memory().unwrap();
    load_dir_ttl(&g, root, root);
    let card = g.schema_card_model().unwrap();
    assert_eq!(card.source, "ontology");
    let text = card.text();
    let device = line(&text, "Device");
    assert!(device.starts_with("Device < saref:Device : "), "{device}");
    assert!(device.contains("deviceId str"), "{device}");
    let inv = line(&text, "InventoryItem");
    assert!(inv.starts_with("InventoryItem < Device : "), "{inv}");
    assert!(inv.contains("reservedFor Device|Project"), "{inv}");
    assert!(inv.contains("usageStatus UsageStatus"), "{inv}");
    assert!(line(&text, "UsageStatus").contains("= Usage"), "{text}");
    // Union domain: ready is declared for zorg:AskProvider and zorg:SearchIndex.
    assert!(line(&text, "zorg:SearchIndex").contains("ready bool"));
    assert!(line(&text, "zorg:AskProvider").contains("ready bool"));
    assert!(card.classes.len() > 140, "{}", card.classes.len());
    eprintln!(
        "real card: classes={} props={} chars={} lines={}",
        card.classes.len(),
        card.property_count,
        text.chars().count(),
        text.lines().count()
    );

    let f = g
        .schema_card_filtered(Vec::new(), Some("worker".into()))
        .unwrap();
    assert!(f.classes.len() < card.classes.len());
    assert!(f.classes.iter().any(|c| c.name == "Worker"));
}
