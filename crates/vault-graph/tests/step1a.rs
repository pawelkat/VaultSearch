use vault_graph::*;

const NS: &str = "https://pawelkat.github.io/vault-ontology/ns#";
const ID: &str = "https://pawelkat.github.io/vault-ontology/id/";

fn rows(g: &VaultGraph, q: &str) -> Vec<Vec<String>> {
    g.query(q.into()).unwrap().rows
}

fn objects(g: &VaultGraph, s: &str, p: &str) -> Vec<String> {
    let mut v: Vec<String> = rows(g, &format!("SELECT ?o WHERE {{ <{s}> <{NS}{p}> ?o }}"))
        .into_iter()
        .map(|r| r[0].clone())
        .collect();
    v.sort();
    v.dedup();
    v
}

fn note(path: &str) -> String {
    format!("urn:vault:note:{}", path.replace(' ', "%20"))
}

const AGENT: &str = r#"---
iri: https://pawelkat.github.io/vault-ontology/id/agent-towerx-coding-agent   # this note's own id
type: Agent
host: "[[TowerX]]"
host_id: vid:towerx
projects:
  - "[[VaultTune]]"
  - "[[VaultHomeDisp]]"
projects_ids:
  - vid:project-vaulttune
  - vid:project-vaulthomedisp
release_id: vid:vaultsearch-0.1.0
status: active
project: VaultGraph
---
# Coding agent
See [[Nitro 5]] and [[Inventory/Computer/TowerX]].
"#;

fn load_fixture(g: &VaultGraph) {
    g.load_note(
        "Inventory/Computer/TowerX.md".into(),
        "---\niri: https://pawelkat.github.io/vault-ontology/id/towerx\n---\n# TowerX\n".into(),
    )
    .unwrap();
    g.load_note(
        "Notes/VaultTune.md".into(),
        "---\niri: vid:project-vaulttune\n---\n# VaultTune\n".into(),
    )
    .unwrap();
    g.load_note(
        "Notes/VaultHomeDisp.md".into(),
        "---\naliases:\n  - VHDisp\n---\n# VaultHome Display\n".into(),
    )
    .unwrap();
    g.load_note("Agents/Coding agent.md".into(), AGENT.into())
        .unwrap();
}

#[test]
fn iri_frontmatter_links_ids_and_id_only_references() {
    let g = VaultGraph::new_in_memory().unwrap();
    load_fixture(&g);
    let agent = note("Agents/Coding agent.md");
    // iri: with an inline comment, full IRI
    assert_eq!(
        objects(&g, &agent, "stableId"),
        [format!("{ID}agent-towerx-coding-agent")]
    );
    // CURIE in iri: is accepted too
    assert_eq!(
        objects(&g, &note("Notes/VaultTune.md"), "stableId"),
        [format!("{ID}project-vaulttune")]
    );
    // raw frontmatter relation as written
    assert_eq!(objects(&g, &agent, "host"), ["urn:vault:link:TowerX"]);
    // built-ins unchanged
    assert_eq!(objects(&g, &agent, "status"), ["active"]);
    assert_eq!(objects(&g, &agent, "project"), ["VaultGraph"]);
    // id-only reference
    assert!(objects(&g, &agent, "release").contains(&format!("{ID}vaultsearch-0.1.0")));

    let report = g.resolve_links().unwrap();
    assert!(report.mismatches.is_empty(), "{:?}", report.mismatches);
    let towerx = note("Inventory/Computer/TowerX.md");
    let host = objects(&g, &agent, "host");
    assert!(host.contains(&towerx), "{host:?}");
    assert!(host.contains(&format!("{ID}towerx")), "{host:?}");
    let projects = objects(&g, &agent, "projects");
    assert!(
        projects.contains(&note("Notes/VaultTune.md")),
        "{projects:?}"
    );
    assert!(
        projects.contains(&format!("{ID}project-vaulttune")),
        "{projects:?}"
    );
    assert!(
        projects.contains(&format!("{ID}project-vaulthomedisp")),
        "{projects:?}"
    );

    // body links: bare [[Nitro 5]] unresolved here, path link resolved to the note + vid
    let links = objects(&g, &agent, "linksTo");
    assert!(links.contains(&towerx), "{links:?}");
    assert!(links.contains(&format!("{ID}towerx")), "{links:?}");
    assert!(
        links.contains(&"urn:vault:link:Nitro%205".to_string())
            || links.iter().any(|l| l.starts_with("urn:vault:link:Nitro")),
        "{links:?}"
    );
    assert!(g.link_mismatches().is_empty());
}

#[test]
fn load_order_does_not_matter_and_renames_fall_back_to_the_id() {
    let a = VaultGraph::new_in_memory().unwrap();
    load_fixture(&a);
    a.resolve_links().unwrap();
    let b = VaultGraph::new_in_memory().unwrap();
    b.load_note("Agents/Coding agent.md".into(), AGENT.into())
        .unwrap();
    b.load_note(
        "Notes/VaultHomeDisp.md".into(),
        "# VaultHome Display\n".into(),
    )
    .unwrap();
    b.load_note(
        "Notes/VaultTune.md".into(),
        "---\niri: vid:project-vaulttune\n---\n# VaultTune\n".into(),
    )
    .unwrap();
    b.load_note(
        "Inventory/Computer/TowerX.md".into(),
        "---\niri: https://pawelkat.github.io/vault-ontology/id/towerx\n---\n# TowerX\n".into(),
    )
    .unwrap();
    b.resolve_links().unwrap();
    let agent = note("Agents/Coding agent.md");
    assert_eq!(objects(&a, &agent, "host"), objects(&b, &agent, "host"));

    // Renamed target: the wikilink no longer finds a note, the id still names the entity.
    let c = VaultGraph::new_in_memory().unwrap();
    c.load_note(
        "Agents/A.md".into(),
        "---\nhost: \"[[Old Tower]]\"\nhost_id: vid:towerx\n---\n".into(),
    )
    .unwrap();
    let r = c.resolve_links().unwrap();
    assert!(r.mismatches.is_empty(), "{:?}", r.mismatches);
    assert!(objects(&c, &note("Agents/A.md"), "host").contains(&format!("{ID}towerx")));
}

#[test]
fn mismatches_are_reported_and_never_fail_a_load() {
    let g = VaultGraph::new_in_memory().unwrap();
    g.load_note(
        "Inventory/TowerX.md".into(),
        "---\niri: vid:towerx\n---\n".into(),
    )
    .unwrap();
    g.load_note(
        "Inventory/Nitro5.md".into(),
        "---\niri: vid:nitro5\n---\n".into(),
    )
    .unwrap();
    g.load_note(
        "Notes/Bad.md".into(),
        concat!(
            "---\n",
            "iri: zorg:bad\n",
            "host: \"[[TowerX]]\"\n",
            "host_id: vid:nitro5\n",
            "projects:\n  - \"[[A]]\"\n  - \"[[B]]\"\n",
            "projects_ids:\n  - vid:a\n",
            "device_id: vid:a b\n",
            "owner_id: towerx\n",
            "vendor_id: https://\n",
            "---\n",
        )
        .into(),
    )
    .unwrap();
    let r = g.resolve_links().unwrap();
    let kinds: Vec<(String, String)> = r
        .mismatches
        .iter()
        .map(|m| (m.key.clone(), m.kind.clone()))
        .collect();
    for want in [
        ("iri", "unknown-prefix"),
        ("host", "link-id-mismatch"),
        ("projects", "list-length-mismatch"),
        ("device", "malformed-id"),
        ("owner", "malformed-id"),
        ("vendor", "malformed-id"),
    ] {
        assert!(
            kinds.iter().any(|(k, kind)| k == want.0 && kind == want.1),
            "missing {want:?} in {:?}",
            r.mismatches
        );
    }
    assert!(
        r.mismatches.iter().all(|m| m.path == "Notes/Bad.md"),
        "{:?}",
        r.mismatches
    );
    assert_eq!(g.link_mismatches(), r.mismatches);

    // fixing the note clears its problems
    g.load_note(
        "Notes/Bad.md".into(),
        "---\nhost: \"[[TowerX]]\"\nhost_id: vid:towerx\n---\n".into(),
    )
    .unwrap();
    let r = g.resolve_links().unwrap();
    assert!(r.mismatches.is_empty(), "{:?}", r.mismatches);
    g.remove_file("Notes/Bad.md".into()).unwrap();
    assert!(g.resolve_links().unwrap().mismatches.is_empty());
}

#[test]
fn chip_sparql_matches_resolved_body_and_frontmatter_links() {
    let g = VaultGraph::new_in_memory().unwrap();
    g.load_file(
        "Ontology/tags.ttl".into(),
        "@prefix skos: <http://www.w3.org/2004/02/skos/core#> .\n@prefix tag: <https://pawelkat.github.io/vault-ontology/tag/> .\n@prefix vid: <https://pawelkat.github.io/vault-ontology/id/> .\ntag:nitro5 a skos:Concept ; skos:exactMatch vid:nitro5 .\n".into(),
    )
    .unwrap();
    g.load_note(
        "Inventory/Computer/nitro5.md".into(),
        "---\niri: https://pawelkat.github.io/vault-ontology/id/nitro5\n---\n# Nitro5\n".into(),
    )
    .unwrap();
    g.load_note("Notes/Body.md".into(), "Runs on [[nitro5]].\n".into())
        .unwrap();
    g.load_note(
        "Notes/Front.md".into(),
        "---\nhost: \"[[nitro5]]\"\nhost_id: vid:nitro5\n---\n".into(),
    )
    .unwrap();
    g.load_note("Notes/Other.md".into(), "Nothing here.\n".into())
        .unwrap();
    let chip = chip_sparql("nitro5").unwrap();
    let before = rows(&g, &chip);
    assert!(
        before.is_empty(),
        "unresolved links must not match yet: {before:?}"
    );
    g.resolve_links().unwrap();
    let mut hits: Vec<String> = rows(&g, &chip).into_iter().map(|r| r[1].clone()).collect();
    hits.sort();
    assert_eq!(hits, ["Body", "Front"], "{hits:?}");
}

#[test]
fn vault_note_in_instances_gives_a_stable_id_without_iri_frontmatter() {
    let g = VaultGraph::new_in_memory().unwrap();
    g.load_file(
        "Ontology/instances/devices.ttl".into(),
        "@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .\n@prefix vid: <https://pawelkat.github.io/vault-ontology/id/> .\nvid:nitro5 vault:vaultNote \"Inventory/Computer/nitro5.md\" .\n".into(),
    )
    .unwrap();
    g.load_note("Inventory/Computer/nitro5.md".into(), "# nitro5\n".into())
        .unwrap();
    g.load_note("Notes/N.md".into(), "See [[nitro5]].\n".into())
        .unwrap();
    g.resolve_links().unwrap();
    let links = objects(&g, &note("Notes/N.md"), "linksTo");
    assert!(links.contains(&format!("{ID}nitro5")), "{links:?}");
    assert!(
        links.contains(&note("Inventory/Computer/nitro5.md")),
        "{links:?}"
    );
}

#[test]
fn snapshot_round_trip_keeps_resolution_and_mismatches() {
    let g = VaultGraph::new_in_memory().unwrap();
    load_fixture(&g);
    g.load_note("Notes/Bad.md".into(), "---\nhost_id: zorg:x\n---\n".into())
        .unwrap();
    let r = g.resolve_links().unwrap();
    assert_eq!(r.mismatches.len(), 1, "{:?}", r.mismatches);
    let snap = g.snapshot().unwrap();
    let bytes = encode_snapshot_file(&snap);
    let g2 = VaultGraph::new_in_memory().unwrap();
    g2.restore(decode_snapshot_file(&bytes).unwrap()).unwrap();
    let agent = note("Agents/Coding agent.md");
    assert_eq!(objects(&g, &agent, "host"), objects(&g2, &agent, "host"));
    assert_eq!(g.triple_count().unwrap(), g2.triple_count().unwrap());
    assert_eq!(g2.link_mismatches(), r.mismatches);
    // resolving again is idempotent
    let again = g2.resolve_links().unwrap();
    assert_eq!(again.triples, r.triples);
}

#[test]
fn ambiguous_bare_links_are_reported_not_guessed() {
    let g = VaultGraph::new_in_memory().unwrap();
    g.load_note("Notes/Dup.md".into(), "# a\n".into()).unwrap();
    g.load_note("Archive/Dup.md".into(), "# b\n".into())
        .unwrap();
    g.load_note("Notes/Src.md".into(), "[[Dup]]\n".into())
        .unwrap();
    let r = g.resolve_links().unwrap();
    assert!(
        r.mismatches.iter().any(|m| m.kind == "ambiguous-link"),
        "{:?}",
        r.mismatches
    );
    let links = objects(&g, &note("Notes/Src.md"), "linksTo");
    assert_eq!(links, ["urn:vault:link:Dup"]);
}
