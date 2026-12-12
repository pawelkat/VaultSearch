//! SKOS tag concepts and the separate `suggested` graph.
//!
//! Suggestions are never written into a note's named graph. Queries that use
//! the default graph skip `SUGGESTED_GRAPH`.

use oxigraph::model::{Literal, NamedNode, Quad, Term};

use crate::note::{tag_iri, tag_slug, VAULT_NS, XSD};
use crate::TagSuggestion;

pub const SUGGESTED_GRAPH: &str = "urn:vault:graph/suggested";

pub fn suggestion_quads(items: &[TagSuggestion]) -> Result<Vec<Quad>, String> {
    let graph = oxigraph::model::GraphName::NamedNode(
        NamedNode::new(SUGGESTED_GRAPH).map_err(|e| e.to_string())?,
    );
    let mut quads = Vec::new();
    for item in items {
        let Some(slug) = tag_slug(&item.tag) else {
            return Err(format!("tag {:?} is not a slug", item.tag));
        };
        let tag = NamedNode::new(tag_iri(&slug)).map_err(|e| e.to_string())?;
        let target = NamedNode::new(item.target_iri.as_str())
            .map_err(|e| format!("bad suggestion IRI {:?}: {e}", item.target_iri))?;
        let by = if item.suggested_by.trim().is_empty() {
            "embeddinggemma"
        } else {
            item.suggested_by.trim()
        };
        let score = format!("{:.4}", item.score);
        let dt = NamedNode::new(format!("{XSD}decimal")).map_err(|e| e.to_string())?;
        push(
            &mut quads,
            &graph,
            tag.clone(),
            &format!("{VAULT_NS}suggestedMatch"),
            Term::NamedNode(target),
        )?;
        push(
            &mut quads,
            &graph,
            tag.clone(),
            &format!("{VAULT_NS}score"),
            Term::Literal(Literal::new_typed_literal(score, dt)),
        )?;
        push(
            &mut quads,
            &graph,
            tag,
            &format!("{VAULT_NS}suggestedBy"),
            Term::Literal(Literal::new_simple_literal(by)),
        )?;
    }
    Ok(quads)
}

fn push(
    quads: &mut Vec<Quad>,
    graph: &oxigraph::model::GraphName,
    subject: NamedNode,
    pred: &str,
    object: Term,
) -> Result<(), String> {
    quads.push(Quad::new(
        subject,
        NamedNode::new(pred).map_err(|e| e.to_string())?,
        object,
        graph.clone(),
    ));
    Ok(())
}

pub fn cosine(a: &[f32], b: &[f32]) -> f64 {
    if a.len() != b.len() || a.is_empty() {
        return 0.0;
    }
    let mut dot = 0.0f64;
    let mut na = 0.0f64;
    let mut nb = 0.0f64;
    for (x, y) in a.iter().zip(b.iter()) {
        let x = f64::from(*x);
        let y = f64::from(*y);
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    if na == 0.0 || nb == 0.0 {
        0.0
    } else {
        dot / (na.sqrt() * nb.sqrt())
    }
}

/// Top `k` candidate IRIs by cosine, highest first. Ties keep input order.
pub fn rank_vectors(query: &[f32], cands: &[(String, Vec<f32>)], k: usize) -> Vec<(String, f64)> {
    let mut scored: Vec<(usize, String, f64)> = cands
        .iter()
        .enumerate()
        .map(|(i, (iri, vec))| (i, iri.clone(), cosine(query, vec)))
        .collect();
    scored.sort_by(|a, b| {
        b.2.partial_cmp(&a.2)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.0.cmp(&b.0))
    });
    scored
        .into_iter()
        .take(k)
        .map(|(_, iri, s)| (iri, s))
        .collect()
}

/// SHACL shape for `Ontology/tags.ttl` mappings. The personal file stays in
/// the vault; this shape ships with the crate.
pub fn tags_shacl() -> &'static str {
    include_str!("../shapes/tags.shacl.ttl")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cosine_ranks_the_closer_vector_first() {
        let q = vec![1.0, 0.0];
        let cands = vec![
            ("far".into(), vec![0.0, 1.0]),
            ("near".into(), vec![1.0, 0.1]),
        ];
        let top = rank_vectors(&q, &cands, 1);
        assert_eq!(top[0].0, "near");
        assert!(top[0].1 > 0.9);
    }
}
