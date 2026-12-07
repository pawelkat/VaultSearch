//! Host benchmark: `cargo run --release -p vault-graph [--features rocksdb] --example bench -- <ontology dir> [synthetic events]`
use vault_graph::*;

fn main() {
    let mut args = std::env::args().skip(1);
    let dir = args.next().expect("ontology dir");
    let n: u32 = args.next().map(|s| s.parse().unwrap()).unwrap_or(20_000);
    let mut variants: Vec<(String, std::sync::Arc<VaultGraph>)> =
        vec![("in-memory".into(), VaultGraph::new_in_memory().unwrap())];
    if graph_has_rocksdb() {
        let p = std::env::temp_dir().join(format!("vg-bench-{}", std::process::id()));
        variants.push((
            "rocksdb".into(),
            VaultGraph::open_on_disk(p.to_string_lossy().into()).unwrap(),
        ));
    }
    for (label, g) in variants {
        println!("== {label}: {}", g.variant());
        let r = g.load_dir(dir.clone()).unwrap();
        println!(
            "load ontology: {} files, {} triples, {:.1} ms, errors {:?}",
            r.files, r.triples_added, r.elapsed_ms, r.errors
        );
        println!("rss after ontology: {} kB", g.process_rss_kb());
        let s = g.synthesize_events(n).unwrap();
        println!(
            "synthesize {n} events: +{} triples, {:.1} ms (total {}), rss {} kB",
            s.triples_added,
            s.elapsed_ms,
            g.triple_count().unwrap(),
            g.process_rss_kb()
        );
        for q in graph_bench_queries() {
            // warm once, then median of 5
            let _ = g.query(q.sparql.clone()).unwrap();
            let mut t: Vec<f64> = Vec::new();
            let mut rows = 0;
            for _ in 0..5 {
                let r = g.query(q.sparql.clone()).unwrap();
                rows = r.rows.len();
                t.push(r.elapsed_ms);
            }
            t.sort_by(|a, b| a.partial_cmp(b).unwrap());
            println!(
                "  {:<48} rows {:>4}  median {:.3} ms (cold {:.3})",
                q.name,
                rows,
                t[2],
                g.query(q.sparql.clone()).unwrap().elapsed_ms
            );
        }
        for iri in graph_bench_iris() {
            let d = g.definition_of(iri.clone()).unwrap();
            let u = g.usages(iri.clone()).unwrap();
            println!(
                "  definitionOf {iri}: {} rows {:.3} ms | usages: {} rows {:.3} ms",
                d.rows.len(),
                d.elapsed_ms,
                u.rows.len(),
                u.elapsed_ms
            );
        }
    }
}
