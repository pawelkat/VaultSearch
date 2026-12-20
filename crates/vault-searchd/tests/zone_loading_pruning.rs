//! Zone-aware instance partitioning and pruning tests for `vault-searchd`.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Child, Command};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

const PFX: &str = "\
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .\n\
@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .\n\
@prefix vid: <https://pawelkat.github.io/vault-ontology/id/> .\n";

struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct MockEmbedder {
    url: String,
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl MockEmbedder {
    fn start(dim: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let handle = std::thread::spawn(move || {
            while !flag.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                        let mut buf = Vec::new();
                        let mut tmp = [0u8; 4096];
                        let mut content_len: usize = 0;
                        let mut header_end: Option<usize> = None;
                        while let Ok(n) = stream.read(&mut tmp) {
                            if n == 0 {
                                break;
                            }
                            buf.extend_from_slice(&tmp[..n]);
                            if header_end.is_none() {
                                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                    header_end = Some(pos + 4);
                                    let hdr = String::from_utf8_lossy(&buf[..pos]);
                                    for line in hdr.lines() {
                                        if let Some((k, v)) = line.split_once(':') {
                                            if k.eq_ignore_ascii_case("content-length") {
                                                content_len = v.trim().parse().unwrap_or(0);
                                            }
                                        }
                                    }
                                }
                            }
                            if let Some(he) = header_end {
                                if buf.len() >= he + content_len {
                                    break;
                                }
                            }
                        }
                        let body_slice = header_end.map(|he| &buf[he..]).unwrap_or(&[]);
                        let req: Value = serde_json::from_slice(body_slice).unwrap_or(json!({}));
                        let count = match &req["input"] {
                            Value::Array(a) => a.len(),
                            Value::String(_) => 1,
                            _ => 1,
                        };
                        let mut vec = vec![0.0f32; dim];
                        vec[0] = 1.0;
                        let data: Vec<Value> = (0..count)
                            .map(|i| json!({"index": i, "embedding": vec}))
                            .collect();
                        let resp_body = json!({"data": data}).to_string();
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            resp_body.len(),
                            resp_body
                        );
                        let _ = stream.write_all(resp.as_bytes());
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            url: format!("http://{addr}/v1/embeddings"),
            stop,
            handle: Some(handle),
        }
    }
}

impl Drop for MockEmbedder {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn call(socket: &Path, req: Value) -> Value {
    let mut s = UnixStream::connect(socket).unwrap();
    s.write_all(format!("{req}\n").as_bytes()).unwrap();
    let mut line = String::new();
    BufReader::new(s).read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

fn start_daemon(vault: &Path, index: &Path, socket: &Path, embed_url: &str, watch: bool) -> Daemon {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_vault-searchd"));
    cmd.args(["serve", "--vault"])
        .arg(vault)
        .arg("--index")
        .arg(index)
        .arg("--socket")
        .arg(socket)
        .args(["--dim", "8", "--embed-url", embed_url]);
    if watch {
        cmd.args(["--watch-debounce-ms", "80"]);
    } else {
        cmd.arg("--no-watch");
    }
    let child = cmd.stderr(std::process::Stdio::null()).spawn().unwrap();
    let d = Daemon(child);
    let t0 = Instant::now();
    while UnixStream::connect(socket).is_err() {
        assert!(
            t0.elapsed() < Duration::from_secs(20),
            "daemon did not bind socket"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    d
}

fn sparql_labels(socket: &Path) -> Vec<String> {
    let r = call(
        socket,
        json!({
            "op": "sparql",
            "query": "PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#> SELECT ?l WHERE { ?s rdfs:label ?l } ORDER BY ?l"
        }),
    );
    assert_eq!(r["ok"], true, "{r}");
    r["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row[0].as_str().unwrap().to_string())
        .collect()
}

fn search_paths(socket: &Path, query: &str) -> Vec<String> {
    let r = call(socket, json!({"op": "search", "query": query, "k": 10}));
    assert_eq!(r["ok"], true, "{r}");
    r["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["path"].as_str().unwrap().to_string())
        .collect()
}

#[test]
fn partitioned_instances_and_pruning_across_live_reindex_and_offline_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let vault = tmp.path().join("vault");
    let index = tmp.path().join("index.db");
    let socket = tmp.path().join("search.sock");

    std::fs::create_dir_all(vault.join("Ontology/instances/shared")).unwrap();
    std::fs::create_dir_all(vault.join("Ontology/instances/zones/pawel")).unwrap();
    std::fs::create_dir_all(vault.join("Ontology/instances/zones/simon-infra")).unwrap();
    std::fs::create_dir_all(vault.join("Notes")).unwrap();

    std::fs::write(
        vault.join("Ontology/instances/flat.ttl"),
        format!("{PFX}vid:flat a vault:Device ; rdfs:label \"Flat Instance\" .\n"),
    )
    .unwrap();
    std::fs::write(
        vault.join("Ontology/instances/shared/core.ttl"),
        format!("{PFX}vid:shared a vault:Device ; rdfs:label \"Shared Instance\" .\n"),
    )
    .unwrap();
    std::fs::write(
        vault.join("Ontology/instances/zones/pawel/private.ttl"),
        format!("{PFX}vid:pawel a vault:Device ; rdfs:label \"Pawel Zone Instance\" .\n"),
    )
    .unwrap();
    std::fs::write(
        vault.join("Ontology/instances/zones/simon-infra/box.ttl"),
        format!("{PFX}vid:simon a vault:Device ; rdfs:label \"Simon Zone Instance\" .\n"),
    )
    .unwrap();
    std::fs::write(
        vault.join("Notes/Public.md"),
        "# Public Note\nShared content visible everywhere.\n",
    )
    .unwrap();
    std::fs::write(
        vault.join("Notes/Secret.md"),
        "# Secret Note\nRestricted pawel-only content.\n",
    )
    .unwrap();

    let embedder = MockEmbedder::start(8);
    let daemon = start_daemon(&vault, &index, &socket, &embedder.url, false);

    // Trigger a synchronous reindex so embeddings and graph are both populated.
    let re = call(&socket, json!({"op": "reindex"}));
    assert_eq!(re["ok"], true, "{re}");
    assert_eq!(re["notes"], 2, "{re}");

    // All 4 instance partitions loaded.
    assert_eq!(
        sparql_labels(&socket),
        vec![
            "Flat Instance",
            "Pawel Zone Instance",
            "Shared Instance",
            "Simon Zone Instance",
        ]
    );
    let hits = search_paths(&socket, "content");
    assert!(hits.contains(&"Notes/Secret.md".to_string()), "{hits:?}");
    assert!(hits.contains(&"Notes/Public.md".to_string()), "{hits:?}");

    // 1. Live narrowing: remove Secret.md and zones/pawel/private.ttl, then reindex.
    std::fs::remove_file(vault.join("Notes/Secret.md")).unwrap();
    std::fs::remove_file(vault.join("Ontology/instances/zones/pawel/private.ttl")).unwrap();
    let re2 = call(&socket, json!({"op": "reindex"}));
    assert_eq!(re2["ok"], true, "{re2}");
    assert_eq!(re2["notes"], 1, "{re2}");

    assert_eq!(
        sparql_labels(&socket),
        vec!["Flat Instance", "Shared Instance", "Simon Zone Instance"]
    );
    assert_eq!(search_paths(&socket, "restricted"), vec!["Notes/Public.md"]);

    // 2. Stop daemon, simulate offline narrowing (remove Public.md and zones/simon-infra/box.ttl),
    //    and restart with an UNREACHABLE embedder to prove startup reconciliation prunes both
    //    the persisted N-Quads snapshot and the SQLite search index without needing the embedder.
    drop(daemon);
    std::fs::remove_file(vault.join("Notes/Public.md")).unwrap();
    std::fs::remove_file(vault.join("Ontology/instances/zones/simon-infra/box.ttl")).unwrap();

    let daemon2 = start_daemon(
        &vault,
        &index,
        &socket,
        "http://127.0.0.1:9/v1/embeddings",
        false,
    );
    // Immediately upon socket ready: stale triples and notes must already be gone.
    assert_eq!(
        sparql_labels(&socket),
        vec!["Flat Instance", "Shared Instance"]
    );
    let st = call(&socket, json!({"op": "status"}));
    assert_eq!(st["ok"], true, "{st}");
    assert_eq!(st["notes"], 0, "stale note lingered in SQLite: {st}");
    assert_eq!(st["chunks"], 0, "stale chunk lingered in SQLite: {st}");
    drop(daemon2);

    // 3. Verify persisted N-Quads snapshot on disk itself no longer holds the pruned triples.
    let snap_path = tmp.path().join("index.db.vault-graph");
    let snap_text = std::fs::read_to_string(&snap_path).unwrap();
    assert!(!snap_text.contains("Pawel Zone Instance"));
    assert!(!snap_text.contains("Simon Zone Instance"));
    assert!(!snap_text.contains("Secret Note"));
    assert!(!snap_text.contains("Public Note"));
}

#[test]
fn watcher_reacts_to_zone_ttl_create_and_remove() {
    let tmp = tempfile::tempdir().unwrap();
    let vault = tmp.path().join("vault");
    let index = tmp.path().join("index.db");
    let socket = tmp.path().join("watch.sock");

    std::fs::create_dir_all(vault.join("Ontology/instances/zones/pawel")).unwrap();
    let _daemon = start_daemon(
        &vault,
        &index,
        &socket,
        "http://127.0.0.1:9/v1/embeddings",
        true,
    );

    // Create a zone TTL while running -> watcher should load it well before 60s.
    let zone_file = vault.join("Ontology/instances/zones/pawel/live.ttl");
    std::fs::write(
        &zone_file,
        format!("{PFX}vid:live-zone a vault:Device ; rdfs:label \"Live Zone TTL\" .\n"),
    )
    .unwrap();
    let t0 = Instant::now();
    loop {
        if sparql_labels(&socket).contains(&"Live Zone TTL".to_string()) {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "watcher did not pick up created zone TTL"
        );
        std::thread::sleep(Duration::from_millis(80));
    }

    // Remove the zone TTL -> watcher should prune it immediately.
    std::fs::remove_file(&zone_file).unwrap();
    let t1 = Instant::now();
    loop {
        if sparql_labels(&socket).is_empty() {
            break;
        }
        assert!(
            t1.elapsed() < Duration::from_secs(10),
            "watcher did not prune removed zone TTL"
        );
        std::thread::sleep(Duration::from_millis(80));
    }
}
