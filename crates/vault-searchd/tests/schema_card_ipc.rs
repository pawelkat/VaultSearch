//! op: schema_card over the unix socket, against a daemon on a temp vault.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn call(socket: &Path, req: Value) -> Value {
    let mut s = UnixStream::connect(socket).unwrap();
    s.write_all(format!("{req}\n").as_bytes()).unwrap();
    let mut line = String::new();
    BufReader::new(s).read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

fn start(vault: &Path, dir: &Path, name: &str) -> (Daemon, PathBuf) {
    let socket = dir.join(format!("{name}.sock"));
    let child = Command::new(env!("CARGO_BIN_EXE_vault-searchd"))
        .args(["serve", "--vault"])
        .arg(vault)
        .arg("--index")
        .arg(dir.join(format!("{name}.db")))
        .arg("--socket")
        .arg(&socket)
        .args([
            "--no-watch",
            "--embed-url",
            "http://127.0.0.1:9/v1/embeddings",
        ])
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let d = Daemon(child);
    let t0 = Instant::now();
    while UnixStream::connect(&socket).is_err() {
        assert!(
            t0.elapsed() < Duration::from_secs(20),
            "daemon did not start"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    (d, socket)
}

/// Wait until the background graph sync has loaded the ontology.
fn wait_card(socket: &Path, source: &str) -> Value {
    let t0 = Instant::now();
    loop {
        let r = call(socket, json!({"op": "schema_card"}));
        if r["ok"] == true && r["source"] == source {
            return r;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(20),
            "card never reached {source}: {r}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn copy_ontology(dst: &Path) -> bool {
    let src = Path::new("/home/box/Obsidian/Vault/Ontology");
    if !src.is_dir() {
        return false;
    }
    fn cp(src: &Path, dst: &Path) {
        std::fs::create_dir_all(dst).unwrap();
        for e in std::fs::read_dir(src).unwrap() {
            let p = e.unwrap().path();
            let d = dst.join(p.file_name().unwrap());
            if p.is_dir() {
                cp(&p, &d);
            } else {
                std::fs::copy(&p, &d).unwrap();
            }
        }
    }
    cp(src, &dst.join("Ontology"));
    true
}

#[test]
fn schema_card_unfiltered_and_filtered() {
    let tmp = tempfile::tempdir().unwrap();
    let vault = tmp.path().join("vault");
    std::fs::create_dir_all(&vault).unwrap();
    if !copy_ontology(&vault) {
        eprintln!("real vault ontology not present; skipped");
        return;
    }
    std::fs::create_dir_all(vault.join("Notes")).unwrap();
    std::fs::write(vault.join("Notes/A.md"), "# A\n").unwrap();
    let (_d, socket) = start(&vault, tmp.path(), "onto");

    let all = wait_card(&socket, "ontology");
    let card = all["schema_card"].as_str().unwrap();
    assert!(card.contains("\nInventoryItem < Device : "), "{card}");
    assert!(all["class_count"].as_u64().unwrap() > 140, "{all}");
    assert!(all["property_count"].as_u64().unwrap() > 200, "{all}");
    assert!(all["graph_files"].as_u64().unwrap() >= 35);

    let by_class = call(
        &socket,
        json!({"op": "schema_card", "classes": ["InventoryItem"]}),
    );
    assert_eq!(by_class["ok"], true, "{by_class}");
    let text = by_class["schema_card"].as_str().unwrap();
    assert!(text.contains("InventoryItem < Device"), "{text}");
    assert!(text.lines().any(|l| l.starts_with("Device < ")), "{text}");
    assert!(!text.contains("OptocouplerChip"), "{text}");
    assert!(by_class["class_count"].as_u64().unwrap() < 6, "{by_class}");

    let by_filter = call(&socket, json!({"op": "schema_card", "filter": "worker"}));
    assert_eq!(by_filter["ok"], true, "{by_filter}");
    let text = by_filter["schema_card"].as_str().unwrap();
    assert!(text.lines().any(|l| l.starts_with("Worker <")), "{text}");
    assert!(
        by_filter["class_count"].as_u64().unwrap() < all["class_count"].as_u64().unwrap(),
        "{by_filter}"
    );

    // CLI client subcommand.
    let out = Command::new(env!("CARGO_BIN_EXE_vault-searchd"))
        .args(["schema-card", "--class", "UsageStatus", "--socket"])
        .arg(&socket)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(text.starts_with("UsageStatus : = "), "{text}");
}

#[test]
fn schema_card_falls_back_to_builtin_without_ontology() {
    let tmp = tempfile::tempdir().unwrap();
    let vault = tmp.path().join("vault");
    std::fs::create_dir_all(vault.join("Notes")).unwrap();
    std::fs::write(vault.join("Notes/A.md"), "# A\n").unwrap();
    let (_d, socket) = start(&vault, tmp.path(), "plain");
    let r = wait_card(&socket, "builtin");
    let card = r["schema_card"].as_str().unwrap();
    assert!(card.contains("Note < Doc"), "{card}");
    assert_eq!(r["class_count"], 6);
}
