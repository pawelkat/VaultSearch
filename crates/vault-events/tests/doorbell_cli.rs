//! CLI level: `doorbell-put` then `doorbell-wait` misses an instant
//! rejection; `doorbell-put --wait` subscribes first and catches it.

use std::net::TcpListener;
use std::process::Command;
use std::time::Duration;

use serde_json::{json, Value};
use vault_common::session::{client_config, router_config};
use vault_doorbell::{callback_document, validate_request, CONTEXT_URL};
use zenoh::Session;

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn request(id: &str) -> Value {
    let doc = json!({
        "@context": CONTEXT_URL,
        "schemaVersion": 1,
        "@id": format!("https://pawelkat.github.io/vault-ontology/id/request-{id}"),
        "@type": "DoorbellRequest",
        "id": id,
        "from": "koder",
        "to": "race-worker",
        "mode": "Now",
        "body": "race test"
    });
    validate_request(&doc).unwrap();
    doc
}

async fn instant_rejecter(session: Session) {
    let sub = session
        .declare_subscriber("vault/request/race-worker")
        .await
        .unwrap();
    tokio::spawn(async move {
        let _keep = &session;
        while let Ok(sample) = sub.recv_async().await {
            let Ok(req) = serde_json::from_slice::<Value>(&sample.payload().to_bytes()) else {
                continue;
            };
            let id = req["id"].as_str().unwrap_or("unknown").to_string();
            let bot = req["from"].as_str().unwrap_or("koder").to_string();
            let cb = callback_document(
                &id,
                "race-worker",
                "Rejected",
                Some("untrusted sender"),
                "2026-12-12T21:00:00Z",
                None,
            );
            session
                .put(
                    format!("vault/callback/{bot}"),
                    serde_json::to_vec(&cb).unwrap(),
                )
                .await
                .unwrap();
        }
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
}

async fn run_cli(args: Vec<String>) -> (i32, String, String) {
    tokio::task::spawn_blocking(move || {
        let out = Command::new(env!("CARGO_BIN_EXE_vault-events"))
            .args(&args)
            .output()
            .unwrap();
        (
            out.status.code().unwrap_or(-1),
            String::from_utf8_lossy(&out.stdout).to_string(),
            String::from_utf8_lossy(&out.stderr).to_string(),
        )
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn doorbell_put_wait_catches_what_doorbell_wait_misses() {
    let port = free_port();
    let ep = format!("tcp/127.0.0.1:{port}");
    let _router = zenoh::open(router_config(std::slice::from_ref(&ep), &[]).unwrap())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let worker = zenoh::open(client_config(std::slice::from_ref(&ep)).unwrap())
        .await
        .unwrap();
    instant_rejecter(worker).await;

    let tmp = tempfile::tempdir().unwrap();
    let old = tmp.path().join("old.json");
    std::fs::write(&old, serde_json::to_vec(&request("cli-race-old")).unwrap()).unwrap();
    let new = tmp.path().join("new.json");
    std::fs::write(&new, serde_json::to_vec(&request("cli-race-new")).unwrap()).unwrap();

    // Old sequence, as run on TowerX.
    let (code, out, _) = run_cli(vec![
        "doorbell-put".into(),
        old.display().to_string(),
        "--connect".into(),
        ep.clone(),
    ])
    .await;
    assert_eq!(code, 0);
    assert_eq!(out.trim(), "put vault/request/race-worker");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (code, _, err) = run_cli(vec![
        "doorbell-wait".into(),
        "koder".into(),
        "cli-race-old".into(),
        "--connect".into(),
        ep.clone(),
        "--timeout-secs".into(),
        "2".into(),
    ])
    .await;
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("no callback for cli-race-old"), "{err}");
    assert!(err.contains("doorbell-put --wait"), "{err}");

    // New: subscribe, put, wait in one command.
    let (code, out, err) = run_cli(vec![
        "doorbell-put".into(),
        new.display().to_string(),
        "--connect".into(),
        ep.clone(),
        "--wait".into(),
        "--timeout-secs".into(),
        "10".into(),
    ])
    .await;
    assert_eq!(code, 0, "{err}");
    assert!(err.contains("put vault/request/race-worker"), "{err}");
    let cb: Value = serde_json::from_str(&out).expect("stdout is the callback JSON");
    assert_eq!(cb["id"], "cli-race-new");
    assert_eq!(cb["status"], "Rejected");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timeout_secs_needs_wait_on_doorbell_put() {
    let (code, _, err) = run_cli(vec![
        "doorbell-put".into(),
        "missing.json".into(),
        "--timeout-secs".into(),
        "5".into(),
    ])
    .await;
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("--wait"), "{err}");
}
