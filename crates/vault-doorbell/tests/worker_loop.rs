//! A worker on a local Zenoh router accepts one request, ignores a resend,
//! and refuses an unapproved privileged body before the runner sees it.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use vault_common::session::{client_config, router_config};
use vault_doorbell::{
    put_request, spawn, validate_callback, validate_worker, wait_callback, NoteWriter, RunError,
    Runner, Settings, CONTEXT_URL,
};

struct DirWriter(PathBuf);

impl NoteWriter for DirWriter {
    fn write_new(&self, rel: &str, bytes: &[u8], writer: &str) -> Result<(), String> {
        if writer != "towerx-qwen" {
            return Err("unexpected writer".into());
        }
        let path = self.0.join(rel);
        if path.exists() {
            return Err("result note already exists".into());
        }
        std::fs::create_dir_all(path.parent().unwrap()).map_err(|e| e.to_string())?;
        std::fs::write(&path, bytes).map_err(|e| e.to_string())
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn request(id: &str, body: &str, approved: Option<bool>) -> serde_json::Value {
    let mut doc = json!({
        "@context": CONTEXT_URL,
        "schemaVersion": 1,
        "@id": format!("https://pawelkat.github.io/vault-ontology/id/request-{id}"),
        "@type": "DoorbellRequest",
        "id": id,
        "from": "grok-bot",
        "to": "towerx-qwen",
        "mode": "Now",
        "callback": "grok-bot",
        "body": body
    });
    if let Some(approved) = approved {
        doc["approved"] = json!(approved);
    }
    doc
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn worker_runs_one_request_and_blocks_unapproved_sudo() {
    let tmp = tempfile::tempdir().unwrap();
    let port = free_port();
    let _router = zenoh::open(router_config(&[format!("tcp/127.0.0.1:{port}")], &[]).unwrap())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let calls = Arc::new(AtomicUsize::new(0));
    let runner = Runner::Func(Arc::new({
        let calls = Arc::clone(&calls);
        move |_body, _timeout| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok::<String, RunError>("pong".into()) })
        }
    }));
    let worker_session = zenoh::open(client_config(&[format!("tcp/127.0.0.1:{port}")]).unwrap())
        .await
        .unwrap();
    let vault = tmp.path().join("vault");
    let settings = Settings {
        worker_id: "towerx-qwen".into(),
        device_id: "towerx".into(),
        runner_kind: "QwenProxy".into(),
        proxy_url: "http://127.0.0.1:8082".into(),
        state_dir: tmp.path().to_path_buf(),
        default_timeout: Duration::from_secs(180),
        note_scan: None,
    };
    let writer = Arc::new(DirWriter(vault.clone()));
    let _worker = spawn(worker_session, settings, runner, writer)
        .await
        .unwrap();

    let client = zenoh::open(client_config(&[format!("tcp/127.0.0.1:{port}")]).unwrap())
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let snapshot = loop {
        let found = vault_doorbell::list_workers(&client, "test", Duration::from_secs(1))
            .await
            .unwrap()
            .into_iter()
            .find(|w| w.worker_id == "towerx-qwen");
        if let Some(sight) = found {
            if let Some(doc) = sight.snapshot {
                break doc;
            }
        }
        assert!(std::time::Instant::now() < deadline, "worker token missing");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    validate_worker(&snapshot).unwrap();
    assert_eq!(snapshot["status"], "Idle");
    assert_eq!(snapshot["workerId"], "towerx-qwen");
    assert_eq!(snapshot["runnerKind"], "QwenProxy");
    assert_eq!(snapshot["requestKey"], "vault/request/towerx-qwen");
    assert!(snapshot.get("rpcKey").is_none());

    let waiter = {
        let client = client.clone();
        tokio::spawn(async move {
            wait_callback(&client, "grok-bot", "req-ok", Duration::from_secs(5)).await
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    put_request(
        &client,
        &request("req-ok", "Reply with the single word pong.", None),
    )
    .await
    .unwrap();
    let callback = waiter.await.unwrap().unwrap();
    assert_eq!(callback["status"], "Done");
    assert_eq!(callback["from"], "towerx-qwen");
    assert_eq!(callback["@type"], "DoorbellCallback");
    assert!(callback.get("reason").is_none());
    let result_ref = callback["resultRef"].as_str().unwrap().to_string();
    assert!(result_ref.starts_with("Agents/Results/"));
    assert!(result_ref.ends_with("/req-ok.md"));
    validate_callback(&callback).unwrap();
    let rendered = callback.to_string();
    assert!(!rendered.contains("pong"), "{rendered}");
    assert!(!rendered.contains("Reply with"), "{rendered}");
    let note_path = vault.join(&result_ref);
    let note = std::fs::read_to_string(&note_path).unwrap();
    assert!(note.contains("worker: towerx-qwen\n"));
    assert!(note.contains("status: Done\n"));
    assert!(note.contains("body: |\n  Reply with the single word pong.\n"));
    assert!(note.ends_with("pong\n"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let run_log = std::fs::read_to_string(tmp.path().join("towerx-qwen/runs/req-ok.json")).unwrap();
    assert!(run_log.contains(&result_ref));
    assert!(!run_log.contains("pong"));
    assert!(!run_log.contains("Reply with"));

    let before = std::fs::read(&note_path).unwrap();
    put_request(
        &client,
        &request("req-ok", "Reply with the single word pong.", None),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "duplicate id must not run");
    assert_eq!(
        std::fs::read(&note_path).unwrap(),
        before,
        "a resend must not replace the result note"
    );

    reject(
        &client,
        "req-sudo",
        "sudo apt install git",
        "sudo is not approved",
    )
    .await;
    reject(
        &client,
        "req-install",
        "apt install git",
        "install is not approved",
    )
    .await;
    reject(
        &client,
        "req-delete",
        "please delete the old note",
        "delete is not approved",
    )
    .await;
    reject(
        &client,
        "req-service",
        "systemctl restart vault-events-agent",
        "service change is not approved",
    )
    .await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "unapproved sudo, install, delete, and service changes must not run"
    );
    for id in ["req-sudo", "req-install", "req-delete", "req-service"] {
        assert!(!vault_has(&vault, id), "{id} must not have a result note");
    }

    let allowed = {
        let client = client.clone();
        tokio::spawn(async move {
            wait_callback(&client, "grok-bot", "req-ok-sudo", Duration::from_secs(5)).await
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    put_request(
        &client,
        &request("req-ok-sudo", "sudo apt install git", Some(true)),
    )
    .await
    .unwrap();
    let callback = allowed.await.unwrap().unwrap();
    assert_eq!(callback["status"], "Done");
    assert!(callback["resultRef"]
        .as_str()
        .unwrap()
        .ends_with("/req-ok-sudo.md"));
    assert!(callback.get("reason").is_none());
    let rendered = callback.to_string();
    assert!(!rendered.contains("pong"), "{rendered}");
    assert!(!rendered.contains("apt install"), "{rendered}");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

async fn reject(client: &zenoh::Session, id: &str, body: &str, reason: &str) {
    let waiter = {
        let client = client.clone();
        let id = id.to_string();
        tokio::spawn(async move {
            wait_callback(&client, "grok-bot", &id, Duration::from_secs(5)).await
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    put_request(client, &request(id, body, None)).await.unwrap();
    let callback = waiter.await.unwrap().unwrap();
    assert_eq!(callback["status"], "Rejected", "{id}");
    assert_eq!(callback["reason"], reason, "{id}");
    assert!(callback.get("resultRef").is_none(), "{id} {callback}");
    assert!(!callback.to_string().contains(body), "{id}");
}

fn vault_has(vault: &Path, id: &str) -> bool {
    let Ok(months) = std::fs::read_dir(vault.join("Agents/Results")) else {
        return false;
    };
    months
        .flatten()
        .any(|month| month.path().join(format!("{id}.md")).is_file())
}
