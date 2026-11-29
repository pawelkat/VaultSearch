//! A worker on a local Zenoh router accepts one request, ignores a resend,
//! and refuses an unapproved privileged body before the runner sees it.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use vault_common::session::{client_config, router_config};
use vault_doorbell::{
    put_request, spawn, validate_worker, wait_callback, RunError, Runner, Settings, CONTEXT_URL,
};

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
            Box::pin(async { Ok::<(), RunError>(()) })
        }
    }));
    let worker_session = zenoh::open(client_config(&[format!("tcp/127.0.0.1:{port}")]).unwrap())
        .await
        .unwrap();
    let settings = Settings {
        worker_id: "towerx-qwen".into(),
        device_id: "towerx".into(),
        runner_kind: "QwenProxy".into(),
        proxy_url: "http://127.0.0.1:8082".into(),
        state_dir: tmp.path().to_path_buf(),
    };
    let _worker = spawn(worker_session, settings, runner).await.unwrap();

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
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    put_request(
        &client,
        &request("req-ok", "Reply with the single word pong.", None),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "duplicate id must not run");

    let blocked = {
        let client = client.clone();
        tokio::spawn(async move {
            wait_callback(&client, "grok-bot", "req-sudo", Duration::from_secs(5)).await
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    put_request(&client, &request("req-sudo", "sudo apt install git", None))
        .await
        .unwrap();
    let callback = blocked.await.unwrap().unwrap();
    assert_eq!(callback["status"], "Rejected");
    assert_eq!(callback["reason"], "sudo is not approved");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "unapproved sudo must not run"
    );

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
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}
