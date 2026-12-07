//! Vaultgram on a local Zenoh router: a worker picks up a request note
//! with no doorbell put, claims it with an InProgress result note, rewrites
//! only its own note to Done, never edits the request note, never
//! overwrites an existing result, runs a note + Zenoh request with the same
//! id once, records a Zenoh-only outcome for a duplicate note, leaves an
//! expired note alone, and claims an invalid note with Error.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use tokio::sync::Semaphore;
use vault_common::session::{client_config, router_config};
use vault_doorbell::{
    frontmatter, put_request, spawn, validate_callback, validate_result_note, wait_callback,
    DirNoteWriter, RunError, Runner, Settings, CONTEXT_URL,
};

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn now_rfc3339() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap()
}

fn month() -> String {
    // Ids below carry the suffix of "now" so the result month is current.
    let now = time::OffsetDateTime::now_utc() + time::Duration::hours(1);
    format!("{:04}-{:02}", now.year(), now.month() as u8)
}

fn id(stem: &str) -> String {
    let now = time::OffsetDateTime::now_utc() + time::Duration::hours(1);
    format!(
        "{stem}-{:04}{:02}{:02}-{:02}{:02}",
        now.year(),
        now.month() as u8,
        now.day(),
        now.hour(),
        now.minute()
    )
}

fn write_request(vault: &Path, id: &str, body: &str, extra: &str) -> PathBuf {
    let rel = format!("Agents/Requests/{}/{id}.md", month());
    let path = vault.join(&rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(
        &path,
        format!(
            "---\nid: {id}\nfrom: coordek\nto: towerx-qwen\nmode: WhenAvailable\nexpires: PT48H\ncallback: coordek\nbody: {body}\nstatus: Sent\nts: {}\n{extra}---\n\nhuman prose\n",
            now_rfc3339()
        ),
    )
    .unwrap();
    path
}

fn result_path(vault: &Path, id: &str) -> PathBuf {
    vault.join(format!("Agents/Results/{}/{id}.md", month()))
}

async fn wait_for<F: Fn() -> bool>(what: &str, secs: u64, f: F) {
    let deadline = std::time::Instant::now() + Duration::from_secs(secs);
    while !f() {
        assert!(std::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn status_of(path: &Path) -> Option<String> {
    let text = std::fs::read_to_string(path).ok()?;
    frontmatter(&text)?
        .get("status")?
        .as_str()
        .map(str::to_string)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn worker_runs_request_notes_without_a_doorbell_put() {
    let tmp = tempfile::tempdir().unwrap();
    let vault = tmp.path().join("vault");
    std::fs::create_dir_all(&vault).unwrap();
    let port = free_port();
    let ep = format!("tcp/127.0.0.1:{port}");
    let _router = zenoh::open(router_config(std::slice::from_ref(&ep), &[]).unwrap())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    // The runner waits for a permit so the test can see the InProgress claim.
    let gate = Arc::new(Semaphore::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let runner = Runner::Func(Arc::new({
        let gate = Arc::clone(&gate);
        let calls = Arc::clone(&calls);
        move |_body, _timeout| {
            calls.fetch_add(1, Ordering::SeqCst);
            let gate = Arc::clone(&gate);
            Box::pin(async move {
                gate.acquire().await.unwrap().forget();
                Ok::<String, RunError>("pong".into())
            })
        }
    }));
    let settings = Settings {
        worker_id: "towerx-qwen".into(),
        device_id: "towerx".into(),
        runner_kind: "QwenProxy".into(),
        proxy_url: "http://127.0.0.1:8082".into(),
        state_dir: tmp.path().join("state"),
        default_timeout: Duration::from_secs(180),
        // Long period: pickups below come from the trigger and the
        // request-note sample, not the timer.
        note_scan: Some(Duration::from_secs(3600)),
    };
    let worker_session = zenoh::open(client_config(std::slice::from_ref(&ep)).unwrap())
        .await
        .unwrap();
    let worker = spawn(
        worker_session,
        settings,
        runner,
        Arc::new(DirNoteWriter {
            root: vault.clone(),
        }),
    )
    .await
    .unwrap();
    let client = zenoh::open(client_config(std::slice::from_ref(&ep)).unwrap())
        .await
        .unwrap();

    // 1. Note only, no Zenoh request put. Catch-up wakes the scan.
    let a = id("vg-a");
    let req_a = write_request(&vault, &a, "Reply with the single word pong.", "");
    let req_a_before = std::fs::read(&req_a).unwrap();
    let cb_a = {
        let client = client.clone();
        let a = a.clone();
        tokio::spawn(
            async move { wait_callback(&client, "coordek", &a, Duration::from_secs(20)).await },
        )
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    worker.caught_up();
    let res_a = result_path(&vault, &a);
    wait_for("InProgress claim", 10, || {
        status_of(&res_a).as_deref() == Some("InProgress")
    })
    .await;
    let claim = frontmatter(&std::fs::read_to_string(&res_a).unwrap()).unwrap();
    validate_result_note(&claim).unwrap();
    assert_eq!(claim["worker"], "towerx-qwen");
    assert_eq!(
        claim["requestRef"],
        format!("Agents/Requests/{}/{a}.md", month())
    );
    gate.add_permits(1);
    wait_for("Done", 10, || status_of(&res_a).as_deref() == Some("Done")).await;
    let text = std::fs::read_to_string(&res_a).unwrap();
    let done = frontmatter(&text).unwrap();
    validate_result_note(&done).unwrap();
    assert_eq!(done["requestRef"], claim["requestRef"]);
    assert_eq!(done["from"], "coordek");
    assert!(text.ends_with("pong\n"), "{text}");
    let cb = cb_a.await.unwrap().unwrap();
    validate_callback(&cb).unwrap();
    assert_eq!(cb["status"], "Done");
    assert_eq!(
        cb["resultRef"],
        format!("Agents/Results/{}/{a}.md", month())
    );
    assert_eq!(
        std::fs::read(&req_a).unwrap(),
        req_a_before,
        "request note untouched"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // 2. Same id over Zenoh afterwards: not run again, note not replaced.
    let done_bytes = std::fs::read(&res_a).unwrap();
    put_request(
        &client,
        &json!({
            "@context": CONTEXT_URL, "schemaVersion": 1,
            "@id": format!("https://pawelkat.github.io/vault-ontology/id/request-{a}"),
            "@type": "DoorbellRequest", "id": a, "from": "coordek", "to": "towerx-qwen",
            "mode": "Now", "callback": "coordek", "body": "Reply with the single word pong.",
            "deliveredVia": "Both"
        }),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(600)).await;
    worker.caught_up();
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "same id runs once");
    assert_eq!(std::fs::read(&res_a).unwrap(), done_bytes);

    // 3. A result that already exists is never overwritten or run.
    let b = id("vg-b");
    write_request(&vault, &b, "ping", "");
    let res_b = result_path(&vault, &b);
    std::fs::create_dir_all(res_b.parent().unwrap()).unwrap();
    std::fs::write(&res_b, "someone else's claim\n").unwrap();

    // 4. Expired WhenAvailable note: left for the sender.
    let c = id("vg-c");
    let req_c = write_request(&vault, &c, "ping", "");
    let old = std::fs::read_to_string(&req_c)
        .unwrap()
        .replace("ts: ", "ts: 2020-01-01T00:00:00Z\nold_ts: ");
    std::fs::write(&req_c, old).unwrap();

    // 5. Zenoh first (unapproved sudo → Rejected, no result note), then the
    // note with the same id: not run, closed as Blocked.
    let d = id("vg-d");
    let cb_d = {
        let client = client.clone();
        let d = d.clone();
        tokio::spawn(
            async move { wait_callback(&client, "coordek", &d, Duration::from_secs(10)).await },
        )
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    put_request(
        &client,
        &json!({
            "@context": CONTEXT_URL, "schemaVersion": 1,
            "@id": format!("https://pawelkat.github.io/vault-ontology/id/request-{d}"),
            "@type": "DoorbellRequest", "id": d, "from": "coordek", "to": "towerx-qwen",
            "mode": "Now", "callback": "coordek", "body": "sudo apt install git"
        }),
    )
    .await
    .unwrap();
    assert_eq!(cb_d.await.unwrap().unwrap()["status"], "Rejected");
    write_request(&vault, &d, "sudo apt install git", "");

    // 6. Invalid note to this worker: claimed with Error.
    let e = id("vg-e");
    write_request(&vault, &e, "ping", "onMiss: Wait\n");

    // A request-note sample wakes the scan within seconds (no timer).
    client
        .put(
            format!("vault/notes/Agents/Requests/{}/{e}.md", month()),
            "x",
        )
        .await
        .unwrap();
    let res_d = result_path(&vault, &d);
    let res_e = result_path(&vault, &e);
    wait_for("Blocked replay", 10, || {
        status_of(&res_d).as_deref() == Some("Blocked")
    })
    .await;
    wait_for("Error claim", 10, || {
        status_of(&res_e).as_deref() == Some("Error")
    })
    .await;
    let blocked = frontmatter(&std::fs::read_to_string(&res_d).unwrap()).unwrap();
    validate_result_note(&blocked).unwrap();
    assert!(blocked["reason"].as_str().unwrap().contains("Rejected"));
    let err = frontmatter(&std::fs::read_to_string(&res_e).unwrap()).unwrap();
    validate_result_note(&err).unwrap();
    assert!(err["reason"].as_str().unwrap().contains("schema"), "{err}");

    assert_eq!(
        std::fs::read_to_string(&res_b).unwrap(),
        "someone else's claim\n"
    );
    assert!(
        !result_path(&vault, &c).exists(),
        "expired note must not be claimed"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1, "only vg-a ran");
}
