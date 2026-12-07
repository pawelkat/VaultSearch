//! A restarted worker closes its own stale InProgress claim as Error
//! (`worker_restart`) and never touches another worker's claim.

use std::sync::Arc;
use std::time::Duration;

use vault_common::session::{client_config, router_config};
use vault_doorbell::{
    frontmatter, spawn, validate_result_note, DirNoteWriter, RunError, Runner, Settings,
};

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn claim(id: &str, worker: &str, ts: &str) -> String {
    format!(
        "---\nid: {id}\nfrom: koder\nto: {worker}\nworker: {worker}\nstatus: InProgress\nts: {ts}\nrequestRef: Agents/Requests/2026-12/{id}.md\nbody: |\n  Reply with the single word pong.\n---\n\nClaimed by {worker}; working on it.\n"
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_closes_only_its_own_stale_claim() {
    let tmp = tempfile::tempdir().unwrap();
    let vault = tmp.path().join("vault");
    let results = vault.join("Agents/Results/2026-12");
    std::fs::create_dir_all(&results).unwrap();
    let stale = "2026-12-07T10:00:00Z";
    std::fs::write(
        results.join("mine-20261207-1100.md"),
        claim("mine-20261207-1100", "s24-grok3", stale),
    )
    .unwrap();
    std::fs::write(
        results.join("theirs-20261207-1100.md"),
        claim("theirs-20261207-1100", "s24-grok", stale),
    )
    .unwrap();

    let port = free_port();
    let ep = format!("tcp/127.0.0.1:{port}");
    let _router = zenoh::open(router_config(std::slice::from_ref(&ep), &[]).unwrap())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let runner = Runner::Func(Arc::new(|_b, _t| {
        Box::pin(async { Ok::<String, RunError>("pong".into()) })
    }));
    let settings = Settings {
        worker_id: "s24-grok3".into(),
        device_id: "s24-termux".into(),
        runner_kind: "GrokCli".into(),
        proxy_url: String::new(),
        state_dir: tmp.path().join("state"),
        default_timeout: Duration::from_secs(300),
        note_scan: Some(Duration::from_secs(3600)),
    };
    let session = zenoh::open(client_config(std::slice::from_ref(&ep)).unwrap())
        .await
        .unwrap();
    let worker = spawn(
        session,
        settings,
        runner,
        Arc::new(DirNoteWriter {
            root: vault.clone(),
        }),
    )
    .await
    .unwrap();
    worker.caught_up();

    let mine = results.join("mine-20261207-1100.md");
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let text = std::fs::read_to_string(&mine).unwrap();
        if text.contains("status: Error") {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "claim was not closed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let fm = frontmatter(&std::fs::read_to_string(&mine).unwrap()).unwrap();
    assert_eq!(fm["reason"], "worker_restart");
    assert_eq!(fm["worker"], "s24-grok3");
    validate_result_note(&fm).unwrap();

    // Another worker's claim stays InProgress.
    let theirs = std::fs::read_to_string(results.join("theirs-20261207-1100.md")).unwrap();
    assert!(theirs.contains("status: InProgress"), "{theirs}");
    drop(worker);
}
