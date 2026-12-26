//! End-to-end over real Zenoh sessions: one hub router and two agents on
//! loopback TCP, each agent with its own temp vault and state dir.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use tokio::sync::watch;
use tokio::task::JoinHandle;
use vault_events::ack::AckStatus;
use vault_events::{agent, claims, event, hub, net};

/// A loopback port nobody else is using. Ports come from a range below the
/// OS's ephemeral range (`ip_local_port_range` starts at 32768), so another
/// test's outgoing connection can never be handed the port between the check
/// here and the hub's `bind`. A per-process offset and a counter keep tests
/// (and parallel test binaries) apart; the bind check skips a port that is
/// taken anyway.
fn free_port() -> u16 {
    use std::sync::atomic::{AtomicU16, Ordering};
    const LOW: u16 = 16_000;
    const SPAN: u16 = 14_000;
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let start = (std::process::id() * 131 % SPAN as u32) as u16;
    loop {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = LOW + (start + n) % SPAN;
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}

/// A client session to the hub at `port`, retried until it opens.
async fn open_client(port: u16) -> zenoh::Session {
    let t = Instant::now();
    loop {
        let cfg = net::client_config(&[format!("tcp/127.0.0.1:{port}")]).unwrap();
        match zenoh::open(cfg).await {
            Ok(s) => return s,
            Err(e) => assert!(t.elapsed() < T, "no hub session on port {port}: {e}"),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Wait until the hub on `port` answers its presence query. The hub declares
/// that queryable after the note, index and history ones, so everything a
/// test asks next is served.
async fn hub_ready(port: u16) {
    let s = open_client(port).await;
    let t = Instant::now();
    while vault_events::presence::fetch_hub_presence(&s, "test", Duration::from_secs(3))
        .await
        .is_none()
    {
        assert!(t.elapsed() < T, "hub on port {port} never answered");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    s.close().await.unwrap();
}

/// Wait until every device in `devices` is online at the hub on `port`.
async fn agents_online(port: u16, devices: &[&str]) {
    let s = open_client(port).await;
    let t = Instant::now();
    loop {
        let peers = hub_peers(&s).await;
        if devices
            .iter()
            .all(|d| peers.iter().any(|p| p.device == *d && p.online))
        {
            break;
        }
        assert!(t.elapsed() < T, "{devices:?} never came online: {peers:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    s.close().await.unwrap();
}

/// Wait until `port` can be bound again, i.e. the previous hub's listener is
/// gone, before a test starts the next hub on it.
async fn port_released(port: u16) {
    let t = Instant::now();
    while std::net::TcpListener::bind(("127.0.0.1", port)).is_err() {
        assert!(t.elapsed() < T, "port {port} was never released");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

struct Running {
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl Running {
    async fn stop(self) {
        let _ = self.stop.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(10), self.task).await;
    }
}

fn start_hub(data: &Path, port: u16) -> Running {
    start_hub_connecting(data, port, vec![])
}

fn start_hub_connecting(data: &Path, port: u16, connect: Vec<String>) -> Running {
    let (tx, rx) = watch::channel(false);
    let opts = hub::HubOpts {
        data_dir: data.to_path_buf(),
        listen: vec![format!("tcp/127.0.0.1:{port}")],
        connect,
        name: "test-hub".into(),
        role: vault_events::standby::HubRole::Primary,
        standby: vault_events::standby::StandbyOpts::default(),
        backup_config: None,
        backup_interval: Duration::from_secs(60),
        backup_dry_run: true,
        transfer: Default::default(),
        host_doorbell: false,
        policy_dir: None,
    };
    let task = tokio::spawn(async move {
        hub::run(opts, Some(rx)).await.expect("hub");
    });
    Running { stop: tx, task }
}

fn start_agent(vault: &Path, state: &Path, device: &str, port: u16) -> Running {
    start_agent_with(vault, state, device, port, None)
}

fn start_agent_with(
    vault: &Path,
    state: &Path,
    device: &str,
    port: u16,
    bisync_marker_dir: Option<PathBuf>,
) -> Running {
    start_agent_opts(vault, state, device, port, bisync_marker_dir, 1 << 20)
}

fn start_agent_opts(
    vault: &Path,
    state: &Path,
    device: &str,
    port: u16,
    bisync_marker_dir: Option<PathBuf>,
    max_bytes: u64,
) -> Running {
    let (tx, rx) = watch::channel(false);
    let opts = agent::AgentOpts {
        vault: vault.to_path_buf(),
        device: device.into(),
        state_dir: state.to_path_buf(),
        connect: vec![format!("tcp/127.0.0.1:{port}")],
        listen: vec![],
        max_bytes,
        max_delete: 50,
        min_files: 0,
        debounce: Duration::from_millis(150),
        catchup_interval: Duration::from_secs(3),
        rescan_interval: Duration::from_secs(4),
        query_timeout: Duration::from_secs(5),
        program: agent::DEFAULT_PROGRAM.into(),
        bisync_marker_dir,
        transfer: Default::default(),
        hub_wait: Duration::from_secs(8),
        catchup_debounce: Duration::from_millis(300),
        caps: None,
        caps_llama_url: "http://127.0.0.1:8080".into(),
        caps_search_socket: std::env::temp_dir().join("vault-search-test.sock"),
        caps_model_env: None,
        caps_allowlist: None,
        caps_fragments: None,
        caps_status: true,
        caps_proxy_url: "http://127.0.0.1:1".into(),
        host_doorbell: false,
        policy_dir: None,
    };
    let task = tokio::spawn(async move {
        agent::run(opts, Some(rx)).await.expect("agent");
    });
    Running { stop: tx, task }
}

async fn wait_for(what: &str, timeout: Duration, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while t.elapsed() < timeout {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for: {what}");
}

fn read(p: PathBuf) -> Option<String> {
    std::fs::read_to_string(p).ok()
}

fn conflict_copies(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .map(|r| {
            r.filter_map(|e| e.ok())
                .map(|e| e.file_name().to_string_lossy().to_string())
                .filter(|n| n.contains(" (conflict "))
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

async fn hub_version(port: u16, path: &str) -> Option<u64> {
    let s = zenoh::open(net::client_config(&[format!("tcp/127.0.0.1:{port}")]).unwrap())
        .await
        .unwrap();
    let r = net::fetch_index(&s, "test", Duration::from_secs(5))
        .await
        .unwrap();
    s.close().await.unwrap();
    r.and_then(|r| {
        r.stamps
            .into_iter()
            .find(|st| st.path == path)
            .map(|st| st.version)
    })
}

const T: Duration = Duration::from_secs(20);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hub_and_two_agents() {
    let root = tempfile::tempdir().unwrap();
    let (hub_dir, va, vb, sa, sb) = (
        root.path().join("hub"),
        root.path().join("vault-a"),
        root.path().join("vault-b"),
        root.path().join("state-a"),
        root.path().join("state-b"),
    );
    for d in [&va, &vb] {
        std::fs::create_dir_all(d.join("Notes")).unwrap();
    }
    let port = free_port();
    let hub = start_hub(&hub_dir, port);
    hub_ready(port).await;
    let a = start_agent(&va, &sa, "dev-a", port);
    let mut b = start_agent(&vb, &sb, "dev-b", port);
    agents_online(port, &["dev-a", "dev-b"]).await;

    // 1. Edit on A arrives on B.
    std::fs::write(va.join("Notes/x.md"), "hello from A\n").unwrap();
    wait_for("x.md on B", T, || {
        read(vb.join("Notes/x.md")).as_deref() == Some("hello from A\n")
    })
    .await;
    std::fs::write(va.join("Notes/x.md"), "edit 2 from A\n").unwrap();
    wait_for("x.md edit on B", T, || {
        read(vb.join("Notes/x.md")).as_deref() == Some("edit 2 from A\n")
    })
    .await;

    // And B -> A, including a nested new folder.
    std::fs::create_dir_all(vb.join("Daily/2026")).unwrap();
    std::fs::write(vb.join("Daily/2026/2026-11-18.md"), "daily from B\n").unwrap();
    wait_for("daily on A", T, || {
        read(va.join("Daily/2026/2026-11-18.md")).as_deref() == Some("daily from B\n")
    })
    .await;

    // 2. Delete propagates.
    std::fs::remove_file(va.join("Notes/x.md")).unwrap();
    wait_for("x.md deleted on B", T, || !vb.join("Notes/x.md").exists()).await;

    // No echo loop: the hub's version for the daily note stays put.
    let v1 = hub_version(port, "Daily/2026/2026-11-18.md").await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let v2 = hub_version(port, "Daily/2026/2026-11-18.md").await;
    assert_eq!(v1, Some(1));
    assert_eq!(v1, v2, "no echo: version must not keep increasing");
    assert_eq!(
        hub_version(port, "Notes/x.md").await,
        Some(3),
        "put, edit, delete"
    );

    // 3. B goes offline; A writes; B catches up from hub storage on restart.
    b.stop().await;
    std::fs::write(va.join("Notes/offline.md"), "written while B was off\n").unwrap();
    std::fs::write(va.join("Notes/shared.md"), "base\n").unwrap();
    // Wait until the hub has stored both.
    let t = Instant::now();
    while hub_version(port, "Notes/shared.md").await.is_none()
        || hub_version(port, "Notes/offline.md").await.is_none()
    {
        assert!(t.elapsed() < T, "hub never stored A's offline writes");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(!vb.join("Notes/offline.md").exists());
    b = start_agent(&vb, &sb, "dev-b", port);
    wait_for("offline.md caught up on B", T, || {
        read(vb.join("Notes/offline.md")).as_deref() == Some("written while B was off\n")
    })
    .await;
    wait_for("shared.md caught up on B", T, || {
        read(vb.join("Notes/shared.md")).as_deref() == Some("base\n")
    })
    .await;

    // 4. Conflict: both edit shared.md from the same base while B is offline.
    b.stop().await;
    std::fs::write(vb.join("Notes/shared.md"), "B offline edit\n").unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    std::fs::write(va.join("Notes/shared.md"), "A edit (later clock)\n").unwrap();
    let t = Instant::now();
    while hub_version(port, "Notes/shared.md").await != Some(2) {
        assert!(t.elapsed() < T, "hub never stored A's v2");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    b = start_agent(&vb, &sb, "dev-b", port);
    // Same version (2) on both sides; A's edit has the later clock and wins.
    wait_for("conflict copy on B", T, || {
        !conflict_copies(&vb.join("Notes")).is_empty()
    })
    .await;
    wait_for("winner at live path on B", T, || {
        read(vb.join("Notes/shared.md")).as_deref() == Some("A edit (later clock)\n")
    })
    .await;
    let copies = conflict_copies(&vb.join("Notes"));
    assert_eq!(copies.len(), 1, "{copies:?}");
    assert!(
        copies[0].starts_with("shared (conflict dev-b ") && copies[0].ends_with(").md"),
        "{copies:?}"
    );
    assert_eq!(
        read(vb.join("Notes").join(&copies[0])).as_deref(),
        Some("B offline edit\n")
    );
    // The conflict copy syncs to A as an ordinary note; A's live note is unchanged.
    wait_for("conflict copy on A", T, || {
        conflict_copies(&va.join("Notes")) == copies
    })
    .await;
    assert_eq!(
        read(va.join("Notes/shared.md")).as_deref(),
        Some("A edit (later clock)\n")
    );

    // 5. Hub restart keeps storage (persisted under its data dir).
    b.stop().await;
    a.stop().await;
    hub.stop().await;
    port_released(port).await;
    let hub = start_hub(&hub_dir, port);
    hub_ready(port).await;
    assert_eq!(hub_version(port, "Notes/shared.md").await, Some(2));
    assert_eq!(hub_version(port, "Notes/x.md").await, Some(3));
    hub.stop().await;
}

async fn history(port: u16, path: &str) -> Vec<vault_events::history::HistoryEntry> {
    let s = zenoh::open(net::client_config(&[format!("tcp/127.0.0.1:{port}")]).unwrap())
        .await
        .unwrap();
    let r = net::fetch_history(&s, path, 0, "test", Duration::from_secs(5))
        .await
        .unwrap();
    s.close().await.unwrap();
    r.map(|r| r.entries).unwrap_or_default()
}

async fn wait_history(port: u16, path: &str, n: usize) -> Vec<vault_events::history::HistoryEntry> {
    let t = Instant::now();
    loop {
        let h = history(port, path).await;
        if h.len() >= n {
            return h;
        }
        assert!(
            t.elapsed() < T,
            "history of {path} never reached {n}: {h:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writer_cause_and_history() {
    let root = tempfile::tempdir().unwrap();
    let (hub_dir, va, sa, marker) = (
        root.path().join("hub"),
        root.path().join("vault-a"),
        root.path().join("state-a"),
        root.path().join("vault-rclone"),
    );
    std::fs::create_dir_all(va.join("Notes")).unwrap();
    std::fs::create_dir_all(&marker).unwrap();
    // A fresh agent labels what it finds on its first scan `seed`. This note
    // tells the test when that scan is over: the hub has it.
    std::fs::write(va.join("Notes/seed.md"), "seed\n").unwrap();
    let port = free_port();
    let hub = start_hub(&hub_dir, port);
    hub_ready(port).await;
    let a = start_agent_with(&va, &sa, "dev-a", port, Some(marker.clone()));
    agents_online(port, &["dev-a"]).await;
    let t = Instant::now();
    while hub_version(port, "Notes/seed.md").await.is_none() {
        assert!(t.elapsed() < T, "the first scan never reached the hub");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // 1. An unknown program edits the note: dev-a/external.
    std::fs::write(va.join("Notes/w.md"), "v1\n").unwrap();
    let h = wait_history(port, "Notes/w.md", 1).await;
    assert_eq!(h[0].writer.as_deref(), Some("dev-a/external"));
    assert_eq!(h[0].cause.as_deref(), Some("external-edit"));
    assert_eq!(h[0].size, 3);

    // 2. While vault-rclone's marker says bisync runs: dev-a/bisync.
    let m = vault_rclone::marker::SyncMarker::start(&marker, "sync");
    std::fs::write(va.join("Notes/w.md"), "from drive\n").unwrap();
    let h = wait_history(port, "Notes/w.md", 2).await;
    assert_eq!(h[0].writer.as_deref(), Some("dev-a/bisync"));
    assert_eq!(h[0].cause.as_deref(), Some("bisync-pull"));
    drop(m);
    // Past the 5 s window, edits are external again.
    tokio::time::sleep(Duration::from_millis(agent::BISYNC_WINDOW_MS + 500)).await;

    // 3. A claimed write (what `vault-events write --as galanonim` does).
    let body = b"by the journalist\n";
    claims::put(
        &claims::claims_dir(&sa),
        &claims::Claim {
            path: "Notes/w.md".into(),
            sha256: event::sha256_hex(body),
            writer: "galanonim".into(),
            ts_ms: event::now_ms(),
        },
    )
    .unwrap();
    std::fs::write(va.join("Notes/w.md"), body).unwrap();
    let h = wait_history(port, "Notes/w.md", 3).await;
    assert_eq!(h[0].writer.as_deref(), Some("dev-a/galanonim"));
    assert_eq!(h[0].cause.as_deref(), Some("local-edit"));
    // Newest first, each entry links to the one it replaced.
    assert_eq!(
        h.iter().map(|e| e.version).collect::<Vec<_>>(),
        vec![3, 2, 1]
    );
    assert_eq!(h[0].replaced_sha256.as_deref(), Some(h[1].sha256.as_str()));
    assert_eq!(h[0].prev_sha256.as_deref(), Some(h[1].sha256.as_str()));
    assert_eq!(h[2].replaced_sha256, None);

    // 4. rclone bisync conflict files are never published or stored.
    std::fs::write(va.join("Notes/w.md..conflict-Date1"), "old\n").unwrap();
    std::fs::write(va.join("Notes/after.md"), "x\n").unwrap();
    wait_history(port, "Notes/after.md", 1).await;
    assert!(history(port, "Notes/w.md..conflict-Date1").await.is_empty());
    assert_eq!(hub_version(port, "Notes/w.md..conflict-Date1").await, None);

    // 5. History survives a hub restart (append-only file).
    a.stop().await;
    hub.stop().await;
    port_released(port).await;
    let hub = start_hub(&hub_dir, port);
    hub_ready(port).await;
    assert_eq!(history(port, "Notes/w.md").await.len(), 3);
    hub.stop().await;
}

/// Deterministic, incompressible-looking bytes (xorshift).
fn photo_bytes(n: usize, seed: u64) -> Vec<u8> {
    let mut x = seed | 1;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

fn sha_of(p: &Path) -> Option<String> {
    std::fs::read(p).ok().map(|b| event::sha256_hex(&b))
}

fn all_files(dir: &Path) -> Vec<String> {
    let mut out = Vec::new();
    if let Ok(rd) = std::fs::read_dir(dir) {
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                out.extend(all_files(&p));
            } else {
                out.push(p.to_string_lossy().to_string());
            }
        }
    }
    out
}

/// A 7 MB photo goes A -> hub -> B as a blob reference plus 256 KiB
/// chunks, the sessions stay up (a small note still syncs afterwards), and
/// a device joining later gets it from the hub alone via catch-up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_file_travels_in_chunks() {
    let root = tempfile::tempdir().unwrap();
    let p = |n: &str| root.path().join(n);
    let (hub_dir, va, vb, vc) = (p("hub"), p("vault-a"), p("vault-b"), p("vault-c"));
    for d in [&va, &vb, &vc] {
        std::fs::create_dir_all(d.join("Daily")).unwrap();
    }
    let port = free_port();
    let hub = start_hub(&hub_dir, port);
    hub_ready(port).await;
    let big_max = 16 << 20;
    let a = start_agent_opts(&va, &p("state-a"), "nitro5", port, None, big_max);
    let b = start_agent_opts(&vb, &p("state-b"), "s24", port, None, big_max);
    agents_online(port, &["nitro5", "s24"]).await;

    let photo = photo_bytes(7_000_000, 42);
    let sha = event::sha256_hex(&photo);
    let rel = "Daily/2026-11-19-photo.jpg";
    // Saved like a camera/sync app would: temp file, then rename.
    std::fs::write(va.join("Daily/.incoming"), &photo).unwrap();
    std::fs::rename(va.join("Daily/.incoming"), va.join(rel)).unwrap();
    let big_t = Duration::from_secs(60);
    wait_for("7 MB photo on B", big_t, || {
        sha_of(&vb.join(rel)).as_deref() == Some(sha.as_str())
    })
    .await;

    // The hub stores a reference plus the blob, whose bytes hash right.
    let s = zenoh::open(net::client_config(&[format!("tcp/127.0.0.1:{port}")]).unwrap())
        .await
        .unwrap();
    let idx = net::fetch_index(&s, "test", Duration::from_secs(5))
        .await
        .unwrap()
        .unwrap();
    let st = idx.stamps.iter().find(|s| s.path == rel).unwrap();
    assert_eq!(st.sha256, sha);
    let stored = net::fetch_note(&s, rel, "test", Duration::from_secs(5))
        .await
        .unwrap()
        .unwrap();
    assert!(stored.is_blob_ref(), "catch-up reply is small");
    assert_eq!(stored.blob.unwrap().size, 7_000_000);
    assert!(
        stored.encode().len() < 2048,
        "reference is {} B",
        stored.encode().len()
    );
    s.close().await.unwrap();
    assert_eq!(
        sha_of(&hub_dir.join("blobs").join(&sha)).as_deref(),
        Some(sha.as_str())
    );

    // Sessions survived: small notes still sync both ways.
    std::fs::write(vb.join("Daily/after.md"), "still linked\n").unwrap();
    wait_for("note B -> A after the photo", T, || {
        read(va.join("Daily/after.md")).as_deref() == Some("still linked\n")
    })
    .await;
    std::fs::write(va.join("Daily/after2.md"), "and back\n").unwrap();
    wait_for("note A -> B after the photo", T, || {
        read(vb.join("Daily/after2.md")).as_deref() == Some("and back\n")
    })
    .await;

    // No conflict copies, no partial or temp files left in the vaults.
    for v in [&va, &vb] {
        let files = all_files(v);
        assert!(
            files
                .iter()
                .all(|f| !f.contains(" (conflict ") && !f.contains(".vault-events-tmp-")),
            "{files:?}"
        );
    }
    assert!(all_files(&p("state-b").join("partial")).is_empty());

    // The sender goes away; a new device still gets the photo from the hub.
    a.stop().await;
    let c = start_agent_opts(&vc, &p("state-c"), "towerx", port, None, big_max);
    wait_for("photo on late joiner C via catch-up", big_t, || {
        sha_of(&vc.join(rel)).as_deref() == Some(sha.as_str())
    })
    .await;
    assert!(conflict_copies(&vc.join("Daily")).is_empty());

    c.stop().await;
    b.stop().await;
    hub.stop().await;
}

/// The live topology: the hub dials out into a plain Zenoh router (like
/// note4c) and a device is connected only to that router, so every chunk
/// crosses the extra hop. A 7 MB file goes device -> hub -> box agent and a
/// 5 MB file goes back, each in one pass with no lost chunks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_files_cross_a_plain_router_both_ways() {
    let root = tempfile::tempdir().unwrap();
    let p = |n: &str| root.path().join(n);
    let (hub_dir, va, vb) = (p("hub"), p("vault-box"), p("vault-towerx"));
    for d in [&va, &vb] {
        std::fs::create_dir_all(d.join("Daily")).unwrap();
    }
    let (rport, hport) = (free_port(), free_port());
    let router = zenoh::open(net::router_config(&[format!("tcp/127.0.0.1:{rport}")], &[]).unwrap())
        .await
        .unwrap();
    let hub = start_hub_connecting(&hub_dir, hport, vec![format!("tcp/127.0.0.1:{rport}")]);
    hub_ready(hport).await;
    let big_max = 16 << 20;
    let a = start_agent_opts(&va, &p("state-box"), "box", hport, None, big_max);
    let b = start_agent_opts(&vb, &p("state-towerx"), "towerx", rport, None, big_max);
    agents_online(hport, &["box", "towerx"]).await;

    let up = photo_bytes(7_000_000, 7);
    let up_sha = event::sha256_hex(&up);
    let t0 = Instant::now();
    std::fs::write(vb.join("Daily/towerx.jpg"), &up).unwrap();
    wait_for(
        "7 MB towerx -> router -> hub -> box",
        Duration::from_secs(90),
        || sha_of(&va.join("Daily/towerx.jpg")).as_deref() == Some(up_sha.as_str()),
    )
    .await;
    let up_t = t0.elapsed();

    let down = photo_bytes(5_000_000, 8);
    let down_sha = event::sha256_hex(&down);
    let t1 = Instant::now();
    std::fs::write(va.join("Daily/box.jpg"), &down).unwrap();
    wait_for(
        "5 MB box -> hub -> router -> towerx",
        Duration::from_secs(90),
        || sha_of(&vb.join("Daily/box.jpg")).as_deref() == Some(down_sha.as_str()),
    )
    .await;
    let down_t = t1.elapsed();
    eprintln!("through the router: up {up_t:?}, down {down_t:?}");
    // Guards against falling back to the receiver's `hub_wait` (30 s by
    // default) before pulling from the sender. Generous: a loaded machine
    // makes the copy slower, never a full `hub_wait` slower.
    let hub_wait = vault_events::blob::TransferOpts::default().hub_wait;
    assert!(up_t < hub_wait && down_t < hub_wait);
    assert_eq!(
        sha_of(&hub_dir.join("blobs").join(&up_sha)).as_deref(),
        Some(up_sha.as_str())
    );
    // Notes still flow both ways across the router afterwards.
    std::fs::write(vb.join("Daily/after.md"), "linked\n").unwrap();
    wait_for("note towerx -> box", T, || {
        read(va.join("Daily/after.md")).as_deref() == Some("linked\n")
    })
    .await;
    for v in [&va, &vb] {
        assert!(conflict_copies(&v.join("Daily")).is_empty());
    }
    // Part files go away once the file is applied, a moment after it shows up.
    wait_for("no part files left on towerx", T, || {
        all_files(&p("state-towerx").join("partial")).is_empty()
    })
    .await;

    b.stop().await;
    a.stop().await;
    hub.stop().await;
    router.close().await.unwrap();
}

async fn hub_peers(s: &zenoh::Session) -> Vec<vault_events::presence::Peer> {
    vault_events::presence::fetch_hub_presence(s, "test", Duration::from_secs(3))
        .await
        .map(|r| r.peers)
        .unwrap_or_default()
}

/// Agents announce `vault/presence/<device>`, the hub tracks join/leave
/// with build info, and every agent query carries `from=<device>`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn presence_and_requester_identity() {
    let tmp = tempfile::tempdir().unwrap();
    let port = free_port();
    let hub = start_hub(&tmp.path().join("hub"), port);
    hub_ready(port).await;

    // A spy answering the index key too: records the `from` it is asked with.
    let s = zenoh::open(net::client_config(&[format!("tcp/127.0.0.1:{port}")]).unwrap())
        .await
        .unwrap();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let spy = {
        let seen = seen.clone();
        s.declare_queryable(vault_events::key::INDEX_KEY)
            .callback(move |q| {
                seen.lock().unwrap().push(net::requester(&q));
            })
            .await
            .unwrap()
    };

    let (va, vb) = (tmp.path().join("va"), tmp.path().join("vb"));
    std::fs::create_dir_all(&va).unwrap();
    std::fs::create_dir_all(&vb).unwrap();
    let a = start_agent(&va, &tmp.path().join("sa"), "laptop", port);
    let b = start_agent(&vb, &tmp.path().join("sb"), "phone-2", port);

    let t = Instant::now();
    let both = loop {
        let peers = hub_peers(&s).await;
        let ok = ["laptop", "phone-2"].iter().all(|d| {
            peers
                .iter()
                .any(|p| p.device == *d && p.online && p.info.is_some())
        });
        if ok {
            break peers;
        }
        assert!(t.elapsed() < T, "agents never showed up online: {peers:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let info = both
        .iter()
        .find(|p| p.device == "laptop")
        .unwrap()
        .info
        .clone()
        .unwrap();
    assert_eq!(info.role, "agent");
    assert_eq!(info.build, format!("vault-events {}", net::build_version()));
    assert_eq!(
        vault_events::presence::live_tokens(&s, Duration::from_secs(3)).await,
        vec!["laptop".to_string(), "phone-2".to_string()]
    );

    wait_for("agents' catch-up queries carry from=", T, || {
        let v = seen.lock().unwrap();
        v.iter().any(|f| f == "laptop") && v.iter().any(|f| f == "phone-2")
    })
    .await;
    assert!(!seen.lock().unwrap().iter().any(|f| f == "unknown"));

    // phone-2 leaves: offline with a last-seen time, laptop stays.
    b.stop().await;
    let t = Instant::now();
    loop {
        let peers = hub_peers(&s).await;
        let phone = peers.iter().find(|p| p.device == "phone-2");
        if phone.is_some_and(|p| !p.online && p.last_seen_ms > 0)
            && peers.iter().any(|p| p.device == "laptop" && p.online)
        {
            break;
        }
        assert!(t.elapsed() < T, "phone-2 never went offline: {peers:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(
        hub::online_line(&["box".into(), "s24".into()]),
        "online: box, s24"
    );
    assert_eq!(hub::online_line(&[]), "online: none");

    drop(spy);
    s.close().await.unwrap();
    a.stop().await;
    hub.stop().await;
}

async fn who_reply(port: u16, path: &str) -> Option<vault_events::history::HistoryReply> {
    let s = zenoh::open(net::client_config(&[format!("tcp/127.0.0.1:{port}")]).unwrap())
        .await
        .unwrap();
    let r = net::fetch_history(&s, path, 0, "test", Duration::from_secs(5))
        .await
        .unwrap();
    s.close().await.unwrap();
    r
}

async fn wait_acks(port: u16, path: &str, n: usize) -> vault_events::history::HistoryReply {
    let t = Instant::now();
    loop {
        let r = who_reply(port, path).await;
        if let Some(r) = r.as_ref() {
            if r.acks.len() >= n {
                return r.clone();
            }
        }
        assert!(
            t.elapsed() < T,
            "acks for {path} never reached {n}: {:?}",
            r.as_ref()
                .map(|r| r.acks.iter().map(|a| a.device.clone()).collect::<Vec<_>>())
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// After A writes a note and B applies it, both devices ack the current
/// sha256; `who` lists them, and the receipts survive a hub restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transfer_acks_and_who() {
    let root = tempfile::tempdir().unwrap();
    let (hub_dir, va, vb, sa, sb) = (
        root.path().join("hub"),
        root.path().join("vault-a"),
        root.path().join("vault-b"),
        root.path().join("state-a"),
        root.path().join("state-b"),
    );
    std::fs::create_dir_all(va.join("Notes")).unwrap();
    std::fs::create_dir_all(vb.join("Notes")).unwrap();
    let port = free_port();
    let hub = start_hub(&hub_dir, port);
    hub_ready(port).await;
    let a = start_agent(&va, &sa, "dev-a", port);
    let b = start_agent(&vb, &sb, "dev-b", port);
    agents_online(port, &["dev-a", "dev-b"]).await;

    let body = "ack me please\n";
    std::fs::write(va.join("Notes/ack.md"), body).unwrap();
    wait_for("B has Notes/ack.md", T, || {
        read(vb.join("Notes/ack.md")).as_deref() == Some(body)
    })
    .await;

    let r = wait_acks(port, "Notes/ack.md", 2).await;
    let mut names: Vec<_> = r.acks.iter().map(|a| a.device.as_str()).collect();
    names.sort();
    assert_eq!(names, vec!["dev-a", "dev-b"]);
    assert!(r.acks.iter().all(|a| a.status == AckStatus::Ok));
    assert!(r.acks.iter().all(|a| a.path == "Notes/ack.md"));
    assert!(r.acks.iter().all(|a| a.bytes == body.len() as u64));
    assert_eq!(r.acks[0].path, r.entries[0].path);

    a.stop().await;
    b.stop().await;
    hub.stop().await;
    port_released(port).await;
    let hub = start_hub(&hub_dir, port);
    hub_ready(port).await;
    let r = who_reply(port, "Notes/ack.md").await.unwrap();
    let mut names: Vec<_> = r.acks.iter().map(|a| a.device.as_str()).collect();
    names.sort();
    assert_eq!(names, vec!["dev-a", "dev-b"], "acks survive hub restart");
    hub.stop().await;
}

/// The agent is connected only to a plain router and the hub comes up later.
/// Catch-up must wait for the hub token, then apply the hub's notes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_catches_up_when_hub_appears() {
    let root = tempfile::tempdir().unwrap();
    let p = |n: &str| root.path().join(n);
    let (hub_dir, vb, sb) = (p("hub"), p("vault-b"), p("state-b"));
    std::fs::create_dir_all(vb.join("Notes")).unwrap();
    let ev = event::NoteEvent::put(
        "Notes/late.md",
        b"from the hub\n".to_vec(),
        "box",
        1,
        None,
        1,
    );
    {
        let mut store = vault_events::store::HubStore::open(&hub_dir).unwrap();
        assert!(store.offer(&ev).unwrap());
    }
    let (rport, hport) = (free_port(), free_port());
    let router = zenoh::open(net::router_config(&[format!("tcp/127.0.0.1:{rport}")], &[]).unwrap())
        .await
        .unwrap();
    let b = start_agent(&vb, &sb, "towerx", rport);
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(
        !vb.join("Notes/late.md").exists(),
        "must not apply before the hub is up"
    );
    let hub = start_hub_connecting(&hub_dir, hport, vec![format!("tcp/127.0.0.1:{rport}")]);
    wait_for("Notes/late.md after the hub appears", T, || {
        read(vb.join("Notes/late.md")).as_deref() == Some("from the hub\n")
    })
    .await;
    b.stop().await;
    hub.stop().await;
    router.close().await.unwrap();
}

/// After a successful catch-up, a hub restart retriggers catch-up so a
/// note added to the store while the hub was down is fetched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_catches_up_when_hub_restarts() {
    let root = tempfile::tempdir().unwrap();
    let p = |n: &str| root.path().join(n);
    let (hub_dir, vb, sb) = (p("hub"), p("vault-b"), p("state-b"));
    std::fs::create_dir_all(vb.join("Notes")).unwrap();
    let first = event::NoteEvent::put("Notes/one.md", b"one\n".to_vec(), "box", 1, None, 1);
    {
        let mut store = vault_events::store::HubStore::open(&hub_dir).unwrap();
        assert!(store.offer(&first).unwrap());
    }
    let (rport, hport) = (free_port(), free_port());
    let router = zenoh::open(net::router_config(&[format!("tcp/127.0.0.1:{rport}")], &[]).unwrap())
        .await
        .unwrap();
    let hub = start_hub_connecting(&hub_dir, hport, vec![format!("tcp/127.0.0.1:{rport}")]);
    hub_ready(hport).await;
    let b = start_agent(&vb, &sb, "towerx", rport);
    wait_for("Notes/one.md first catch-up", T, || {
        read(vb.join("Notes/one.md")).as_deref() == Some("one\n")
    })
    .await;
    hub.stop().await;
    port_released(hport).await;
    let second = event::NoteEvent::put("Notes/two.md", b"two\n".to_vec(), "box", 1, None, 2);
    {
        let mut store = vault_events::store::HubStore::open(&hub_dir).unwrap();
        assert!(store.offer(&second).unwrap());
    }
    let hub = start_hub_connecting(&hub_dir, hport, vec![format!("tcp/127.0.0.1:{rport}")]);
    wait_for("Notes/two.md after hub restart", T, || {
        read(vb.join("Notes/two.md")).as_deref() == Some("two\n")
    })
    .await;
    b.stop().await;
    hub.stop().await;
    router.close().await.unwrap();
}

/// Files between the old 8 MiB cap and the new 64 MiB cap travel as blobs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn file_over_eight_mib_round_trips() {
    let root = tempfile::tempdir().unwrap();
    let p = |n: &str| root.path().join(n);
    let (hub_dir, va, vb) = (p("hub"), p("vault-a"), p("vault-b"));
    for d in [&va, &vb] {
        std::fs::create_dir_all(d.join("Daily")).unwrap();
    }
    let port = free_port();
    let hub = start_hub(&hub_dir, port);
    hub_ready(port).await;
    let cap = vault_events::vault::DEFAULT_MAX_BYTES;
    let a = start_agent_opts(&va, &p("state-a"), "box", port, None, cap);
    let b = start_agent_opts(&vb, &p("state-b"), "towerx", port, None, cap);
    agents_online(port, &["box", "towerx"]).await;
    let bytes = photo_bytes(20_000_000, 20);
    let sha = event::sha256_hex(&bytes);
    std::fs::write(va.join("Daily/big.bin"), &bytes).unwrap();
    wait_for("20 MiB file on B", Duration::from_secs(40), || {
        sha_of(&vb.join("Daily/big.bin")).as_deref() == Some(sha.as_str())
    })
    .await;
    assert!(conflict_copies(&vb.join("Daily")).is_empty());
    b.stop().await;
    a.stop().await;
    hub.stop().await;
}

/// Device holds unedited v1; hub has v3 based on v2 based on v1. Catch-up
/// must overwrite with v3 and not write a conflict copy of v1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn catch_up_does_not_conflict_on_stale_ancestor() {
    let root = tempfile::tempdir().unwrap();
    let p = |n: &str| root.path().join(n);
    let (hub_dir, va, vb, sa, sb) = (
        p("hub"),
        p("vault-a"),
        p("vault-b"),
        p("state-a"),
        p("state-b"),
    );
    for d in [&va, &vb] {
        std::fs::create_dir_all(d.join("Notes")).unwrap();
    }
    let port = free_port();
    let hub = start_hub(&hub_dir, port);
    hub_ready(port).await;
    let a = start_agent(&va, &sa, "box", port);
    let b = start_agent(&vb, &sb, "towerx", port);
    agents_online(port, &["box", "towerx"]).await;
    std::fs::write(va.join("Notes/story.md"), "v1\n").unwrap();
    wait_for("B has v1", T, || {
        read(vb.join("Notes/story.md")).as_deref() == Some("v1\n")
    })
    .await;
    b.stop().await;
    std::fs::write(va.join("Notes/story.md"), "v2\n").unwrap();
    let t = Instant::now();
    loop {
        if hub_version(port, "Notes/story.md").await == Some(2) {
            break;
        }
        if t.elapsed() > T {
            panic!("timed out waiting for hub v2");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    std::fs::write(va.join("Notes/story.md"), "v3\n").unwrap();
    let t = Instant::now();
    loop {
        if hub_version(port, "Notes/story.md").await == Some(3) {
            break;
        }
        if t.elapsed() > T {
            panic!("timed out waiting for hub v3");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let b = start_agent(&vb, &sb, "towerx", port);
    wait_for("B fast-forwards to v3", T, || {
        read(vb.join("Notes/story.md")).as_deref() == Some("v3\n")
    })
    .await;
    assert!(
        conflict_copies(&vb.join("Notes")).is_empty(),
        "stale v1 must not become a conflict copy: {:?}",
        conflict_copies(&vb.join("Notes"))
    );
    a.stop().await;
    b.stop().await;
    hub.stop().await;
}

async fn caps_doc(port: u16, key: &str) -> Option<serde_json::Value> {
    let s = open_client(port).await;
    let replies = s.get(key).timeout(Duration::from_secs(5)).await.unwrap();
    let mut out = None;
    while let Ok(reply) = replies.recv_async().await {
        if let Ok(sample) = reply.result() {
            out = serde_json::from_slice(&sample.payload().to_bytes()).ok();
            break;
        }
    }
    s.close().await.unwrap();
    out
}

fn node<'a>(doc: &'a serde_json::Value, ty: &str) -> Option<&'a serde_json::Value> {
    doc["@graph"].as_array()?.iter().find(|n| n["@type"] == ty)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn caps_carry_agent_and_hub_sync_status() {
    let root = tempfile::tempdir().unwrap();
    let (hub_dir, va, sa) = (
        root.path().join("hub"),
        root.path().join("vault-a"),
        root.path().join("state-a"),
    );
    std::fs::create_dir_all(va.join("Notes")).unwrap();
    std::fs::write(va.join("Notes/seed.md"), "seed\n").unwrap();
    let port = free_port();
    let hub = start_hub(&hub_dir, port);
    hub_ready(port).await;
    let a = start_agent(&va, &sa, "dev-a", port);
    agents_online(port, &["dev-a"]).await;
    std::fs::write(va.join("Notes/x.md"), "hello\n").unwrap();
    std::fs::write(va.join("Notes/pic.png"), "png").unwrap();

    // Agent: idle after its catch-up, counts its synced files, sent changes.
    let t = Instant::now();
    let agent_doc = loop {
        if let Some(doc) = caps_doc(port, "vault/caps/dev-a").await {
            let ok = node(&doc, "AgentSyncStatus").is_some_and(|n| {
                n["catchUpState"] == "CatchUpIdle"
                    && n["fileCount"] == 3
                    && n.get("lastPublishAt").is_some()
            });
            if ok {
                break doc;
            }
        }
        assert!(t.elapsed() < T, "no idle AgentSyncStatus with 3 files");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    vault_doorbell::validate_caps(&agent_doc).expect("agent caps valid");
    let sync = node(&agent_doc, "AgentSyncStatus").unwrap();
    assert_eq!(sync["noteCount"], 2);
    assert_eq!(sync["behindHubCount"], 0);
    let inv = node(&agent_doc, "SoftwareInventory").expect("inventory");
    let ve = format!(
        "{}dev-a-vault-events-installed",
        vault_events::caps::ID_BASE
    );
    assert!(inv["installedSoftware"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v == &serde_json::json!(ve)));
    assert_eq!(sync["syncProgram"], serde_json::json!(ve));

    // Hub: its own key, counts from the store.
    let t = Instant::now();
    let hub_doc = loop {
        if let Some(doc) = caps_doc(port, "vault/caps/test-hub-hub").await {
            if node(&doc, "HubSyncStatus").is_some_and(|n| n["liveCount"] == 3) {
                break doc;
            }
        }
        assert!(t.elapsed() < T, "no HubSyncStatus with 3 live files");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    vault_doorbell::validate_caps(&hub_doc).expect("hub caps valid");
    let h = node(&hub_doc, "HubSyncStatus").unwrap();
    assert_eq!(h["storedCount"], 3);
    assert_eq!(h["tombstoneCount"], 0);
    assert!(h.get("lastSyncAt").is_some());

    a.stop().await;
    hub.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p0_safe_descendant_relay_and_p2_skipped_divergence_over_zenoh() {
    let dir = tempfile::tempdir().unwrap();
    let p = |name: &str| dir.path().join(name);
    let hub_dir = p("hub");
    let vs24 = p("vault-s24");
    let ss24 = p("state-s24");
    std::fs::create_dir_all(&vs24).unwrap();
    std::fs::create_dir_all(&ss24).unwrap();

    let port = free_port();
    let hub = start_hub(&hub_dir, port);
    hub_ready(port).await;

    // Hub holds Notes/oled.md v1 (live, origin = latitude).
    let client = open_client(port).await;
    let mut v1 = event::NoteEvent::put(
        "Notes/oled.md",
        b"v1 from latitude\n".to_vec(),
        "latitude",
        1,
        None,
        1_000,
    );
    v1.stamp.writer = Some("latitude/grok".to_string());
    v1.stamp.cause = Some(event::cause::LOCAL_EDIT.to_string());
    net::publish(&client, &v1).await.unwrap();
    let t = Instant::now();
    loop {
        if let Ok(Some(ev)) =
            net::fetch_note(&client, "Notes/oled.md", "test", Duration::from_secs(2)).await
        {
            if ev.stamp.version == 1 {
                break;
            }
        }
        assert!(t.elapsed() < T, "hub never stored oled v1");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // s24 received v2 live from latitude while the hub was unreachable, PLUS an
    // unknown foreign file the hub never had (anti-resurrection must block it).
    let mut v2 = event::NoteEvent::put(
        "Notes/oled.md",
        b"v2 from latitude\n".to_vec(),
        "latitude",
        2,
        Some(v1.stamp.sha256.clone()),
        2_000,
    );
    v2.stamp.writer = Some("latitude/grok".to_string());
    v2.stamp.cause = Some(event::cause::LOCAL_EDIT.to_string());
    let unknown = event::NoteEvent::put(
        "Notes/unknown-foreign.md",
        b"never on hub\n".to_vec(),
        "latitude",
        1,
        None,
        2_500,
    );

    let mut core = agent::AgentCore::new(
        vault_events::vault::VaultFs::new(&vs24, 10 * 1024 * 1024),
        "s24",
        vault_events::state::AgentState::new("s24", &vs24),
        Some(ss24.join("state.json")),
    );
    core.on_incoming(&v1).unwrap();
    core.on_incoming(&v2).unwrap();
    core.on_incoming(&unknown).unwrap();
    core.save_if_dirty().unwrap();

    // Run one catch-up pass for s24 against the hub.
    let link = agent::Link {
        session: client.clone(),
        cache: std::sync::Arc::new(vault_events::blob::OutgoingCache::default()),
        transfer: vault_events::blob::TransferOpts::default(),
        partial_dir: ss24.join("partial"),
        device: "s24".to_string(),
        vault: vs24.clone(),
        status: core.status.clone(),
    };
    let ok = agent::catch_up(&mut core, &link, Duration::from_secs(5))
        .await
        .unwrap();
    assert!(ok, "hub answered catch-up");

    // P0: hub now holds v2 with preserved origin & writer and cause = catchup-relay.
    let t = Instant::now();
    let stored = loop {
        if let Ok(Some(ev)) =
            net::fetch_note(&client, "Notes/oled.md", "test", Duration::from_secs(2)).await
        {
            if ev.stamp.version == 2 {
                break ev;
            }
        }
        assert!(t.elapsed() < T, "hub never received relayed oled v2");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(
        stored.content.as_deref(),
        Some(b"v2 from latitude\n".as_slice())
    );
    assert_eq!(stored.stamp.origin, "latitude");
    assert_eq!(stored.stamp.writer.as_deref(), Some("latitude/grok"));
    assert_eq!(
        stored.stamp.cause.as_deref(),
        Some(event::cause::CATCHUP_RELAY)
    );

    // Anti-resurrection invariant: unknown foreign note was NOT relayed to hub.
    let missing = net::fetch_note(
        &client,
        "Notes/unknown-foreign.md",
        "test",
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert!(
        missing.is_none(),
        "unknown foreign note must not be relayed"
    );

    // P2: SyncStatus recorded skipped_divergence == 1.
    assert_eq!(core.status.snapshot().skipped_divergence, 1);

    client.close().await.unwrap();
    hub.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p3_pre_catchup_scan_converges_external_edit() {
    let dir = tempfile::tempdir().unwrap();
    let p = |name: &str| dir.path().join(name);
    let hub_dir = p("hub");
    let vs24 = p("vault-s24");
    let ss24 = p("state-s24");
    std::fs::create_dir_all(vs24.join("Notes")).unwrap();
    std::fs::create_dir_all(&ss24).unwrap();

    let port = free_port();
    let hub = start_hub(&hub_dir, port);
    hub_ready(port).await;

    let client = open_client(port).await;

    // Initial tracked file v1 synced to hub.
    std::fs::write(vs24.join("Notes/ext.md"), "v1\n").unwrap();
    let mut core = agent::AgentCore::new(
        vault_events::vault::VaultFs::new(&vs24, 10 * 1024 * 1024),
        "s24",
        vault_events::state::AgentState::new("s24", &vs24),
        Some(ss24.join("state.json")),
    );
    let link = agent::Link {
        session: client.clone(),
        cache: std::sync::Arc::new(vault_events::blob::OutgoingCache::default()),
        transfer: vault_events::blob::TransferOpts::default(),
        partial_dir: ss24.join("partial"),
        device: "s24".to_string(),
        vault: vs24.clone(),
        status: core.status.clone(),
    };
    let v1 = core.on_local("Notes/ext.md").unwrap().unwrap();
    net::publish(&client, &v1).await.unwrap();
    core.save_if_dirty().unwrap();
    let t = Instant::now();
    loop {
        if let Ok(Some(ev)) =
            net::fetch_note(&client, "Notes/ext.md", "test", Duration::from_secs(2)).await
        {
            if ev.stamp.version == 1 {
                break;
            }
        }
        assert!(t.elapsed() < T, "hub never stored ext v1");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // External edit on disk (outside the sync engine) while state == hub.
    tokio::time::sleep(Duration::from_millis(10)).await;
    std::fs::write(vs24.join("Notes/ext.md"), "v2 external\n").unwrap();

    // A single catch_up pass (with seeding = false) picks up and publishes it.
    core.seeding = false;
    let ok = agent::catch_up(&mut core, &link, Duration::from_secs(5))
        .await
        .unwrap();
    assert!(ok);
    let t = Instant::now();
    let stored = loop {
        if let Ok(Some(ev)) =
            net::fetch_note(&client, "Notes/ext.md", "test", Duration::from_secs(2)).await
        {
            if ev.stamp.version == 2 {
                break ev;
            }
        }
        assert!(t.elapsed() < T, "hub never received external edit v2");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(stored.content.as_deref(), Some(b"v2 external\n".as_slice()));

    client.close().await.unwrap();
    hub.stop().await;
}
