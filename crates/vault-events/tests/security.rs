//! End-to-end Zenoh integration tests for Option 1 security filtering
//! (`vid:task-vault-security-events-filtering`).

use std::path::Path;
use std::time::{Duration, Instant};

use tokio::sync::watch;
use tokio::task::JoinHandle;
use vault_events::ack::{self, TransferAck};
use vault_events::blob::TransferOpts;
use vault_events::net::AccessStatus;
use vault_events::{agent, event, hub, key, net};

const T: Duration = Duration::from_secs(20);

const DEVICES_TTL: &str = r#"
@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .
@prefix zorg:  <https://pawelkat.github.io/vault-ontology/zorg#> .
@prefix vid:   <https://pawelkat.github.io/vault-ontology/id/> .

vid:s24 a vault:Device, zorg:Phone ; vault:deviceId "s24" .
vid:towerx a vault:Device, zorg:Server ; vault:deviceId "towerx" .
vid:box a vault:Device, zorg:CloudHost ; vault:deviceId "box" .
vid:desktop-sdf3lgo a vault:Device, zorg:ZorgMember ;
    vault:deviceId "desktop-sdf3lgo" ;
    zorg:assimilationStatus zorg:Candidate .
"#;

const AGENTS_TTL: &str = r#"
@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .
@prefix zorg:  <https://pawelkat.github.io/vault-ontology/zorg#> .
@prefix vid:   <https://pawelkat.github.io/vault-ontology/id/> .

vid:agent-towerx-qwen a zorg:ChatProvider ;
    vault:hostedOn vid:towerx ;
    zorg:runsAsWorker vid:worker-towerx-qwen .

vid:agent-towerx-grok a zorg:AutonomousAgent ;
    vault:hostedOn vid:towerx ;
    zorg:runsAsWorker vid:worker-towerx-grok .

vid:agent-s24-grok4 a zorg:AutonomousAgent ;
    vault:hostedOn vid:s24 ;
    zorg:runsAsWorker vid:worker-s24-grok4 .
"#;

const SECURITY_TTL: &str = r#"
@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .
@prefix vid:   <https://pawelkat.github.io/vault-ontology/id/> .

vid:zone-all a vault:SecurityZone ;
    vault:zoneSlug "all" ;
    vault:isUniversalZone true ;
    vault:hidePathsFromNonMembers false .

vid:zone-pawel a vault:SecurityZone ;
    vault:zoneSlug "pawel" ;
    vault:hidePathsFromNonMembers true ;
    vault:hasMemberDevice vid:s24, vid:box ;
    vault:hasMemberAgent vid:agent-towerx-qwen, vid:agent-towerx-grok .

vid:zone-qwen-only a vault:SecurityZone ;
    vault:zoneSlug "qwen-only" ;
    vault:hidePathsFromNonMembers true ;
    vault:hostSyncPolicy vault:HostSyncAllAgentsAllowed ;
    vault:hasMemberAgent vid:agent-towerx-qwen .

vid:zone-simon-infra a vault:SecurityZone ;
    vault:zoneSlug "simon-infra" ;
    vault:hidePathsFromNonMembers true ;
    vault:hasMemberDevice vid:desktop-sdf3lgo, vid:box .

vid:rule-vault-root a vault:FolderVisibilityRule ;
    vault:folderPrefix "" ;
    vault:defaultAudience vid:zone-all ;
    vault:allowWidening true .

vid:rule-private a vault:FolderVisibilityRule ;
    vault:folderPrefix "Private/" ;
    vault:defaultAudience vid:zone-pawel ;
    vault:allowWidening true .

vid:rule-agents-private a vault:FolderVisibilityRule ;
    vault:folderPrefix "Agents/Private/" ;
    vault:defaultAudience vid:zone-pawel ;
    vault:allowWidening false .
"#;

fn free_port() -> u16 {
    use std::sync::atomic::{AtomicU16, Ordering};
    const LOW: u16 = 18_000;
    const SPAN: u16 = 12_000;
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let start = (std::process::id() * 137 % SPAN as u32) as u16;
    loop {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = LOW + (start + n) % SPAN;
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}

fn write_ontology(dir: &Path) {
    let inst = dir.join("instances");
    std::fs::create_dir_all(&inst).unwrap();
    std::fs::write(inst.join("devices.ttl"), DEVICES_TTL).unwrap();
    std::fs::write(inst.join("zorg-agents.ttl"), AGENTS_TTL).unwrap();
    std::fs::write(inst.join("security.ttl"), SECURITY_TTL).unwrap();
}

async fn open_client(port: u16) -> zenoh::Session {
    let t = Instant::now();
    loop {
        let cfg = net::client_config(&[format!("tcp/127.0.0.1:{port}")]).unwrap();
        match zenoh::open(cfg).await {
            Ok(s) => return s,
            Err(e) => assert!(t.elapsed() < T, "no hub on port {port}: {e}"),
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
}

async fn hub_ready(port: u16) {
    let s = open_client(port).await;
    let t = Instant::now();
    while vault_events::presence::fetch_hub_presence(&s, "test", Duration::from_secs(2))
        .await
        .is_none()
    {
        assert!(t.elapsed() < T, "hub on port {port} never answered");
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    s.close().await.unwrap();
}

async fn agents_online(port: u16, devices: &[&str]) {
    let s = open_client(port).await;
    let t = Instant::now();
    loop {
        let peers = vault_events::presence::fetch_hub_presence(&s, "test", Duration::from_secs(2))
            .await
            .map(|r| r.peers)
            .unwrap_or_default();
        if devices
            .iter()
            .all(|d| peers.iter().any(|p| p.device == *d && p.online))
        {
            break;
        }
        assert!(t.elapsed() < T, "{devices:?} never came online: {peers:?}");
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    s.close().await.unwrap();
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

fn start_hub(data: &Path, port: u16, policy_dir: &Path, transfer: TransferOpts) -> Running {
    let (tx, rx) = watch::channel(false);
    let opts = hub::HubOpts {
        data_dir: data.to_path_buf(),
        listen: vec![format!("tcp/127.0.0.1:{port}")],
        connect: vec![],
        name: "test-hub".into(),
        role: vault_events::standby::HubRole::Primary,
        standby: vault_events::standby::StandbyOpts::default(),
        backup_config: None,
        backup_interval: Duration::from_secs(60),
        backup_dry_run: true,
        transfer,
        host_doorbell: false,
        policy_dir: Some(policy_dir.to_path_buf()),
    };
    let task = tokio::spawn(async move {
        hub::run(opts, Some(rx)).await.expect("hub");
    });
    Running { stop: tx, task }
}

fn start_agent(
    vault: &Path,
    state: &Path,
    device: &str,
    port: u16,
    policy_dir: &Path,
    transfer: TransferOpts,
) -> Running {
    let (tx, rx) = watch::channel(false);
    let opts = agent::AgentOpts {
        vault: vault.to_path_buf(),
        device: device.into(),
        state_dir: state.to_path_buf(),
        connect: vec![format!("tcp/127.0.0.1:{port}")],
        listen: vec![],
        max_bytes: 20 * 1024 * 1024,
        max_delete: 50,
        min_files: 100,
        debounce: Duration::from_millis(120),
        catchup_interval: Duration::from_secs(60),
        rescan_interval: Duration::from_secs(60),
        query_timeout: Duration::from_secs(5),
        program: "agent".into(),
        bisync_marker_dir: None,
        transfer,
        hub_wait: Duration::from_secs(10),
        catchup_debounce: Duration::from_millis(200),
        caps: None,
        caps_llama_url: "http://127.0.0.1:1".into(),
        caps_search_socket: state.join("no.sock"),
        caps_model_env: None,
        caps_allowlist: None,
        caps_fragments: None,
        caps_status: false,
        caps_proxy_url: "http://127.0.0.1:1".into(),
        host_doorbell: false,
        policy_dir: Some(policy_dir.to_path_buf()),
    };
    let task = tokio::spawn(async move {
        agent::run(opts, Some(rx)).await.expect("agent");
    });
    Running { stop: tx, task }
}

fn write_file(vault: &Path, rel: &str, bytes: &[u8]) {
    let p = vault.join(rel);
    if let Some(parent) = p.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(p, bytes).unwrap();
}

async fn wait_bytes(vault: &Path, rel: &str, want: &[u8]) {
    let t = Instant::now();
    let p = vault.join(rel);
    loop {
        if let Ok(b) = std::fs::read(&p) {
            if b == want {
                return;
            }
        }
        assert!(
            t.elapsed() < T,
            "timed out waiting for {rel} in {}",
            vault.display()
        );
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
}

async fn wait_absent(vault: &Path, rel: &str) {
    let t = Instant::now();
    let p = vault.join(rel);
    loop {
        if !p.exists() {
            return;
        }
        assert!(
            t.elapsed() < T,
            "timed out waiting for {rel} to vanish in {}",
            vault.display()
        );
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
}

async fn wait_hub_has(session: &zenoh::Session, from: &str, path: &str) {
    let t = Instant::now();
    loop {
        if let Ok(Some(idx)) = net::fetch_index(session, from, Duration::from_secs(2)).await {
            if idx.stamps.iter().any(|s| s.path == path && !s.deleted) {
                return;
            }
        }
        assert!(t.elapsed() < T, "hub never listed {path} for {from}");
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
}

async fn query_blob_chunk(
    session: &zenoh::Session,
    sha: &str,
    from: &str,
    src: &str,
    chunk_size: u64,
) -> Option<Vec<u8>> {
    let sel = format!("vault/blob/{sha}/0?cs={chunk_size};src={src};from={from}");
    let replies = session
        .get(sel)
        .timeout(Duration::from_secs(2))
        .await
        .ok()?;
    while let Ok(reply) = replies.recv_async().await {
        if let Ok(sample) = reply.result() {
            return Some(sample.payload().to_bytes().to_vec());
        }
    }
    None
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn five_surfaces_filtered_and_paths_hidden() {
    let tmp = tempfile::tempdir().unwrap();
    let pol_dir = tmp.path().join("Ontology");
    write_ontology(&pol_dir);

    let hub_dir = tmp.path().join("hub");
    let v_s24 = tmp.path().join("v_s24");
    let v_towerx = tmp.path().join("v_towerx");
    let v_simon = tmp.path().join("v_simon");
    std::fs::create_dir_all(&v_s24).unwrap();
    std::fs::create_dir_all(&v_towerx).unwrap();
    std::fs::create_dir_all(&v_simon).unwrap();

    // Small inline limit so Private/big.bin travels as a blob
    let transfer = TransferOpts {
        inline_max: 2048,
        chunk_size: 4096,
        ..Default::default()
    }
    .normalized();

    let port = free_port();
    let hub = start_hub(&hub_dir, port, &pol_dir, transfer.clone());
    hub_ready(port).await;

    let a_s24 = start_agent(
        &v_s24,
        &tmp.path().join("st_s24"),
        "s24",
        port,
        &pol_dir,
        transfer.clone(),
    );
    let a_towerx = start_agent(
        &v_towerx,
        &tmp.path().join("st_towerx"),
        "towerx",
        port,
        &pol_dir,
        transfer.clone(),
    );
    let a_simon = start_agent(
        &v_simon,
        &tmp.path().join("st_simon"),
        "desktop-sdf3lgo",
        port,
        &pol_dir,
        transfer.clone(),
    );
    agents_online(port, &["s24", "towerx", "desktop-sdf3lgo"]).await;

    let public_bytes = b"# Public note
Visible to everyone.";
    let secret_bytes = b"# Pawel private
Secret content.";
    let qwen_bytes = b"---
audience_id: vid:zone-qwen-only
---
Only for qwen.";
    let big_bytes: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();
    let big_sha = event::sha256_hex(&big_bytes);

    write_file(&v_s24, "Notes/public.md", public_bytes);
    write_file(&v_s24, "Private/secret.md", secret_bytes);
    write_file(&v_s24, "Notes/qwen-only.md", qwen_bytes);
    write_file(&v_s24, "Private/big.bin", &big_bytes);

    // Public note reaches all three peers.
    wait_bytes(&v_towerx, "Notes/public.md", public_bytes).await;
    wait_bytes(&v_simon, "Notes/public.md", public_bytes).await;

    // Private/ notes & blobs reach towerx (all hosted agents allowed in zone-pawel), NOT desktop-sdf3lgo.
    wait_bytes(&v_towerx, "Private/secret.md", secret_bytes).await;
    wait_bytes(&v_towerx, "Private/big.bin", &big_bytes).await;

    let client = open_client(port).await;
    wait_hub_has(&client, "s24", "Private/secret.md").await;
    wait_hub_has(&client, "s24", "Private/big.bin").await;

    // Give live events a moment to settle and confirm unauthorized peers never wrote them.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!v_simon.join("Private/secret.md").exists());
    assert!(!v_simon.join("Private/big.bin").exists());
    assert!(!v_simon.join("Notes/qwen-only.md").exists());
    // Phase 1 HostSyncAllAgentsAllowed: towerx must NOT receive zone-qwen-only.
    assert!(!v_towerx.join("Notes/qwen-only.md").exists());

    // Surface 2: vault/hub/index hides restricted paths from desktop-sdf3lgo.
    let simon_idx = net::fetch_index(&client, "desktop-sdf3lgo", Duration::from_secs(3))
        .await
        .unwrap()
        .unwrap();
    let simon_paths: Vec<&str> = simon_idx.stamps.iter().map(|s| s.path.as_str()).collect();
    assert!(simon_paths.contains(&"Notes/public.md"));
    assert!(!simon_paths.contains(&"Private/secret.md"));
    assert!(!simon_paths.contains(&"Private/big.bin"));
    assert!(!simon_paths.contains(&"Notes/qwen-only.md"));

    // Surface 1 (queryable): vault/notes/<path> denies unauthorized peer.
    assert!(net::fetch_note(
        &client,
        "Private/secret.md",
        "desktop-sdf3lgo",
        Duration::from_secs(2)
    )
    .await
    .unwrap()
    .is_none());
    assert!(
        net::fetch_note(&client, "Private/secret.md", "s24", Duration::from_secs(2))
            .await
            .unwrap()
            .is_some()
    );

    // Surface 3: vault/hub/history/<path> denies unauthorized peer, allows authorized peer.
    assert!(net::fetch_history(
        &client,
        "Private/secret.md",
        10,
        "desktop-sdf3lgo",
        Duration::from_secs(2)
    )
    .await
    .unwrap()
    .is_none());
    let s24_hist = net::fetch_history(
        &client,
        "Private/secret.md",
        10,
        "s24",
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!s24_hist.entries.is_empty());

    // Surface 4: vault/blob/<sha>/0 denies unauthorized peer from both hub and originating agent,
    // while allowing authorized peer.
    assert!(
        query_blob_chunk(&client, &big_sha, "desktop-sdf3lgo", "hub", 4096)
            .await
            .is_none()
    );
    assert!(
        query_blob_chunk(&client, &big_sha, "desktop-sdf3lgo", "s24", 4096)
            .await
            .is_none()
    );
    assert!(query_blob_chunk(&client, &big_sha, "s24", "hub", 4096)
        .await
        .is_some());

    // Surface 5: spoofed ack from unauthorized peer is ignored by hub (never recorded).
    let fake_ack = TransferAck::ok("Private/secret.md", secret_bytes.len() as u64, 5);
    let secret_sha = event::sha256_hex(secret_bytes);
    ack::publish(&client, "desktop-sdf3lgo", &secret_sha, &fake_ack)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;
    let hist_after = net::fetch_history(
        &client,
        "Private/secret.md",
        10,
        "s24",
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        !hist_after
            .acks
            .iter()
            .any(|r| r.device == "desktop-sdf3lgo"),
        "unauthorized peer ack must not be recorded: {:?}",
        hist_after.acks
    );

    client.close().await.unwrap();
    a_simon.stop().await;
    a_towerx.stop().await;
    a_s24.stop().await;
    hub.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_narrowing_widening_and_offline_catchup_without_global_tombstone() {
    let tmp = tempfile::tempdir().unwrap();
    let pol_dir = tmp.path().join("Ontology");
    write_ontology(&pol_dir);

    let hub_dir = tmp.path().join("hub");
    let v_s24 = tmp.path().join("v_s24");
    let v_simon = tmp.path().join("v_simon");
    let st_s24 = tmp.path().join("st_s24");
    let st_simon = tmp.path().join("st_simon");
    std::fs::create_dir_all(&v_s24).unwrap();
    std::fs::create_dir_all(&v_simon).unwrap();

    let port = free_port();
    let hub = start_hub(&hub_dir, port, &pol_dir, Default::default());
    hub_ready(port).await;

    let a_s24 = start_agent(&v_s24, &st_s24, "s24", port, &pol_dir, Default::default());
    let a_simon = start_agent(
        &v_simon,
        &st_simon,
        "desktop-sdf3lgo",
        port,
        &pol_dir,
        Default::default(),
    );
    agents_online(port, &["s24", "desktop-sdf3lgo"]).await;

    // 1. Live narrowing: shared note -> narrowed to vid:zone-pawel.
    let v1 = b"# Shared live
Initially public.";
    write_file(&v_s24, "Notes/live.md", v1);
    wait_bytes(&v_simon, "Notes/live.md", v1).await;

    let v2_narrow = b"---
audience_id: vid:zone-pawel
---
Now private.";
    write_file(&v_s24, "Notes/live.md", v2_narrow);
    // desktop-sdf3lgo removes Notes/live.md locally...
    wait_absent(&v_simon, "Notes/live.md").await;
    // ...WITHOUT propagating a global tombstone: s24 and hub still have it live!
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        std::fs::read(v_s24.join("Notes/live.md")).unwrap(),
        v2_narrow
    );

    let client = open_client(port).await;
    let hub_ev = net::fetch_note(&client, "Notes/live.md", "s24", Duration::from_secs(2))
        .await
        .unwrap()
        .unwrap();
    assert!(!hub_ev.stamp.deleted);

    // 2. Offline narrowing + absence != deletion + widening catch-up.
    let off_v1 = b"# Offline test
Initially public.";
    write_file(&v_s24, "Notes/offline.md", off_v1);
    wait_bytes(&v_simon, "Notes/offline.md", off_v1).await;

    // Stop desktop-sdf3lgo (goes offline).
    a_simon.stop().await;

    // While offline:
    // - s24 narrows Notes/offline.md to vid:zone-pawel
    // - s24 widens Notes/live.md back to vid:zone-all
    // - desktop-sdf3lgo creates a brand-new local note Notes/simon-local.md (not on hub -> absence != deletion)
    let off_v2_narrow = b"---
audience_id: vid:zone-pawel
---
Narrowed while offline.";
    write_file(&v_s24, "Notes/offline.md", off_v2_narrow);
    let v3_wide = b"---
audience_id: vid:zone-all
---
Widened back to all.";
    write_file(&v_s24, "Notes/live.md", v3_wide);
    let local_draft = b"# Simon local draft
Never on hub yet.";
    write_file(&v_simon, "Notes/simon-local.md", local_draft);

    // Wait until hub has both updates from s24.
    let t = Instant::now();
    loop {
        let e1 = net::fetch_note(&client, "Notes/offline.md", "s24", Duration::from_secs(2))
            .await
            .unwrap();
        let e2 = net::fetch_note(&client, "Notes/live.md", "s24", Duration::from_secs(2))
            .await
            .unwrap();
        if e1.as_ref().and_then(|e| e.content.as_deref()) == Some(off_v2_narrow)
            && e2.as_ref().and_then(|e| e.content.as_deref()) == Some(v3_wide)
        {
            break;
        }
        assert!(t.elapsed() < T, "hub never got offline updates");
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    // Existence oracle check: guessing a path desktop-sdf3lgo never had with a fake sha returns Absent.
    let oracle = net::fetch_access(
        &client,
        "Notes/offline.md",
        "desktop-sdf3lgo",
        &"0".repeat(64),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert_eq!(oracle, Some(AccessStatus::Absent));

    // Bring desktop-sdf3lgo back online -> catch-up runs!
    let a_simon = start_agent(
        &v_simon,
        &st_simon,
        "desktop-sdf3lgo",
        port,
        &pol_dir,
        Default::default(),
    );
    agents_online(port, &["s24", "desktop-sdf3lgo"]).await;

    // Offline narrowing: Notes/offline.md is removed locally on desktop-sdf3lgo, still live on s24 & hub.
    wait_absent(&v_simon, "Notes/offline.md").await;
    // Widening catch-up: Notes/live.md is delivered to desktop-sdf3lgo.
    wait_bytes(&v_simon, "Notes/live.md", v3_wide).await;
    // Absence != deletion: Notes/simon-local.md is preserved and published to hub & s24!
    wait_bytes(&v_s24, "Notes/simon-local.md", local_draft).await;
    assert_eq!(
        std::fs::read(v_simon.join("Notes/simon-local.md")).unwrap(),
        local_draft
    );
    assert_eq!(
        std::fs::read(v_s24.join("Notes/offline.md")).unwrap(),
        off_v2_narrow
    );

    let hub_off = net::fetch_note(&client, "Notes/offline.md", "s24", Duration::from_secs(2))
        .await
        .unwrap()
        .unwrap();
    assert!(!hub_off.stamp.deleted);

    client.close().await.unwrap();
    a_simon.stop().await;
    a_s24.stop().await;
    hub.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conflict_copies_agents_notes_and_cross_zone_links() {
    let tmp = tempfile::tempdir().unwrap();
    let pol_dir = tmp.path().join("Ontology");
    write_ontology(&pol_dir);

    let hub_dir = tmp.path().join("hub");
    let v_s24 = tmp.path().join("v_s24");
    let v_towerx = tmp.path().join("v_towerx");
    let v_simon = tmp.path().join("v_simon");
    std::fs::create_dir_all(&v_s24).unwrap();
    std::fs::create_dir_all(&v_towerx).unwrap();
    std::fs::create_dir_all(&v_simon).unwrap();

    let port = free_port();
    let hub = start_hub(&hub_dir, port, &pol_dir, Default::default());
    hub_ready(port).await;

    let a_s24 = start_agent(
        &v_s24,
        &tmp.path().join("st_s24"),
        "s24",
        port,
        &pol_dir,
        Default::default(),
    );
    let a_towerx = start_agent(
        &v_towerx,
        &tmp.path().join("st_towerx"),
        "towerx",
        port,
        &pol_dir,
        Default::default(),
    );
    let a_simon = start_agent(
        &v_simon,
        &tmp.path().join("st_simon"),
        "desktop-sdf3lgo",
        port,
        &pol_dir,
        Default::default(),
    );
    agents_online(port, &["s24", "towerx", "desktop-sdf3lgo"]).await;

    // 1. Original private note + conflict copy WITHOUT frontmatter (must inherit original's audience).
    let plan = b"---
audience_id: vid:zone-pawel
---
Private plan";
    let conflict_copy = b"# Older losing edit without audience frontmatter";
    write_file(&v_s24, "Notes/plan.md", plan);
    wait_bytes(&v_towerx, "Notes/plan.md", plan).await;

    let copy_path = "Notes/plan (conflict towerx 2026-12-20).md";
    write_file(&v_s24, copy_path, conflict_copy);
    wait_bytes(&v_towerx, copy_path, conflict_copy).await;

    // 2. Agents/ notes (Vaultgram request with explicit audience + folder rule under Agents/Private/).
    let req_note = b"---
to: towerx-grok
audience_ids: [ vid:zone-pawel ]
---
Private Vaultgram job";
    let thread_note = b"# Private Grok Build thread under Agents/Private/";
    write_file(&v_s24, "Agents/Requests/2026-12-20-job.md", req_note);
    write_file(&v_s24, "Agents/Private/2026-12-20-thread.md", thread_note);
    wait_bytes(&v_towerx, "Agents/Requests/2026-12-20-job.md", req_note).await;
    wait_bytes(
        &v_towerx,
        "Agents/Private/2026-12-20-thread.md",
        thread_note,
    )
    .await;

    // 3. Cross-zone links: shared note linking to restricted notes is delivered byte-for-byte unchanged.
    let cross_link = b"# Shared hub
See [[Notes/plan]] and [[Private/secret]] (vid:secret-thing).
";
    write_file(&v_s24, "Notes/cross-links.md", cross_link);
    wait_bytes(&v_simon, "Notes/cross-links.md", cross_link).await;

    tokio::time::sleep(Duration::from_millis(350)).await;
    // desktop-sdf3lgo has cross-links.md unchanged, and NONE of the restricted notes or conflict copy.
    assert_eq!(
        std::fs::read(v_simon.join("Notes/cross-links.md")).unwrap(),
        cross_link
    );
    assert!(!v_simon.join("Notes/plan.md").exists());
    assert!(!v_simon.join(copy_path).exists());
    assert!(!v_simon.join("Agents/Requests/2026-12-20-job.md").exists());
    assert!(!v_simon.join("Agents/Private/2026-12-20-thread.md").exists());

    let client = open_client(port).await;
    let simon_idx = net::fetch_index(&client, "desktop-sdf3lgo", Duration::from_secs(2))
        .await
        .unwrap()
        .unwrap();
    let paths: Vec<&str> = simon_idx.stamps.iter().map(|s| s.path.as_str()).collect();
    assert!(paths.contains(&"Notes/cross-links.md"));
    assert!(!paths.contains(&"Notes/plan.md"));
    assert!(!paths.contains(&copy_path));
    assert!(!paths.contains(&"Agents/Requests/2026-12-20-job.md"));
    assert!(!paths.contains(&"Agents/Private/2026-12-20-thread.md"));

    // Verify hub/notes key query also denies conflict copy to desktop-sdf3lgo
    assert!(key::path_to_access_key(copy_path).is_ok());
    assert!(net::fetch_note(
        &client,
        copy_path,
        "desktop-sdf3lgo",
        Duration::from_secs(2)
    )
    .await
    .unwrap()
    .is_none());

    client.close().await.unwrap();
    a_simon.stop().await;
    a_towerx.stop().await;
    a_s24.stop().await;
    hub.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_policy_loaded_from_vault_and_reloaded_on_update() {
    let tmp = tempfile::tempdir().unwrap();
    let hub_dir = tmp.path().join("hub");
    let v_s24 = tmp.path().join("v_s24");
    let v_simon = tmp.path().join("v_simon");
    std::fs::create_dir_all(&v_s24).unwrap();
    std::fs::create_dir_all(&v_simon).unwrap();

    // Seed Ontology/instances/*.ttl inside s24's vault (policy_dir = None on hub & agents).
    write_ontology(&v_s24.join("Ontology"));
    let port = free_port();

    let (htx, hrx) = watch::channel(false);
    let hopts = hub::HubOpts {
        data_dir: hub_dir.clone(),
        listen: vec![format!("tcp/127.0.0.1:{port}")],
        connect: vec![],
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
    let htask = tokio::spawn(async move {
        hub::run(hopts, Some(hrx)).await.expect("hub");
    });
    let hub = Running {
        stop: htx,
        task: htask,
    };
    hub_ready(port).await;

    let make_agent = |vault: &Path, state: &Path, device: &str| {
        let (tx, rx) = watch::channel(false);
        let opts = agent::AgentOpts {
            vault: vault.to_path_buf(),
            device: device.into(),
            state_dir: state.to_path_buf(),
            connect: vec![format!("tcp/127.0.0.1:{port}")],
            listen: vec![],
            max_bytes: 20 * 1024 * 1024,
            max_delete: 50,
            min_files: 100,
            debounce: Duration::from_millis(120),
            catchup_interval: Duration::from_secs(60),
            rescan_interval: Duration::from_secs(60),
            query_timeout: Duration::from_secs(5),
            program: "agent".into(),
            bisync_marker_dir: None,
            transfer: Default::default(),
            hub_wait: Duration::from_secs(10),
            catchup_debounce: Duration::from_millis(200),
            caps: None,
            caps_llama_url: "http://127.0.0.1:1".into(),
            caps_search_socket: state.join("no.sock"),
            caps_model_env: None,
            caps_allowlist: None,
            caps_fragments: None,
            caps_status: false,
            caps_proxy_url: "http://127.0.0.1:1".into(),
            host_doorbell: false,
            policy_dir: None,
        };
        let task = tokio::spawn(async move {
            agent::run(opts, Some(rx)).await.expect("agent");
        });
        Running { stop: tx, task }
    };

    let a_s24 = make_agent(&v_s24, &tmp.path().join("st_s24"), "s24");
    let a_simon = make_agent(&v_simon, &tmp.path().join("st_simon"), "desktop-sdf3lgo");
    agents_online(port, &["s24", "desktop-sdf3lgo"]).await;

    // Wait for Ontology/instances/security.ttl to sync to desktop-sdf3lgo.
    wait_bytes(
        &v_simon,
        "Ontology/instances/security.ttl",
        SECURITY_TTL.as_bytes(),
    )
    .await;

    // Initially Notes/folder-test/a.md is vid:zone-all -> reaches desktop-sdf3lgo.
    let body = b"# Folder rule reload test";
    write_file(&v_s24, "Notes/folder-test/a.md", body);
    wait_bytes(&v_simon, "Notes/folder-test/a.md", body).await;

    // Now update Ontology/instances/security.ttl in the vault to restrict Notes/folder-test/ to vid:zone-pawel.
    let updated_sec = format!(
        "{SECURITY_TTL}\nvid:rule-folder-test a vault:FolderVisibilityRule ;\n    vault:folderPrefix \"Notes/folder-test/\" ;\n    vault:defaultAudience vid:zone-pawel ;\n    vault:allowWidening false .\n"
    );
    write_file(
        &v_s24,
        "Ontology/instances/security.ttl",
        updated_sec.as_bytes(),
    );

    // desktop-sdf3lgo reloads policy and prunes Notes/folder-test/a.md locally without propagating a tombstone!
    wait_absent(&v_simon, "Notes/folder-test/a.md").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        std::fs::read(v_s24.join("Notes/folder-test/a.md")).unwrap(),
        body
    );

    let client = open_client(port).await;
    let simon_idx = net::fetch_index(&client, "desktop-sdf3lgo", Duration::from_secs(2))
        .await
        .unwrap()
        .unwrap();
    assert!(
        !simon_idx
            .stamps
            .iter()
            .any(|s| s.path == "Notes/folder-test/a.md"),
        "hub must reload policy from store and filter Notes/folder-test/a.md"
    );
    let s24_ev = net::fetch_note(
        &client,
        "Notes/folder-test/a.md",
        "s24",
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!s24_ev.stamp.deleted);

    client.close().await.unwrap();
    a_simon.stop().await;
    a_s24.stop().await;
    hub.stop().await;
}
