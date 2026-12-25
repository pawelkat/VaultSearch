//! End-to-end tests for the active-passive standby hub over real Zenoh
//! sessions: a standalone router (modelling note4c's zenohd), a primary hub,
//! a client-mode standby hub, and agents on loopback TCP.

use std::path::Path;
use std::time::{Duration, Instant};

use tokio::sync::watch;
use tokio::task::JoinHandle;
use vault_events::ack::{self, TransferAck};
use vault_events::blob::TransferOpts;
use vault_events::event::NoteEvent;
use vault_events::standby::{self, HubRole, ReplicaMarker, StandbyOpts};
use vault_events::store::HubStore;
use vault_events::{hub, net, presence};

const T: Duration = Duration::from_secs(20);

const MINIMAL_POLICY_TTL: &str = r#"
@prefix vault: <https://pawelkat.github.io/vault-ontology/ns#> .
@prefix zorg:  <https://pawelkat.github.io/vault-ontology/zorg#> .
@prefix vid:   <https://pawelkat.github.io/vault-ontology/id/> .

vid:box a vault:Device, zorg:CloudHost ; vault:deviceId "box" .
vid:note4c a vault:Device, zorg:Phone ; vault:deviceId "note4c" .
vid:s24 a vault:Device, zorg:Phone ; vault:deviceId "s24" .
vid:guest a vault:Device, zorg:ZorgMember ; vault:deviceId "guest" .

vid:zone-all a vault:SecurityZone ;
    vault:zoneSlug "all" ;
    vault:isUniversalZone true ;
    vault:hidePathsFromNonMembers false .

vid:zone-pawel a vault:SecurityZone ;
    vault:zoneSlug "pawel" ;
    vault:hidePathsFromNonMembers true ;
    vault:hasMemberDevice vid:box, vid:note4c, vid:s24 .

vid:rule-vault-root a vault:FolderVisibilityRule ;
    vault:folderPrefix "" ;
    vault:defaultAudience vid:zone-all ;
    vault:allowWidening true .

vid:rule-private a vault:FolderVisibilityRule ;
    vault:folderPrefix "Private/" ;
    vault:defaultAudience vid:zone-pawel ;
    vault:allowWidening false .
"#;

fn free_port() -> u16 {
    use std::sync::atomic::{AtomicU16, Ordering};
    const LOW: u16 = 22_000;
    const SPAN: u16 = 8_000;
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let start = (std::process::id() * 197 % SPAN as u32) as u16;
    loop {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = LOW + (start + n) % SPAN;
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}

struct Running {
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl Running {
    async fn stop(self) {
        let _ = self.stop.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(5), self.task).await;
    }
}

async fn open_router(port: u16) -> zenoh::Session {
    let cfg = net::router_config(&[format!("tcp/127.0.0.1:{port}")], &[]).unwrap();
    zenoh::open(cfg).await.unwrap()
}

async fn open_client(port: u16) -> zenoh::Session {
    let t = Instant::now();
    loop {
        let cfg = net::client_config(&[format!("tcp/127.0.0.1:{port}")]).unwrap();
        match zenoh::open(cfg).await {
            Ok(s) => return s,
            Err(e) => assert!(t.elapsed() < T, "no router on {port}: {e}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn start_primary(
    data: &Path,
    primary_port: u16,
    connect: Vec<String>,
    transfer: TransferOpts,
    standby_opts: StandbyOpts,
) -> Running {
    let (tx, rx) = watch::channel(false);
    let opts = hub::HubOpts {
        data_dir: data.to_path_buf(),
        listen: vec![format!("tcp/127.0.0.1:{primary_port}")],
        connect,
        name: "primary".into(),
        role: HubRole::Primary,
        standby: standby_opts,
        backup_config: None,
        backup_interval: Duration::from_secs(3600),
        backup_dry_run: true,
        transfer,
        host_doorbell: false,
        policy_dir: None,
    };
    let task = tokio::spawn(async move {
        hub::run(opts, Some(rx)).await.unwrap();
    });
    Running { stop: tx, task }
}

fn start_standby(
    data: &Path,
    router_port: u16,
    transfer: TransferOpts,
    standby_opts: StandbyOpts,
) -> Running {
    let (tx, rx) = watch::channel(false);
    let opts = hub::HubOpts {
        data_dir: data.to_path_buf(),
        listen: vec![], // client mode — no --listen
        connect: vec![format!("tcp/127.0.0.1:{router_port}")],
        name: "note4c-standby".into(),
        role: HubRole::Standby,
        standby: standby_opts,
        backup_config: None,
        backup_interval: Duration::from_secs(3600),
        backup_dry_run: true,
        transfer,
        host_doorbell: false,
        policy_dir: None,
    };
    let task = tokio::spawn(async move {
        hub::run(opts, Some(rx)).await.unwrap();
    });
    Running { stop: tx, task }
}

async fn wait_for<F, Fut>(label: &str, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let t = Instant::now();
    while !f().await {
        assert!(t.elapsed() < T, "timed out waiting for: {label}");
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn phase1_passive_replication_bootstrap_blobs_tombstones_and_restart() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("vault_events=debug,zenoh=warn")
        .with_test_writer()
        .try_init();
    let tmp = tempfile::tempdir().unwrap();
    let router_port = free_port();
    let primary_port = free_port();
    let _router = open_router(router_port).await;

    let transfer = TransferOpts {
        inline_max: 2048,
        chunk_size: 4096,
        chunk_timeout: Duration::from_secs(3),
        ..Default::default()
    };

    // Pre-seed primary store with policy, a regular note, a private note,
    // a tombstone, and a blob-sized note.
    let primary_dir = tmp.path().join("primary");
    {
        let mut st =
            HubStore::open_with(&primary_dir, transfer.inline_max, transfer.chunk_size).unwrap();
        let pol_ev = NoteEvent::put(
            "Ontology/instances/zones.ttl",
            MINIMAL_POLICY_TTL.as_bytes().to_vec(),
            "box",
            1,
            None,
            1000,
        );
        assert!(st.offer(&pol_ev).unwrap());

        let pub_ev = NoteEvent::put(
            "Notes/hello.md",
            b"hello world".to_vec(),
            "box",
            1,
            None,
            1001,
        );
        assert!(st.offer(&pub_ev).unwrap());

        let priv_ev = NoteEvent::put(
            "Private/secret.md",
            b"top secret pawel note".to_vec(),
            "box",
            1,
            None,
            1002,
        );
        assert!(st.offer(&priv_ev).unwrap());

        let tomb_ev = NoteEvent::delete("Notes/gone.md", "box", 2, None, 1003);
        assert!(st.offer(&tomb_ev).unwrap());

        // Blob-sized file (> 2048 B inline_max, multi-chunk at 4096 B).
        let blob_bytes: Vec<u8> = (0..10_000usize).map(|i| (i % 251) as u8).collect();
        let blob_ev = NoteEvent::put("Attachments/big.bin", blob_bytes, "box", 1, None, 1004);
        assert!(st.offer(&blob_ev).unwrap());
    }

    let standby_opts = StandbyOpts {
        replication_interval: Duration::from_secs(1),
        query_timeout: Duration::from_secs(3),
        ..Default::default()
    };

    let primary = start_primary(
        &primary_dir,
        primary_port,
        vec![format!("tcp/127.0.0.1:{router_port}")],
        transfer.clone(),
        standby_opts.clone(),
    );

    let client = open_client(router_port).await;
    wait_for("primary presence", || async {
        presence::fetch_hub_presence(&client, "s24", Duration::from_secs(2))
            .await
            .is_some()
    })
    .await;

    // Publish an ack on primary so we verify ack replication too.
    let hello_sha = HubStore::open_with(&primary_dir, transfer.inline_max, transfer.chunk_size)
        .unwrap()
        .stamp("Notes/hello.md")
        .unwrap()
        .sha256
        .clone();
    ack::publish(
        &client,
        "s24",
        &hello_sha,
        &TransferAck::ok("Notes/hello.md", 11, 42),
    )
    .await
    .unwrap();

    // Start standby in client mode (no --listen).
    let standby_dir = tmp.path().join("standby");
    let standby = start_standby(
        &standby_dir,
        router_port,
        transfer.clone(),
        standby_opts.clone(),
    );

    // Wait for standby to finish Bootstrap -> Passive and write replica.json.
    wait_for("standby passive + replica.json", || async {
        let marker = ReplicaMarker::load(&standby_dir);
        let status = standby::discover_replicas(&client, Duration::from_secs(2))
            .await
            .unwrap_or_default()
            .into_iter()
            .find(|r| r.hub == "note4c-standby");
        marker.is_some_and(|m| m.policy_loaded && m.entry_count >= 5)
            && status.is_some_and(|s| s.state == "passive" && !s.serving && s.policy_loaded)
    })
    .await;

    // Verify standby replicated notes, private note (unfiltered!), tombstone,
    // blob bytes, and acks.
    {
        let st =
            HubStore::open_with(&standby_dir, transfer.inline_max, transfer.chunk_size).unwrap();
        assert_eq!(st.stamp("Notes/hello.md").unwrap().version, 1);
        assert_eq!(st.stamp("Private/secret.md").unwrap().version, 1);
        assert!(st.stamp("Notes/gone.md").unwrap().deleted);
        let big_stamp = st.stamp("Attachments/big.bin").unwrap();
        assert!(st.blobs().has(&big_stamp.sha256), "blob bytes replicated");
        let acks = vault_events::ack::AckStore::open(&standby_dir).unwrap();
        assert!(
            acks.confirmed(&hello_sha).iter().any(|r| r.device == "s24"),
            "ack replicated"
        );
    }

    // Verify passive standby does NOT answer vault/hub/index when primary is stopped!
    // (In Phase 1, standby never promotes.)
    standby.stop().await;

    // While standby is down, publish a new note and a delete to primary.
    let v2 = NoteEvent::put(
        "Notes/missed.md",
        b"while standby down".to_vec(),
        "s24",
        1,
        None,
        2000,
    );
    net::publish(&client, &v2).await.unwrap();
    let del = NoteEvent::delete("Notes/hello.md", "s24", 2, Some(hello_sha), 2001);
    net::publish(&client, &del).await.unwrap();

    wait_for("primary stores missed + delete", || async {
        let idx = net::fetch_index(&client, "s24", Duration::from_secs(2))
            .await
            .ok()
            .flatten();
        idx.is_some_and(|i| {
            i.stamps.iter().any(|s| s.path == "Notes/missed.md")
                && i.stamps
                    .iter()
                    .any(|s| s.path == "Notes/hello.md" && s.deleted)
        })
    })
    .await;

    // Restart standby; it must catch up both the missed note and the tombstone.
    let standby2 = start_standby(&standby_dir, router_port, transfer.clone(), standby_opts);
    wait_for("standby catches up after restart", || async {
        let replicas = standby::discover_replicas(&client, Duration::from_secs(2))
            .await
            .unwrap_or_default();
        replicas.into_iter().any(|r| {
            r.hub == "note4c-standby"
                && r.state == "passive"
                && r.stamps.iter().any(|s| s.path == "Notes/missed.md")
                && r.stamps
                    .iter()
                    .any(|s| s.path == "Notes/hello.md" && s.deleted)
        })
    })
    .await;

    // Stop primary; verify passive standby does not answer vault/hub/index.
    primary.stop().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let idx = net::fetch_index(&client, "s24", Duration::from_secs(1))
        .await
        .unwrap();
    assert!(
        idx.is_none(),
        "Phase 1 passive standby must not answer index"
    );

    standby2.stop().await;
    client.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn phase2_failover_promotes_serves_agent_catchup_and_enforces_policy() {
    let tmp = tempfile::tempdir().unwrap();
    let router_port = free_port();
    let primary_port = free_port();
    let _router = open_router(router_port).await;

    let transfer = TransferOpts {
        inline_max: 2048,
        chunk_size: 4096,
        chunk_timeout: Duration::from_secs(2),
        ..Default::default()
    };

    let primary_dir = tmp.path().join("primary");
    {
        let mut st =
            HubStore::open_with(&primary_dir, transfer.inline_max, transfer.chunk_size).unwrap();
        st.offer(&NoteEvent::put(
            "Ontology/instances/zones.ttl",
            MINIMAL_POLICY_TTL.as_bytes().to_vec(),
            "box",
            1,
            None,
            1000,
        ))
        .unwrap();
        st.offer(&NoteEvent::put(
            "Notes/hello.md",
            b"from primary".to_vec(),
            "box",
            1,
            None,
            1001,
        ))
        .unwrap();
        st.offer(&NoteEvent::put(
            "Private/secret.md",
            b"pawel eyes only".to_vec(),
            "box",
            1,
            None,
            1002,
        ))
        .unwrap();
        let big: Vec<u8> = (0..6000usize).map(|i| (i % 239) as u8).collect();
        st.offer(&NoteEvent::put(
            "Attachments/big.bin",
            big,
            "box",
            1,
            None,
            1003,
        ))
        .unwrap();
    }

    let standby_opts = StandbyOpts {
        replication_interval: Duration::from_secs(1),
        promote_grace: Duration::from_secs(1),
        promote_cooldown: Duration::from_secs(5),
        stale_limit: Duration::from_secs(600),
        query_timeout: Duration::from_secs(1),
        ..Default::default()
    };

    let primary = start_primary(
        &primary_dir,
        primary_port,
        vec![format!("tcp/127.0.0.1:{router_port}")],
        transfer.clone(),
        standby_opts.clone(),
    );

    let client = open_client(router_port).await;
    wait_for("primary presence", || async {
        presence::fetch_hub_presence(&client, "s24", Duration::from_secs(2))
            .await
            .is_some()
    })
    .await;

    let standby_dir = tmp.path().join("standby");
    let standby = start_standby(&standby_dir, router_port, transfer.clone(), standby_opts);

    wait_for("standby passive", || async {
        standby::discover_replicas(&client, Duration::from_secs(1))
            .await
            .unwrap_or_default()
            .into_iter()
            .any(|r| r.hub == "note4c-standby" && r.state == "passive" && !r.serving)
    })
    .await;

    // Kill primary -> standby must promote to Active after promote_grace.
    primary.stop().await;

    wait_for("standby promotes to Active", || async {
        let idx = net::fetch_index(&client, "s24", Duration::from_secs(1))
            .await
            .ok()
            .flatten();
        let pres = presence::fetch_hub_presence(&client, "s24", Duration::from_secs(1)).await;
        idx.is_some_and(|i| i.hub == "note4c-standby")
            && pres.is_some_and(|p| p.hub == "note4c-standby")
    })
    .await;

    // Security-zone parity: s24 (zone-pawel) sees Private/secret.md; guest does NOT.
    let s24_idx = net::fetch_index(&client, "s24", Duration::from_secs(2))
        .await
        .unwrap()
        .unwrap();
    assert!(s24_idx.stamps.iter().any(|s| s.path == "Private/secret.md"));
    let guest_idx = net::fetch_index(&client, "guest", Duration::from_secs(2))
        .await
        .unwrap()
        .unwrap();
    assert!(guest_idx.stamps.iter().any(|s| s.path == "Notes/hello.md"));
    assert!(
        !guest_idx
            .stamps
            .iter()
            .any(|s| s.path == "Private/secret.md"),
        "promoted standby must enforce security-zone filtering"
    );

    // Start a real agent (zero client changes!) and verify it catches up notes + blob from standby.
    let agent_vault = tmp.path().join("s24-vault");
    let agent_state = tmp.path().join("s24-state");
    std::fs::create_dir_all(&agent_vault).unwrap();
    let (atx, arx) = watch::channel(false);
    let aopts = vault_events::agent::AgentOpts {
        vault: agent_vault.clone(),
        device: "s24".into(),
        state_dir: agent_state,
        connect: vec![format!("tcp/127.0.0.1:{router_port}")],
        listen: vec![],
        max_bytes: 1 << 20,
        max_delete: 50,
        min_files: 0,
        debounce: Duration::from_millis(50),
        catchup_interval: Duration::from_secs(2),
        rescan_interval: Duration::from_secs(4),
        query_timeout: Duration::from_secs(3),
        program: vault_events::agent::DEFAULT_PROGRAM.into(),
        bisync_marker_dir: None,
        transfer: transfer.clone(),
        hub_wait: Duration::from_secs(5),
        catchup_debounce: Duration::from_millis(100),
        caps: None,
        caps_llama_url: "http://127.0.0.1:1".into(),
        caps_search_socket: std::env::temp_dir().join("vault-search-standby-test.sock"),
        caps_model_env: None,
        caps_allowlist: None,
        caps_fragments: None,
        caps_status: false,
        caps_proxy_url: "http://127.0.0.1:1".into(),
        host_doorbell: false,
        policy_dir: None,
    };
    let agent_task = tokio::spawn(async move {
        vault_events::agent::run(aopts, Some(arx)).await.unwrap();
    });

    wait_for("agent catches up from promoted standby", || async {
        agent_vault.join("Notes/hello.md").exists()
            && agent_vault.join("Private/secret.md").exists()
            && agent_vault.join("Attachments/big.bin").exists()
    })
    .await;
    assert_eq!(
        std::fs::read_to_string(agent_vault.join("Notes/hello.md")).unwrap(),
        "from primary"
    );
    assert_eq!(
        std::fs::read(agent_vault.join("Attachments/big.bin"))
            .unwrap()
            .len(),
        6000
    );

    let _ = atx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), agent_task).await;
    standby.stop().await;
    client.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn phase2_fail_closed_uninitialized_missing_policy_and_stale() {
    let tmp = tempfile::tempdir().unwrap();
    let router_port = free_port();
    let _router = open_router(router_port).await;
    let client = open_client(router_port).await;

    let transfer = TransferOpts {
        inline_max: 2048,
        chunk_size: 4096,
        chunk_timeout: Duration::from_secs(1),
        ..Default::default()
    };
    let fast_opts = StandbyOpts {
        replication_interval: Duration::from_millis(400),
        promote_grace: Duration::from_millis(500),
        promote_cooldown: Duration::from_secs(5),
        stale_limit: Duration::from_secs(2),
        query_timeout: Duration::from_millis(500),
        require_policy: true,
        ..Default::default()
    };

    // Case A: Uninitialized standby (no replica.json) with no primary -> refuses promotion.
    let dir_a = tmp.path().join("standby-uninit");
    let sb_a = start_standby(&dir_a, router_port, transfer.clone(), fast_opts.clone());
    tokio::time::sleep(Duration::from_millis(1400)).await;
    assert!(
        net::fetch_index(&client, "s24", Duration::from_millis(600))
            .await
            .unwrap()
            .is_none(),
        "uninitialized standby must not promote"
    );
    sb_a.stop().await;

    // Case B: Primary without policy files -> standby replicates notes, writes marker with
    // policy_loaded=false, and refuses to promote when primary disappears (never serves allow-all).
    let primary_port = free_port();
    let primary_dir = tmp.path().join("primary-nopol");
    {
        let mut st =
            HubStore::open_with(&primary_dir, transfer.inline_max, transfer.chunk_size).unwrap();
        st.offer(&NoteEvent::put(
            "Notes/only.md",
            b"no policy".to_vec(),
            "box",
            1,
            None,
            1000,
        ))
        .unwrap();
    }
    let primary = start_primary(
        &primary_dir,
        primary_port,
        vec![format!("tcp/127.0.0.1:{router_port}")],
        transfer.clone(),
        fast_opts.clone(),
    );
    wait_for("primary-nopol presence", || async {
        presence::fetch_hub_presence(&client, "s24", Duration::from_secs(1))
            .await
            .is_some()
    })
    .await;
    let dir_b = tmp.path().join("standby-nopol");
    let sb_b = start_standby(&dir_b, router_port, transfer.clone(), fast_opts.clone());
    wait_for(
        "standby-nopol writes marker with policy_loaded=false",
        || async {
            ReplicaMarker::load(&dir_b).is_some_and(|m| !m.policy_loaded && m.entry_count == 1)
        },
    )
    .await;
    primary.stop().await;
    tokio::time::sleep(Duration::from_millis(1400)).await;
    assert!(
        net::fetch_index(&client, "s24", Duration::from_millis(600))
            .await
            .unwrap()
            .is_none(),
        "standby without policy files must refuse promotion (fail closed)"
    );
    sb_b.stop().await;

    // Case C: Stale replica.json (last_pass_ms far in the past) with policy present -> refuses promotion.
    let dir_c = tmp.path().join("standby-stale");
    {
        let mut st = HubStore::open_with(&dir_c, transfer.inline_max, transfer.chunk_size).unwrap();
        st.offer(&NoteEvent::put(
            "Ontology/instances/zones.ttl",
            MINIMAL_POLICY_TTL.as_bytes().to_vec(),
            "box",
            1,
            None,
            1000,
        ))
        .unwrap();
        ReplicaMarker {
            format: 1,
            last_pass_ms: 1_000, // very old (> stale_limit)
            primary_name: "primary".into(),
            entry_count: 1,
            policy_loaded: true,
            policy_files: 1,
        }
        .save(&dir_c)
        .unwrap();
    }
    let sb_c = start_standby(&dir_c, router_port, transfer, fast_opts);
    tokio::time::sleep(Duration::from_millis(1400)).await;
    assert!(
        net::fetch_index(&client, "s24", Duration::from_millis(600))
            .await
            .unwrap()
            .is_none(),
        "stale standby must refuse promotion"
    );
    sb_c.stop().await;

    client.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn phase3_failback_preserves_writes_deletes_blobs_acks_and_history() {
    let tmp = tempfile::tempdir().unwrap();
    let router_port = free_port();
    let primary_port = free_port();
    let _router = open_router(router_port).await;

    let transfer = TransferOpts {
        inline_max: 2048,
        chunk_size: 4096,
        chunk_timeout: Duration::from_secs(2),
        ..Default::default()
    };

    let primary_dir = tmp.path().join("primary");
    let to_delete_sha: String;
    let hello_v1_sha: String;
    {
        let mut st =
            HubStore::open_with(&primary_dir, transfer.inline_max, transfer.chunk_size).unwrap();
        st.offer(&NoteEvent::put(
            "Ontology/instances/zones.ttl",
            MINIMAL_POLICY_TTL.as_bytes().to_vec(),
            "box",
            1,
            None,
            1000,
        ))
        .unwrap();
        let hello = NoteEvent::put("Notes/hello.md", b"v1".to_vec(), "box", 1, None, 1001);
        hello_v1_sha = hello.stamp.sha256.clone();
        st.offer(&hello).unwrap();
        let to_del = NoteEvent::put("Notes/to-delete.md", b"bye".to_vec(), "box", 1, None, 1002);
        to_delete_sha = to_del.stamp.sha256.clone();
        st.offer(&to_del).unwrap();
    }

    let standby_opts = StandbyOpts {
        replication_interval: Duration::from_secs(1),
        promote_grace: Duration::from_secs(1),
        promote_cooldown: Duration::from_secs(5),
        stale_limit: Duration::from_secs(600),
        reconcile_wait: Duration::from_secs(5),
        query_timeout: Duration::from_secs(2),
        ..Default::default()
    };

    let primary = start_primary(
        &primary_dir,
        primary_port,
        vec![format!("tcp/127.0.0.1:{router_port}")],
        transfer.clone(),
        standby_opts.clone(),
    );

    let client = open_client(router_port).await;
    wait_for("primary presence", || async {
        presence::fetch_hub_presence(&client, "s24", Duration::from_secs(1))
            .await
            .is_some()
    })
    .await;

    let standby_dir = tmp.path().join("standby");
    let standby = start_standby(
        &standby_dir,
        router_port,
        transfer.clone(),
        standby_opts.clone(),
    );
    wait_for("standby passive", || async {
        standby::discover_replicas(&client, Duration::from_secs(1))
            .await
            .unwrap_or_default()
            .into_iter()
            .any(|r| r.hub == "note4c-standby" && r.state == "passive" && !r.serving)
    })
    .await;

    // 1. Primary goes down -> standby promotes to Active.
    primary.stop().await;
    wait_for("standby promotes to Active", || async {
        net::fetch_index(&client, "s24", Duration::from_secs(1))
            .await
            .ok()
            .flatten()
            .is_some_and(|i| i.hub == "note4c-standby")
    })
    .await;

    // 2. Writes, edits, deletes, blobs, and acks happen during failover.
    let new_ev = NoteEvent::put(
        "Notes/during-failover.md",
        b"created during failover".to_vec(),
        "s24",
        1,
        None,
        2000,
    );
    let new_sha = new_ev.stamp.sha256.clone();
    net::publish(&client, &new_ev).await.unwrap();

    let edit_ev = NoteEvent::put(
        "Notes/hello.md",
        b"v2 during failover".to_vec(),
        "s24",
        2,
        Some(hello_v1_sha),
        2001,
    );
    net::publish(&client, &edit_ev).await.unwrap();

    let del_ev = NoteEvent::delete("Notes/to-delete.md", "s24", 2, Some(to_delete_sha), 2002);
    net::publish(&client, &del_ev).await.unwrap();

    let failover_blob: Vec<u8> = (0..5500usize).map(|i| (i % 223) as u8).collect();
    let blob_ev = NoteEvent::put(
        "Attachments/failover.bin",
        failover_blob,
        "s24",
        1,
        None,
        2003,
    );
    let blob_sha = blob_ev.stamp.sha256.clone();
    net::publish(&client, &blob_ev).await.unwrap();

    wait_for(
        "standby ingests failover writes + delete + blob",
        || async {
            let idx = net::fetch_index(&client, "s24", Duration::from_secs(1))
                .await
                .ok()
                .flatten();
            idx.is_some_and(|i| {
                i.stamps
                    .iter()
                    .any(|s| s.path == "Notes/during-failover.md")
                    && i.stamps
                        .iter()
                        .any(|s| s.path == "Notes/hello.md" && s.version == 2)
                    && i.stamps
                        .iter()
                        .any(|s| s.path == "Notes/to-delete.md" && s.deleted && s.version == 2)
                    && i.stamps
                        .iter()
                        .any(|s| s.path == "Attachments/failover.bin")
            })
        },
    )
    .await;

    ack::publish(
        &client,
        "s24",
        &new_sha,
        &TransferAck::ok("Notes/during-failover.md", 23, 15),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    // 3. Primary returns! Must reconcile BEFORE serving, and standby must demote -> Passive.
    let primary2_port = free_port();
    let primary2 = start_primary(
        &primary_dir,
        primary2_port,
        vec![format!("tcp/127.0.0.1:{router_port}")],
        transfer.clone(),
        standby_opts,
    );

    wait_for("primary serving and standby back to Passive", || async {
        let idx = net::fetch_index(&client, "s24", Duration::from_secs(1))
            .await
            .ok()
            .flatten();
        let sb = standby::discover_replicas(&client, Duration::from_secs(1))
            .await
            .unwrap_or_default()
            .into_iter()
            .find(|r| r.hub == "note4c-standby");
        idx.is_some_and(|i| i.hub == "primary")
            && sb.is_some_and(|s| s.state == "passive" && !s.serving)
    })
    .await;

    // 4. Verify primary kept every failover write, edit, tombstone (anti-resurrection!), blob, ack, and history cause.
    {
        let st =
            HubStore::open_with(&primary_dir, transfer.inline_max, transfer.chunk_size).unwrap();
        assert_eq!(st.stamp("Notes/during-failover.md").unwrap().version, 1);
        assert_eq!(st.stamp("Notes/hello.md").unwrap().version, 2);
        let td = st.stamp("Notes/to-delete.md").unwrap();
        assert!(
            td.deleted && td.version == 2,
            "failover delete must survive failback"
        );
        assert!(
            st.blobs().has(&blob_sha),
            "failover blob must survive failback"
        );

        let acks = vault_events::ack::AckStore::open(&primary_dir).unwrap();
        assert!(
            acks.confirmed(&new_sha).iter().any(|r| r.device == "s24"),
            "failover ack must merge into primary"
        );

        let hist = vault_events::history::History::open(&primary_dir);
        let entries = hist.query("Notes/during-failover.md", 10).unwrap();
        assert!(
            entries
                .iter()
                .any(|e| e.cause.as_deref() == Some(vault_events::event::cause::STANDBY_RECONCILE)),
            "reconciled entry must carry standby-reconcile cause: {entries:?}"
        );
    }

    primary2.stop().await;
    standby.stop().await;
    client.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn phase3_split_brain_converges_without_resurrection_and_caps_v3_valid() {
    let tmp = tempfile::tempdir().unwrap();
    let router_port = free_port();
    let primary_port = free_port();
    let _router = open_router(router_port).await;

    let transfer = TransferOpts {
        inline_max: 2048,
        chunk_size: 4096,
        chunk_timeout: Duration::from_secs(2),
        ..Default::default()
    };

    // Simulate healed split-brain: each hub accumulated divergent writes and deletes.
    let primary_dir = tmp.path().join("primary");
    let standby_dir = tmp.path().join("standby");
    {
        let mut p =
            HubStore::open_with(&primary_dir, transfer.inline_max, transfer.chunk_size).unwrap();
        let mut s =
            HubStore::open_with(&standby_dir, transfer.inline_max, transfer.chunk_size).unwrap();

        let pol = NoteEvent::put(
            "Ontology/instances/zones.ttl",
            MINIMAL_POLICY_TTL.as_bytes().to_vec(),
            "box",
            1,
            None,
            1000,
        );
        p.offer(&pol).unwrap();
        s.offer(&pol).unwrap();

        // Only on primary (must NOT be deleted when reconciling from standby).
        p.offer(&NoteEvent::put(
            "Notes/only-on-primary.md",
            b"primary side".to_vec(),
            "box",
            1,
            None,
            1010,
        ))
        .unwrap();

        // Only on standby (must NOT be deleted when reconciling from primary).
        s.offer(&NoteEvent::put(
            "Notes/only-on-standby.md",
            b"standby side".to_vec(),
            "s24",
            1,
            None,
            1011,
        ))
        .unwrap();

        // Deleted on primary (v2 tombstone) while standby still has v1 live -> tombstone wins!
        let dp_v1 = NoteEvent::put(
            "Notes/del-on-primary.md",
            b"old".to_vec(),
            "box",
            1,
            None,
            1001,
        );
        let dp_v2 = NoteEvent::delete(
            "Notes/del-on-primary.md",
            "box",
            2,
            Some(dp_v1.stamp.sha256.clone()),
            1020,
        );
        p.offer(&dp_v2).unwrap();
        s.offer(&dp_v1).unwrap();

        // Deleted on standby (v2 tombstone) while primary still has v1 live -> tombstone wins!
        let ds_v1 = NoteEvent::put(
            "Notes/del-on-standby.md",
            b"old".to_vec(),
            "s24",
            1,
            None,
            1001,
        );
        let ds_v2 = NoteEvent::delete(
            "Notes/del-on-standby.md",
            "s24",
            2,
            Some(ds_v1.stamp.sha256.clone()),
            1021,
        );
        p.offer(&ds_v1).unwrap();
        s.offer(&ds_v2).unwrap();

        // Concurrent versions: standby has v3, primary has v2 -> v3 wins on both.
        p.offer(&NoteEvent::put(
            "Notes/shared.md",
            b"v2".to_vec(),
            "box",
            2,
            None,
            1030,
        ))
        .unwrap();
        s.offer(&NoteEvent::put(
            "Notes/shared.md",
            b"v3".to_vec(),
            "s24",
            3,
            None,
            1031,
        ))
        .unwrap();

        // Fresh marker so standby is healthy.
        ReplicaMarker {
            format: 1,
            last_pass_ms: vault_events::event::now_ms(),
            primary_name: "primary".into(),
            entry_count: s.len(),
            policy_loaded: true,
            policy_files: 1,
        }
        .save(&standby_dir)
        .unwrap();
    }

    let standby_opts = StandbyOpts {
        replication_interval: Duration::from_secs(1),
        promote_grace: Duration::from_secs(1),
        promote_cooldown: Duration::from_secs(5),
        stale_limit: Duration::from_secs(600),
        reconcile_wait: Duration::from_secs(5),
        query_timeout: Duration::from_secs(2),
        ..Default::default()
    };

    // Start standby first (it promotes during partition), then bring primary online.
    let standby = start_standby(
        &standby_dir,
        router_port,
        transfer.clone(),
        standby_opts.clone(),
    );
    let client = open_client(router_port).await;
    wait_for("standby active before partition heals", || async {
        net::fetch_index(&client, "s24", Duration::from_secs(1))
            .await
            .ok()
            .flatten()
            .is_some_and(|i| i.hub == "note4c-standby")
    })
    .await;

    let primary = start_primary(
        &primary_dir,
        primary_port,
        vec![format!("tcp/127.0.0.1:{router_port}")],
        transfer.clone(),
        standby_opts,
    );

    // Wait for both sides to converge cleanly.
    wait_for("split-brain converged on both hubs", || async {
        let replicas = standby::discover_replicas(&client, Duration::from_secs(1))
            .await
            .unwrap_or_default();
        let p = replicas.iter().find(|r| r.hub == "primary");
        let s = replicas.iter().find(|r| r.hub == "note4c-standby");
        match (p, s) {
            (Some(p), Some(s)) => {
                s.state == "passive"
                    && !s.serving
                    && p.serving
                    && p.stamps.len() == 6
                    && s.stamps.len() == 6
            }
            _ => false,
        }
    })
    .await;

    // Verify both stores hold the exact same winning stamps with zero resurrection.
    for dir in [&primary_dir, &standby_dir] {
        let st = HubStore::open_with(dir, transfer.inline_max, transfer.chunk_size).unwrap();
        assert!(!st.stamp("Notes/only-on-primary.md").unwrap().deleted);
        assert!(!st.stamp("Notes/only-on-standby.md").unwrap().deleted);
        assert!(st.stamp("Notes/del-on-primary.md").unwrap().deleted);
        assert!(st.stamp("Notes/del-on-standby.md").unwrap().deleted);
        assert_eq!(st.stamp("Notes/shared.md").unwrap().version, 3);
    }

    // Verify caps v3 validation passes with zero invalid triples on both hubs!
    for hub_name in ["primary", "note4c-standby"] {
        let key = vault_events::sync_status::hub_caps_key(hub_name);
        let replies = client
            .get(&key)
            .timeout(Duration::from_secs(2))
            .await
            .unwrap();
        let sample = replies.recv_async().await.unwrap().into_result().unwrap();
        let doc: serde_json::Value = serde_json::from_slice(&sample.payload().to_bytes()).unwrap();
        vault_doorbell::validate_caps(&doc)
            .unwrap_or_else(|e| panic!("caps v3 validation failed for {hub_name}: {e}\n{doc:#}"));
    }

    primary.stop().await;
    standby.stop().await;
    client.close().await.unwrap();
}
