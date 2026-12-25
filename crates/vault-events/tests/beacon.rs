//! vault-events beacon: presence + caps only, no vault. CLI checks and an
//! end-to-end run over a real Zenoh router on loopback TCP.

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(20);

fn free_port() -> u16 {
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

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_vault-events")
}

fn cli(args: &[&str]) -> (i32, String, String) {
    let out = Command::new(bin()).args(args).output().unwrap();
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    )
}

/// Kills the child when dropped, also when a test assertion panics.
struct Proc(Child);

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn(args: &[&str], home: &Path, log: &Path) -> Proc {
    let err = std::fs::File::create(log).unwrap();
    Proc(
        Command::new(bin())
            .args(args)
            .env("HOME", home)
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("VAULT_EVENTS_CAPS_DIR")
            .env("VAULT_EVENTS_LOG", "info,zenoh=warn")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(err)
            .spawn()
            .unwrap(),
    )
}

async fn client(port: u16) -> zenoh::Session {
    let t = Instant::now();
    loop {
        let cfg = vault_events::net::client_config(&[format!("tcp/127.0.0.1:{port}")]).unwrap();
        if let Ok(s) = zenoh::open(cfg).await {
            return s;
        }
        assert!(t.elapsed() < T, "router on {port} never accepted a client");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn caps(s: &zenoh::Session, device: &str) -> Option<serde_json::Value> {
    let replies = s
        .get(format!("vault/caps/{device}"))
        .timeout(Duration::from_secs(3))
        .await
        .ok()?;
    while let Ok(r) = replies.recv_async().await {
        if let Ok(sample) = r.result() {
            return serde_json::from_slice(&sample.payload().to_bytes()).ok();
        }
    }
    None
}

fn entries(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .map(|rd| {
            rd.flatten()
                .map(|e| e.file_name().to_string_lossy().to_string())
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

#[test]
fn cli_requires_device_and_rejects_vault_flags() {
    let (code, out, _) = cli(&["beacon", "--help"]);
    assert_eq!(code, 0);
    assert!(out.contains("--device"), "{out}");
    assert!(out.contains("--connect"), "{out}");
    assert!(out.contains("--caps-dir"), "{out}");
    assert!(!out.contains("--vault"), "{out}");
    assert!(!out.contains("--state-dir"), "{out}");

    let (code, _, err) = cli(&["beacon"]);
    assert_ne!(code, 0);
    assert!(err.contains("--device"), "{err}");

    let (code, _, err) = cli(&["beacon", "--device", "note4c", "--vault", "/tmp"]);
    assert_ne!(code, 0);
    assert!(err.contains("--vault"), "{err}");

    let (code, _, err) = cli(&["beacon", "--device", "Note4C"]);
    assert_ne!(code, 0);
    assert!(err.contains("--device"), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn beacon_announces_presence_and_caps_without_a_vault() {
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path().join("home");
    let cwd = tmp.path().join("cwd");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    // One valid fragment for note4c.
    let caps_d = home.join("caps.d");
    std::fs::create_dir_all(&caps_d).unwrap();
    std::fs::write(
        caps_d.join("tool.json"),
        serde_json::to_vec(&serde_json::json!({
            "@context": "https://pawelkat.github.io/vault-ontology/context/caps-v3.jsonld",
            "schemaVersion": 3,
            "@graph": [{
                "@id": "https://pawelkat.github.io/vault-ontology/id/worker-note4c-tool-runtime",
                "@type": "WorkerRuntime",
                "runtimeOf": "https://pawelkat.github.io/vault-ontology/id/worker-note4c-tool",
                "workerId": "note4c-tool",
                "publishedOn": "https://pawelkat.github.io/vault-ontology/id/note4c"
            }]
        }))
        .unwrap(),
    )
    .unwrap();

    let port = free_port();
    let router = zenoh::open(
        vault_events::net::router_config(&[format!("tcp/127.0.0.1:{port}")], &[]).unwrap(),
    )
    .await
    .unwrap();
    let s = client(port).await;

    // Count vault traffic: a beacon must never publish or query notes.
    let notes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _spy = {
        let notes = notes.clone();
        s.declare_queryable("vault/notes/**")
            .callback(move |_| {
                notes.fetch_add(1, Ordering::Relaxed);
            })
            .await
            .unwrap()
    };
    let sub = s.declare_subscriber("vault/**").await.unwrap();

    let ep = format!("tcp/127.0.0.1:{port}");
    let caps_arg = caps_d.to_string_lossy().to_string();
    let mut beacon = spawn(
        &[
            "beacon",
            "--device",
            "note4c",
            "--connect",
            &ep,
            "--caps-dir",
            &caps_arg,
        ],
        &home,
        &tmp.path().join("beacon.log"),
    );

    // Presence: token visible, queryable answers role beacon.
    let t = Instant::now();
    loop {
        let live = vault_events::presence::live_tokens(&s, Duration::from_secs(3)).await;
        if live.iter().any(|d| d == "note4c") {
            break;
        }
        assert!(
            t.elapsed() < T,
            "note4c presence never appeared: {live:?}\n{}",
            std::fs::read_to_string(tmp.path().join("beacon.log")).unwrap_or_default()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let info = vault_events::presence::fetch_info(&s, "note4c", "test", Duration::from_secs(3))
        .await
        .expect("presence info");
    assert_eq!(info.device, "note4c");
    assert_eq!(info.role, "beacon");
    assert!(info.build.starts_with("vault-events "), "{}", info.build);

    // Caps: valid v3 with inventory, fragment and session, no sync status.
    let t = Instant::now();
    let doc = loop {
        if let Some(doc) = caps(&s, "note4c").await {
            break doc;
        }
        assert!(t.elapsed() < T, "vault/caps/note4c never answered");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    vault_doorbell::validate_caps(&doc).unwrap_or_else(|e| panic!("invalid caps: {e}\n{doc:#}"));
    let types: Vec<&str> = doc["@graph"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["@type"].as_str().unwrap())
        .collect();
    for want in [
        "SoftwareInventory",
        "InstalledSoftware",
        "WorkerRuntime",
        "ZenohSession",
    ] {
        assert!(types.contains(&want), "{want} missing: {types:?}");
    }
    assert!(!types.contains(&"AgentSyncStatus"), "{types:?}");

    // CLI readers agree.
    let (code, out, err) = cli(&["caps-get", "note4c", "--connect", &ep, "--summary"]);
    assert_eq!(code, 0, "{out}\n{err}");
    assert!(err.contains("valid caps v3"), "{err}");

    // Nothing written: no vault, no state dir, no HOME files.
    assert!(
        entries(&home).iter().all(|e| e == "caps.d"),
        "{:?}",
        entries(&home)
    );
    assert!(entries(&cwd).is_empty(), "{:?}", entries(&cwd));

    // No vault keys were touched.
    let t = Instant::now();
    while t.elapsed() < Duration::from_secs(2) {
        if let Ok(Ok(sample)) =
            tokio::time::timeout(Duration::from_millis(200), sub.recv_async()).await
        {
            let k = sample.key_expr().as_str().to_string();
            assert!(
                !k.starts_with("vault/notes/") && !k.starts_with("vault/hub/"),
                "beacon traffic on {k}"
            );
        }
    }
    assert_eq!(notes.load(Ordering::Relaxed), 0);

    // SIGTERM: clean exit, presence token gone.
    let pid = beacon.0.id().to_string();
    assert!(Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .unwrap()
        .success());
    let t = Instant::now();
    let status = loop {
        if let Some(st) = beacon.0.try_wait().unwrap() {
            break st;
        }
        assert!(t.elapsed() < T, "beacon did not exit on SIGTERM");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(status.success(), "{status}");
    let t = Instant::now();
    loop {
        let live = vault_events::presence::live_tokens(&s, Duration::from_secs(3)).await;
        if !live.iter().any(|d| d == "note4c") {
            break;
        }
        assert!(t.elapsed() < T, "note4c still online after stop: {live:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(caps(&s, "note4c").await.is_none(), "caps still answered");

    s.close().await.unwrap();
    router.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn beacon_waits_for_the_router_and_stops_on_sigterm_while_waiting() {
    let tmp = tempfile::tempdir().unwrap();
    let port = free_port();
    let ep = format!("tcp/127.0.0.1:{port}");
    let mut beacon = spawn(
        &["beacon", "--device", "note4c", "--connect", &ep],
        tmp.path(),
        &tmp.path().join("beacon.log"),
    );
    // Give it time to fail the first open and start retrying.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(beacon.0.try_wait().unwrap().is_none(), "beacon exited");

    let router = zenoh::open(
        vault_events::net::router_config(&[format!("tcp/127.0.0.1:{port}")], &[]).unwrap(),
    )
    .await
    .unwrap();
    let s = client(port).await;
    let t = Instant::now();
    loop {
        let live = vault_events::presence::live_tokens(&s, Duration::from_secs(3)).await;
        if live.iter().any(|d| d == "note4c") {
            break;
        }
        assert!(t.elapsed() < T, "beacon never connected after router start");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    s.close().await.unwrap();
    router.close().await.unwrap();

    // A second beacon whose router never comes up still stops on SIGTERM.
    let port2 = free_port();
    let ep2 = format!("tcp/127.0.0.1:{port2}");
    let mut waiting = spawn(
        &["beacon", "--device", "note4c", "--connect", &ep2],
        tmp.path(),
        &tmp.path().join("waiting.log"),
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    let pid = waiting.0.id().to_string();
    Command::new("kill").args(["-TERM", &pid]).status().unwrap();
    let t = Instant::now();
    loop {
        if let Some(st) = waiting.0.try_wait().unwrap() {
            assert!(st.success(), "{st}");
            break;
        }
        assert!(t.elapsed() < T, "waiting beacon ignored SIGTERM");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
