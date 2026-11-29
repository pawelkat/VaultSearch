//! The callback bridge on a local Zenoh peer POSTs a valid callback to a
//! local HTTP server, ignores a resend, and drops an invalid payload.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde_json::json;
use vault_common::session::{client_config, router_config};
use vault_doorbell::{callback_document, validate_callback, BridgeSettings, CONTEXT_URL};
use zenoh::qos::CongestionControl;
use zenoh::sample::Locality;

struct Capture {
    status: AtomicU16,
    fail_once: AtomicBool,
    requests: Mutex<Vec<Captured>>,
}

struct Captured {
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn start_http(cap: Arc<Capture>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let _ = handle_http(&mut stream, &cap);
        }
    });
    port
}

fn handle_http(stream: &mut std::net::TcpStream, cap: &Capture) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    let mut buf = Vec::new();
    let mut tmp = [0u8; 1024];
    let header_end;
    loop {
        let n = stream.read(&mut tmp)?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
        if buf.len() > 64 * 1024 {
            return Ok(());
        }
    }
    let header_text = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = header_text.split("\r\n");
    let request_line = lines.next().unwrap_or("");
    let path = request_line
        .split_whitespace()
        .nth(1)
        .unwrap_or("/")
        .to_string();
    let mut headers = HashMap::new();
    let mut content_length = 0usize;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim().to_ascii_lowercase();
        let value = value.trim().to_string();
        if name == "content-length" {
            content_length = value.parse().unwrap_or(0);
        }
        headers.insert(name, value);
    }
    while buf.len() < header_end + content_length {
        let n = stream.read(&mut tmp)?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let body = buf
        .get(header_end..header_end + content_length)
        .unwrap_or(&[])
        .to_vec();
    cap.requests.lock().unwrap().push(Captured {
        path,
        headers,
        body,
    });
    let code = if cap.fail_once.swap(false, Ordering::SeqCst) {
        503
    } else {
        cap.status.load(Ordering::SeqCst)
    };
    let reason = if (200..300).contains(&code) {
        "OK"
    } else {
        "ERR"
    };
    let resp =
        format!("HTTP/1.1 {code} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    stream.write_all(resp.as_bytes())?;
    Ok(())
}

fn callback(id: &str, from: &str) -> serde_json::Value {
    callback_document(id, from, "Done", None, "2026-11-29T21:05:00Z", None)
}

#[test]
fn callback_with_result_ref_passes_the_bundled_schema() {
    let mut doc = callback("req-result-ref", "towerx-qwen");
    doc["resultRef"] = serde_json::json!("Agents/Results/2026-11/req-result-ref.md");
    vault_doorbell::validate_callback(&doc).expect("resultRef must be accepted");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bridge_posts_valid_callback_and_dedupes() {
    let tmp = tempfile::tempdir().unwrap();
    let cap = Arc::new(Capture {
        status: AtomicU16::new(200),
        fail_once: AtomicBool::new(true),
        requests: Mutex::new(Vec::new()),
    });
    let http_port = start_http(Arc::clone(&cap));
    let hooks = tmp.path().join("webhooks.env");
    std::fs::write(
        &hooks,
        format!(
            "KODER_TEST_URL=http://127.0.0.1:{http_port}/wake\n\
             KODER_TEST_SECRET=s3cret\n\
             GALA_URL=http://127.0.0.1:{http_port}/gala\n"
        ),
    )
    .unwrap();
    let mut settings = BridgeSettings::production(hooks, tmp.path().to_path_buf());
    settings.burst = 3;
    settings.initial_backoff = Duration::from_millis(20);
    settings.max_backoff = Duration::from_millis(40);
    settings.retry_interval = Duration::from_millis(50);
    settings.request_timeout = Duration::from_secs(2);

    let zport = free_port();
    let _router = zenoh::open(router_config(&[format!("tcp/127.0.0.1:{zport}")], &[]).unwrap())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let bridge_session = zenoh::open(client_config(&[format!("tcp/127.0.0.1:{zport}")]).unwrap())
        .await
        .unwrap();
    let _bridge = vault_doorbell::spawn_bridge(bridge_session, settings)
        .await
        .unwrap()
        .expect("bridge started");
    // Puts are not stored; wait until the subscriber is on the router.
    tokio::time::sleep(Duration::from_millis(400)).await;

    let client = zenoh::open(client_config(&[format!("tcp/127.0.0.1:{zport}")]).unwrap())
        .await
        .unwrap();

    let doc = callback("smoke-bridge-1", "towerx-qwen");
    validate_callback(&doc).unwrap();
    let bytes = serde_json::to_vec(&doc).unwrap();
    client
        .put("vault/callback/koder-test", bytes.clone())
        .congestion_control(CongestionControl::Block)
        .allowed_destination(Locality::Remote)
        .await
        .unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let n = cap.requests.lock().unwrap().len();
        // first POST is 503 (fail_once), second should be 200
        if n >= 2 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "mock webhook did not receive the callback; got {} request(s), spool={:?}",
            cap.requests.lock().unwrap().len(),
            std::fs::read_dir(tmp.path().join("spool"))
                .map(|rd| rd
                    .filter_map(|e| e.ok().map(|e| e.file_name()))
                    .collect::<Vec<_>>())
                .unwrap_or_default()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    {
        let reqs = cap.requests.lock().unwrap();
        assert!(reqs.len() >= 2);
        let last = reqs.last().unwrap();
        assert_eq!(last.path, "/wake");
        assert_eq!(
            last.headers.get("x-webhook-secret").map(String::as_str),
            Some("s3cret")
        );
        assert_eq!(
            last.headers.get("content-type").map(String::as_str),
            Some("application/json")
        );
        let got: serde_json::Value = serde_json::from_slice(&last.body).unwrap();
        assert_eq!(got["id"], "smoke-bridge-1");
        assert_eq!(got["from"], "towerx-qwen");
        assert_eq!(got["status"], "Done");
        assert_eq!(got["@type"], "DoorbellCallback");
        assert_eq!(got["@context"], CONTEXT_URL);
        assert!(got.get("body").is_none());
        validate_callback(&got).unwrap();
    }

    // Resend of the same id must not be posted again.
    let before = cap.requests.lock().unwrap().len();
    client
        .put("vault/callback/koder-test", bytes)
        .congestion_control(CongestionControl::Block)
        .allowed_destination(Locality::Remote)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        cap.requests.lock().unwrap().len(),
        before,
        "duplicate id must not be posted again"
    );

    // Invalid payload is dropped.
    let mut bad = doc.clone();
    bad["status"] = json!("Queued");
    client
        .put(
            "vault/callback/koder-test",
            serde_json::to_vec(&bad).unwrap(),
        )
        .congestion_control(CongestionControl::Block)
        .allowed_destination(Locality::Remote)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(cap.requests.lock().unwrap().len(), before);

    // A bot with no webhook is spooled, not posted under another bot's URL.
    let orphan = callback("smoke-orphan", "towerx-qwen");
    client
        .put(
            "vault/callback/nobody",
            serde_json::to_vec(&orphan).unwrap(),
        )
        .congestion_control(CongestionControl::Block)
        .allowed_destination(Locality::Remote)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(cap.requests.lock().unwrap().len(), before);
    let spool = tmp.path().join("spool");
    let spooled = std::fs::read_dir(&spool)
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .ok()
                .and_then(|e| e.path().extension().map(|x| x == "json"))
                .unwrap_or(false)
        })
        .count();
    assert!(spooled >= 1, "missing webhook must be spooled");
}
