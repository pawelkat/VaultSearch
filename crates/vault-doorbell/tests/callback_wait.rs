//! The doorbell callback race: a worker that rejects at once publishes its
//! callback before a later `doorbell-wait` subscribes, and callbacks are
//! plain puts that nothing stores. `put_request_and_wait` subscribes first.

use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use vault_common::session::{client_config, router_config};
use vault_doorbell::{
    callback_bot_for_request, callback_document, put_request, put_request_and_wait,
    validate_callback, validate_request, wait_callback, CallbackWaiter, CONTEXT_URL,
};
use zenoh::qos::CongestionControl;
use zenoh::sample::Locality;
use zenoh::Session;

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn router() -> (Session, String) {
    let port = free_port();
    let ep = format!("tcp/127.0.0.1:{port}");
    let router = zenoh::open(router_config(std::slice::from_ref(&ep), &[]).unwrap())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    (router, ep)
}

async fn client(ep: &str) -> Session {
    let s = zenoh::open(client_config(&[ep.to_string()]).unwrap())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    s
}

fn request(id: &str, from: &str, callback: Option<&str>) -> Value {
    let mut doc = json!({
        "@context": CONTEXT_URL,
        "schemaVersion": 1,
        "@id": format!("https://pawelkat.github.io/vault-ontology/id/request-{id}"),
        "@type": "DoorbellRequest",
        "id": id,
        "from": from,
        "to": "race-worker",
        "mode": "Now",
        "body": "race test"
    });
    if let Some(cb) = callback {
        doc["callback"] = json!(cb);
    }
    validate_request(&doc).expect("test request is valid");
    doc
}

/// A worker that answers every request on `vault/request/race-worker` at
/// once with a `Rejected` callback, like strands-agent does for a bad
/// request. The callback goes to the request's `callback`, else `from`.
async fn instant_rejecter(session: Session, answered: Arc<AtomicUsize>) {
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
            let id = req["id"].as_str().unwrap_or("unknown");
            let bot = req["callback"]
                .as_str()
                .or_else(|| req["from"].as_str())
                .unwrap_or("koder");
            let cb = callback_document(
                id,
                "race-worker",
                "Rejected",
                Some("untrusted sender"),
                "2026-12-12T21:00:00Z",
                None,
            );
            validate_callback(&cb).unwrap();
            session
                .put(
                    format!("vault/callback/{bot}"),
                    serde_json::to_vec(&cb).unwrap(),
                )
                .congestion_control(CongestionControl::Block)
                .allowed_destination(Locality::Remote)
                .await
                .unwrap();
            answered.fetch_add(1, Ordering::SeqCst);
        }
    });
    // Puts are not stored; wait until the subscriber is on the router.
    tokio::time::sleep(Duration::from_millis(400)).await;
}

async fn wait_answered(answered: &AtomicUsize, n: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while answered.load(Ordering::SeqCst) < n {
        assert!(
            std::time::Instant::now() < deadline,
            "responder did not answer request {n}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Let the callback reach any subscriber that is already listening.
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_then_wait_misses_an_instant_rejection() {
    let (_router, ep) = router().await;
    let answered = Arc::new(AtomicUsize::new(0));
    instant_rejecter(client(&ep).await, Arc::clone(&answered)).await;
    // A listener that was already running sees the callback.
    let observer = client(&ep).await;
    let seen = CallbackWaiter::subscribe(&observer, "koder").await.unwrap();

    let sender = client(&ep).await;
    let req = request("race-old-1", "koder", None);
    put_request(&sender, &req).await.unwrap();
    wait_answered(&answered, 1).await;

    // The old sequence: doorbell-put, then doorbell-wait.
    let err = wait_callback(&sender, "koder", "race-old-1", Duration::from_secs(2))
        .await
        .expect_err("the callback was published before doorbell-wait subscribed");
    assert!(
        err.to_string().starts_with("no callback for race-old-1"),
        "{err}"
    );

    let got = seen
        .wait("race-old-1", Duration::from_secs(2))
        .await
        .expect("the listener that was already running got the callback");
    assert_eq!(got["status"], "Rejected");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_request_and_wait_catches_an_instant_rejection() {
    let (_router, ep) = router().await;
    let answered = Arc::new(AtomicUsize::new(0));
    instant_rejecter(client(&ep).await, Arc::clone(&answered)).await;

    let sender = client(&ep).await;
    for i in 0..5 {
        let id = format!("race-new-{i}");
        let req = request(&id, "koder", None);
        let (key, cb) = put_request_and_wait(&sender, &req, Duration::from_secs(10))
            .await
            .unwrap_or_else(|e| panic!("{id}: {e}"));
        assert_eq!(key, "vault/request/race-worker");
        assert_eq!(cb["id"], id.as_str());
        assert_eq!(cb["status"], "Rejected");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_request_and_wait_listens_on_the_callback_field() {
    let (_router, ep) = router().await;
    let answered = Arc::new(AtomicUsize::new(0));
    instant_rejecter(client(&ep).await, Arc::clone(&answered)).await;

    let sender = client(&ep).await;
    let req = request("race-cb-1", "koder", Some("koder-alt"));
    assert_eq!(callback_bot_for_request(&req).unwrap(), "koder-alt");
    assert_eq!(
        callback_bot_for_request(&request("race-cb-2", "koder", None)).unwrap(),
        "koder"
    );
    let (_, cb) = put_request_and_wait(&sender, &req, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(cb["id"], "race-cb-1");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_request_and_wait_ignores_other_ids_and_times_out() {
    let (_router, ep) = router().await;
    // No responder: only an unrelated callback is published.
    let other = client(&ep).await;
    let sender = client(&ep).await;
    let req = request("race-timeout-1", "koder", None);
    let waiter_session = other.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(600)).await;
        let cb = callback_document(
            "some-other-id",
            "race-worker",
            "Done",
            None,
            "2026-12-12T21:00:00Z",
            None,
        );
        waiter_session
            .put("vault/callback/koder", serde_json::to_vec(&cb).unwrap())
            .await
            .unwrap();
    });
    let started = std::time::Instant::now();
    let err = put_request_and_wait(&sender, &req, Duration::from_secs(2))
        .await
        .expect_err("no callback with this id");
    assert!(started.elapsed() >= Duration::from_secs(2));
    let msg = err.to_string();
    assert!(msg.starts_with("no callback for race-timeout-1"), "{msg}");
    assert!(
        msg.contains("request was put on vault/request/race-worker"),
        "{msg}"
    );
}
