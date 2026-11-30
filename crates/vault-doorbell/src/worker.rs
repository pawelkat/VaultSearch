//! One doorbell worker on a shared Zenoh session.
//!
//! Liveliness `vault/workers/<id>` carries a JSON-LD snapshot (also answered
//! by a queryable on that key). Requests arrive on `vault/request/<id>`.
//! Terminal callbacks go to `vault/callback/<bot>`. One job runs at a time.

use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use tokio::sync::mpsc;
use zenoh::qos::CongestionControl;
use zenoh::sample::Locality;
use zenoh::Session;

use crate::config::Settings;
use crate::keys::{callback_key, is_slug, request_key, safe_file_stem, worker_key};
use crate::model::{
    callback_document, now_rfc3339, parse_request, worker_snapshot, LooseRequest, Mode, Request,
};
use crate::plan::{plan_for, Plan};
use crate::policy::runner_allowed;
use crate::result::{render_note, result_rel, SharedWriter};
use crate::runner::{Ended, RunError, Runner, TurnContext};
use crate::validate::{validate_callback, validate_request, validate_worker};
use vault_common::session::BoxError;

struct Live {
    settings: Settings,
    /// `Idle` or `Busy`. Quiet hours are not configured on this worker.
    status: Mutex<String>,
    writer: SharedWriter,
}

/// Keeps the liveliness token and the tasks alive. Dropping it takes the
/// worker offline.
pub struct Handle {
    tasks: Vec<tokio::task::JoinHandle<()>>,
    _token: zenoh::liveliness::LivelinessToken,
}

impl Drop for Handle {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

pub async fn spawn(
    session: Session,
    settings: Settings,
    runner: Runner,
    writer: SharedWriter,
) -> Result<Handle, BoxError> {
    let live = Arc::new(Live {
        settings,
        status: Mutex::new("Idle".into()),
        writer,
    });
    let initial = snapshot_value(&live);
    validate_worker(&initial).map_err(|e| format!("worker snapshot is invalid: {e}"))?;
    publish_snapshot(&session, &live).await?;

    let token = session
        .liveliness()
        .declare_token(worker_key(&live.settings.worker_id))
        .await?;

    let query_session = session.clone();
    let query_live = Arc::clone(&live);
    let query_task = tokio::spawn(async move {
        let key = worker_key(&query_live.settings.worker_id);
        let Ok(queryable) = query_session.declare_queryable(key).complete(true).await else {
            tracing::warn!("doorbell worker queryable was not declared");
            return;
        };
        loop {
            let Ok(query) = queryable.recv_async().await else {
                break;
            };
            let body = snapshot_bytes(&query_live);
            let _ = query.reply(query.key_expr().clone(), body).await;
        }
    });

    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(8);
    let sub_session = session.clone();
    let ingress_live = Arc::clone(&live);
    let ingress = tokio::spawn(async move {
        let key = request_key(&ingress_live.settings.worker_id);
        let Ok(sub) = sub_session
            .declare_subscriber(key)
            .allowed_origin(Locality::Remote)
            .await
        else {
            tracing::warn!("doorbell request subscriber was not declared");
            return;
        };
        while let Ok(sample) = sub.recv_async().await {
            let bytes = sample.payload().to_bytes().to_vec();
            match tx.try_send(bytes) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(bytes)) => {
                    tracing::warn!("doorbell queue is full; rejecting a request");
                    reject_loose(
                        &sub_session,
                        &ingress_live,
                        &serde_json::from_slice(&bytes).unwrap_or(Value::Null),
                        "worker is busy",
                    )
                    .await;
                }
                Err(mpsc::error::TrySendError::Closed(_)) => break,
            }
        }
    });

    let job_session = session.clone();
    let job_live = Arc::clone(&live);
    let jobs = tokio::spawn(async move {
        while let Some(bytes) = rx.recv().await {
            handle_payload(&job_session, &job_live, &runner, &bytes).await;
        }
    });

    tracing::info!(
        worker = %live.settings.worker_id,
        runner = %live.settings.runner_kind,
        "doorbell worker is online"
    );
    Ok(Handle {
        tasks: vec![query_task, ingress, jobs],
        _token: token,
    })
}

async fn handle_payload(session: &Session, live: &Live, runner: &Runner, bytes: &[u8]) {
    let doc: Value = match serde_json::from_slice(bytes) {
        Ok(doc) => doc,
        Err(_) => {
            tracing::warn!("doorbell request is not JSON");
            return;
        }
    };
    if let Err(err) = validate_request(&doc) {
        tracing::warn!("doorbell request failed schema validation: {err}");
        reject_loose(session, live, &doc, "request failed schema validation").await;
        return;
    }
    let req = match parse_request(&doc) {
        Ok(req) => req,
        Err(err) => {
            tracing::warn!("doorbell request could not be read: {err}");
            reject_loose(session, live, &doc, "request could not be read").await;
            return;
        }
    };
    if req.to != live.settings.worker_id {
        tracing::info!(
            id = %req.id,
            to = %req.to,
            "doorbell ignoring a request addressed to someone else"
        );
        return;
    }
    match claim_seen(&live.settings.state_dir, &live.settings.worker_id, &req.id) {
        Ok(false) => {
            tracing::info!(id = %req.id, "doorbell ignoring a duplicate request");
            return;
        }
        Err(()) => {
            let outcome = bare("Error", Some("could not record the request id"));
            finish(session, live, &req, &outcome).await;
            return;
        }
        Ok(true) => {}
    }
    let outcome = execute(session, live, runner, &req).await;
    finish(session, live, &req, &outcome).await;
}

struct Outcome {
    status: &'static str,
    reason: Option<&'static str>,
    proxy_note: Option<&'static str>,
    result_ref: Option<String>,
    grok_session: Option<String>,
}

fn bare(status: &'static str, reason: Option<&'static str>) -> Outcome {
    Outcome {
        status,
        reason,
        proxy_note: None,
        result_ref: None,
        grok_session: None,
    }
}

async fn execute(session: &Session, live: &Live, runner: &Runner, req: &Request) -> Outcome {
    if let Err(kind) = runner_allowed(&req.body, req.approved) {
        return bare("Rejected", Some(kind.reason()));
    }
    let now = time::OffsetDateTime::now_utc();
    match plan_for(req, now, live.settings.default_timeout) {
        Plan::Run { timeout } => {
            set_status(live, "Busy");
            if let Err(err) = publish_snapshot(session, live).await {
                tracing::warn!("doorbell busy snapshot was not published: {err}");
            }
            let Ended {
                result,
                grok_session,
            } = runner
                .run_job(
                    &req.body,
                    timeout,
                    TurnContext {
                        approved: req.approved,
                        from: &req.from,
                        max_turns: req.max_turns,
                    },
                )
                .await;
            set_status(live, "Idle");
            if let Err(err) = publish_snapshot(session, live).await {
                tracing::warn!("doorbell idle snapshot was not published: {err}");
            }
            match result {
                Ok(text) if !text.is_empty() => {
                    store(live, req, "Done", &text, Some("ok"), grok_session)
                }
                Ok(_) => {
                    bare("Error", Some("the runner returned no message")).session(grok_session)
                }
                Err(RunError::Timeout) => {
                    bare("Timeout", Some("the job exceeded its timeout")).session(grok_session)
                }
                Err(RunError::Rejected(reason)) => {
                    bare("Rejected", Some(reason)).session(grok_session)
                }
                Err(RunError::Partial { reason, text }) if !text.is_empty() => {
                    let outcome = store(live, req, "Error", &text, None, grok_session);
                    if outcome.result_ref.is_some() {
                        outcome.with_reason(reason)
                    } else {
                        outcome
                    }
                }
                Err(RunError::Partial { reason, .. }) | Err(RunError::Failed(reason)) => {
                    bare("Error", Some(reason)).session(grok_session)
                }
            }
        }
        Plan::Rejected { reason } => bare("Rejected", Some(reason)),
        Plan::Offline => bare("Offline", Some("the scheduled time was missed")),
        Plan::Expired => bare("Expired", Some("the request had expired")),
        Plan::Error { reason } => bare("Error", Some(reason)),
    }
}

fn store(
    live: &Live,
    req: &Request,
    status: &'static str,
    answer: &str,
    proxy_note: Option<&'static str>,
    grok_session: Option<String>,
) -> Outcome {
    let now = time::OffsetDateTime::now_utc();
    let rel = match result_rel(&req.id, now) {
        Ok(rel) => rel,
        Err(_) => {
            return bare("Error", Some("request id is not a safe file name")).session(grok_session);
        }
    };
    let note = render_note(
        req,
        &live.settings.worker_id,
        status,
        &now_rfc3339(),
        answer,
        grok_session.as_deref(),
    );
    match live
        .writer
        .write_new(&rel, note.as_bytes(), &live.settings.worker_id)
    {
        Ok(()) => Outcome {
            status,
            reason: None,
            proxy_note,
            result_ref: Some(rel),
            grok_session,
        },
        Err(err) if err == "result note already exists" => {
            bare("Error", Some("result note already exists")).session(grok_session)
        }
        Err(_) => bare("Error", Some("could not write the result note")).session(grok_session),
    }
}

impl Outcome {
    fn with_reason(mut self, reason: &'static str) -> Self {
        self.reason = Some(reason);
        self
    }

    fn session(mut self, grok_session: Option<String>) -> Self {
        self.grok_session = grok_session;
        self
    }
}

async fn finish(session: &Session, live: &Live, req: &Request, outcome: &Outcome) {
    write_run_log(
        live,
        req,
        outcome.status,
        outcome.proxy_note,
        outcome.result_ref.as_deref(),
        outcome.grok_session.as_deref(),
    );
    publish_callback(
        session,
        &live.settings.worker_id,
        &req.id,
        req.callback_bot(),
        outcome.status,
        outcome.reason,
        outcome.result_ref.as_deref(),
    )
    .await;
}

async fn reject_loose(session: &Session, live: &Live, doc: &Value, reason: &str) {
    let loose: LooseRequest = match serde_json::from_value(doc.clone()) {
        Ok(loose) => loose,
        Err(_) => return,
    };
    let Some(id) = loose.id.filter(|s| !s.is_empty()) else {
        return;
    };
    if loose.to.as_deref() != Some(live.settings.worker_id.as_str()) {
        return;
    }
    let bot = loose
        .callback
        .as_deref()
        .or(loose.from.as_deref())
        .filter(|s| is_slug(s));
    let Some(bot) = bot else {
        return;
    };
    publish_callback(
        session,
        &live.settings.worker_id,
        &id,
        bot,
        "Rejected",
        Some(reason),
        None,
    )
    .await;
}

async fn publish_callback(
    session: &Session,
    worker_id: &str,
    request_id: &str,
    bot: &str,
    status: &str,
    reason: Option<&str>,
    result_ref: Option<&str>,
) {
    if !is_slug(bot) {
        tracing::warn!(id = %request_id, "doorbell callback bot is not a slug");
        return;
    }
    let doc = callback_document(
        request_id,
        worker_id,
        status,
        reason,
        &now_rfc3339(),
        result_ref,
    );
    if let Err(err) = validate_callback(&doc) {
        tracing::error!(id = %request_id, "refusing an invalid callback: {err}");
        return;
    }
    let Ok(bytes) = serde_json::to_vec(&doc) else {
        return;
    };
    let key = callback_key(bot);
    if let Err(err) = session
        .put(key, bytes)
        .congestion_control(CongestionControl::Block)
        .allowed_destination(Locality::Remote)
        .await
    {
        tracing::warn!(id = %request_id, "doorbell callback was not published: {err}");
    } else {
        tracing::info!(id = %request_id, status, bot, "doorbell callback published");
    }
}

fn set_status(live: &Live, status: &str) {
    *live.status.lock().expect("status lock") = status.to_string();
}

fn snapshot_value(live: &Live) -> Value {
    let status = live.status.lock().expect("status lock").clone();
    worker_snapshot(
        &live.settings.worker_id,
        &live.settings.device_id,
        &live.settings.runner_kind,
        Some(&status),
    )
}

fn snapshot_bytes(live: &Live) -> Vec<u8> {
    serde_json::to_vec(&snapshot_value(live)).unwrap_or_else(|_| b"{}".to_vec())
}

async fn publish_snapshot(session: &Session, live: &Live) -> Result<(), BoxError> {
    let doc = snapshot_value(live);
    validate_worker(&doc)?;
    let bytes = serde_json::to_vec(&doc)?;
    session
        .put(worker_key(&live.settings.worker_id), bytes)
        .congestion_control(CongestionControl::Block)
        .allowed_destination(Locality::Remote)
        .await?;
    Ok(())
}

fn claim_seen(dir: &Path, worker_id: &str, id: &str) -> Result<bool, ()> {
    let seen = dir.join(worker_id).join("seen");
    fs::create_dir_all(&seen).map_err(|_| ())?;
    match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(seen.join(safe_file_stem(id)))
    {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(_) => Err(()),
    }
}

fn write_run_log(
    live: &Live,
    req: &Request,
    status: &str,
    proxy_note: Option<&str>,
    result_ref: Option<&str>,
    grok_session: Option<&str>,
) {
    let runs = live
        .settings
        .state_dir
        .join(&live.settings.worker_id)
        .join("runs");
    if fs::create_dir_all(&runs).is_err() {
        return;
    }
    let mut doc = json!({
        "id": req.id,
        "from": req.from,
        "to": req.to,
        "mode": mode_name(req.mode),
        "status": status,
        "ts": now_rfc3339(),
    });
    if let Some(note) = proxy_note {
        doc["proxy"] = json!(note);
    }
    if let Some(path) = result_ref {
        doc["resultRef"] = json!(path);
    }
    if let Some(id) = grok_session {
        doc["grok_session"] = json!(id);
    }
    let _ = fs::write(
        runs.join(format!("{}.json", safe_file_stem(&req.id))),
        serde_json::to_vec(&doc).unwrap_or_default(),
    );
}

fn mode_name(mode: Mode) -> &'static str {
    match mode {
        Mode::Now => "Now",
        Mode::At => "At",
        Mode::WhenAvailable => "WhenAvailable",
    }
}

/// A worker that answered `vault/workers/*`, plus the snapshot if the
/// queryable replied with valid JSON.
pub struct WorkerSight {
    pub worker_id: String,
    pub snapshot: Option<Value>,
}

pub async fn list_workers(
    session: &Session,
    from: &str,
    timeout: std::time::Duration,
) -> Result<Vec<WorkerSight>, BoxError> {
    let mut ids = Vec::new();
    if let Ok(replies) = session
        .liveliness()
        .get("vault/workers/*")
        .timeout(timeout)
        .await
    {
        while let Ok(reply) = replies.recv_async().await {
            if let Ok(sample) = reply.result() {
                if let Some(id) = crate::keys::worker_id_of_key(sample.key_expr().as_str()) {
                    ids.push(id.to_string());
                }
            }
        }
    }
    ids.sort();
    ids.dedup();
    let mut out = Vec::new();
    for id in ids {
        let selector = vault_common::session::with_from(&worker_key(&id), from);
        let snapshot = match vault_common::session::get_bytes(session, &selector, timeout).await? {
            Some(bytes) => serde_json::from_slice(&bytes).ok(),
            None => None,
        };
        out.push(WorkerSight {
            worker_id: id,
            snapshot,
        });
    }
    Ok(out)
}

pub async fn put_request(session: &Session, doc: &Value) -> Result<String, BoxError> {
    validate_request(doc)?;
    let to = doc
        .get("to")
        .and_then(Value::as_str)
        .filter(|s| is_slug(s))
        .ok_or("request has no worker slug")?;
    let key = request_key(to);
    let bytes = serde_json::to_vec(doc)?;
    session
        .put(key.clone(), bytes)
        .congestion_control(CongestionControl::Block)
        .allowed_destination(Locality::Remote)
        .await?;
    Ok(key)
}

pub async fn wait_callback(
    session: &Session,
    bot: &str,
    request_id: &str,
    timeout: std::time::Duration,
) -> Result<Value, BoxError> {
    if !is_slug(bot) {
        return Err("callback bot is not a slug".into());
    }
    let sub = session.declare_subscriber(callback_key(bot)).await?;
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        if left.is_zero() {
            return Err(format!("no callback for {request_id}").into());
        }
        let sample = tokio::time::timeout(left, sub.recv_async())
            .await
            .map_err(|_| format!("no callback for {request_id}"))?
            .map_err(|_| format!("callback subscriber closed for {request_id}"))?;
        let doc: Value = match serde_json::from_slice(&sample.payload().to_bytes()) {
            Ok(doc) => doc,
            Err(_) => continue,
        };
        if doc.get("id").and_then(Value::as_str) != Some(request_id) {
            continue;
        }
        validate_callback(&doc)?;
        return Ok(doc);
    }
}
