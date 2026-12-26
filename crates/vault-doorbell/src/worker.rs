//! One doorbell worker on a shared Zenoh session.
//!
//! Liveliness `vault/workers/<id>` carries a JSON-LD snapshot (also answered
//! by a queryable on that key). Requests arrive on `vault/request/<id>`.
//! Terminal callbacks go to `vault/callback/<bot>`. One job runs at a time.

use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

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
use crate::notes::{self, BadNote, Found, NoteJob};
use crate::plan::{plan_for, Plan};
use crate::policy::runner_allowed;
use crate::result::{render_note_with, result_rel, NoteExtra, SharedWriter};
use crate::runner::{Ended, RunError, Runner, TurnContext};
use crate::validate::{validate_callback, validate_request, validate_worker};
use vault_common::session::BoxError;

struct Live {
    settings: Settings,
    /// `Idle` or `Busy`. Quiet hours are not configured on this worker.
    status: Mutex<String>,
    writer: SharedWriter,
    /// Request-note ids queued or running, so a rescan does not queue twice.
    queued: Mutex<HashSet<String>>,
}

/// Zenoh key of Vaultgram request notes (a new or changed note rings here).
pub const REQUEST_NOTES_KEY: &str = "vault/notes/Agents/Requests/**";
/// Without a hub catch-up, the note scan starts after this long anyway
/// (for example when the vault arrives by rclone, not Zenoh).
const READY_FALLBACK: Duration = Duration::from_secs(90);
/// After a request-note sample: scan once the agent has had time to write
/// the file, and once more a little later.
const SAMPLE_SETTLE: Duration = Duration::from_secs(2);
const SAMPLE_AGAIN: Duration = Duration::from_secs(15);

/// Wakes the Vaultgram note scan. The agent calls [`NoteTrigger::caught_up`]
/// after each hub catch-up; until the first one the worker does not claim
/// (it must not write a result note from a stale tree).
#[derive(Default)]
pub struct NoteTrigger {
    notify: tokio::sync::Notify,
    ready: AtomicBool,
}

impl NoteTrigger {
    pub fn caught_up(&self) {
        self.ready.store(true, Ordering::SeqCst);
        self.notify.notify_one();
    }

    pub fn kick(&self) {
        self.notify.notify_one();
    }

    fn is_ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst)
    }
}

/// Keeps the liveliness token and the tasks alive. Dropping it takes the
/// worker offline.
pub struct Handle {
    tasks: Vec<tokio::task::JoinHandle<()>>,
    _token: zenoh::liveliness::LivelinessToken,
    notes: Arc<NoteTrigger>,
    runtime: Option<serde_json::Value>,
}

impl Handle {
    /// This worker's caps v3 `WorkerRuntime` node, when the host built one.
    pub fn runtime(&self) -> Option<&serde_json::Value> {
        self.runtime.as_ref()
    }

    pub(crate) fn with_runtime(mut self, node: serde_json::Value) -> Self {
        self.runtime = Some(node);
        self
    }

    /// Hub catch-up finished: the vault tree is current, scan now.
    pub fn caught_up(&self) {
        self.notes.caught_up();
    }

    /// The trigger, for a caller that outlives this borrow.
    pub fn note_trigger(&self) -> Arc<NoteTrigger> {
        Arc::clone(&self.notes)
    }
}

enum Job {
    Zenoh(Vec<u8>),
    Note(Box<Found>),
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
        queued: Mutex::new(HashSet::new()),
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

    let trigger = Arc::new(NoteTrigger::default());
    let (note_tx, mut note_rx) = mpsc::channel::<Found>(4);
    let mut tasks = vec![query_task, ingress];
    let scanning = live.settings.note_scan.is_some() && live.writer.can_scan();
    if let (Some(period), true) = (live.settings.note_scan, scanning) {
        tasks.push(tokio::spawn(scan_loop(
            session.clone(),
            Arc::clone(&live),
            Arc::clone(&trigger),
            note_tx,
            period,
        )));
    } else {
        drop(note_tx);
    }

    let job_session = session.clone();
    let job_live = Arc::clone(&live);
    let jobs = tokio::spawn(async move {
        let mut notes_open = true;
        loop {
            // One job at a time. A Zenoh request goes first when both wait.
            let job = tokio::select! {
                biased;
                bytes = rx.recv() => match bytes {
                    Some(bytes) => Job::Zenoh(bytes),
                    None => break,
                },
                found = note_rx.recv(), if notes_open => match found {
                    Some(found) => Job::Note(Box::new(found)),
                    None => { notes_open = false; continue; }
                },
            };
            match job {
                Job::Zenoh(bytes) => handle_payload(&job_session, &job_live, &runner, &bytes).await,
                Job::Note(found) => {
                    let id = found.id().to_string();
                    handle_note(&job_session, &job_live, &runner, *found).await;
                    job_live.queued.lock().expect("queued lock").remove(&id);
                }
            }
        }
    });
    tasks.push(jobs);

    tracing::info!(
        worker = %live.settings.worker_id,
        runner = %live.settings.runner_kind,
        notes = scanning,
        "doorbell worker is online"
    );
    Ok(Handle {
        tasks,
        _token: token,
        notes: trigger,
        runtime: None,
    })
}

/// Vaultgram note scan: on start (after the first catch-up), every
/// `period`, after each catch-up, and shortly after a request-note sample.
async fn scan_loop(
    session: Session,
    live: Arc<Live>,
    trigger: Arc<NoteTrigger>,
    tx: mpsc::Sender<Found>,
    period: Duration,
) {
    let mut sub = match session.declare_subscriber(REQUEST_NOTES_KEY).await {
        Ok(sub) => Some(sub),
        Err(err) => {
            tracing::warn!("vaultgram: request-note subscriber was not declared: {err}");
            None
        }
    };
    let started = tokio::time::Instant::now();
    let mut fallback = Some(started + READY_FALLBACK);
    let mut again: Option<tokio::time::Instant> = None;
    let mut first_sweep = true;
    let mut tick = tokio::time::interval(period);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = trigger.notify.notified() => {}
            sample = async {
                match sub.as_ref() {
                    Some(sub) => sub.recv_async().await.ok(),
                    None => std::future::pending().await,
                }
            } => {
                if sample.is_none() {
                    sub = None;
                    continue;
                }
                tokio::time::sleep(SAMPLE_SETTLE).await;
                again = Some(tokio::time::Instant::now() + SAMPLE_AGAIN);
            }
            _ = async {
                match again {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            } => { again = None; }
            _ = async {
                match fallback {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            } => {
                fallback = None;
                if !trigger.is_ready() {
                    tracing::info!(
                        worker = %live.settings.worker_id,
                        "vaultgram: no hub catch-up yet; scanning the local tree"
                    );
                    trigger.ready.store(true, Ordering::SeqCst);
                }
            }
        }
        if !trigger.is_ready() {
            continue;
        }
        // Own claims whose run is gone (a restart, or past the deadline).
        let sweep_live = Arc::clone(&live);
        let in_flight = live.queued.lock().expect("queued lock").clone();
        let startup = first_sweep;
        first_sweep = false;
        let orphans = tokio::task::spawn_blocking(move || {
            notes::orphans(
                &*sweep_live.writer,
                &sweep_live.settings.worker_id,
                time::OffsetDateTime::now_utc(),
                &in_flight,
                startup,
                sweep_live.settings.default_timeout,
            )
        })
        .await
        .unwrap_or_default();
        for orphan in orphans {
            match live.writer.replace_own(
                &orphan.result_rel,
                orphan.note.as_bytes(),
                &live.settings.worker_id,
            ) {
                Ok(()) => tracing::warn!(
                    id = %orphan.id,
                    note = %orphan.result_rel,
                    reason = orphan.reason,
                    "vaultgram: closed an orphaned InProgress claim as Error"
                ),
                Err(err) => tracing::info!(id = %orphan.id, "vaultgram: orphan not closed: {err}"),
            }
        }
        let scan_live = Arc::clone(&live);
        let found = tokio::task::spawn_blocking(move || {
            notes::scan(
                &*scan_live.writer,
                &scan_live.settings.worker_id,
                time::OffsetDateTime::now_utc(),
                scan_live.settings.default_timeout,
            )
        })
        .await
        .unwrap_or_default();
        for item in found {
            let fresh = live
                .queued
                .lock()
                .expect("queued lock")
                .insert(item.id().to_string());
            if !fresh {
                continue;
            }
            tracing::info!(worker = %live.settings.worker_id, id = %item.id(), "vaultgram: open request note");
            if tx.send(item).await.is_err() {
                return;
            }
        }
    }
}

async fn handle_note(session: &Session, live: &Live, runner: &Runner, found: Found) {
    match found {
        Found::Run(job) => run_note(session, live, runner, &job).await,
        Found::Bad(bad) => bad_note(session, live, &bad).await,
    }
}

fn note_extra<'a>(job_rel: &'a str, reason: Option<&'a str>) -> NoteExtra<'a> {
    NoteExtra {
        request_ref: Some(job_rel),
        reason,
        permission_profile: None,
    }
}

async fn run_note(session: &Session, live: &Live, runner: &Runner, job: &NoteJob) {
    let worker = live.settings.worker_id.as_str();
    if live.writer.exists(&job.result_rel) {
        return;
    }
    match claim_seen(&live.settings.state_dir, worker, &job.req.id) {
        Ok(true) => {}
        Ok(false) => {
            replay(live, job);
            return;
        }
        Err(()) => {
            tracing::warn!(id = %job.req.id, "vaultgram: could not record the request id");
            return;
        }
    }
    let claim = render_note_with(
        &job.req,
        worker,
        "InProgress",
        &now_rfc3339(),
        &format!("Claimed by {worker}; working on it.\n"),
        None,
        &note_extra(&job.request_rel, None),
    );
    match live
        .writer
        .write_new(&job.result_rel, claim.as_bytes(), worker)
    {
        Ok(()) => tracing::info!(id = %job.req.id, note = %job.result_rel, "vaultgram: claimed"),
        Err(err) => {
            tracing::info!(id = %job.req.id, "vaultgram: not claimed: {err}");
            if err != "result note already exists" {
                unsee(&live.settings.state_dir, worker, &job.req.id);
            }
            return;
        }
    }
    let mut outcome = execute(session, live, runner, &job.req, Some(job)).await;
    if outcome.result_ref.is_none() {
        let status = notes::result_status(outcome.status);
        let text = outcome
            .reason
            .map(|r| format!("{status}: {r}\n"))
            .unwrap_or_else(|| format!("{status}\n"));
        let mut extra = note_extra(&job.request_rel, outcome.reason.or(Some(outcome.status)));
        extra.permission_profile = outcome.permission_profile.as_deref();
        let note = render_note_with(
            &job.req,
            worker,
            status,
            &now_rfc3339(),
            &text,
            outcome.grok_session.as_deref(),
            &extra,
        );
        match live
            .writer
            .replace_own(&job.result_rel, note.as_bytes(), worker)
        {
            Ok(()) if status == "Error" => outcome.result_ref = Some(job.result_rel.clone()),
            Ok(()) => {}
            Err(err) => {
                tracing::warn!(id = %job.req.id, "vaultgram: final result note not written: {err}")
            }
        }
    }
    finish(session, live, &job.req, &outcome).await;
}

/// The id already ran over Zenoh. If that left no result note (for
/// example Rejected), record its outcome so the request note is closed.
fn replay(live: &Live, job: &NoteJob) {
    let worker = live.settings.worker_id.as_str();
    let run = live
        .settings
        .state_dir
        .join(worker)
        .join("runs")
        .join(format!("{}.json", safe_file_stem(&job.req.id)));
    let Some(status) = fs::read(&run)
        .ok()
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        .and_then(|v| v.get("status").and_then(Value::as_str).map(str::to_string))
    else {
        tracing::info!(id = %job.req.id, "vaultgram: same id is running over Zenoh; not run twice");
        return;
    };
    let result = notes::result_status(&status);
    let reason = format!("already handled over Zenoh with status {status}");
    let note = render_note_with(
        &job.req,
        worker,
        result,
        &now_rfc3339(),
        &format!("{reason}\n"),
        None,
        &note_extra(&job.request_rel, Some(&reason)),
    );
    match live
        .writer
        .write_new(&job.result_rel, note.as_bytes(), worker)
    {
        Ok(()) => {
            tracing::info!(id = %job.req.id, "vaultgram: recorded the Zenoh outcome; not run twice")
        }
        Err(err) => {
            tracing::info!(id = %job.req.id, "vaultgram: Zenoh outcome not recorded: {err}")
        }
    }
}

/// A request note to this worker that cannot run: claim it with Error.
async fn bad_note(session: &Session, live: &Live, bad: &BadNote) {
    let worker = live.settings.worker_id.as_str();
    if live.writer.exists(&bad.result_rel) {
        return;
    }
    let _ = claim_seen(&live.settings.state_dir, worker, &bad.id);
    let req = Request {
        id: bad.id.clone(),
        from: bad.from.clone(),
        to: bad.to.clone(),
        mode: Mode::Now,
        at: None,
        on_miss: None,
        expires: None,
        timeout: None,
        callback: None,
        approved: None,
        max_turns: None,
        session_ref: None,
        body: bad.body.clone(),
    };
    let reason = truncate(&bad.reason, 400);
    let note = render_note_with(
        &req,
        worker,
        "Error",
        &now_rfc3339(),
        &format!("Error: {reason}\n"),
        None,
        &note_extra(&bad.request_rel, Some(&reason)),
    );
    if let Err(err) = live
        .writer
        .write_new(&bad.result_rel, note.as_bytes(), worker)
    {
        tracing::info!(id = %bad.id, "vaultgram: invalid request note not claimed: {err}");
        return;
    }
    tracing::warn!(id = %bad.id, "vaultgram: invalid request note: {reason}");
    publish_callback(
        session,
        worker,
        &bad.id,
        &bad.from,
        "Error",
        Some("request note is invalid"),
        Some(&bad.result_rel),
    )
    .await;
}

fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &s[..end])
}

fn unsee(dir: &Path, worker_id: &str, id: &str) {
    let _ = fs::remove_file(dir.join(worker_id).join("seen").join(safe_file_stem(id)));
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
    let outcome = execute(session, live, runner, &req, None).await;
    finish(session, live, &req, &outcome).await;
}

struct Outcome {
    status: &'static str,
    reason: Option<&'static str>,
    proxy_note: Option<&'static str>,
    result_ref: Option<String>,
    grok_session: Option<String>,
    permission_profile: Option<String>,
}

fn bare(status: &'static str, reason: Option<&'static str>) -> Outcome {
    Outcome {
        status,
        reason,
        proxy_note: None,
        result_ref: None,
        grok_session: None,
        permission_profile: None,
    }
}

async fn execute(
    session: &Session,
    live: &Live,
    runner: &Runner,
    req: &Request,
    note: Option<&NoteJob>,
) -> Outcome {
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
                permission_profile,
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
                Ok(text) if !text.is_empty() => store(
                    live,
                    req,
                    note,
                    "Done",
                    &text,
                    Some("ok"),
                    grok_session,
                    permission_profile,
                    None,
                ),
                Ok(_) => bare("Error", Some("the runner returned no message"))
                    .session(grok_session)
                    .profile(permission_profile),
                Err(RunError::Timeout) => bare("Timeout", Some("the job exceeded its timeout"))
                    .session(grok_session)
                    .profile(permission_profile),
                Err(RunError::Rejected(reason)) => bare("Rejected", Some(reason))
                    .session(grok_session)
                    .profile(permission_profile),
                Err(RunError::Partial { reason, text }) if !text.is_empty() => {
                    let outcome = store(
                        live,
                        req,
                        note,
                        "Error",
                        &text,
                        None,
                        grok_session,
                        permission_profile,
                        Some(reason),
                    );
                    if outcome.result_ref.is_some() {
                        outcome.with_reason(reason)
                    } else {
                        outcome
                    }
                }
                Err(RunError::Partial { reason, .. }) | Err(RunError::Failed(reason)) => {
                    bare("Error", Some(reason))
                        .session(grok_session)
                        .profile(permission_profile)
                }
            }
        }
        Plan::Rejected { reason } => bare("Rejected", Some(reason)),
        Plan::Offline => bare("Offline", Some("the scheduled time was missed")),
        Plan::Expired => bare("Expired", Some("the request had expired")),
        Plan::Error { reason } => bare("Error", Some(reason)),
    }
}

#[allow(clippy::too_many_arguments)]
fn store(
    live: &Live,
    req: &Request,
    note_job: Option<&NoteJob>,
    status: &'static str,
    answer: &str,
    proxy_note: Option<&'static str>,
    grok_session: Option<String>,
    permission_profile: Option<String>,
    reason: Option<&str>,
) -> Outcome {
    if let Some(job) = note_job {
        // Vaultgram: rewrite our own InProgress claim.
        let mut extra = note_extra(&job.request_rel, reason);
        extra.permission_profile = permission_profile.as_deref();
        let note = render_note_with(
            req,
            &live.settings.worker_id,
            status,
            &now_rfc3339(),
            answer,
            grok_session.as_deref(),
            &extra,
        );
        return match live.writer.replace_own(
            &job.result_rel,
            note.as_bytes(),
            &live.settings.worker_id,
        ) {
            Ok(()) => Outcome {
                status,
                reason: None,
                proxy_note,
                result_ref: Some(job.result_rel.clone()),
                grok_session,
                permission_profile,
            },
            Err(err) => {
                tracing::warn!(id = %req.id, "vaultgram: result note not rewritten: {err}");
                bare("Error", Some("could not write the result note"))
                    .session(grok_session)
                    .profile(permission_profile)
            }
        };
    }
    let now = time::OffsetDateTime::now_utc();
    let rel = match result_rel(&req.id, now) {
        Ok(rel) => rel,
        Err(_) => {
            return bare("Error", Some("request id is not a safe file name"))
                .session(grok_session)
                .profile(permission_profile);
        }
    };
    let extra = NoteExtra {
        request_ref: None,
        reason: None,
        permission_profile: permission_profile.as_deref(),
    };
    let note = render_note_with(
        req,
        &live.settings.worker_id,
        status,
        &now_rfc3339(),
        answer,
        grok_session.as_deref(),
        &extra,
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
            permission_profile,
        },
        Err(err) if err == "result note already exists" => {
            bare("Error", Some("result note already exists"))
                .session(grok_session)
                .profile(permission_profile)
        }
        Err(_) => bare("Error", Some("could not write the result note"))
            .session(grok_session)
            .profile(permission_profile),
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

    fn profile(mut self, permission_profile: Option<String>) -> Self {
        self.permission_profile = permission_profile;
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

/// A subscription to the callbacks of one bot (`vault/callback/<bot>`).
///
/// Callbacks are plain puts and nothing stores them, so a callback that is
/// published before the subscription exists is lost. Declare this before
/// putting the request ([`put_request_and_wait`]) to close that gap.
pub struct CallbackWaiter {
    bot: String,
    sub: zenoh::pubsub::Subscriber<zenoh::handlers::FifoChannelHandler<zenoh::sample::Sample>>,
}

impl CallbackWaiter {
    /// Declare the subscriber on `vault/callback/<bot>`.
    pub async fn subscribe(session: &Session, bot: &str) -> Result<Self, BoxError> {
        if !is_slug(bot) {
            return Err("callback bot is not a slug".into());
        }
        let sub = session.declare_subscriber(callback_key(bot)).await?;
        Ok(Self {
            bot: bot.to_string(),
            sub,
        })
    }

    /// The bot whose callbacks this waiter receives.
    pub fn bot(&self) -> &str {
        &self.bot
    }

    /// Wait until a valid callback with `id` = `request_id` arrives.
    pub async fn wait(
        &self,
        request_id: &str,
        timeout: std::time::Duration,
    ) -> Result<Value, BoxError> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                return Err(format!("no callback for {request_id}").into());
            }
            let sample = tokio::time::timeout(left, self.sub.recv_async())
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
}

/// The bot a request's callbacks go to: its `callback` field, else `from`
/// (the same rule the worker uses).
pub fn callback_bot_for_request(doc: &Value) -> Result<String, BoxError> {
    let bot = doc
        .get("callback")
        .and_then(Value::as_str)
        .or_else(|| doc.get("from").and_then(Value::as_str))
        .filter(|s| is_slug(s))
        .ok_or("request has no callback bot slug")?;
    Ok(bot.to_string())
}

/// Subscribe to the request's callbacks, then put the request, then wait
/// for the callback with the same `id`. Unlike `put_request` followed by
/// `wait_callback`, a worker that answers immediately cannot slip its
/// callback in before the subscriber exists.
///
/// Returns the request key and the callback. On timeout the error says the
/// request was put, because the job may still be running.
pub async fn put_request_and_wait(
    session: &Session,
    doc: &Value,
    timeout: std::time::Duration,
) -> Result<(String, Value), BoxError> {
    validate_request(doc)?;
    let bot = callback_bot_for_request(doc)?;
    let request_id = doc
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or("request has no id")?
        .to_string();
    let waiter = CallbackWaiter::subscribe(session, &bot).await?;
    let key = put_request(session, doc).await?;
    let callback = waiter.wait(&request_id, timeout).await.map_err(|e| {
        format!(
            "{e} on vault/callback/{bot} within {} s (request was put on {key})",
            timeout.as_secs()
        )
    })?;
    Ok((key, callback))
}

/// Wait until `vault/callback/<bot>` carries a callback for `request_id`.
///
/// The subscriber is declared when this is called, so a callback published
/// earlier is not seen. Use [`put_request_and_wait`] to subscribe first.
pub async fn wait_callback(
    session: &Session,
    bot: &str,
    request_id: &str,
    timeout: std::time::Duration,
) -> Result<Value, BoxError> {
    let waiter = CallbackWaiter::subscribe(session, bot).await?;
    waiter.wait(request_id, timeout).await
}
