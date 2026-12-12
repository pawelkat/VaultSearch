//! Vaultgram: requests left as vault notes (`Agents/Requests/YYYY-MM/<id>.md`).
//!
//! The request note is the request. Only its sender writes it; a worker
//! never edits it. A worker claims a request by creating the result note
//! `Agents/Results/YYYY-MM/<id>.md` (`status: InProgress`), then rewrites
//! only that file to `Done`, `Blocked` or `Error`. An open request is a
//! request note with `to:` equal to this worker, `status: Sent`, and no
//! result note yet. Group targets (`any-*`, `all-*`) are Zenoh-only and
//! never match a worker id.

use std::time::{Duration, SystemTime};

use serde_json::{json, Map, Value};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::duration::parse_xsd_duration;
use crate::model::{parse_request, Mode, OnMiss, Request};
use crate::plan::MAX_TIMEOUT;
use crate::result::{result_rel, NoteWriter};
use crate::validate::validate_request_note;

pub const REQUESTS_DIR: &str = "Agents/Requests";
/// Request notes larger than this are not read.
const MAX_NOTE_BYTES: usize = 64 * 1024;
/// Clock skew and sync delay allowed on a `Now` note's deadline.
const NOW_GRACE: Duration = Duration::from_secs(120);

/// YAML frontmatter of a markdown note as JSON. `None` when the note has
/// no `---` block or the block is not a YAML mapping.
pub fn frontmatter(text: &str) -> Option<Value> {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let rest = text
        .strip_prefix("---\n")
        .or_else(|| text.strip_prefix("---\r\n"))?;
    let mut end = None;
    let mut offset = 0;
    for line in rest.split_inclusive('\n') {
        let trimmed = line.trim_end_matches(['\n', '\r']);
        if trimmed == "---" || trimmed == "..." {
            end = Some(offset);
            break;
        }
        offset += line.len();
    }
    let block = &rest[..end?];
    let yaml: serde_yaml::Value = serde_yaml::from_str(block).ok()?;
    let value = serde_json::to_value(yaml).ok()?;
    value.is_object().then_some(value)
}

/// One request note that this worker should take now.
#[derive(Debug, Clone)]
pub struct NoteJob {
    /// `Agents/Requests/YYYY-MM/<id>.md`
    pub request_rel: String,
    /// `Agents/Results/YYYY-MM/<id>.md`
    pub result_rel: String,
    pub req: Request,
}

/// A request note addressed to this worker that cannot run as written.
/// The worker claims it with an `Error` result so the sender sees why.
#[derive(Debug, Clone)]
pub struct BadNote {
    pub request_rel: String,
    pub result_rel: String,
    pub id: String,
    pub from: String,
    pub to: String,
    pub body: String,
    pub reason: String,
}

#[derive(Debug, Clone)]
pub enum Found {
    Run(NoteJob),
    Bad(BadNote),
}

impl Found {
    pub fn id(&self) -> &str {
        match self {
            Found::Run(job) => &job.req.id,
            Found::Bad(bad) => &bad.id,
        }
    }
}

/// Why a note addressed to this worker was left alone (for logs and tests).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Skip {
    NotForMe,
    HasResult,
    NotSent(String),
    Expired,
    Stale,
    NoFrontmatter,
    IdMismatch,
}

/// Result-note path for a request note: the id suffix `-YYYYMMDD-HHMM`
/// when present, otherwise the request note's own month folder.
pub fn result_rel_for(request_rel: &str, id: &str, now: OffsetDateTime) -> Option<String> {
    let by_id = result_rel(id, now).ok()?;
    if crate::result::has_id_month(id) {
        return Some(by_id);
    }
    let month = request_month(request_rel)?;
    Some(format!("Agents/Results/{month}/{id}.md"))
}

/// `YYYY-MM` from `Agents/Requests/YYYY-MM/<file>.md`.
fn request_month(request_rel: &str) -> Option<&str> {
    let rest = request_rel.strip_prefix("Agents/Requests/")?;
    let (month, name) = rest.split_once('/')?;
    if name.contains('/') || month.len() != 7 || month.as_bytes()[4] != b'-' {
        return None;
    }
    let (y, m) = month.split_at(4);
    let m = &m[1..];
    (y.bytes().all(|b| b.is_ascii_digit())
        && matches!(
            m,
            "01" | "02" | "03" | "04" | "05" | "06" | "07" | "08" | "09" | "10" | "11" | "12"
        ))
    .then_some(month)
}

/// `true` for `Agents/Requests/YYYY-MM/<id>.md` (one month folder).
pub fn is_request_note(rel: &str) -> bool {
    request_month(rel).is_some() && rel.ends_with(".md") && !rel.ends_with("/.md")
}

/// Scan `Agents/Requests/**` for open requests to `worker_id`.
pub fn scan(
    store: &dyn NoteWriter,
    worker_id: &str,
    now: OffsetDateTime,
    default_timeout: Duration,
) -> Vec<Found> {
    let mut out = Vec::new();
    for rel in store.list_md(REQUESTS_DIR) {
        match inspect(store, &rel, worker_id, now, default_timeout) {
            Ok(found) => out.push(found),
            Err(Skip::Expired) => tracing::debug!(note = %rel, "vaultgram: request expired"),
            Err(Skip::Stale) => {
                tracing::debug!(note = %rel, "vaultgram: Now request is past its timeout")
            }
            Err(Skip::IdMismatch) => {
                tracing::warn!(note = %rel, "vaultgram: file name does not match the id")
            }
            Err(_) => {}
        }
    }
    out
}

/// Decide one request note.
pub fn inspect(
    store: &dyn NoteWriter,
    rel: &str,
    worker_id: &str,
    now: OffsetDateTime,
    default_timeout: Duration,
) -> Result<Found, Skip> {
    if !is_request_note(rel) {
        return Err(Skip::NotForMe);
    }
    let stem = rel
        .rsplit('/')
        .next()
        .and_then(|n| n.strip_suffix(".md"))
        .unwrap_or_default()
        .to_string();
    // Cheap check first: a result for the file-name id means it is taken.
    let result_rel = result_rel_for(rel, &stem, now).ok_or(Skip::IdMismatch)?;
    if store.exists(&result_rel) || result_rel_any(store, &stem, now) {
        return Err(Skip::HasResult);
    }
    let bytes = store.read(rel).ok_or(Skip::NoFrontmatter)?;
    if bytes.len() > MAX_NOTE_BYTES {
        return Err(Skip::NoFrontmatter);
    }
    let text = String::from_utf8(bytes).map_err(|_| Skip::NoFrontmatter)?;
    let fm = frontmatter(&text).ok_or(Skip::NoFrontmatter)?;
    if fm.get("to").and_then(Value::as_str) != Some(worker_id) {
        return Err(Skip::NotForMe);
    }
    let id = fm.get("id").and_then(Value::as_str).unwrap_or_default();
    if id != stem {
        return Err(Skip::IdMismatch);
    }
    match fm.get("status").and_then(Value::as_str) {
        Some("Sent") => {}
        Some(other) => return Err(Skip::NotSent(other.to_string())),
        None => return Err(Skip::NotSent(String::new())),
    }
    let bad = |reason: String| {
        Found::Bad(BadNote {
            request_rel: rel.to_string(),
            result_rel: result_rel.clone(),
            id: stem.clone(),
            from: fm
                .get("from")
                .and_then(Value::as_str)
                .filter(|s| crate::keys::is_slug(s))
                .unwrap_or("unknown")
                .to_string(),
            to: worker_id.to_string(),
            body: fm
                .get("body")
                .and_then(Value::as_str)
                .map(|b| b.trim_end().to_string())
                .filter(|b| !b.is_empty())
                .unwrap_or_else(|| "(no body)".into()),
            reason,
        })
    };
    if let Err(err) = validate_request_note(&fm) {
        return Ok(bad(format!("request note failed schema validation: {err}")));
    }
    let doc = request_doc(&fm);
    if let Err(err) = crate::validate::validate_request(&doc) {
        return Ok(bad(format!("request failed doorbell v1 validation: {err}")));
    }
    let mut req = match parse_request(&doc) {
        Ok(req) => req,
        Err(err) => return Ok(bad(format!("request could not be read: {err}"))),
    };
    req.body = req.body.trim_end().to_string();
    let written = note_time(&fm, store.modified(rel));
    match deadline(&req, written, default_timeout) {
        Some((until, kind)) if now > until => return Err(kind),
        _ => {}
    }
    // The wait limit is checked here against the note's own time. The
    // planner treats `expires` as "from delivery", so it does not see it.
    req.expires = None;
    Ok(Found::Run(NoteJob {
        request_rel: rel.to_string(),
        result_rel,
        req,
    }))
}

/// Also honour a result written under the id-month rule by the Zenoh path.
fn result_rel_any(store: &dyn NoteWriter, id: &str, now: OffsetDateTime) -> bool {
    result_rel(id, now)
        .map(|r| store.exists(&r))
        .unwrap_or(false)
}

/// The doorbell v1 request message equivalent of the note frontmatter.
pub fn request_doc(fm: &Value) -> Value {
    let mut doc = Map::new();
    doc.insert("@context".into(), json!(crate::model::CONTEXT_URL));
    doc.insert("schemaVersion".into(), json!(1));
    let id = fm.get("id").and_then(Value::as_str).unwrap_or_default();
    doc.insert(
        "@id".into(),
        json!(format!(
            "{}request-{}",
            crate::model::ID_PREFIX,
            iri_part(id)
        )),
    );
    doc.insert("@type".into(), json!("DoorbellRequest"));
    for key in [
        "id",
        "from",
        "to",
        "mode",
        "at",
        "onMiss",
        "expires",
        "timeout",
        "callback",
        "approved",
        "maxTurns",
        "sessionRef",
        "body",
        "ts",
    ] {
        if let Some(v) = fm.get(key) {
            if !v.is_null() {
                doc.insert(key.into(), v.clone());
            }
        }
    }
    doc.insert("deliveredVia".into(), json!("VaultNote"));
    Value::Object(doc)
}

fn iri_part(id: &str) -> String {
    id.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// When the sender wrote the note: `ts`, else the file time.
fn note_time(fm: &Value, mtime: Option<SystemTime>) -> Option<OffsetDateTime> {
    if let Some(ts) = fm.get("ts").and_then(Value::as_str) {
        if let Ok(t) = OffsetDateTime::parse(ts, &Rfc3339) {
            return Some(t);
        }
    }
    mtime.map(OffsetDateTime::from)
}

/// The last moment the worker may still start this request.
///
/// - `WhenAvailable` with `expires`: note time + expires.
/// - `At` + `Wait` with `expires`: `at` + expires.
/// - `Now`: note time + timeout (default when omitted) + a short grace.
///   The sender marks a missed `Now` request `Timeout`; running it later
///   would only waste the slot.
fn deadline(
    req: &Request,
    written: Option<OffsetDateTime>,
    default_timeout: Duration,
) -> Option<(OffsetDateTime, Skip)> {
    let expires = req.expires.as_deref().and_then(parse_xsd_duration);
    match req.mode {
        Mode::WhenAvailable => Some((written? + expires?, Skip::Expired)),
        Mode::At if req.on_miss == Some(OnMiss::Wait) => {
            let at = OffsetDateTime::parse(req.at.as_deref()?, &Rfc3339).ok()?;
            Some((at + expires?, Skip::Expired))
        }
        Mode::At => None,
        Mode::Now => {
            let timeout = req
                .timeout
                .as_deref()
                .and_then(parse_xsd_duration)
                .unwrap_or(default_timeout)
                .min(MAX_TIMEOUT);
            Some((written? + timeout + NOW_GRACE, Skip::Stale))
        }
    }
}

pub const RESULTS_DIR: &str = "Agents/Results";
/// After a restart, an own `InProgress` claim younger than this is left
/// alone (clock skew, a claim made a moment before the restart).
pub const ORPHAN_STARTUP_GRACE: Duration = Duration::from_secs(30);
/// Past the run's deadline plus this, an own `InProgress` claim that this
/// process is not running is an orphan.
pub const ORPHAN_GRACE: Duration = Duration::from_secs(120);

/// One of this worker's own `InProgress` claims whose run is not alive.
#[derive(Debug, Clone)]
pub struct Orphan {
    pub id: String,
    pub result_rel: String,
    /// `worker_restart` or `orphaned`.
    pub reason: &'static str,
    /// The replacement note (an `Error` result).
    pub note: String,
}

/// Find this worker's own `InProgress` result notes whose run is gone.
///
/// - `startup` is true for the first sweep of a process. Nothing from an
///   earlier process is alive, so every own claim that is not in
///   `in_flight` and older than [`ORPHAN_STARTUP_GRACE`] is an orphan,
///   reason `worker_restart`.
/// - Later sweeps (`startup` false) take a claim that is not in
///   `in_flight` once `now` is past its deadline (the request's `timeout`,
///   else `default_timeout`, capped) plus [`ORPHAN_GRACE`], reason `orphaned`.
///
/// A note whose `worker` is not `worker_id` is never returned, whatever
/// its state.
pub fn orphans(
    store: &dyn NoteWriter,
    worker_id: &str,
    now: OffsetDateTime,
    in_flight: &std::collections::HashSet<String>,
    startup: bool,
    default_timeout: Duration,
) -> Vec<Orphan> {
    let mut out = Vec::new();
    for rel in store.list_md(RESULTS_DIR) {
        let Some(bytes) = store.read(&rel) else {
            continue;
        };
        if bytes.len() > MAX_NOTE_BYTES {
            continue;
        }
        let Ok(text) = String::from_utf8(bytes) else {
            continue;
        };
        if !crate::result::owned_in_progress(&text, worker_id) {
            continue;
        }
        let Some(fm) = frontmatter(&text) else {
            continue;
        };
        let id = fm.get("id").and_then(Value::as_str).unwrap_or_default();
        let stem = rel
            .rsplit('/')
            .next()
            .and_then(|n| n.strip_suffix(".md"))
            .unwrap_or_default();
        if id.is_empty() || id != stem || in_flight.contains(id) {
            continue;
        }
        let Some(claimed) = note_time(&fm, store.modified(&rel)) else {
            continue;
        };
        let reason = if startup {
            if now < claimed + ORPHAN_STARTUP_GRACE {
                continue;
            }
            "worker_restart"
        } else {
            let timeout = fm
                .get("requestRef")
                .and_then(Value::as_str)
                .and_then(|r| store.read(r))
                .and_then(|b| String::from_utf8(b).ok())
                .and_then(|t| frontmatter(&t))
                .and_then(|f| {
                    f.get("timeout")
                        .and_then(Value::as_str)
                        .and_then(parse_xsd_duration)
                })
                .unwrap_or(default_timeout)
                .min(MAX_TIMEOUT);
            if now <= claimed + timeout + ORPHAN_GRACE {
                continue;
            }
            "orphaned"
        };
        let ts = now.format(&Rfc3339).unwrap_or_default();
        let claimed_ts = claimed.format(&Rfc3339).unwrap_or_default();
        if let Some(note) = crate::result::render_orphaned_note(&fm, reason, &ts, &claimed_ts) {
            out.push(Orphan {
                id: id.to_string(),
                result_rel: rel,
                reason,
                note,
            });
        }
    }
    out
}

/// Doorbell status of a finished job → result-note status.
pub fn result_status(doorbell_status: &str) -> &'static str {
    match doorbell_status {
        "Done" => "Done",
        "Rejected" | "Offline" | "Expired" => "Blocked",
        _ => "Error",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::result::DirNoteWriter;

    fn at(text: &str) -> OffsetDateTime {
        OffsetDateTime::parse(text, &Rfc3339).unwrap()
    }

    fn put(root: &std::path::Path, rel: &str, text: &str) {
        let p = root.join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, text).unwrap();
    }

    fn note(id: &str, to: &str, extra: &str) -> String {
        format!(
            "---\nid: {id}\nfrom: coordek\nto: {to}\nmode: WhenAvailable\nexpires: PT48H\ncallback: coordek\napproved: false\nbody: |\n  Reply with the single word pong.\nstatus: Sent\nts: 2026-12-07T13:30:00+01:00\n{extra}---\n\nprose\n"
        )
    }

    const NOW: &str = "2026-12-07T13:00:00Z";

    fn scan_ids(store: &DirNoteWriter, worker: &str) -> Vec<String> {
        scan(store, worker, at(NOW), Duration::from_secs(180))
            .iter()
            .map(|f| f.id().to_string())
            .collect()
    }

    #[test]
    fn frontmatter_reads_block_scalars_and_booleans() {
        let fm = frontmatter(&note("a-20261207-1330", "towerx-qwen", "")).unwrap();
        assert_eq!(fm["body"], "Reply with the single word pong.\n");
        assert_eq!(fm["approved"], false);
        assert_eq!(fm["ts"], "2026-12-07T13:30:00+01:00");
        assert!(frontmatter("no frontmatter").is_none());
        assert!(frontmatter("---\nid: a\n").is_none(), "unterminated");
        validate_request_note(&fm).unwrap();
    }

    #[test]
    fn picks_only_open_sent_notes_for_this_worker() {
        let t = tempfile::tempdir().unwrap();
        let s = DirNoteWriter {
            root: t.path().into(),
        };
        let r = "Agents/Requests/2026-12";
        put(
            t.path(),
            &format!("{r}/mine-20261207-1330.md"),
            &note("mine-20261207-1330", "towerx-qwen", ""),
        );
        put(
            t.path(),
            &format!("{r}/other-20261207-1330.md"),
            &note("other-20261207-1330", "nitro5-qwen", ""),
        );
        put(
            t.path(),
            &format!("{r}/done-20261207-1330.md"),
            &note("done-20261207-1330", "towerx-qwen", "").replace("status: Sent", "status: Done"),
        );
        put(
            t.path(),
            &format!("{r}/taken-20261207-1330.md"),
            &note("taken-20261207-1330", "towerx-qwen", ""),
        );
        put(
            t.path(),
            "Agents/Results/2026-12/taken-20261207-1330.md",
            "---\nstatus: InProgress\n---\n",
        );
        put(
            t.path(),
            &format!("{r}/group-20261207-1330.md"),
            &note("group-20261207-1330", "any-llm", ""),
        );
        put(
            t.path(),
            "Notes/stray-20261207-1330.md",
            &note("stray-20261207-1330", "towerx-qwen", ""),
        );
        assert_eq!(scan_ids(&s, "towerx-qwen"), vec!["mine-20261207-1330"]);
        assert_eq!(scan_ids(&s, "nitro5-qwen"), vec!["other-20261207-1330"]);
        // A group address never equals a worker id; any-llm is not a worker.
        assert_eq!(
            inspect(
                &s,
                &format!("{r}/group-20261207-1330.md"),
                "towerx-qwen",
                at(NOW),
                Duration::from_secs(180)
            )
            .unwrap_err(),
            Skip::NotForMe
        );
        match &scan(&s, "towerx-qwen", at(NOW), Duration::from_secs(180))[0] {
            Found::Run(job) => {
                assert_eq!(
                    job.result_rel,
                    "Agents/Results/2026-12/mine-20261207-1330.md"
                );
                assert_eq!(
                    job.request_rel,
                    "Agents/Requests/2026-12/mine-20261207-1330.md"
                );
                assert_eq!(job.req.body, "Reply with the single word pong.");
                assert_eq!(job.req.approved, Some(false));
                assert_eq!(job.req.mode, Mode::WhenAvailable);
            }
            Found::Bad(b) => panic!("{b:?}"),
        }
    }

    #[test]
    fn group_target_in_a_note_is_invalid_even_if_named() {
        // A note addressed to a worker literally called any-llm fails the
        // request-note schema and gets an Error claim, never a run.
        let t = tempfile::tempdir().unwrap();
        let s = DirNoteWriter {
            root: t.path().into(),
        };
        let rel = "Agents/Requests/2026-12/g-20261207-1330.md";
        put(t.path(), rel, &note("g-20261207-1330", "any-llm", ""));
        match inspect(&s, rel, "any-llm", at(NOW), Duration::from_secs(180)).unwrap() {
            Found::Bad(b) => assert!(b.reason.contains("schema"), "{}", b.reason),
            Found::Run(_) => panic!("group target must not run"),
        }
    }

    fn claim(id: &str, worker: &str, status: &str, ts: &str) -> String {
        format!(
            "---\nid: {id}\nfrom: koder\nto: {worker}\nworker: {worker}\nstatus: {status}\nts: {ts}\ngrok_session: 7fa1bb1d-82f1-4606-b5db-b2646a4baaa9\nrequestRef: Agents/Requests/2026-12/{id}.md\nbody: |\n  Reply with the single word pong.\n---\n\nClaimed by {worker}; working on it.\n"
        )
    }

    fn orphan_ids(
        store: &DirNoteWriter,
        worker: &str,
        now: &str,
        busy: &[&str],
        startup: bool,
    ) -> Vec<Orphan> {
        let in_flight = busy.iter().map(|s| s.to_string()).collect();
        orphans(
            store,
            worker,
            at(now),
            &in_flight,
            startup,
            Duration::from_secs(300),
        )
    }

    #[test]
    fn a_restart_closes_its_own_stale_claim_and_nothing_else() {
        let t = tempfile::tempdir().unwrap();
        let s = DirNoteWriter {
            root: t.path().into(),
        };
        let r = "Agents/Results/2026-12";
        let old = "2026-12-07T12:00:00Z";
        put(
            t.path(),
            &format!("{r}/mine-20261207-1300.md"),
            &claim("mine-20261207-1300", "s24-grok3", "InProgress", old),
        );
        put(
            t.path(),
            &format!("{r}/young-20261207-1300.md"),
            &claim(
                "young-20261207-1300",
                "s24-grok3",
                "InProgress",
                "2026-12-07T12:59:45Z",
            ),
        );
        put(
            t.path(),
            &format!("{r}/busy-20261207-1300.md"),
            &claim("busy-20261207-1300", "s24-grok3", "InProgress", old),
        );
        put(
            t.path(),
            &format!("{r}/theirs-20261207-1300.md"),
            &claim("theirs-20261207-1300", "s24-grok", "InProgress", old),
        );
        put(
            t.path(),
            &format!("{r}/done-20261207-1300.md"),
            &claim("done-20261207-1300", "s24-grok3", "Done", old),
        );
        put(
            t.path(),
            &format!("{r}/err-20261207-1300.md"),
            &claim("err-20261207-1300", "s24-grok3", "Error", old),
        );
        let found = orphan_ids(&s, "s24-grok3", NOW, &["busy-20261207-1300"], true);
        assert_eq!(found.len(), 1, "{found:?}");
        let o = &found[0];
        assert_eq!(o.id, "mine-20261207-1300");
        assert_eq!(o.reason, "worker_restart");
        let fm = frontmatter(&o.note).unwrap();
        assert_eq!(fm["status"], "Error");
        assert_eq!(fm["reason"], "worker_restart");
        assert_eq!(fm["worker"], "s24-grok3");
        assert_eq!(
            fm["requestRef"],
            "Agents/Requests/2026-12/mine-20261207-1300.md"
        );
        assert_eq!(fm["body"], "Reply with the single word pong.\n");
        crate::validate::validate_result_note(&fm).unwrap();
        // Another worker's claim is never returned, startup or not.
        let theirs = orphan_ids(&s, "s24-grok", NOW, &[], true);
        assert_eq!(theirs.len(), 1);
        assert_eq!(theirs[0].id, "theirs-20261207-1300");
        assert!(orphan_ids(&s, "someone-else", NOW, &[], true).is_empty());
        assert!(orphan_ids(&s, "someone-else", "2026-12-08T13:00:00Z", &[], false).is_empty());
    }

    #[test]
    fn a_later_sweep_waits_for_the_deadline_and_the_grace() {
        let t = tempfile::tempdir().unwrap();
        let s = DirNoteWriter {
            root: t.path().into(),
        };
        let id = "slow-20261207-1300";
        put(
            t.path(),
            &format!("Agents/Results/2026-12/{id}.md"),
            &claim(id, "s24-grok3", "InProgress", "2026-12-07T12:00:00Z"),
        );
        // Default timeout 300 s, no request note: due after 12:07:00.
        assert!(orphan_ids(&s, "s24-grok3", "2026-12-07T12:06:59Z", &[], false).is_empty());
        let late = orphan_ids(&s, "s24-grok3", "2026-12-07T12:07:01Z", &[], false);
        assert_eq!(late.len(), 1);
        assert_eq!(late[0].reason, "orphaned");
        // Running in this process: never an orphan.
        assert!(orphan_ids(&s, "s24-grok3", "2026-12-07T15:00:00Z", &[id], false).is_empty());
        // The request's own timeout counts: PT20M gives until 12:22:00.
        put(
            t.path(),
            &format!("Agents/Requests/2026-12/{id}.md"),
            &note(id, "s24-grok3", "timeout: PT20M\n"),
        );
        assert!(orphan_ids(&s, "s24-grok3", "2026-12-07T12:21:00Z", &[], false).is_empty());
        assert_eq!(
            orphan_ids(&s, "s24-grok3", "2026-12-07T12:23:00Z", &[], false).len(),
            1
        );
    }

    #[test]
    fn closing_an_orphan_is_final_and_cannot_touch_a_finished_note() {
        let t = tempfile::tempdir().unwrap();
        let s = DirNoteWriter {
            root: t.path().into(),
        };
        let id = "mine-20261207-1300";
        let rel = format!("Agents/Results/2026-12/{id}.md");
        put(
            t.path(),
            &rel,
            &claim(id, "s24-grok3", "InProgress", "2026-12-07T12:00:00Z"),
        );
        let found = orphan_ids(&s, "s24-grok3", NOW, &[], true);
        s.replace_own(&rel, found[0].note.as_bytes(), "s24-grok3")
            .unwrap();
        // Now Error: not an orphan again, and replace_own refuses to rewrite it.
        assert!(orphan_ids(&s, "s24-grok3", NOW, &[], true).is_empty());
        assert!(s
            .replace_own(&rel, found[0].note.as_bytes(), "s24-grok3")
            .is_err());
        let text = std::fs::read_to_string(t.path().join(&rel)).unwrap();
        assert!(
            text.contains("status: Error") && text.contains("reason: worker_restart"),
            "{text}"
        );
    }

    #[test]
    fn expires_and_stale_now_are_left_for_the_sender() {
        let t = tempfile::tempdir().unwrap();
        let s = DirNoteWriter {
            root: t.path().into(),
        };
        let rel = "Agents/Requests/2026-12/w-20261207-1330.md";
        put(t.path(), rel, &note("w-20261207-1330", "towerx-qwen", ""));
        let d = Duration::from_secs(180);
        assert!(inspect(&s, rel, "towerx-qwen", at("2026-12-09T12:00:00Z"), d).is_ok());
        assert_eq!(
            inspect(&s, rel, "towerx-qwen", at("2026-12-09T12:31:00Z"), d).unwrap_err(),
            Skip::Expired
        );
        let now_rel = "Agents/Requests/2026-12/n-20261207-1330.md";
        let now_note = note("n-20261207-1330", "towerx-qwen", "").replace(
            "mode: WhenAvailable\nexpires: PT48H\n",
            "mode: Now\ntimeout: PT10M\n",
        );
        put(t.path(), now_rel, &now_note);
        assert!(inspect(&s, now_rel, "towerx-qwen", at("2026-12-07T12:35:00Z"), d).is_ok());
        assert_eq!(
            inspect(&s, now_rel, "towerx-qwen", at("2026-12-07T12:43:00Z"), d).unwrap_err(),
            Skip::Stale
        );
    }

    #[test]
    fn invalid_or_mismatched_notes() {
        let t = tempfile::tempdir().unwrap();
        let s = DirNoteWriter {
            root: t.path().into(),
        };
        let d = Duration::from_secs(180);
        let rel = "Agents/Requests/2026-12/bad-20261207-1330.md";
        put(
            t.path(),
            rel,
            &note("bad-20261207-1330", "towerx-qwen", "")
                .replace("mode: WhenAvailable\n", "mode: Later\n"),
        );
        match inspect(&s, rel, "towerx-qwen", at(NOW), d).unwrap() {
            Found::Bad(b) => {
                assert_eq!(b.result_rel, "Agents/Results/2026-12/bad-20261207-1330.md");
                assert_eq!(b.body, "Reply with the single word pong.");
            }
            Found::Run(_) => panic!("invalid mode must not run"),
        }
        let rel2 = "Agents/Requests/2026-12/name-20261207-1330.md";
        put(
            t.path(),
            rel2,
            &note("other-id-20261207-1330", "towerx-qwen", ""),
        );
        assert_eq!(
            inspect(&s, rel2, "towerx-qwen", at(NOW), d).unwrap_err(),
            Skip::IdMismatch
        );
        assert!(!is_request_note("Agents/Requests/x.md"));
        assert!(!is_request_note("Agents/Requests/2026-13/x.md"));
        assert!(is_request_note("Agents/Requests/2026-12/x.md"));
    }

    #[test]
    fn id_without_suffix_uses_the_request_month() {
        assert_eq!(
            result_rel_for("Agents/Requests/2026-11/plain-id.md", "plain-id", at(NOW)).unwrap(),
            "Agents/Results/2026-11/plain-id.md"
        );
        assert_eq!(
            result_rel_for(
                "Agents/Requests/2026-11/x-20261201-0900.md",
                "x-20261201-0900",
                at(NOW)
            )
            .unwrap(),
            "Agents/Results/2026-12/x-20261201-0900.md"
        );
    }

    #[test]
    fn request_doc_is_a_valid_doorbell_request() {
        let fm = frontmatter(&note("a-20261207-1330", "towerx-qwen", "")).unwrap();
        let doc = request_doc(&fm);
        crate::validate::validate_request(&doc).unwrap();
        assert_eq!(doc["deliveredVia"], "VaultNote");
        assert!(doc.get("status").is_none());
    }

    #[test]
    fn status_mapping() {
        assert_eq!(result_status("Done"), "Done");
        assert_eq!(result_status("Rejected"), "Blocked");
        assert_eq!(result_status("Expired"), "Blocked");
        assert_eq!(result_status("Timeout"), "Error");
        assert_eq!(result_status("Error"), "Error");
    }

    #[test]
    fn request_note_session_ref_is_kept_and_empty_one_is_rejected() {
        let t = tempfile::tempdir().unwrap();
        let s = DirNoteWriter {
            root: t.path().into(),
        };
        let r = "Agents/Requests/2026-12";
        put(
            t.path(),
            &format!("{r}/plain-20261207-1330.md"),
            &note("plain-20261207-1330", "towerx-qwen", ""),
        );
        put(
            t.path(),
            &format!("{r}/resume-20261207-1330.md"),
            &note(
                "resume-20261207-1330",
                "towerx-qwen",
                "sessionRef: sess-7\n",
            ),
        );
        put(
            t.path(),
            &format!("{r}/empty-20261207-1330.md"),
            &note("empty-20261207-1330", "towerx-qwen", "sessionRef: \"\"\n"),
        );
        let found = scan(&s, "towerx-qwen", at(NOW), Duration::from_secs(180));
        let mut seen = std::collections::BTreeMap::new();
        for f in &found {
            match f {
                Found::Run(job) => {
                    seen.insert(job.req.id.clone(), Ok(job.req.session_ref.clone()));
                }
                Found::Bad(bad) => {
                    seen.insert(bad.id.clone(), Err(bad.reason.clone()));
                }
            }
        }
        assert_eq!(seen.get("plain-20261207-1330"), Some(&Ok(None)));
        assert_eq!(
            seen.get("resume-20261207-1330"),
            Some(&Ok(Some("sess-7".to_string())))
        );
        match seen.get("empty-20261207-1330") {
            Some(Err(reason)) => assert!(reason.contains("schema validation"), "{reason}"),
            other => panic!("empty sessionRef should be a bad note, got {other:?}"),
        }

        let fm = frontmatter(&note(
            "x-20261207-1330",
            "towerx-qwen",
            "sessionRef: sess-7\n",
        ))
        .unwrap();
        assert_eq!(request_doc(&fm)["sessionRef"], "sess-7");
    }
}
