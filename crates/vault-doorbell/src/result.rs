//! Vault result notes for a finished doorbell job.
//!
//! The callback carries `resultRef` and no answer text. The note is
//! `Agents/Results/YYYY-MM/<id>.md`. `YYYY-MM` comes from an id suffix
//! `-YYYYMMDD-HHMM` when that suffix is a real date, otherwise from the
//! current Europe/Zurich month.

use std::sync::Arc;

use time::{Date, Month, OffsetDateTime, Weekday};

use crate::model::Request;

/// Writes a new vault note. Must not replace an existing path.
///
/// The read, list and `replace_own` methods serve the Vaultgram note scan
/// (`Agents/Requests/**`). Their defaults turn the scan off for a writer
/// that cannot read the vault.
pub trait NoteWriter: Send + Sync {
    fn write_new(&self, rel: &str, bytes: &[u8], writer: &str) -> Result<(), String>;

    /// Contents of one vault file, or `None` if it is missing or unreadable.
    fn read(&self, _rel: &str) -> Option<Vec<u8>> {
        None
    }

    /// `true` when the vault path exists (any file type).
    fn exists(&self, rel: &str) -> bool {
        self.read(rel).is_some()
    }

    /// Vault-relative paths of the `.md` files under `dir` (recursive,
    /// regular files only, sorted). Empty when the folder is missing.
    fn list_md(&self, _dir: &str) -> Vec<String> {
        Vec::new()
    }

    /// Modification time of one vault file.
    fn modified(&self, _rel: &str) -> Option<std::time::SystemTime> {
        None
    }

    /// Rewrite a result note this worker claimed. Must refuse unless the
    /// file exists, names `writer` as its `worker` and is still
    /// `InProgress` (see [`owned_in_progress`]).
    fn replace_own(&self, _rel: &str, _bytes: &[u8], _writer: &str) -> Result<(), String> {
        Err("this writer cannot replace a result note".into())
    }

    /// `false` for a writer that cannot read or list the vault.
    fn can_scan(&self) -> bool {
        false
    }
}

/// `true` when `text` is a result note whose frontmatter names `worker`
/// and whose status is still `InProgress`: the only file a worker may
/// rewrite.
pub fn owned_in_progress(text: &str, worker: &str) -> bool {
    let Some(fm) = crate::notes::frontmatter(text) else {
        return false;
    };
    fm.get("worker").and_then(serde_json::Value::as_str) == Some(worker)
        && fm.get("status").and_then(serde_json::Value::as_str) == Some("InProgress")
}

/// A plain directory as the vault (tests, examples, hosts without the
/// agent's claim path). Never replaces a note it did not claim.
pub struct DirNoteWriter {
    pub root: std::path::PathBuf,
}

impl DirNoteWriter {
    fn abs(&self, rel: &str) -> Result<std::path::PathBuf, String> {
        if rel.is_empty()
            || rel.starts_with('/')
            || rel.contains('\\')
            || rel.contains('\0')
            || rel
                .split('/')
                .any(|c| c.is_empty() || c == "." || c == "..")
        {
            return Err("path is not a safe vault path".into());
        }
        Ok(self.root.join(rel))
    }
}

impl NoteWriter for DirNoteWriter {
    fn write_new(&self, rel: &str, bytes: &[u8], _writer: &str) -> Result<(), String> {
        let path = self.abs(rel)?;
        std::fs::create_dir_all(path.parent().ok_or("no parent")?).map_err(|e| e.to_string())?;
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(mut f) => {
                use std::io::Write;
                f.write_all(bytes).map_err(|e| e.to_string())
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                Err("result note already exists".into())
            }
            Err(e) => Err(e.to_string()),
        }
    }

    fn read(&self, rel: &str) -> Option<Vec<u8>> {
        std::fs::read(self.abs(rel).ok()?).ok()
    }

    fn exists(&self, rel: &str) -> bool {
        self.abs(rel)
            .map(|p| std::fs::symlink_metadata(p).is_ok())
            .unwrap_or(false)
    }

    fn list_md(&self, dir: &str) -> Vec<String> {
        let Ok(base) = self.abs(dir) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        walk_md(&base, dir, &mut out, 0);
        out.sort();
        out
    }

    fn modified(&self, rel: &str) -> Option<std::time::SystemTime> {
        std::fs::metadata(self.abs(rel).ok()?).ok()?.modified().ok()
    }

    fn replace_own(&self, rel: &str, bytes: &[u8], writer: &str) -> Result<(), String> {
        let path = self.abs(rel)?;
        let text = std::fs::read_to_string(&path).map_err(|_| "result note is missing")?;
        if !owned_in_progress(&text, writer) {
            return Err("result note is not this worker's InProgress claim".into());
        }
        let tmp = path.with_extension("md.tmp-doorbell");
        std::fs::write(&tmp, bytes).map_err(|e| e.to_string())?;
        std::fs::rename(&tmp, &path).map_err(|e| e.to_string())
    }

    fn can_scan(&self) -> bool {
        true
    }
}

/// Collect `.md` regular files under `abs` (vault-relative `rel`). Skips
/// symlinks and dot entries. Depth is bounded.
pub fn walk_md(abs: &std::path::Path, rel: &str, out: &mut Vec<String>, depth: usize) {
    if depth > 6 {
        return;
    }
    let Ok(entries) = std::fs::read_dir(abs) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if name.starts_with('.') {
            continue;
        }
        let Ok(ft) = entry.file_type() else { continue };
        let child = format!("{rel}/{name}");
        if ft.is_dir() {
            walk_md(&entry.path(), &child, out, depth + 1);
        } else if ft.is_file() && name.ends_with(".md") {
            out.push(child);
        }
    }
}

pub type SharedWriter = Arc<dyn NoteWriter>;

pub fn result_rel(id: &str, now_utc: OffsetDateTime) -> Result<String, String> {
    if !safe_id(id) {
        return Err("request id is not a safe file name".into());
    }
    let (year, month) = id_year_month(id).unwrap_or_else(|| zurich_year_month(now_utc));
    if !(1..=12).contains(&month) {
        return Err("result month is invalid".into());
    }
    Ok(format!("Agents/Results/{year:04}-{month:02}/{id}.md"))
}

#[cfg(test)]
pub fn render_note(
    req: &Request,
    worker: &str,
    status: &str,
    ts: &str,
    answer: &str,
    grok_session: Option<&str>,
) -> String {
    render_note_with(
        req,
        worker,
        status,
        ts,
        answer,
        grok_session,
        &NoteExtra::default(),
    )
}

/// Vaultgram fields on a result note: the request note path and, for
/// Blocked or Error, a short reason.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoteExtra<'a> {
    pub request_ref: Option<&'a str>,
    pub reason: Option<&'a str>,
    pub permission_profile: Option<&'a str>,
}

pub fn render_note_with(
    req: &Request,
    worker: &str,
    status: &str,
    ts: &str,
    answer: &str,
    grok_session: Option<&str>,
    extra: &NoteExtra<'_>,
) -> String {
    let mut out = String::new();
    out.push_str("---\n");
    push_plain(&mut out, "id", &req.id);
    push_plain(&mut out, "from", &req.from);
    push_plain(&mut out, "to", &req.to);
    push_plain(&mut out, "worker", worker);
    push_plain(&mut out, "status", status);
    push_plain(&mut out, "ts", ts);
    if let Some(id) = grok_session {
        if !id.is_empty() && !id.contains(|c: char| c.is_whitespace()) {
            push_plain(&mut out, "grok_session", id);
        }
    }
    if let Some(path) = extra.request_ref.filter(|p| !p.is_empty()) {
        push_plain(&mut out, "requestRef", path);
    }
    if let Some(reason) = extra.reason.filter(|r| !r.is_empty()) {
        push_plain(&mut out, "reason", reason);
    }
    out.push_str("body: |\n");
    if req.body.is_empty() {
        out.push_str("  \n");
    } else {
        for line in req.body.split('\n') {
            out.push_str("  ");
            out.push_str(line);
            out.push('\n');
        }
    }
    out.push_str("---\n\n");
    out.push_str(answer);
    if !answer.ends_with('\n') {
        out.push('\n');
    }
    if let Some(profile) = extra.permission_profile.filter(|p| !p.is_empty()) {
        out.push_str("\nPermission profile: `");
        out.push_str(profile);
        out.push_str("`\n");
    }
    out
}

/// Rewrite of a worker's own stale `InProgress` claim as `Error`: the same
/// identity fields and request text, a new `ts`, and `reason`
/// (`worker_restart` or `orphaned`). `None` when the old note lacks the
/// fields a result note needs.
pub fn render_orphaned_note(
    fm: &serde_json::Value,
    reason: &str,
    ts: &str,
    claimed_ts: &str,
) -> Option<String> {
    let get = |k: &str| {
        fm.get(k)
            .and_then(serde_json::Value::as_str)
            .filter(|v| !v.is_empty())
    };
    let mut out = String::from("---\n");
    push_plain(&mut out, "id", get("id")?);
    push_plain(&mut out, "from", get("from")?);
    push_plain(&mut out, "to", get("to")?);
    push_plain(&mut out, "worker", get("worker")?);
    push_plain(&mut out, "status", "Error");
    push_plain(&mut out, "ts", ts);
    if let Some(id) = get("grok_session").filter(|id| !id.contains(char::is_whitespace)) {
        push_plain(&mut out, "grok_session", id);
    }
    if let Some(path) = get("requestRef") {
        push_plain(&mut out, "requestRef", path);
    }
    push_plain(&mut out, "reason", reason);
    out.push_str("body: |\n");
    let body = get("body").unwrap_or("(no body)");
    for line in body.trim_end().split('\n') {
        out.push_str("  ");
        out.push_str(line);
        out.push('\n');
    }
    out.push_str("---\n\n");
    out.push_str(&format!(
        "Error: {reason}\n\nThe worker claimed this request at {claimed_ts} and its run was no longer alive \
         (the worker restarted, or the run outlived its deadline). The request was not answered.\n"
    ));
    Some(out)
}

fn push_plain(out: &mut String, key: &str, value: &str) {
    out.push_str(key);
    out.push_str(": ");
    out.push_str(&yaml_scalar(value));
    out.push('\n');
}

/// A YAML scalar that reads back as this exact string: plain when it is
/// safe (slugs, ids, paths, RFC 3339 times), otherwise JSON-quoted (JSON
/// strings are valid YAML double-quoted scalars).
fn yaml_scalar(value: &str) -> String {
    let lower = value.to_ascii_lowercase();
    let plain_ok = !value.is_empty()
        && value.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'/' | b':' | b'+')
        })
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value.parse::<f64>().is_err()
        && !lower.starts_with("0x")
        && !lower.starts_with("0o")
        && !matches!(
            lower.as_str(),
            "true" | "false" | "yes" | "no" | "on" | "off" | "null" | "y" | "n"
        );
    if plain_ok {
        value.to_string()
    } else {
        serde_json::to_string(value).unwrap_or_else(|_| "\"\"".into())
    }
}

fn safe_id(id: &str) -> bool {
    !id.is_empty()
        && !id.contains('/')
        && !id.contains('\\')
        && !id.contains('\0')
        && id != "."
        && id != ".."
        && !id.ends_with(".md")
}

/// `true` when the id ends with a real `-YYYYMMDD-HHMM` suffix.
pub fn has_id_month(id: &str) -> bool {
    id_year_month(id).is_some()
}

/// `-YYYYMMDD-HHMM` at the end of the id.
fn id_year_month(id: &str) -> Option<(i32, u8)> {
    let s = id.get(id.len().checked_sub(14)?..)?;
    let bytes = s.as_bytes();
    if bytes[0] != b'-' || bytes[9] != b'-' {
        return None;
    }
    let year: i32 = s[1..5].parse().ok()?;
    let month: u8 = s[5..7].parse().ok()?;
    let day: u8 = s[7..9].parse().ok()?;
    let hour: u8 = s[10..12].parse().ok()?;
    let minute: u8 = s[12..14].parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 {
        return None;
    }
    Some((year, month))
}

/// Europe/Zurich civil month. CEST is UTC+2 from the last Sunday in March
/// at 01:00 UTC until the last Sunday in October at 01:00 UTC.
fn zurich_year_month(now_utc: OffsetDateTime) -> (i32, u8) {
    let offset_hours: i64 = if in_cest(now_utc) { 2 } else { 1 };
    let local = now_utc + time::Duration::hours(offset_hours);
    (local.year(), local.month() as u8)
}

fn in_cest(now_utc: OffsetDateTime) -> bool {
    let year = now_utc.year();
    let start = last_sunday(year, Month::March)
        .with_hms(1, 0, 0)
        .unwrap()
        .assume_utc();
    let end = last_sunday(year, Month::October)
        .with_hms(1, 0, 0)
        .unwrap()
        .assume_utc();
    now_utc >= start && now_utc < end
}

fn last_sunday(year: i32, month: Month) -> Date {
    let mut day = Date::from_calendar_date(year, month, 31)
        .unwrap_or_else(|_| Date::from_calendar_date(year, month, 30).expect("month has a day"));
    while day.weekday() != Weekday::Sunday {
        day = day.previous_day().expect("previous day");
    }
    day
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Mode, Request};
    use std::collections::HashMap;
    use std::sync::Mutex;

    fn req(id: &str, body: &str) -> Request {
        Request {
            id: id.into(),
            from: "koder".into(),
            to: "towerx-qwen".into(),
            mode: Mode::Now,
            at: None,
            on_miss: None,
            expires: None,
            timeout: None,
            callback: Some("koder".into()),
            approved: None,
            max_turns: None,
            session_ref: None,
            body: body.into(),
        }
    }

    #[test]
    fn id_suffix_picks_the_folder() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let rel = result_rel("who-is-simon-20261129-2334", now).unwrap();
        assert_eq!(rel, "Agents/Results/2026-11/who-is-simon-20261129-2334.md");
    }

    #[test]
    fn missing_suffix_uses_zurich_month() {
        let winter = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let rel = result_rel("req-ok", winter).unwrap();
        assert!(rel.starts_with("Agents/Results/2023-11/"), "{rel}");
    }

    #[test]
    fn note_keeps_the_request_and_the_answer() {
        let text = render_note(
            &req("who-is-simon-20261129-2334", "Who is Simon?"),
            "towerx-qwen",
            "Done",
            "2026-11-29T22:34:47.363Z",
            "Simon is a person.",
            None,
        );
        assert!(text.contains("id: who-is-simon-20261129-2334\n"));
        assert!(text.contains("from: koder\n"));
        assert!(text.contains("worker: towerx-qwen\n"));
        assert!(text.contains("status: Done\n"));
        assert!(!text.contains("grok_session:"));
        assert!(text.contains("body: |\n  Who is Simon?\n"));
        assert!(text.contains("\n---\n\nSimon is a person.\n"));
        let with_session = render_note(
            &req("llama-switch-deploy-20261130-1540", "run the note"),
            "towerx-grok",
            "Error",
            "2026-11-30T14:39:00Z",
            "I will sync the vault first",
            Some("01a22ce4-f0ab-73a0-a495-c150dfc5e881"),
        );
        assert!(with_session.contains("grok_session: 01a22ce4-f0ab-73a0-a495-c150dfc5e881\n"));
    }

    fn fm(text: &str) -> serde_json::Value {
        crate::notes::frontmatter(text).expect("frontmatter")
    }

    #[test]
    fn vaultgram_result_notes_match_the_result_note_schema() {
        let r = req(
            "vault-q-example-20261207-1330",
            "Answer: what is a vaultgram?\nCite paths.",
        );
        let rr = "Agents/Requests/2026-12/vault-q-example-20261207-1330.md";
        for (status, reason) in [
            ("InProgress", None),
            ("Done", None),
            ("Blocked", Some("sudo is not approved")),
            ("Error", Some("the job exceeded its timeout: PT20M")),
        ] {
            let text = render_note_with(
                &r,
                "towerx-qwen",
                status,
                "2026-12-07T12:31:08Z",
                "answer",
                None,
                &NoteExtra {
                    request_ref: Some(rr),
                    reason,
                    permission_profile: None,
                },
            );
            let doc = fm(&text);
            crate::validate::validate_result_note(&doc)
                .unwrap_or_else(|e| panic!("{status}: {e}\n{text}"));
            assert_eq!(doc["status"], status);
            assert_eq!(doc["requestRef"], rr);
            assert_eq!(doc["worker"], "towerx-qwen");
            assert_eq!(doc["body"], "Answer: what is a vaultgram?\nCite paths.\n");
            if let Some(reason) = reason {
                assert_eq!(doc["reason"], reason);
            }
        }
        // The legacy Zenoh-path note still validates (no requestRef).
        let legacy = render_note(&r, "towerx-qwen", "Done", "2026-12-07T12:31:08Z", "a", None);
        crate::validate::validate_result_note(&fm(&legacy)).unwrap();
        // A request-note status is not a result-note status.
        let mut bad = fm(&legacy);
        bad["status"] = serde_json::json!("Sent");
        assert!(crate::validate::validate_result_note(&bad).is_err());
    }

    #[test]
    fn yaml_scalars_read_back_as_the_same_string() {
        for v in [
            "who-is-simon-20261129-2334",
            "01a22ce4-f0ab-73a0-a495-c150dfc5e881",
            "2026",
            "true",
            "a: b",
            "say \"hi\" # not a comment",
            "Agents/Requests/2026-12/x.md",
            "2026-12-07T12:31:08.123Z",
        ] {
            let text = format!("---\nk: {}\n---\n", yaml_scalar(v));
            assert_eq!(fm(&text)["k"], *v, "{text}");
        }
        assert_eq!(yaml_scalar("towerx-qwen"), "towerx-qwen");
    }

    #[test]
    fn only_the_owner_rewrites_an_in_progress_claim() {
        let t = tempfile::tempdir().unwrap();
        let w = DirNoteWriter {
            root: t.path().into(),
        };
        let rel = "Agents/Results/2026-12/a-20261207-1330.md";
        let r = req("a-20261207-1330", "ping");
        let claim = render_note_with(
            &r,
            "towerx-qwen",
            "InProgress",
            "2026-12-07T12:00:00Z",
            "working",
            None,
            &NoteExtra::default(),
        );
        w.write_new(rel, claim.as_bytes(), "towerx-qwen").unwrap();
        assert_eq!(
            w.write_new(rel, b"x", "towerx-qwen").unwrap_err(),
            "result note already exists"
        );
        assert!(
            w.replace_own(rel, b"stolen", "nitro5-qwen").is_err(),
            "another worker"
        );
        let done = render_note_with(
            &r,
            "towerx-qwen",
            "Done",
            "2026-12-07T12:01:00Z",
            "pong",
            None,
            &NoteExtra::default(),
        );
        w.replace_own(rel, done.as_bytes(), "towerx-qwen").unwrap();
        assert!(
            w.replace_own(rel, b"again", "towerx-qwen").is_err(),
            "Done is final"
        );
        assert_eq!(std::fs::read_to_string(t.path().join(rel)).unwrap(), done);
        assert!(w
            .replace_own("Agents/Results/2026-12/missing.md", b"x", "towerx-qwen")
            .is_err());
    }

    struct Mem(Mutex<HashMap<String, Vec<u8>>>);

    impl NoteWriter for Mem {
        fn write_new(&self, rel: &str, bytes: &[u8], _writer: &str) -> Result<(), String> {
            let mut map = self.0.lock().expect("lock");
            if map.contains_key(rel) {
                return Err("result note already exists".into());
            }
            map.insert(rel.to_string(), bytes.to_vec());
            Ok(())
        }
    }

    #[test]
    fn a_second_write_does_not_replace_the_note() {
        let mem = Mem(Mutex::new(HashMap::new()));
        mem.write_new("Agents/Results/2026-11/a.md", b"one", "towerx-qwen")
            .unwrap();
        let err = mem
            .write_new("Agents/Results/2026-11/a.md", b"two", "towerx-qwen")
            .unwrap_err();
        assert_eq!(err, "result note already exists");
        assert_eq!(
            mem.0
                .lock()
                .unwrap()
                .get("Agents/Results/2026-11/a.md")
                .unwrap(),
            b"one"
        );
    }

    #[test]
    fn render_note_with_records_permission_profile_in_markdown() {
        let r = req("2026-12-26T14-00-00Z-prof1", "run deploy");
        let text = render_note_with(
            &r,
            "towerx-grok",
            "Done",
            "2026-12-26T14:00:00Z",
            "All checks passed.\nDOORBELL_STATUS: done",
            Some("01a22ce4-f0ab-73a0-a495-c150dfc5e881"),
            &NoteExtra {
                request_ref: None,
                reason: None,
                permission_profile: Some("deploy-llama"),
            },
        );
        let doc = fm(&text);
        crate::validate::validate_result_note(&doc).unwrap();
        assert!(text.contains("Permission profile: `deploy-llama`\n"));
        assert!(!text.contains("permission_profile:"));
    }
}
