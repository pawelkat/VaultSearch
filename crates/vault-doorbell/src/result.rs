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
pub trait NoteWriter: Send + Sync {
    fn write_new(&self, rel: &str, bytes: &[u8], writer: &str) -> Result<(), String>;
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

pub fn render_note(
    req: &Request,
    worker: &str,
    status: &str,
    ts: &str,
    answer: &str,
    grok_session: Option<&str>,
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
    out
}

fn push_plain(out: &mut String, key: &str, value: &str) {
    out.push_str(key);
    out.push_str(": ");
    out.push_str(value);
    out.push('\n');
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
}
