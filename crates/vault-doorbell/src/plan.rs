//! What the worker does with one request that has already passed schema
//! validation. The registrar owns long scheduling. This worker runs a
//! request that is due now, and answers with a terminal status otherwise.

use std::time::Duration;

use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::duration::parse_xsd_duration;
use crate::model::{Mode, OnMiss, Request};

/// A job may not hold the single worker slot longer than this.
pub const MAX_TIMEOUT: Duration = Duration::from_secs(30 * 60);
pub(crate) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(180);
/// Delivered this early, an `At` request is the registrar's to hold.
const EARLY: Duration = Duration::from_secs(60);
/// Delivered this late, `At` + `Fail` is a miss.
const LATE: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Plan {
    Run { timeout: Duration },
    Rejected { reason: &'static str },
    Offline,
    Expired,
    Error { reason: &'static str },
}

/// Decide the job. `default_timeout` applies when the request omits `timeout`.
pub(crate) fn plan_for(req: &Request, now: OffsetDateTime, default_timeout: Duration) -> Plan {
    if req.body.len() > 32 * 1024 {
        return Plan::Error {
            reason: "body is too large",
        };
    }
    match req.mode {
        Mode::Now => Plan::Run {
            timeout: job_timeout(req, default_timeout),
        },
        Mode::WhenAvailable => {
            if expired(req, now) {
                Plan::Expired
            } else {
                Plan::Run {
                    timeout: job_timeout(req, default_timeout),
                }
            }
        }
        Mode::At => plan_at(req, now, default_timeout),
    }
}

fn plan_at(req: &Request, now: OffsetDateTime, default_timeout: Duration) -> Plan {
    let Some(at_text) = req.at.as_deref() else {
        return Plan::Error {
            reason: "mode At is missing at",
        };
    };
    let Ok(at) = OffsetDateTime::parse(at_text, &Rfc3339) else {
        return Plan::Error {
            reason: "at is not an RFC3339 timestamp",
        };
    };
    if now + EARLY < at {
        return Plan::Rejected {
            reason: "not due; the registrar delivers At requests at the scheduled time",
        };
    }
    if now > at + LATE {
        return match req.on_miss {
            Some(OnMiss::Fail) | None => Plan::Offline,
            Some(OnMiss::Wait) => {
                if expired(req, now) {
                    Plan::Expired
                } else {
                    Plan::Run {
                        timeout: job_timeout(req, default_timeout),
                    }
                }
            }
        };
    }
    Plan::Run {
        timeout: job_timeout(req, default_timeout),
    }
}

fn job_timeout(req: &Request, default_timeout: Duration) -> Duration {
    let default_timeout = default_timeout.min(MAX_TIMEOUT);
    let Some(text) = req.timeout.as_deref() else {
        return default_timeout;
    };
    match parse_xsd_duration(text) {
        Some(d) if d.is_zero() => Duration::from_secs(1),
        Some(d) => d.min(MAX_TIMEOUT),
        None => default_timeout,
    }
}

/// `expires` is a duration from now (this worker receives the request when
/// it is delivered). A missing `expires` does not expire the request.
fn expired(req: &Request, _now: OffsetDateTime) -> bool {
    matches!(
        req.expires.as_deref().and_then(parse_xsd_duration),
        Some(d) if d.is_zero()
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Request;

    fn req(mode: Mode) -> Request {
        Request {
            id: "1".into(),
            from: "grok-bot".into(),
            to: "towerx-qwen".into(),
            mode,
            at: None,
            on_miss: None,
            expires: None,
            timeout: None,
            callback: Some("grok-bot".into()),
            approved: None,
            max_turns: None,
            session_ref: None,
            body: "ping".into(),
        }
    }

    fn at(text: &str) -> OffsetDateTime {
        OffsetDateTime::parse(text, &Rfc3339).unwrap()
    }

    #[test]
    fn now_runs_and_at_fail_misses_when_late() {
        let now = at("2026-11-29T12:00:00Z");
        assert!(matches!(decide(&req(Mode::Now), now), Plan::Run { .. }));
        let mut late = req(Mode::At);
        late.at = Some("2026-11-29T11:00:00Z".into());
        late.on_miss = Some(OnMiss::Fail);
        assert_eq!(decide(&late, now), Plan::Offline);
        let mut early = req(Mode::At);
        early.at = Some("2026-11-29T15:00:00Z".into());
        early.on_miss = Some(OnMiss::Wait);
        assert!(matches!(decide(&early, now), Plan::Rejected { .. }));
        let mut due = req(Mode::At);
        due.at = Some("2026-11-29T12:00:30Z".into());
        due.on_miss = Some(OnMiss::Fail);
        assert!(matches!(decide(&due, now), Plan::Run { .. }));
    }

    fn decide(req: &Request, now: OffsetDateTime) -> Plan {
        plan_for(req, now, DEFAULT_TIMEOUT)
    }

    #[test]
    fn zero_expires_is_expired() {
        let now = at("2026-11-29T12:00:00Z");
        let mut req = req(Mode::WhenAvailable);
        req.expires = Some("PT0S".into());
        assert_eq!(decide(&req, now), Plan::Expired);
    }
}
