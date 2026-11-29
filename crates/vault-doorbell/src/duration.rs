//! `xsd:duration` as used on doorbell requests (`PT10M`, `PT48H`).
//! Months are 30 days and years are 365 days. That is only used to decide
//! whether a request has already expired, not to schedule a calendar date.

use std::time::Duration;

/// Parse a duration that matches the doorbell JSON Schema pattern.
pub fn parse_xsd_duration(input: &str) -> Option<Duration> {
    let mut s = input.strip_prefix('P')?;
    if s.is_empty() {
        return None;
    }
    let mut secs: u64 = 0;
    let mut saw = false;
    let mut in_time = false;
    let date_order = *b"YMD";
    let time_order = *b"HMS";
    let mut date_i = 0;
    let mut time_i = 0;
    while !s.is_empty() {
        if !in_time && s.starts_with('T') {
            in_time = true;
            s = &s[1..];
            if s.is_empty() {
                return None;
            }
            continue;
        }
        let bytes = s.as_bytes();
        let mut i = 0;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == 0 {
            return None;
        }
        let n: u64 = s[..i].parse().ok()?;
        let unit = *bytes.get(i)?;
        s = &s[i + 1..];
        let order = if in_time { &time_order } else { &date_order };
        let idx = if in_time { &mut time_i } else { &mut date_i };
        let pos = order[*idx..].iter().position(|u| *u == unit)?;
        *idx += pos + 1;
        saw = true;
        let unit_secs: u64 = match (in_time, unit) {
            (false, b'Y') => 365 * 24 * 3600,
            (false, b'M') => 30 * 24 * 3600,
            (false, b'D') => 24 * 3600,
            (true, b'H') => 3600,
            (true, b'M') => 60,
            (true, b'S') => 1,
            _ => return None,
        };
        secs = secs.saturating_add(n.saturating_mul(unit_secs));
    }
    saw.then_some(Duration::from_secs(secs))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_note_examples() {
        assert_eq!(parse_xsd_duration("PT10M"), Some(Duration::from_secs(600)));
        assert_eq!(
            parse_xsd_duration("PT48H"),
            Some(Duration::from_secs(48 * 3600))
        );
        assert_eq!(parse_xsd_duration("PT0S"), Some(Duration::from_secs(0)));
        assert_eq!(
            parse_xsd_duration("P1DT2H"),
            Some(Duration::from_secs(26 * 3600))
        );
        assert_eq!(parse_xsd_duration("P"), None);
        assert_eq!(parse_xsd_duration("PT"), None);
        assert_eq!(parse_xsd_duration("10m"), None);
        assert_eq!(parse_xsd_duration("PT10M30"), None);
    }
}
