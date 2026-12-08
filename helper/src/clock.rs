//! Times as the log, `state` and the deployment show them, without a calendar
//! crate: UTC only, in the two forms the helper writes or reads.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// A span as a person reads it in the log: `45s`, `12m03s`, `3h05m`.
pub fn human(span: Duration) -> String {
    let s = span.as_secs();
    match s {
        0..60 => format!("{s}s"),
        60..3600 => format!("{}m{:02}s", s / 60, s % 60),
        _ => format!("{}h{:02}m", s / 3600, s % 3600 / 60),
    }
}

/// `2026-12-08T13:50:02Z`.
pub fn iso(at: SystemTime) -> String {
    let secs = at.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs()) as i64;
    let (y, m, d) = civil(secs.div_euclid(86_400));
    let s = secs.rem_euclid(86_400);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        s / 3600,
        s % 3600 / 60,
        s % 60
    )
}

/// The time [`iso`] wrote.
pub fn parse_iso(text: &str) -> Option<SystemTime> {
    let b = text.as_bytes();
    if b.len() != 20 || b[4] != b'-' || b[7] != b'-' || b[10] != b'T' || b[19] != b'Z' {
        return None;
    }
    let n = |from: usize, to: usize| text.get(from..to)?.parse::<i64>().ok();
    at(
        n(0, 4)?,
        n(5, 7)?,
        n(8, 10)?,
        (n(11, 13)?, n(14, 16)?, n(17, 19)?),
    )
}

/// An HTTP `Date` header: `Tue, 08 Dec 2026 14:02:11 GMT`.
pub fn parse_http_date(text: &str) -> Option<SystemTime> {
    let mut words = text.split_whitespace().skip(1);
    let day = words.next()?.parse().ok()?;
    let month = words.next()?;
    let months = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let month = months.iter().position(|m| *m == month)? as i64 + 1;
    let year = words.next()?.parse().ok()?;
    let mut hms = words.next()?.split(':').map(|n| n.parse::<i64>().ok());
    let (h, m, s) = (hms.next()??, hms.next()??, hms.next()??);
    (words.next()? == "GMT").then_some(())?;
    at(year, month, day, (h, m, s))
}

fn at(y: i64, m: i64, d: i64, (h, min, s): (i64, i64, i64)) -> Option<SystemTime> {
    let valid = (1..=12).contains(&m) && (1..=31).contains(&d) && h < 24 && min < 60 && s < 61;
    let secs = days(y, m, d) * 86_400 + h * 3600 + min * 60 + s;
    (valid && secs >= 0).then(|| UNIX_EPOCH + Duration::from_secs(secs as u64))
}

// Howard Hinnant's days_from_civil and civil_from_days.
fn days(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    era * 146_097 + (yoe * 365 + yoe / 4 - yoe / 100 + doy) - 719_468
}

fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn says_a_span_in_its_largest_units() {
        assert_eq!(human(Duration::from_millis(45_900)), "45s");
        assert_eq!(human(Duration::from_secs(723)), "12m03s");
        assert_eq!(human(Duration::from_secs(3 * 3600 + 5 * 60 + 9)), "3h05m");
    }

    #[test]
    fn writes_and_reads_utc() {
        let at = UNIX_EPOCH + Duration::from_secs(1_765_202_531);
        assert_eq!(iso(at), "2025-12-08T14:02:11Z");
        assert_eq!(parse_iso("2025-12-08T14:02:11Z"), Some(at));
        assert_eq!(
            iso(UNIX_EPOCH + Duration::from_secs(951_782_400)),
            "2000-02-29T00:00:00Z"
        );
        assert_eq!(parse_iso("2025-12-08 14:02:11"), None);
        assert_eq!(parse_http_date("Mon, 08 Dec 2025 14:02:11 GMT"), Some(at));
        assert_eq!(parse_http_date("Mon, 08 Foo 2025 14:02:11 GMT"), None);
    }
}
