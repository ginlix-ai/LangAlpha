//! Times as the log, `state` and the deployment show them.

use std::time::Duration;

/// A span as a person reads it in the log: `45s`, `12m03s`, `3h05m`.
pub fn human(span: Duration) -> String {
    let s = span.as_secs();
    match s {
        0..60 => format!("{s}s"),
        60..3600 => format!("{}m{:02}s", s / 60, s % 60),
        _ => format!("{}h{:02}m", s / 3600, s % 3600 / 60),
    }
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
}
