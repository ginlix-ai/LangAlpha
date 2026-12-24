//! `langalpha-helper status`: how the folder's helper stands, for a person on
//! the machine, from the `state` it writes.

use std::path::Path;
use std::time::SystemTime;

use crate::clock;
use crate::folder::{Connection, ReportOutcome, State, Wait, Written};
use crate::marker::LastRun;

pub fn print(dir: &Path) {
    let Some(written) = State::read(dir) else {
        println!("No helper has run for {} yet.", dir.display());
        return;
    };
    for (label, value) in lines(&written, written.running(), SystemTime::now()) {
        println!("{label:10} {value}");
    }
}

fn lines(written: &Written, running: Option<u32>, now: SystemTime) -> Vec<(&'static str, String)> {
    let state = &written.state;
    let since = {
        let ago = now.duration_since(state.since).unwrap_or_default();
        format!(
            " since {} ({} ago)",
            clock::iso(state.since),
            clock::human(ago)
        )
    };
    let helper = match running {
        Some(pid) => format!("{} running, pid {pid}", written.version),
        None => format!("not running (last pid {})", written.pid),
    };
    let link = &state.link;
    let tunnel = match (state.connection, link.waiting) {
        (Connection::Connected, _) => format!("connected{since}"),
        (Connection::Connecting, None) => {
            let mut text = format!("failing{since}");
            if link.attempts > 0 {
                text += &format!(", attempt {}", link.attempts);
            }
            if let Some(e) = &link.last_error {
                text += &format!(", last: {e}");
            }
            text
        }
        (Connection::Connecting, Some(why)) => {
            format!("not connecting while {}{since}", why.word())
        }
        (Connection::Refused, Some(Wait::Removed)) => {
            format!("removed by the deployment{since}; pair again to use this machine")
        }
        (Connection::Refused, _) => {
            format!("refused by the gateway{since}; this machine may have been removed")
        }
        (Connection::Unpaired, _) => "not paired".into(),
        (Connection::Stopped, _) => format!("stopped{since}"),
    };
    let last_run = match &state.last_run {
        LastRun::Clean => "ended cleanly".into(),
        LastRun::First => "none before this one".into(),
        LastRun::Unclean(None) => "ended unexpectedly".into(),
        LastRun::Unclean(Some(detail)) => format!("ended unexpectedly: {detail}"),
        LastRun::Lost => "ended when the machine went down".into(),
    };
    let log = match &state.log {
        None => "the terminal it was started from".into(),
        Some(path) => path.display().to_string(),
    };
    let mut lines = vec![
        ("Helper", helper),
        ("Tunnel", tunnel),
        ("Prior run", last_run),
    ];
    if let Some(report) = &link.report {
        lines.push(("Report", ReportOutcome::render(report)));
    }
    lines.push(("Log", log));
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::folder::LinkRecord;

    fn written(connection: Connection, link: LinkRecord) -> Written {
        Written {
            state: State {
                connection,
                since: clock::parse_iso("2026-12-08T13:50:02Z").unwrap(),
                pairing_id: String::new(),
                pairing: None,
                tunnel_id: String::new(),
                fingerprint: String::new(),
                link,
                last_run: LastRun::Unclean(Some("panicked at src/x.rs:1: no".into())),
                log: Some("/tmp/helper.log".into()),
            },
            pid: 4242,
            version: "0.2.0".into(),
            supervised: None,
        }
    }

    #[test]
    fn says_how_a_failing_tunnel_stands() {
        let link = LinkRecord {
            attempts: 31,
            last_error: Some("connect to tunnel.example.com:2022 timed out".into()),
            waiting: None,
            report: Some(ReportOutcome::Failed(
                clock::parse_iso("2026-12-08T13:52:03Z").unwrap(),
                "timed_out: timeout".into(),
            )),
        };
        let now = clock::parse_iso("2026-12-08T14:02:05Z").unwrap();
        assert_eq!(
            lines(&written(Connection::Connecting, link), Some(4242), now),
            vec![
                ("Helper", "0.2.0 running, pid 4242".into()),
                (
                    "Tunnel",
                    "failing since 2026-12-08T13:50:02Z (12m03s ago), attempt 31, \
                     last: connect to tunnel.example.com:2022 timed out"
                        .into()
                ),
                (
                    "Prior run",
                    "ended unexpectedly: panicked at src/x.rs:1: no".into()
                ),
                (
                    "Report",
                    "failed 2026-12-08T13:52:03Z: timed_out: timeout".into()
                ),
                ("Log", "/tmp/helper.log".into()),
            ]
        );
    }

    #[test]
    fn says_a_helper_waits_on_purpose() {
        let link = LinkRecord {
            waiting: Some(Wait::Asleep),
            ..LinkRecord::default()
        };
        let now = clock::parse_iso("2026-12-08T13:51:02Z").unwrap();
        let tunnel = &lines(&written(Connection::Connecting, link), None, now)[1].1;
        assert_eq!(
            tunnel,
            "not connecting while asleep since 2026-12-08T13:50:02Z (1m00s ago)"
        );
    }
}
