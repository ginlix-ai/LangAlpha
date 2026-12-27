//! `state`, which the helper writes for the app and for `status`, and reads
//! back for `status` and `doctor`.

use std::path::{Path, PathBuf};
use std::time::SystemTime;
use std::{fs, io};

use anyhow::Result;

use super::{STATE, field, one_line, put};
use crate::marker::LastRun;
use crate::{clock, supervision};

/// How the tunnel stands, as `state=` names it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Connection {
    Unpaired,
    Connecting,
    Connected,
    /// The gateway refused the tunnel's login, as it does once the tunnel was
    /// removed.
    Refused,
    Stopped,
}

impl Connection {
    const ALL: [Self; 5] = [
        Self::Unpaired,
        Self::Connecting,
        Self::Connected,
        Self::Refused,
        Self::Stopped,
    ];

    pub fn word(self) -> &'static str {
        match self {
            Self::Unpaired => "unpaired",
            Self::Connecting => "connecting",
            Self::Connected => "connected",
            Self::Refused => "refused",
            Self::Stopped => "stopped",
        }
    }

    fn parse(word: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|c| c.word() == word)
    }
}

/// Why the holder is not trying to connect, while it waits on purpose.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Wait {
    Asleep,
    Stopping,
    /// The gateway refused the login, as it does once the tunnel was removed.
    Refused,
    /// The deployment said it removed this machine.
    Removed,
}

impl Wait {
    pub fn word(self) -> &'static str {
        match self {
            Self::Asleep => "asleep",
            Self::Stopping => "stopping",
            Self::Refused => "refused",
            Self::Removed => "removed",
        }
    }

    fn parse(word: &str) -> Option<Self> {
        [Self::Asleep, Self::Stopping, Self::Refused, Self::Removed]
            .into_iter()
            .find(|wait| wait.word() == word)
    }
}

/// How the latest failure report went.
#[derive(Clone, Debug, PartialEq)]
pub enum ReportOutcome {
    Sent(SystemTime),
    Failed(SystemTime, String),
}

impl ReportOutcome {
    pub fn render(&self) -> String {
        match self {
            Self::Sent(at) => format!("sent {}", clock::iso(*at)),
            Self::Failed(at, e) => format!("failed {}: {e}", clock::iso(*at)),
        }
    }

    fn parse(text: &str) -> Option<Self> {
        if let Some(at) = text.strip_prefix("sent ") {
            return Some(Self::Sent(clock::parse_iso(at)?));
        }
        let (at, e) = text.strip_prefix("failed ")?.split_once(": ")?;
        Some(Self::Failed(clock::parse_iso(at)?, e.into()))
    }
}

/// How the tunnel held stands, as `state` records it: the tunnel's own
/// account of itself, which lives with the tunnel, less its clocks. All
/// empty with none held.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LinkRecord {
    /// Logins tried since the tunnel was last up, the one up now included.
    pub attempts: u32,
    pub last_error: Option<String>,
    pub waiting: Option<Wait>,
    /// How the latest failure report went, if one was sent.
    pub report: Option<ReportOutcome>,
}

/// How the last pairing asked for went.
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    Running,
    Done,
    /// With the sentence the person who asked is shown.
    Failed(String),
}

/// What the app reads in `state`: the connection with the logins tried for it,
/// the last pairing asked for and how it went, what tells this machine's
/// computer apart, and which helper wrote it, by pid and version. The rest is
/// for `langalpha-helper status`, which a person runs on the machine.
#[derive(Clone, Debug, PartialEq)]
pub struct State {
    pub connection: Connection,
    /// When the connection last changed.
    pub since: SystemTime,
    pub pairing_id: String,
    pub pairing: Option<Outcome>,
    pub tunnel_id: String,
    pub fingerprint: String,
    pub link: LinkRecord,
    /// How the run before this one ended.
    pub last_run: LastRun,
    /// Where the log goes; None when it goes to a terminal.
    pub log: Option<PathBuf>,
}

/// A `state` as a helper wrote it, with which helper.
#[derive(Debug, PartialEq)]
pub struct Written {
    pub state: State,
    pub pid: u32,
    pub version: String,
    /// Whether a service manager started that helper; None where it did
    /// not say, as one older than the line.
    pub supervised: Option<bool>,
}

/// A helper serving a folder.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Server {
    pub pid: u32,
    /// Whether a service manager started it; None where not known.
    pub supervised: Option<bool>,
}

impl Written {
    /// The pid of the helper that wrote this, if it still runs and serves.
    pub fn running(&self) -> Option<u32> {
        let pid = self.pid;
        let stopped = self.state.connection == Connection::Stopped;
        (pid > 1 && !stopped && alive(pid)).then_some(pid)
    }

    /// The helper that wrote this, if it still runs and serves.
    pub fn serving(&self) -> Option<Server> {
        Some(Server {
            pid: self.running()?,
            supervised: self.supervised,
        })
    }
}

/// Whether process `pid` is there.
fn alive(pid: u32) -> bool {
    // SAFETY: signal 0 is sent to nothing; it asks only whether it could be.
    let signaled = match unsafe { libc::kill(pid as libc::pid_t, 0) } {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    };
    there(signaled)
}

/// Whether signal 0's answer names a process: EPERM is one that is there and
/// not this account's to signal.
fn there(signaled: io::Result<()>) -> bool {
    signaled.map_or_else(|e| e.raw_os_error() == Some(libc::EPERM), |()| true)
}

impl State {
    /// As this process writes it, with whether a service manager started
    /// it, which only the process serving the folder knows, for `doctor`.
    pub fn render(&self) -> String {
        self.render_as(
            std::process::id(),
            env!("CARGO_PKG_VERSION"),
            supervision::get(),
        )
    }

    /// Writes `text`, as [`State::render`] made it.
    pub fn write(dir: &Path, text: &str) -> Result<()> {
        put(&dir.join(STATE), text)
    }

    /// Reads the `state` a helper wrote; None with none, or one that cannot
    /// be read.
    pub fn read(dir: &Path) -> Option<Written> {
        Self::parse(&fs::read_to_string(dir.join(STATE)).ok()?)
    }

    fn render_as(&self, pid: u32, version: &str, supervised: Option<bool>) -> String {
        let (pairing, detail) = match &self.pairing {
            None => ("", ""),
            Some(Outcome::Running) => ("running", ""),
            Some(Outcome::Done) => ("done", ""),
            Some(Outcome::Failed(detail)) => ("failed", detail.as_str()),
        };
        let link = &self.link;
        let waiting = link.waiting.map_or("", Wait::word);
        let log = self.log.as_ref().map(|log| log.display().to_string());
        let supervised = supervised.map_or("", |yes| if yes { "yes" } else { "no" });
        // `supersedes` tells the app a pairing asked of a paired folder keeps
        // the old pairing until the new one lands and then tells the gateway
        // it was superseded, so the app need not take the folder down first.
        format!(
            "state={}\npairing_id={}\npairing={pairing}\npairing_detail={}\n\
             tunnel_id={}\nfingerprint={}\nsupersedes=1\npid={pid}\nversion={version}\n\
             supervised={supervised}\nsince={}\nattempts={}\nlast_error={}\nwaiting={waiting}\nlast_run={}\n\
             last_run_detail={}\nreport={}\nlog={}\n",
            self.connection.word(),
            self.pairing_id,
            one_line(detail),
            self.tunnel_id,
            self.fingerprint,
            clock::iso(self.since),
            link.attempts,
            one_line(link.last_error.as_deref().unwrap_or_default()),
            self.last_run.word(),
            one_line(self.last_run.detail().unwrap_or_default()),
            one_line(
                &link
                    .report
                    .as_ref()
                    .map(ReportOutcome::render)
                    .unwrap_or_default()
            ),
            one_line(&log.unwrap_or_default()),
        )
    }

    /// The inverse of [`State::render`].
    fn parse(text: &str) -> Option<Written> {
        let get = |name| field(text, name);
        let connection = Connection::parse(get("state")?)?;
        let since = clock::parse_iso(get("since")?)?;
        let pairing = match get("pairing") {
            None => None,
            Some("running") => Some(Outcome::Running),
            Some("done") => Some(Outcome::Done),
            Some("failed") => Some(Outcome::Failed(
                get("pairing_detail").unwrap_or_default().into(),
            )),
            Some(_) => return None,
        };
        let waiting = match get("waiting") {
            None => None,
            Some(word) => Some(Wait::parse(word)?),
        };
        let report = match get("report") {
            None => None,
            Some(text) => Some(ReportOutcome::parse(text)?),
        };
        let link = LinkRecord {
            attempts: get("attempts").map_or(Some(0), |n| n.parse().ok())?,
            last_error: get("last_error").map(String::from),
            waiting,
            report,
        };
        let state = Self {
            connection,
            since,
            pairing_id: get("pairing_id").unwrap_or_default().into(),
            pairing,
            tunnel_id: get("tunnel_id").unwrap_or_default().into(),
            fingerprint: get("fingerprint").unwrap_or_default().into(),
            link,
            last_run: LastRun::parse(get("last_run")?, get("last_run_detail"))?,
            log: get("log").map(PathBuf::from),
        };
        Some(Written {
            state,
            pid: get("pid")?.parse().ok()?,
            version: get("version").unwrap_or_default().into(),
            // Empty, or a word this build does not know, says nothing.
            supervised: match get("supervised") {
                Some("yes") => Some(true),
                Some("no") => Some(false),
                _ => None,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FINGERPRINT: &str = "SHA256:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU";
    const PAIRING_ID: &str = "0f1e2d3c4b5a69788796a5b4c3d2e1f0";
    const STATE_EXAMPLE: &str = include_str!("../../contract/state");
    const FAILED_EXAMPLE: &str = include_str!("../../contract/state-failed");

    fn since() -> SystemTime {
        clock::parse_iso("2026-12-08T13:50:02Z").unwrap()
    }

    #[test]
    fn renders_the_state_the_app_reads() {
        let state = State {
            connection: Connection::Connected,
            since: since(),
            pairing_id: PAIRING_ID.into(),
            pairing: Some(Outcome::Done),
            tunnel_id: "7c9e6679-7425-40de-944b-e07fc1f90ae7".into(),
            fingerprint: FINGERPRINT.into(),
            link: LinkRecord {
                attempts: 3,
                last_error: Some("connect to tunnel.example.com:2022 timed out".into()),
                ..LinkRecord::default()
            },
            last_run: LastRun::Clean,
            log: Some("/Users/a/Library/Logs/LangAlpha/helper.log".into()),
        };
        assert_eq!(state.render_as(4242, "0.2.0", Some(true)), STATE_EXAMPLE);
    }

    #[test]
    fn renders_a_failed_pairing_the_app_reads() {
        let state = State {
            connection: Connection::Unpaired,
            since: since(),
            pairing_id: PAIRING_ID.into(),
            pairing: Some(Outcome::Failed(
                "That pairing command has expired.\nStart again from LangAlpha.".into(),
            )),
            tunnel_id: String::new(),
            fingerprint: FINGERPRINT.into(),
            link: LinkRecord {
                report: ReportOutcome::parse("sent 2026-12-08T13:52:03Z"),
                ..LinkRecord::default()
            },
            last_run: LastRun::Unclean(Some("panicked at src/tunnel.rs:212:\n no forward".into())),
            log: Some("/Users/a/Library/Logs/LangAlpha/helper.log".into()),
        };
        assert_eq!(state.render_as(4242, "0.2.0", Some(false)), FAILED_EXAMPLE);
    }

    #[test]
    fn reads_back_what_it_wrote() {
        for (example, supervised) in [(STATE_EXAMPLE, true), (FAILED_EXAMPLE, false)] {
            let written = State::parse(example).expect(example);
            assert_eq!((written.pid, written.version.as_str()), (4242, "0.2.0"));
            assert_eq!(written.supervised, Some(supervised));
            assert_eq!(
                written.state.render_as(4242, "0.2.0", Some(supervised)),
                example
            );
        }
        let waiting = State::parse(&STATE_EXAMPLE.replace("waiting=", "waiting=asleep")).unwrap();
        assert_eq!(waiting.state.link.waiting, Some(Wait::Asleep));
        assert_eq!(
            State::parse("state=gone\nsince=2026-12-08T13:50:02Z\n"),
            None
        );
    }

    #[test]
    fn a_process_not_ours_to_signal_is_there() {
        let refused = |errno| Err(io::Error::from_raw_os_error(errno));
        assert!(there(Ok(())));
        assert!(there(refused(libc::EPERM)));
        assert!(!there(refused(libc::ESRCH)));
        assert!(alive(std::process::id()));
    }

    #[test]
    fn says_how_a_report_went_as_state_shows_it() {
        for line in [
            "sent 2026-12-08T13:52:03Z",
            "failed 2026-12-08T13:52:03Z: timed_out: timeout",
        ] {
            let outcome = ReportOutcome::parse(line).unwrap();
            assert_eq!(outcome.render(), line);
        }
        assert_eq!(ReportOutcome::parse("lost 2026-12-08T13:52:03Z"), None);
    }

    #[test]
    fn reads_back_a_run_the_machine_lost() {
        let lost = STATE_EXAMPLE.replace("last_run=clean", "last_run=lost");
        let written = State::parse(&lost).expect(&lost);
        assert_eq!(written.state.last_run, LastRun::Lost);
        assert_eq!(written.state.render_as(4242, "0.2.0", Some(true)), lost);
    }

    #[test]
    fn reads_a_state_from_before_it_said_how_the_helper_started() {
        let older = STATE_EXAMPLE.replace("supervised=yes\n", "");
        let written = State::parse(&older).expect(&older);
        assert_eq!(written.supervised, None);
        // Nor does a helper that did not know, or a word from a later one.
        for unsaid in ["supervised=", "supervised=maybe"] {
            let text = STATE_EXAMPLE.replace("supervised=yes", unsaid);
            let written = State::parse(&text).expect(&text);
            assert_eq!(written.supervised, None);
        }
        let unknown =
            State::parse(&STATE_EXAMPLE.replace("supervised=yes", "supervised=")).unwrap();
        assert_eq!(
            unknown.state.render_as(4242, "0.2.0", None),
            STATE_EXAMPLE.replace("supervised=yes", "supervised=")
        );
    }
}
