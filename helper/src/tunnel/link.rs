//! How the tunnel stands, as its holder says it: what `state` shows, the
//! control channel's `state` says, the watchdog times and the failure report
//! is sent for.

use std::time::{Instant, SystemTime};

use tokio::sync::watch;

use crate::folder::Connection;
use crate::report::ReportOutcome;

/// A moment on both clocks: the monotonic one to time it, which stops while
/// the machine sleeps, and the wall one to show it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Since {
    pub at: Instant,
    pub wall: SystemTime,
}

impl Since {
    pub fn now() -> Self {
        Self {
            at: Instant::now(),
            wall: SystemTime::now(),
        }
    }

    /// The moment a record says, timed from now.
    pub fn at_wall(wall: SystemTime) -> Self {
        let ago = SystemTime::now().duration_since(wall).unwrap_or_default();
        Self {
            at: Instant::now().checked_sub(ago).unwrap_or_else(Instant::now),
            wall,
        }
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

    pub fn parse(word: &str) -> Option<Self> {
        [Self::Asleep, Self::Stopping, Self::Refused, Self::Removed]
            .into_iter()
            .find(|wait| wait.word() == word)
    }
}

/// Each phase carries when it was entered.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Phase {
    /// Down, with its holder meaning to bring it up: logging in, or pausing
    /// between logins. `login` is when the latest login started, or the
    /// phase did, before its first.
    Trying {
        since: Since,
        login: Instant,
    },
    Up {
        since: Since,
    },
    Waiting {
        why: Wait,
        since: Since,
    },
}

impl Phase {
    pub fn since(&self) -> Since {
        match *self {
            Self::Trying { since, .. } | Self::Up { since } | Self::Waiting { since, .. } => since,
        }
    }

    fn trying() -> Self {
        let since = Since::now();
        Self::Trying {
            since,
            login: since.at,
        }
    }

    /// The phase a record shows, entered when it says.
    pub fn shown(connection: Connection, waiting: Option<Wait>, since: Since) -> Self {
        match (waiting, connection) {
            (Some(why), _) => Self::Waiting { why, since },
            (None, Connection::Connected) => Self::Up { since },
            (None, _) => Self::Trying {
                since,
                login: since.at,
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Link {
    pub phase: Phase,
    /// Logins tried since the tunnel was last up, the one up now included.
    pub attempts: u32,
    pub last_error: Option<String>,
    /// How the latest failure report went, if one was sent.
    pub report: Option<ReportOutcome>,
}

impl Default for Link {
    fn default() -> Self {
        Self {
            phase: Phase::trying(),
            attempts: 0,
            last_error: None,
            report: None,
        }
    }
}

impl Link {
    pub fn connection(&self) -> Connection {
        match self.phase {
            Phase::Up { .. } => Connection::Connected,
            Phase::Trying { .. }
            | Phase::Waiting {
                why: Wait::Asleep | Wait::Stopping,
                ..
            } => Connection::Connecting,
            Phase::Waiting {
                why: Wait::Refused | Wait::Removed,
                ..
            } => Connection::Refused,
        }
    }

    pub fn waiting(&self) -> Option<Wait> {
        match self.phase {
            Phase::Waiting { why, .. } => Some(why),
            _ => None,
        }
    }

    /// Since when the tunnel has been down while wanted: what is reported.
    pub fn failing_since(&self) -> Option<Since> {
        match self.phase {
            Phase::Trying { since, .. } => Some(since),
            _ => None,
        }
    }

    /// When the latest login started, while the tunnel is down and wanted:
    /// what the watchdog times.
    pub fn latest_login(&self) -> Option<Instant> {
        match self.phase {
            Phase::Trying { login, .. } => Some(login),
            _ => None,
        }
    }

    /// A login starts.
    pub fn log_in(&mut self) {
        self.attempts += 1;
        match &mut self.phase {
            Phase::Trying { login, .. } => *login = Instant::now(),
            _ => self.phase = Phase::trying(),
        }
    }

    /// The forward is up.
    pub fn up(&mut self) {
        self.phase = Phase::Up {
            since: Since::now(),
        };
    }

    /// A login ended, with the error that ended it if any; the holder means
    /// to log in again.
    pub fn down(&mut self, error: Option<String>) {
        self.leave_up();
        if !matches!(self.phase, Phase::Trying { .. }) {
            self.phase = Phase::trying();
        }
        if error.is_some() {
            self.last_error = error;
        }
    }

    pub fn wait(&mut self, why: Wait) {
        self.leave_up();
        if self.waiting() != Some(why) {
            self.phase = Phase::Waiting {
                why,
                since: Since::now(),
            };
        }
    }

    // A tunnel that was up counts afresh from when it went down.
    fn leave_up(&mut self) {
        if matches!(self.phase, Phase::Up { .. }) {
            self.attempts = 0;
            self.last_error = None;
        }
    }
}

/// Changes the link as `change` does, telling watchers only if it changed.
pub fn update(link: &watch::Sender<Link>, change: impl FnOnce(&mut Link)) {
    link.send_if_modified(|now| {
        let before = now.clone();
        change(now);
        *now != before
    });
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn times_a_login_from_its_start_and_a_failure_from_the_drop() {
        let mut link = Link::default();
        link.log_in();
        link.up();
        assert_eq!(link.latest_login(), None);
        assert_eq!(link.attempts, 1);

        // Up for hours, then dropped: the watchdog times from the drop, not
        // from the login that brought it up.
        std::thread::sleep(Duration::from_millis(20));
        let dropped = Instant::now();
        link.down(Some("the tunnel dropped after 3h00m up".into()));
        let login = link.latest_login().unwrap();
        assert!(login >= dropped, "timed from the login before the drop");
        assert_eq!(link.failing_since().map(|since| since.at), Some(login));
        // The error that ended it is kept; the count starts over.
        assert_eq!(
            link.last_error.as_deref(),
            Some("the tunnel dropped after 3h00m up")
        );
        assert_eq!(link.attempts, 0);
        assert_eq!(link.connection(), Connection::Connecting);

        // A failing tunnel keeps failing since the drop, each login timed
        // from its own start.
        let failing = link.failing_since();
        std::thread::sleep(Duration::from_millis(20));
        link.log_in();
        link.down(Some("connect timed out".into()));
        assert_eq!(link.failing_since(), failing);
        assert!(link.latest_login().unwrap() > login);
        assert_eq!(link.attempts, 1);
        assert_eq!(link.last_error.as_deref(), Some("connect timed out"));
    }

    #[test]
    fn waits_on_purpose_without_failing() {
        let mut link = Link::default();
        link.log_in();
        link.up();
        link.wait(Wait::Asleep);
        assert_eq!(link.latest_login(), None);
        assert_eq!(link.failing_since(), None);
        assert_eq!(link.connection(), Connection::Connecting);
        assert_eq!((link.attempts, link.last_error.as_deref()), (0, None));

        link.log_in();
        link.wait(Wait::Refused);
        assert_eq!(link.connection(), Connection::Refused);
        assert_eq!(link.attempts, 1, "a refused login is counted");
    }
}
