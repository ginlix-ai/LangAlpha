//! Whether the last run ended cleanly. A run leaves a marker in the folder as
//! it starts and takes it away only on a clean stop, so a crash, a kill or a
//! power cut leaves it behind for the next start to find. The marker names the
//! boot it was left in, so a marker from an earlier boot reads as the machine
//! having gone down under the run rather than the run failing. What ended a
//! run, where the run knew, is kept beside it: a panic's message, or the
//! watchdog's reason for ending a run that hung.

use std::fs;
use std::panic::PanicHookInfo;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use crate::folder::{self, CRASH, MARKER, one_line};
use crate::power;

// Rust's own exit status for a panic, so a supervisor's log reads as usual.
const PANIC_EXIT: i32 = 101;

/// How the run before this one ended.
#[derive(Clone, Debug, PartialEq)]
pub enum LastRun {
    /// No run of this folder on this machine before.
    First,
    Clean,
    /// With what ended it, where that was known.
    Unclean(Option<String>),
    /// The machine went down with it running: a power cut, a forced restart
    /// or a kernel panic, not the helper failing.
    Lost,
}

impl LastRun {
    pub fn word(&self) -> &'static str {
        match self {
            Self::First => "first",
            Self::Clean => "clean",
            Self::Unclean(_) => "unclean",
            Self::Lost => "lost",
        }
    }

    pub fn detail(&self) -> Option<&str> {
        match self {
            Self::Unclean(detail) => detail.as_deref(),
            _ => None,
        }
    }

    /// The inverse of [`LastRun::word`] and [`LastRun::detail`].
    pub fn parse(word: &str, detail: Option<&str>) -> Option<Self> {
        Some(match word {
            "first" => Self::First,
            "clean" => Self::Clean,
            "unclean" => Self::Unclean(detail.map(String::from)),
            "lost" => Self::Lost,
            _ => return None,
        })
    }
}

/// Reads how the last run ended and marks this one started. Read before the
/// run writes `state`, whose presence is what tells a clean last run from
/// none.
pub fn begin(dir: &Path) -> Result<LastRun> {
    begin_in(dir, power::boot_id())
}

/// [`begin`] in the boot `boot` names, where it could be read.
fn begin_in(dir: &Path, boot: Option<String>) -> Result<LastRun> {
    let marker = dir.join(MARKER);
    let last = if marker.exists() {
        let detail = fs::read_to_string(dir.join(CRASH))
            .ok()
            .map(|detail| one_line(&detail))
            .filter(|detail| !detail.is_empty());
        let left = fs::read_to_string(&marker).unwrap_or_default();
        let left_in = left
            .lines()
            .nth(1)
            .map(str::trim)
            .filter(|id| !id.is_empty());
        // Only two known boots that differ say the machine went down. A
        // marker from before boots were recorded, or a boot unread, stays
        // unclean, so a crash is never put down to the machine by a guess.
        // A recorded cause means the run ended itself, whatever came after.
        match (detail, left_in, boot.as_deref()) {
            (None, Some(then), Some(now)) if then != now => LastRun::Lost,
            (detail, _, _) => LastRun::Unclean(detail),
        }
    } else if folder::has_state(dir) {
        LastRun::Clean
    } else {
        LastRun::First
    };
    let _ = fs::remove_file(dir.join(CRASH));
    // The boot on the line after the pid, for the next start to compare.
    let pid = std::process::id();
    let mark = match boot {
        Some(boot) => format!("{pid}\n{boot}\n"),
        None => format!("{pid}\n"),
    };
    fs::write(&marker, mark).with_context(|| format!("writing {}", marker.display()))?;
    Ok(last)
}

/// Marks this run as having stopped cleanly.
pub fn end(dir: &Path) {
    let _ = fs::remove_file(dir.join(MARKER));
}

/// Keeps why this run is ending abnormally, for the next start to report.
pub fn record_crash(dir: &Path, detail: &str) {
    let _ = fs::write(dir.join(CRASH), one_line(detail));
}

/// Has a panic anywhere end the process, its message kept for the next start.
/// A panic in a task would otherwise end only that task, which may be the one
/// holding the tunnel, and leave a process that serves nothing.
pub fn on_panic(dir: PathBuf) {
    let default = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        default(info);
        record_crash(&dir, &describe(info));
        std::process::exit(PANIC_EXIT);
    }));
}

fn describe(info: &PanicHookInfo) -> String {
    let message = info.payload_as_str().unwrap_or("a panic with no message");
    match info.location() {
        Some(at) => format!("panicked at {}:{}: {message}", at.file(), at.line()),
        None => format!("panicked: {message}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_folder_never_run_reports_a_first_run() -> Result<()> {
        let dir = tempfile::tempdir()?;
        assert_eq!(begin(dir.path())?, LastRun::First);
        Ok(())
    }

    #[test]
    fn a_run_that_stopped_cleanly_reports_clean() -> Result<()> {
        let dir = tempfile::tempdir()?;
        begin(dir.path())?;
        fs::write(dir.path().join("state"), "state=stopped\n")?;
        end(dir.path());
        assert_eq!(begin(dir.path())?, LastRun::Clean);
        Ok(())
    }

    #[test]
    fn a_run_that_never_stopped_reports_unclean_with_its_cause() -> Result<()> {
        let dir = tempfile::tempdir()?;
        begin(dir.path())?;
        assert_eq!(begin(dir.path())?, LastRun::Unclean(None));

        record_crash(dir.path(), "panicked at src/tunnel.rs:212:\n  no forward");
        let last = begin(dir.path())?;
        assert_eq!(last.word(), "unclean");
        assert_eq!(
            last.detail(),
            Some("panicked at src/tunnel.rs:212: no forward")
        );
        // The cause belongs to the run it ended, not to the next.
        assert_eq!(begin(dir.path())?, LastRun::Unclean(None));
        Ok(())
    }

    fn boot(id: &str) -> Option<String> {
        Some(id.into())
    }

    #[test]
    fn a_marker_from_an_earlier_boot_reports_the_machine_lost() -> Result<()> {
        let dir = tempfile::tempdir()?;
        begin_in(dir.path(), boot("a"))?;
        let last = begin_in(dir.path(), boot("b"))?;
        assert_eq!(last, LastRun::Lost);
        assert_eq!((last.word(), last.detail()), ("lost", None));
        Ok(())
    }

    #[test]
    fn a_marker_from_this_boot_reports_unclean() -> Result<()> {
        let dir = tempfile::tempdir()?;
        begin_in(dir.path(), boot("a"))?;
        assert_eq!(begin_in(dir.path(), boot("a"))?, LastRun::Unclean(None));
        Ok(())
    }

    #[test]
    fn a_marker_naming_no_boot_reports_unclean() -> Result<()> {
        let dir = tempfile::tempdir()?;
        // As an older build left it: the pid alone.
        fs::write(dir.path().join(MARKER), "4242\n")?;
        assert_eq!(begin_in(dir.path(), boot("b"))?, LastRun::Unclean(None));
        Ok(())
    }

    #[test]
    fn a_boot_unread_now_reports_unclean() -> Result<()> {
        let dir = tempfile::tempdir()?;
        begin_in(dir.path(), boot("a"))?;
        assert_eq!(begin_in(dir.path(), None)?, LastRun::Unclean(None));
        // A run that could not read its boot leaves none to compare.
        assert_eq!(begin_in(dir.path(), boot("b"))?, LastRun::Unclean(None));
        Ok(())
    }

    #[test]
    fn a_recorded_cause_reports_unclean_across_a_reboot() -> Result<()> {
        let dir = tempfile::tempdir()?;
        begin_in(dir.path(), boot("a"))?;
        record_crash(dir.path(), "panicked at src/tunnel.rs:212: no forward");
        assert_eq!(
            begin_in(dir.path(), boot("b"))?,
            LastRun::Unclean(Some("panicked at src/tunnel.rs:212: no forward".into()))
        );
        Ok(())
    }

    #[test]
    fn every_word_reads_back() {
        for last in [
            LastRun::First,
            LastRun::Clean,
            LastRun::Unclean(Some("panicked".into())),
            LastRun::Lost,
        ] {
            assert_eq!(LastRun::parse(last.word(), last.detail()), Some(last));
        }
    }
}
