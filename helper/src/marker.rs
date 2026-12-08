//! Whether the last run ended cleanly. A run leaves a marker in the folder as
//! it starts and takes it away only on a clean stop, so a crash, a kill or a
//! power cut leaves it behind for the next start to find. What ended a run,
//! where the run knew, is kept beside it: a panic's message, or the watchdog's
//! reason for ending a run that hung.

use std::fs;
use std::panic::PanicHookInfo;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use crate::folder;

// Named clear of what the desktop app keeps in the same folder
// (`browser-host`, `desktop-choices`).
const MARKER: &str = "helper.running";
const CRASH: &str = "helper.crash";
// Rust's own exit status for a panic, so a supervisor's log reads as usual.
const PANIC_EXIT: i32 = 101;
// The cause travels in `hello` and `state`; a panic's message can be long.
const DETAIL_LIMIT: usize = 500;

/// How the run before this one ended.
#[derive(Clone, Debug, PartialEq)]
pub enum LastRun {
    /// No run of this folder on this machine before.
    First,
    Clean,
    /// With what ended it, where that was known.
    Unclean(Option<String>),
}

impl LastRun {
    pub fn word(&self) -> &'static str {
        match self {
            Self::First => "first",
            Self::Clean => "clean",
            Self::Unclean(_) => "unclean",
        }
    }

    pub fn detail(&self) -> Option<&str> {
        match self {
            Self::Unclean(detail) => detail.as_deref(),
            _ => None,
        }
    }
}

/// Reads how the last run ended and marks this one started. Read before the
/// run writes `state`, whose presence is what tells a clean last run from
/// none.
pub fn begin(dir: &Path) -> Result<LastRun> {
    let last = if dir.join(MARKER).exists() {
        let detail = fs::read_to_string(dir.join(CRASH))
            .ok()
            .map(|detail| clip(detail.trim()))
            .filter(|detail| !detail.is_empty());
        LastRun::Unclean(detail)
    } else if folder::has_state(dir) {
        LastRun::Clean
    } else {
        LastRun::First
    };
    let _ = fs::remove_file(dir.join(CRASH));
    let marker = dir.join(MARKER);
    fs::write(&marker, format!("{}\n", std::process::id()))
        .with_context(|| format!("writing {}", marker.display()))?;
    Ok(last)
}

/// Marks this run as having stopped cleanly.
pub fn end(dir: &Path) {
    let _ = fs::remove_file(dir.join(MARKER));
}

/// Keeps why this run is ending abnormally, for the next start to report.
pub fn record_crash(dir: &Path, detail: &str) {
    let _ = fs::write(dir.join(CRASH), clip(detail));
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

fn clip(detail: &str) -> String {
    detail
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(DETAIL_LIMIT)
        .collect()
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
}
