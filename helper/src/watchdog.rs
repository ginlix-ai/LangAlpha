//! Ends a run that stopped working, for the service manager to start afresh.
//! It runs on a thread of its own, outside the async runtime it watches, so a
//! runtime wedged on a blocked worker or a lost wakeup cannot take it down too.
//! It exits rather than aborts: an abort leaves a core dump that a system's
//! crash collector picks up.

use std::path::PathBuf;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use tracing::error;

use crate::{clock, marker};

// How long the runtime may go without a beat.
const BEAT_LIMIT: Duration = Duration::from_secs(120);
// How long the tunnel may be down with no new login while its holder means
// to bring it up. Its holder starts one at least every 45 seconds then.
const TRYING_LIMIT: Duration = Duration::from_secs(600);
const LOOK: Duration = Duration::from_secs(5);
// How long a verdict waits to be confirmed. Where the monotonic clock counts
// a sleep (WSL2 under Hyper-V can), a resume wakes this thread and the
// runtime together and every time reads as old as the sleep was long, until
// the runtime's next beat, within seconds. A real hang is still there after.
const GRACE: Duration = Duration::from_secs(10);
/// The process's exit status when the watchdog ends it: its own, so the
/// service manager's log tells it from a crash.
pub const EXIT: i32 = 86;

// Instants as milliseconds since this, so they fit in atomics. Instants stop
// while the machine sleeps on macOS and most Linux, so a sleep never reads as
// a hang there, and [`GRACE`] covers a system whose clock counts it.
static ORIGIN: LazyLock<Instant> = LazyLock::new(Instant::now);
static BEAT: AtomicU64 = AtomicU64::new(0);
// One past the time the latest login started while the tunnel is down and
// wanted, 0 when it is up or waiting on purpose.
static TRYING: AtomicU64 = AtomicU64::new(0);

fn ms(at: Instant) -> u64 {
    at.saturating_duration_since(*ORIGIN).as_millis() as u64
}

/// Starts watching. The cause of an exit is kept in `dir` for the next run's
/// `hello`.
pub fn start(dir: PathBuf) -> Result<()> {
    beat();
    std::thread::Builder::new()
        .name("watchdog".into())
        .spawn(move || {
            loop {
                std::thread::sleep(LOOK);
                if let Some(cause) = confirmed(look, std::thread::sleep) {
                    error!("Exiting: {cause}");
                    marker::record_crash(&dir, &cause);
                    std::process::exit(EXIT);
                }
            }
        })?;
    Ok(())
}

/// Says the runtime is still turning.
pub fn beat() {
    BEAT.store(ms(Instant::now()), Ordering::Relaxed);
}

/// Says when the tunnel's latest login started, while it is down and wanted.
pub fn tunnel(latest_login: Option<Instant>) {
    TRYING.store(latest_login.map_or(0, |at| ms(at) + 1), Ordering::Relaxed);
}

/// The verdict on the times as they stand now.
fn look() -> Option<String> {
    verdict(
        ms(Instant::now()),
        BEAT.load(Ordering::Relaxed),
        TRYING.load(Ordering::Relaxed),
    )
}

/// A verdict `look` gives twice, [`GRACE`] apart.
fn confirmed(look: impl Fn() -> Option<String>, wait: impl Fn(Duration)) -> Option<String> {
    look()?;
    wait(GRACE);
    look()
}

fn verdict(now: u64, beat: u64, trying: u64) -> Option<String> {
    let since = |at: u64| Duration::from_millis(now.saturating_sub(at));
    if since(beat) >= BEAT_LIMIT {
        let stalled = clock::human(since(beat));
        return Some(format!("watchdog: the runtime stopped for {stalled}"));
    }
    if trying != 0 && since(trying - 1) >= TRYING_LIMIT {
        let down = clock::human(since(trying - 1));
        return Some(format!(
            "watchdog: the tunnel was down {down} with no attempt to connect"
        ));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: u64 = 60_000;

    #[test]
    fn ends_a_run_only_on_a_verdict_that_holds_after_the_grace() {
        use std::cell::Cell;

        // A resume where the clock counted the sleep: stale, then a beat.
        let looks = Cell::new(0);
        let resumed = || {
            looks.set(looks.get() + 1);
            (looks.get() == 1).then(|| "stale".to_string())
        };
        assert_eq!(confirmed(resumed, |_| {}), None);
        assert_eq!(looks.get(), 2);

        let waited = Cell::new(Duration::ZERO);
        let hung = || Some("stale".to_string());
        assert_eq!(confirmed(hung, |d| waited.set(d)).as_deref(), Some("stale"));
        assert_eq!(waited.get(), GRACE);
        assert_eq!(confirmed(|| None, |_| panic!("waited")), None);
    }

    #[test]
    fn leaves_a_turning_runtime_and_a_tunnel_being_tried() {
        assert_eq!(verdict(10 * MIN, 10 * MIN - 5_000, 0), None);
        assert_eq!(verdict(10 * MIN, 10 * MIN, 10 * MIN - 30_000), None);
        assert_eq!(verdict(30 * MIN, 30 * MIN, 0), None, "up or waiting");
    }

    #[test]
    fn ends_a_runtime_that_stopped_beating_for_two_minutes() {
        assert_eq!(verdict(2 * MIN - 1, 0, 0), None);
        let cause = verdict(2 * MIN, 0, 0).unwrap();
        assert_eq!(cause, "watchdog: the runtime stopped for 2m00s");
    }

    #[test]
    fn ends_a_run_whose_tunnel_went_ten_minutes_without_an_attempt() {
        let start = 5 * MIN;
        assert_eq!(
            verdict(start + 10 * MIN - 1, start + 10 * MIN, start + 1),
            None
        );
        let cause = verdict(start + 10 * MIN, start + 10 * MIN, start + 1).unwrap();
        assert_eq!(
            cause,
            "watchdog: the tunnel was down 10m00s with no attempt to connect"
        );
    }
}
