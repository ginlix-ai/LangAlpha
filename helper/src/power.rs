//! The machine's power as the tunnel acts on it, and the sleep gate that sets
//! it: closed from the OS's "will sleep" to its "has powered on", open
//! otherwise. While it is closed the tunnel is not made, so the timers that
//! keep firing in a dark wake make no login that would only drop again.
//! Closing it has the tunnel say `sleeping` and close; opening it has the
//! tunnel drop whatever connection it held from before the sleep, which is
//! most likely dead, and connect at once.

use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tracing::info;

use crate::marker::LastRun;

/// What `sleeping` says.
pub const SLEEP_CAUSE: &str = "system sleep";

/// Why the helper stops, as `stopping` says it.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopCause {
    /// The system is shutting down, where it says so, as systemd does.
    Shutdown,
    /// Stopped by a person or the service manager, a Mac's shutdown included.
    Stopped,
    /// An update replaced the helper.
    Update,
    /// The helper is being uninstalled. Nothing sends it yet: the helper has
    /// no uninstall of its own, and the app's stops it as `stopped`.
    #[allow(dead_code)]
    Uninstall,
}

impl StopCause {
    pub fn word(self) -> &'static str {
        match self {
            Self::Shutdown => "shutdown",
            Self::Stopped => "stopped",
            Self::Update => "update",
            Self::Uninstall => "uninstall",
        }
    }
}

/// Whether the machine is about to go away, and why.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Power {
    /// `woke` counts the wakes heard, each of which leaves any connection
    /// from before it stale; `slept` is how long the latest kept the machine
    /// asleep, where that is known.
    Awake {
        woke: u64,
        slept: Option<u64>,
    },
    Sleeping,
    Stopping(StopCause),
}

impl Default for Power {
    fn default() -> Self {
        Self::Awake {
            woke: 0,
            slept: None,
        }
    }
}

impl Power {
    pub fn awake(&self) -> bool {
        matches!(self, Self::Awake { .. })
    }
}

/// What every tunnel shares with the service: the machine's power, and what
/// each `hello` says of this run.
pub struct Shared {
    pub power: watch::Sender<Power>,
    pub last_run: LastRun,
    pub boot_id: Option<String>,
    pub wsl: bool,
    // By the wall clock, which keeps counting while the machine sleeps, so
    // every `hello` of this run puts its start at the same moment. An
    // `Instant` stops in sleep on macOS and Linux, and the start it gave
    // moved later with every sleep, reading as a new run.
    pub started: SystemTime,
    // Each tunnel up holds a sender of this, so the receiver disconnects once
    // all of them closed. Made afresh for the tunnels that come up after.
    up: Mutex<Option<(Sender<()>, Receiver<()>)>>,
}

/// Held by a tunnel for as long as it is up.
pub struct Up {
    _closes: Sender<()>,
}

impl Shared {
    pub fn new(last_run: LastRun) -> Self {
        Self {
            power: watch::Sender::new(Power::default()),
            last_run,
            boot_id: boot_id(),
            wsl: wsl(),
            started: SystemTime::now(),
            up: Mutex::new(None),
        }
    }

    pub fn up(&self) -> Up {
        let mut up = self.up.lock().unwrap_or_else(|e| e.into_inner());
        let (sender, _) = up.get_or_insert_with(mpsc::channel);
        Up {
            _closes: sender.clone(),
        }
    }

    /// Blocks until every tunnel up now has closed, or for `limit` at most.
    pub fn until_down(&self, limit: Duration) {
        let taken = self.up.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some((sender, closed)) = taken {
            drop(sender);
            let _ = closed.recv_timeout(limit);
        }
    }
}

/// What the OS says of the machine's power. Nothing hears the OS yet; a
/// debug build stands signals in for it.
#[derive(Clone, Copy, Debug, PartialEq)]
#[cfg_attr(not(debug_assertions), allow(dead_code))]
pub enum Notice {
    WillSleep,
    HasPoweredOn,
}

#[cfg_attr(not(debug_assertions), allow(dead_code))]
pub struct Gate {
    shared: Arc<Shared>,
    // When the machine said it would sleep, and how many wakes it announced.
    state: Mutex<(Option<SystemTime>, u64)>,
}

#[cfg_attr(not(debug_assertions), allow(dead_code))]
impl Gate {
    fn new(shared: Arc<Shared>) -> Self {
        Self {
            shared,
            state: Mutex::new((None, 0)),
        }
    }

    pub fn notice(&self, notice: Notice) {
        self.notice_at(notice, SystemTime::now());
    }

    fn notice_at(&self, notice: Notice, now: SystemTime) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let (asleep_at, woke) = &mut *state;
        match notice {
            Notice::WillSleep => {
                info!("The machine is going to sleep");
                *asleep_at = Some(now);
                self.shared.power.send_if_modified(|power| {
                    let awake = power.awake();
                    if awake {
                        *power = Power::Sleeping;
                    }
                    awake
                });
            }
            Notice::HasPoweredOn => {
                // Wall time: the monotonic clock stops while the machine sleeps.
                let slept = asleep_at
                    .take()
                    .and_then(|at| now.duration_since(at).ok())
                    .map(|slept| slept.as_secs());
                info!(slept_s = slept, "The machine woke");
                *woke += 1;
                let woke = *woke;
                // A stop under way stays under way.
                self.shared.power.send_if_modified(|power| {
                    let stopping = matches!(power, Power::Stopping(_));
                    if !stopping {
                        *power = Power::Awake { woke, slept };
                    }
                    !stopping
                });
            }
        }
    }
}

/// Starts hearing the machine's sleeps and wakes.
pub fn start(shared: Arc<Shared>) {
    #[cfg(debug_assertions)]
    tokio::spawn(simulate(Arc::new(Gate::new(shared))));
    #[cfg(not(debug_assertions))]
    let _ = shared;
}

/// The id of this boot, which tells a reboot from a restart of the helper.
fn boot_id() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        let name = c"kern.bootsessionuuid";
        let mut buf = [0u8; 64];
        let mut len = buf.len();
        // SAFETY: `buf` and `len` describe a writable buffer that outlives
        // the call.
        let rc = unsafe {
            libc::sysctlbyname(
                name.as_ptr(),
                buf.as_mut_ptr().cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc != 0 {
            return None;
        }
        let id = String::from_utf8_lossy(&buf[..len]);
        Some(id.trim_end_matches('\0').trim().to_lowercase())
    }
    #[cfg(not(target_os = "macos"))]
    {
        let id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
        Some(id.trim().to_string())
    }
}

/// Whether this Linux runs under Windows (WSL), whose sleep the helper
/// cannot hear of.
fn wsl() -> bool {
    std::fs::read_to_string("/proc/version").is_ok_and(|version| {
        let version = version.to_lowercase();
        version.contains("microsoft") || version.contains("wsl")
    })
}

/// A debug build's stand-in for the OS: SIGUSR1 says the machine will sleep
/// and SIGUSR2 that it woke, so the gate can be run against a real gateway on
/// a machine that is not put to sleep.
#[cfg(debug_assertions)]
async fn simulate(gate: Arc<Gate>) {
    use tokio::signal::unix::{SignalKind, signal};

    let (Ok(mut sleep), Ok(mut wake)) = (
        signal(SignalKind::user_defined1()),
        signal(SignalKind::user_defined2()),
    ) else {
        return;
    };
    loop {
        tokio::select! {
            _ = sleep.recv() => gate.notice(Notice::WillSleep),
            _ = wake.recv() => gate.notice(Notice::HasPoweredOn),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gate() -> (Arc<Shared>, Gate) {
        let shared = Arc::new(Shared::new(LastRun::Clean));
        (shared.clone(), Gate::new(shared))
    }

    #[test]
    fn closes_on_will_sleep_and_opens_on_has_powered_on() {
        let (shared, gate) = gate();
        let mut power = shared.power.subscribe();
        let t0 = SystemTime::now();

        gate.notice_at(Notice::WillSleep, t0);
        assert!(power.has_changed().unwrap());
        assert_eq!(*power.borrow_and_update(), Power::Sleeping);

        let woke = t0 + Duration::from_secs(412);
        gate.notice_at(Notice::HasPoweredOn, woke);
        assert_eq!(
            *power.borrow_and_update(),
            Power::Awake {
                woke: 1,
                slept: Some(412)
            }
        );
    }

    #[test]
    fn a_wake_with_no_sleep_heard_still_drops_the_old_connection() {
        let (shared, gate) = gate();
        let mut power = shared.power.subscribe();
        power.borrow_and_update();

        gate.notice(Notice::HasPoweredOn);
        assert!(power.has_changed().unwrap(), "the tunnel was not told");
        assert_eq!(
            *power.borrow_and_update(),
            Power::Awake {
                woke: 1,
                slept: None
            }
        );
    }

    #[test]
    fn never_reopens_on_a_stop_under_way() {
        let (shared, gate) = gate();
        shared
            .power
            .send_replace(Power::Stopping(StopCause::Stopped));
        gate.notice(Notice::WillSleep);
        gate.notice(Notice::HasPoweredOn);
        assert_eq!(*shared.power.borrow(), Power::Stopping(StopCause::Stopped));
    }

    #[test]
    fn waits_for_every_tunnel_up_to_close_and_no_longer() {
        let shared = Arc::new(Shared::new(LastRun::Clean));
        // None up: nothing to wait for.
        let started = Instant::now();
        shared.until_down(Duration::from_secs(5));
        assert!(started.elapsed() < Duration::from_secs(1));

        let (a, b) = (shared.up(), shared.up());
        let closing = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            drop(a);
            std::thread::sleep(Duration::from_millis(100));
            drop(b);
        });
        let started = Instant::now();
        shared.until_down(Duration::from_secs(5));
        let waited = started.elapsed();
        assert!(waited >= Duration::from_millis(200), "{waited:?}");
        assert!(waited < Duration::from_secs(2), "{waited:?}");
        closing.join().unwrap();

        // One that never closes is waited for only so long.
        let _stuck = shared.up();
        let started = Instant::now();
        shared.until_down(Duration::from_millis(200));
        assert!(started.elapsed() < Duration::from_secs(1));
    }
}
