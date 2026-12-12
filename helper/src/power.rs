//! The machine's power as the tunnel acts on it, and the sleep gate that sets
//! it: closed from the OS's "will sleep" to its "has powered on", open
//! otherwise. While it is closed the tunnel is not made, so the timers that
//! keep firing in a dark wake make no login that would only drop again.
//! Closing it has the tunnel say `sleeping` and close; opening it has the
//! tunnel drop whatever connection it held from before the sleep, which is
//! most likely dead, and connect at once.
//!
//! On a Mac the OS says both, through `IORegisterForSystemPower`, which
//! reports only full sleeps and full wakes, never the dark wakes between, and
//! holds a sleep until the tunnel has said so and closed. Linux says nothing a
//! user service can count on before a sleep, so there the helper only learns
//! afterwards that the machine slept, from its clocks, and opens the gate
//! then. Also here: keeping a Mac awake while the computer's owner asked for
//! it.

use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
// Only where the clocks are watched for a sleep, and in the tests.
#[cfg(any(not(target_os = "macos"), test))]
use std::time::Instant;
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tracing::info;

use crate::marker::LastRun;

/// What `sleeping` says.
pub const SLEEP_CAUSE: &str = "system sleep";
// A jump of the wall clock past the monotonic one this large is a sleep; a
// smaller one may be the clock being set.
#[cfg(any(not(target_os = "macos"), test))]
const JUMP: Duration = Duration::from_secs(30);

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

/// What the OS says of the machine's power.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Notice {
    #[cfg(any(target_os = "macos", debug_assertions, test))]
    WillSleep,
    /// With how long it slept where the one telling knows; otherwise timed
    /// from the "will sleep" before it.
    HasPoweredOn { slept: Option<u64> },
}

pub struct Gate {
    shared: Arc<Shared>,
    // When the machine said it would sleep, and how many wakes it announced.
    state: Mutex<(Option<SystemTime>, u64)>,
}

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
            #[cfg(any(target_os = "macos", debug_assertions, test))]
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
            Notice::HasPoweredOn { slept } => {
                // Wall time: the monotonic clock stops while the machine sleeps.
                let timed = asleep_at
                    .take()
                    .and_then(|at| now.duration_since(at).ok())
                    .map(|slept| slept.as_secs());
                let slept = slept.or(timed);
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

/// Starts hearing the machine's sleeps and wakes, however this OS tells them.
pub fn start(shared: Arc<Shared>) {
    let gate = Arc::new(Gate::new(shared));
    #[cfg(target_os = "macos")]
    if let Err(e) = mac::listen(gate.clone()) {
        tracing::warn!("Sleep and wake will go unheard: {e:#}");
    }
    #[cfg(not(target_os = "macos"))]
    tokio::spawn(watch_clocks(gate.clone()));
    #[cfg(debug_assertions)]
    tokio::spawn(simulate(gate));
}

/// Learns afterwards that the machine slept, where the OS does not say so
/// before: the monotonic clock stops while the machine sleeps, and the wall
/// clock does not.
#[cfg(not(target_os = "macos"))]
async fn watch_clocks(gate: Arc<Gate>) {
    const LOOK: Duration = Duration::from_secs(5);
    let mut last = (Instant::now(), SystemTime::now());
    loop {
        tokio::time::sleep(LOOK).await;
        let now = (Instant::now(), SystemTime::now());
        if let Some(slept) = slept_between(last, now) {
            gate.notice(Notice::HasPoweredOn { slept: Some(slept) });
        }
        last = now;
    }
}

#[cfg(any(not(target_os = "macos"), test))]
fn slept_between(from: (Instant, SystemTime), to: (Instant, SystemTime)) -> Option<u64> {
    let ran = to.0.saturating_duration_since(from.0);
    let passed = to.1.duration_since(from.1).ok()?;
    let gap = passed.checked_sub(ran)?;
    (gap >= JUMP).then_some(gap.as_secs())
}

/// Holds the machine awake, or lets it sleep again.
pub fn keep_awake(on: bool) -> anyhow::Result<()> {
    #[cfg(target_os = "macos")]
    return mac::keep_awake(on);
    #[cfg(not(target_os = "macos"))]
    {
        if on {
            info!("Keeping this machine awake is not done on this OS yet");
        }
        Ok(())
    }
}

/// The id of this boot, which tells a reboot from a restart of the helper.
pub fn boot_id() -> Option<String> {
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

/// The Mac's side, on IOKit's documented calls only.
#[cfg(target_os = "macos")]
mod mac {
    use std::ffi::{c_char, c_void};
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex, OnceLock};
    use std::time::Duration;

    use anyhow::{Result, bail};

    use super::{Gate, Notice};

    type MachPort = u32;
    type IoObject = MachPort;
    type CFStringRef = *const c_void;
    type CFRunLoopRef = *const c_void;
    type CFRunLoopSourceRef = *const c_void;
    type IONotificationPortRef = *mut c_void;
    type PowerCallback =
        extern "C" fn(refcon: *mut c_void, service: IoObject, message: u32, argument: *mut c_void);

    #[link(name = "IOKit", kind = "framework")]
    unsafe extern "C" {
        fn IORegisterForSystemPower(
            refcon: *mut c_void,
            port_ref: *mut IONotificationPortRef,
            callback: PowerCallback,
            notifier: *mut IoObject,
        ) -> MachPort;
        fn IOAllowPowerChange(kernel_port: MachPort, notification_id: isize) -> i32;
        fn IONotificationPortGetRunLoopSource(port: IONotificationPortRef) -> CFRunLoopSourceRef;
        fn IOPMAssertionCreateWithName(
            assertion_type: CFStringRef,
            level: u32,
            name: CFStringRef,
            id: *mut u32,
        ) -> i32;
        fn IOPMAssertionRelease(id: u32) -> i32;
    }

    #[link(name = "CoreFoundation", kind = "framework")]
    unsafe extern "C" {
        static kCFRunLoopDefaultMode: CFStringRef;
        fn CFRunLoopGetCurrent() -> CFRunLoopRef;
        fn CFRunLoopAddSource(rl: CFRunLoopRef, source: CFRunLoopSourceRef, mode: CFStringRef);
        fn CFRunLoopRun();
        fn CFStringCreateWithCString(
            alloc: *const c_void,
            s: *const c_char,
            enc: u32,
        ) -> CFStringRef;
        fn CFRelease(cf: *const c_void);
    }

    // IOMessage.h: iokit_common_msg(x) = 0xe0000000 | x.
    const CAN_SYSTEM_SLEEP: u32 = 0xe000_0270;
    const SYSTEM_WILL_SLEEP: u32 = 0xe000_0280;
    const SYSTEM_HAS_POWERED_ON: u32 = 0xe000_0300;
    // IOPMLib.h.
    const ASSERTION_LEVEL_ON: u32 = 255;
    const UTF8: u32 = 0x0800_0100;
    // How long a sleep waits for the tunnel to say `sleeping` and close. The
    // kernel waits up to 30 seconds on the reply; the network stays up until
    // it has it, so the tunnel says so while it still can.
    const SLEEP_WAIT: Duration = Duration::from_secs(3);

    static ROOT_PORT: AtomicU32 = AtomicU32::new(0);
    static GATE: OnceLock<Arc<Gate>> = OnceLock::new();
    static ASSERTION: Mutex<Option<u32>> = Mutex::new(None);

    /// "Can sleep" is allowed at once, and nothing here vetoes a sleep. "Will
    /// sleep" is allowed only once the tunnel closed, or after
    /// [`SLEEP_WAIT`], so `sleeping` and the close go out before the network
    /// does.
    extern "C" fn on_system_power(
        _: *mut c_void,
        _: IoObject,
        message: u32,
        argument: *mut c_void,
    ) {
        let root = ROOT_PORT.load(Ordering::Relaxed);
        match message {
            CAN_SYSTEM_SLEEP => {
                unsafe { IOAllowPowerChange(root, argument as isize) };
            }
            SYSTEM_WILL_SLEEP => {
                if let Some(gate) = GATE.get() {
                    gate.notice(Notice::WillSleep);
                    gate.shared.until_down(SLEEP_WAIT);
                }
                unsafe { IOAllowPowerChange(root, argument as isize) };
            }
            SYSTEM_HAS_POWERED_ON => {
                if let Some(gate) = GATE.get() {
                    gate.notice(Notice::HasPoweredOn { slept: None });
                }
            }
            _ => {}
        }
    }

    /// Hears the Mac's sleeps and wakes on a thread of its own, which runs
    /// the run loop IOKit delivers them on.
    pub fn listen(gate: Arc<Gate>) -> Result<()> {
        if GATE.set(gate).is_err() {
            bail!("already listening");
        }
        let (registered, result) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .name("sleep-gate".into())
            .spawn(move || unsafe {
                let mut port: IONotificationPortRef = std::ptr::null_mut();
                let mut notifier: IoObject = 0;
                let root = IORegisterForSystemPower(
                    std::ptr::null_mut(),
                    &mut port,
                    on_system_power,
                    &mut notifier,
                );
                if root == 0 {
                    let _ = registered.send(false);
                    return;
                }
                ROOT_PORT.store(root, Ordering::Relaxed);
                CFRunLoopAddSource(
                    CFRunLoopGetCurrent(),
                    IONotificationPortGetRunLoopSource(port),
                    kCFRunLoopDefaultMode,
                );
                let _ = registered.send(true);
                CFRunLoopRun();
            })?;
        match result.recv() {
            Ok(true) => Ok(()),
            _ => bail!("IORegisterForSystemPower refused"),
        }
    }

    /// Holds an assertion against sleep that macOS honors only on AC power,
    /// as `caffeinate -s` does, since the owner was asked to keep the Mac
    /// awake while it is plugged in, not to run its battery down. The header
    /// marks the type deprecated, yet `caffeinate -s` still takes it and
    /// `pmset -g assertions` counts it. A closed lid still sleeps the Mac
    /// unless a display is attached.
    pub fn keep_awake(on: bool) -> Result<()> {
        let mut held = ASSERTION.lock().unwrap_or_else(|e| e.into_inner());
        match (on, *held) {
            (true, None) => unsafe {
                let kind = CFStringCreateWithCString(
                    std::ptr::null(),
                    c"PreventSystemSleep".as_ptr(),
                    UTF8,
                );
                let name = CFStringCreateWithCString(
                    std::ptr::null(),
                    c"LangAlpha helper: keeping this machine reachable".as_ptr(),
                    UTF8,
                );
                let mut id = 0;
                let rc = IOPMAssertionCreateWithName(kind, ASSERTION_LEVEL_ON, name, &mut id);
                CFRelease(kind);
                CFRelease(name);
                if rc != 0 {
                    bail!("IOPMAssertionCreateWithName returned {rc:#x}");
                }
                *held = Some(id);
            },
            (false, Some(id)) => {
                unsafe { IOPMAssertionRelease(id) };
                *held = None;
            }
            _ => {}
        }
        Ok(())
    }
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
            _ = wake.recv() => gate.notice(Notice::HasPoweredOn { slept: None }),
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
        gate.notice_at(Notice::HasPoweredOn { slept: None }, woke);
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

        gate.notice(Notice::HasPoweredOn { slept: None });
        assert!(power.has_changed().unwrap(), "the tunnel was not told");
        assert_eq!(
            *power.borrow_and_update(),
            Power::Awake {
                woke: 1,
                slept: None
            }
        );
        // As the clocks tell it, afterwards.
        gate.notice(Notice::HasPoweredOn { slept: Some(90) });
        assert_eq!(
            *power.borrow_and_update(),
            Power::Awake {
                woke: 2,
                slept: Some(90)
            }
        );
    }

    #[test]
    fn hears_a_sleep_in_the_clocks_jumping_apart() {
        let (t, w) = (Instant::now(), SystemTime::now());
        let later = |ran: u64, passed: u64| {
            (
                t + Duration::from_secs(ran),
                w + Duration::from_secs(passed),
            )
        };
        assert_eq!(slept_between((t, w), later(5, 5)), None);
        assert_eq!(
            slept_between((t, w), later(5, 20)),
            None,
            "the clock was set"
        );
        assert_eq!(slept_between((t, w), later(5, 417)), Some(412));
        assert_eq!(slept_between((t, w), later(5, 0)), None, "set back");
    }

    #[test]
    fn never_reopens_on_a_stop_under_way() {
        let (shared, gate) = gate();
        shared
            .power
            .send_replace(Power::Stopping(StopCause::Stopped));
        gate.notice(Notice::WillSleep);
        gate.notice(Notice::HasPoweredOn { slept: None });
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
