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

/// What `sleeping` says.
pub const SLEEP_CAUSE: &str = "system sleep";
/// How long a Mac's sleep waits for the tunnel to say `sleeping` and close.
/// The kernel waits up to 30 seconds on the reply; the network stays up until
/// it has it, so the tunnel says so while it still can.
pub const SLEEP_WAIT: Duration = Duration::from_secs(3);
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
    /// no uninstall of its own, and the app's stops it as `stopped`. Kept
    /// because the contract and the gateway already take the word.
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

    /// Why this closes a login made in wake `woke`, if it does.
    pub fn closes(self, woke: u64) -> Option<Why> {
        match self {
            Self::Awake { woke: now, .. } => (now != woke).then_some(Why::Woke),
            Self::Sleeping => Some(Why::Sleeping),
            Self::Stopping(cause) => Some(Why::Stopping(cause)),
        }
    }
}

/// Why a login was closed on purpose.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Why {
    Sleeping,
    Stopping(StopCause),
    /// The machine woke since the login was made, so it may be stale.
    Woke,
}

impl Why {
    pub fn word(self) -> &'static str {
        match self {
            Self::Sleeping => "sleeping",
            Self::Stopping(_) => "stopping",
            Self::Woke => "woke",
        }
    }
}

/// The machine's power, which every tunnel watches and the service and the
/// OS set, and the latch a sleep or a stop waits on for the tunnels up to
/// close.
#[derive(Default)]
pub struct PowerHub {
    pub power: watch::Sender<Power>,
    // Each tunnel up holds a sender of this, so the receiver disconnects once
    // all of them closed. Made afresh for the tunnels that come up after.
    up: Mutex<Option<(Sender<()>, Receiver<()>)>>,
}

/// Held by a tunnel for as long as it is up.
pub struct Up {
    _closes: Sender<()>,
}

impl PowerHub {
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
    hub: Arc<PowerHub>,
    // When the machine said it would sleep, and how many wakes it announced.
    state: Mutex<(Option<SystemTime>, u64)>,
}

impl Gate {
    fn new(hub: Arc<PowerHub>) -> Self {
        Self {
            hub,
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
                self.hub.power.send_if_modified(|power| {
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
                self.hub.power.send_if_modified(|power| {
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
pub fn start(hub: Arc<PowerHub>) {
    let gate = Arc::new(Gate::new(hub));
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

/// Holds the machine awake, or lets it sleep again. Whether that changed
/// what was asked before.
pub fn keep_awake(on: bool) -> anyhow::Result<bool> {
    #[cfg(target_os = "macos")]
    return mac::keep_awake(on);
    #[cfg(not(target_os = "macos"))]
    {
        static ASKED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        let changed = ASKED.swap(on, std::sync::atomic::Ordering::Relaxed) != on;
        if changed && on {
            info!("Keeping this machine awake is not done on this OS yet");
        }
        Ok(changed)
    }
}

/// The Mac's side, on IOKit's documented calls only.
#[cfg(target_os = "macos")]
mod mac {
    use std::ffi::{c_char, c_void};
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex, OnceLock};

    use anyhow::{Result, bail};

    use super::{Gate, Notice, SLEEP_WAIT};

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
                    gate.hub.until_down(SLEEP_WAIT);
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
    pub fn keep_awake(on: bool) -> Result<bool> {
        let mut held = ASSERTION.lock().unwrap_or_else(|e| e.into_inner());
        let changed = on != held.is_some();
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
        Ok(changed)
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

    fn gate() -> (Arc<PowerHub>, Gate) {
        let hub = Arc::new(PowerHub::default());
        (hub.clone(), Gate::new(hub))
    }

    #[test]
    fn closes_on_will_sleep_and_opens_on_has_powered_on() {
        let (hub, gate) = gate();
        let mut power = hub.power.subscribe();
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
        let (hub, gate) = gate();
        let mut power = hub.power.subscribe();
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
        let (hub, gate) = gate();
        hub.power.send_replace(Power::Stopping(StopCause::Stopped));
        gate.notice(Notice::WillSleep);
        gate.notice(Notice::HasPoweredOn { slept: None });
        assert_eq!(*hub.power.borrow(), Power::Stopping(StopCause::Stopped));
    }

    #[test]
    fn waits_for_every_tunnel_up_to_close_and_no_longer() {
        let hub = PowerHub::default();
        // None up: nothing to wait for.
        let started = Instant::now();
        hub.until_down(Duration::from_secs(5));
        assert!(started.elapsed() < Duration::from_secs(1));

        let (a, b) = (hub.up(), hub.up());
        let (done, returned) = mpsc::channel();
        let started = Instant::now();
        std::thread::scope(|scope| {
            let hub = &hub;
            scope.spawn(move || {
                // Close neither tunnel until the waiter has taken this pair's receiver.
                while hub.up.lock().unwrap().is_some() {
                    assert!(
                        started.elapsed() < Duration::from_secs(2),
                        "wait never started"
                    );
                    std::thread::yield_now();
                }
                drop(a);
                assert_eq!(
                    returned.recv_timeout(Duration::from_millis(100)),
                    Err(mpsc::RecvTimeoutError::Timeout),
                    "returned with one tunnel still up"
                );
                drop(b);
                returned.recv_timeout(Duration::from_secs(2)).unwrap();
            });
            hub.until_down(Duration::from_secs(5));
            done.send(()).unwrap();
        });

        // One that never closes is waited for only so long.
        let _stuck = hub.up();
        let started = Instant::now();
        hub.until_down(Duration::from_millis(200));
        assert!(started.elapsed() < Duration::from_secs(1));
    }
}
