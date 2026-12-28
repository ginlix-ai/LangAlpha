//! The helper as a login service runs it: one folder, paired on request and
//! held from then on, with how it stands written where the app that installed
//! it can read it.
//!
//! The app never talks to this process. It leaves a `pairing` file to ask for
//! a pairing and reads `state` to learn how that went and whether the tunnel
//! is up, so either side may restart at any time without the other noticing.

use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::Result;
use tokio::signal::unix::{SignalKind, signal};
use tokio::time::Instant;
use tracing::{info, warn};

mod pairing;

use pairing::{Attempt, Held, Pairing, Staged, finished, pair_with};

use crate::account::Account;
use crate::folder::{
    self, Connection, Identity, LinkRecord, Outcome, Paired, Request, State, Wait,
};
use crate::log;
use crate::marker::{self, LastRun, RunFacts};
use crate::pair::LOCAL_FAILURE;
use crate::power::{self, Power, PowerHub, StopCause};
use crate::update::{self, Busy, Executable};
use crate::{supervision, watchdog};

// How often the folder is looked at for a request.
const POLL: Duration = Duration::from_secs(1);
// How often the watchdog is told the runtime turns and how the tunnel stands.
const BEAT: Duration = Duration::from_secs(5);
// How often the executable is looked at for an update, and once one replaced
// it, how often the helper looks for nothing under way and how long it waits
// for that before it restarts anyway.
const UPDATE_CHECK: Duration = Duration::from_secs(60);
const IDLE_POLL: Duration = Duration::from_secs(1);
const IDLE_PATIENCE: Duration = Duration::from_secs(60 * 60);
// How long a pairing's outcome holds off that restart, so the app, which
// reads `state` four times a second, sees it before a new helper writes
// `state` without it.
const OUTCOME_SEEN: Duration = Duration::from_secs(5);
// How long a pairing may take from when the app asked: short of the 90
// seconds the app waits for one (the desktop's `timing.pair`), with room to
// tell the deployment it stopped and to write the outcome for the app to read.
const PAIRING_DEADLINE: Duration = Duration::from_secs(80);
// How long a stop waits for the tunnel to say `stopping` and close.
const FAREWELL_WAIT: Duration = Duration::from_secs(5);

/// Serves the folder until told to stop, or until an update replaced this
/// helper.
pub async fn run(dir: &Path) -> Result<()> {
    let executable = Executable::current();
    // Before anything else, while a shell that started it may still be its
    // parent.
    supervision::record();
    // While the app's bundle is still where this process was started from.
    #[cfg(target_os = "macos")]
    crate::tls::keep_policy_past_a_move();
    folder::prepare(dir)?;
    let facts = marker::begin(dir)?;
    marker::on_panic(dir.to_path_buf());
    let last_run = &facts.last_run;
    match last_run {
        LastRun::Unclean(_) => {
            let cause = last_run.detail().unwrap_or("no cause recorded");
            warn!("The last run ended without a clean stop: {cause}");
        }
        LastRun::Lost => info!("The machine went down while the last run was running"),
        _ => info!(last_run = last_run.word(), "Starting"),
    }
    watchdog::start(dir.to_path_buf())?;
    let account = Account::current()?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let busy = Busy::default();
    let power = Arc::new(PowerHub::default());
    power::start(power.clone());
    let run = Run {
        busy: busy.clone(),
        power: power.clone(),
        facts: Arc::new(facts),
    };
    let mut service = Service::start(dir, account, run);
    let update = update::restart_due(executable, &busy, UPDATE_CHECK, IDLE_POLL, IDLE_PATIENCE);
    let cause = tokio::select! {
        never = service.serve() => match never {},
        _ = terminate.recv() => stop_cause().await,
        _ = interrupt.recv() => StopCause::Stopped,
        () = update => {
            info!(
                in_flight = busy.in_flight(),
                "This helper was updated; exiting for the service manager to start the new one"
            );
            StopCause::Update
        }
    };
    // Said before the tunnel closes, so the deployment reads the close as
    // announced rather than lost.
    power.power.send_replace(Power::Stopping(cause));
    let closing = power.clone();
    let _ = tokio::task::spawn_blocking(move || closing.until_down(FAREWELL_WAIT)).await;
    if cause != StopCause::Update {
        // The service manager's stop, as when the service is turned off. The
        // state says so, or it would go on saying the tunnel is up. Not after
        // an update, where `stopped` would tell the app remote control was
        // turned off; the new helper writes `state` as it starts.
        info!(cause = cause.word(), "Stopped");
        service.publish(Connection::Stopped);
    }
    marker::end(dir);
    Ok(())
}

/// Why a stop signal came: the system shutting down, as systemd says while
/// it stops, or someone stopping the helper. A Mac's shutdown is a plain
/// SIGTERM, and its power-off message reaches only the kernel's own clients
/// once user space has gone, so on a Mac it says `stopped`.
async fn stop_cause() -> StopCause {
    #[cfg(target_os = "linux")]
    {
        let asked = tokio::process::Command::new("systemctl")
            .arg("is-system-running")
            .output();
        if let Ok(Ok(out)) = tokio::time::timeout(Duration::from_secs(1), asked).await
            && String::from_utf8_lossy(&out.stdout).trim() == "stopping"
        {
            return StopCause::Shutdown;
        }
    }
    StopCause::Stopped
}

/// What every tunnel this run holds is made with.
#[derive(Clone)]
struct Run {
    busy: Busy,
    power: Arc<PowerHub>,
    facts: Arc<RunFacts>,
}

/// The only writer of `state`.
struct Service {
    dir: PathBuf,
    account: Account,
    run: Run,
    held: Option<Held>,
    staged: Option<Staged>,
    // The connection, tunnel and fingerprint are read from `held` as it is
    // written.
    state: State,
    written: Option<String>,
}

impl Service {
    fn start(dir: &Path, account: Account, run: Run) -> Self {
        let mut state = State {
            connection: Connection::Unpaired,
            since: SystemTime::now(),
            pairing_id: String::new(),
            pairing: None,
            tunnel_id: String::new(),
            fingerprint: String::new(),
            link: LinkRecord::default(),
            last_run: run.facts.last_run.clone(),
            log: log::path().map(Path::to_path_buf),
        };
        if let Some(id) = Request::abandoned(dir) {
            warn!("A pairing was cut short by the end of an earlier run");
            state.pairing_id = id;
            state.pairing = Some(Outcome::Failed(LOCAL_FAILURE.into()));
        }
        let held = Identity::load(dir).and_then(|loaded| {
            loaded
                .map(|(identity, paired)| Held::start(paired, Arc::new(identity), dir, &run))
                .transpose()
        });
        let held = held.unwrap_or_else(|e| {
            warn!("This folder's tunnel cannot be held: {e:#}");
            None
        });
        let service = Self {
            dir: dir.to_path_buf(),
            account,
            run,
            held,
            staged: None,
            state,
            written: None,
        };
        service.keep_awake();
        service
    }

    async fn serve(&mut self) -> Infallible {
        let mut pairing: Option<Pairing> = None;
        let mut beat = tokio::time::interval(BEAT);
        loop {
            // What the gateway told is not kept while a pairing runs, which
            // may move a new `paired` in between this reading the folder's
            // and writing it back, but once it settles.
            if pairing.is_none() {
                self.keep_told();
            }
            self.publish(self.connection());
            watchdog::beat();
            watchdog::tunnel(
                self.held
                    .as_ref()
                    .and_then(|held| held.link.borrow().latest_login()),
            );
            tokio::select! {
                _ = beat.tick() => {}
                () = tokio::time::sleep(POLL), if pairing.is_none() => pairing = self.claim(),
                result = finished(&mut pairing) => {
                    if let Some((id, _, hold)) = pairing.take() {
                        self.settle(id, result);
                        self.keep_awake();
                        tokio::spawn(async move {
                            tokio::time::sleep(OUTCOME_SEEN).await;
                            drop(hold);
                        });
                    }
                }
                () = changed(&mut self.held) => self.keep_awake(),
            }
        }
    }

    /// Keeps the held tunnel's settings, as its gateway told them, in its
    /// `paired`, so a restart acts on them before the gateway is reached
    /// again. A removal is kept too, so the next start waits for a new
    /// pairing, and lets the tunnel go. What cannot be written is tried again
    /// on the next turn of the loop: a route lost to a full disk would leave
    /// the machine offline at its next start on a network that blocks SSH.
    fn keep_told(&mut self) {
        let Some(held) = self.held.as_mut() else {
            return;
        };
        let removed = {
            let link = held.link.borrow();
            (link.waiting() == Some(Wait::Removed)).then(|| link.phase.since().wall)
        };
        let kept = Paired {
            settings: held.settings.borrow().clone(),
            removed,
            ..held.paired.clone()
        };
        if kept == held.paired {
            return;
        }
        if kept.removed.is_some() {
            held.live = None;
        }
        if let Err(e) = kept.update(&self.dir) {
            warn!("Could not keep what the gateway told: {e:#}");
            return;
        }
        info!(settings = ?kept.settings, removed = kept.removed.is_some(), "Kept what the gateway told");
        held.paired = kept;
    }

    /// Keeps the machine awake while the held tunnel's computer asks for it,
    /// and lets it sleep otherwise, a new pairing's included. A tunnel the
    /// gateway refuses or removed serves no computer, so it keeps nothing
    /// awake until it is up again.
    fn keep_awake(&self) {
        let wanted = self.held.as_ref().is_some_and(|held| {
            held.link.borrow().connection() != Connection::Refused
                && held.settings.borrow().keep_awake.unwrap_or(false)
        });
        match power::keep_awake(wanted) {
            Ok(true) => info!(keep_awake = wanted, "Settings applied"),
            Ok(false) => {}
            Err(e) => warn!("Could not keep this machine awake: {e:#}"),
        }
    }

    /// Starts the pairing the app asked for, if it asked.
    fn claim(&mut self) -> Option<Pairing> {
        match Request::claim(&self.dir)? {
            Ok(Request { url, id }) => {
                info!(%id, "Pairing");
                self.state.pairing_id = id.clone();
                self.state.pairing = Some(Outcome::Running);
                let (account, dir) = (self.account.clone(), self.dir.clone());
                let staged = self.staged.take();
                // Counted from when the app asked, as its wait is: a request
                // may have waited on a pairing before it.
                let deadline =
                    Instant::now() + PAIRING_DEADLINE.saturating_sub(Request::waited(&self.dir));
                let hold = self.run.busy.hold();
                let run = self.run.clone();
                let task = tokio::spawn(async move {
                    pair_with(&url, staged, account, deadline, &dir, &run).await
                });
                Some((id, task, hold))
            }
            Err(unreadable) => {
                warn!("Ignored a pairing request that could not be read");
                self.state.pairing_id = unreadable.id;
                self.state.pairing = Some(Outcome::Failed(unreadable.why));
                Request::finish(&self.dir);
                None
            }
        }
    }

    fn settle(&mut self, id: String, result: Attempt) {
        Request::finish(&self.dir);
        self.state.pairing_id = id;
        self.state.pairing = Some(match result {
            Ok(held) => {
                info!("Paired");
                if let Some(old) = self.held.replace(held) {
                    let hold = self.run.busy.hold();
                    tokio::spawn(async move {
                        let _hold = hold;
                        old.retire().await;
                    });
                }
                Outcome::Done
            }
            Err((e, staged)) => {
                warn!("Pairing failed: {e}");
                self.staged = staged;
                Outcome::Failed(e.user_message())
            }
        });
    }

    fn connection(&self) -> Connection {
        self.held
            .as_ref()
            .map_or(Connection::Unpaired, |held| held.link.borrow().connection())
    }

    /// Writes `state` when it changed.
    fn publish(&mut self, connection: Connection) {
        if connection != self.state.connection {
            self.state.since = SystemTime::now();
        }
        self.state.connection = connection;
        self.state.link = LinkRecord::default();
        if let Some(held) = &self.held {
            let link = held.link.borrow();
            self.state.link = LinkRecord {
                report: held.report.borrow().clone(),
                ..LinkRecord::from(&*link)
            };
            if connection == link.connection() {
                self.state.since = link.phase.since().wall;
            }
        }
        self.state.tunnel_id = self
            .held
            .as_ref()
            .map(|held| held.paired.tunnel_id.clone())
            .unwrap_or_default();
        self.state.fingerprint = self
            .held
            .as_ref()
            .map(|held| held.identity.fingerprint())
            .unwrap_or_default();
        let text = self.state.render();
        if self.written.as_ref() == Some(&text) {
            return;
        }
        // Left unwritten, it is tried again on the next turn of the loop.
        match State::write(&self.dir, &text) {
            Ok(()) => self.written = Some(text),
            Err(e) => warn!("Could not write the state: {e:#}"),
        }
    }
}

/// Until the tunnel held says it stands otherwise, or its gateway told
/// something; never, with none.
async fn changed(held: &mut Option<Held>) {
    let Some(held) = held else {
        return std::future::pending().await;
    };
    // A side whose sender went, as a removed tunnel's does, is left out.
    tokio::select! {
        Ok(()) = held.link.changed() => {}
        Ok(()) = held.report.changed() => {}
        Ok(()) = held.settings.changed() => {}
        else => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake_gateway::FakeGateway;
    use crate::folder::WebSocket;

    impl Run {
        fn first() -> Self {
            Self {
                busy: Busy::default(),
                power: Arc::default(),
                facts: Arc::new(RunFacts::first()),
            }
        }
    }

    #[tokio::test]
    async fn keeps_the_api_its_tunnels_gateway_told_with_the_pairing() -> Result<()> {
        const API: &str = "https://127.0.0.1:9/api/v1";
        let dir = tempfile::tempdir()?;
        let identity = Identity::fresh(Account::current()?)?;
        let mut fake = FakeGateway::new(identity.tunnel_key.public_key().clone())
            .listen()
            .await?;
        // Paired before the helper kept an API.
        identity.adopt(&fake.paired()?, dir.path())?;
        let mut service = Service::start(dir.path(), Account::current()?, Run::first());

        let told = async {
            let to_helper = fake.login().await;
            to_helper.send(format!(r#"{{"type":"settings","api":"{API}"}}"#))?;
            loop {
                if Paired::load(dir.path())?
                    .and_then(|paired| paired.settings.api)
                    .as_deref()
                    == Some(API)
                {
                    return anyhow::Ok(());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            never = service.serve() => match never {},
            told = tokio::time::timeout(Duration::from_secs(10), told) => told??,
        }
        let held = service.held.as_ref().unwrap();
        assert_eq!(held.paired.settings.api.as_deref(), Some(API));
        let live = held.live.as_ref().unwrap();
        assert_eq!(
            live.gateway.settings().borrow().api.as_deref(),
            Some(API),
            "it does not report to the API told"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_route_told_is_dialed_next_and_saved_once_the_folder_takes_it() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let identity = Identity::fresh(Account::current()?)?;
        let mut fake = FakeGateway::new(identity.tunnel_key.public_key().clone())
            .listen()
            .await?;
        identity.adopt(&fake.paired()?, dir.path())?;
        let mut service = Service::start(dir.path(), Account::current()?, Run::first());
        let gateway = service.held.as_ref().unwrap().live.as_ref().unwrap();
        let gateway = gateway.gateway.clone();
        let told = WebSocket::Edge("api.example.com".into());
        // Where `paired` is written aside, taken by something it cannot replace.
        let blocker = dir.path().join("paired.new");
        std::fs::create_dir(&blocker)?;

        let saved = async {
            let to_helper = fake.login().await;
            let mut settings = gateway.settings();
            to_helper.send(r#"{"type":"settings","gateway_wss_host":"api.example.com"}"#.into())?;
            settings.wait_for(|now| now.websocket == told).await?;
            assert_eq!(gateway.target().websocket, told);
            tokio::time::sleep(Duration::from_millis(200)).await;
            let folder = Paired::load(dir.path())?.unwrap();
            assert_eq!(
                folder.settings.websocket,
                WebSocket::Disabled,
                "nothing blocked it"
            );
            // Told once: what saves it now is the service trying again.
            std::fs::remove_dir(&blocker)?;
            while Paired::load(dir.path())?.unwrap().settings.websocket != told {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            anyhow::Ok(())
        };
        tokio::select! {
            never = service.serve() => match never {},
            saved = tokio::time::timeout(BEAT * 3, saved) => saved??,
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_removal_outlasts_a_restart() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let identity = Identity::fresh(Account::current()?)?;
        let mut fake = FakeGateway::new(identity.tunnel_key.public_key().clone())
            .listen()
            .await?;
        identity.adopt(&fake.paired()?, dir.path())?;
        let start = || Service::start(dir.path(), Account::current().unwrap(), Run::first());
        let mut service = start();

        let removed = async {
            // Let go at once, and kept once the folder takes it.
            let blocker = dir.path().join("paired.new");
            std::fs::create_dir(&blocker)?;
            fake.login().await.send(r#"{"type":"removed"}"#.into())?;
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(Paired::load(dir.path())?.is_some_and(|p| p.removed.is_none()));
            std::fs::remove_dir(&blocker)?;
            while Paired::load(dir.path())?.and_then(|p| p.removed).is_none() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            anyhow::Ok(())
        };
        tokio::select! {
            never = service.serve() => match never {},
            removed = tokio::time::timeout(Duration::from_secs(10), removed) => removed??,
        }
        let held = service.held.as_ref().unwrap();
        assert!(held.live.is_none(), "it still holds the removed tunnel");
        drop(service);
        // What the first run said before it was removed: all of it is in once
        // the gateway has seen that login's control channel end.
        tokio::time::timeout(Duration::from_secs(10), fake.closed.recv()).await?;
        while fake.seen.try_recv().is_ok() {}

        let mut service = start();
        let held = service.held.as_ref().unwrap();
        assert!(held.live.is_none(), "it holds a removed tunnel");
        assert_eq!(held.link.borrow().waiting(), Some(Wait::Removed));
        service.publish(service.connection());
        let state = State::read(dir.path()).unwrap().state;
        assert_eq!(state.connection, Connection::Refused);
        assert_eq!(state.link.waiting, Some(Wait::Removed));
        let quiet = tokio::time::timeout(Duration::from_millis(500), fake.seen.recv()).await;
        assert!(quiet.is_err(), "it logged in again");
        Ok(())
    }
}
