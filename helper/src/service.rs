//! The helper as a login service runs it: one folder, paired on request and
//! held from then on, with how it stands written where the app that installed
//! it can read it.
//!
//! The app never talks to this process. It leaves a `pairing` file to ask for
//! a pairing and reads `state` to learn how that went and whether the tunnel
//! is up, so either side may restart at any time without the other noticing.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::Result;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::{info, warn};

use crate::account::Account;
use crate::folder::{self, Connection, Identity, Outcome, Paired, Request, State};
use crate::log;
use crate::marker::{self, LastRun};
use crate::pair::{self, LOCAL_FAILURE, PairError};
use crate::power::{self, Power, Shared, StopCause};
use crate::report::{self, Reporter};
use crate::server::Machine;
use crate::tunnel::{self, Gateway, Link, Phase, Since, Told, Wait};
use crate::update::{self, Busy, Executable, Hold};
use crate::watchdog;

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
    folder::prepare(dir)?;
    let last_run = marker::begin(dir)?;
    marker::on_panic(dir.to_path_buf());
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
    let shared = Arc::new(Shared::new(last_run.clone()));
    power::start(shared.clone());
    let mut service = Service::start(dir, account, busy.clone(), last_run, shared.clone());
    let update = update::restart_due(executable, &busy, UPDATE_CHECK, IDLE_POLL, IDLE_PATIENCE);
    let cause = tokio::select! {
        () = service.serve() => StopCause::Stopped,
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
    shared.power.send_replace(Power::Stopping(cause));
    let closing = shared.clone();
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

/// A tunnel being held, and the pairing it was made from. Dropping it lets
/// the tunnel go.
struct Held {
    paired: Paired,
    identity: Arc<Identity>,
    gateway: Arc<Gateway>,
    link: watch::Receiver<Link>,
    told: watch::Receiver<Told>,
    // What the tunnel says of itself, which the reports also write to.
    publish: watch::Sender<Link>,
    // None for a pairing whose machine the deployment removed.
    task: Option<JoinHandle<()>>,
    // None for a pairing that kept no API to report to.
    reports: Option<JoinHandle<()>>,
}

impl Held {
    fn start(
        paired: Paired,
        identity: Arc<Identity>,
        dir: &Path,
        busy: &Busy,
        shared: &Arc<Shared>,
    ) -> Result<Self> {
        let key = identity.tunnel_key.clone();
        let gateway = Arc::new(Gateway::new(&paired, key, shared.clone())?);
        let machine = Machine::new(
            identity.account.clone(),
            identity.host_key.clone(),
            paired.authorized()?,
            busy.clone(),
        )
        .for_folder(dir);
        let (publish, link) = match paired.removed {
            Some(at) => {
                info!("Not holding the tunnel: the deployment removed this machine");
                watch::channel(Link {
                    phase: Phase::Waiting {
                        why: Wait::Removed,
                        since: Since::at_wall(at),
                    },
                    ..Link::default()
                })
            }
            None => watch::channel(Link::default()),
        };
        let task = paired.removed.is_none().then(|| {
            tokio::spawn(tunnel::hold(
                gateway.clone(),
                Arc::new(machine),
                publish.clone(),
            ))
        });
        let mut held = Self {
            paired,
            identity,
            told: gateway.told(),
            gateway,
            link,
            publish,
            task,
            reports: None,
        };
        held.report_to_api();
        Ok(held)
    }

    /// Reports a failing tunnel to the API the pairing now names, if any, in
    /// place of where it reported before.
    fn report_to_api(&mut self) {
        if let Some(reports) = self.reports.take() {
            reports.abort();
        }
        if self.paired.removed.is_some() {
            return;
        }
        self.reports = Reporter::new(&self.paired, self.identity.tunnel_key.clone())
            .map(|reporter| tokio::spawn(report::watch(reporter, self.publish.clone())));
    }

    /// Tells the gateway a newer pairing superseded this tunnel, and only then
    /// lets it go, so it never reads as down without the reason.
    async fn retire(self) {
        let tunnel = &self.paired.tunnel_id;
        // The gateway refuses a removed tunnel's login, and has nothing to
        // tell anyone of it.
        if self.paired.removed.is_some() {
            return;
        }
        match self.gateway.supersede().await {
            Ok(()) => info!(%tunnel, "Told the gateway the old tunnel was superseded"),
            // It then reads the old tunnel as down, as it would have.
            Err(e) => {
                warn!(%tunnel, "Could not tell the gateway the old tunnel was superseded: {e:#}")
            }
        }
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
        if let Some(reports) = &self.reports {
            reports.abort();
        }
    }
}

// With its hold on a restart for an update, taken as the request is claimed
// and let go a while after it settles.
type Pairing = (String, JoinHandle<Attempt>, Hold);
type Attempt = Result<Held, (PairError, Option<Staged>)>;

/// The keys of a pairing that failed once its account was known, kept for
/// the next pairing for the same account, which then finds any tunnel the
/// deployment made for them rather than having another made. Another account's
/// would be refused them: the gateway takes a key from one account alone.
struct Staged {
    /// The deployment's key line for the account (see [`pair::account_key`]).
    account: String,
    identity: Arc<Identity>,
}

/// The only writer of `state`.
struct Service {
    dir: PathBuf,
    account: Account,
    busy: Busy,
    shared: Arc<Shared>,
    held: Option<Held>,
    staged: Option<Staged>,
    // The connection, tunnel and fingerprint are read from `held` as it is
    // written.
    state: State,
    written: Option<String>,
    // Whether this machine is kept awake, as last asked of the OS.
    awake: bool,
}

impl Service {
    fn start(
        dir: &Path,
        account: Account,
        busy: Busy,
        last_run: LastRun,
        shared: Arc<Shared>,
    ) -> Self {
        let mut state = State {
            connection: Connection::Unpaired,
            since: SystemTime::now(),
            pairing_id: String::new(),
            pairing: None,
            tunnel_id: String::new(),
            fingerprint: String::new(),
            link: None,
            last_run,
            log: log::path().map(Path::to_path_buf),
        };
        if let Some(id) = Request::abandoned(dir) {
            warn!("A pairing was cut short by the end of an earlier run");
            state.pairing_id = id;
            state.pairing = Some(Outcome::Failed(LOCAL_FAILURE.into()));
        }
        let held = Identity::load(dir).and_then(|loaded| {
            loaded
                .map(|(identity, paired)| {
                    Held::start(paired, Arc::new(identity), dir, &busy, &shared)
                })
                .transpose()
        });
        let held = held.unwrap_or_else(|e| {
            warn!("This folder's tunnel cannot be held: {e:#}");
            None
        });
        let mut service = Self {
            dir: dir.to_path_buf(),
            account,
            busy,
            shared,
            held,
            staged: None,
            state,
            written: None,
            awake: false,
        };
        service.keep_told();
        service
    }

    async fn serve(&mut self) {
        let mut pairing: Option<Pairing> = None;
        let mut beat = tokio::time::interval(BEAT);
        loop {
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
                        self.keep_told();
                        tokio::spawn(async move {
                            tokio::time::sleep(OUTCOME_SEEN).await;
                            drop(hold);
                        });
                    }
                }
                // What the gateway told is not kept while a pairing runs,
                // which may move a new `paired` in between this reading the
                // folder's and writing it back, but once it settles.
                () = changed(&mut self.held) => if pairing.is_none() {
                    self.keep_told();
                } else {
                    self.keep_awake();
                },
            }
        }
    }

    /// Keeps what the held tunnel's gateway told in its `paired`, so a helper
    /// paired before it kept an API, or whose deployment moved, reports and
    /// checks against the one told, and acts on it. A removal is kept too, so
    /// the next start waits for a new pairing.
    fn keep_told(&mut self) {
        self.keep_awake();
        let Some(held) = self.held.as_mut() else {
            return;
        };
        let told = held.told.borrow().clone();
        let removed = held.paired.removed.or_else(|| {
            let link = held.link.borrow();
            (link.waiting() == Some(Wait::Removed)).then(|| link.phase.since().wall)
        });
        let kept = Paired {
            keep_awake: told.keep_awake.or(held.paired.keep_awake),
            removed,
            ..held
                .paired
                .clone()
                .with_api(told.api.as_deref().or(held.paired.api.as_deref()))
        };
        if kept == held.paired {
            return;
        }
        // Written only over this tunnel's own record: the folder may still
        // hold the one before, until the next start moves this one in.
        let ours = matches!(Paired::load(&self.dir), Ok(Some(folder)) if folder.tunnel_id == kept.tunnel_id);
        if ours && let Err(e) = kept.save(&self.dir) {
            warn!("Could not keep what the gateway told: {e:#}");
        }
        if kept.removed.is_some() && held.paired.removed.is_none() {
            info!("Kept that the deployment removed this machine; waiting for a new pairing");
        }
        let moved = kept.api != held.paired.api;
        held.paired = kept;
        if moved {
            info!(
                api = held.paired.api.as_deref(),
                "Keeping the deployment's API the gateway told"
            );
            held.report_to_api();
        }
    }

    /// Keeps the machine awake while the held tunnel's computer asks for it,
    /// and lets it sleep otherwise, a new pairing's included. A tunnel the
    /// gateway refuses or removed serves no computer, so it keeps nothing
    /// awake until it is up again.
    fn keep_awake(&mut self) {
        let wanted = self.held.as_ref().is_some_and(|held| {
            let told = held.told.borrow().keep_awake;
            held.link.borrow().connection() != Connection::Refused
                && told.or(held.paired.keep_awake).unwrap_or(false)
        });
        if wanted == self.awake {
            return;
        }
        match power::keep_awake(wanted) {
            Ok(()) => {
                info!(keep_awake = wanted, "Settings applied");
                self.awake = wanted;
            }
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
                let busy = self.busy.clone();
                let hold = busy.hold();
                let shared = self.shared.clone();
                let task = tokio::spawn(async move {
                    pair_with(&url, staged, account, deadline, &dir, &busy, &shared).await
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
                    let hold = self.busy.hold();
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
        self.state.link = self.held.as_ref().map(|held| held.link.borrow().clone());
        if let Some(link) = &self.state.link
            && connection == link.connection()
        {
            self.state.since = link.phase.since().wall;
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

/// Pairs with the deployment whose pairing script is at `url`, on keys of
/// its own: the folder's may be another account's, and the gateway refuses
/// one key to two. The new tunnel is held beside whatever the folder holds
/// while the deployment checks it, and the folder takes the new keys and
/// record only once it has, so a pairing that fails leaves the machine as it
/// was. It gives up at `deadline`, before the app stops waiting,
/// so a pairing the app reported failed never lands after. Keys `staged` by
/// an earlier try for the same account are used again.
async fn pair_with(
    url: &str,
    staged: Option<Staged>,
    account: Account,
    deadline: Instant,
    dir: &Path,
    busy: &Busy,
    shared: &Arc<Shared>,
) -> Attempt {
    // Kept staged keys stay kept until a try shows they are another account's.
    let account_key = match pair::account_key(url, deadline).await {
        Ok(account_key) => account_key,
        Err(e) => return Err((e, staged)),
    };
    let identity = match staged_for(staged, &account_key) {
        Some(identity) => identity,
        None => Arc::new(Identity::fresh(account).map_err(|e| (PairError::Local(e), None))?),
    };
    // Kept for a retry by the same account from here, whatever ends this try:
    // the deployment may already hold a tunnel for these keys, and one that
    // does not makes it for them then.
    let keep = || {
        Some(Staged {
            account: account_key.clone(),
            identity: identity.clone(),
        })
    };
    let offer = pair::offer(url, &identity, account_key.clone(), deadline)
        .await
        .map_err(|e| (e, keep()))?;
    let held = match Held::start(offer.paired.clone(), identity.clone(), dir, busy, shared) {
        Ok(held) => held,
        Err(e) => return Err((offer.stop(PairError::Local(e)).await, keep())),
    };
    pair::confirm(&offer).await.map_err(|e| (e, keep()))?;
    identity
        .adopt(&offer.paired, dir)
        .map_err(|e| (PairError::Local(e), keep()))?;
    Ok(held)
}

/// The keys `staged` holds, if they were staged for the account whose key
/// line is `account_key`.
fn staged_for(staged: Option<Staged>, account_key: &str) -> Option<Arc<Identity>> {
    staged
        .filter(|staged| staged.account == account_key)
        .map(|staged| staged.identity)
}

/// Until the pairing under way ends; never, with none.
async fn finished(pairing: &mut Option<Pairing>) -> Attempt {
    match pairing {
        Some((_, task, _)) => task
            .await
            .unwrap_or_else(|e| Err((PairError::Local(e.into()), None))),
        None => std::future::pending().await,
    }
}

/// Until the tunnel held says it stands otherwise, or its gateway told
/// something; never, with none.
async fn changed(held: &mut Option<Held>) {
    if let Some(held) = held {
        let changed = tokio::select! {
            changed = held.link.changed() => changed,
            changed = held.told.changed() => changed,
        };
        if changed.is_ok() {
            return;
        }
    }
    std::future::pending().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake_gateway::FakeGateway;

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
        let shared = Arc::new(Shared::new(LastRun::First));
        let mut service = Service::start(
            dir.path(),
            Account::current()?,
            Busy::default(),
            LastRun::First,
            shared,
        );

        let told = async {
            let to_helper = fake.login().await;
            to_helper.send(format!(r#"{{"type":"settings","api":"{API}"}}"#))?;
            loop {
                if Paired::load(dir.path())?
                    .and_then(|paired| paired.api)
                    .as_deref()
                    == Some(API)
                {
                    return anyhow::Ok(());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            () = service.serve() => unreachable!(),
            told = tokio::time::timeout(Duration::from_secs(10), told) => told??,
        }
        let held = service.held.as_ref().unwrap();
        assert_eq!(held.paired.api.as_deref(), Some(API));
        assert!(held.reports.is_some(), "it does not report to the API told");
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
        let start = || {
            Service::start(
                dir.path(),
                Account::current().unwrap(),
                Busy::default(),
                LastRun::First,
                Arc::new(Shared::new(LastRun::First)),
            )
        };
        let mut service = start();

        let removed = async {
            fake.login().await.send(r#"{"type":"removed"}"#.into())?;
            while Paired::load(dir.path())?.and_then(|p| p.removed).is_none() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            anyhow::Ok(())
        };
        tokio::select! {
            () = service.serve() => unreachable!(),
            removed = tokio::time::timeout(Duration::from_secs(10), removed) => removed??,
        }
        drop(service);
        // What the first run said before it was removed.
        while fake.seen.try_recv().is_ok() {}

        let mut service = start();
        let held = service.held.as_ref().unwrap();
        assert!(held.task.is_none(), "it holds a removed tunnel");
        assert_eq!(held.link.borrow().waiting(), Some(Wait::Removed));
        service.publish(service.connection());
        let state = State::read(dir.path()).unwrap().state;
        assert_eq!(state.connection, Connection::Refused);
        assert_eq!(
            state.link.and_then(|link| link.waiting()),
            Some(Wait::Removed)
        );
        let quiet = tokio::time::timeout(Duration::from_millis(500), fake.seen.recv()).await;
        assert!(quiet.is_err(), "it logged in again");
        Ok(())
    }

    #[test]
    fn keys_staged_for_an_account_are_used_again_only_for_it() -> Result<()> {
        let identity = Arc::new(Identity::fresh(Account::current()?)?);
        let staged = || {
            Some(Staged {
                account: "ssh-ed25519 AAAAaccountA".into(),
                identity: identity.clone(),
            })
        };
        let again = staged_for(staged(), "ssh-ed25519 AAAAaccountA");
        assert!(again.is_some_and(|again| Arc::ptr_eq(&again, &identity)));
        assert!(staged_for(staged(), "ssh-ed25519 AAAAaccountB").is_none());
        assert!(staged_for(None, "ssh-ed25519 AAAAaccountA").is_none());
        Ok(())
    }
}
