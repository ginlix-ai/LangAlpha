//! The tunnel: one login to the gateway holding a `langalpha:22` forward and
//! the control channel beside it, made again whenever it drops, with the waits
//! `tunnel.sh`'s loop keeps, and not at all while the machine sleeps. And its
//! end once this machine paired again: a login that tells the gateway a newer
//! pairing superseded the tunnel.

mod link;
mod socket;
#[cfg(test)]
mod tests;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use russh::client::{self, ChannelOpenHandle, Handle};
use russh::keys::{PrivateKey, PrivateKeyWithHashAlg, PublicKey, PublicKeyOrCertificate};
use russh::{Channel, ChannelMsg};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tracing::{info, warn};

pub use link::{Link, Phase, Since, Wait, update};
pub(crate) use socket::WriteWatch;

use crate::clock;
use crate::control::{self, SettingsPatch};
use crate::doctor::Target;
use crate::folder::{Paired, may_tell_api};
use crate::power::{Power, Shared, StopCause};
use crate::server::{self, Machine};

// The forward the gateway expects, the one `ssh -R langalpha:22:...` asks for.
const FORWARD_HOST: &str = "langalpha";
const FORWARD_PORT: u32 = 22;
// What a tunnel's last login runs at the gateway once a newer pairing
// superseded it.
const SUPERSEDE: &str = "supersede";
// It is told once, best effort: a gateway that never hears it reads the
// tunnel as down, as it would have.
const SUPERSEDE_TIMEOUT: Duration = Duration::from_secs(15);
// How long the gateway may take to answer a login.
const LOGIN_WAIT: Duration = Duration::from_secs(15);
// How long the gateway may take none of what is sent before the connection
// counts as dead. A live link, however saturated, acks within seconds; a
// connection the gateway has left can otherwise hold until the kernel stops
// retransmitting, about nine minutes on macOS.
const STALL: Duration = Duration::from_secs(60);
// How long the gateway may take to grant the forward.
const FORWARD_WAIT: Duration = Duration::from_secs(15);
// How long a login closed on purpose may take to end.
const CLOSE_WAIT: Duration = Duration::from_secs(2);
// A connection that held this long starts the waits between logins over.
const HELD: Duration = Duration::from_secs(60);

/// What the gateway told of this tunnel's computer, as `settings` carries
/// it, for the service to keep with the pairing and act on. None is what it
/// has not told.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Told {
    pub api: Option<String>,
    pub keep_awake: Option<bool>,
}

pub struct Gateway {
    host: String,
    port: u16,
    login: String,
    key: Arc<PrivateKey>,
    pin: PublicKey,
    // Set once a newer pairing superseded the tunnel, which is then not made
    // again: one made after the gateway recorded that would clear it.
    superseded: AtomicBool,
    shared: Arc<Shared>,
    // What `collect` checks, with the API the gateway told once it told one.
    target: Mutex<Target>,
    told: watch::Sender<Told>,
    // The wake the latest `hello` was said in, so each sleep is said once.
    greeted: AtomicU64,
}

/// How one login to the gateway ended.
pub enum Ended {
    Dropped,
    /// The gateway refused the login itself, which most likely means the
    /// tunnel was removed.
    Refused,
    Closed(Why),
    /// The deployment removed this machine.
    Removed,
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
    /// Why `power` closes a login made in wake `woke`, if it does.
    pub fn of(power: Power, woke: u64) -> Option<Self> {
        match power {
            Power::Awake { woke: now, .. } => (now != woke).then_some(Self::Woke),
            Power::Sleeping => Some(Self::Sleeping),
            Power::Stopping(cause) => Some(Self::Stopping(cause)),
        }
    }

    pub fn word(self) -> &'static str {
        match self {
            Self::Sleeping => "sleeping",
            Self::Stopping(_) => "stopping",
            Self::Woke => "woke",
        }
    }
}

/// The waits between logins, as `tunnel.sh`'s loop keeps them.
struct Backoff {
    step: u64,
}

impl Backoff {
    const FIRST: u64 = 5;
    const CAP: u64 = 30;
    // Asked again now and then rather than never, in case a refusal was a
    // mistake.
    const REFUSED: u64 = 600;

    fn new() -> Self {
        Self { step: Self::FIRST }
    }

    fn reset(&mut self) {
        self.step = Self::FIRST;
    }

    /// The wait after a login dropped or failed, each longer than the last up
    /// to the cap.
    fn after_drop(&mut self) -> Duration {
        let wait = self.step;
        self.step = (self.step * 2).min(Self::CAP);
        jitter(wait)
    }

    fn after_refusal(&self) -> Duration {
        jitter(Self::REFUSED)
    }
}

/// Between half and one and a half times `secs`, so machines a gateway
/// restart drops together come back spread out.
fn jitter(secs: u64) -> Duration {
    Duration::from_millis(rand::random_range(secs * 500..=secs * 1500))
}

impl Gateway {
    pub fn new(paired: &Paired, key: PrivateKey, shared: Arc<Shared>) -> Result<Self> {
        Ok(Self {
            host: paired.gateway_host.clone(),
            port: paired.gateway_port,
            login: paired.tunnel_id.clone(),
            key: Arc::new(key),
            pin: paired.gateway_key()?,
            superseded: AtomicBool::new(false),
            shared,
            target: Mutex::new(Target::of(paired)?),
            told: watch::Sender::new(Told::default()),
            greeted: AtomicU64::new(0),
        })
    }

    /// What the gateway told, as it tells it.
    pub fn told(&self) -> watch::Receiver<Told> {
        self.told.subscribe()
    }

    pub(crate) fn shared(&self) -> &Shared {
        &self.shared
    }

    pub(crate) fn target(&self) -> Target {
        self.target
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Takes in what `settings` said. An API it may not move to is left out.
    pub(crate) fn hear(&self, patch: SettingsPatch) {
        let api = patch.api.filter(|api| {
            let kept = self.target().api;
            let taken = may_tell_api(kept.as_deref(), api);
            if !taken {
                warn!(
                    told = %api,
                    kept = kept.as_deref(),
                    "Refused the API the gateway told: only https, or the host the pairing names"
                );
            }
            taken
        });
        if let Some(api) = &api {
            self.target.lock().unwrap_or_else(|e| e.into_inner()).api = Some(api.clone());
        }
        self.told.send_if_modified(|told| {
            let before = told.clone();
            told.api = api.or(told.api.take());
            told.keep_awake = patch.keep_awake.or(told.keep_awake);
            *told != before
        });
    }

    /// How long the machine slept before a connect made in `power`, said
    /// in the first `hello` after each wake only.
    pub(crate) fn slept_to_say(&self, power: Power) -> Option<u64> {
        match power {
            Power::Awake { woke, slept } if self.greeted.swap(woke, Ordering::Relaxed) != woke => {
                slept
            }
            _ => None,
        }
    }

    /// Whether a newer pairing superseded the tunnel, which is then no
    /// longer held.
    fn superseded(&self) -> bool {
        let superseded = self.superseded.load(Ordering::Relaxed);
        if superseded {
            info!("No longer holding the tunnel: a newer pairing superseded it");
        }
        superseded
    }

    /// A login as the tunnel; None when the gateway refused it.
    async fn log_in<H>(&self, config: client::Config, handler: H) -> Result<Option<Handle<H>>>
    where
        H: client::Handler<Error = anyhow::Error> + Send + 'static,
    {
        let mut handle = tokio::time::timeout(LOGIN_WAIT, async {
            let socket = TcpStream::connect((self.host.as_str(), self.port)).await?;
            if let Err(e) = socket::give_up_unacked(&socket, STALL) {
                warn!("Could not bound the tunnel's retransmissions: {e}");
            }
            client::connect_stream(Arc::new(config), WriteWatch::new(socket, STALL), handler).await
        })
        .await
        .context("no answer from the gateway")??;
        let key = PrivateKeyWithHashAlg::new(self.key.clone(), None);
        let admitted = handle
            .authenticate_publickey(&self.login, key)
            .await?
            .success();
        Ok(admitted.then_some(handle))
    }

    /// One login, made in wake `woke`, held until it drops.
    async fn hold_once(
        &self,
        machine: &Arc<Machine>,
        link: &watch::Sender<Link>,
        woke: u64,
    ) -> Result<Ended> {
        let config = client::Config {
            keepalive_interval: Some(Duration::from_secs(15)),
            keepalive_max: 3,
            inactivity_timeout: None,
            preferred: server::preferred(),
            ..Default::default()
        };
        let client = Client {
            pin: Pinned(self.pin.clone()),
            machine: machine.clone(),
        };
        let Some(mut handle) = self.log_in(config, client).await? else {
            return Ok(Ended::Refused);
        };
        if self.superseded.load(Ordering::Relaxed) {
            return Ok(Ended::Dropped);
        }
        tokio::time::timeout(
            FORWARD_WAIT,
            handle.tcpip_forward(FORWARD_HOST, FORWARD_PORT),
        )
        .await
        .context("no answer to the forward")?
        .context("the gateway refused the forward")?;
        info!("Tunnel up");
        update(link, Link::up);
        // Until this login has closed, which a sleep and a stop wait for.
        let _up = self.shared.up();
        let up = Instant::now();
        // The open may take seconds, and a sleep or stop that comes meanwhile
        // waits on this login: it closes at once, unannounced, since there is
        // no channel yet to say it on.
        let opened = tokio::select! {
            opened = control::open(&handle) => Ok(opened),
            why = self.going(woke) => Err(why),
        };
        let ended = match opened {
            Err(why) => Ended::Closed(why),
            Ok(opened) => {
                let channel = match opened {
                    Ok(channel) => {
                        info!("Control channel open");
                        Some(channel)
                    }
                    Err(e) => {
                        info!("No control channel: {e:#}");
                        None
                    }
                };
                tokio::select! {
                    ended = &mut handle => {
                        // An end without an error is the gateway's own close,
                        // as when it restarts; logged too, or the tunnel would
                        // go down without a word.
                        let held = clock::human(up.elapsed());
                        ended.with_context(|| format!("the tunnel dropped after {held} up"))?;
                        info!("The gateway ended the tunnel after {held} up");
                        return Ok(Ended::Dropped);
                    }
                    ended = control::converse(channel, self, woke, link.subscribe()) => ended,
                }
            }
        };
        let why = match &ended {
            Ended::Closed(why) => why.word(),
            _ => "removed",
        };
        let _ = handle
            .disconnect(russh::Disconnect::ByApplication, why, "")
            .await;
        let _ = tokio::time::timeout(CLOSE_WAIT, &mut handle).await;
        info!(
            why,
            "Closed the tunnel after {} up",
            clock::human(up.elapsed())
        );
        Ok(ended)
    }

    /// Until the machine's power closes a login made in wake `woke`.
    async fn going(&self, woke: u64) -> Why {
        let mut power = self.shared.power.subscribe();
        loop {
            if let Some(why) = Why::of(*power.borrow_and_update(), woke) {
                return why;
            }
            if power.changed().await.is_err() {
                return std::future::pending().await;
            }
        }
    }

    /// Tells the gateway a newer pairing superseded this tunnel, on a login of
    /// its own with the tunnel's key, so the deployment can tell whoever still
    /// has a computer on it that this machine moved, perhaps to another
    /// account, instead of calling it away.
    pub async fn supersede(&self) -> Result<()> {
        self.superseded.store(true, Ordering::Relaxed);
        let ran = async {
            let pinned = Pinned(self.pin.clone());
            let config = client::Config {
                preferred: server::preferred(),
                ..Default::default()
            };
            let Some(handle) = self.log_in(config, pinned).await? else {
                bail!("the gateway refused the old tunnel's login");
            };
            let mut channel = handle.channel_open_session().await?;
            channel.exec(true, SUPERSEDE).await?;
            while let Some(msg) = channel.wait().await {
                match msg {
                    ChannelMsg::ExitStatus { exit_status: 0 } => return Ok(()),
                    ChannelMsg::ExitStatus { exit_status } => {
                        bail!("the gateway answered {exit_status}")
                    }
                    ChannelMsg::Failure => bail!("the gateway refused it"),
                    _ => {}
                }
            }
            bail!("the gateway closed it unanswered")
        };
        tokio::time::timeout(SUPERSEDE_TIMEOUT, ran)
            .await
            .context("no answer from the gateway")?
    }
}

/// Holds the tunnel until the task holding it is dropped, saying how it
/// stands through `link`.
pub async fn hold(gateway: Arc<Gateway>, machine: Arc<Machine>, link: watch::Sender<Link>) {
    let mut backoff = Backoff::new();
    let mut power = gateway.shared.power.subscribe();
    loop {
        if gateway.superseded() {
            return;
        }
        // Nothing is made while the machine sleeps or stops: a login in a
        // dark wake would only drop again, or fail.
        let now = *power.borrow_and_update();
        let woke = match now {
            Power::Awake { woke, .. } => woke,
            asleep_or_stopping => {
                let why = match asleep_or_stopping {
                    Power::Sleeping => Wait::Asleep,
                    _ => Wait::Stopping,
                };
                update(&link, |link| link.wait(why));
                info!("Not connecting while {}", why.word());
                if power.wait_for(Power::awake).await.is_err() {
                    return;
                }
                info!("Awake; connecting");
                backoff.reset();
                continue;
            }
        };
        let started = Instant::now();
        update(&link, Link::log_in);
        let attempt = link.borrow().attempts;
        let ended = gateway
            .hold_once(&machine, &link, woke)
            .await
            .unwrap_or_else(|e| {
                warn!(attempt, "Tunnel down: {e:#}");
                update(&link, |link| link.down(Some(format!("{e:#}"))));
                Ended::Dropped
            });
        if gateway.superseded() {
            return;
        }
        if started.elapsed() >= HELD {
            backoff.reset();
        }
        let pause = match ended {
            Ended::Closed(_) => {
                update(&link, |link| link.down(None));
                continue;
            }
            Ended::Removed => {
                update(&link, |link| link.wait(Wait::Removed));
                info!("No longer holding the tunnel: the deployment removed this machine");
                return;
            }
            Ended::Dropped => {
                update(&link, |link| link.down(None));
                backoff.after_drop()
            }
            Ended::Refused => {
                update(&link, |link| link.wait(Wait::Refused));
                warn!(attempt, "The gateway refused this tunnel's login");
                backoff.after_refusal()
            }
        };
        // A wake or a sleep ends the wait: the one connects at once, the
        // other not at all.
        tokio::select! {
            () = tokio::time::sleep(pause) => {}
            Ok(()) = power.changed() => {}
        }
    }
}

/// Takes only the gateway the pairing pinned.
pub(crate) struct Pinned(PublicKey);

impl Pinned {
    pub(crate) fn new(pin: PublicKey) -> Self {
        Self(pin)
    }

    fn admits(&self, key: &PublicKeyOrCertificate) -> bool {
        matches!(
            key,
            PublicKeyOrCertificate::PublicKey { key, .. } if key.key_data() == self.0.key_data()
        )
    }
}

impl client::Handler for Pinned {
    type Error = anyhow::Error;

    async fn check_server_key(&mut self, key: &PublicKeyOrCertificate) -> Result<bool> {
        Ok(self.admits(key))
    }
}

struct Client {
    pin: Pinned,
    machine: Arc<Machine>,
}

impl client::Handler for Client {
    type Error = anyhow::Error;

    async fn check_server_key(&mut self, key: &PublicKeyOrCertificate) -> Result<bool> {
        Ok(self.pin.admits(key))
    }

    async fn server_channel_open_forwarded_tcpip(
        &mut self,
        channel: Channel<client::Msg>,
        connected_address: &str,
        connected_port: u32,
        _originator_address: &str,
        originator_port: u32,
        reply: ChannelOpenHandle,
        _session: &mut client::Session,
    ) -> Result<()> {
        if connected_address != FORWARD_HOST || connected_port != FORWARD_PORT {
            return Ok(()); // dropping the reply refuses the channel
        }
        reply.accept().await;
        let machine = self.machine.clone();
        tokio::spawn(async move {
            if let Err(e) = machine.serve(channel.into_stream(), originator_port).await {
                warn!("A login ended with an error: {e:#}");
            }
        });
        Ok(())
    }
}
