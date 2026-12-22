//! One conversation over the control channel, for as long as its login holds.

use std::future::Future;

use anyhow::{Context as _, Result, bail};
use russh::client;
use russh::{Channel, ChannelStream};
use tokio::io::{AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::sync::watch;
use tokio::time::Duration;
use tracing::{info, warn};

use super::diagnostics::Diagnostics;
use super::lines::Lines;
use super::wire::{FromGateway, FromHelper};
use super::{Context, LINE_MAX};
use crate::folder::Target;
use crate::power::{Power, PowerHub, SLEEP_WAIT, Why};

// How long a farewell may take, said and heard: inside the time a Mac's sleep
// waits for the tunnel, with room for the close sent after it.
const ACK_WAIT: Duration = Duration::from_secs(2);
const _: () = assert!(ACK_WAIT.as_millis() < SLEEP_WAIT.as_millis());
// How long a line may take to go out. A channel that takes none counts as
// lost, or a write the gateway stopped reading would hold up the sleeps,
// wakes and stops this conversation watches for.
const SEND_WAIT: Duration = Duration::from_secs(5);

/// The target advertises available routes. Only the current login knows
/// which one carried SSH.
pub struct Route<'a> {
    pub target: &'a Target,
    pub websocket: bool,
}

type Stream = ChannelStream<client::Msg>;

/// How a conversation ended, the login it rides to be closed after.
pub enum Parted {
    Closed(Why),
    /// The deployment removed this machine.
    Removed,
}

impl Parted {
    /// The reason the login's close gives.
    pub fn word(&self) -> &'static str {
        match self {
            Self::Closed(why) => why.word(),
            Self::Removed => "removed",
        }
    }
}

/// How the tunnel stands, as `state` says it.
pub trait Standing {
    /// Logins tried since the tunnel was last up, the one up now included.
    fn attempts(&self) -> u32;
    fn last_error(&self) -> Option<&str>;
}

/// The two directions of an open channel.
struct Talk {
    lines: Lines<ReadHalf<Stream>>,
    write: WriteHalf<Stream>,
}

impl Talk {
    fn new(channel: Channel<client::Msg>) -> Self {
        let (read, write) = tokio::io::split(channel.into_stream());
        Self {
            lines: Lines::new(read),
            write,
        }
    }

    async fn send(&mut self, message: &FromHelper) -> Result<()> {
        let mut line = serde_json::to_string(message)?;
        if line.len() > LINE_MAX {
            bail!("a control line over {LINE_MAX} bytes");
        }
        line.push('\n');
        let sent = async {
            self.write.write_all(line.as_bytes()).await?;
            self.write.flush().await
        };
        tokio::time::timeout(SEND_WAIT, sent)
            .await
            .context("the gateway took no line")??;
        Ok(())
    }

    /// Says `going`, which the gateway acknowledges as `word`, and waits
    /// briefly for it to say it heard, so the close that follows reads as
    /// announced.
    async fn farewell(&mut self, going: FromHelper, word: &str) {
        let heard = tokio::time::timeout(ACK_WAIT, async {
            if let Err(e) = self.send(&going).await {
                warn!("Could not say {word}: {e:#}");
                return None;
            }
            while let Ok(Some(line)) = self.lines.next().await {
                if let Ok(FromGateway::Ack { of }) = serde_json::from_str(&line)
                    && of == word
                {
                    return Some(true);
                }
            }
            Some(false)
        })
        .await;
        match heard {
            Ok(None) => {}
            Ok(Some(true)) => info!("The gateway heard {word}"),
            Ok(Some(false)) | Err(_) => warn!("The gateway did not acknowledge {word}"),
        }
    }
}

/// Opens the control channel with `opening` and talks over it until the
/// gateway removes the machine, or the machine sleeps, stops or wakes again
/// after wake `woke`, the one the login was made in. Without a channel, as
/// when the gateway refuses or later closes it, it only watches the
/// machine's power, the tunnel kept up.
pub async fn converse<L: Standing>(
    opening: impl Future<Output = Result<Channel<client::Msg>>>,
    context: &Context,
    power: &PowerHub,
    route: Route<'_>,
    woke: u64,
    mut link: watch::Receiver<L>,
    _machine: &std::sync::Arc<crate::server::Machine>,
) -> Parted {
    // Watched here rather than beside the conversation, so a farewell is
    // never cut off part way through a line.
    let mut power = power.power.subscribe();
    // A login already stale is closed before anything is said on it.
    if let Some(why) = power.borrow_and_update().closes(woke) {
        return Parted::Closed(why);
    }
    let mut opening = std::pin::pin!(opening);
    let mut tried = false;
    let mut talk: Option<Talk> = None;
    let mut said = None;
    let mut diagnostics = Diagnostics::default();
    let mut inventory = tokio::task::JoinSet::<FromHelper>::new();
    #[cfg(target_os = "linux")]
    let mut inventory_id = String::new();
    let state = |link: &L| FromHelper::State {
        attempts: link.attempts(),
        last_error: link.last_error().map(String::from),
        transport: if route.websocket { "443" } else { "2022" }.into(),
    };
    loop {
        tokio::select! {
            // Power first: a sleep or a stop that comes while the channel
            // opens, which may take seconds, closes the login at once and
            // unannounced, since there is no channel yet to say it on.
            biased;
            // The hub holds the sender and outlives this borrow of it.
            Ok(()) = power.changed() => {
                let now: Power = *power.borrow_and_update();
                if let Some(why) = now.closes(woke) {
                    if let (Some(talk), Some(going)) = (talk.as_mut(), FromHelper::going(why)) {
                        talk.farewell(going, why.word()).await;
                    }
                    return Parted::Closed(why);
                }
            }
            opened = &mut opening, if !tried => {
                tried = true;
                let channel = match opened {
                    Ok(channel) => channel,
                    Err(e) => {
                        info!("No control channel: {e:#}");
                        continue;
                    }
                };
                info!("Control channel open");
                let now: Power = *power.borrow_and_update();
                if let Some(why) = now.closes(woke) {
                    return Parted::Closed(why);
                }
                let mut open = Talk::new(channel);
                let greeted = async {
                    open.send(&context.hello(now)).await?;
                    let now = state(&link.borrow_and_update());
                    open.send(&now).await?;
                    anyhow::Ok(now)
                };
                match greeted.await {
                    Ok(now) => {
                        said = Some(now);
                        talk = Some(open);
                    }
                    Err(e) => warn!("Closing the control channel: on hello: {e:#}"),
                }
            }
            line = next(&mut talk) => {
                let line = match line {
                    Ok(Some(line)) => line,
                    Ok(None) => {
                        info!("The gateway closed the control channel");
                        talk = None;
                        continue;
                    }
                    Err(e) => {
                        hang_up(&mut talk, format_args!("{e:#}"));
                        continue;
                    }
                };
                match serde_json::from_str(&line) {
                    Ok(FromGateway::Removed) => {
                        warn!("The deployment removed this machine");
                        return Parted::Removed;
                    }
                    Ok(FromGateway::Collect { id, logs }) => {
                        info!(logs, "The gateway asked for diagnostics");
                        diagnostics.ask(id, logs, route.target, context.api());
                    }
                    Ok(FromGateway::InventoryV1 { id }) => {
                        // A new ID supersedes an expired probe. Drop its tasks so the
                        // new check never inherits an obsolete snapshot.
                        #[cfg(target_os = "linux")]
                        if id.len() <= 64 && (inventory.is_empty() || id != inventory_id) {
                            inventory_id.clone_from(&id);
                            inventory = tokio::task::JoinSet::new();
                            let machine = _machine.clone();
                            let hold = machine.busy.hold();
                            inventory.spawn(async move {
                                let _hold = hold;
                                let report = crate::inventory::report().await.ok();
                                let signature = report.as_deref().and_then(|body| {
                                    machine.sign_inventory(&id, body).ok()
                                });
                                FromHelper::InventoryV1 { id, report, signature }
                            });
                        }
                        #[cfg(not(target_os = "linux"))]
                        let _ = id;
                    }
                    Ok(FromGateway::Settings(patch)) => context.hear(patch),
                    Ok(FromGateway::Ack { .. } | FromGateway::Other) => {}
                    Err(_) => warn!("The gateway sent an unreadable control line"),
                }
            }
            Some(Ok(answer)) = inventory.join_next(), if !inventory.is_empty() => {
                if let Some(open) = talk.as_mut()
                    && let Err(e) = open.send(&answer).await
                {
                    hang_up(&mut talk, format_args!("{e:#}"));
                }
            }
            ran = diagnostics.finished() => {
                for answer in diagnostics.answers(ran).await {
                    let Some(open) = talk.as_mut() else { break };
                    if let Err(e) = open.send(&answer).await {
                        hang_up(&mut talk, format_args!("{e:#}"));
                    }
                }
            }
            Ok(()) = link.changed(), if talk.is_some() => {
                let now = state(&link.borrow_and_update());
                if said.as_ref() != Some(&now)
                    && let Some(open) = talk.as_mut()
                {
                    if let Err(e) = open.send(&now).await {
                        hang_up(&mut talk, format_args!("{e:#}"));
                    }
                    said = Some(now);
                }
            }
        }
    }
}

/// Ends the channel from the helper's side, the tunnel kept. Dropping the
/// stream sends the channel's close (russh's `ChannelCloseOnDrop`), so the
/// gateway stops writing to a channel nobody reads; a tunnel test holds it
/// to that.
fn hang_up(talk: &mut Option<Talk>, why: std::fmt::Arguments) {
    warn!("Closing the control channel: {why}");
    *talk = None;
}

async fn next(talk: &mut Option<Talk>) -> Result<Option<String>> {
    match talk {
        Some(talk) => talk.lines.next().await,
        None => std::future::pending().await,
    }
}
