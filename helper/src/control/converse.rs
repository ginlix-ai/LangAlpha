//! One conversation over the control channel, for as long as its login holds.

use anyhow::{Context as _, Result, bail};
use russh::client;
use russh::{Channel, ChannelStream};
use tokio::io::{AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::Duration;
use tracing::{info, warn};

use super::lines::{self, Lines};
use super::wire::{FromGateway, FromHelper};
use super::{Context, LINE_MAX};
use crate::doctor::{self, Serving};
use crate::folder::Target;
use crate::log;
use crate::power::{PowerHub, SLEEP_CAUSE, Why};

// How long a farewell may take, said and heard: well inside the 3 seconds a
// Mac's sleep waits for the tunnel to close.
const ACK_WAIT: Duration = Duration::from_secs(2);
// How long a line may take to go out. A channel that takes none counts as
// lost, or a write the gateway stopped reading would hold up the sleeps,
// wakes and stops this conversation watches for.
const SEND_WAIT: Duration = Duration::from_secs(5);
// How many asks for diagnostics wait on the run under way. The checks run one
// at a time, every ask that comes meanwhile answered with that run's, so a
// gateway that floods `collect` gets one run's work; past this many, the
// oldest ask is dropped.
const ASKS_MAX: usize = 16;
// Only one transport so far: SSH to the gateway's own port.
const TRANSPORT: &str = "2022";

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

    /// Says the machine is going and waits briefly for the gateway to say it
    /// heard, so the close that follows reads as announced.
    async fn farewell(&mut self, why: Why) {
        let message = match why {
            Why::Sleeping => FromHelper::Sleeping {
                cause: SLEEP_CAUSE.into(),
            },
            Why::Stopping(cause) => FromHelper::Stopping { cause },
            Why::Woke => return,
        };
        let word = why.word();
        let heard = tokio::time::timeout(ACK_WAIT, async {
            if let Err(e) = self.send(&message).await {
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

/// Talks over `channel` (or, with none, only watches the machine's power)
/// until the gateway removes the machine, or the machine sleeps, stops or
/// wakes again after wake `woke`, the one the login was made in. A channel
/// the gateway closes leaves the tunnel up, watched as with none.
pub async fn converse<L: Standing>(
    channel: Option<Channel<client::Msg>>,
    context: &Context,
    power: &PowerHub,
    target: &Target,
    woke: u64,
    mut link: watch::Receiver<L>,
) -> Parted {
    let mut power = power.power.subscribe();
    let at_start = *power.borrow_and_update();
    let mut talk = channel.map(Talk::new);
    if let Some(why) = at_start.closes(woke) {
        if let Some(talk) = talk.as_mut() {
            talk.farewell(why).await;
        }
        return Parted::Closed(why);
    }
    let state = |link: &L| FromHelper::State {
        attempts: link.attempts(),
        last_error: link.last_error().map(String::from),
        transport: TRANSPORT.into(),
    };
    let mut said = None;
    if let Some(open) = talk.as_mut() {
        let hello = context.hello(at_start);
        let greeted = async {
            open.send(&hello).await?;
            let now = state(&link.borrow_and_update());
            open.send(&now).await?;
            anyhow::Ok(now)
        };
        match greeted.await {
            Ok(now) => said = Some(now),
            Err(e) => hang_up(&mut talk, format_args!("on hello: {e:#}")),
        }
    }
    // Diagnostics are gathered beside the conversation and sent from it, and
    // dropped with it.
    let mut collecting = JoinSet::new();
    let mut asks: Vec<(String, bool)> = Vec::new();
    loop {
        tokio::select! {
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
                        if collecting.is_empty() {
                            let target = target.clone();
                            let api = context.api();
                            collecting.spawn(async move {
                                doctor::run(Some(&target), api.as_deref(), Serving::Here).await
                            });
                        }
                        if asks.len() == ASKS_MAX {
                            let (dropped, _) = asks.remove(0);
                            warn!(id = dropped, "Too many asks for diagnostics at once; dropped the oldest");
                        }
                        asks.push((id, logs));
                    }
                    Ok(FromGateway::Settings(patch)) => context.hear(patch),
                    Ok(FromGateway::Ack { .. } | FromGateway::Other) => {}
                    Err(_) => warn!("The gateway sent an unreadable control line"),
                }
            }
            Some(ran) = collecting.join_next() => {
                let asked = std::mem::take(&mut asks);
                let Ok(checks) = ran else {
                    warn!("The diagnostics failed to run");
                    continue;
                };
                let logs = asked.iter().any(|(_, logs)| *logs);
                let log_tail = if logs { log_tail().await } else { Vec::new() };
                for (id, logs) in asked {
                    let Some(open) = talk.as_mut() else { break };
                    let diagnostics = FromHelper::Diagnostics {
                        id,
                        checks: checks.clone(),
                        log_tail: logs.then(|| log_tail.clone()),
                    };
                    if let Err(e) = open.send(&diagnostics).await {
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
            changed = power.changed() => {
                if changed.is_err() {
                    // Nobody left to say the machine sleeps; keep the tunnel.
                    std::future::pending::<()>().await;
                }
                let now = *power.borrow_and_update();
                if let Some(why) = now.closes(woke) {
                    if let Some(open) = talk.as_mut() {
                        open.farewell(why).await;
                    }
                    return Parted::Closed(why);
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

/// The log's last lines, for an ask that wants them; none when the log goes
/// to a terminal.
async fn log_tail() -> Vec<String> {
    let Some(path) = log::path() else {
        return Vec::new();
    };
    lines::tail(path).await.unwrap_or_else(|e| {
        warn!("Could not read the log for diagnostics: {e:#}");
        Vec::new()
    })
}
