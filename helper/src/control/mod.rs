//! The control channel. Once the tunnel's forward is up, the helper opens one
//! session on the same login and runs the gateway's `langalpha-control`
//! subsystem; both sides then write one JSON object per line. The helper says
//! who it is and how it stands (`hello`, `state`) and announces going away
//! (`sleeping`, `stopping`); the gateway may `collect` diagnostics, tell
//! `settings`, or say the machine was `removed`. The messages are fixed by
//! example in `contract/control-from-helper` and
//! `contract/control-from-gateway`.

mod context;
mod converse;
mod diagnostics;
mod lines;
mod settings;
mod wire;

use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use russh::client::{self, Handle};
use russh::{Channel, ChannelMsg};

pub use context::Context;
pub use converse::{Parted, Route, Standing, converse};
pub use settings::Settings;
pub use wire::SettingsPatch;

pub const SUBSYSTEM: &str = "langalpha-control";
// A line longer than this from the gateway ends the channel, and the helper
// keeps its own under it.
pub(crate) const LINE_MAX: usize = 64 * 1024;
// How long the gateway may take to grant the subsystem.
const OPEN_WAIT: Duration = Duration::from_secs(10);

/// Opens the control channel on a login whose forward is up. An error means
/// the gateway does not offer it, as one from before the channel refuses the
/// session, and the tunnel goes on without it.
pub async fn open<H: client::Handler>(handle: &Handle<H>) -> Result<Channel<client::Msg>> {
    let opened = async {
        let mut channel = handle
            .channel_open_session()
            .await
            .context("the gateway refused a session")?;
        channel.request_subsystem(true, SUBSYSTEM).await?;
        loop {
            match channel.wait().await {
                Some(ChannelMsg::Success) => return Ok(channel),
                Some(ChannelMsg::Failure) => bail!("the gateway refused {SUBSYSTEM}"),
                None => bail!("the gateway closed the session"),
                _ => {}
            }
        }
    };
    tokio::time::timeout(OPEN_WAIT, opened)
        .await
        .context("no answer to the control channel")?
}
