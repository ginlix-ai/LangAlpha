//! A gateway on loopback for the tests: it takes the tunnel's login with the
//! tunnel's key, grants the forward and the control channel as the real one
//! does, answers what a login runs, and says what it saw.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use russh::keys::{Algorithm, PrivateKey, PublicKey};
use russh::server::{self, Auth, Msg, Session};
use russh::{Channel, ChannelId, MethodKind, MethodSet};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

use crate::control::SUBSYSTEM;
use crate::folder::{Paired, Target};

pub const TUNNEL: &str = "7c9e6679-7425-40de-944b-e07fc1f90ae7";

/// What the gateway saw.
#[derive(Debug)]
pub enum Seen {
    Login,
    /// A control channel opened, with a way to write to the helper.
    Control(mpsc::UnboundedSender<String>),
    Line(serde_json::Value),
    Ran(String),
}

pub struct FakeGateway {
    /// The key it shows.
    pub host_key: PrivateKey,
    /// The key the tunnel logs in with.
    pub tunnel_key: PublicKey,
    pub refuses_control: bool,
    /// Never answers the control channel's request, as a gateway gone
    /// unresponsive would not.
    pub stalls_control: bool,
    /// Ends the login when asked for the control channel, as a gateway that
    /// restarts while the channel opens would.
    pub ends_on_control: bool,
    /// The exit status of what a login runs.
    pub answer: u32,
    /// What it negotiates.
    pub preferred: russh::Preferred,
}

/// A gateway listening, and what it saw.
pub struct Listening {
    pub port: u16,
    pub host_key: PublicKey,
    pub seen: mpsc::UnboundedReceiver<Seen>,
    /// One for each control channel the helper ended.
    pub closed: mpsc::UnboundedReceiver<()>,
}

impl FakeGateway {
    pub fn new(tunnel_key: PublicKey) -> Self {
        Self {
            host_key: PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).unwrap(),
            tunnel_key,
            refuses_control: false,
            stalls_control: false,
            ends_on_control: false,
            answer: 0,
            preferred: russh::Preferred::default(),
        }
    }

    pub async fn listen(self) -> Result<Listening> {
        let host_key = self.host_key.public_key().clone();
        let config = Arc::new(server::Config {
            methods: MethodSet::from(&[MethodKind::PublicKey][..]),
            keys: vec![self.host_key],
            preferred: self.preferred,
            ..Default::default()
        });
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let (seen, events) = mpsc::unbounded_channel();
        let (closed, closes) = mpsc::unbounded_channel();
        let (tunnel_key, refuses_control, stalls_control, ends_on_control, answer) = (
            self.tunnel_key,
            self.refuses_control,
            self.stalls_control,
            self.ends_on_control,
            self.answer,
        );
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let handler = Handler {
                    tunnel_key: tunnel_key.clone(),
                    refuses_control,
                    stalls_control,
                    ends_on_control,
                    answer,
                    seen: seen.clone(),
                    closed: closed.clone(),
                    sessions: HashMap::new(),
                };
                let config = config.clone();
                tokio::spawn(async move {
                    if let Ok(session) = server::run_stream(config, stream, handler).await {
                        let _ = session.await;
                    }
                });
            }
        });
        Ok(Listening {
            port,
            host_key,
            seen: events,
            closed: closes,
        })
    }
}

impl Listening {
    /// The tunnel's record, pinning this gateway.
    pub fn paired(&self) -> Result<Paired> {
        let pin = format!("[127.0.0.1]:0 {}", self.host_key.to_openssh()?);
        let authorized = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
        Paired::new(
            &format!(
                "tunnel_id={TUNNEL}\ngateway_host=127.0.0.1\ngateway_port={}\nknown_hosts={pin}",
                self.port
            ),
            authorized.public_key().to_openssh()?,
        )
    }

    /// Doctor's target, pinning `pin`.
    pub fn target(&self, pin: PublicKey) -> Target {
        Target {
            host: "127.0.0.1".into(),
            port: self.port,
            websocket: crate::folder::WebSocket::Disabled,
            pin,
        }
    }

    pub async fn next(&mut self) -> Seen {
        tokio::time::timeout(Duration::from_secs(10), self.seen.recv())
            .await
            .expect("the gateway saw nothing more")
            .expect("the gateway stopped")
    }

    /// The next line the helper said, which is of type `kind`.
    pub async fn line(&mut self, kind: &str) -> serde_json::Value {
        match self.next().await {
            Seen::Line(line) if line["type"] == kind => line,
            other => panic!("wanted {kind}, the gateway saw {other:?}"),
        }
    }

    /// A login and its control channel, and a way to write to the helper.
    pub async fn login(&mut self) -> mpsc::UnboundedSender<String> {
        assert!(matches!(self.next().await, Seen::Login));
        match self.next().await {
            Seen::Control(to_helper) => to_helper,
            other => panic!("wanted a control channel, the gateway saw {other:?}"),
        }
    }
}

struct Handler {
    tunnel_key: PublicKey,
    refuses_control: bool,
    stalls_control: bool,
    ends_on_control: bool,
    answer: u32,
    seen: mpsc::UnboundedSender<Seen>,
    closed: mpsc::UnboundedSender<()>,
    sessions: HashMap<ChannelId, Channel<Msg>>,
}

impl server::Handler for Handler {
    type Error = anyhow::Error;

    async fn auth_publickey_offered(&mut self, user: &str, key: &PublicKey) -> Result<Auth> {
        Ok(
            if user == TUNNEL && key.key_data() == self.tunnel_key.key_data() {
                Auth::Accept
            } else {
                Auth::reject()
            },
        )
    }

    async fn auth_publickey(&mut self, user: &str, key: &PublicKey) -> Result<Auth> {
        let auth = self.auth_publickey_offered(user, key).await?;
        if matches!(auth, Auth::Accept) {
            self.seen.send(Seen::Login)?;
        }
        Ok(auth)
    }

    async fn tcpip_forward(&mut self, _: &str, _: &mut u32, _: &mut Session) -> Result<bool> {
        Ok(true)
    }

    async fn channel_open_session(
        &mut self,
        channel: Channel<Msg>,
        reply: server::ChannelOpenHandle,
        _: &mut Session,
    ) -> Result<()> {
        reply.accept().await;
        self.sessions.insert(channel.id(), channel);
        Ok(())
    }

    async fn exec_request(
        &mut self,
        id: ChannelId,
        command: &[u8],
        session: &mut Session,
    ) -> Result<()> {
        self.seen
            .send(Seen::Ran(String::from_utf8_lossy(command).into()))?;
        session.channel_success(id)?;
        session.exit_status_request(id, self.answer)?;
        session.close(id)?;
        Ok(())
    }

    async fn subsystem_request(
        &mut self,
        id: ChannelId,
        name: &str,
        session: &mut Session,
    ) -> Result<()> {
        if self.stalls_control {
            return Ok(());
        }
        if self.ends_on_control {
            session.disconnect(russh::Disconnect::ByApplication, "restarting", "")?;
            return Ok(());
        }
        let channel = self.sessions.remove(&id);
        let Some(channel) = channel.filter(|_| !self.refuses_control && name == SUBSYSTEM) else {
            session.channel_failure(id)?;
            return Ok(());
        };
        session.channel_success(id)?;
        let (read, mut write) = tokio::io::split(channel.into_stream());
        let (to_helper, mut lines_out) = mpsc::unbounded_channel::<String>();
        self.seen.send(Seen::Control(to_helper))?;
        tokio::spawn(async move {
            while let Some(line) = lines_out.recv().await {
                let sent = write.write_all(format!("{line}\n").as_bytes()).await;
                if sent.is_err() || write.flush().await.is_err() {
                    return;
                }
            }
        });
        let (seen, closed) = (self.seen.clone(), self.closed.clone());
        tokio::spawn(async move {
            let mut lines = BufReader::new(read).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let _ = seen.send(Seen::Line(serde_json::from_str(&line).unwrap()));
            }
            let _ = closed.send(());
        });
        Ok(())
    }
}
