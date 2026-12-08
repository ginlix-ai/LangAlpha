//! A gateway on loopback for the tests: it shows its host key, takes the
//! tunnel's login with the tunnel's key, answers what a login runs, and says
//! what it saw.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use russh::keys::{Algorithm, PrivateKey, PublicKey};
use russh::server::{self, Auth, Msg, Session};
use russh::{Channel, ChannelId, MethodKind, MethodSet};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

use crate::doctor::Target;
use crate::folder::Paired;

pub const TUNNEL: &str = "7c9e6679-7425-40de-944b-e07fc1f90ae7";

/// What the gateway saw.
#[derive(Debug)]
pub enum Seen {
    Login,
    Ran(String),
}

pub struct FakeGateway {
    /// The key it shows.
    pub host_key: PrivateKey,
    /// The key the tunnel logs in with.
    pub tunnel_key: PublicKey,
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
}

impl FakeGateway {
    pub fn new(tunnel_key: PublicKey) -> Self {
        Self {
            host_key: PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).unwrap(),
            tunnel_key,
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
        let (tunnel_key, answer) = (self.tunnel_key, self.answer);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let handler = Handler {
                    tunnel_key: tunnel_key.clone(),
                    answer,
                    seen: seen.clone(),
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
            pin,
            api: None,
        }
    }

    pub async fn next(&mut self) -> Seen {
        tokio::time::timeout(Duration::from_secs(10), self.seen.recv())
            .await
            .expect("the gateway saw nothing more")
            .expect("the gateway stopped")
    }
}

struct Handler {
    tunnel_key: PublicKey,
    answer: u32,
    seen: mpsc::UnboundedSender<Seen>,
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

    async fn channel_open_session(
        &mut self,
        _: Channel<Msg>,
        reply: server::ChannelOpenHandle,
        _: &mut Session,
    ) -> Result<()> {
        reply.accept().await;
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
}
