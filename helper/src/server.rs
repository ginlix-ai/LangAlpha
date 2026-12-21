//! The SSH server at the far end of the tunnel's forward. It offers what the
//! backend uses of a machine's sshd, including command execution, SFTP,
//! Linux inventory and loopback connections for previews. It refuses
//! the rest: shells, ptys, env, agent and X11 forwarding, any other forward.

use std::borrow::Cow;
use std::collections::HashMap;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use russh::keys::{Algorithm, EcdsaCurve, HashAlg, PrivateKey, PublicKey};
use russh::server::{self, Auth, Msg, Session};
use russh::{
    Channel, ChannelId, ChannelOpenFailure, MethodKind, MethodSet, Preferred, SshId, cipher,
    compression, kex,
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tracing::{info, warn};

use crate::account::Account;
use crate::desktop;
use crate::login_env::LoginEnv;
use crate::process::{self, Start};
use crate::update::Busy;

// Where each system keeps the SFTP server its sshd runs.
const SFTP_SERVERS: &[&str] = &[
    "/usr/libexec/sftp-server",
    "/usr/lib/openssh/sftp-server",
    "/usr/libexec/openssh/sftp-server",
    "/usr/lib/ssh/sftp-server",
];

/// This machine's SFTP server, the one its sshd would run, if it has one.
pub fn sftp_server() -> Option<PathBuf> {
    // Only release bundles include this sibling. Keep hand-built helpers
    // and the Mac app on the system's OpenSSH installation.
    #[cfg(target_os = "linux")]
    if std::env::var_os("LANGALPHA_BUNDLED_SFTP").as_deref() == Some(std::ffi::OsStr::new("1"))
        && let Ok(exe) = std::env::current_exe()
        && exe
            .file_name()
            .is_some_and(|name| name == "langalpha-helper")
        && let Some(dir) = exe.parent()
        && dir.join("langalpha-sftp-server").is_file()
    {
        return Some(dir.join("langalpha-sftp-server"));
    }
    SFTP_SERVERS.iter().map(PathBuf::from).find(|p| p.is_file())
}

// What the backend reads at its probe to know the helper, not an sshd,
// answers for the machine.
const SERVER_ID: &str = concat!("SSH-2.0-LangAlphaHelper_", env!("CARGO_PKG_VERSION"));

// russh's key and signature algorithms less `ssh-rsa`, whose signatures are
// SHA-1. RSA keys still sign, with SHA-2.
const KEY_ALGORITHMS: &[Algorithm] = &[
    Algorithm::Ed25519,
    Algorithm::Ecdsa {
        curve: EcdsaCurve::NistP256,
    },
    Algorithm::Ecdsa {
        curve: EcdsaCurve::NistP384,
    },
    Algorithm::Ecdsa {
        curve: EcdsaCurve::NistP521,
    },
    Algorithm::Rsa {
        hash: Some(HashAlg::Sha512),
    },
    Algorithm::Rsa {
        hash: Some(HashAlg::Sha256),
    },
];

// russh's key exchanges less finite-field Diffie-Hellman, which no peer of
// the helper's needs: the post-quantum hybrid, then P-384 and X25519 for a
// backend or gateway too old for it. The extension flags keep ext-info and
// strict key exchange on.
const KEX_ALGORITHMS: &[kex::Name] = &[
    kex::MLKEM768X25519_SHA256,
    kex::ECDH_SHA2_NISTP384,
    kex::CURVE25519,
    kex::CURVE25519_PRE_RFC_8731,
    kex::EXTENSION_SUPPORT_AS_CLIENT,
    kex::EXTENSION_SUPPORT_AS_SERVER,
    kex::EXTENSION_OPENSSH_STRICT_KEX_AS_CLIENT,
    kex::EXTENSION_OPENSSH_STRICT_KEX_AS_SERVER,
];

// russh's ciphers less AES-128 and AES-192.
const CIPHERS: &[cipher::Name] = &[
    cipher::CHACHA20_POLY1305,
    cipher::AES_256_GCM,
    cipher::AES_256_CTR,
];

/// What every SSH connection of the helper's negotiates, the backend's logins
/// and the tunnel to the gateway alike: russh's own preferences, which lead
/// with the post-quantum hybrid key exchange (`mlkem768x25519-sha256`) and
/// keep SHA-1 out of key exchange and MACs, less what they still allow that
/// nothing here needs: SHA-1 signatures, compression, finite-field groups of
/// 2048 bits and AES under 256 bits.
pub fn preferred() -> Preferred {
    Preferred {
        kex: Cow::Borrowed(KEX_ALGORITHMS),
        key: Cow::Borrowed(KEY_ALGORITHMS),
        cipher: Cow::Borrowed(CIPHERS),
        compression: Cow::Borrowed(&[compression::NONE]),
        ..Preferred::default()
    }
}

pub struct Machine {
    pub account: Account,
    pub sftp_server: Option<PathBuf>,
    pub login_env: LoginEnv,
    /// Where the desktop app around this helper keeps its browser, which every
    /// command is told; none until [`Machine::for_folder`].
    pub desktop_vars: desktop::Vars,
    config: Arc<server::Config>,
    /// The deployment's key, the one login it lets in.
    authorized: PublicKey,
    pub busy: Busy,
}

impl Machine {
    /// Prove this reply came from the same host that serves SSH, even
    /// when another login holds the tunnel credentials.
    #[cfg(target_os = "linux")]
    pub fn sign_inventory(&self, id: &str, report: &str) -> anyhow::Result<String> {
        crate::report::sign(
            &self.config.keys[0],
            "langalpha-inventory-v1",
            id,
            report.as_bytes(),
        )
    }

    pub fn new(account: Account, host_key: PrivateKey, authorized: PublicKey, busy: Busy) -> Self {
        let sftp_server = sftp_server();
        if sftp_server.is_none() {
            warn!("No sftp-server on this machine; file transfer will be refused");
        }
        let config = server::Config {
            server_id: SshId::Standard(Cow::Borrowed(SERVER_ID)),
            methods: MethodSet::from(&[MethodKind::PublicKey][..]),
            keys: vec![host_key],
            // The backend's one key either matches or does not; nothing is
            // gained by making it wait on a refusal.
            auth_rejection_time: Duration::from_millis(200),
            auth_rejection_time_initial: Some(Duration::ZERO),
            max_auth_attempts: 3,
            preferred: preferred(),
            ..Default::default()
        };
        info!(account = %account.name, "Serving logins for this account");
        Self {
            login_env: LoginEnv::new(account.clone()),
            desktop_vars: Vec::new(),
            account,
            sftp_server,
            config: Arc::new(config),
            authorized,
            busy,
        }
    }

    /// This machine as served for the folder `dir`, through which its
    /// commands find the desktop app's browser.
    pub fn for_folder(mut self, dir: &Path) -> Self {
        self.desktop_vars = desktop::vars(dir);
        self
    }

    /// Serves one SSH connection arriving through the tunnel, the gateway's
    /// dial having come from `port`.
    pub async fn serve<S>(self: Arc<Self>, stream: S, port: u32) -> Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let config = self.config.clone();
        let login = Login {
            machine: self,
            port,
            channels: HashMap::new(),
        };
        match server::run_stream(config, stream, login).await?.await {
            // The backend went away without a goodbye, as every login does
            // when the gateway drops its side of the dial.
            Err(e) if ended_quietly(&e) => Ok(()),
            other => other,
        }
    }

    fn admits(&self, user: &str, key: &PublicKey) -> bool {
        user == self.account.name && key.key_data() == self.authorized.key_data()
    }
}

struct Login {
    machine: Arc<Machine>,
    port: u32,
    // Session channels open and not yet running anything.
    channels: HashMap<ChannelId, Channel<Msg>>,
}

impl Login {
    /// Runs what a session channel asked for. Once: as with sshd, a channel
    /// runs one command, and asking again is refused.
    fn run(&mut self, id: ChannelId, start: Start, session: &mut Session) -> Result<()> {
        let Some(channel) = self.channels.remove(&id) else {
            session.channel_failure(id)?;
            return Ok(());
        };
        session.channel_success(id)?;
        // A command holds off updates for its lifetime. SFTP counts requests in the pipe.
        let busy = matches!(start, Start::Shell(_)).then(|| self.machine.busy.hold());
        let run = process::run(
            channel,
            session.handle(),
            self.machine.clone(),
            self.port,
            start,
        );
        tokio::spawn(async move {
            let _busy = busy;
            run.await
        });
        Ok(())
    }
}

fn refused() -> Auth {
    Auth::Reject {
        proceed_with_methods: None,
        partial_success: false,
    }
}

impl server::Handler for Login {
    type Error = anyhow::Error;

    async fn auth_publickey_offered(&mut self, user: &str, key: &PublicKey) -> Result<Auth> {
        Ok(if self.machine.admits(user, key) {
            Auth::Accept
        } else {
            refused()
        })
    }

    async fn auth_publickey(&mut self, user: &str, key: &PublicKey) -> Result<Auth> {
        Ok(if self.machine.admits(user, key) {
            Auth::Accept
        } else {
            refused()
        })
    }

    async fn channel_open_session(
        &mut self,
        channel: Channel<Msg>,
        reply: server::ChannelOpenHandle,
        _: &mut Session,
    ) -> Result<()> {
        reply.accept().await;
        self.channels.insert(channel.id(), channel);
        Ok(())
    }

    async fn channel_close(&mut self, id: ChannelId, _: &mut Session) -> Result<()> {
        self.channels.remove(&id);
        Ok(())
    }

    async fn channel_open_direct_tcpip(
        &mut self,
        channel: Channel<Msg>,
        host: &str,
        port: u32,
        _: &str,
        _: u32,
        reply: server::ChannelOpenHandle,
        _: &mut Session,
    ) -> Result<()> {
        let Some(address) = loopback(host, port) else {
            return Ok(()); // dropping the reply refuses the channel
        };
        let busy = self.machine.busy.hold();
        tokio::spawn(async move {
            let _busy = busy;
            match TcpStream::connect(address).await {
                Ok(mut tcp) => {
                    reply.accept().await;
                    let mut stream = channel.into_stream();
                    let _ = tokio::io::copy_bidirectional(&mut stream, &mut tcp).await;
                }
                Err(_) => reply.reject(ChannelOpenFailure::ConnectFailed).await,
            }
        });
        Ok(())
    }

    async fn exec_request(
        &mut self,
        id: ChannelId,
        command: &[u8],
        session: &mut Session,
    ) -> Result<()> {
        self.run(id, Start::Shell(command.to_vec()), session)
    }

    async fn subsystem_request(
        &mut self,
        id: ChannelId,
        name: &str,
        session: &mut Session,
    ) -> Result<()> {
        #[cfg(target_os = "linux")]
        let prepare = matches!(name, "langalpha-prepare-v1" | "langalpha-prepare-v2");
        #[cfg(target_os = "linux")]
        if name == "langalpha-inventory-v1" || (prepare && crate::prepare::available()) {
            let Some(channel) = self.channels.remove(&id) else {
                session.channel_failure(id)?;
                return Ok(());
            };
            session.channel_success(id)?;
            let busy = self.machine.busy.hold();
            let home = self.machine.account.home.clone();
            let private_links = name == "langalpha-prepare-v2";
            tokio::spawn(async move {
                let (rx, tx) = channel.split();
                let result = if prepare {
                    crate::prepare::run(rx, &home, private_links).await
                } else {
                    drop(rx);
                    crate::inventory::report().await.map(|report| (0, report))
                };
                drop(busy);
                let (status, reply) = result.unwrap_or_else(|_| (1, String::new()));
                if !reply.is_empty() {
                    let _ = tx.data(reply.as_bytes()).await;
                }
                let _ = tx.exit_status(status).await;
                let _ = tx.eof().await;
                let _ = tx.close().await;
            });
            return Ok(());
        }
        match self.machine.sftp_server.clone() {
            Some(server) if name == "sftp" => self.run(id, Start::Sftp(server), session),
            _ => {
                session.channel_failure(id)?;
                Ok(())
            }
        }
    }

    async fn shell_request(&mut self, id: ChannelId, session: &mut Session) -> Result<()> {
        session.channel_failure(id)?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn pty_request(
        &mut self,
        id: ChannelId,
        _: &str,
        _: u32,
        _: u32,
        _: u32,
        _: u32,
        _: &[(russh::Pty, u32)],
        session: &mut Session,
    ) -> Result<()> {
        session.channel_failure(id)?;
        Ok(())
    }

    async fn env_request(
        &mut self,
        id: ChannelId,
        _: &str,
        _: &str,
        session: &mut Session,
    ) -> Result<()> {
        session.channel_failure(id)?;
        Ok(())
    }

    async fn x11_request(
        &mut self,
        id: ChannelId,
        _: bool,
        _: &str,
        _: &str,
        _: u32,
        session: &mut Session,
    ) -> Result<()> {
        session.channel_failure(id)?;
        Ok(())
    }
}

fn loopback(host: &str, port: u32) -> Option<SocketAddr> {
    let port = u16::try_from(port).ok()?;
    match host {
        "127.0.0.1" | "localhost" => Some((Ipv4Addr::LOCALHOST, port).into()),
        "::1" => Some((Ipv6Addr::LOCALHOST, port).into()),
        _ => None,
    }
}

fn ended_quietly(e: &anyhow::Error) -> bool {
    match e.downcast_ref::<russh::Error>() {
        Some(russh::Error::IO(io)) => io.kind() == std::io::ErrorKind::UnexpectedEof,
        Some(russh::Error::Disconnect | russh::Error::HUP) => true,
        _ => false,
    }
}
