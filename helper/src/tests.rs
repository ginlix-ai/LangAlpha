//! The contract the backend's SSH provider holds a machine to, checked against
//! the helper's server over an in-memory stream: nothing listens and nothing
//! outside the test process can reach it.

use std::fs;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use russh::client::{self, Handle};
use russh::keys::{Algorithm, PrivateKey, PrivateKeyWithHashAlg, PublicKeyOrCertificate};
use russh::{ChannelMsg, Sig};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::account::Account;
use crate::keys;
use crate::server::Machine;
use crate::update::{self, Busy};

// The runner the backend execs: the script arrives on stdin.
const RUNNER: &str = r#"exec bash --noprofile --norc -c 's=$(cat); exec </dev/null; eval "$s"'"#;

struct Trusting;

impl client::Handler for Trusting {
    type Error = anyhow::Error;

    async fn check_server_key(&mut self, _: &PublicKeyOrCertificate) -> Result<bool> {
        Ok(true)
    }
}

struct Rig {
    dir: TempDir,
    machine: Arc<Machine>,
    key: Arc<PrivateKey>,
    busy: Busy,
}

impl Rig {
    /// A machine paired now: its host key and the deployment's key are of the
    /// type both make new ones in.
    fn new() -> Result<Self> {
        Self::with_keys(crate::folder::KEY_ALGORITHM)
    }

    /// A machine whose host key, and the deployment's key, are `algorithm`.
    fn with_keys(algorithm: Algorithm) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let key = PrivateKey::random(&mut rand::rng(), algorithm.clone())?;
        // The deployment's line, as pairing records it.
        let line = format!(
            "no-agent-forwarding,no-X11-forwarding {}",
            key.public_key().to_openssh()?
        );
        let host_key = PrivateKey::random(&mut rand::rng(), algorithm)?;
        let authorized = keys::key_in_line(&line).context("the line holds no key")?;
        let busy = Busy::default();
        let machine = Machine::new(Account::current()?, host_key, authorized, busy.clone());
        Ok(Self {
            dir,
            machine: Arc::new(machine),
            key: Arc::new(key),
            busy,
        })
    }

    /// Whether nothing on the machine holds off a restart within a while.
    async fn idle(&self) -> bool {
        update::idle(
            &self.busy,
            Duration::from_millis(10),
            Duration::from_secs(10),
        )
        .await
    }

    async fn connect(&self) -> Result<Handle<Trusting>> {
        let (near, far) = tokio::io::duplex(1 << 16);
        tokio::spawn(self.machine.clone().serve(far, 50022));
        client::connect_stream(Arc::new(client::Config::default()), near, Trusting).await
    }

    async fn login_as(
        &self,
        user: &str,
        key: &Arc<PrivateKey>,
    ) -> Result<(Handle<Trusting>, bool)> {
        let mut handle = self.connect().await?;
        let admitted = handle
            .authenticate_publickey(user, PrivateKeyWithHashAlg::new(key.clone(), None))
            .await?
            .success();
        Ok((handle, admitted))
    }

    async fn login(&self) -> Result<Handle<Trusting>> {
        let (handle, admitted) = self.login_as(&self.machine.account.name, &self.key).await?;
        assert!(admitted, "the authorized key was refused");
        Ok(handle)
    }
}

#[derive(Default)]
struct Ran {
    stdout: String,
    stderr: String,
    status: Option<u32>,
    signal: Option<Sig>,
}

async fn exec(handle: &Handle<Trusting>, command: &str, input: &str) -> Result<Ran> {
    let mut channel = handle.channel_open_session().await?;
    channel.exec(true, command).await?;
    channel.data(input.as_bytes()).await?;
    channel.eof().await?;
    let mut ran = Ran::default();
    while let Some(msg) = channel.wait().await {
        match msg {
            ChannelMsg::Data { data } => ran.stdout.push_str(&String::from_utf8_lossy(&data)),
            ChannelMsg::ExtendedData { data, ext: 1 } => {
                ran.stderr.push_str(&String::from_utf8_lossy(&data))
            }
            ChannelMsg::ExitStatus { exit_status } => ran.status = Some(exit_status),
            ChannelMsg::ExitSignal { signal_name, .. } => ran.signal = Some(signal_name),
            ChannelMsg::Close => break,
            _ => {}
        }
    }
    Ok(ran)
}

#[tokio::test]
async fn runs_the_backends_script_runner() -> Result<()> {
    let rig = Rig::new()?;
    let handle = rig.login().await?;
    let ran = exec(&handle, RUNNER, "echo out; echo err >&2; exit 3\n").await?;
    assert_eq!(ran.stdout, "out\n");
    assert_eq!(ran.stderr, "err\n");
    assert_eq!(ran.status, Some(3));
    Ok(())
}

#[tokio::test]
async fn keys_made_before_p384_still_log_in() -> Result<()> {
    // A folder paired with an Ed25519 host key, for a deployment whose key is
    // Ed25519: nothing makes either again.
    let rig = Rig::with_keys(Algorithm::Ed25519)?;
    let handle = rig.login().await?;
    let ran = exec(&handle, RUNNER, "echo ok\n").await?;
    assert_eq!(ran.stdout, "ok\n");
    Ok(())
}

#[tokio::test]
async fn new_keys_are_p384() -> Result<()> {
    let rig = Rig::new()?;
    assert_eq!(rig.key.algorithm().as_str(), "ecdsa-sha2-nistp384");
    let handle = rig.login().await?;
    let ran = exec(&handle, RUNNER, "echo ok\n").await?;
    assert_eq!(ran.stdout, "ok\n");
    Ok(())
}

#[tokio::test]
async fn starts_from_a_clean_environment_in_home() -> Result<()> {
    let rig = Rig::new()?;
    let handle = rig.login().await?;
    // cargo sets CARGO_MANIFEST_DIR for this process; a login must not see it.
    let script = r#"printf '%s\n' "$USER" "$HOME" "$SSH_CONNECTION" "$(pwd -P)" "${CARGO_MANIFEST_DIR-unset}" "$SHELL" "$PATH""#;
    let ran = exec(&handle, RUNNER, script).await?;
    let account = &rig.machine.account;
    let home = fs::canonicalize(&account.home)?;
    // What this machine's shell files put first, then a login's own list,
    // with nothing a shell file run for the command itself added.
    let vars = rig.machine.login_env.vars().await;
    let path = crate::login_env::path(&vars, &crate::process::login_path());
    let expected = [
        account.name.clone(),
        account.home.display().to_string(),
        "127.0.0.1 50022 127.0.0.1 22".into(),
        home.display().to_string(),
        "unset".into(),
        account.shell.display().to_string(),
        path.to_string_lossy().into_owned(),
    ];
    assert_eq!(ran.stdout.lines().collect::<Vec<_>>(), expected);
    assert_eq!(ran.status, Some(0));
    Ok(())
}

#[tokio::test]
async fn reports_a_death_by_signal() -> Result<()> {
    let rig = Rig::new()?;
    let handle = rig.login().await?;
    let ran = exec(&handle, "kill -TERM $$", "").await?;
    assert!(matches!(ran.signal, Some(Sig::TERM)), "no TERM reported");
    assert_eq!(ran.status, None);
    Ok(())
}

#[tokio::test]
async fn passes_a_signal_to_the_command() -> Result<()> {
    let rig = Rig::new()?;
    let handle = rig.login().await?;
    // One russh has a variant for, and one it sends by name.
    for (signal, name) in [(Sig::TERM, "TERM"), (Sig::Custom("USR2".into()), "USR2")] {
        let mut channel = handle.channel_open_session().await?;
        let script =
            format!("trap 'echo {name}; exit 0' {name}; echo ready; while :; do sleep 0.1; done");
        channel.exec(true, script).await?;
        let (mut out, mut status, mut sent) = (String::new(), None, false);
        let ran = tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(msg) = channel.wait().await {
                match msg {
                    ChannelMsg::Data { data } => {
                        out.push_str(&String::from_utf8_lossy(&data));
                        if !sent && out.contains("ready\n") {
                            channel.signal(signal.clone()).await?;
                            sent = true;
                        }
                    }
                    ChannelMsg::ExitStatus { exit_status } => status = Some(exit_status),
                    ChannelMsg::Close => break,
                    _ => {}
                }
            }
            anyhow::Ok(())
        });
        ran.await.context(name)??;
        assert_eq!(out, format!("ready\n{name}\n"));
        assert_eq!(status, Some(0), "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn leaves_a_command_running_when_its_channel_closes() -> Result<()> {
    let rig = Rig::new()?;
    let handle = rig.login().await?;
    let marker = rig.dir.path().join("finished");
    let channel = handle.channel_open_session().await?;
    let command = format!("sleep 1; echo done > '{}'", marker.display());
    channel.exec(true, command).await?;
    channel.close().await?;
    drop(handle);
    // The first command waits on reading the shell files, which takes a
    // runner's own a while.
    let finished = tokio::time::timeout(Duration::from_secs(10), async {
        while fs::read_to_string(&marker).ok().as_deref() != Some("done\n") {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    finished.await.context("the command did not finish")?;
    Ok(())
}

#[tokio::test]
async fn serves_sftp_with_the_systems_server() -> Result<()> {
    let rig = Rig::new()?;
    if rig.machine.sftp_server.is_none() {
        eprintln!("no sftp-server here; skipped");
        return Ok(());
    }
    let handle = rig.login().await?;
    let mut channel = handle.channel_open_session().await?;
    channel.request_subsystem(true, "sftp").await?;
    // SSH_FXP_INIT at version 3, which sftp-server answers with its version.
    channel.data(&[0u8, 0, 0, 5, 1, 0, 0, 0, 3][..]).await?;
    let mut reply = Vec::new();
    while reply.len() < 5 {
        match channel.wait().await {
            Some(ChannelMsg::Success) => {}
            Some(ChannelMsg::Data { data }) => reply.extend_from_slice(&data),
            other => panic!("expected the server's version, got {other:?}"),
        }
    }
    const SSH_FXP_VERSION: u8 = 2;
    assert_eq!(reply[4], SSH_FXP_VERSION);
    Ok(())
}

#[tokio::test]
async fn refuses_what_the_backend_never_asks_for() -> Result<()> {
    let rig = Rig::new()?;
    let handle = rig.login().await?;
    let refused = |msg: Option<ChannelMsg>| matches!(msg, Some(ChannelMsg::Failure));

    let mut channel = handle.channel_open_session().await?;
    channel
        .request_pty(true, "xterm", 80, 24, 0, 0, &[])
        .await?;
    assert!(refused(channel.wait().await), "pty");
    channel.set_env(true, "LC_ALL", "C").await?;
    assert!(refused(channel.wait().await), "env");
    channel.request_shell(true).await?;
    assert!(refused(channel.wait().await), "shell");
    channel.request_subsystem(true, "other").await?;
    assert!(refused(channel.wait().await), "subsystem");
    channel.agent_forward(true).await?;
    assert!(refused(channel.wait().await), "agent forwarding");
    channel
        .request_x11(true, false, "MIT-MAGIC-COOKIE-1", "00", 0)
        .await?;
    assert!(refused(channel.wait().await), "X11 forwarding");

    // Nothing listens here for the far side, and nothing but TCP to this
    // machine's loopback is opened for it.
    assert!(
        handle.tcpip_forward("127.0.0.1", 0).await.is_err(),
        "tcpip-forward"
    );
    let socket = rig.dir.path().join("socket");
    let socket = socket.to_string_lossy();
    assert!(
        handle.streamlocal_forward(socket.as_ref()).await.is_err(),
        "streamlocal-forward"
    );
    assert!(
        handle
            .channel_open_direct_streamlocal(socket.as_ref())
            .await
            .is_err(),
        "direct-streamlocal"
    );
    assert!(
        handle.channel_open_x11("127.0.0.1", 6000).await.is_err(),
        "x11 channel"
    );
    Ok(())
}

#[tokio::test]
async fn negotiates_no_compression() -> Result<()> {
    let rig = Rig::new()?;
    let (near, far) = tokio::io::duplex(1 << 16);
    tokio::spawn(rig.machine.clone().serve(far, 50022));
    let config = client::Config {
        preferred: russh::Preferred {
            compression: std::borrow::Cow::Borrowed(&[russh::compression::ZLIB]),
            ..Default::default()
        },
        ..Default::default()
    };
    let connected = client::connect_stream(Arc::new(config), near, Trusting).await;
    assert!(connected.is_err(), "a compressed session was agreed");
    Ok(())
}

#[tokio::test]
async fn negotiates_no_small_dh_group_or_aes_128() -> Result<()> {
    use russh::{cipher, kex};
    use std::borrow::Cow;

    const DH_ONLY: &[kex::Name] = &[
        kex::DH_G14_SHA256,
        kex::EXTENSION_SUPPORT_AS_CLIENT,
        kex::EXTENSION_OPENSSH_STRICT_KEX_AS_CLIENT,
    ];
    let offers = [
        russh::Preferred {
            kex: Cow::Borrowed(DH_ONLY),
            ..Default::default()
        },
        russh::Preferred {
            cipher: Cow::Borrowed(&[cipher::AES_128_CTR]),
            ..Default::default()
        },
    ];
    let rig = Rig::new()?;
    for preferred in offers {
        let (near, far) = tokio::io::duplex(1 << 16);
        tokio::spawn(rig.machine.clone().serve(far, 50022));
        let config = client::Config {
            preferred: preferred.clone(),
            ..Default::default()
        };
        let connected = client::connect_stream(Arc::new(config), near, Trusting).await;
        assert!(connected.is_err(), "agreed {preferred:?}");
    }
    Ok(())
}

#[tokio::test]
async fn admits_only_the_account_and_its_paired_key() -> Result<()> {
    let rig = Rig::new()?;
    let (_, admitted) = rig.login_as("not-this-account", &rig.key).await?;
    assert!(!admitted, "another account");
    let stranger = Arc::new(PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?);
    let (_, admitted) = rig.login_as(&rig.machine.account.name, &stranger).await?;
    assert!(!admitted, "a key outside the paired record");
    Ok(())
}

#[tokio::test]
async fn names_itself_the_helper_in_the_handshake() -> Result<()> {
    let rig = Rig::new()?;
    let (mut near, far) = tokio::io::duplex(1 << 16);
    tokio::spawn(rig.machine.clone().serve(far, 50022));
    let mut line = Vec::new();
    while !line.ends_with(b"\r\n") {
        line.push(near.read_u8().await?);
    }
    let expected = format!("SSH-2.0-LangAlphaHelper_{}\r\n", env!("CARGO_PKG_VERSION"));
    assert_eq!(String::from_utf8(line)?, expected);
    Ok(())
}

#[tokio::test]
async fn forwards_to_this_machines_loopback_only() -> Result<()> {
    let rig = Rig::new()?;
    let handle = rig.login().await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    tokio::spawn(async move {
        let (mut tcp, _) = listener.accept().await?;
        let mut buf = [0u8; 4];
        tcp.read_exact(&mut buf).await?;
        tcp.write_all(&buf).await?;
        anyhow::Ok(())
    });

    let channel = handle
        .channel_open_direct_tcpip("127.0.0.1", port.into(), "127.0.0.1", 0)
        .await?;
    let mut stream = channel.into_stream();
    stream.write_all(b"ping").await?;
    let mut echoed = [0u8; 4];
    stream.read_exact(&mut echoed).await?;
    assert_eq!(&echoed, b"ping");

    let elsewhere = handle
        .channel_open_direct_tcpip("192.0.2.1", 80, "127.0.0.1", 0)
        .await;
    assert!(elsewhere.is_err(), "a forward off this machine was opened");
    Ok(())
}

#[tokio::test]
async fn a_running_command_holds_off_a_restart() -> Result<()> {
    let rig = Rig::new()?;
    let handle = rig.login().await?;
    let mut channel = handle.channel_open_session().await?;
    channel.exec(true, "echo ready; read line").await?;
    let mut out = String::new();
    while !out.contains("ready\n") {
        if let ChannelMsg::Data { data } = channel.wait().await.context("closed early")? {
            out.push_str(&String::from_utf8_lossy(&data));
        }
    }
    assert_eq!(rig.busy.in_flight(), 1);
    // `read` meets the end of its input, and the command ends.
    channel.eof().await?;
    while !matches!(channel.wait().await, Some(ChannelMsg::Close) | None) {}
    assert!(rig.idle().await, "still held once the command ended");
    Ok(())
}

#[tokio::test]
async fn an_open_forward_holds_off_a_restart() -> Result<()> {
    let rig = Rig::new()?;
    let handle = rig.login().await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    // Echoes until the forward's end of input, then closes.
    tokio::spawn(async move {
        let (mut tcp, _) = listener.accept().await?;
        let (mut read, mut write) = tcp.split();
        tokio::io::copy(&mut read, &mut write).await?;
        anyhow::Ok(())
    });

    let channel = handle
        .channel_open_direct_tcpip("127.0.0.1", port.into(), "127.0.0.1", 0)
        .await?;
    let mut stream = channel.into_stream();
    stream.write_all(b"ping").await?;
    let mut echoed = [0u8; 4];
    stream.read_exact(&mut echoed).await?;
    assert_eq!(rig.busy.in_flight(), 1);
    stream.shutdown().await?;
    assert!(rig.idle().await, "still held once the forward closed");
    Ok(())
}

#[tokio::test]
async fn an_sftp_session_does_not_hold_off_a_restart() -> Result<()> {
    let mut rig = Rig::new()?;
    // The backend keeps an SFTP channel open for as long as it keeps the
    // connection, so one that counted would hold the old build forever. With
    // no sftp-server here, `cat` stands in: only what the channel counts
    // toward is checked.
    let machine = Arc::get_mut(&mut rig.machine).context("the machine is shared")?;
    machine.sftp_server.get_or_insert_with(|| "/bin/cat".into());
    let handle = rig.login().await?;
    let mut channel = handle.channel_open_session().await?;
    channel.request_subsystem(true, "sftp").await?;
    channel.data(&[0u8, 0, 0, 5, 1, 0, 0, 0, 3][..]).await?;
    // Any answer: the server is running.
    loop {
        match channel.wait().await.context("closed early")? {
            ChannelMsg::Data { .. } => break,
            ChannelMsg::Failure => bail!("the subsystem was refused"),
            _ => {}
        }
    }
    assert_eq!(rig.busy.in_flight(), 0);
    Ok(())
}

// The tunnel's session to a gateway that has stopped reading with its socket
// still open, as one does whose FIN never arrives, while a login is sending.
// russh's keepalives cannot end it: its loop is waiting on that write.
#[tokio::test]
async fn a_write_the_gateway_never_takes_ends_the_session() -> Result<()> {
    use tokio::io::{AsyncRead, AsyncWrite, split};
    use tokio::sync::watch;

    async fn pipe<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
        mut from: R,
        mut to: W,
        mut frozen: watch::Receiver<bool>,
    ) -> (R, W) {
        let mut buf = vec![0; 1 << 14];
        loop {
            tokio::select! {
                () = async { let _ = frozen.wait_for(|f| *f).await; } => return (from, to),
                n = from.read(&mut buf) => match n {
                    Ok(n) if n > 0 && to.write_all(&buf[..n]).await.is_ok() => {}
                    _ => return (from, to),
                },
            }
        }
    }

    let rig = Rig::new()?;
    let (ours, near) = tokio::io::duplex(1 << 16);
    let (far, gateway) = tokio::io::duplex(1 << 16);
    tokio::spawn(rig.machine.clone().serve(gateway, 50022));
    let (freeze, frozen) = watch::channel(false);
    let (near_r, near_w) = split(near);
    let (far_r, far_w) = split(far);
    let up = tokio::spawn(pipe(near_r, far_w, frozen.clone()));
    let down = tokio::spawn(pipe(far_r, near_w, frozen));

    let config = Arc::new(client::Config {
        keepalive_interval: Some(Duration::from_millis(500)),
        keepalive_max: 3,
        ..Default::default()
    });
    let stream = crate::socket::WriteWatch::new(ours, Duration::from_secs(1));
    let mut handle = client::connect_stream(config, stream, Trusting).await?;
    let key = PrivateKeyWithHashAlg::new(rig.key.clone(), None);
    let user = &rig.machine.account.name;
    assert!(handle.authenticate_publickey(user, key).await?.success());
    let channel = handle.channel_open_session().await?;

    freeze.send_replace(true);
    let _held = (up.await?, down.await?);
    tokio::spawn(async move {
        let _ = channel.data(&[0u8; 1 << 20][..]).await;
        std::future::pending::<()>().await;
    });
    let ended = tokio::time::timeout(Duration::from_secs(5), handle).await;
    assert!(
        ended.is_ok_and(|r| r.is_err()),
        "the session outlived the stall"
    );
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_inventory_uses_a_read_only_subsystem() -> Result<()> {
    let rig = Rig::new()?;
    let handle = rig.login().await?;
    let mut channel = handle.channel_open_session().await?;
    channel
        .request_subsystem(true, "langalpha-inventory-v1")
        .await?;
    let mut result = Vec::new();
    let mut status = None;
    while let Some(msg) = channel.wait().await {
        match msg {
            ChannelMsg::Data { data } => result.extend_from_slice(&data),
            ChannelMsg::ExitStatus { exit_status } => status = Some(exit_status),
            ChannelMsg::Failure => bail!("subsystem refused"),
            ChannelMsg::Close => break,
            _ => {}
        }
    }
    assert_eq!(status, Some(0));
    let report: serde_json::Value = serde_json::from_slice(&result)?;
    assert_eq!(report["helper_version"], env!("CARGO_PKG_VERSION"));
    let programs = report["programs"].as_array().unwrap();
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../web/src/lib/__tests__/__fixtures__/inventory.json"
    ))?;
    let expected = fixture["programs"].as_array().unwrap();
    assert_eq!(programs.len(), expected.len());
    for (program, example) in programs.iter().zip(expected) {
        assert_eq!(program["name"], example["name"]);
    }
    assert!(
        programs.iter().all(|p| p["path"].is_null()
            || p["path"] == format!("/usr/bin/{}", p["name"].as_str().unwrap()))
    );
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn preparation_refuses_invalid_computer() -> Result<()> {
    for name in ["langalpha-prepare-v1", "langalpha-prepare-v2"] {
        reject_invalid_computer(name).await?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
async fn reject_invalid_computer(name: &str) -> Result<()> {
    let rig = Rig::new()?;
    let handle = rig.login().await?;
    let mut channel = handle.channel_open_session().await?;
    channel.request_subsystem(true, name).await?;
    channel.data(&b"../other\n{}"[..]).await?;
    channel.eof().await?;
    while let Some(msg) = channel.wait().await {
        match msg {
            ChannelMsg::ExitStatus { exit_status } => {
                assert_eq!(exit_status, 1);
                return Ok(());
            }
            ChannelMsg::Failure => bail!("subsystem refused"),
            _ => {}
        }
    }
    bail!("missing exit status")
}

#[cfg(target_os = "linux")]
fn installer(script: &str) -> Result<(Rig, String)> {
    use std::os::unix::fs::PermissionsExt;
    let mut rig = Rig::new()?;
    let home = rig.dir.path();
    Arc::get_mut(&mut rig.machine).unwrap().account.home = home.into();
    let computer = "a".repeat(32);
    let record = home.join(".langalpha/computers").join(&computer);
    let bin = home.join(".langalpha/runtime/Active01/venv/bin");
    fs::create_dir_all(&record)?;
    fs::create_dir_all(&bin)?;
    fs::write(record.join("runtime"), "Active01\n")?;
    let python = bin.join("python");
    fs::write(&python, script)?;
    fs::set_permissions(&python, fs::Permissions::from_mode(0o700))?;
    Ok((rig, computer))
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn preparation_requires_the_negotiated_storage_mode() -> Result<()> {
    let (rig, id) = installer("#!/bin/bash\ncat >/dev/null\nexit 0\n")?;
    let handle = rig.login().await?;
    for (name, links, expected) in [
        ("langalpha-prepare-v2", true, 0),
        ("langalpha-prepare-v2", false, 1),
        ("langalpha-prepare-v1", true, 1),
        ("langalpha-prepare-v1", false, 0),
    ] {
        let mut channel = handle.channel_open_session().await?;
        channel.request_subsystem(true, name).await?;
        channel
            .data(
                format!(
                    r#"{id}
{{"private_links":{links}}}"#
                )
                .as_bytes(),
            )
            .await?;
        channel.eof().await?;
        let mut status = None;
        while let Some(msg) = channel.wait().await {
            if let ChannelMsg::ExitStatus { exit_status } = msg {
                status = Some(exit_status);
                break;
            }
        }
        assert_eq!(status, Some(expected));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn disconnected_prepare_keeps_update_hold_until_publication() -> Result<()> {
    let (rig, computer) = installer(
        r#"#!/bin/bash
set -e
cat >/dev/null
touch ready
for i in {1..500}; do
    if test -e proceed; then
        head -c 1048576 /dev/zero >&2
        echo finished >receipt
        exit 0
    fi
    sleep .01
done
exit 1
"#,
    )?;
    let home = rig.dir.path();
    let handle = rig.login().await?;
    let channel = handle.channel_open_session().await?;
    channel
        .request_subsystem(true, "langalpha-prepare-v1")
        .await?;
    channel.data(format!("{computer}\n{{}}").as_bytes()).await?;
    channel.eof().await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !home.join("ready").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    channel.close().await?;
    // A round trip on the same connection puts the close ahead of this check.
    assert_eq!(exec(&handle, "true", "").await?.status, Some(0));
    assert!(rig.busy.in_flight() > 0);
    fs::write(home.join("proceed"), "")?;
    assert!(rig.idle().await);
    assert_eq!(fs::read_to_string(home.join("receipt"))?, "finished\n");
    Ok(())
}

#[cfg(target_os = "linux")]
async fn preparation_timeout(script: &str, expected: u32) -> Result<()> {
    let (rig, id) = installer(script)?;
    let handle = rig.login().await?;
    let mut channel = handle.channel_open_session().await?;
    channel
        .request_subsystem(true, "langalpha-prepare-v1")
        .await?;
    channel
        .data(format!("{id}\n{{\"timeout\":1}}").as_bytes())
        .await?;
    channel.eof().await?;
    while let Some(msg) = channel.wait().await {
        if let ChannelMsg::ExitStatus { exit_status } = msg {
            assert_eq!(exit_status, expected);
            assert!(rig.idle().await);
            return Ok(());
        }
    }
    bail!("missing status")
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn preparation_honors_a_shorter_backend_timeout() -> Result<()> {
    preparation_timeout("#!/bin/bash\ncat >/dev/null\nexec sleep 10\n", 124).await
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn forced_preparation_timeout_is_also_retryable() -> Result<()> {
    preparation_timeout("#!/bin/bash\ntrap '' TERM\nexec sleep 10\n", 137).await
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn preparation_rejects_oversize_before_starting_python() -> Result<()> {
    let (rig, id) = installer("#!/bin/bash\ntouch started\ncat >/dev/null\nexit 1\n")?;
    let home = rig.dir.path();
    let handle = rig.login().await?;
    let mut channel = handle.channel_open_session().await?;
    channel
        .request_subsystem(true, "langalpha-prepare-v1")
        .await?;
    channel.data(format!("{id}\n").as_bytes()).await?;
    channel.data(&vec![b' '; 262145][..]).await?;
    let _ = channel.eof().await;
    while let Some(msg) = channel.wait().await {
        if let ChannelMsg::ExitStatus { exit_status } = msg {
            assert_eq!(exit_status, 1);
            assert!(!home.join("started").exists(), "oversize launched Python");
            return Ok(());
        }
    }
    bail!("missing status")
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn incomplete_preparation_never_starts_the_installer() -> Result<()> {
    let (rig, id) = installer("#!/bin/bash\ntouch started\n")?;
    let handle = rig.login().await?;
    let channel = handle.channel_open_session().await?;
    channel
        .request_subsystem(true, "langalpha-prepare-v1")
        .await?;
    channel.data(format!("{id}\n{{}}").as_bytes()).await?;
    channel.close().await?;
    assert_eq!(exec(&handle, "true", "").await?.status, Some(0));
    assert!(rig.idle().await);
    assert!(!rig.dir.path().join("started").exists());
    Ok(())
}
