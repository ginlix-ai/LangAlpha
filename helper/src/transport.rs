//! Transport selection ends before SSH sees a byte. A refused key or login
//! must never trigger another attempt through a different route.
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use futures_util::{SinkExt, StreamExt};
use rustls::pki_types::ServerName;
use rustls_platform_verifier::BuilderVerifierExt;
use tokio::io::{
    AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, DuplexStream,
};
use tokio::net::{TcpStream, lookup_host};
use tokio::time::{Instant, timeout_at};
use tokio_tungstenite::tungstenite::{Message, protocol::WebSocketConfig};
use tokio_tungstenite::{WebSocketStream, client_async_with_config};

use crate::failure::Failure;
use crate::folder::{Target, WebSocket};
use crate::socket::{WriteWatch, give_up_unacked};

pub(crate) trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

pub struct Connection {
    pub stream: Box<dyn Stream>,
    pub websocket: bool,
    pub peer: Option<IpAddr>,
}

const FRAME: usize = 64 * 1024;
const FALLBACK_DELAY: Duration = Duration::from_secs(4);
const STALL: Duration = Duration::from_secs(60);

// The proxy accepted TCP. A reset or timeout from here on is a failed
// WebSocket route, not evidence that TCP is blocked.
#[derive(Debug)]
struct ProxyReached;

impl std::fmt::Display for ProxyReached {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WebSocket handshake on port 443 failed")
    }
}

/// No route reached the gateway. Each keeps its own cause: a blocked port
/// and a refused proxy have different fixes.
#[derive(Debug)]
pub struct Unreached {
    pub direct: anyhow::Error,
    /// None where the deployment offers no WebSocket.
    pub websocket: Option<anyhow::Error>,
}

impl std::fmt::Display for Unreached {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let direct = &self.direct;
        match &self.websocket {
            None => write!(f, "{direct:#}"),
            Some(e) => write!(
                f,
                "direct SSH failed ({direct:#}), secure WebSocket failed ({e:#})"
            ),
        }
    }
}

impl std::error::Error for Unreached {}

/// A failed handshake can name both the relay and the certificate's other hosts.
/// Keep that chain in the local log and doctor, outside the shared link state.
pub fn health_error(error: &anyhow::Error) -> String {
    match error.downcast_ref() {
        Some(Unreached {
            direct,
            websocket: Some(e),
        }) if e.is::<ProxyReached>() => {
            format!(
                "direct SSH failed ({direct:#}), {ProxyReached} ({})",
                failure(e)
            )
        }
        _ => format!("{error:#}"),
    }
}

/// The check direct SSH's failure fails.
pub fn failed_check(error: &anyhow::Error) -> (&'static str, Failure) {
    if error.downcast_ref::<Failure>() == Some(&Failure::Dns) {
        let kind = if error.is::<tokio::time::error::Elapsed>() {
            Failure::TimedOut
        } else {
            Failure::Dns
        };
        return ("dns_gateway", kind);
    }
    ("tcp_gateway", failure(error))
}

pub fn failure(error: &anyhow::Error) -> Failure {
    use tokio_tungstenite::tungstenite::Error;
    if let Some(kind) = error.downcast_ref::<Failure>() {
        return *kind;
    }
    // Any other WebSocket error is the far end, past TLS, dropping the upgrade
    // or breaking off after it. `refused` would read as nothing answering.
    match error.downcast_ref::<Error>() {
        Some(Error::Http(response)) => return Failure::Http(response.status().as_u16()),
        Some(Error::Io(io)) => return Failure::of_io(io),
        Some(_) => return Failure::Reset,
        None => (),
    }
    if error.is::<tokio::time::error::Elapsed>() {
        return Failure::TimedOut;
    }
    error
        .downcast_ref::<std::io::Error>()
        .map_or(Failure::Refused, Failure::of_io)
}

/// Whether the connection was cut before the far end proved who it is, as a
/// firewall does. That is `refused`: `reset` says the far end answered.
fn cut_off(e: &std::io::Error) -> bool {
    Failure::of_io(e) == Failure::Reset
}

// Start the second option after a delay or the first error. A slow first
// option can still win. Keep both errors in preference order for diagnostics.
async fn race<T, E>(
    delay: Duration,
    preferred: impl Future<Output = Result<T, E>>,
    other: impl Future<Output = Result<T, E>>,
) -> Result<T, (E, E)> {
    tokio::pin!(preferred, other);
    tokio::select! {
        result = &mut preferred => return match result {
            Ok(socket) => Ok(socket),
            Err(first) => other.await.map_err(|second| (first, second)),
        },
        _ = tokio::time::sleep(delay) => (),
    }
    tokio::select! {
        result = &mut preferred => match result {
            Ok(socket) => Ok(socket),
            Err(first) => other.await.map_err(|second| (first, second)),
        },
        result = &mut other => match result {
            Ok(socket) => Ok(socket),
            Err(second) => preferred.await.map_err(|first| (first, second)),
        },
    }
}

async fn tcp(host: &str, port: u16, deadline: Instant) -> Result<(TcpStream, Option<IpAddr>)> {
    // Keep the failing phase with the actual attempt. A second lookup in
    // doctor can resolve a different name or give a different answer.
    let addresses: Vec<_> = timeout_at(deadline, lookup_host((host, port)))
        .await
        .context(Failure::Dns)?
        .context(Failure::Dns)?
        .collect();
    let first = addresses.first().context(Failure::Dns)?;
    // A silent IPv6 route must not exhaust both transport budgets before
    // IPv4 gets a turn. Keep the resolver's preference on healthy networks.
    let (preferred, other): (Vec<_>, Vec<_>) = addresses
        .iter()
        .copied()
        .partition(|a| a.is_ipv6() == first.is_ipv6());
    let dial = async {
        if other.is_empty() {
            TcpStream::connect(preferred.as_slice()).await
        } else {
            race(
                Duration::from_millis(250),
                TcpStream::connect(preferred.as_slice()),
                TcpStream::connect(other.as_slice()),
            )
            .await
            .map_err(|(_, e)| e)
        }
    };
    let socket = timeout_at(deadline, dial)
        .await
        .context("gateway TCP timeout")?
        .map_err(|e| match cut_off(&e) {
            true => anyhow::Error::new(e).context(Failure::Refused),
            false => e.into(),
        })?;
    if let Err(e) = give_up_unacked(&socket, STALL) {
        tracing::warn!("Could not bound the tunnel's retransmissions: {e}");
    }
    let peer = socket.peer_addr().ok().map(|addr| addr.ip());
    Ok((socket, peer))
}

// The gateway sends its identification on admission. A middlebox may accept
// TCP without forwarding SSH. Race only up to this line, never a key or login.
async fn direct_banner(socket: TcpStream) -> Result<impl Stream> {
    let (read, write) = socket.into_split();
    const MAX_LINE: usize = 255;
    let mut read = BufReader::with_capacity(MAX_LINE, read);
    let mut prefix = Vec::new();
    // Match russh's limits on preliminary lines and identification length.
    for _ in 0..=20 {
        let start = prefix.len();
        // russh scans for LF starting at the second byte. A leading bare LF
        // belongs to the following text and cannot expose a new SSH prefix.
        prefix.push(read.read_u8().await?);
        (&mut read)
            .take((MAX_LINE - 1) as u64)
            .read_until(b'\n', &mut prefix)
            .await?;
        let line = &prefix[start..];
        if !line.ends_with(b"\n") {
            break;
        }
        // Like russh, treat a non-UTF-8 line as preliminary even with an SSH prefix.
        if let Ok(id) = std::str::from_utf8(line)
            && (id.starts_with("SSH-2.0-") || id.starts_with("SSH-1.99-"))
        {
            // Give russh the exact bytes, including any buffered key exchange data.
            return Ok(tokio::io::join(
                std::io::Cursor::new(prefix).chain(read),
                write,
            ));
        }
    }
    bail!("gateway did not send an SSH identification line")
}

pub async fn connect(target: &Target) -> Result<Connection, Unreached> {
    connect_with(target, 443, || {
        Ok(
            rustls::ClientConfig::builder_with_provider(crate::tls::provider())
                .with_safe_default_protocol_versions()?
                .with_platform_verifier()?
                .with_no_client_auth(),
        )
    })
    .await
}

async fn connect_with(
    target: &Target,
    https_port: u16,
    tls: impl FnOnce() -> Result<rustls::ClientConfig>,
) -> Result<Connection, Unreached> {
    let direct = async {
        let deadline = Instant::now() + Duration::from_secs(15);
        let (socket, peer) = tcp(&target.host, target.port, deadline).await?;
        let stream: Box<dyn Stream> = if target.websocket == WebSocket::Disabled {
            Box::new(WriteWatch::new(socket, STALL))
        } else {
            let ready = timeout_at(deadline, direct_banner(socket))
                .await
                .context("gateway SSH banner timeout")??;
            Box::new(WriteWatch::new(ready, STALL))
        };
        Ok(Connection {
            stream,
            websocket: false,
            peer,
        })
    };
    let (host, path) = match &target.websocket {
        WebSocket::Disabled => {
            return direct.await.map_err(|direct| Unreached {
                direct,
                websocket: None,
            });
        }
        WebSocket::Gateway => (&target.host, "/langalpha/ssh"),
        WebSocket::Edge(host) => (host, "/ws/ssh"),
    };
    let fallback = async {
        let deadline = Instant::now() + Duration::from_secs(7);
        let (socket, peer) = tcp(host, https_port, deadline).await?;
        let stream = upgrade(host, path, socket, tls()?, deadline)
            .await
            .context(ProxyReached)?;
        tracing::info!("Connected to the gateway over secure WebSocket");
        Ok(Connection {
            stream: Box::new(stream),
            websocket: true,
            peer,
        })
    };
    race(FALLBACK_DELAY, direct, fallback)
        .await
        .map_err(|(direct, websocket)| Unreached {
            direct,
            websocket: Some(websocket),
        })
}

async fn upgrade(
    host: &str,
    path: &str,
    socket: TcpStream,
    config: rustls::ClientConfig,
    deadline: Instant,
) -> Result<DuplexStream> {
    // Observe progress below TLS. A single WebSocket frame can keep the
    // SSH pipe full for longer than STALL while the socket is draining.
    let socket = WriteWatch::new(socket, STALL);
    let name = ServerName::try_from(host.to_owned())?;
    let tls = tokio_rustls::TlsConnector::from(Arc::new(config)).connect(name, socket);
    let tls = timeout_at(deadline, tls).await?.map_err(|e| {
        let kind = match cut_off(&e) {
            true => Failure::Refused,
            false => Failure::Tls,
        };
        anyhow::Error::new(e).context(kind)
    })?;
    let uri = if host.contains(':') {
        format!("wss://[{host}]{path}")
    } else {
        format!("wss://{host}{path}")
    };
    let bounds = WebSocketConfig::default()
        .max_frame_size(Some(FRAME))
        .max_message_size(Some(FRAME));
    // Past TLS the far end has answered, so silence from here is its own and
    // not a network that lets nothing through.
    timeout_at(deadline, async {
        let (ws, _) = client_async_with_config(uri, tls, Some(bounds)).await?;
        open_relay(ws).await
    })
    .await
    .context(Failure::Stalled)?
}

async fn open_relay<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    mut ws: WebSocketStream<S>,
) -> Result<DuplexStream> {
    // HTTP 101 can be followed by a busy close. AsyncSSH sends its banner
    // on admission, before the client speaks. Keep racing TCP until then.
    let first = loop {
        match ws.next().await.transpose()? {
            Some(Message::Binary(data)) if !data.is_empty() => break data,
            Some(Message::Ping(_) | Message::Pong(_) | Message::Binary(_)) => continue,
            Some(Message::Close(_)) | None => bail!(Failure::Reset),
            _ => return Err(anyhow!("expected binary SSH traffic").context(Failure::Reset)),
        }
    };
    let (ssh, mut pipe) = tokio::io::duplex(FRAME);
    // The message size limit fits in the empty pipe. Replay every byte
    // including any key exchange data sent with the identification line.
    pipe.write_all(&first).await?;
    tokio::spawn(async move {
        if let Err(e) = bridge(ws, pipe).await {
            tracing::debug!("Gateway WebSocket closed: {e}");
        }
    });
    Ok(ssh)
}

async fn bridge<S: AsyncRead + AsyncWrite + Unpin>(
    ws: WebSocketStream<S>,
    pipe: DuplexStream,
) -> Result<()> {
    let (mut tx, mut rx) = ws.split();
    let (mut reader, mut writer) = tokio::io::split(pipe);
    let send = async {
        let mut buf = vec![0; FRAME];
        loop {
            let n = reader.read(&mut buf).await?;
            if n == 0 {
                return Ok(());
            }
            tx.send(Message::binary(buf[..n].to_vec())).await?;
        }
    };
    let receive = async {
        while let Some(message) = rx.next().await {
            match message? {
                Message::Binary(data) => writer.write_all(&data).await?,
                Message::Close(_) => break,
                Message::Ping(_) | Message::Pong(_) => (),
                _ => bail!("expected binary SSH traffic"),
            }
        }
        Ok(())
    };
    tokio::select! {
        result = send => result,
        result = receive => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;
    use tokio::time::timeout;
    use tokio_tungstenite::tungstenite::protocol::Role;

    fn local_target(direct: &TcpListener, websocket: WebSocket) -> Result<Target> {
        use russh::keys::{Algorithm, PrivateKey};
        Ok(Target {
            host: "127.0.0.1".into(),
            port: direct.local_addr()?.port(),
            websocket,
            pin: PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?
                .public_key()
                .clone(),
        })
    }

    async fn split_host_fixture(
        name: &str,
    ) -> Result<(TcpListener, tokio_rustls::TlsAcceptor, rustls::ClientConfig)> {
        use rustls::pki_types::PrivatePkcs8KeyDer;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let identity = rcgen::generate_simple_self_signed(vec![name.to_owned()])?;
        let cert = identity.cert.der().clone();
        let key = PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der());
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert.clone())?;
        let server = rustls::ServerConfig::builder_with_provider(crate::tls::provider())
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(vec![cert], key.into())?;
        let client = rustls::ClientConfig::builder_with_provider(crate::tls::provider())
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth();
        Ok((
            listener,
            tokio_rustls::TlsAcceptor::from(Arc::new(server)),
            client,
        ))
    }

    #[tokio::test]
    async fn certificate_names_stay_out_of_tunnel_health() -> Result<()> {
        let (listener, server, client) = split_host_fixture("wrong.invalid").await?;
        let direct = TcpListener::bind("127.0.0.1:0").await?;
        let target = local_target(&direct, WebSocket::Edge("localhost".into()))?;
        drop(direct);
        let port = listener.local_addr()?.port();
        let edge = async {
            let (socket, _) = listener.accept().await?;
            server.accept(socket).await
        };
        let (route, _) = timeout(Duration::from_secs(10), async {
            tokio::join!(connect_with(&target, port, || Ok(client)), edge)
        })
        .await?;
        let error = route
            .err()
            .context("accepted a certificate for another host")?;
        assert_eq!(
            failed_check(&error.direct),
            ("tcp_gateway", Failure::Refused)
        );
        assert_eq!(error.websocket.as_ref().map(failure), Some(Failure::Tls));
        // Both causes, and neither names a host.
        let shared = health_error(&error.into());
        assert!(
            shared.starts_with("direct SSH failed (Connection refused"),
            "{shared}"
        );
        assert!(
            shared.ends_with("WebSocket handshake on port 443 failed (tls)"),
            "{shared}"
        );
        assert!(!shared.contains("invalid"), "{shared}");
        Ok(())
    }

    #[tokio::test]
    async fn a_relay_that_breaks_off_past_tls_is_reset_not_refused() -> Result<()> {
        // No answer to the upgrade, a busy close, an end with no close, and
        // something that is not the gateway.
        for end in ["no upgrade", "busy", "no close", "text"] {
            let (listener, server, client) = split_host_fixture("localhost").await?;
            let port = listener.local_addr()?.port();
            let direct = TcpListener::bind("127.0.0.1:0").await?;
            let target = local_target(&direct, WebSocket::Edge("localhost".into()))?;
            drop(direct);
            let edge = async {
                let (socket, _) = listener.accept().await?;
                let mut tls = server.accept(socket).await?;
                if end == "no upgrade" {
                    let _ = tls.read(&mut [0; 4096]).await?;
                    tls.shutdown().await?;
                    return Ok(());
                }
                let mut ws = tokio_tungstenite::accept_async(tls).await?;
                match end {
                    "busy" => ws.close(None).await?,
                    "no close" => ws.get_mut().shutdown().await?,
                    _ => ws.send(Message::text("hello")).await?,
                }
                Ok::<_, anyhow::Error>(())
            };
            let (route, served) = timeout(Duration::from_secs(10), async {
                tokio::join!(connect_with(&target, port, || Ok(client)), edge)
            })
            .await?;
            served?;
            let error = route.err().context("reached a gateway")?;
            assert_eq!(
                error.websocket.as_ref().map(failure),
                Some(Failure::Reset),
                "{end}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_connection_reset_as_it_opens_never_answered() -> Result<()> {
        let (_, _, client) = split_host_fixture("localhost").await?;
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let port = listener.local_addr()?.port();
        let deadline = Instant::now() + Duration::from_secs(5);
        // `join!` starts the connection first, and the reset is sent before
        // the runtime can report it open.
        let (opened, reset) = tokio::join!(tcp("127.0.0.1", port, deadline), async {
            let (peer, _) = listener.accept()?;
            peer.set_nonblocking(true)?;
            TcpStream::from_std(peer)?.set_zero_linger()
        });
        reset?;
        let error = match opened {
            Err(e) => e,
            // The system now and then reports it open first. TLS meets the
            // reset then, and says the same.
            Ok((socket, _)) => upgrade("localhost", "/ws/ssh", socket, client, deadline)
                .await
                .err()
                .context("reached a gateway")?,
        };
        assert_eq!(failure(&error), Failure::Refused, "{error:#}");
        Ok(())
    }

    #[tokio::test]
    async fn a_connection_cut_during_tls_never_answered() -> Result<()> {
        for reset in [true, false] {
            let (listener, _, client) = split_host_fixture("localhost").await?;
            let socket = TcpStream::connect(listener.local_addr()?).await?;
            let (mut peer, _) = listener.accept().await?;
            let deadline = Instant::now() + Duration::from_secs(5);
            let (route, cut) = tokio::join!(
                upgrade("localhost", "/ws/ssh", socket, client, deadline),
                async move {
                    // Sees the name asked for, then cuts the connection.
                    let _ = peer.read(&mut [0; 4096]).await?;
                    if reset {
                        peer.set_zero_linger()?;
                    }
                    Ok::<_, std::io::Error>(())
                }
            );
            cut?;
            let error = route.err().context("reached a gateway")?;
            assert_eq!(failure(&error), Failure::Refused, "{error:#}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_silent_port_443_has_stalled_only_past_tls() -> Result<()> {
        for (answers, expected) in [(true, Failure::Stalled), (false, Failure::TimedOut)] {
            let (listener, server, client) = split_host_fixture("localhost").await?;
            let socket = TcpStream::connect(listener.local_addr()?).await?;
            let (peer, _) = listener.accept().await?;
            let edge = async {
                if answers {
                    let _held = tokio_tungstenite::accept_async(server.accept(peer).await?).await?;
                    return std::future::pending::<Result<()>>().await;
                }
                let _held = peer;
                std::future::pending().await
            };
            let deadline = Instant::now() + Duration::from_secs(1);
            let error = tokio::select! {
                route = upgrade("localhost", "/ws/ssh", socket, client, deadline) => {
                    route.err().context("reached a gateway")?
                }
                ended = edge => bail!("the edge ended: {ended:?}"),
            };
            assert_eq!(failure(&error), expected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn split_host_fallback_uses_the_edge_for_tls_and_http() -> Result<()> {
        use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

        let (listener, server, client) = split_host_fixture("localhost").await?;
        let port = listener.local_addr()?.port();
        // The TCP handshake completes, but this listener never sends an SSH banner.
        let silent = TcpListener::bind("127.0.0.1:0").await?;
        let target = local_target(&silent, WebSocket::Edge("localhost".into()))?;
        const BANNER: &[u8] = b"SSH-2.0-test\r\n";
        let edge = async {
            let (socket, _) = listener.accept().await?;
            let tls = server.accept(socket).await?;
            assert_eq!(tls.get_ref().1.server_name(), Some("localhost"));
            #[expect(
                clippy::result_large_err,
                reason = "tungstenite requires an HTTP error response"
            )]
            let check = |req: &Request, response: Response| {
                assert_eq!(req.headers()["host"], "localhost");
                assert_eq!(req.uri(), "/ws/ssh");
                Ok(response)
            };
            let mut ws = tokio_tungstenite::accept_hdr_async(tls, check).await?;
            ws.send(Message::binary(BANNER)).await?;
            Ok::<_, anyhow::Error>(())
        };
        timeout(Duration::from_secs(10), async {
            let start = Instant::now();
            let (route, served) = tokio::join!(connect_with(&target, port, || Ok(client)), edge);
            served?;
            let mut route = route?;
            assert!(route.websocket);
            assert!(start.elapsed() >= FALLBACK_DELAY);
            let mut received = [0; BANNER.len()];
            route.stream.read_exact(&mut received).await?;
            assert_eq!(received, BANNER);
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn malformed_direct_identification_does_not_suppress_fallback() -> Result<()> {
        for input in [b"SSH-2.0-\xff\r\n".as_slice(), b"\nSSH-2.0-test\r\n"] {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let socket = TcpStream::connect(listener.local_addr()?).await?;
            let (mut peer, _) = listener.accept().await?;
            peer.write_all(input).await?;
            peer.shutdown().await?;
            assert!(direct_banner(socket).await.is_err(), "{input:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn direct_banner_replays_fragmented_identification_and_following_bytes() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let socket = TcpStream::connect(listener.local_addr()?).await?;
        let (mut peer, _) = listener.accept().await?;
        peer.write_all(b"SSH-2.0-\xff\r\nnotice\r\nSSH-2.").await?;
        let ready = direct_banner(socket);
        tokio::pin!(ready);
        assert!(
            timeout(Duration::from_millis(20), &mut ready)
                .await
                .is_err()
        );
        peer.write_all(b"0-test\r\n\x00\x01").await?;
        peer.shutdown().await?;
        let mut stream = ready.await?;
        let mut received = Vec::new();
        stream.read_to_end(&mut received).await?;
        assert_eq!(
            received,
            b"SSH-2.0-\xff\r\nnotice\r\nSSH-2.0-test\r\n\x00\x01"
        );
        Ok(())
    }

    #[tokio::test]
    async fn direct_only_does_not_wait_for_a_banner() -> Result<()> {
        let silent = TcpListener::bind("127.0.0.1:0").await?;
        let target = local_target(&silent, WebSocket::Disabled)?;
        let route = timeout(Duration::from_secs(2), connect(&target)).await??;
        assert!(!route.websocket);
        Ok(())
    }

    #[test]
    fn reports_handshake_failures_without_response_text() {
        use tokio_tungstenite::tungstenite::{Error, http::Response};
        let refused = Response::builder().status(403).body(None).unwrap();
        let error = anyhow::Error::new(Error::Http(Box::new(refused))).context("upgrade");
        assert_eq!(failure(&error), Failure::Http(403));
        let reset = Error::Io(std::io::ErrorKind::ConnectionReset.into());
        let reset = anyhow::Error::new(reset)
            .context(ProxyReached)
            .context("upgrade");
        assert_eq!(failure(&reset), Failure::Reset);
        let direct = anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        assert_eq!(failed_check(&direct), ("tcp_gateway", Failure::Reset));
        assert_eq!(health_error(&direct), direct.to_string());
        let error = anyhow::anyhow!("certificate")
            .context(Failure::Tls)
            .context("gateway");
        assert_eq!(failure(&error), Failure::Tls);
    }

    #[tokio::test(start_paused = true)]
    async fn silent_first_address_family_does_not_hide_a_working_one() {
        let started = tokio::time::Instant::now();
        assert_eq!(
            race(Duration::from_millis(250), std::future::pending(), async {
                Ok::<_, ()>(4)
            })
            .await
            .unwrap(),
            4
        );
        assert_eq!(started.elapsed(), Duration::from_millis(250));
        assert_eq!(
            race(
                Duration::from_millis(250),
                async { Ok::<_, ()>(6) },
                std::future::pending()
            )
            .await
            .unwrap(),
            6
        );
    }

    #[tokio::test(start_paused = true)]
    async fn slow_direct_login_survives_a_failed_upgrade() {
        let start = tokio::time::Instant::now();
        let direct = async {
            tokio::time::sleep(Duration::from_secs(6)).await;
            Ok("direct")
        };
        let fallback = async {
            assert_eq!(start.elapsed(), FALLBACK_DELAY);
            Err("upgrade refused")
        };
        assert_eq!(race(FALLBACK_DELAY, direct, fallback).await, Ok("direct"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_frame_can_take_longer_than_the_stall_limit_while_writes_progress() {
        let (client, mut peer) = tokio::io::duplex(FRAME / 8);
        let watched = WriteWatch::new(client, STALL);
        let ws = WebSocketStream::from_raw_socket(watched, Role::Client, None).await;
        let (mut ssh, pipe) = tokio::io::duplex(FRAME);
        ssh.write_all(&vec![1; FRAME]).await.unwrap();
        ssh.shutdown().await.unwrap();
        let task = tokio::spawn(bridge(ws, pipe));
        // The peer drains a single frame over two stall intervals.
        let mut block = vec![0; FRAME / 8];
        for _ in 0..8 {
            tokio::time::sleep(STALL / 4).await;
            peer.read_exact(&mut block).await.unwrap();
        }
        task.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn relay_close_before_the_banner_keeps_direct_in_the_race() {
        let (client, server) = tokio::io::duplex(FRAME);
        let ws = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let mut peer = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let direct = async {
            tokio::time::sleep(Duration::from_secs(6)).await;
            Ok::<_, anyhow::Error>(None)
        };
        let fallback = async {
            peer.send(Message::binary(Vec::new())).await?;
            peer.send(Message::Close(None)).await?;
            open_relay(ws).await.map(Some)
        };
        assert!(
            race(FALLBACK_DELAY, direct, fallback)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn relay_replays_the_entire_first_frame() {
        let (client, server) = tokio::io::duplex(2 * FRAME);
        let ws = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let mut peer = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let mut first = vec![1; FRAME];
        first[..8].copy_from_slice(b"SSH-2.0-");
        peer.send(Message::binary(first.clone())).await.unwrap();
        let mut ssh = timeout(Duration::from_secs(1), open_relay(ws))
            .await
            .unwrap()
            .unwrap();
        let mut bytes = vec![0; FRAME];
        ssh.read_exact(&mut bytes).await.unwrap();
        assert_eq!(bytes, first);
    }

    #[tokio::test]
    async fn bidirectional_frames_and_teardown() {
        let (client, server) = tokio::io::duplex(2 * FRAME);
        let ws = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let mut peer = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let (mut ssh, pipe) = tokio::io::duplex(FRAME);
        let task = tokio::spawn(bridge(ws, pipe));
        timeout(Duration::from_secs(3), async {
            ssh.write_all(b"SSH-2.0-test\r\n").await.unwrap();
            assert_eq!(
                peer.next().await.unwrap().unwrap().into_data(),
                b"SSH-2.0-test\r\n"[..]
            );
            peer.send(Message::binary(vec![0; FRAME])).await.unwrap();
            let mut bytes = vec![1; FRAME];
            ssh.read_exact(&mut bytes).await.unwrap();
            assert!(bytes.iter().all(|b| *b == 0));
            peer.send(Message::text("unexpected")).await.unwrap();
            assert!(task.await.unwrap().is_err());
            assert_eq!(ssh.read(&mut bytes).await.unwrap(), 0);
        })
        .await
        .unwrap();
    }
}
