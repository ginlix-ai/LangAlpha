//! What the helper needs to reach its deployment, checked one thing at a time.
//! Each check has a fixed name and, when it fails, a fixed kind of failure,
//! never free text, so the same results travel in `diagnostics` and in the
//! failure report. Only a person running `doctor` sees the notes beside them,
//! which may name hosts and addresses.

use std::borrow::Cow;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use anyhow::Result;
use russh::client;
use russh::keys::PublicKey;
use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;

use crate::folder::{Connection, Paired, State};
use crate::http::{self, Redirects};
use crate::tunnel::{Pinned, WriteWatch};
use crate::{clock, server};

// Each network check's limit.
const WITHIN: Duration = Duration::from_secs(10);
// How far this machine's clock may be from the deployment's. The failure
// report is refused past 5 minutes; a minute leaves room for the Date
// header's whole seconds and the time in flight.
const SKEW_LIMIT: Duration = Duration::from_secs(60);

/// One check, as `diagnostics` and the failure report carry it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Check {
    pub name: Cow<'static, str>,
    pub ok: bool,
    /// The failure's kind; None when the check passed.
    pub failure: Option<String>,
    /// For a person: what was found or tried. Never sent.
    #[serde(skip)]
    pub note: String,
}

impl Check {
    fn ok(name: &'static str, note: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            ok: true,
            failure: None,
            note: note.into(),
        }
    }

    fn failed(name: &'static str, failure: impl Into<String>, note: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            ok: false,
            failure: Some(failure.into()),
            note: note.into(),
        }
    }

    pub fn passed(&self) -> bool {
        self.ok
    }
}

/// Where the gateway is and the key it shows, from the folder's pairing.
#[derive(Clone)]
pub struct Target {
    pub host: String,
    pub port: u16,
    pub pin: PublicKey,
}

impl Target {
    pub fn of(paired: &Paired) -> Result<Self> {
        Ok(Self {
            host: paired.gateway_host.clone(),
            port: paired.gateway_port,
            pin: paired.gateway_key()?,
        })
    }
}

/// Who answers for the folder's service: this process, which knows how it
/// was started, or a person's `doctor`, which asks the folder.
pub enum Serving<'a> {
    Here,
    Folder(&'a Path),
}

/// Every check, in a fixed order. A check that needs another to have passed
/// is left out when it did not, so a blocked port reads as that and not as
/// three failures. The API, where one is kept, is checked beside the gateway.
pub async fn run(target: Option<&Target>, api: Option<&str>, serving: Serving<'_>) -> Vec<Check> {
    let mut checks = Vec::new();
    if let Some(target) = target {
        let (gateway, api) = tokio::join!(gateway(target), self::api(api));
        let (dns, tcp, host_key) = gateway;
        let (https, clock) = api;
        checks.extend(
            [Some(dns), tcp, https, host_key, clock]
                .into_iter()
                .flatten(),
        );
    }
    checks.push(service(serving));
    checks.push(match server::sftp_server() {
        Some(path) => Check::ok("sftp", path.display().to_string()),
        None => Check::failed(
            "sftp",
            "missing",
            "no sftp-server; install the openssh-server or openssh-sftp-server package",
        ),
    });
    if cfg!(target_os = "linux") {
        checks.push(match on_path("Xvfb") {
            Some(path) => Check::ok("xvfb", format!("{}: the agent's browser runs headed", path.display())),
            None => Check::failed(
                "xvfb",
                "missing",
                "no Xvfb: the agent's browser runs headless, where Google sign-in fails; install the xvfb package",
            ),
        });
    }
    checks
}

async fn gateway(target: &Target) -> (Check, Option<Check>, Option<Check>) {
    let name = format!("{}:{}", target.host, target.port);
    let addrs = match target.host.parse::<IpAddr>() {
        Ok(ip) => Ok(vec![SocketAddr::new(ip, target.port)]),
        Err(_) => match tokio::time::timeout(WITHIN, tokio::net::lookup_host(&name)).await {
            Ok(Ok(addrs)) => Ok(addrs.collect::<Vec<_>>()),
            Ok(Err(e)) => Err(Check::failed(
                "dns_gateway",
                "dns",
                format!("{}: {e}", target.host),
            )),
            Err(_) => Err(Check::failed(
                "dns_gateway",
                "timed_out",
                format!("{}: no answer in {}s", target.host, WITHIN.as_secs()),
            )),
        },
    };
    let addrs = match addrs {
        Ok(addrs) if !addrs.is_empty() => addrs,
        Ok(_) => {
            let none = Check::failed("dns_gateway", "dns", format!("{}: no address", target.host));
            return (none, None, None);
        }
        Err(failed) => return (failed, None, None),
    };
    let listed: Vec<String> = addrs.iter().map(|a| a.ip().to_string()).collect();
    let dns = Check::ok(
        "dns_gateway",
        format!("{} → {}", target.host, listed.join(", ")),
    );
    let started = Instant::now();
    let tcp = match tokio::time::timeout(WITHIN, TcpStream::connect(&addrs[..])).await {
        Ok(Ok(_)) => Check::ok(
            "tcp_gateway",
            format!("{name}: connected in {} ms", started.elapsed().as_millis()),
        ),
        Ok(Err(e)) => Check::failed("tcp_gateway", io_failure(&e), format!("{name}: {e}")),
        Err(_) => Check::failed(
            "tcp_gateway",
            "timed_out",
            format!("{name}: timed out after {}s", WITHIN.as_secs()),
        ),
    };
    if !tcp.passed() {
        return (dns, Some(tcp), None);
    }
    let host_key = host_key(&addrs, &target.pin).await;
    (dns, Some(tcp), Some(host_key))
}

/// Whether the gateway shows the host key the pairing pinned, which a
/// network that intercepts SSH would not.
async fn host_key(addrs: &[SocketAddr], pin: &PublicKey) -> Check {
    const NAME: &str = "gateway_host_key";
    // The tunnel's own handler and stream, so this adds no copy of the SSH
    // client to the binary.
    let tried = tokio::time::timeout(WITHIN, async {
        let socket = TcpStream::connect(addrs).await?;
        let socket = WriteWatch::new(socket, WITHIN);
        // What the tunnel itself negotiates, so a gateway it could not agree
        // with fails here too.
        let config = Arc::new(client::Config {
            preferred: crate::server::preferred(),
            ..Default::default()
        });
        client::connect_stream(config, socket, Pinned::new(pin.clone())).await
    })
    .await;
    let e = match tried {
        // Past the key exchange, so the key was the pinned one.
        Ok(Ok(_)) => return Check::ok(NAME, "the gateway's key matches the pairing"),
        Ok(Err(e)) => e,
        Err(_) => return Check::failed(NAME, "timed_out", "no key shown in time"),
    };
    if matches!(e.downcast_ref(), Some(russh::Error::UnknownKey)) {
        return Check::failed(
            NAME,
            "mismatch",
            "the gateway showed another key than the pairing pinned; something on the network may intercept it",
        );
    }
    let failure = e
        .chain()
        .find_map(|cause| cause.downcast_ref::<io::Error>())
        .map_or("reset", io_failure);
    Check::failed(NAME, failure, format!("the connection broke off: {e:#}"))
}

/// Whether HTTPS reaches the deployment, and its clock against this one.
async fn api(api: Option<&str>) -> (Option<Check>, Option<Check>) {
    let Some(api) = api else {
        return (None, None);
    };
    let root = api.strip_suffix("/api/v1").unwrap_or(api);
    let url = format!("{root}/health");
    let host = crate::address::host(&url).to_string();
    let started = Instant::now();
    let answered = http::blocking(move || {
        let mut response = http::agent(&url, WITHIN, Redirects::Follow)
            .get(&url)
            .call()?;
        let date = response
            .headers()
            .get("date")
            .and_then(|d| d.to_str().ok())
            .and_then(clock::parse_http_date);
        let status = response.status().as_u16();
        let degraded = status == 503
            && response
                .body_mut()
                .with_config()
                .limit(64 * 1024)
                .read_to_string()
                .is_ok_and(|body| ours(&body));
        Ok::<_, ureq::Error>((status, degraded, date, SystemTime::now()))
    })
    .await;
    let took = started.elapsed().as_millis();
    let (status, degraded, date, here) = match answered {
        Ok(Ok(answer)) => answer,
        Ok(Err(e)) => {
            let check = Check::failed("https_api", http_failure(&e), format!("{host}: {e}"));
            return (Some(check), None);
        }
        Err(e) => {
            let check = Check::failed("https_api", "reset", format!("{host}: {e}"));
            return (Some(check), None);
        }
    };
    let https = if (200..300).contains(&status) {
        Check::ok("https_api", format!("{host}: {status} in {took} ms"))
    } else if degraded {
        // The server itself answered; one of its own parts being down is
        // nothing this machine's connection can change.
        Check::ok(
            "https_api",
            format!("{host}: answered, degraded, in {took} ms"),
        )
    } else {
        Check::failed(
            "https_api",
            format!("http_{status}"),
            format!("{host}: {status}"),
        )
    };
    (Some(https), date.map(|there| clock_check(there, here)))
}

/// Whether a 503 is the deployment's own health answer, which names its
/// service, rather than a proxy's for a server it could not reach.
fn ours(body: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(body)
        .is_ok_and(|v| v.get("service").and_then(|s| s.as_str()).is_some())
}

fn clock_check(there: SystemTime, here: SystemTime) -> Check {
    let (skew, ahead) = match here.duration_since(there) {
        Ok(ahead) => (ahead, "ahead of"),
        Err(e) => (e.duration(), "behind"),
    };
    let note = format!("{} {ahead} the deployment's", clock::human(skew));
    if skew > SKEW_LIMIT {
        Check::failed(
            "clock",
            "skew",
            format!("{note}; set the time automatically"),
        )
    } else {
        Check::ok("clock", note)
    }
}

fn service(serving: Serving) -> Check {
    match serving {
        Serving::Here if supervised() => Check::ok("service", "started by the service manager"),
        Serving::Here => Check::failed(
            "service",
            "missing",
            "started by hand; nothing restarts it if it stops",
        ),
        Serving::Folder(dir) => match running(dir) {
            Some(pid) => Check::ok(
                "service",
                format!("a helper (pid {pid}) serves this folder"),
            ),
            None => Check::failed("service", "missing", "no helper is running for this folder"),
        },
    }
}

/// Whether a service manager started this process and will restart it:
/// launchd started it as a job, which names its label, or systemd set the
/// unit's invocation id. A process a shell left behind also has launchd for
/// its parent, but a label of `0` or none.
fn supervised() -> bool {
    let launchd = unsafe { libc::getppid() } == 1
        && std::env::var("XPC_SERVICE_NAME").is_ok_and(|label| !label.is_empty() && label != "0");
    launchd || std::env::var_os("INVOCATION_ID").is_some()
}

/// The pid of the helper serving `dir`, read from its `state`, if it runs.
pub fn running(dir: &Path) -> Option<u32> {
    let written = State::read(dir)?;
    let pid = written.pid;
    let stopped = written.state.connection == Connection::Stopped;
    // Signal 0 asks only whether the process is there.
    let alive = pid > 1 && unsafe { libc::kill(pid as libc::pid_t, 0) } == 0;
    (alive && !stopped).then_some(pid)
}

fn on_path(name: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    std::env::split_paths(&path)
        .chain([PathBuf::from("/usr/bin")])
        .map(|dir| dir.join(name))
        .find(|candidate| candidate.is_file())
}

/// The kind of a failure to connect, from the OS's word for it.
pub fn io_failure(e: &io::Error) -> &'static str {
    use io::ErrorKind::*;
    match e.kind() {
        TimedOut | WouldBlock => "timed_out",
        ConnectionReset | ConnectionAborted | BrokenPipe | UnexpectedEof => "reset",
        // Refused, unreachable, or anything else the network said no with.
        _ => "refused",
    }
}

pub fn http_failure(e: &ureq::Error) -> String {
    match e {
        ureq::Error::StatusCode(status) => format!("http_{status}"),
        ureq::Error::Timeout(_) => "timed_out".into(),
        ureq::Error::HostNotFound => "dns".into(),
        ureq::Error::Tls(_) | ureq::Error::Rustls(_) | ureq::Error::Pem(_) => "tls".into(),
        ureq::Error::Io(e) => io_failure(e).into(),
        ureq::Error::Protocol(_) | ureq::Error::BodyStalled => "reset".into(),
        _ => "refused".into(),
    }
}

/// `langalpha-helper doctor`: every check, for a person. The exit status says
/// whether all passed.
pub async fn print(dir: &Path) -> Result<bool> {
    let paired = Paired::load(dir)?;
    let target = paired.as_ref().map(Target::of).transpose()?;
    match &paired {
        None => println!("This folder is not paired; only this machine's checks run.\n"),
        Some(paired) if paired.api.is_none() => println!(
            "This pairing predates the helper keeping its deployment's address, \
             which it learns the next time its tunnel connects; until then HTTPS \
             goes unchecked.\n"
        ),
        Some(_) => {}
    }
    let api = paired.as_ref().and_then(|paired| paired.api.as_deref());
    let checks = run(target.as_ref(), api, Serving::Folder(dir)).await;
    let width = checks.iter().map(|c| c.name.len()).max().unwrap_or(0);
    for check in &checks {
        match &check.failure {
            None => println!("✓ {:width$}  {}", check.name, check.note),
            Some(kind) => println!("✗ {:width$}  {kind}: {}", check.name, check.note),
        }
    }
    Ok(checks.iter().all(Check::passed))
}

#[cfg(test)]
mod tests {
    use super::*;

    use russh::keys::{Algorithm, PrivateKey};
    use tokio::net::TcpListener;

    use crate::fake_gateway::FakeGateway;

    #[test]
    fn names_each_failure_by_its_kind() {
        let kind = |kind| io_failure(&io::Error::from(kind));
        assert_eq!(kind(io::ErrorKind::ConnectionRefused), "refused");
        assert_eq!(kind(io::ErrorKind::ConnectionReset), "reset");
        assert_eq!(kind(io::ErrorKind::TimedOut), "timed_out");
        assert_eq!(kind(io::ErrorKind::HostUnreachable), "refused");
        assert_eq!(http_failure(&ureq::Error::HostNotFound), "dns");
        assert_eq!(http_failure(&ureq::Error::StatusCode(502)), "http_502");
        assert_eq!(http_failure(&ureq::Error::Tls("bad certificate")), "tls");
    }

    #[test]
    fn a_503_is_the_servers_own_only_when_its_body_names_the_service() {
        assert!(ours(r#"{"status":"unhealthy","service":"langalpha"}"#));
        assert!(!ours("<html>503 Service Unavailable</html>"));
        assert!(!ours(r#"{"error":"no upstream"}"#));
    }

    #[test]
    fn a_clock_far_from_the_deployments_fails() {
        let there = SystemTime::now();
        assert!(clock_check(there, there + Duration::from_secs(30)).passed());
        let ahead = clock_check(there, there + Duration::from_secs(400));
        assert_eq!(ahead.failure.as_deref(), Some("skew"));
        let behind = clock_check(there + Duration::from_secs(400), there);
        assert_eq!(behind.failure.as_deref(), Some("skew"));
    }

    /// A gateway on loopback showing `key`, and a target pinning `pin`.
    async fn gateway(key: PrivateKey, pin: PublicKey) -> Result<Target> {
        let tunnel = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
        let fake = FakeGateway {
            host_key: key,
            ..FakeGateway::new(tunnel.public_key().clone())
        };
        Ok(fake.listen().await?.target(pin))
    }

    #[tokio::test]
    async fn checks_the_gateway_the_pairing_pinned() -> Result<()> {
        let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
        let target = gateway(key.clone(), key.public_key().clone()).await?;
        let checks = run(Some(&target), None, Serving::Here).await;
        let named = |name| checks.iter().find(|c| c.name == name).cloned();
        assert!(named("dns_gateway").is_some_and(|c| c.passed()));
        assert!(named("tcp_gateway").is_some_and(|c| c.passed()));
        assert!(named("gateway_host_key").is_some_and(|c| c.passed()));
        // No API kept, so nothing to ask it or set the clock by.
        assert!(named("https_api").is_none() && named("clock").is_none());
        Ok(())
    }

    #[tokio::test]
    async fn fails_a_gateway_showing_another_key() -> Result<()> {
        let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
        let other = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
        let target = gateway(key, other.public_key().clone()).await?;
        let checks = run(Some(&target), None, Serving::Here).await;
        let host_key = checks.iter().find(|c| c.name == "gateway_host_key");
        assert_eq!(
            host_key.and_then(|c| c.failure.as_deref()),
            Some("mismatch")
        );
        Ok(())
    }

    #[tokio::test]
    async fn leaves_out_what_a_closed_port_makes_moot() -> Result<()> {
        let closed = TcpListener::bind("127.0.0.1:0").await?;
        let port = closed.local_addr()?.port();
        drop(closed);
        let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
        let target = Target {
            host: "127.0.0.1".into(),
            port,
            pin: key.public_key().clone(),
        };
        let checks = run(Some(&target), None, Serving::Here).await;
        let names: Vec<&str> = checks.iter().map(|c| c.name.as_ref()).collect();
        assert_eq!(&names[..2], ["dns_gateway", "tcp_gateway"]);
        assert_eq!(checks[1].failure.as_deref(), Some("refused"));
        assert!(!names.contains(&"gateway_host_key"));
        Ok(())
    }
}
