//! What the helper needs to reach its deployment, checked one thing at a time.
//! Each check has a fixed name and, when it fails, a fixed kind of failure,
//! never free text, so the same results travel in `diagnostics` and in the
//! failure report. Only a person running `doctor` sees the notes beside them,
//! which may name hosts and addresses.

use std::borrow::Cow;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use anyhow::Result;
use russh::client;
use russh::keys::PublicKey;
use serde::{Deserialize, Serialize};

use crate::failure::Failure;
use crate::folder::{Paired, Server, State, Target};
use crate::http::{self, Redirects};
use crate::keys::Pinned;
use crate::{clock, server, supervision, transport};

// Each network check's limit.
const WITHIN: Duration = Duration::from_secs(10);
// How far this machine's clock may be from the deployment's. The failure
// report is refused past 5 minutes; a minute leaves room for the Date
// header's whole seconds and the time in flight.
const SKEW_LIMIT: Duration = Duration::from_secs(60);

/// One check, as `diagnostics` and the failure report carry it: its name,
/// whether it passed, and if not, the kind of failure.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(into = "Sent", try_from = "Sent")]
pub struct Check {
    name: Cow<'static, str>,
    /// None when the check passed.
    failure: Option<Failure>,
    /// For a person: what was found or tried. Never sent.
    note: String,
}

impl Check {
    fn ok(name: &'static str, note: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            failure: None,
            note: note.into(),
        }
    }

    fn failed(name: &'static str, failure: Failure, note: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            failure: Some(failure),
            note: note.into(),
        }
    }

    #[cfg(test)]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[cfg(test)]
    pub fn failure(&self) -> Option<Failure> {
        self.failure
    }

    pub fn passed(&self) -> bool {
        self.failure.is_none()
    }
}

/// A check as it is sent, `ok` said beside the failure for readers that
/// look at that alone.
#[derive(Serialize, Deserialize)]
struct Sent {
    name: Cow<'static, str>,
    ok: bool,
    failure: Option<Failure>,
}

impl From<Check> for Sent {
    fn from(check: Check) -> Self {
        Self {
            ok: check.passed(),
            name: check.name,
            failure: check.failure,
        }
    }
}

impl TryFrom<Sent> for Check {
    type Error = &'static str;

    fn try_from(sent: Sent) -> Result<Self, Self::Error> {
        if sent.ok != sent.failure.is_none() {
            return Err("a check is ok exactly when it names no failure");
        }
        Ok(Self {
            name: sent.name,
            failure: sent.failure,
            note: String::new(),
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
        let (routes, host_key) = gateway;
        let (https, clock) = api;
        checks.extend(routes);
        checks.extend([https, host_key, clock].into_iter().flatten());
    }
    checks.push(service(serving));
    checks.push(match server::sftp_server() {
        Some(path) => Check::ok("sftp", path.display().to_string()),
        None => Check::failed(
            "sftp",
            Failure::Missing,
            "no sftp-server; install the openssh-server or openssh-sftp-server package",
        ),
    });
    #[cfg(target_os = "linux")]
    checks.push(if !Path::new("/usr/bin/Xvfb").is_file() {
        Check::failed("xvfb", Failure::Missing, "No system Xvfb. The browser can still run headless.")
    } else if crate::inventory::display_works().await {
        Check::ok("xvfb", "/usr/bin/Xvfb opened a display")
    } else {
        Check::failed("xvfb", Failure::Refused, "Xvfb could not start a display. Check the display socket directory or use headless mode.")
    });
    checks
}

/// How each route to the gateway went, and the key it showed on the one that
/// got through. The WebSocket route has a check of its own only when it failed
/// too, so neither cause hides the other.
async fn gateway(target: &Target) -> (Vec<Check>, Option<Check>) {
    // Let the real transport race decide first. A filtered direct DNS name
    // must not block the independent HTTPS route or delay its SSH handshake.
    let fallback = match &target.websocket {
        crate::folder::WebSocket::Edge(host) => host,
        _ => &target.host,
    };
    let started = Instant::now();
    let route = match transport::connect(target).await {
        Ok(route) => route,
        Err(e) => {
            let transport::Unreached { direct, websocket } = e;
            let (check, failure) = transport::failed_check(&direct);
            let (host, port) = (&target.host, target.port);
            let mut routes = Vec::new();
            if check != "dns_gateway" {
                routes.push(Check::ok("dns_gateway", format!("Resolved {host}")));
            }
            routes.push(Check::failed(
                check,
                failure,
                format!("{host}:{port}: {direct:#}"),
            ));
            routes.extend(websocket.map(|e| {
                Check::failed(
                    "wss_gateway",
                    transport::failure(&e),
                    format!("{fallback}:443: {e:#}"),
                )
            }));
            return (routes, None);
        }
    };
    let (host, port) = if route.websocket {
        (fallback, 443)
    } else {
        (&target.host, target.port)
    };
    let name = format!("{host}:{port}");
    let dns = Check::ok(
        "dns_gateway",
        match route.peer {
            Some(ip) => format!("{host} → {ip}"),
            None => format!("Resolved {host}"),
        },
    );
    let path = if route.websocket {
        "secure WebSocket on port 443"
    } else {
        "direct SSH"
    };
    let tcp = Check::ok(
        "tcp_gateway",
        format!(
            "{name}: connected via {path} in {} ms",
            started.elapsed().as_millis()
        ),
    );
    let host_key = host_key(route, &target.pin).await;
    (vec![dns, tcp], Some(host_key))
}

async fn host_key(route: transport::Connection, pin: &PublicKey) -> Check {
    const NAME: &str = "gateway_host_key";
    let tried = tokio::time::timeout(WITHIN, async {
        let socket = route.stream;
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
        Err(_) => return Check::failed(NAME, Failure::TimedOut, "no key shown in time"),
    };
    if matches!(e.downcast_ref(), Some(russh::Error::UnknownKey)) {
        return Check::failed(
            NAME,
            Failure::Mismatch,
            "the gateway showed another key than the pairing pinned; something on the network may intercept it",
        );
    }
    let failure = e
        .chain()
        .find_map(|cause| cause.downcast_ref::<io::Error>())
        .map_or(Failure::Reset, Failure::of_io);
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
            let check = Check::failed("https_api", Failure::of_http(&e), format!("{host}: {e}"));
            return (Some(check), None);
        }
        Err(e) => {
            let check = Check::failed("https_api", Failure::Reset, format!("{host}: {e}"));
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
            Failure::Http(status),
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
            Failure::Skew,
            format!("{note}; set the time automatically"),
        )
    } else {
        Check::ok("clock", note)
    }
}

fn service(serving: Serving) -> Check {
    served(match serving {
        Serving::Here => Some(Server {
            pid: std::process::id(),
            supervised: supervision::get(),
        }),
        Serving::Folder(dir) => State::read(dir).and_then(|written| written.serving()),
    })
}

/// The `service` check, from the helper serving the folder, if one does.
/// Whether a service manager started it is unknown when an older helper
/// wrote the `state` it was read from, which fails nothing.
fn served(server: Option<Server>) -> Check {
    let Some(Server { pid, supervised }) = server else {
        return Check::failed(
            "service",
            Failure::Missing,
            "no helper is running for this folder",
        );
    };
    match supervised {
        Some(false) => Check::failed(
            "service",
            Failure::Missing,
            format!(
                "a helper (pid {pid}) serves this folder, but it was started by hand; \
                 nothing restarts it if it stops"
            ),
        ),
        Some(true) => Check::ok(
            "service",
            format!("a helper (pid {pid}) serves this folder, started by the service manager"),
        ),
        None => Check::ok(
            "service",
            format!("a helper (pid {pid}) serves this folder"),
        ),
    }
}

/// `langalpha-helper doctor`: every check, for a person. The exit status says
/// whether all passed.
pub async fn print(dir: &Path) -> Result<bool> {
    let paired = Paired::load(dir)?;
    let target = paired.as_ref().map(Paired::target).transpose()?;
    match &paired {
        None => println!("This folder is not paired; only this machine's checks run.\n"),
        Some(paired) if paired.settings.api.is_none() => println!(
            "This pairing predates the helper keeping its deployment's address, \
             which it learns the next time its tunnel connects; until then HTTPS \
             goes unchecked.\n"
        ),
        Some(_) => {}
    }
    let api = paired
        .as_ref()
        .and_then(|paired| paired.settings.api.as_deref());
    let checks = run(target.as_ref(), api, Serving::Folder(dir)).await;
    let width = checks.iter().map(|c| c.name.len()).max().unwrap_or(0);
    for check in &checks {
        match check.failure {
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
    fn sends_ok_beside_the_failure_and_takes_none_that_disagree() {
        let failed = Check::failed("sftp", Failure::Missing, "a note never sent");
        assert_eq!(
            serde_json::to_string(&failed).unwrap(),
            r#"{"name":"sftp","ok":false,"failure":"missing"}"#
        );
        let read = |json| serde_json::from_str::<Check>(json);
        assert!(read(r#"{"name":"x","ok":true,"failure":"dns"}"#).is_err());
        assert!(read(r#"{"name":"x","ok":false,"failure":null}"#).is_err());
        assert!(read(r#"{"name":"x","ok":true,"failure":null}"#).is_ok_and(|c| c.passed()));
    }

    #[test]
    fn a_helper_started_by_hand_or_none_fails_the_service_check() {
        let server = |supervised| {
            Some(Server {
                pid: 4242,
                supervised,
            })
        };
        assert_eq!(served(None).failure(), Some(Failure::Missing));
        assert_eq!(
            served(server(Some(false))).failure(),
            Some(Failure::Missing)
        );
        assert!(served(server(Some(true))).passed());
        // An older helper wrote the state and did not say; nothing to fail on.
        assert!(served(server(None)).passed());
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
        assert_eq!(ahead.failure(), Some(Failure::Skew));
        let behind = clock_check(there + Duration::from_secs(400), there);
        assert_eq!(behind.failure(), Some(Failure::Skew));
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
        let named = |name| checks.iter().find(|c| c.name() == name).cloned();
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
        let mut target = gateway(key, other.public_key().clone()).await?;
        target.websocket = crate::folder::WebSocket::Gateway;
        let checks = run(Some(&target), None, Serving::Here).await;
        let host_key = checks.iter().find(|c| c.name() == "gateway_host_key");
        assert_eq!(host_key.and_then(Check::failure), Some(Failure::Mismatch));
        Ok(())
    }

    #[tokio::test]
    async fn says_what_each_route_failed_with() -> Result<()> {
        let closed = TcpListener::bind("127.0.0.1:0").await?;
        let port = closed.local_addr()?.port();
        drop(closed);
        let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
        let target = Target {
            host: "127.0.0.1".into(),
            port,
            // Fail the lookup locally, independent of DNS and captive portals.
            websocket: crate::folder::WebSocket::Edge("edge\0.invalid".into()),
            pin: key.public_key().clone(),
        };
        let (routes, key) = super::gateway(&target).await;
        let failed: Vec<_> = routes.iter().map(|c| (c.name(), c.failure())).collect();
        assert_eq!(
            failed,
            [
                ("dns_gateway", None),
                ("tcp_gateway", Some(Failure::Refused)),
                ("wss_gateway", Some(Failure::Dns)),
            ]
        );
        // Each names the host it tried, for the person running doctor.
        assert!(routes[1].note.contains(&target.host) && !routes[1].note.contains("edge"));
        assert!(routes[2].note.contains("edge") && !routes[2].note.contains(&target.host));
        assert!(key.is_none());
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
            websocket: crate::folder::WebSocket::Disabled,
            pin: key.public_key().clone(),
        };
        let checks = run(Some(&target), None, Serving::Here).await;
        let names: Vec<&str> = checks.iter().map(Check::name).collect();
        assert_eq!(&names[..2], ["dns_gateway", "tcp_gateway"]);
        assert_eq!(checks[1].failure(), Some(Failure::Refused));
        assert!(!names.contains(&"gateway_host_key"));
        Ok(())
    }
}
