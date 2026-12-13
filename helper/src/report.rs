//! The failure report. The control channel rides the tunnel, so it says
//! nothing when the tunnel cannot come up, which is the case people get stuck
//! on. Then the helper tells the deployment's API instead, over HTTPS, once
//! the tunnel has failed for 2 minutes and at most every 10 while it keeps
//! failing: doctor's checks, the attempts and the last error, signed with the
//! tunnel's own key, which the server knows the tunnel by. The request is
//! fixed by example in `contract/report`.

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Result, bail};
use data_encoding::{BASE64, HEXLOWER};
use russh::keys::PrivateKey;
use russh::keys::signature::Signer;
use russh::keys::ssh_key::Signature;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tracing::{info, warn};

use crate::clock;
use crate::doctor::{self, Check, Serving};
use crate::failure::Failure;
use crate::folder::ReportOutcome;
use crate::http::{self, Redirects};
use crate::tunnel::{Gateway, Link};

const FIRST: Duration = Duration::from_secs(120);
const EVERY: Duration = Duration::from_secs(600);
// The last error as the report carries it, well inside the server's 16 KiB.
const ERROR_LIMIT: usize = 500;
const WITHIN: Duration = Duration::from_secs(15);

/// The report's body.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Report {
    version: String,
    os: String,
    failing_since: String,
    attempts: u32,
    last_error: Option<String>,
    checks: Vec<Check>,
}

/// What became of a report.
#[derive(Debug, PartialEq)]
enum Sent {
    Posted,
    /// Not sent: the spell of failing it was for ended while its checks ran.
    Moot,
}

/// Reports the tunnel `gateway` holds, as `link` says it stands, to the API
/// at `api`, unless the spell of failing it is for has ended by the time its
/// checks are done, as `seen` then says: a report of a spell gone stale
/// would stand over what the machine said since, such as going to sleep.
async fn send(
    gateway: &Gateway,
    api: &str,
    link: &Link,
    seen: &watch::Receiver<Link>,
) -> Result<Sent> {
    let Some(since) = link.failing_since() else {
        bail!("the tunnel is not failing");
    };
    let body = Report {
        version: env!("CARGO_PKG_VERSION").into(),
        os: std::env::consts::OS.into(),
        failing_since: clock::iso(since.wall),
        attempts: link.attempts,
        last_error: link
            .last_error
            .as_deref()
            .map(|e| e.chars().take(ERROR_LIMIT).collect()),
        checks: doctor::run(Some(gateway.target()), Some(api), Serving::Here).await,
    };
    if seen.borrow().failing_since() != Some(since) {
        return Ok(Sent::Moot);
    }
    let body = serde_json::to_string(&body)?;
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let tunnel_id = gateway.tunnel_id();
    let signature = sign(gateway.key(), tunnel_id, timestamp, body.as_bytes())?;
    let url = format!("{api}/computers/ssh/tunnels/{tunnel_id}/report");
    let status = http::blocking(move || {
        // A signed body goes only where the pairing said.
        let response = http::agent(&url, WITHIN, Redirects::Refuse)
            .post(&url)
            .header("Content-Type", "application/json")
            .header("X-Helper-Timestamp", timestamp.to_string())
            .header("X-Helper-Signature", signature)
            .send(body.as_bytes())
            .map_err(|e| anyhow::anyhow!("{}: {e}", Failure::of_http(&e)))?;
        anyhow::Ok(response.status().as_u16())
    })
    .await??;
    if !(200..300).contains(&status) {
        bail!("{}", Failure::Http(status));
    }
    Ok(Sent::Posted)
}

/// The signature `contract/report` asks for: of the tunnel id, the Unix
/// timestamp and the body's SHA-256 in lowercase hex, one per line, by the
/// tunnel's key, as SSH encodes it for the key's type (an older folder's
/// Ed25519, or the P-384 a pairing makes now), in standard base64.
fn sign(key: &PrivateKey, tunnel_id: &str, timestamp: u64, body: &[u8]) -> Result<String> {
    let digest = HEXLOWER.encode(&Sha256::digest(body));
    let message = format!("{tunnel_id}\n{timestamp}\n{digest}");
    let signature: Signature = key.try_sign(message.as_bytes())?;
    Ok(BASE64.encode(signature.as_bytes()))
}

/// Reports the tunnel `gateway` holds, as `link` says it stands, for as long
/// as it is held, to the API its settings name at the time, and says how
/// each report went through `outcome`. Only a tunnel down while its holder means to
/// bring it up is reported: not one asleep, stopping, refused or removed,
/// which the deployment already knows of or which are no failure. Nothing is
/// sent while no API is kept.
pub async fn watch(
    gateway: Arc<Gateway>,
    mut seen: watch::Receiver<Link>,
    outcome: watch::Sender<Option<ReportOutcome>>,
) {
    let mut settings = gateway.settings();
    let mut sent: Option<Instant> = None;
    loop {
        let now = seen.borrow_and_update().clone();
        let api = settings.borrow_and_update().api.clone();
        // A report sent before this spell of failing began counts for none.
        let due = now
            .failing_since()
            .map(|since| match sent.filter(|at| *at >= since.at) {
                Some(at) => at + EVERY,
                None => since.at + FIRST,
            });
        let report = async {
            match (due, api) {
                (Some(due), Some(api)) => {
                    tokio::time::sleep_until(due.into()).await;
                    api
                }
                _ => std::future::pending().await,
            }
        };
        tokio::select! {
            api = report => {
                sent = Some(Instant::now());
                let went = match send(&gateway, &api, &now, &seen).await {
                    Ok(Sent::Posted) => {
                        info!("Reported the failing tunnel to the deployment");
                        ReportOutcome::Sent(SystemTime::now())
                    }
                    Ok(Sent::Moot) => {
                        info!("Did not report the tunnel: it stopped failing meanwhile");
                        continue;
                    }
                    Err(e) => {
                        warn!("Could not report the failing tunnel: {e:#}");
                        ReportOutcome::Failed(SystemTime::now(), format!("{e:#}"))
                    }
                };
                outcome.send_replace(Some(went));
            }
            changed = seen.changed() => {
                if changed.is_err() {
                    return;
                }
            }
            // The gateway holds the sender, and this task the gateway.
            Ok(()) = settings.changed() => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    use russh::keys::Algorithm;
    use russh::keys::signature::Verifier;

    use super::*;
    use crate::folder::Paired;
    use crate::marker::RunFacts;
    use crate::power::PowerHub;
    use crate::tunnel::{Phase, Since};

    const TUNNEL: &str = "7c9e6679-7425-40de-944b-e07fc1f90ae7";
    const CONTRACT: &str = include_str!("../contract/report");

    #[test]
    fn signs_the_three_lines_the_contract_names() -> Result<()> {
        let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
        let body = br#"{"version":"0.2.0"}"#;
        let signed = sign(&key, TUNNEL, 1_765_202_531, body)?;

        let digest = HEXLOWER.encode(&Sha256::digest(body));
        let message = format!("{TUNNEL}\n1765202531\n{digest}");
        let raw = BASE64.decode(signed.as_bytes())?;
        assert_eq!(raw.len(), 64, "a raw ed25519 signature");
        let signature = Signature::new(Algorithm::Ed25519, raw)?;
        Verifier::verify(key.public_key(), message.as_bytes(), &signature)?;
        let tampered = format!("{message}x");
        assert!(Verifier::verify(key.public_key(), tampered.as_bytes(), &signature).is_err());
        Ok(())
    }

    #[test]
    fn signs_with_the_p384_key_a_pairing_makes() -> Result<()> {
        let key = PrivateKey::random(&mut rand::rng(), crate::folder::KEY_ALGORITHM)?;
        let body = br#"{"version":"0.2.0"}"#;
        let signed = sign(&key, TUNNEL, 1_765_202_531, body)?;

        let digest = HEXLOWER.encode(&Sha256::digest(body));
        let message = format!("{TUNNEL}\n1765202531\n{digest}");
        // SSH's ECDSA blob, r and s as mpints, which the server reads.
        let signature = Signature::new(
            crate::folder::KEY_ALGORITHM,
            BASE64.decode(signed.as_bytes())?,
        )?;
        Verifier::verify(key.public_key(), message.as_bytes(), &signature)?;
        Ok(())
    }

    /// A tunnel signing with `key` whose gateway's port is closed, as a
    /// blocked one would be.
    fn gateway(key: PrivateKey) -> Result<Gateway> {
        let gateway = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
        let line = gateway.public_key().to_openssh()?;
        let answer = format!(
            "tunnel_id={TUNNEL}\ngateway_host=127.0.0.1\ngateway_port=9\nknown_hosts=[127.0.0.1]:9 {line}"
        );
        let power = Arc::new(PowerHub::default());
        let facts = Arc::new(RunFacts::first());
        Gateway::new(&Paired::new(&answer, line)?, key, power, facts)
    }

    /// A deployment answering its report with `status`, and what it got.
    /// Doctor's `GET /health` before it is answered 200.
    fn deployment(status: u16) -> (String, std::thread::JoinHandle<(Vec<String>, String)>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let api = format!("http://{}/api/v1", listener.local_addr().unwrap());
        let got = std::thread::spawn(move || {
            loop {
                let (mut stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut head = Vec::new();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line.trim().is_empty() {
                        break;
                    }
                    head.push(line.trim().to_string());
                }
                if head[0].starts_with("GET /health ") {
                    write!(stream, "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n").unwrap();
                    continue;
                }
                let length: usize = head
                    .iter()
                    .find_map(|h| {
                        h.to_lowercase()
                            .strip_prefix("content-length: ")?
                            .parse()
                            .ok()
                    })
                    .unwrap();
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                write!(stream, "HTTP/1.1 {status} X\r\ncontent-length: 0\r\n\r\n").unwrap();
                return (head, String::from_utf8(body).unwrap());
            }
        });
        (api, got)
    }

    #[tokio::test]
    async fn posts_a_signed_report_as_the_contract_has_it() -> Result<()> {
        let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
        let (api, got) = deployment(202);
        let gateway = gateway(key.clone())?;
        let link = Link {
            attempts: 31,
            last_error: Some("connect to tunnel.example.com:2022 timed out".into()),
            ..Link::default()
        };
        let (_, seen) = watch::channel(link.clone());
        assert_eq!(send(&gateway, &api, &link, &seen).await?, Sent::Posted);

        let (head, body) = got.join().unwrap();
        assert_eq!(
            head[0],
            format!("POST /api/v1/computers/ssh/tunnels/{TUNNEL}/report HTTP/1.1")
        );
        let header = |name: &str| {
            head.iter()
                .find_map(|h| h.strip_prefix(&format!("{name}: ")))
                .unwrap()
                .to_string()
        };
        let timestamp = header("x-helper-timestamp");
        let digest = HEXLOWER.encode(&Sha256::digest(body.as_bytes()));
        let raw = BASE64.decode(header("x-helper-signature").as_bytes())?;
        Verifier::verify(
            key.public_key(),
            format!("{TUNNEL}\n{timestamp}\n{digest}").as_bytes(),
            &Signature::new(Algorithm::Ed25519, raw)?,
        )?;

        // Shaped as the contract's example, key for key.
        let example: serde_json::Value = serde_json::from_str(CONTRACT.lines().last().unwrap())?;
        let sent: serde_json::Value = serde_json::from_str(&body)?;
        let keys =
            |v: &serde_json::Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
        assert_eq!(keys(&sent), keys(&example));
        serde_json::from_value::<Report>(sent.clone())?;
        assert_eq!(sent["attempts"], 31);
        let tcp = sent["checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "tcp_gateway");
        assert_eq!(tcp.unwrap()["ok"], false);
        let https = sent["checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "https_api");
        assert_eq!(https.unwrap()["ok"], true);
        assert!(!body.contains("log_tail"));
        Ok(())
    }

    #[tokio::test]
    async fn a_refused_report_fails_with_its_status() -> Result<()> {
        let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
        let (api, _got) = deployment(401);
        let link = Link::default();
        let (_, seen) = watch::channel(link.clone());
        let e = send(&gateway(key)?, &api, &link, &seen).await;
        assert_eq!(format!("{:#}", e.unwrap_err()), "http_401");
        Ok(())
    }

    #[tokio::test]
    async fn a_spell_that_ended_while_its_checks_ran_is_not_reported() -> Result<()> {
        let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
        // Answers the checks' health probe; a report would be refused.
        let (api, _got) = deployment(401);
        let link = Link::default();
        let back = Link {
            phase: Phase::Up {
                since: Since::now(),
            },
            ..Link::default()
        };
        let (_, seen) = watch::channel(back);
        assert_eq!(send(&gateway(key)?, &api, &link, &seen).await?, Sent::Moot);
        Ok(())
    }

    #[test]
    fn the_contracts_body_is_one_it_sends() -> Result<()> {
        let example: serde_json::Value = serde_json::from_str(CONTRACT.lines().last().unwrap())?;
        let typed: Report = serde_json::from_value(example.clone())?;
        assert_eq!(serde_json::to_value(&typed)?, example);
        Ok(())
    }
}
