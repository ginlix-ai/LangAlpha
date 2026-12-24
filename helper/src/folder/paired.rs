//! What a pairing leaves: the tunnel, the gateway's pin and the deployment's
//! key line, with what the gateway told of the computer since.

use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::time::SystemTime;

use anyhow::{Context, Result, bail};
use russh::keys::PublicKey;

use super::{PAIRED, field, put, required, take_up_next};
use crate::{clock, keys};

/// 0.6.0 used the direct host and a different path. Keep that wire format
/// separate so an older helper never tries a split route on the wrong host.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum WebSocket {
    #[default]
    Disabled,
    Gateway,
    Edge(String),
}

impl WebSocket {
    /// The route the deployment offers, by the two words a pairing's answer
    /// and the gateway's `settings` both use for it; None when neither offers one.
    pub fn offered(
        gateway_wss: Option<&str>,
        gateway_wss_host: Option<&str>,
    ) -> Result<Option<Self>> {
        if let Some(host) = gateway_wss_host {
            // A DNS name only. The scheme, port and path belong to the helper.
            if gateway_wss.is_some()
                || host.len() > 253
                || !host.split('.').all(|label| {
                    (1..=63).contains(&label.len())
                        && !label.starts_with('-')
                        && !label.ends_with('-')
                        && label
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                })
                || !host
                    .rsplit('.')
                    .next()
                    .is_some_and(|last| last.bytes().any(|b| b.is_ascii_alphabetic()))
            {
                bail!("invalid gateway_wss_host");
            }
            return Ok(Some(Self::Edge(host.into())));
        }
        Ok((gateway_wss == Some("1")).then_some(Self::Gateway))
    }

    fn parse(text: &str) -> Result<Self> {
        let offered = Self::offered(field(text, "gateway_wss"), field(text, "gateway_wss_host"))?;
        Ok(offered.unwrap_or_default())
    }
}

/// The computer's choices the helper acts on and how it reaches its
/// deployment, as the pairing left them and the gateway tells them since.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Settings {
    /// The deployment's API as `https://host/api/v1`, where the failure report
    /// goes and what diagnostics check. None for a pairing made before the
    /// helper kept it, until its gateway tells it.
    pub api: Option<String>,
    /// Whether the computer's owner asked for the machine to be kept awake:
    /// kept so a restart acts on it before the gateway is reached again, and
    /// gone with the pairing, so another computer never inherits it. None
    /// until told.
    pub keep_awake: Option<bool>,
    /// The route the next login falls back to when direct SSH does not get
    /// through. One told while the tunnel is up never drops it.
    pub websocket: WebSocket,
}

/// What a pairing leaves: the tunnel the deployment set up and the key it logs
/// in with. One file, replaced whole and only once a pairing fully succeeded,
/// so a pairing that fails leaves the machine as it was.
#[derive(Clone, Debug, PartialEq)]
pub struct Paired {
    pub tunnel_id: String,
    pub gateway_host: String,
    pub gateway_port: u16,
    /// The gateway's `known_hosts` line, as the deployment gave it.
    pub gateway_pin: String,
    /// The deployment's `authorized_keys` line, as it gave it.
    pub authorized_key: String,
    pub settings: Settings,
    /// When the gateway said the deployment removed this machine: kept so a
    /// restart waits for a new pairing rather than log in again and be
    /// refused for good.
    pub removed: Option<SystemTime>,
}

/// Where the gateway is and the key it shows: what a login dials and doctor
/// checks.
#[derive(Clone)]
pub struct Target {
    pub host: String,
    pub port: u16,
    pub pin: PublicKey,
    pub websocket: WebSocket,
}

impl Paired {
    /// From the deployment's answer to `/tunnel`, whose words the record keeps,
    /// and the key line it logs in with.
    pub fn new(answer: &str, authorized_key: String) -> Result<Self> {
        let paired = Self {
            tunnel_id: required(answer, "tunnel_id")?.into(),
            gateway_host: required(answer, "gateway_host")?.into(),
            gateway_port: required(answer, "gateway_port")?
                .parse()
                .context("gateway_port")?,
            gateway_pin: required(answer, "known_hosts")?.into(),
            authorized_key,
            settings: Settings {
                websocket: WebSocket::parse(answer)?,
                ..Default::default()
            },
            removed: None,
        };
        // These go into a login and a host name, so nothing else may.
        for (name, value) in [
            ("tunnel_id", &paired.tunnel_id),
            ("gateway_host", &paired.gateway_host),
        ] {
            if !value
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || ".:-".contains(c))
            {
                bail!("{name} has characters it cannot use");
            }
        }
        paired.gateway_key()?;
        paired.authorized()?;
        Ok(paired)
    }

    /// The record the folder holds, if it was ever paired.
    pub fn load(dir: &Path) -> Result<Option<Self>> {
        let path = dir.join(PAIRED);
        let text = match fs::read_to_string(&path) {
            Ok(text) => text,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        };
        Self::parse(&text)
            .map(Some)
            .with_context(|| format!("reading {}", path.display()))
    }

    pub fn save(&self, dir: &Path) -> Result<()> {
        put(&dir.join(PAIRED), &self.render())
    }

    /// Writes this over the folder's record of the same tunnel, one that landed
    /// but could not be moved in yet ([`Identity::adopt`]) moved in first.
    /// Not while a pairing runs, which writes there too.
    ///
    /// [`Identity::adopt`]: super::Identity::adopt
    pub fn update(&self, dir: &Path) -> Result<()> {
        take_up_next(dir)?;
        match Self::load(dir)? {
            Some(folder) if folder.tunnel_id == self.tunnel_id => self.save(dir),
            _ => bail!("the folder holds another pairing"),
        }
    }

    fn parse(text: &str) -> Result<Self> {
        let mut paired = Self::new(text, required(text, "authorized_key")?.into())?;
        paired.settings.keep_awake = field(text, "keep_awake").and_then(|on| on.parse().ok());
        // Only conveniences: an unusable API means no failure report.
        Ok(Self {
            removed: field(text, "removed").and_then(clock::parse_iso),
            ..paired.with_api(field(text, "api"))
        })
    }

    /// With the API at `api`, if it is a URL it can use.
    pub fn with_api(mut self, api: Option<&str>) -> Self {
        self.settings.api = api.filter(|api| usable_api(api)).map(String::from);
        self
    }

    fn render(&self) -> String {
        let wss = match &self.settings.websocket {
            WebSocket::Disabled => String::new(),
            WebSocket::Gateway => "gateway_wss=1\n".into(),
            WebSocket::Edge(host) => format!("gateway_wss_host={host}\n"),
        };
        let api = self
            .settings
            .api
            .as_ref()
            .map_or(String::new(), |api| format!("api={api}\n"));
        let keep_awake = self
            .settings
            .keep_awake
            .map_or(String::new(), |on| format!("keep_awake={on}\n"));
        let removed = self
            .removed
            .map_or(String::new(), |at| format!("removed={}\n", clock::iso(at)));
        format!(
            "tunnel_id={}\ngateway_host={}\ngateway_port={}\nknown_hosts={}\nauthorized_key={}\n{wss}{api}{keep_awake}{removed}",
            self.tunnel_id,
            self.gateway_host,
            self.gateway_port,
            self.gateway_pin,
            self.authorized_key,
        )
    }

    pub fn target(&self) -> Result<Target> {
        Ok(Target {
            host: self.gateway_host.clone(),
            port: self.gateway_port,
            pin: self.gateway_key()?,
            websocket: self.settings.websocket.clone(),
        })
    }

    pub fn gateway_key(&self) -> Result<PublicKey> {
        keys::key_in_line(&self.gateway_pin).context("the gateway's pin holds no key")
    }

    pub fn authorized(&self) -> Result<PublicKey> {
        keys::key_in_line(&self.authorized_key).context("the deployment's key line holds no key")
    }
}

/// Whether `api` is a deployment's API the helper can ask.
pub fn usable_api(api: &str) -> bool {
    (api.starts_with("https://") || api.starts_with("http://"))
        && !api.chars().any(char::is_whitespace)
}

/// Whether a gateway may move a pairing whose API is `kept` to `told`. Over
/// https it may: the API proves its name. Plain http is taken only for the
/// scheme and host the pairing already names, as a deployment in development
/// tells it, or a gateway could move a pairing made over https into the clear,
/// or to a host of its own choosing.
pub fn may_tell_api(kept: Option<&str>, told: &str) -> bool {
    usable_api(told)
        && (told.starts_with("https://")
            || kept
                .and_then(scheme_and_host)
                .is_some_and(|kept| scheme_and_host(told) == Some(kept)))
}

/// The scheme and host of a URL, lower case, past any user and without the
/// port.
fn scheme_and_host(url: &str) -> Option<(String, String)> {
    let (scheme, rest) = url.split_once("://")?;
    let authority = rest.split(['/', '?', '#']).next()?;
    let host = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    let host = match host.strip_prefix('[') {
        Some(v6) => v6.split(']').next()?,
        None => host.split(':').next()?,
    };
    Some((scheme.to_ascii_lowercase(), host.to_ascii_lowercase()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::folder::tests::{key_line, paired};

    #[test]
    fn separate_websocket_host_survives_updates_without_changing_ssh_identity() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let original = paired("7c9e6679-7425-40de-944b-e07fc1f90ae7")?;
        let mut record = Paired::parse(&format!(
            "{}gateway_wss_host=api.example.org\n",
            original.render()
        ))?;
        record.settings.keep_awake = Some(true);
        record.save(dir.path())?;
        assert!(!record.render().contains("gateway_wss=1"));
        let target = Paired::load(dir.path())?.unwrap().target()?;
        assert_eq!(target.websocket, WebSocket::Edge("api.example.org".into()));
        assert_eq!(target.host, original.gateway_host);
        assert_eq!(target.pin, original.gateway_key()?);
        Ok(())
    }

    #[test]
    fn rejects_ambiguous_or_malformed_websocket_hosts() {
        for host in [
            "https://example.org",
            "user@example.org",
            "a.b:443",
            "a..b",
            "-a.b",
            "127.0.0.1",
            "api.123",
            "a.b/extra",
            "a.b\ngateway_wss=1",
        ] {
            assert!(WebSocket::parse(&format!("gateway_wss_host={host}")).is_err());
        }
    }

    #[test]
    fn keeps_the_paired_record_whole() -> Result<()> {
        let answer = format!(
            "tunnel_id=7c9e6679-7425-40de-944b-e07fc1f90ae7\ngateway_host=gw.example.com\n\
             gateway_port=2222\nknown_hosts=[gw.example.com]:2222 {}\n",
            key_line(),
        );
        // As the deployment words it, options with `=` of their own included.
        let authorized = format!(
            "from=\"192.0.2.0/24,127.0.0.1,::1\",no-agent-forwarding,no-X11-forwarding {}",
            key_line(),
        );
        let paired = Paired::new(&answer, authorized)?;
        assert_eq!(paired.gateway_port, 2222);

        let dir = tempfile::tempdir()?;
        assert_eq!(Paired::load(dir.path())?, None);
        paired.save(dir.path())?;
        assert_eq!(Paired::load(dir.path())?, Some(paired.clone()));
        // The API the pairing ran against, kept when there was one.
        let paired = paired.with_api(Some("https://example.com/api/v1"));
        paired.save(dir.path())?;
        assert_eq!(Paired::load(dir.path())?, Some(paired.clone()));
        assert_eq!(paired.clone().with_api(Some("ftp://x")).settings.api, None);
        Ok(())
    }

    #[test]
    fn keeps_what_the_gateway_told_of_the_computer() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut record = paired("7c9e6679-7425-40de-944b-e07fc1f90ae7")?;
        record.settings.websocket = WebSocket::Gateway;
        record.settings.keep_awake = Some(false);
        record.save(dir.path())?;
        assert_eq!(Paired::load(dir.path())?, Some(record.clone()));
        let mut told = record.with_api(Some("https://app.example.com/api/v1"));
        told.settings.keep_awake = Some(true);
        told.save(dir.path())?;
        assert_eq!(Paired::load(dir.path())?, Some(told.clone()));
        let removed = Paired {
            removed: clock::parse_iso("2026-12-08T13:50:02Z"),
            ..told
        };
        removed.save(dir.path())?;
        assert_eq!(Paired::load(dir.path())?, Some(removed));
        Ok(())
    }

    #[test]
    fn takes_an_api_told_over_https_or_for_the_host_it_names() {
        let kept = Some("http://localhost:8000/api/v1");
        assert!(may_tell_api(kept, "https://app.example.com/api/v1"));
        assert!(may_tell_api(None, "https://app.example.com/api/v1"));
        assert!(may_tell_api(kept, "http://LOCALHOST/api/v2"));
        assert!(!may_tell_api(kept, "http://evil.example/api/v1"));
        assert!(!may_tell_api(
            kept,
            "http://evil.example@localhost.evil/api/v1"
        ));
        assert!(!may_tell_api(None, "http://localhost:8000/api/v1"));
        // Never from https into the clear, even on the same host.
        let kept = Some("https://app.example.com/api/v1");
        assert!(!may_tell_api(kept, "http://app.example.com/api/v1"));
        assert!(!may_tell_api(kept, "ftp://app.example.com/api/v1"));
        let kept = Some("http://[::1]:8000/api/v1");
        assert!(may_tell_api(kept, "http://[::1]:9000/api/v1"));
        assert!(!may_tell_api(kept, "http://[::2]:8000/api/v1"));
    }

    #[test]
    fn refuses_a_tunnel_it_cannot_use() {
        let pin = format!("known_hosts=gw {}", key_line());
        let authorized = key_line();
        let bad = [
            format!("tunnel_id=a b\ngateway_host=gw\ngateway_port=22\n{pin}"),
            format!("tunnel_id=t\ngateway_host=gw;x\ngateway_port=22\n{pin}"),
            format!("tunnel_id=t\ngateway_host=gw\ngateway_port=70000\n{pin}"),
            "tunnel_id=t\ngateway_host=gw\ngateway_port=22\nknown_hosts=gw".into(),
            "tunnel_id=t\ngateway_host=gw\ngateway_port=22".into(),
        ];
        for answer in bad {
            assert!(
                Paired::new(&answer, authorized.clone()).is_err(),
                "{answer}"
            );
        }
        let answer = format!("tunnel_id=t\ngateway_host=gw\ngateway_port=22\n{pin}");
        assert!(Paired::new(&answer, "not a key".into()).is_err());
    }
}
