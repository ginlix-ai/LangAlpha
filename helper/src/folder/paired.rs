//! What a pairing leaves: the tunnel, the gateway's pin and the deployment's
//! key line, with what the gateway told of the computer since.

use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use anyhow::{Context, Result, bail};
use russh::keys::PublicKey;

use super::{PAIRED, field, put, required};
use crate::keys;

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
    /// The deployment's API the pairing ran against, as `https://host/api/v1`,
    /// where the failure report goes. None for a pairing made before the
    /// helper kept it.
    pub api: Option<String>,
    /// Whether the computer's owner asked for the machine to be kept awake,
    /// as the gateway last told it: kept so a restart acts on it before the
    /// gateway is reached again, and gone with the pairing, so another
    /// computer never inherits it. None until told.
    pub keep_awake: Option<bool>,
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
            api: None,
            keep_awake: None,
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

    fn parse(text: &str) -> Result<Self> {
        let paired = Self::new(text, required(text, "authorized_key")?.into())?;
        // Only conveniences: an unusable API means no failure report.
        Ok(Self {
            keep_awake: field(text, "keep_awake").and_then(|on| on.parse().ok()),
            ..paired.with_api(field(text, "api"))
        })
    }

    /// With the API at `api`, if it is a URL it can use.
    pub fn with_api(self, api: Option<&str>) -> Self {
        Self {
            api: api.filter(|api| usable_api(api)).map(String::from),
            ..self
        }
    }

    fn render(&self) -> String {
        let api = self
            .api
            .as_ref()
            .map_or(String::new(), |api| format!("api={api}\n"));
        let keep_awake = self
            .keep_awake
            .map_or(String::new(), |on| format!("keep_awake={on}\n"));
        format!(
            "tunnel_id={}\ngateway_host={}\ngateway_port={}\nknown_hosts={}\nauthorized_key={}\n{api}{keep_awake}",
            self.tunnel_id,
            self.gateway_host,
            self.gateway_port,
            self.gateway_pin,
            self.authorized_key,
        )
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::folder::tests::{key_line, paired};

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
        assert_eq!(paired.clone().with_api(Some("ftp://x")).api, None);
        Ok(())
    }

    #[test]
    fn keeps_what_the_gateway_told_of_the_computer() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let record = Paired {
            keep_awake: Some(false),
            ..paired("7c9e6679-7425-40de-944b-e07fc1f90ae7")?
        };
        record.save(dir.path())?;
        assert_eq!(Paired::load(dir.path())?, Some(record.clone()));
        let told = Paired {
            keep_awake: Some(true),
            ..record.with_api(Some("https://app.example.com/api/v1"))
        };
        told.save(dir.path())?;
        assert_eq!(Paired::load(dir.path())?, Some(told));
        Ok(())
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
