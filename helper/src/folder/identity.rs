//! The keys of a pairing and the account they serve.

use std::fs::{self, DirBuilder};
use std::os::unix::fs::DirBuilderExt;
use std::path::Path;

use anyhow::{Context, Result};
use russh::keys::ssh_key::LineEnding;
use russh::keys::{HashAlg, PrivateKey};

use super::{HOST_KEY, KEY_ALGORITHM, NEXT, Paired, TUNNEL_KEY, put, take_up_next};
use crate::account::Account;
use crate::keys;

/// An account and the keys of one pairing.
pub struct Identity {
    pub account: Account,
    /// What the backend pins on first contact.
    pub host_key: PrivateKey,
    /// What the gateway knows the tunnel by.
    pub tunnel_key: PrivateKey,
}

impl Identity {
    /// The pairing the folder holds and the keys it was made with; None
    /// before any. Keys are made only for a pairing, so an unpaired folder
    /// holds none.
    pub fn load(dir: &Path) -> Result<Option<(Self, Paired)>> {
        let Some(paired) = Paired::load(dir)? else {
            return Ok(None);
        };
        let identity = Self {
            account: Account::current()?,
            host_key: read_key(&dir.join(HOST_KEY))?,
            tunnel_key: read_key(&dir.join(TUNNEL_KEY))?,
        };
        Ok(Some((identity, paired)))
    }

    /// Keys of a pairing's own, kept here until it lands. A pairing may be
    /// another account's than the folder's last: the gateway refuses one
    /// tunnel key to two, and a shared host key would have the deployment take
    /// the old pairing's computer for this one.
    pub fn fresh(account: Account) -> Result<Self> {
        Ok(Self {
            account,
            host_key: PrivateKey::random(&mut rand::rng(), KEY_ALGORITHM)?,
            tunnel_key: PrivateKey::random(&mut rand::rng(), KEY_ALGORITHM)?,
        })
    }

    /// Makes these keys and `paired` the folder's in place of what it held.
    /// All three are written aside first and moved in only once the last is
    /// down, so a crash leaves the folder on the old pairing or, from its next
    /// start, on this one, never on a mix of the two. Once the set is written
    /// whole the pairing has landed: a move that fails here is finished by the
    /// next start, so it is not a failure to report.
    pub fn adopt(&self, paired: &Paired, dir: &Path) -> Result<()> {
        let next = dir.join(NEXT);
        // An earlier pairing that landed but could not be moved in is moved
        // in first, and one that still cannot be keeps its place: it is the
        // folder's, and this one is refused rather than written over it.
        take_up_next(dir)?;
        DirBuilder::new()
            .mode(0o700)
            .create(&next)
            .with_context(|| format!("creating {}", next.display()))?;
        put(
            &next.join(HOST_KEY),
            &self.host_key.to_openssh(LineEnding::LF)?,
        )?;
        put(
            &next.join(TUNNEL_KEY),
            &self.tunnel_key.to_openssh(LineEnding::LF)?,
        )?;
        paired.save(&next)?;
        if let Err(e) = take_up_next(dir) {
            tracing::warn!("The new pairing is moved in at the next start: {e:#}");
        }
        Ok(())
    }

    /// The host key's fingerprint as the deployment shows it beside the
    /// computer.
    pub fn fingerprint(&self) -> String {
        self.host_key
            .public_key()
            .fingerprint(HashAlg::Sha256)
            .to_string()
    }

    pub fn host_key_line(&self) -> Result<String> {
        keys::public_line(&self.host_key)
    }

    pub fn tunnel_key_line(&self) -> Result<String> {
        keys::public_line(&self.tunnel_key)
    }
}

/// A key a pairing left, kept across restarts: a new host key would fail the
/// backend's pin, and a new tunnel key would be a tunnel the gateway does not
/// know.
fn read_key(path: &Path) -> Result<PrivateKey> {
    fs::read_to_string(path)
        .map_err(anyhow::Error::from)
        .and_then(|text| Ok(PrivateKey::from_openssh(&text)?))
        .with_context(|| format!("reading {}", path.display()))
}
