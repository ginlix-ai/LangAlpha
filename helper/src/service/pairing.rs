//! A pairing: made on the app's request, then held, with the tunnel it was
//! made for, until a newer one supersedes it.

use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::{info, warn};

use super::Run;
use crate::account::Account;
use crate::folder::{Identity, Paired, ReportOutcome, Settings, Wait};
use crate::pair::{self, PairError};
use crate::report;
use crate::server::Machine;
use crate::tunnel::{self, Gateway, Link, Phase, Since};
use crate::update::Hold;

/// A pairing held: the tunnel it was made for, and how that stands.
pub(super) struct Held {
    // As the folder has it: what the gateway told is taken in once written.
    pub(super) paired: Paired,
    pub(super) identity: Arc<Identity>,
    pub(super) link: watch::Receiver<Link>,
    // How the latest failure report went.
    pub(super) report: watch::Receiver<Option<ReportOutcome>>,
    // As the gateway last told them, the last ones once it is let go.
    pub(super) settings: watch::Receiver<Settings>,
    // None once the deployment removed this machine, for which nothing runs.
    pub(super) live: Option<Live>,
}

/// The tunnel and its reports, which stop when this is dropped.
pub(super) struct Live {
    pub(super) gateway: Arc<Gateway>,
    _tunnel: AbortOnDrop,
    _reports: AbortOnDrop,
}

/// A task that ends when its handle is dropped, which a `JoinHandle` alone
/// does not.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Held {
    pub(super) fn start(
        paired: Paired,
        identity: Arc<Identity>,
        dir: &Path,
        run: &Run,
    ) -> Result<Self> {
        if let Some(at) = paired.removed {
            info!("Not holding the tunnel: the deployment removed this machine");
            let removed = Link {
                phase: Phase::Waiting {
                    why: Wait::Removed,
                    since: Since::at_wall(at),
                },
                ..Link::default()
            };
            let settings = watch::channel(paired.settings.clone()).1;
            return Ok(Self {
                paired,
                identity,
                link: watch::channel(removed).1,
                report: watch::channel(None).1,
                settings,
                live: None,
            });
        }
        let key = identity.tunnel_key.clone();
        let gateway = Gateway::new(&paired, key, run.power.clone(), run.facts.clone())?;
        let gateway = Arc::new(gateway);
        let machine = Machine::new(
            identity.account.clone(),
            identity.host_key.clone(),
            paired.authorized()?,
            run.busy.clone(),
        )
        .for_folder(dir);
        let (publish, link) = watch::channel(Link::default());
        let (outcome, report) = watch::channel(None);
        let tunnel = tunnel::hold(gateway.clone(), Arc::new(machine), publish);
        let reports = report::watch(gateway.clone(), link.clone(), outcome);
        Ok(Self {
            paired,
            identity,
            link,
            report,
            settings: gateway.settings(),
            live: Some(Live {
                gateway,
                _tunnel: AbortOnDrop(tokio::spawn(tunnel)),
                _reports: AbortOnDrop(tokio::spawn(reports)),
            }),
        })
    }

    /// Tells the gateway a newer pairing superseded this tunnel, and only then
    /// lets it go, so it never reads as down without the reason.
    pub(super) async fn retire(self) {
        // The gateway refuses a removed tunnel's login, and has nothing to
        // tell anyone of it.
        let Some(live) = self.live else {
            return;
        };
        let tunnel = &self.paired.tunnel_id;
        match live.gateway.supersede().await {
            Ok(()) => info!(%tunnel, "Told the gateway the old tunnel was superseded"),
            // It then reads the old tunnel as down, as it would have.
            Err(e) => {
                warn!(%tunnel, "Could not tell the gateway the old tunnel was superseded: {e:#}")
            }
        }
    }
}

// With its hold on a restart for an update, taken as the request is claimed
// and let go a while after it settles.
pub(super) type Pairing = (String, JoinHandle<Attempt>, Hold);
pub(super) type Attempt = Result<Held, (PairError, Option<Staged>)>;

/// The keys of a pairing that failed once its account was known, kept for
/// the next pairing for the same account, which then finds any tunnel the
/// deployment made for them rather than having another made. Another account's
/// would be refused them: the gateway takes a key from one account alone.
pub(super) struct Staged {
    /// The deployment's key line for the account (see [`pair::account_key`]).
    account: String,
    identity: Arc<Identity>,
}

/// Pairs with the deployment whose pairing script is at `url`, on keys of
/// its own: the folder's may be another account's, and the gateway refuses
/// one key to two. The new tunnel is held beside whatever the folder holds
/// while the deployment checks it, and the folder takes the new keys and
/// record only once it has, so a pairing that fails leaves the machine as it
/// was. It gives up at `deadline`, before the app stops waiting,
/// so a pairing the app reported failed never lands after. Keys `staged` by
/// an earlier try for the same account are used again.
pub(super) async fn pair_with(
    url: &str,
    staged: Option<Staged>,
    account: Account,
    deadline: Instant,
    dir: &Path,
    run: &Run,
) -> Attempt {
    // Kept staged keys stay kept until a try shows they are another account's.
    let account_key = match pair::account_key(url, deadline).await {
        Ok(account_key) => account_key,
        Err(e) => return Err((e, staged)),
    };
    let identity = match staged_for(staged, &account_key) {
        Some(identity) => identity,
        None => Arc::new(Identity::fresh(account).map_err(|e| (PairError::Local(e), None))?),
    };
    // Kept for a retry by the same account from here, whatever ends this try:
    // the deployment may already hold a tunnel for these keys, and one that
    // does not makes it for them then.
    let keep = || {
        Some(Staged {
            account: account_key.clone(),
            identity: identity.clone(),
        })
    };
    let offer = pair::offer(url, &identity, account_key.clone(), deadline)
        .await
        .map_err(|e| (e, keep()))?;
    let held = match Held::start(offer.paired.clone(), identity.clone(), dir, run) {
        Ok(held) => held,
        Err(e) => return Err((offer.stop(PairError::Local(e)).await, keep())),
    };
    pair::confirm(&offer).await.map_err(|e| (e, keep()))?;
    identity
        .adopt(&offer.paired, dir)
        .map_err(|e| (PairError::Local(e), keep()))?;
    Ok(held)
}

/// The keys `staged` holds, if they were staged for the account whose key
/// line is `account_key`.
fn staged_for(staged: Option<Staged>, account_key: &str) -> Option<Arc<Identity>> {
    staged
        .filter(|staged| staged.account == account_key)
        .map(|staged| staged.identity)
}

/// Until the pairing under way ends; never, with none.
pub(super) async fn finished(pairing: &mut Option<Pairing>) -> Attempt {
    match pairing {
        Some((_, task, _)) => task
            .await
            .unwrap_or_else(|e| Err((PairError::Local(e.into()), None))),
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_staged_for_an_account_are_used_again_only_for_it() -> Result<()> {
        let identity = Arc::new(Identity::fresh(Account::current()?)?);
        let staged = || {
            Some(Staged {
                account: "ssh-ed25519 AAAAaccountA".into(),
                identity: identity.clone(),
            })
        };
        let again = staged_for(staged(), "ssh-ed25519 AAAAaccountA");
        assert!(again.is_some_and(|again| Arc::ptr_eq(&again, &identity)));
        assert!(staged_for(staged(), "ssh-ed25519 AAAAaccountB").is_none());
        assert!(staged_for(None, "ssh-ed25519 AAAAaccountA").is_none());
        Ok(())
    }
}
