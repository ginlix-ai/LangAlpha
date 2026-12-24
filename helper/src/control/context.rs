//! What the control channel keeps across the logins of one tunnel: where the
//! gateway is, the settings it tells, and which wake the latest `hello` was
//! said in.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::Result;
use tokio::sync::watch;

use super::SettingsPatch;
use super::wire::FromHelper;
use crate::folder::{Paired, Settings, Target};
use crate::marker::RunFacts;
use crate::power::Power;

pub struct Context {
    // As the pairing left it; its route is the settings' to say.
    paired: Target,
    settings: watch::Sender<Settings>,
    // The wake the latest `hello` was said in, so each sleep is said once.
    greeted: AtomicU64,
    facts: Arc<RunFacts>,
}

impl Context {
    pub fn new(paired: &Paired, facts: Arc<RunFacts>) -> Result<Self> {
        Ok(Self {
            paired: paired.target()?,
            settings: watch::Sender::new(paired.settings.clone()),
            greeted: AtomicU64::new(0),
            facts,
        })
    }

    /// Where the gateway is, by the route it last told: read afresh for each
    /// login and check, since it may be told while the tunnel is up.
    pub fn target(&self) -> Target {
        Target {
            websocket: self.settings.borrow().websocket.clone(),
            ..self.paired.clone()
        }
    }

    /// The settings, as the gateway tells them.
    pub fn settings(&self) -> watch::Receiver<Settings> {
        self.settings.subscribe()
    }

    pub(super) fn api(&self) -> Option<String> {
        self.settings.borrow().api.clone()
    }

    pub(super) fn hear(&self, patch: SettingsPatch) {
        self.settings
            .send_if_modified(|settings| settings.apply(patch));
    }

    /// The `hello` for a connect made in `power`, which says how long the
    /// machine slept only in the first after each wake.
    pub(super) fn hello(&self, power: Power) -> FromHelper {
        let slept = match power {
            Power::Awake { woke, slept } if self.greeted.swap(woke, Ordering::Relaxed) != woke => {
                slept
            }
            _ => None,
        };
        FromHelper::hello(&self.facts, slept)
    }
}
