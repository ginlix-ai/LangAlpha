//! What the control channel keeps across the logins of one tunnel: the
//! settings the gateway tells, and which wake the latest `hello` was said in.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::watch;

use super::wire::FromHelper;
use super::{Settings, SettingsPatch};
use crate::marker::RunFacts;
use crate::power::Power;

pub struct Context {
    settings: watch::Sender<Settings>,
    // The wake the latest `hello` was said in, so each sleep is said once.
    greeted: AtomicU64,
    facts: Arc<RunFacts>,
}

impl Context {
    pub fn new(settings: Settings, facts: Arc<RunFacts>) -> Self {
        Self {
            settings: watch::Sender::new(settings),
            greeted: AtomicU64::new(0),
            facts,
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
