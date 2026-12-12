//! Diagnostics the gateway asks for: doctor's checks run beside the
//! conversation, and dropped with it.

use std::collections::VecDeque;

use tokio::task::{JoinError, JoinSet};
use tracing::warn;

use super::lines;
use super::wire::FromHelper;
use crate::doctor::{self, Check, Serving};
use crate::folder::Target;
use crate::log;

// How many asks wait on the run under way. The checks run one at a time,
// every ask that comes meanwhile answered with that run's, so a gateway that
// floods `collect` gets one run's work; past this many, the oldest ask is
// dropped.
const ASKS_MAX: usize = 16;

#[derive(Default)]
pub(super) struct Diagnostics {
    run: JoinSet<Vec<Check>>,
    // Each ask's id, and whether it wants the log's tail.
    asks: VecDeque<(String, bool)>,
}

impl Diagnostics {
    /// An ask under `id`, answered from the run under way, or from one of
    /// the checks against `target` and `api` started for it.
    pub(super) fn ask(&mut self, id: String, logs: bool, target: &Target, api: Option<String>) {
        if self.run.is_empty() {
            let target = target.clone();
            self.run.spawn(async move {
                doctor::run(Some(&target), api.as_deref(), Serving::Here).await
            });
        }
        if self.asks.len() == ASKS_MAX
            && let Some((dropped, _)) = self.asks.pop_front()
        {
            warn!(
                id = dropped,
                "Too many asks for diagnostics at once; dropped the oldest"
            );
        }
        self.asks.push_back((id, logs));
    }

    /// Until the run under way ends; never, with none. It takes nothing
    /// until it returns, so a select may drop it.
    pub(super) async fn finished(&mut self) -> Result<Vec<Check>, JoinError> {
        match self.run.join_next().await {
            Some(ran) => ran,
            None => std::future::pending().await,
        }
    }

    /// The answer to every ask the run that `ran` ended was for, the log's
    /// tail only to those that wanted it.
    pub(super) async fn answers(&mut self, ran: Result<Vec<Check>, JoinError>) -> Vec<FromHelper> {
        let asked = std::mem::take(&mut self.asks);
        let Ok(checks) = ran else {
            warn!("The diagnostics failed to run");
            return Vec::new();
        };
        let logs = asked.iter().any(|(_, logs)| *logs);
        let log_tail = if logs { log_tail().await } else { Vec::new() };
        asked
            .into_iter()
            .map(|(id, logs)| FromHelper::Diagnostics {
                id,
                checks: checks.clone(),
                log_tail: logs.then(|| log_tail.clone()),
            })
            .collect()
    }
}

/// The log's last lines, for an ask that wants them; none when the log goes
/// to a terminal.
async fn log_tail() -> Vec<String> {
    let Some(path) = log::path() else {
        return Vec::new();
    };
    lines::tail(path).await.unwrap_or_else(|e| {
        warn!("Could not read the log for diagnostics: {e:#}");
        Vec::new()
    })
}
