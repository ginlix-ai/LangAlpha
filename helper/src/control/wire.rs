//! The control channel's messages, one JSON object per line, as fixed by
//! example in `contract/control-from-helper` and
//! `contract/control-from-gateway`.

use serde::{Deserialize, Serialize};

use crate::doctor::Check;
use crate::marker::RunFacts;
use crate::power::{SLEEP_CAUSE, StopCause, Why};

/// What the gateway says, as far as this helper understands it.
#[derive(Debug, PartialEq, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum FromGateway {
    /// That it heard `sleeping` or `stopping`.
    Ack {
        #[serde(default)]
        of: String,
    },
    /// A request for `diagnostics`, with the log's tail when `logs`.
    Collect {
        id: String,
        #[serde(default)]
        logs: bool,
    },
    InventoryV1 {
        id: String,
    },
    Settings(SettingsPatch),
    /// The deployment removed this machine.
    Removed,
    /// A type this helper does not know, which it ignores.
    #[serde(other)]
    Other,
}

/// The computer's choices the helper acts on, the deployment's API as the
/// pairing's URL names it, and its WebSocket route as a pairing's answer words
/// it. One left out is left as it was.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct SettingsPatch {
    pub keep_awake: Option<bool>,
    pub api: Option<String>,
    pub gateway_wss: Option<String>,
    pub gateway_wss_host: Option<String>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum FromHelper {
    /// Who the helper is, first on every connect. `slept_s` is how long the
    /// machine was announced asleep before this connect.
    Hello {
        version: String,
        os: String,
        arch: String,
        wsl: bool,
        boot_id: Option<String>,
        last_run: String,
        last_run_detail: Option<String>,
        uptime_s: u64,
        slept_s: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        inventory_v1: Option<bool>,
    },
    State {
        attempts: u32,
        last_error: Option<String>,
        transport: String,
    },
    Sleeping {
        cause: String,
    },
    Stopping {
        cause: StopCause,
    },
    InventoryV1 {
        id: String,
        report: Option<String>,
        signature: Option<String>,
    },
    Diagnostics {
        id: String,
        checks: Vec<Check>,
        log_tail: Option<Vec<String>>,
    },
}

impl FromHelper {
    pub fn hello(facts: &RunFacts, slept_s: Option<u64>) -> Self {
        Self::Hello {
            version: env!("CARGO_PKG_VERSION").into(),
            os: std::env::consts::OS.into(),
            arch: std::env::consts::ARCH.into(),
            wsl: facts.wsl,
            boot_id: facts.boot_id.clone(),
            last_run: facts.last_run.word().into(),
            last_run_detail: facts.last_run.detail().map(String::from),
            uptime_s: facts.started.elapsed().map_or(0, |up| up.as_secs()),
            slept_s,
            inventory_v1: cfg!(target_os = "linux").then_some(true),
        }
    }

    /// What says the machine is going, for a close `why` gives; none for a
    /// login a wake left stale, where the machine is going nowhere.
    pub fn going(why: Why) -> Option<Self> {
        match why {
            Why::Sleeping => Some(Self::Sleeping {
                cause: SLEEP_CAUSE.into(),
            }),
            Why::Stopping(cause) => Some(Self::Stopping { cause }),
            Why::Woke => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use serde_json::Value;

    use super::*;

    const FROM_HELPER: &str = include_str!("../../contract/control-from-helper");
    const FROM_GATEWAY: &str = include_str!("../../contract/control-from-gateway");

    fn kind(line: &str) -> String {
        let message: Value = serde_json::from_str(line).unwrap_or_else(|e| panic!("{line}: {e}"));
        message["type"]
            .as_str()
            .unwrap_or_else(|| panic!("{line} has no type"))
            .into()
    }

    /// The type each message is sent as. Matched in full, so a new message
    /// is named here before it builds.
    fn helper_kind(message: &FromHelper) -> &'static str {
        match message {
            FromHelper::Hello { .. } => "hello",
            FromHelper::State { .. } => "state",
            FromHelper::Sleeping { .. } => "sleeping",
            FromHelper::Stopping { .. } => "stopping",
            FromHelper::InventoryV1 { .. } => "inventory_v1",
            FromHelper::Diagnostics { .. } => "diagnostics",
        }
    }

    #[test]
    fn says_every_message_the_contract_has_in_its_shape() {
        let mut said = BTreeSet::new();
        for line in FROM_HELPER.lines() {
            let message: FromHelper = serde_json::from_str(line)
                .unwrap_or_else(|e| panic!("the helper does not say {}: {e}", kind(line)));
            assert_eq!(helper_kind(&message), kind(line));
            // Key for key and value for value, nulls included.
            let theirs: Value = serde_json::from_str(line).unwrap();
            assert_eq!(serde_json::to_value(&message).unwrap(), theirs, "{line}");
            said.insert(helper_kind(&message));
        }
        let ours = BTreeSet::from([
            "hello",
            "state",
            "sleeping",
            "stopping",
            "diagnostics",
            "inventory_v1",
        ]);
        assert_eq!(said, ours, "a message the helper says has no example");
    }

    #[test]
    fn understands_every_message_the_gateway_sends() {
        let mut heard = BTreeSet::new();
        for line in FROM_GATEWAY.lines() {
            let message: FromGateway =
                serde_json::from_str(line).unwrap_or_else(|e| panic!("{line}: {e}"));
            let understood = match &message {
                FromGateway::Ack { of } => matches!(of.as_str(), "sleeping" | "stopping"),
                FromGateway::Collect { id, .. } | FromGateway::InventoryV1 { id } => !id.is_empty(),
                // Every example sets something, by a name read here.
                FromGateway::Settings(patch) => *patch != SettingsPatch::default(),
                FromGateway::Removed => true,
                FromGateway::Other => false,
            };
            assert!(understood, "the helper would ignore {line}");
            heard.insert(kind(line));
        }
        let ours = BTreeSet::from(
            ["ack", "collect", "settings", "removed", "inventory_v1"].map(String::from),
        );
        assert_eq!(heard, ours, "a message the helper acts on has no example");
    }

    #[test]
    fn reads_each_message_as_the_gateway_words_it() {
        let read = |line: &str| serde_json::from_str::<FromGateway>(line).ok();
        assert_eq!(
            read(r#"{"type":"collect","id":"c1","logs":true}"#),
            Some(FromGateway::Collect {
                id: "c1".into(),
                logs: true
            })
        );
        assert_eq!(
            read(
                r#"{"type":"settings","api":"https://app.example.com/api/v1","keep_awake":false}"#
            ),
            Some(FromGateway::Settings(SettingsPatch {
                keep_awake: Some(false),
                api: Some("https://app.example.com/api/v1".into()),
                ..Default::default()
            }))
        );
        assert_eq!(
            read(r#"{"type":"settings","gateway_wss_host":"api.example.com"}"#),
            Some(FromGateway::Settings(SettingsPatch {
                gateway_wss_host: Some("api.example.com".into()),
                ..Default::default()
            }))
        );
        // A setting left out is left as it was.
        assert_eq!(
            read(r#"{"type":"settings"}"#),
            Some(FromGateway::Settings(SettingsPatch::default()))
        );
        assert_eq!(
            read(r#"{"type":"update","to":"9.9.9"}"#),
            Some(FromGateway::Other)
        );
        assert_eq!(read("not json"), None);
        assert_eq!(read(r#"{"no":"type"}"#), None);
    }
}
