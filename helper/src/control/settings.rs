//! How the settings a pairing left take in what the gateway tells since. One
//! copy, which the service keeps in `paired` and the logins, the failure
//! report and the diagnostics read.

use tracing::warn;

use super::SettingsPatch;
use crate::folder::{Settings, WebSocket, may_tell_api};

impl Settings {
    /// Takes in what `settings` said, a setting left out kept as it was, as
    /// is one it may not take. Whether anything changed.
    pub fn apply(&mut self, patch: SettingsPatch) -> bool {
        let before = self.clone();
        if let Some(api) = patch.api {
            if may_tell_api(self.api.as_deref(), &api) {
                self.api = Some(api);
            } else {
                warn!(
                    told = %api,
                    kept = self.api.as_deref(),
                    "Refused the API the gateway told: only https, or the host the pairing names"
                );
            }
        }
        if let Some(on) = patch.keep_awake {
            self.keep_awake = Some(on);
        }
        match WebSocket::offered(
            patch.gateway_wss.as_deref(),
            patch.gateway_wss_host.as_deref(),
        ) {
            Ok(Some(route)) => self.websocket = route,
            Ok(None) => {}
            Err(e) => warn!("Refused the WebSocket route the gateway told: {e:#}"),
        }
        *self != before
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn patch(api: Option<&str>, keep_awake: Option<bool>) -> SettingsPatch {
        SettingsPatch {
            api: api.map(String::from),
            keep_awake,
            ..Default::default()
        }
    }

    #[test]
    fn takes_the_route_told_and_keeps_its_own_when_none_or_a_bad_one_is() {
        let route = |wss: Option<&str>, host: Option<&str>| SettingsPatch {
            gateway_wss: wss.map(String::from),
            gateway_wss_host: host.map(String::from),
            ..Default::default()
        };
        let mut settings = Settings::default();
        assert!(settings.apply(route(Some("1"), None)));
        assert_eq!(settings.websocket, WebSocket::Gateway);
        assert!(settings.apply(route(None, Some("api.example.com"))));
        let edge = WebSocket::Edge("api.example.com".into());
        assert_eq!(settings.websocket, edge);
        // A gateway that says nothing of it, or says it badly, takes nothing away.
        for kept in [
            route(None, None),
            route(Some("0"), None),
            route(None, Some("https://api.example.com")),
            route(None, Some("192.0.2.1")),
            route(Some("1"), Some("other.example.com")),
        ] {
            assert!(!settings.apply(kept));
            assert_eq!(settings.websocket, edge);
        }
    }

    #[test]
    fn keeps_what_a_patch_leaves_out_and_vets_the_api_against_its_own() {
        let mut settings = Settings::default();
        // Plain http with no API kept to vouch for its host.
        assert!(!settings.apply(patch(Some("http://127.0.0.1:9/api/v1"), None)));
        assert!(settings.apply(patch(None, Some(true))));
        assert!(!settings.apply(patch(None, Some(true))), "nothing changed");
        assert!(settings.apply(patch(Some("https://app.example.com/api/v1"), None)));
        assert_eq!(
            settings,
            Settings {
                api: Some("https://app.example.com/api/v1".into()),
                keep_awake: Some(true),
                ..Default::default()
            }
        );
        // Never moved into the clear.
        assert!(!settings.apply(patch(Some("http://app.example.com/api/v1"), None)));
        assert_eq!(
            settings.api.as_deref(),
            Some("https://app.example.com/api/v1")
        );
    }
}
