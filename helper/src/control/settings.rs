//! The computer's choices the helper acts on, as the pairing kept them and
//! the gateway tells them since. One copy, which the service keeps in
//! `paired` and the failure report and the diagnostics read.

use tracing::warn;

use super::SettingsPatch;
use crate::folder::{Paired, may_tell_api};

/// None is what neither the pairing nor the gateway has said.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Settings {
    /// The deployment's API, where the failure report goes and what
    /// diagnostics check.
    pub api: Option<String>,
    pub keep_awake: Option<bool>,
}

impl Settings {
    pub fn of(paired: &Paired) -> Self {
        Self {
            api: paired.api.clone(),
            keep_awake: paired.keep_awake,
        }
    }

    /// Takes in what `settings` said, a setting left out kept as it was and
    /// an API it may not move to left out. Whether anything changed.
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
