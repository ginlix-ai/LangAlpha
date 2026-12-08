//! The helper's HTTPS: pairing, doctor's check of the API and the failure
//! report all ask the deployment through one client, on the TLS of
//! [`crate::tls`], which trusts what the system trusts.

use std::time::Duration;

use anyhow::{Context, Result};

/// Where a request may be sent on to.
pub enum Redirects {
    Follow,
    /// Nowhere: what is sent goes only where the pairing said, and a redirect
    /// is answered as the refusal it is.
    Refuse,
}

/// A client for `url` giving up after `within`. Every status is an answer,
/// not an error.
pub fn agent(url: &str, within: Duration, redirects: Redirects) -> ureq::Agent {
    let https = url.starts_with("https://");
    let config = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(within))
        .tls_config(crate::tls::config());
    // A plain-http address is this machine or its private network, and the
    // request goes to it directly: no proxy from the environment carries what
    // is sent.
    let config = if https { config } else { config.proxy(None) };
    let config = match redirects {
        Redirects::Follow => config,
        Redirects::Refuse => config.https_only(https).max_redirects(0),
    };
    config.build().into()
}

/// Runs a blocking request off the runtime's threads.
pub async fn blocking<T: Send + 'static>(call: impl FnOnce() -> T + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(call)
        .await
        .context("the request did not finish")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_http_ignores_an_environment_proxy_and_https_keeps_it() {
        // SAFETY: only this test writes it, and the other tests do not depend on it.
        unsafe { std::env::set_var("ALL_PROXY", "http://127.0.0.1:9") };
        let within = Duration::from_secs(1);
        let plain = agent("http://127.0.0.1:1/script", within, Redirects::Refuse);
        let tls = agent(
            "https://deployment.example/script",
            within,
            Redirects::Refuse,
        );
        unsafe { std::env::remove_var("ALL_PROXY") };
        assert!(plain.config().proxy().is_none());
        assert!(tls.config().proxy().is_some());
    }
}
