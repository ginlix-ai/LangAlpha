//! The TLS every HTTPS request of the helper makes.

use std::sync::Arc;

use rustls::crypto::{CryptoProvider, aws_lc_rs};
use ureq::tls::{RootCerts, TlsConfig, TlsProvider};

/// aws-lc-rs with the hybrid X25519MLKEM768 group (draft-ietf-tls-ecdhe-mlkem,
/// ML-KEM from FIPS 203) offered first, so a recorded session stays private
/// even against a later quantum computer. Classical groups follow for a server
/// that has no ML-KEM.
pub fn provider() -> Arc<CryptoProvider> {
    Arc::new(aws_lc_rs::default_provider())
}

/// Handed to ureq on each agent rather than installed process-wide, so nothing
/// else in the process depends on start-up order to get it. ureq enables
/// TLS 1.2 and 1.3.
pub fn config() -> TlsConfig {
    TlsConfig::builder()
        .provider(TlsProvider::Rustls)
        .unversioned_rustls_crypto_provider(provider())
        // The system store is what this Mac and the app already trust, so a
        // private or company-inspected root works here too.
        .root_certs(RootCerts::PlatformVerifier)
        .build()
}

/// Makes the system's TLS policy once, so the helper can still make one after
/// the app's bundle moves.
///
/// Every HTTPS certificate is checked under one. When the app was renamed,
/// moved or deleted before this process first asked for it, Security.framework
/// answers NULL, which panics the platform verifier and so ends the helper. A
/// process that asked before the move goes on being answered.
#[cfg(target_os = "macos")]
pub fn keep_policy_past_a_move() {
    if !mac::policy_made() {
        tracing::warn!("The system made no TLS policy, so connections over HTTPS may fail");
    }
}

/// Security.framework's side, on documented calls only.
#[cfg(target_os = "macos")]
mod mac {
    use std::ffi::c_void;

    #[link(name = "Security", kind = "framework")]
    unsafe extern "C" {
        fn SecPolicyCreateSSL(server: u8, hostname: *const c_void) -> *const c_void;
    }

    #[link(name = "CoreFoundation", kind = "framework")]
    unsafe extern "C" {
        fn CFRelease(cf: *const c_void);
    }

    /// Whether the system makes the policy a server's certificate is checked
    /// under. Asked here rather than of the `security-framework` crate, which
    /// panics on a NULL.
    pub fn policy_made() -> bool {
        // SAFETY: a NULL host name is allowed, and what is answered is this
        // call's own to release.
        unsafe {
            let policy = SecPolicyCreateSSL(1, std::ptr::null());
            if policy.is_null() {
                return false;
            }
            CFRelease(policy);
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use rustls::NamedGroup;

    use super::*;

    #[test]
    fn post_quantum_hybrid_is_offered_first() {
        let groups: Vec<NamedGroup> = provider().kx_groups.iter().map(|g| g.name()).collect();
        assert_eq!(
            groups.first(),
            Some(&NamedGroup::X25519MLKEM768),
            "{groups:?}"
        );
        // A classical group remains for servers without ML-KEM.
        assert!(groups.contains(&NamedGroup::X25519), "{groups:?}");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn the_system_makes_a_policy() {
        assert!(mac::policy_made());
    }

    #[test]
    fn agents_get_the_provider() {
        let config = config();
        assert!(config.unversioned_rustls_crypto_provider().is_some());
        assert!(matches!(config.root_certs(), RootCerts::PlatformVerifier));
    }
}
