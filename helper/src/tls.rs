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

    /// The extension types of a TLS ClientHello record.
    fn extensions(hello: &[u8]) -> Vec<u16> {
        let u16_at = |i: usize| u16::from_be_bytes([hello[i], hello[i + 1]]);
        assert_eq!((hello[0], hello[5]), (0x16, 0x01), "not a ClientHello");
        // Record and handshake headers, version, random.
        let mut i = 5 + 4 + 2 + 32;
        i += 1 + usize::from(hello[i]); // session id
        i += 2 + usize::from(u16_at(i)); // cipher suites
        i += 1 + usize::from(hello[i]); // compression methods
        let end = i + 2 + usize::from(u16_at(i));
        i += 2;
        let mut types = Vec::new();
        while i < end {
            types.push(u16_at(i));
            i += 4 + usize::from(u16_at(i + 2));
        }
        types
    }

    const SERVER_NAME: u16 = 0;

    /// The ClientHello a helper agent sends to `host`, an address of this
    /// machine, on a port of its own.
    fn hello_to(bind: &str, host: &str) -> std::io::Result<Vec<u8>> {
        use std::io::Read;

        let listener = std::net::TcpListener::bind(bind)?;
        let port = listener.local_addr()?.port();
        let (sent, received) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let hello = || -> std::io::Result<Vec<u8>> {
                let (mut tcp, _) = listener.accept()?;
                let mut hello = vec![0u8; 5];
                tcp.read_exact(&mut hello)?;
                let len = usize::from(u16::from_be_bytes([hello[3], hello[4]]));
                hello.resize(5 + len, 0);
                tcp.read_exact(&mut hello[5..])?;
                Ok(hello)
            };
            let _ = sent.send(hello());
        });
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .tls_config(config())
            // The capture is on this machine, so no proxy from the
            // environment may stand between the agent and the listener.
            .proxy(None)
            .timeout_global(Some(std::time::Duration::from_secs(5)))
            .build()
            .into();
        // The server hangs up after the hello, so the request itself fails.
        let _ = agent.get(&format!("https://{host}:{port}/")).call();
        // Bounded, so a client that never reaches the listener fails the test
        // instead of leaving it waiting in `accept`.
        received
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the listener received no ClientHello")
    }

    /// RFC 6066 section 3: a literal IPv4 or IPv6 address is not sent as the
    /// server name.
    #[test]
    fn sends_no_server_name_for_an_address() -> std::io::Result<()> {
        let v4 = hello_to("127.0.0.1:0", "127.0.0.1")?;
        assert!(!extensions(&v4).contains(&SERVER_NAME));
        match hello_to("[::1]:0", "[::1]") {
            Ok(v6) => assert!(!extensions(&v6).contains(&SERVER_NAME)),
            // A host without IPv6 has no ::1 to listen on.
            Err(e) if e.kind() == std::io::ErrorKind::AddrNotAvailable => {}
            Err(e) => return Err(e),
        }
        // A host name is sent, so the check above can see one.
        let config = rustls::ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .expect("protocol versions")
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth();
        let mut client = rustls::ClientConnection::new(
            Arc::new(config),
            "example.com".try_into().expect("server name"),
        )
        .expect("client");
        let mut named = Vec::new();
        client.write_tls(&mut named)?;
        assert!(extensions(&named).contains(&SERVER_NAME));
        Ok(())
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
