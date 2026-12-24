//! The URLs the helper reads: the pairing address it is given, the address a
//! deployment redirected to, and the host it could not reach. Read by hand,
//! and only as far as the scheme and the authority, so that the host checked
//! is exactly the text that was given.

pub const WRONG_FORM: &str = "The pairing address must be the one LangAlpha shows, in the form \
    https://example.com/api/v1/computers/ssh/pairings/<id>/script";

/// `url`'s scheme, if it names one, and its authority: what follows `://` (or
/// starts a URL with no scheme) up to the first `/`.
fn parts(url: &str) -> (Option<&str>, &str) {
    let (scheme, rest) = url
        .split_once("://")
        .map_or((None, url), |(scheme, rest)| (Some(scheme), rest));
    (scheme, rest.split('/').next().unwrap_or_default())
}

/// Whether `authority` is a host name or address and perhaps a port, and
/// nothing else. `_` is not valid in an https host name but internal DNS uses
/// it, and it cannot change which host is dialed.
fn plain(authority: &str) -> bool {
    !authority.is_empty()
        && authority
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || ".-_:[]".contains(c))
}

/// Whether a pairing may go to `url`, or what to tell the person if not.
/// Allowed: https; plain http to this machine's loopback; plain http to a
/// private-network host (see `private_network_host`); and plain http to any
/// host when `LANGALPHA_ALLOW_HTTP` is `1` or `true`. A pairing hands over the
/// key the deployment logs in with and the gateway the tunnel trusts, and plain
/// http protects neither, so plain http beyond this machine is logged as a
/// warning. A host with credentials or anything but a host name, address and
/// port in it is refused, so the host checked is the host dialed.
pub fn pairing_url(url: &str) -> Result<(), &'static str> {
    pairing_url_with(url, allow_http_env())
}

fn allow_http_env() -> bool {
    std::env::var("LANGALPHA_ALLOW_HTTP").is_ok_and(|v| v == "1" || v == "true")
}

fn pairing_url_with(url: &str, allow_http: bool) -> Result<(), &'static str> {
    let (Some(scheme @ ("http" | "https")), authority) = parts(url) else {
        return Err(WRONG_FORM);
    };
    if authority.contains('@') {
        return Err("The pairing address must not contain a user name or password.");
    }
    if !plain(authority) {
        return Err(WRONG_FORM);
    }
    let plain_http_beyond_here = scheme == "http" && !loopback_host(authority);
    if plain_http_beyond_here && !private_network_host(authority) && !allow_http {
        return Err(
            "Pairing goes over plain http only to this machine or a private network. Use the https address, in the form https://example.com/api/v1/computers/ssh/pairings/<id>/script, or set LANGALPHA_ALLOW_HTTP=1 to pair over http anyway",
        );
    }
    if !url.ends_with("/script") {
        return Err(WRONG_FORM);
    }
    if plain_http_beyond_here {
        tracing::warn!(
            "{} is plain http: the pairing crosses the network unencrypted.",
            host(url)
        );
    }
    Ok(())
}

/// The host of `authority` without its port or brackets.
fn bare_host(authority: &str) -> Option<&str> {
    match authority.strip_prefix('[') {
        Some(bracketed) => match bracketed.split_once(']') {
            Some((host, port)) if port.is_empty() || port.starts_with(':') => Some(host),
            _ => None,
        },
        None => Some(
            authority
                .split_once(':')
                .map_or(authority, |(host, _)| host),
        ),
    }
}

/// Whether `authority` names a private-network host: an IPv4 address in
/// 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16 or 100.64.0.0/10, an IPv6 address
/// in fc00::/7, a name with no dot, or a name ending in `.local`, `.lan`,
/// `.internal`, `.home.arpa` or `.ts.net`. Link-local addresses and every
/// other name are not. Addresses written in any form but dotted decimal are
/// not recognised, and so refused.
fn private_network_host(authority: &str) -> bool {
    let Some(host) = bare_host(authority) else {
        return false;
    };
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return match ip {
            std::net::IpAddr::V4(v4) => {
                let [a, b, ..] = v4.octets();
                a == 10
                    || (a == 172 && (16..=31).contains(&b))
                    || (a == 192 && b == 168)
                    || (a == 100 && (64..=127).contains(&b))
            }
            std::net::IpAddr::V6(v6) => (v6.segments()[0] & 0xfe00) == 0xfc00,
        };
    }
    // Anything left that is numeric or holds a colon is an address in a form
    // that is not checked.
    if host.is_empty()
        || host.contains(':')
        || host.chars().all(|c| c.is_ascii_digit() || c == '.')
        || host.to_ascii_lowercase().starts_with("0x")
    {
        return false;
    }
    let name = host.to_ascii_lowercase();
    !name.contains('.')
        || [".local", ".lan", ".internal", ".home.arpa", ".ts.net"]
            .iter()
            .any(|suffix| name.ends_with(suffix))
}

/// Whether `authority`, a host and perhaps a port, names this machine's
/// loopback: `localhost`, 127.0.0.0/8 (also as `[::ffff:127.x.y.z]`) or `[::1]`.
fn loopback_host(authority: &str) -> bool {
    let Some(host) = bare_host(authority) else {
        return false;
    };
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.to_canonical().is_loopback())
}

/// The scheme and host a redirect's `Location` names, and nothing else: its
/// path and query may carry a one-time value, and credentials in it are not
/// ours to show. None for a relative or unusable one.
pub fn origin_of(location: &str) -> Option<String> {
    let (Some(scheme @ ("http" | "https")), authority) = parts(location) else {
        return None;
    };
    let authority = authority.split(['?', '#']).next()?;
    let host = authority.rsplit('@').next()?;
    plain(host).then(|| format!("{scheme}://{host}"))
}

/// The host a URL names, for saying which one could not be reached.
pub fn host(url: &str) -> &str {
    parts(url).1
}

#[cfg(test)]
mod tests {
    use super::*;

    const PATH: &str = "/api/v1/computers/ssh/pairings/0123456789abcdef/script";

    #[test]
    fn says_what_form_a_refused_address_should_take() {
        let why = |url: &str| pairing_url(url).err().unwrap_or_default();
        for bare in [
            "example.com:8000/script",
            "ftp://example.com/script",
            "https://exa mple.com/script",
        ] {
            assert!(why(bare).contains("https://example.com/api/v1/"), "{bare}");
        }
        assert!(why(&format!("https://user:pw@example.com{PATH}")).contains("user name"));
        let public = why(&format!("http://example.com{PATH}"));
        assert!(public.contains("plain http"));
        assert!(public.contains("LANGALPHA_ALLOW_HTTP=1"));
        assert!(why("https://example.com/other").contains("https://example.com/api/v1/"));
    }

    #[test]
    fn pairs_over_plain_http_only_on_this_machine_or_a_private_network() {
        let read = |origin: &str| pairing_url_with(&format!("{origin}{PATH}"), false).is_ok();
        for allowed in [
            "https://example.com",
            "https://example.com:8443",
            "https://my_app.internal:8443",
            "http://127.0.0.1:8000",
            "http://127.1.2.3",
            "http://localhost:8000",
            "http://LOCALHOST",
            "http://[::1]:8000",
            "http://[::1]",
            "http://[0:0:0:0:0:0:0:1]",
            "http://[0::1]:8000",
            // 127.0.0.0/8 mapped into IPv6 is dialed as 127.0.0.0/8 or not at all.
            "http://[::ffff:127.0.0.1]",
            "http://[::ffff:7f00:1]:8000",
            "https://[2001:db8::1]:8443",
            "http://10.0.0.5:8000",
            "http://172.31.255.255",
            "http://192.168.1.5:8000",
            "http://100.64.0.1",
            "http://100.127.255.255",
            "http://myserver",
            "http://myserver:8000",
            "http://backend:8000",
            "http://foo.local",
            "http://nas.lan",
            "http://db.internal",
            "http://box.home.arpa",
            "http://foo.ts.net",
            "http://FOO.TS.NET",
            "http://[fd00::1]",
            "http://[fc00::1]:8000",
        ] {
            assert!(read(allowed), "{allowed} was refused");
        }
        for refused in [
            "http://example.com",
            "http://example.com:8000",
            "http://172.15.0.1",
            "http://172.32.0.1",
            "http://100.63.0.1",
            "http://100.128.0.1",
            "http://192.169.0.1",
            "http://11.0.0.1",
            "http://169.254.169.254",
            "http://8.8.8.8",
            "http://0xc0a80001",
            "http://[fe80::1]",
            "http://[2001:db8::1]",
            "http://[::ffff:10.0.0.1]",
            "http://example.com.local.evil.test",
            "http://localhost.example.com",
            "http://127.0.0.1.example.com",
            // Loopback only through a form the address is not checked in, or
            // the root of DNS: refused rather than resolved.
            "http://localhost.",
            "http://localhost.:8000",
            "http://127.1",
            "http://0x7f.1",
            "http://2130706433",
            "http://0177.0.0.1",
            "http://[::127.0.0.1]",
            "http://[::ffff:10.0.0.1]",
            "http://[::ffff:128.0.0.1]",
            "http://[64:ff9b::7f00:1]",
            "http://[::]:8000",
            "http://0.0.0.0",
            // A zone names an interface, not this host's loopback.
            "http://[::1%lo0]",
            "http://[::1%25lo0]:8000",
            "http://[fe80::1%lo0]",
            "https://[fe80::1%25en0]",
            // IPv6 without brackets, whose port cannot be told from the address.
            "http://::1",
            "http://::1:8000",
            "http://[::1",
            "http://[::1]8000",
            "http://[::1].example.com",
            "http://[::1]@example.com",
            "http://example.com@[::1]",
            "http://127.0.0.1:80@example.com",
            "http://127.0.0.1\\@example.com",
            "https://user@example.com",
            "https://example.com?x",
            "https://example.com#x",
            "ftp://example.com",
            "https://",
        ] {
            assert!(!read(refused), "{refused} was taken");
        }
    }

    #[test]
    fn pairs_over_plain_http_to_any_host_when_allowed() {
        let read = |origin: &str, allow| pairing_url_with(&format!("{origin}{PATH}"), allow);
        assert!(read("http://example.com", true).is_ok());
        assert!(read("http://example.com", false).is_err());
        // The other checks stand.
        assert!(read("http://user@example.com", true).is_err());
        assert!(pairing_url_with("http://example.com/other", true).is_err());
    }

    /// The host checked is the host ureq dials: wherever plain http is taken,
    /// ureq's own parse of the URL names a loopback host too.
    #[test]
    fn checks_the_host_that_is_dialed() {
        for origin in [
            "http://localhost:8000",
            "http://127.0.0.1",
            "http://[::1]:8000",
            "http://[0:0:0:0:0:0:0:1]",
            "http://[::ffff:127.0.0.1]",
            "http://[::1]:8000:9000",
            "http://localhost:8000:example.com",
            "http://[::1]:80]",
        ] {
            let url = format!("{origin}{PATH}");
            if pairing_url(&url).is_err() {
                continue;
            }
            let Ok(uri) = url.parse::<ureq::http::Uri>() else {
                // ureq cannot parse it, so dials nothing.
                continue;
            };
            let host = uri.host().unwrap_or_default();
            let bare = host.trim_start_matches('[').trim_end_matches(']');
            assert!(
                bare.eq_ignore_ascii_case("localhost")
                    || bare
                        .parse::<std::net::IpAddr>()
                        .is_ok_and(|ip: std::net::IpAddr| ip.to_canonical().is_loopback()),
                "{origin} is taken but ureq dials {host}"
            );
        }
    }

    #[test]
    fn gives_a_redirects_origin_alone() {
        assert_eq!(
            origin_of("https://www.example.com/api/key?code=secret").as_deref(),
            Some("https://www.example.com")
        );
        assert_eq!(
            origin_of("https://www.example.com?code=secret").as_deref(),
            Some("https://www.example.com")
        );
        assert_eq!(
            origin_of("https://user:pw@example.com:8443/x").as_deref(),
            Some("https://example.com:8443")
        );
        assert_eq!(
            origin_of("https://user:pw@[2001:db8::1]:8443/x?code=secret").as_deref(),
            Some("https://[2001:db8::1]:8443")
        );
        for location in [
            "",
            "/other",
            "//example.com/x",
            "ftp://example.com/x",
            "https://[fe80::1%25en0]/x",
        ] {
            assert_eq!(origin_of(location), None, "{location}");
        }
    }

    #[test]
    fn names_the_host_of_a_url() {
        assert_eq!(
            host("https://example.com:8443/api/script"),
            "example.com:8443"
        );
        assert_eq!(host("example.com/script"), "example.com");
        assert_eq!(
            host("https://[2001:db8::1]:8443/api/script"),
            "[2001:db8::1]:8443"
        );
    }
}
