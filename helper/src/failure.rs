//! The fixed kinds a check fails by, the only words about a failure that
//! leave the machine: `diagnostics` and the failure report carry these and
//! never free text, which may name hosts and addresses.

use std::fmt;
use std::io;

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Failure {
    Dns,
    TimedOut,
    Reset,
    /// The far end answered, then said nothing more in time.
    Stalled,
    /// Refused, unreachable, or anything else the network said no with.
    Refused,
    Tls,
    /// The deployment answered with this status.
    Http(u16),
    Missing,
    /// The gateway showed another key than the pairing pinned.
    Mismatch,
    /// This machine's clock is too far from the deployment's.
    Skew,
}

impl Failure {
    /// A failure to connect, from the OS's word for it.
    pub fn of_io(e: &io::Error) -> Self {
        use io::ErrorKind::*;
        match e.kind() {
            TimedOut | WouldBlock => Self::TimedOut,
            ConnectionReset | ConnectionAborted | BrokenPipe | UnexpectedEof => Self::Reset,
            _ => Self::Refused,
        }
    }

    /// A request to the deployment that failed.
    pub fn of_http(e: &ureq::Error) -> Self {
        match e {
            ureq::Error::StatusCode(status) => Self::Http(*status),
            ureq::Error::Timeout(_) => Self::TimedOut,
            ureq::Error::HostNotFound => Self::Dns,
            ureq::Error::Tls(_) | ureq::Error::Rustls(_) | ureq::Error::Pem(_) => Self::Tls,
            ureq::Error::Io(e) => Self::of_io(e),
            ureq::Error::Protocol(_) | ureq::Error::BodyStalled => Self::Reset,
            _ => Self::Refused,
        }
    }

    fn parse(word: &str) -> Option<Self> {
        if let Some(status) = word.strip_prefix("http_") {
            return status.parse().ok().map(Self::Http);
        }
        [
            Self::Dns,
            Self::TimedOut,
            Self::Reset,
            Self::Stalled,
            Self::Refused,
            Self::Tls,
            Self::Missing,
            Self::Mismatch,
            Self::Skew,
        ]
        .into_iter()
        .find(|kind| kind.to_string() == word)
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let word = match self {
            Self::Dns => "dns",
            Self::TimedOut => "timed_out",
            Self::Reset => "reset",
            Self::Stalled => "stalled",
            Self::Refused => "refused",
            Self::Tls => "tls",
            Self::Http(status) => return write!(f, "http_{status}"),
            Self::Missing => "missing",
            Self::Mismatch => "mismatch",
            Self::Skew => "skew",
        };
        f.write_str(word)
    }
}

impl Serialize for Failure {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Failure {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let word = String::deserialize(deserializer)?;
        Self::parse(&word).ok_or_else(|| D::Error::custom(format!("no failure kind {word}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_each_failure_by_its_kind() {
        let kind = |kind| Failure::of_io(&io::Error::from(kind)).to_string();
        assert_eq!(kind(io::ErrorKind::ConnectionRefused), "refused");
        assert_eq!(kind(io::ErrorKind::ConnectionReset), "reset");
        assert_eq!(kind(io::ErrorKind::TimedOut), "timed_out");
        assert_eq!(kind(io::ErrorKind::HostUnreachable), "refused");
        let http = |e| Failure::of_http(&e).to_string();
        assert_eq!(http(ureq::Error::HostNotFound), "dns");
        assert_eq!(http(ureq::Error::StatusCode(502)), "http_502");
        assert_eq!(http(ureq::Error::Tls("bad certificate")), "tls");
    }

    #[test]
    fn reads_back_every_word_it_says() {
        for kind in [
            Failure::Dns,
            Failure::TimedOut,
            Failure::Reset,
            Failure::Refused,
            Failure::Tls,
            Failure::Http(401),
            Failure::Missing,
            Failure::Mismatch,
            Failure::Skew,
        ] {
            let json = serde_json::to_string(&kind).unwrap();
            assert_eq!(serde_json::from_str::<Failure>(&json).unwrap(), kind);
        }
        assert!(serde_json::from_str::<Failure>(r#""a free sentence""#).is_err());
    }
}
