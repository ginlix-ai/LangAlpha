//! The app's ask to pair, which it leaves as `pairing`.

use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime};

use anyhow::Result;

use super::{REQUEST, TAKEN, field, put};
use crate::address::{self, WRONG_FORM};

/// The app's ask to pair, as it leaves it in `pairing`.
#[derive(Debug, PartialEq)]
pub struct Request {
    pub url: String,
    pub id: String,
}

/// A request that could not be read, by its id where it named a usable one,
/// and what to tell the person who asked.
pub struct Unreadable {
    pub id: String,
    pub why: String,
}

impl Request {
    /// Claims the request the app left, if any, by moving it aside. One the
    /// app leaves meanwhile is a new `pairing`, taken next, never one removed
    /// unread.
    pub fn claim(dir: &Path) -> Option<Result<Self, Unreadable>> {
        fs::rename(dir.join(REQUEST), dir.join(TAKEN)).ok()?;
        let text = fs::read_to_string(dir.join(TAKEN)).unwrap_or_default();
        Some(Self::parse(&text))
    }

    /// How long the claimed request waited for this helper, by its file's
    /// age: the app counts its wait for the outcome from when it wrote it.
    pub fn waited(dir: &Path) -> Duration {
        fs::metadata(dir.join(TAKEN))
            .and_then(|meta| meta.modified())
            .ok()
            .and_then(|asked| SystemTime::now().duration_since(asked).ok())
            .unwrap_or_default()
    }

    /// Ends the claimed request, however it went.
    pub fn finish(dir: &Path) {
        let _ = fs::remove_file(dir.join(TAKEN));
    }

    /// The id of a request an earlier run claimed and never finished, as when
    /// it crashed or was stopped. Not tried again: what ended that run could
    /// end this one too.
    pub fn abandoned(dir: &Path) -> Option<String> {
        let text = fs::read_to_string(dir.join(TAKEN)).ok()?;
        Self::finish(dir);
        Some(Self::parse(&text).map_or_else(|unreadable| unreadable.id, |request| request.id))
    }

    /// Leaves a request as the app does, for a pairing asked for from a
    /// terminal.
    pub fn write(dir: &Path, url: &str) -> Result<()> {
        let id = format!("{:016x}", rand::random::<u64>());
        put(&dir.join(REQUEST), &format!("url={url}\nid={id}\n"))
    }

    fn parse(text: &str) -> Result<Self, Unreadable> {
        let id = field(text, "id").filter(|id| {
            (1..=64).contains(&id.len()) && id.chars().all(|c| c.is_ascii_alphanumeric())
        });
        // A trailing slash names the same page; the script path is checked after it.
        let url = field(text, "url").map(|url| url.trim_end_matches('/'));
        let checked = url
            .ok_or(WRONG_FORM)
            .and_then(|url| address::pairing_url(url).map(|()| url));
        match (id, checked) {
            (Some(id), Ok(url)) => Ok(Self {
                url: url.into(),
                id: id.into(),
            }),
            (id, checked) => Err(Unreadable {
                id: id.unwrap_or_default().into(),
                why: checked
                    .err()
                    .unwrap_or("The request to pair could not be read.")
                    .into(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs::File;

    use super::*;

    const PAIRING_ID: &str = "0f1e2d3c4b5a69788796a5b4c3d2e1f0";

    #[test]
    fn reads_the_request_the_app_writes() {
        let request = Request::parse(include_str!("../../contract/pairing")).ok();
        let expected = Request {
            url: "https://example.com/api/v1/computers/ssh/pairings/\
                  0123456789abcdef0123456789abcdef/script"
                .into(),
            id: PAIRING_ID.into(),
        };
        assert_eq!(request, Some(expected));
    }

    #[test]
    fn refuses_a_request_for_anything_but_a_pairing_script() {
        let unreadable = Request::parse("url=https://example.com/other\nid=abc123\n").err();
        assert_eq!(
            unreadable.map(|u| (u.id, u.why)),
            Some(("abc123".into(), WRONG_FORM.into()))
        );
        let unreadable = Request::parse("url=https://example.com/script\nid=../x\n").err();
        assert_eq!(unreadable.map(|u| u.id), Some(String::new()));
    }

    #[test]
    fn takes_a_trailing_slash_and_an_underscore_in_the_host() {
        let path = "/api/v1/computers/ssh/pairings/0123456789abcdef/script";
        for url in [
            format!("https://example.com{path}/"),
            format!("https://my_app.internal:8443{path}"),
        ] {
            let request = Request::parse(&format!("url={url}\nid=abc123\n")).ok();
            assert_eq!(
                request.map(|r| r.url),
                Some(url.trim_end_matches('/').into())
            );
        }
    }

    #[test]
    fn claims_a_request_without_losing_the_next() -> Result<()> {
        let dir = tempfile::tempdir()?;
        Request::write(dir.path(), "https://example.com/script")?;
        let first = Request::claim(dir.path()).and_then(Result::ok);
        assert!(first.is_some(), "the request was not claimed");
        assert!(Request::claim(dir.path()).is_none(), "claimed twice");

        // The app asks again while the first is under way.
        Request::write(dir.path(), "https://example.org/script")?;
        Request::finish(dir.path());
        let next = Request::claim(dir.path()).and_then(Result::ok);
        assert_eq!(
            next.map(|r| r.url),
            Some("https://example.org/script".into())
        );
        Ok(())
    }

    #[test]
    fn drops_a_request_an_earlier_run_never_finished() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs::write(
            dir.path().join(TAKEN),
            include_str!("../../contract/pairing"),
        )?;
        assert_eq!(Request::abandoned(dir.path()), Some(PAIRING_ID.into()));
        assert_eq!(Request::abandoned(dir.path()), None);
        Ok(())
    }

    #[test]
    fn says_how_long_a_claimed_request_waited() -> Result<()> {
        let dir = tempfile::tempdir()?;
        Request::write(dir.path(), "https://example.com/script")?;
        File::options()
            .write(true)
            .open(dir.path().join(REQUEST))?
            .set_modified(SystemTime::now() - Duration::from_secs(30))?;
        assert!(Request::claim(dir.path()).is_some());
        let waited = Request::waited(dir.path());
        assert!((30..40).contains(&waited.as_secs()), "{waited:?}");
        Ok(())
    }
}
