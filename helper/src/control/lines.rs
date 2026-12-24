//! Lines in, with a cap, and the log's last lines out.

use std::io::SeekFrom;
use std::path::Path;

use anyhow::{Result, bail};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncSeekExt, BufReader};

use super::LINE_MAX;

// The log lines `diagnostics` carries when asked, each cut to a line a person
// reads, all well inside one control line.
const LOG_LINES: usize = 200;
const LOG_LINE_MAX: usize = 400;
const LOG_BYTES: usize = 48 * 1024;

/// The log's last lines, as many as fit in one control line beside the rest.
pub async fn tail(path: &Path) -> Result<Vec<String>> {
    let mut file = tokio::fs::File::open(path).await?;
    let length = file.metadata().await?.len();
    // Enough for the lines wanted, whatever their length.
    let from = length.saturating_sub((LOG_LINES * LOG_LINE_MAX * 2) as u64);
    file.seek(SeekFrom::Start(from)).await?;
    let mut text = Vec::new();
    file.read_to_end(&mut text).await?;
    Ok(last_lines(&String::from_utf8_lossy(&text), from > 0))
}

fn last_lines(text: &str, cut: bool) -> Vec<String> {
    // The first line may have been cut where reading started.
    let mut lines: Vec<&str> = text.lines().skip(usize::from(cut)).collect();
    lines.reverse();
    let mut kept = Vec::new();
    let mut bytes = 0;
    for line in lines.into_iter().take(LOG_LINES) {
        let line: String = line.chars().take(LOG_LINE_MAX).collect();
        // JSON may escape a byte as six.
        bytes += line.len() * 6 + 3;
        if bytes > LOG_BYTES {
            break;
        }
        kept.push(line);
    }
    kept.reverse();
    kept
}

/// Lines read with a cap, so a gateway cannot grow one without bound.
pub struct Lines<R> {
    inner: BufReader<R>,
    // A line read in part when a select dropped the read; kept for the next.
    buf: Vec<u8>,
}

impl<R: AsyncRead + Unpin> Lines<R> {
    pub fn new(inner: R) -> Self {
        Self {
            inner: BufReader::new(inner),
            buf: Vec::new(),
        }
    }

    /// The next whole line, or None at the end of the stream. Cancel safe.
    pub async fn next(&mut self) -> Result<Option<String>> {
        let room = (LINE_MAX + 2).saturating_sub(self.buf.len()) as u64;
        let read = (&mut self.inner)
            .take(room)
            .read_until(b'\n', &mut self.buf)
            .await?;
        if self.buf.last() == Some(&b'\n') {
            let mut line = std::mem::take(&mut self.buf);
            line.pop();
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            if line.len() > LINE_MAX {
                bail!("a control line over {LINE_MAX} bytes");
            }
            return Ok(Some(String::from_utf8_lossy(&line).into_owned()));
        }
        if self.buf.len() > LINE_MAX {
            bail!("a control line over {LINE_MAX} bytes");
        }
        if read == 0 {
            return Ok(None);
        }
        // The stream ended inside a line, which is dropped.
        self.buf.clear();
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::AsyncWriteExt;

    use super::*;
    use crate::control::wire::FromHelper;

    #[tokio::test]
    async fn ends_the_channel_at_a_line_over_64_kib() -> Result<()> {
        let (near, mut far) = tokio::io::duplex(1 << 20);
        let mut lines = Lines::new(near);
        let fits = "x".repeat(LINE_MAX);
        far.write_all(format!("{fits}\r\n").as_bytes()).await?;
        far.write_all(format!("{fits}y\n").as_bytes()).await?;
        assert_eq!(lines.next().await?, Some(fits));
        assert!(lines.next().await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn keeps_a_line_read_in_part_when_the_read_is_dropped() -> Result<()> {
        let (near, mut far) = tokio::io::duplex(1 << 10);
        let mut lines = Lines::new(near);
        far.write_all(br#"{"type":"#).await?;
        let early = tokio::time::timeout(Duration::from_millis(50), lines.next()).await;
        assert!(early.is_err());
        far.write_all(b"\"removed\"}\n").await?;
        assert_eq!(
            lines.next().await?.as_deref(),
            Some(r#"{"type":"removed"}"#)
        );
        drop(far);
        assert_eq!(lines.next().await?, None);
        Ok(())
    }

    #[test]
    fn a_log_tail_fits_one_control_line() -> Result<()> {
        let log: String = (0..5000)
            .map(|i| format!("{i} {}\n", "\u{1}".repeat(1000)))
            .collect();
        let tail = last_lines(&log, true);
        assert!(!tail.is_empty() && tail.len() <= LOG_LINES);
        assert!(tail.last().unwrap().starts_with("4999 "));
        let message = FromHelper::Diagnostics {
            id: "x".into(),
            checks: Vec::new(),
            log_tail: Some(tail),
        };
        assert!(serde_json::to_string(&message)?.len() <= LINE_MAX);
        Ok(())
    }
}
