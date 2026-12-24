//! One bounded request and one receipt. Once the whole request has arrived,
//! the installer can finish without reading from or writing to the SSH client.
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Result, ensure};
use russh::{ChannelMsg, ChannelReadHalf};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::time::timeout;

const HEADER: usize = 33;
const LIMIT: usize = HEADER + 256 * 1024;

#[derive(serde::Deserialize)]
struct Limits {
    timeout: Option<u64>,
    #[serde(default)]
    private_links: bool,
}

pub fn available() -> bool {
    Path::new("/usr/bin/timeout").is_file() && Path::new("/usr/bin/mktemp").is_file()
}

async fn request(mut rx: ChannelReadHalf) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    while let Some(msg) = rx.wait().await {
        match msg {
            ChannelMsg::Data { data } => {
                ensure!(bytes.len() + data.len() <= LIMIT);
                bytes.extend_from_slice(&data);
            }
            ChannelMsg::Eof => return Ok(bytes),
            ChannelMsg::Close => break,
            _ => {}
        }
    }
    anyhow::bail!("incomplete preparation request")
}

pub async fn run(rx: ChannelReadHalf, home: &Path, private_links: bool) -> Result<(u32, String)> {
    let Ok(request) = timeout(Duration::from_secs(10), request(rx)).await else {
        return Ok((124, String::new()));
    };
    let bytes = request?;
    ensure!(bytes.len() > HEADER && bytes[HEADER - 1] == b'\n');
    let computer = std::str::from_utf8(&bytes[..HEADER - 1])?;
    ensure!(
        computer
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    );

    // Only the account's active record selects the interpreter.
    let root = home.join(".langalpha");
    let record = root.join("computers").join(computer).join("runtime");
    let mut active = String::new();
    tokio::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(record)
        .await?
        .take(15)
        .read_to_string(&mut active)
        .await?;
    let active = active.strip_suffix('\n').unwrap_or(&active);
    let id = active.strip_prefix("prep-").unwrap_or(active);
    ensure!(id.len() == 8 && id.bytes().all(|b| b.is_ascii_alphanumeric()));

    // A worker can go away while the job remains live. Enforce its budget
    // here even if there is no SSH channel left to report the timeout.
    let limits: Limits = serde_json::from_slice(&bytes[HEADER..])?;
    ensure!(limits.private_links == private_links);
    let seconds = limits.timeout.unwrap_or(1800).clamp(1, 1800);
    let mut cmd = Command::new("/usr/bin/timeout");
    cmd.args(["-k", "5"])
        .arg(seconds.to_string())
        .arg(root.join("runtime").join(active).join("venv/bin/python"))
        .args(["-ISB", "-c", include_str!("prepare.py"), computer, active])
        .env_clear()
        .env("HOME", home)
        .env("PATH", "/usr/bin:/bin")
        .current_dir(home)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    crate::process::own_session(&mut cmd);
    let mut child = cmd.spawn()?;
    let mut input = child.stdin.take().expect("piped");
    let written = input.write_all(&bytes[HEADER..]).await;
    drop(input);
    let mut receipt = String::new();
    let output = child
        .stdout
        .take()
        .expect("piped")
        .take(128)
        .read_to_string(&mut receipt)
        .await;
    let status = child.wait().await?;
    // GNU timeout can kill its own process group on escalation. Preserve
    // the retryable status even if the installer never finished reading.
    if status.signal() == Some(libc::SIGKILL) {
        return Ok((137, String::new()));
    }
    let code = status.code().unwrap_or(1) as u32;
    if code == 0 {
        written?;
        output?;
    }
    Ok((code, receipt))
}
