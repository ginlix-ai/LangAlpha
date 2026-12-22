//! Holds this machine's tunnel to a langalpha deployment and answers the
//! deployment's SSH logins over it itself, so the machine needs no sshd.
//!
//! To the deployment it is the same machine `tunnel.sh` sets up: the gateway
//! sees the tunnel's login and its `langalpha:22` forward, and the backend
//! logs in through it as it would to any SSH computer. Only the far end of
//! the forward differs, an SSH server in this process instead of the
//! machine's own.

mod account;
mod address;
mod clock;
mod control;
mod desktop;
mod doctor;
mod failure;
#[cfg(test)]
mod fake_gateway;
mod folder;
mod http;
#[cfg(target_os = "linux")]
mod inventory;
mod keys;
mod log;
mod login_env;
mod marker;
mod pair;
mod power;
#[cfg(target_os = "linux")]
mod prepare;
mod process;
mod report;
mod server;
mod service;
mod socket;
mod status;
mod supervision;
#[cfg(test)]
mod tests;
mod tls;
mod transport;
mod tunnel;
mod update;
mod watchdog;

use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;

use crate::folder::Request;

#[derive(Parser)]
#[command(version, about)]
enum Command {
    /// Inspect the system tools available under /usr/bin and print JSON.
    #[cfg(target_os = "linux")]
    Inventory,
    /// Retire a stopped service's saved login. The package stops the unit first.
    #[cfg(target_os = "linux")]
    #[command(hide = true)]
    Disconnect {
        #[arg(long)]
        dir: PathBuf,
    },
    /// Asks to pair this machine with a deployment, then serves the folder
    /// as `run` does.
    Pair {
        /// The URL in the deployment's pairing command, ending in /script.
        url: String,
        #[arg(long)]
        dir: PathBuf,
    },
    /// Serves a folder: pairs it whenever a `pairing` file asks and holds its
    /// tunnel. What the login service runs.
    Run {
        /// The folder holding the pairing and this machine's own keys. A
        /// leading `~` is the account's home.
        #[arg(long)]
        dir: PathBuf,
        /// Where output goes with no terminal to show it, by default the
        /// folder's `helper.log`. A leading `~` is the account's home.
        #[arg(long)]
        log: Option<PathBuf>,
    },
    /// Checks what the helper needs to reach its deployment, and prints what
    /// it found. Exits 1 when any check fails.
    Doctor {
        #[arg(long)]
        dir: PathBuf,
    },
    /// Prints how the folder's helper and its tunnel stand.
    Status {
        #[arg(long)]
        dir: PathBuf,
    },
}

/// A package removal takes the exclusive lock and retires this file.
/// Recheck after locking in case removal won between open and lock.
#[cfg(target_os = "linux")]
fn hold_installation() -> Result<Option<std::fs::File>> {
    use std::os::unix::fs::MetadataExt;
    let Some(path) = std::env::var_os("LANGALPHA_PACKAGE_INSTALLATION") else {
        return Ok(None);
    };
    let file = std::fs::File::open(&path)?;
    file.try_lock_shared()?;
    let opened = file.metadata()?;
    let current = std::fs::metadata(path)?;
    anyhow::ensure!(
        (opened.dev(), opened.ino()) == (current.dev(), current.ino()),
        "Package installation changed during startup"
    );
    // systemd 249 retries a skipped ExecCondition with Restart=always.
    // Check once under the lock, before opening any pairing state. The unit
    // treats EX_CONFIG as a clean, non-restarting exit.
    if let Some(expected) = std::env::var_os("LANGALPHA_PACKAGE_ID") {
        let id = std::io::read_to_string(&file)?;
        let saved = match std::fs::read_to_string(expected) {
            Ok(saved) => saved,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(e) => return Err(e.into()),
        };
        if id.is_empty() || saved != id {
            eprintln!("Deployment belongs to a different package installation");
            std::process::exit(78);
        }
    }
    Ok(Some(file))
}

#[tokio::main]
async fn main() -> Result<()> {
    let (dir, url, log) = match Command::parse() {
        #[cfg(target_os = "linux")]
        Command::Inventory => {
            println!("{}", inventory::report().await?);
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        Command::Disconnect { dir } => return folder::disconnect(&folder::in_home(dir)?),
        Command::Pair { url, dir } => (dir, Some(url), None),
        Command::Run { dir, log } => (dir, None, log),
        // Read only: the folder belongs to the helper serving it.
        Command::Doctor { dir } => {
            let passed = doctor::print(&folder::in_home(dir)?).await?;
            std::process::exit(if passed { 0 } else { 1 });
        }
        Command::Status { dir } => {
            status::print(&folder::in_home(dir)?);
            return Ok(());
        }
    };
    #[cfg(target_os = "linux")]
    let _installation = hold_installation()?;
    let dir = folder::open(dir)?;
    log::init(&dir, log)?;
    let _lock = folder::lock(&dir)?;
    if let Some(url) = url {
        Request::write(&dir, &url)?;
    }
    service::run(&dir).await
}
