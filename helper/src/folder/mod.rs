//! The folder the helper serves and every file in it. The app that installed
//! the helper writes `pairing` and reads `state`; the rest is the helper's
//! own. Its records are `key=value` lines, as the deployment's answers are,
//! and its keys are as OpenSSH writes them.

mod identity;
mod paired;
mod request;
mod state;

use std::fs::{self, DirBuilder, File, OpenOptions, TryLockError};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use russh::keys::{Algorithm, EcdsaCurve};

pub use identity::Identity;
pub use paired::{Paired, Settings, Target, WebSocket, may_tell_api};
pub use request::Request;
pub use state::{Connection, LinkRecord, Outcome, ReportOutcome, Server, State, Wait, Written};

use crate::account::Account;

// Every file the helper keeps here. Those of its own are named clear of what
// the desktop app keeps in the same folder (`browser-host`,
// `desktop-choices`).
const HOST_KEY: &str = "host_key";
// The name a folder paired before keys were P-384 has its key under, which
// every folder keeps whatever the key's type.
const TUNNEL_KEY: &str = "id_ed25519";
/// The type of the keys a pairing makes, its host key and its tunnel key:
/// P-384, which the backend and the gateway take. A folder's keys keep the
/// type they were made with until it pairs again.
pub const KEY_ALGORITHM: Algorithm = Algorithm::Ecdsa {
    curve: EcdsaCurve::NistP384,
};
const PAIRED: &str = "paired";
const REQUEST: &str = "pairing";
const TAKEN: &str = "pairing.taken";
const STATE: &str = "state";
const LOCK: &str = "lock";
const MACHINE: &str = "machine";
// A pairing's keys and record, written whole before they replace the folder's.
const NEXT: &str = "next";
pub const LOG: &str = "helper.log";
/// Left while a run runs, so the next start can tell it did not stop cleanly.
pub const MARKER: &str = "helper.running";
/// What ended a run abnormally, for the next start.
pub const CRASH: &str = "helper.crash";
// A value in a record is shown to a person as one line.
const DETAIL_LIMIT: usize = 500;

/// The folder named on the command line, with a leading `~` read as the
/// account's home: a login service's arguments are fixed when the app is
/// built, and launchd expands nothing in them.
pub fn open(dir: PathBuf) -> Result<PathBuf> {
    let dir = in_home(dir)?;
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)
        .with_context(|| format!("creating {}", dir.display()))?;
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
    Ok(dir)
}

/// `path` with a leading `~` read as the account's home.
pub fn in_home(path: PathBuf) -> Result<PathBuf> {
    Ok(match path.strip_prefix("~") {
        Ok(rest) => Account::current()?.home.join(rest),
        Err(_) => path,
    })
}

/// Keeps the folder to this process until it exits, so two helpers never
/// claim the same request or hold the same tunnel.
pub fn lock(dir: &Path) -> Result<File> {
    let path = dir.join(LOCK);
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .open(&path)
        .with_context(|| format!("opening {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => {
            bail!("another helper is already serving {}", dir.display())
        }
        Err(TryLockError::Error(e)) => {
            Err(e).with_context(|| format!("locking {}", path.display()))
        }
    }
}

/// The value named `name` in `key=value` lines, if it is there and not empty.
/// Split at the first `=`, since a key line's options carry their own.
pub fn field<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    text.lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix('='))
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn required<'a>(text: &'a str, name: &str) -> Result<&'a str> {
    field(text, name).with_context(|| format!("no {name}"))
}

/// A value as one line of a record, as long as a person reads it.
pub fn one_line(text: &str) -> String {
    text.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(DETAIL_LIMIT)
        .collect()
}

/// Whether a run ever wrote `state` here.
pub fn has_state(dir: &Path) -> bool {
    dir.join(STATE).exists()
}

/// Writes a file whole under another name and moves it over, so a crash
/// never leaves half of one that every later start fails to read. The name
/// is the whole one with `.new` after it, so no two files share one.
pub fn put(path: &Path, text: &str) -> Result<()> {
    let mut staged = path.as_os_str().to_owned();
    staged.push(".new");
    let staged = PathBuf::from(staged);
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&staged)
        .with_context(|| format!("writing {}", staged.display()))?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    fs::rename(&staged, path).with_context(|| format!("writing {}", path.display()))
}

/// Readies the folder to be read: drops one made on another machine, and
/// finishes or drops a replacement an earlier run was writing.
pub fn prepare(dir: &Path) -> Result<()> {
    forget_another_machine(dir, this_machine().as_deref())?;
    take_up_next(dir)
}

/// A local disconnect leaves the keys in place but retires the record
/// that would open the tunnel. Finish a committed key swap first, just
/// as on startup, so it cannot resurrect the pairing on the next start.
#[cfg(target_os = "linux")]
pub fn disconnect(dir: &Path) -> Result<()> {
    let _lock = lock(dir)?;
    take_up_next(dir)?;
    for name in [REQUEST, TAKEN] {
        if let Err(e) = fs::remove_file(dir.join(name))
            && e.kind() != ErrorKind::NotFound
        {
            return Err(e).with_context(|| format!("removing {name}"));
        }
    }
    if let Err(e) = fs::rename(dir.join(PAIRED), dir.join("paired.disconnected"))
        && e.kind() != ErrorKind::NotFound
    {
        return Err(e).context("retiring the saved pairing");
    }
    Ok(())
}

/// This machine's hardware UUID, as macOS shows it (`IOPlatformUUID`), or
/// Linux's machine id. None where neither can be read, and then no folder is
/// told apart from another machine's.
fn this_machine() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        let mut id = [0u8; 16];
        let wait = libc::timespec {
            tv_sec: 5,
            tv_nsec: 0,
        };
        // SAFETY: `id` is the 16 bytes a uuid_t is, and `wait` outlives the call.
        if unsafe { libc::gethostuuid(id.as_mut_ptr(), &wait) } != 0 {
            return None;
        }
        let hex: String = id.iter().map(|b| format!("{b:02X}")).collect();
        Some(format!(
            "{}-{}-{}-{}-{}",
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..]
        ))
    }
    #[cfg(not(target_os = "macos"))]
    {
        let id = fs::read_to_string("/etc/machine-id").ok()?;
        let id = id.trim();
        (!id.is_empty()).then(|| id.to_string())
    }
}

/// Drops the keys and pairing of a folder made on another machine, as one
/// that Migration Assistant or a backup restore carried over. Kept, they would
/// make this machine a second answer to the first one's tunnel and host key:
/// the deployment would take either for the other, and the app here would call
/// the first machine's computer this one. A folder that names no machine was
/// made by a helper from before this check, and is taken as this machine's.
fn forget_another_machine(dir: &Path, this: Option<&str>) -> Result<()> {
    let Some(this) = this else { return Ok(()) };
    let path = dir.join(MACHINE);
    match fs::read_to_string(&path) {
        Ok(made_on) if made_on.trim() == this => return Ok(()),
        Ok(made_on) => {
            tracing::warn!(
                made_on = made_on.trim(),
                "This folder was made on another machine; dropping its pairing"
            );
            for name in [HOST_KEY, TUNNEL_KEY, PAIRED, STATE, TAKEN] {
                match fs::remove_file(dir.join(name)) {
                    Err(e) if e.kind() != ErrorKind::NotFound => {
                        return Err(e).with_context(|| format!("removing {name}"));
                    }
                    _ => {}
                }
            }
            remove_next(&dir.join(NEXT))?;
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
    }
    put(&path, &format!("{this}\n"))
}

/// Moves in the pairing an earlier [`Identity::adopt`] wrote whole, or drops
/// one it did not finish writing. `paired`, written last, says the set is
/// whole, and is moved in last, so a start finishes a move a crash cut short.
fn take_up_next(dir: &Path) -> Result<()> {
    let next = dir.join(NEXT);
    if !next.join(PAIRED).exists() {
        return remove_next(&next);
    }
    for name in [HOST_KEY, TUNNEL_KEY, PAIRED] {
        match fs::rename(next.join(name), dir.join(name)) {
            Err(e) if e.kind() != ErrorKind::NotFound => {
                return Err(e).with_context(|| format!("moving in the new {name}"));
            }
            _ => {}
        }
    }
    remove_next(&next)
}

fn remove_next(next: &Path) -> Result<()> {
    match fs::remove_dir_all(next) {
        Err(e) if e.kind() != ErrorKind::NotFound => {
            Err(e).with_context(|| format!("removing {}", next.display()))
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use russh::keys::ssh_key::LineEnding;
    use russh::keys::{Algorithm, PrivateKey};

    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn disconnect_cannot_race_a_service_or_leave_a_pending_tunnel() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let dir = tmp.path();
        let lock = lock(dir)?;
        let next = dir.join(NEXT);
        fs::create_dir(&next)?;
        for name in [PAIRED, HOST_KEY, TUNNEL_KEY] {
            fs::write(next.join(name), "new")?;
            fs::write(dir.join(name), "old")?;
        }
        fs::write(dir.join(REQUEST), "queued")?;
        assert!(disconnect(dir).is_err());
        assert!(next.exists());
        drop(lock);
        disconnect(dir)?;
        disconnect(dir)?;
        prepare(dir)?;
        assert!(!dir.join(REQUEST).exists());
        assert!(Identity::load(dir)?.is_none());
        for name in [HOST_KEY, TUNNEL_KEY, "paired.disconnected"] {
            assert_eq!(fs::read_to_string(dir.join(name))?, "new");
        }
        Ok(())
    }

    pub(super) fn key_line() -> String {
        let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).unwrap();
        key.public_key().to_openssh().unwrap()
    }

    pub(super) fn paired(tunnel_id: &str) -> Result<Paired> {
        let answer = format!(
            "tunnel_id={tunnel_id}\ngateway_host=gw.example.com\ngateway_port=2222\n\
             known_hosts=[gw.example.com]:2222 {}\n",
            key_line(),
        );
        Paired::new(&answer, key_line())
    }

    fn write_keys(dir: &Path, identity: &Identity) -> Result<()> {
        put(
            &dir.join(HOST_KEY),
            &identity.host_key.to_openssh(LineEnding::LF)?,
        )?;
        put(
            &dir.join(TUNNEL_KEY),
            &identity.tunnel_key.to_openssh(LineEnding::LF)?,
        )
    }

    /// The folder as a pairing on `identity` with `record` left it.
    fn paired_on(dir: &Path, identity: &Identity, record: &Paired) -> Result<()> {
        write_keys(dir, identity)?;
        record.save(dir)
    }

    fn load_paired(dir: &Path) -> Result<(Identity, Paired)> {
        prepare(dir)?;
        Identity::load(dir)?.context("no pairing")
    }

    #[test]
    fn stages_each_file_under_a_name_of_its_own() -> Result<()> {
        let dir = tempfile::tempdir()?;
        // Once named alike when staged, as both were `helper.new`.
        put(&dir.path().join("helper.a"), "a")?;
        put(&dir.path().join("helper.b"), "b")?;
        assert_eq!(fs::read_to_string(dir.path().join("helper.a"))?, "a");
        assert_eq!(fs::read_to_string(dir.path().join("helper.b"))?, "b");
        let mut left: Vec<_> = fs::read_dir(dir.path())?
            .map(|entry| entry.map(|e| e.file_name()))
            .collect::<Result<_, _>>()?;
        left.sort();
        assert_eq!(left, ["helper.a", "helper.b"]);
        Ok(())
    }

    #[test]
    fn an_unpaired_folder_holds_no_keys() -> Result<()> {
        let dir = tempfile::tempdir()?;
        prepare(dir.path())?;
        assert!(Identity::load(dir.path())?.is_none());
        assert!(!dir.path().join(HOST_KEY).exists());
        assert!(!dir.path().join(TUNNEL_KEY).exists());
        Ok(())
    }

    #[test]
    fn a_pairing_on_new_keys_takes_the_folder_whole() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let old = Identity::fresh(Account::current()?)?;
        paired_on(dir.path(), &old, &paired("old")?)?;

        let new = Identity::fresh(old.account.clone())?;
        let record = paired("new")?;
        new.adopt(&record, dir.path())?;

        let (loaded, loaded_record) = load_paired(dir.path())?;
        assert_ne!(loaded.tunnel_key, old.tunnel_key);
        assert_eq!(loaded.tunnel_key, new.tunnel_key);
        assert_eq!(loaded.host_key, new.host_key);
        assert_eq!(loaded_record, record);
        assert!(!dir.path().join(NEXT).exists());
        Ok(())
    }

    #[test]
    fn a_pairing_written_whole_has_landed_though_its_move_failed() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let old = Identity::fresh(Account::current()?)?;
        paired_on(dir.path(), &old, &paired("old")?)?;
        let new = Identity::fresh(old.account.clone())?;
        let mut record = paired("new")?;
        // Something in the way of the new host key.
        fs::remove_file(dir.path().join(HOST_KEY))?;
        fs::create_dir_all(dir.path().join(HOST_KEY).join("in the way"))?;

        new.adopt(&record, dir.path())?;
        assert!(dir.path().join(NEXT).join(PAIRED).exists());

        // A later pairing is refused while that one is still to be moved in.
        let later = Identity::fresh(old.account.clone())?;
        assert!(later.adopt(&paired("later")?, dir.path()).is_err());
        assert_eq!(Paired::load(&dir.path().join(NEXT))?, Some(record.clone()));

        // Nor is what its gateway told since, which moves it in once it can be.
        record.settings.keep_awake = Some(true);
        assert!(record.update(dir.path()).is_err());
        fs::remove_dir_all(dir.path().join(HOST_KEY))?;
        assert!(paired("old")?.update(dir.path()).is_err());
        record.update(dir.path())?;
        let (loaded, loaded_record) = load_paired(dir.path())?;
        assert_eq!(loaded.host_key, new.host_key);
        assert_eq!(loaded.tunnel_key, new.tunnel_key);
        assert_eq!(loaded_record, record);
        Ok(())
    }

    #[test]
    fn a_start_finishes_a_replacement_written_whole_and_drops_one_that_was_not() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let old = Identity::fresh(Account::current()?)?;
        let old_record = paired("old")?;
        paired_on(dir.path(), &old, &old_record)?;
        let new = Identity::fresh(old.account.clone())?;
        let record = paired("new")?;
        let next = dir.path().join(NEXT);

        // Cut short before its record was written: the old pairing stays.
        fs::create_dir(&next)?;
        write_keys(&next, &new)?;
        let (loaded, loaded_record) = load_paired(dir.path())?;
        assert_eq!(loaded.tunnel_key, old.tunnel_key);
        assert_eq!(loaded.host_key, old.host_key);
        assert_eq!(loaded_record, old_record);
        assert!(!next.exists());

        // Written whole, cut short once its host key was moved in: finished.
        fs::create_dir(&next)?;
        write_keys(&next, &new)?;
        fs::rename(next.join(HOST_KEY), dir.path().join(HOST_KEY))?;
        record.save(&next)?;
        let (loaded, loaded_record) = load_paired(dir.path())?;
        assert_eq!(loaded.tunnel_key, new.tunnel_key);
        assert_eq!(loaded.host_key, new.host_key);
        assert_eq!(loaded_record, record);
        assert!(!next.exists());
        Ok(())
    }

    #[test]
    fn drops_the_pairing_of_a_folder_carried_over_from_another_machine() -> Result<()> {
        let dir = tempfile::tempdir()?;
        forget_another_machine(dir.path(), Some("MAC-A"))?;
        fs::write(dir.path().join(HOST_KEY), "first")?;
        fs::write(dir.path().join(PAIRED), "tunnel_id=t\n")?;
        fs::write(dir.path().join(STATE), "state=connected\n")?;
        fs::write(
            dir.path().join(REQUEST),
            "url=https://example.com/script\nid=a\n",
        )?;

        // The same machine starting again keeps everything.
        forget_another_machine(dir.path(), Some("MAC-A"))?;
        assert_eq!(fs::read_to_string(dir.path().join(HOST_KEY))?, "first");
        assert!(dir.path().join(PAIRED).exists());

        forget_another_machine(dir.path(), Some("MAC-B"))?;
        for gone in [HOST_KEY, PAIRED, STATE] {
            assert!(!dir.path().join(gone).exists(), "{gone} was kept");
        }
        // The app's ask, written on this machine, still stands.
        assert!(dir.path().join(REQUEST).exists());
        assert_eq!(fs::read_to_string(dir.path().join(MACHINE))?, "MAC-B\n");
        Ok(())
    }

    #[test]
    fn takes_a_folder_from_before_the_check_as_this_machines() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join(HOST_KEY), "first")?;
        forget_another_machine(dir.path(), Some("MAC-A"))?;
        assert_eq!(fs::read_to_string(dir.path().join(HOST_KEY))?, "first");
        // Nothing to tell machines apart by: nothing is dropped or written.
        forget_another_machine(dir.path(), None)?;
        assert_eq!(fs::read_to_string(dir.path().join(MACHINE))?, "MAC-A\n");
        Ok(())
    }

    #[test]
    fn names_the_machine_as_the_app_reads_it() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let example = include_str!("../../contract/machine");
        forget_another_machine(dir.path(), Some(example.trim()))?;
        assert_eq!(fs::read_to_string(dir.path().join(MACHINE))?, example);
        Ok(())
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn reads_the_machine_as_the_app_does() -> Result<()> {
        let shown = std::process::Command::new("/usr/sbin/ioreg")
            .args(["-rd1", "-c", "IOPlatformExpertDevice"])
            .output()?;
        let shown = String::from_utf8(shown.stdout)?;
        let uuid = shown
            .lines()
            .find_map(|line| line.split("\"IOPlatformUUID\" = \"").nth(1))
            .and_then(|rest| rest.split('"').next())
            .context("no IOPlatformUUID")?;
        assert_eq!(this_machine().as_deref(), Some(uuid));
        Ok(())
    }

    #[test]
    fn keeps_the_folder_to_one_helper() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let held = lock(dir.path())?;
        assert!(lock(dir.path()).is_err(), "a second helper took the folder");
        drop(held);
        // A child another test is starting holds a copy of the lock's
        // descriptor from its fork to its exec, so the lock can outlive the
        // drop by a moment. The bound only stops a hang.
        let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while lock(dir.path()).is_err() {
            assert!(
                std::time::Instant::now() < until,
                "the folder stayed locked"
            );
            std::thread::yield_now();
        }
        Ok(())
    }
}
