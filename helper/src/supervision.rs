//! Whether a service manager started this helper, and so restarts it if it
//! stops. Only the process serving a folder knows, so it notes it once as it
//! starts ([`record`]), writes it into the folder's `state`, and checks it in
//! its own diagnostics; `doctor` run from a shell reads it from `state`.
//! On Linux that is a process in a service unit's cgroup whose parent is
//! systemd, so `ExecStart` must run the helper itself (or `exec` it): one a
//! wrapping script or another service's shell started reads as by hand.

use std::sync::OnceLock;

static SUPERVISED: OnceLock<bool> = OnceLock::new();

/// Notes how this process was started. `service::run` calls it first: on a
/// Mac a process a shell left behind is handed to launchd once that shell
/// exits, and would then pass for one of its jobs.
pub fn record() {
    let _ = SUPERVISED.set(started_by_manager());
}

/// What [`record`] noted; None in a process that serves no folder.
pub fn get() -> Option<bool> {
    SUPERVISED.get().copied()
}

/// launchd started it as a job, which names its label. A process a shell
/// left behind also has launchd for its parent, but a label of `0` or none.
#[cfg(target_os = "macos")]
fn started_by_manager() -> bool {
    let parent = unsafe { libc::getppid() };
    parent == 1
        && std::env::var("XPC_SERVICE_NAME").is_ok_and(|label| !label.is_empty() && label != "0")
}

/// systemd started it as a unit's own process: see [`supervised_by`].
#[cfg(target_os = "linux")]
fn started_by_manager() -> bool {
    let parent = unsafe { libc::getppid() };
    let Ok(cgroup) = std::fs::read_to_string("/proc/self/cgroup") else {
        return false;
    };
    let comm = std::fs::read_to_string(format!("/proc/{parent}/comm")).unwrap_or_default();
    supervised_by(&cgroup, comm.trim_end())
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn started_by_manager() -> bool {
    false
}

/// Whether a process in `cgroup` whose parent's `comm` is `parent_comm` is
/// a unit's own process. The cgroup alone is not enough: a shell inside
/// another service (a cron job, a terminal server a user unit started)
/// shares that service's cgroup, and so does whatever it starts by hand. But
/// [`record`] runs as the helper starts, when a hand start's parent is still
/// its shell, while a unit's process has its service manager for a parent:
/// PID 1 for a system unit, the user's `systemd --user` for a user unit,
/// both `systemd`. One a login's shell left behind may be reparented to
/// systemd before this runs, and is still told apart by its login's scope.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn supervised_by(cgroup: &str, parent_comm: &str) -> bool {
    parent_comm == "systemd" && in_service(cgroup)
}

/// Whether `/proc/self/cgroup` places the process in a systemd service, the
/// unit its `ExecStart` started (with `sh -c` and a single command, which the
/// shell runs in its place):
/// `…/user@1000.service/app.slice/<unit>.service` for a user unit,
/// `/system.slice/<unit>.service` for a system one. A process started from a
/// login shell sits in that login's `session-N.scope`, and stays there once
/// the shell exits; one a desktop launched, in an `app-….scope`. Read from
/// the unified hierarchy (`0::`), or on a host with only the legacy ones,
/// systemd's own (`name=systemd`); a host without systemd has neither.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn in_service(cgroup: &str) -> bool {
    cgroup
        .lines()
        .filter_map(|line| {
            let mut fields = line.splitn(3, ':');
            let (_, controllers, path) = (fields.next()?, fields.next()?, fields.next()?);
            (controllers.is_empty() || controllers == "name=systemd").then_some(path)
        })
        .any(|path| {
            path.rsplit('/')
                .next()
                .is_some_and(|unit| unit.ends_with(".service"))
        })
}

#[cfg(test)]
mod tests {
    use super::{in_service, supervised_by};

    // As read on a systemd 255 host (WSL): user units, with and without a
    // shell wrapping the command, and a start from an SSH login.
    #[test]
    fn a_service_units_cgroup_is_supervised_and_a_logins_is_not() {
        for unit in [
            "0::/user.slice/user-1001.slice/user@1001.service/app.slice/langalpha-helper.service\n",
            "0::/system.slice/langalpha-helper.service\n",
            "0::/user.slice/user-1001.slice/user@1001.service/app.slice/run-u6.service\n",
        ] {
            assert!(in_service(unit), "{unit}");
        }
        for hand in [
            "0::/user.slice/user-1001.slice/session-c349.scope\n",
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-org.gnome.Terminal-4242.scope\n",
            "0::/user.slice/user-1000.slice/user@1000.service/init.scope\n",
            // No systemd: a container, or WSL without it.
            "0::/\n",
            "",
        ] {
            assert!(!in_service(hand), "{hand}");
        }
    }

    #[test]
    fn a_legacy_host_is_read_from_systemds_own_hierarchy() {
        let hybrid = "12:memory:/user.slice/user-1000.slice/user@1000.service\n\
                      1:name=systemd:/user.slice/user-1000.slice/user@1000.service/app.slice/langalpha-helper.service\n";
        assert!(in_service(hybrid));
        let session = "12:memory:/system.slice/cron.service\n\
                       1:name=systemd:/user.slice/user-1000.slice/session-3.scope\n";
        assert!(!in_service(session));
    }

    const UNIT: &str =
        "0::/user.slice/user-1001.slice/user@1001.service/app.slice/langalpha-helper.service\n";

    #[test]
    fn only_a_units_own_process_is_supervised() {
        assert!(supervised_by(UNIT, "systemd"));
        assert!(supervised_by(
            "0::/system.slice/langalpha-helper.service\n",
            "systemd"
        ));
        // Started by hand from a shell inside another service: a cron job
        // without pam_systemd, or a terminal server a user unit started.
        for parent in ["sh", "bash", "cron", "tmux: server"] {
            assert!(!supervised_by(UNIT, parent), "{parent}");
        }
        assert!(!supervised_by("0::/system.slice/cron.service\n", "bash"));
        // A nohup child its login shell left behind, reparented to systemd.
        assert!(!supervised_by(
            "0::/user.slice/user-1001.slice/session-c349.scope\n",
            "systemd"
        ));
    }
}
