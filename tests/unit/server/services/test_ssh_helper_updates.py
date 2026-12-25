"""What the sweep does with what it finds on a machine, and the script that
moves a machine over, run against a stand-in for systemd."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tarfile
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.config.ssh_release import newer_helper
from src.server.services import ssh_helper_updates as updates

OLD, NEW = "a" * 64, "b" * 64
SCRIPT = Path("src/server/services/ssh_pairing/scripts/linux_helper_update.sh").resolve()


@pytest.fixture
def release(tmp_path, monkeypatch):
    monkeypatch.setenv("SSH_RELEASE_DIR", str(tmp_path))
    monkeypatch.delenv("SSH_RELEASE_MIRROR", raising=False)
    monkeypatch.setattr(updates, "deployment_tunnel_name", AsyncMock(return_value="tunnel-12345678"))
    (tmp_path / "linux-x86_64.json").write_text(json.dumps({"helper": NEW, "helper_version": "0.6.10"}))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("said", "on", "starts", "install", "failed"),
    [
        (f"install=standalone\ndigest={OLD}\nfailed=", True, True, "standalone", False),
        (f"install=standalone\ndigest={OLD}\nfailed=", False, False, "standalone", False),
        (f"install=standalone\ndigest={NEW}\nfailed=", True, False, "standalone", False),
        # Tried within the day and undone. Another release's failure is no reason to wait.
        (f"install=standalone\ndigest={OLD}\nfailed={NEW}", True, False, "standalone", True),
        (f"install=standalone\ndigest={OLD}\nfailed={'c' * 64}", True, True, "standalone", False),
        ("install=package", True, False, "package", False),
        # Run by hand, with no install of ours.
        ("", True, False, None, False),
        # What it says goes into a script, so only a digest is taken for one.
        ("install=standalone\ndigest=$(id)", True, False, None, False),
    ],
)
async def test_what_a_look_leads_to(release, monkeypatch, said, on, starts, install, failed):
    settle = AsyncMock()
    monkeypatch.setattr(updates.db, "settle", settle)
    monkeypatch.setattr(updates.db, "postpone", AsyncMock())
    runtime = _runtime(said)
    await updates.converge(runtime, "t1", auto_update=on, may_start=AsyncMock(return_value=True))
    assert runtime.stage_file.await_count == starts
    # Good for a while from before the last question, by the machine's clock.
    assert (f"{OLD} {NEW} 1030\n" in runtime.run_on_machine.await_args.args[0]) == starts
    kept = settle.await_args.kwargs
    assert (kept["install"], kept["failed"]) == (install, failed)


def _runtime(said):
    answers = [f"arch=x86_64\n{said}\n", "1000\n", "started\n"]
    return SimpleNamespace(
        run_on_machine=AsyncMock(side_effect=lambda *a, **k: answers.pop(0)),
        stage_file=AsyncMock(),
    )


@pytest.mark.asyncio
async def test_a_machine_taken_up_during_the_download_is_left_alone(release, monkeypatch):
    postpone = AsyncMock()
    monkeypatch.setattr(updates.db, "settle", AsyncMock())
    monkeypatch.setattr(updates.db, "postpone", postpone)
    runtime = _runtime(f"install=standalone\ndigest={OLD}")
    await updates.converge(runtime, "t1", auto_update=True, may_start=AsyncMock(return_value=False))
    assert runtime.stage_file.await_count == 1
    assert runtime.run_on_machine.await_count == 2
    postpone.assert_awaited_once()


@pytest.mark.parametrize(
    ("running", "newer"), [("0.6.2", "0.6.10"), ("0.6.10", None), ("0.7.0", None), (None, None), ("dev", None)]
)
def test_newer_is_by_number_and_never_guessed(release, running, newer):
    assert newer_helper("x86_64", running) == newer
    assert newer_helper("aarch64", running) is None


def test_the_scripts_parse():
    for script in (updates.look_script("tunnel-12345678"), updates.start_script("tunnel-12345678", OLD, NEW, until=1)):
        subprocess.run(["sh", "-n"], input=script, text=True, check=True)


@pytest.mark.asyncio
async def test_a_computer_reconnected_to_another_machine_is_not_that_one(monkeypatch):
    from src.server.database import computer as computers
    from src.server.services import computer_manager

    manager = SimpleNamespace(_machine_has_active_tasks=AsyncMock(return_value=False))
    monkeypatch.setattr(computer_manager.ComputerManager, "get_instance", lambda: manager)
    monkeypatch.setattr(
        computers, "get_computer", AsyncMock(return_value={"provider_config": {"tunnel": "t2"}})
    )
    postpone = AsyncMock()
    monkeypatch.setattr(updates.db, "postpone", postpone)
    # Dialing it would fail on the manager, which postpones.
    await updates.HelperUpdateSweeper()._look(
        {"tunnel_id": "t1", "computer_ids": ["c1"], "helper_auto_update": True}
    )
    postpone.assert_not_awaited()


_SYSTEMCTL = """#!/bin/sh
# MainPID and ActiveState of the helper's unit, kept in $FAKE. A restart is
# the service manager starting what `current` names, which then says $SAYS, or
# connects if it is $CONNECTS. $MEANWHILE is run after the first.
start() {
  pid=$(($(cat "$FAKE/pid") + 1)); echo "$pid" > "$FAKE/pid"
  case "$(readlink "$ROOT/current")" in $CONNECTS) says=state=connected ;; *) says=$SAYS ;; esac
  printf 'pid=%s\\nversion=ok\\n%b\\n' "$pid" "$says" > "$ROOT/state/state"
}
case "$*" in
  *FragmentPath*-update) echo "$FAKE/update-unit" ;;
  *FragmentPath*) echo "$FAKE/unit" ;;
  *MainPID*) cat "$FAKE/pid" ;;
  *ActiveState*) echo $(($(cat "$FAKE/stops") + 1)) > "$FAKE/stops"
    if [ "$(cat "$FAKE/stops")" -gt "$STOPPED" ]; then echo active; else cat "$FAKE/active"; fi ;;
  *" restart "*) echo restart >> "$FAKE/calls"; start
    if [ "$(wc -l < "$FAKE/calls")" -eq 1 ]; then eval "$MEANWHILE"; fi ;;
esac
"""


# The holder before gives the helper back as it lets go of the lock.
_FLOCK = """#!/bin/sh
[ ! -e "$FAKE/undo" ] || rm -f "$ROOT/package-id" "$FAKE/undo"
exec /usr/bin/flock "$@"
"""


@pytest.fixture
def machine(tmp_path):
    """A login with a standalone helper on OLD and a new release staged."""
    if sys.platform != "linux":
        pytest.skip("the script is for Linux's own tools")
    home, fake = tmp_path / "home", tmp_path / "fake"
    root = home / ".langalpha/helpers/tunnel-12345678"
    bin_ = tmp_path / "bin"
    for folder in (root / OLD, root / ("d" * 64), root / "state", home / ".langalpha/downloads", fake, bin_):
        folder.mkdir(parents=True)
    (root / OLD / "langalpha-helper").write_text("old")
    (root / "current").symlink_to(OLD)
    (fake / "unit").write_text("# managed by langalpha-helper-tunnel-12345678\nRestart=on-failure\n")
    # A pid no process has, so no command runs under it.
    for name, value in (("pid", "99999990"), ("active", "active"), ("calls", ""),
                        ("update-unit", ""), ("stops", "0")):
        (fake / name).write_text(value)
    for name, text in (("systemctl", _SYSTEMCTL), ("sleep", "#!/bin/sh\n"), ("flock", _FLOCK)):
        (bin_ / name).write_text(text)
        (bin_ / name).chmod(0o755)
    built = tmp_path / "built"
    built.mkdir()
    for name in ("langalpha-helper", "langalpha-sftp-server"):
        (built / name).write_text("#!/bin/sh\necho ok\n")
        (built / name).chmod(0o755)
    archive = tmp_path / "helper.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        for name in ("langalpha-helper", "langalpha-sftp-server"):
            tar.add(built / name, name)
    new = hashlib.sha256(archive.read_bytes()).hexdigest()
    archive.rename(home / f".langalpha/downloads/{new}.tar.gz")

    def run(connects="*", says="state=connecting", meanwhile="", stopped=0, idle_for=30):
        env = {**os.environ, "HOME": str(home), "PATH": f"{bin_}:{os.environ['PATH']}",
               "FAKE": str(fake), "ROOT": str(root), "CONNECTS": connects, "SAYS": says, "MEANWHILE": meanwhile, "STOPPED": str(stopped)}
        return subprocess.run(["sh", str(SCRIPT), "tunnel-12345678", OLD, new, str(int(time.time()) + idle_for)],
                              env=env, text=True, capture_output=True, timeout=60)

    archive = home / f".langalpha/downloads/{new}.tar.gz"
    return SimpleNamespace(run=run, root=root, fake=fake, new=new, built=built, archive=archive)


def _done(machine):
    """The update is over, and nothing of it runs at the next start."""
    return not (machine.root / "before-update").is_symlink() and not (machine.fake / "update-unit").exists()


def test_an_update_switches_over_and_keeps_the_one_before(machine):
    result = machine.run()
    assert result.returncode == 0, result.stderr
    assert os.readlink(machine.root / "current") == machine.new
    assert (machine.fake / "calls").read_text() == "restart\n"
    assert "Restart=always" in (machine.fake / "unit").read_text()
    assert not (machine.root / "update-failed").exists()
    # The one before stays; older ones, and the archive, go.
    assert {p.name for p in machine.root.iterdir() if len(p.name) == 64} == {OLD, machine.new}
    assert not list(machine.root.glob(".install.*")) and not machine.archive.exists()
    assert _done(machine)


def test_a_command_the_helper_runs_is_never_cut_off(machine):
    # This process stands in for the helper, and the script for its command.
    (machine.fake / "pid").write_text(str(os.getpid()))
    result = machine.run()
    assert result.returncode == 0, result.stderr
    assert "A command is running." in result.stdout
    assert os.readlink(machine.root / "current") == OLD
    assert (machine.fake / "calls").read_text() == ""
    # Not a failure, and nothing to fetch again.
    assert not (machine.root / "update-failed").exists() and machine.archive.exists()
    assert _done(machine)


def test_a_go_ahead_that_came_long_ago_is_not_used(machine):
    # As after a restart, which may have cut short going back: that it failed stands.
    (machine.root / "update-failed").write_text(machine.new)
    result = machine.run(idle_for=0)
    assert result.returncode == 1, result.stderr
    assert os.readlink(machine.root / "current") == OLD
    assert (machine.fake / "calls").read_text() == ""
    assert (machine.root / "update-failed").exists() and machine.archive.exists()
    assert _done(machine)


@pytest.mark.parametrize("says", ["state=connecting", "state=refused\\nwaiting=refused"])
def test_a_helper_that_does_not_connect_is_undone_and_noted(machine, says):
    result = machine.run(connects=OLD, says=says)
    assert result.returncode == 1
    assert os.readlink(machine.root / "current") == OLD
    assert (machine.root / "update-failed").read_text().strip() == machine.new
    assert "state=connected" in (machine.root / "state/state").read_text()
    assert _done(machine)


def test_a_helper_told_its_machine_was_removed_did_connect(machine):
    result = machine.run(connects="none", says="state=refused\\nwaiting=removed")
    assert result.returncode == 0, result.stderr
    assert os.readlink(machine.root / "current") == machine.new
    assert _done(machine)


@pytest.mark.parametrize("works", [True, False])
def test_a_machine_that_restarted_in_between_is_checked_then(machine, works):
    shutil.copytree(machine.built, machine.root / machine.new)
    (machine.root / "current").unlink()
    (machine.root / "current").symlink_to(machine.new)
    (machine.root / "before-update").symlink_to(OLD)
    # The service started it again before this did.
    (machine.root / "state/state").write_text(
        f"pid=99999990\nversion=ok\nstate={'connected' if works else 'connecting'}\n"
    )
    result = machine.run(connects=machine.new if works else OLD)
    assert result.returncode == (0 if works else 1), result.stderr
    assert os.readlink(machine.root / "current") == (machine.new if works else OLD)
    assert _done(machine)


def test_what_the_helper_before_left_does_not_count_after_a_restart(machine):
    shutil.copytree(machine.built, machine.root / machine.new)
    (machine.root / "current").unlink()
    (machine.root / "current").symlink_to(machine.new)
    (machine.root / "before-update").symlink_to(OLD)
    # The new one never writes its own, and was given the same pid.
    (machine.root / "state/state").write_text("state=connected\npid=99999990\nversion=0.1.0\n")
    assert machine.run(connects=OLD).returncode == 1
    assert os.readlink(machine.root / "current") == OLD


def test_a_release_installed_before_the_restart_is_not_replaced(machine):
    other = machine.root / ("e" * 64)
    other.mkdir()
    (machine.root / "current").unlink()
    (machine.root / "current").symlink_to(other.name)
    (machine.root / "before-update").symlink_to(OLD)
    assert machine.run().returncode == 0
    assert os.readlink(machine.root / "current") == other.name
    assert _done(machine)


def test_a_release_installed_meanwhile_is_left_in_place(machine):
    other = "e" * 64
    result = machine.run(meanwhile=f'mkdir "$ROOT/{other}"; ln -sfn {other} "$ROOT/current"')
    assert result.returncode == 0, result.stderr
    assert os.readlink(machine.root / "current") == other
    assert (machine.root / other).is_dir()
    assert _done(machine)


def test_an_adoption_that_was_undone_does_not_end_the_check(machine):
    result = machine.run(connects=OLD, meanwhile='touch "$ROOT/package-id" "$FAKE/undo"')
    assert result.returncode == 1, result.stderr
    assert os.readlink(machine.root / "current") == OLD
    assert _done(machine)


def test_a_helper_uninstalled_meanwhile_stays_gone(machine):
    result = machine.run(meanwhile='rm -rf "$ROOT"')
    assert result.returncode == 0, result.stderr
    assert not machine.root.exists()
    assert _done(machine)


def test_a_service_its_owner_stopped_is_checked_once_started(machine):
    (machine.fake / "active").write_text("inactive")
    # Long enough for the check to give up, were it counted.
    result = machine.run(connects=OLD, stopped=200)
    assert result.returncode == 1, result.stderr
    assert (machine.fake / "calls").read_text() == "restart\n" * 2
    assert int((machine.fake / "stops").read_text()) > 200
    assert os.readlink(machine.root / "current") == OLD


@pytest.mark.parametrize("why", ["package", "unit", "archive"])
def test_nothing_changes_where_it_may_not(machine, why):
    if why == "package":
        (machine.root / "package-id").write_text("id")
    elif why == "unit":
        (machine.fake / "unit").write_text("Restart=on-failure\n")
    else:
        machine.archive.write_bytes(b"cut short")
    assert machine.run().returncode != 0
    assert os.readlink(machine.root / "current") == OLD
    assert not (machine.root / machine.new).exists()
    # Only a release that did not work is left alone for a day.
    assert (machine.root / "update-failed").exists() == (why == "archive")
    assert _done(machine)
