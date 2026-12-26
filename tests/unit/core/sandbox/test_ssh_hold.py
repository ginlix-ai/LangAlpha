"""A Python update that cannot install must not cost the owner their computer."""

import fcntl
import json
import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import asyncssh
import pytest

from harness.core.sandbox.providers import _ssh_bootstrap as bootstrap
from harness.core.sandbox.providers import _ssh_hold as hold
from harness.core.sandbox.providers import _ssh_room as room
from harness.core.sandbox.providers._ssh_carry import _CARRIED
from harness.core.sandbox.providers._ssh_installer import RuntimeInstaller
from harness.core.sandbox.providers._ssh_shortfall import REASON, WHY_MARK, InstallShort, Shortfall
from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from harness.core.sandbox.runtime import SandboxTransientError
from src.config.ssh_release import Artifact, RuntimeBundle, RuntimeChoice

PLAN = RuntimeBundle((Artifact("0" * 64, Path("pack.tar.gz"), "", 1000),), {})


def sh(script: str, home: Path) -> str:
    return subprocess.run(
        ["bash", "-c", script], text=True, check=True, stdout=subprocess.PIPE,
        env={**os.environ, "HOME": str(home)},
    ).stdout.strip()


def runtime_at(home: Path, *, healthy: bool = True) -> Path:
    """A finished runtime whose probe answers as told, named by computer c1."""
    root = home / bootstrap.RUNTIMES / "abcdefgh"
    for tool in ("venv/bin/python", "bin/uv", "bin/uvx", "bin/rg"):
        (root / tool).parent.mkdir(parents=True, exist_ok=True)
        (root / tool).symlink_to("/usr/bin/true" if healthy else "/usr/bin/false")
    (root / bootstrap.STAMP_FILE).write_text("an-older-recipe\n")
    computer = home / bootstrap.COMPUTERS / "c1"
    computer.mkdir(parents=True)
    (computer / bootstrap.RUNTIME_RECORD).write_text("abcdefgh\n")
    return computer


def state(home: Path, plan: RuntimeBundle = PLAN) -> str:
    return sh(bootstrap.stamp_check_script(
        "c1", bundle=plan.digest, check_shared=True, held=hold.held_check("c1", plan)), home)


def a_day_later(computer: Path) -> None:
    then = (computer / bootstrap.HELD_RECORD).stat().st_mtime - 25 * 3600
    os.utime(computer / bootstrap.HELD_RECORD, (then, then))


def test_a_working_runtime_is_kept_for_a_day(tmp_path):
    computer = runtime_at(tmp_path)
    assert state(tmp_path) == "stale"
    assert sh(hold.keep_script("c1", PLAN), tmp_path) == "yes"
    assert state(tmp_path) == "held"

    newer = RuntimeBundle((Artifact("1" * 64, Path("pack.tar.gz"), "", 1000),), {})
    assert state(tmp_path, newer) == "stale"
    a_day_later(computer)
    assert state(tmp_path) == "stale"


def test_another_install_does_not_cost_a_computer_its_runtime(tmp_path):
    """Two on one login start after a release: one fails, one still installs."""
    runtime_at(tmp_path)
    with open(tmp_path / bootstrap.STATE_DIR / bootstrap.LOCK_FILE, "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        assert sh(hold.keep_script("c1", PLAN), tmp_path) == "yes"
    assert state(tmp_path) == "held"


def test_a_hold_an_install_overtook_is_dropped(tmp_path):
    """The worker that failed may write it after another installed the recipe."""
    computer = runtime_at(tmp_path)
    (tmp_path / bootstrap.RUNTIMES / "abcdefgh" / bootstrap.STAMP_FILE).write_text(PLAN.fingerprint + "\n")
    assert sh(hold.keep_script("c1", PLAN), tmp_path) == "yes"
    assert state(tmp_path) == "current"
    assert not (computer / bootstrap.HELD_RECORD).exists()


def test_a_kept_runtime_that_breaks_is_installed_at_once(tmp_path):
    computer = runtime_at(tmp_path)
    assert sh(hold.keep_script("c1", PLAN), tmp_path) == "yes"
    python = tmp_path / bootstrap.RUNTIMES / "abcdefgh/venv/bin/python"
    python.unlink()
    python.symlink_to("/usr/bin/false")
    assert (computer / bootstrap.HELD_RECORD).exists()
    assert state(tmp_path) == "stale"


@pytest.mark.parametrize("broken", ["unhealthy", "unfinished", "unnamed"])
def test_a_runtime_that_does_not_work_is_not_kept(tmp_path, broken):
    computer = runtime_at(tmp_path, healthy=broken != "unhealthy")
    if broken == "unfinished":
        (tmp_path / bootstrap.RUNTIMES / "abcdefgh" / bootstrap.STAMP_FILE).unlink()
    if broken == "unnamed":
        (computer / bootstrap.RUNTIME_RECORD).unlink()
    assert sh(hold.keep_script("c1", PLAN), tmp_path) == ""
    assert not (computer / bootstrap.HELD_RECORD).exists()


@pytest.mark.parametrize("lacks, full", [("pandas", ""), ("cv2", "yes")])
def test_a_runtime_is_kept_on_what_a_start_checks(tmp_path, lacks, full):
    """Full saved for a stopped Minimal computer must not pass for made, and one
    broken module must not stop a Full computer that started yesterday."""
    runtime_at(tmp_path)
    python = tmp_path / bootstrap.RUNTIMES / "abcdefgh/venv/bin/python"
    python.unlink()
    python.write_text(f'#!/bin/sh\ncase "$*" in *{lacks}*) exit 1 ;; esac\n')
    python.chmod(0o755)
    assert sh(hold.keep_script("c1", PLAN), tmp_path) == full
    minimal = replace(PLAN, groups=bootstrap.MINIMAL_GROUPS)
    assert sh(hold.keep_script("c1", minimal), tmp_path) == "yes"


def test_a_failed_repair_still_refreshes_managed_files(tmp_path):
    computer = runtime_at(tmp_path)
    (computer / bootstrap.REPAIR_REQUEST).write_text("token\n")
    assert state(tmp_path) == "repair token"
    assert sh(hold.keep_script("c1", PLAN, "token"), tmp_path) == "yes"
    assert (computer / bootstrap.REPAIR_ASSETS).read_text() == "token\n"

    # Its recipe is the runtime's own, so nothing else says it is still owed.
    (tmp_path / bootstrap.RUNTIMES / "abcdefgh" / bootstrap.STAMP_FILE).write_text(PLAN.fingerprint + "\n")
    assert state(tmp_path) == "held"
    # Asked again, it does not wait.
    (computer / bootstrap.REPAIR_REQUEST).write_text("another\n")
    assert state(tmp_path) == "repair another"
    (computer / bootstrap.REPAIR_REQUEST).write_text("token\n")
    a_day_later(computer)
    assert state(tmp_path) == "repair token"


def test_a_failed_update_loses_no_repair(tmp_path):
    """Neither one that waits, nor one asked for while the update ran."""
    computer = runtime_at(tmp_path)
    older = RuntimeBundle((Artifact("1" * 64, Path("pack.tar.gz"), "", 1000),), {})
    (tmp_path / bootstrap.RUNTIMES / "abcdefgh" / bootstrap.STAMP_FILE).write_text(older.fingerprint + "\n")
    (computer / bootstrap.REPAIR_REQUEST).write_text("token\n")
    assert sh(hold.keep_script("c1", older, "token"), tmp_path) == "yes"
    assert state(tmp_path) == "stale"
    assert sh(hold.keep_script("c1", PLAN), tmp_path) == "yes"
    assert state(tmp_path) == "held"
    # The release is rolled back.
    assert state(tmp_path, older) == "repair token"

    (computer / bootstrap.REPAIR_REQUEST).unlink()
    (computer / bootstrap.HELD_RECORD).unlink(missing_ok=True)
    (computer / bootstrap.REPAIR_REQUEST).write_text("meanwhile\n")
    assert sh(hold.keep_script("c1", PLAN), tmp_path) == "yes"
    assert state(tmp_path) == "repair meanwhile"


@pytest.mark.parametrize("browser_owed", [False, True])
def test_a_rollback_ends_the_wait(tmp_path, browser_owed):
    """Or the release would wait, back again, with the note long cleared."""
    runtime_at(tmp_path)
    older = RuntimeBundle((Artifact("1" * 64, Path("pack.tar.gz"), "", 1000),), {})
    (tmp_path / bootstrap.RUNTIMES / "abcdefgh" / bootstrap.STAMP_FILE).write_text(older.fingerprint + "\n")
    if browser_owed:
        stamp = tmp_path / bootstrap.RUNTIMES / "abcdefgh" / bootstrap.STAMP_FILE
        stamp.unlink()
        stamp.with_name(f"{bootstrap.STAMP_FILE}.layers").write_text(f"pending_browser={older.fingerprint}\n")
    assert sh(hold.keep_script("c1", PLAN), tmp_path) == "yes"
    rolled_back = "join" if browser_owed else "current"
    assert [state(tmp_path), state(tmp_path, older), state(tmp_path)] == ["held", rolled_back, "stale"]


def test_an_install_ends_the_hold():
    """Whichever recipe installed, since a hold left would undo a rollback."""
    clears = f'rm -f "$D/{bootstrap.HELD_RECORD}"'
    script = bootstrap.bootstrap_script(lock_wait_s=1, computer="c1", plan=PLAN)
    assert clears in script[script.index("name() {") :].partition("\n}\n")[0]
    minimal = RuntimeBundle(PLAN.archives, {}, groups=bootstrap.MINIMAL_GROUPS | {"analysis"})
    assert clears not in bootstrap.bootstrap_script(
        lock_wait_s=1, computer="c1", plan=minimal, prepare_only=True)


def candidate_at(home: Path, *, prepared_for: list[str]) -> Path:
    """A runtime prepared online, with the carry of its packages cut short."""
    folder = home / bootstrap.RUNTIMES / "prep-zyxwvuts"
    folder.mkdir(parents=True)
    (folder / bootstrap.STAMP_FILE).write_text(PLAN.fingerprint + "\n")
    (folder / bootstrap.CARRY_PENDING).touch()
    for computer in prepared_for:
        record = home / bootstrap.COMPUTERS / computer / f"{bootstrap.RUNTIME_RECORD}.full"
        record.parent.mkdir(parents=True, exist_ok=True)
        record.write_text(folder.name)  # one may lack its newline
    return folder


@pytest.mark.parametrize("prepared_for, carried_from, keeps", [
    (["c1"], False, False), (["c1", "c2"], False, True), (["c1"], True, True),
])
def test_room_gives_back_a_spoiled_candidate_nobody_needs(tmp_path, prepared_for, carried_from, keeps):
    computer = runtime_at(tmp_path)
    if carried_from:
        (tmp_path / bootstrap.RUNTIMES / "abcdefgh" / f"{bootstrap.STAMP_FILE}.layers").write_text(
            f"from={tmp_path / bootstrap.RUNTIMES}/prep-zyxwvuts\n")
    folder = candidate_at(tmp_path, prepared_for=prepared_for)
    record = computer / f"{bootstrap.RUNTIME_RECORD}.full"
    before = record.stat()
    sh(room.room_script("c1", 0), tmp_path)
    assert folder.exists() is keeps
    # The helper refuses a preparation whose record changed under it.
    assert (record.stat().st_ino, record.stat().st_mtime_ns) == (before.st_ino, before.st_mtime_ns)


def cached(home: Path, index: str, names, pointer: str) -> Path:
    folder = home / ".langalpha/cache/uv/wheels-v6/index" / index
    for name in names:
        (folder / name).mkdir(parents=True)
        (folder / name / f"{name}-1.{pointer}").touch()
    return folder


@pytest.mark.parametrize("symlinked", ["", "venv", "runtime/abcdefgh/venv"])
def test_room_gives_back_only_what_installs_left(tmp_path, symlinked):
    runtime_at(tmp_path)
    abandoned = tmp_path / bootstrap.RUNTIMES / "zyxwvuts/venv"
    abandoned.mkdir(parents=True)
    bundle = cached(tmp_path, "bundle", room._BUNDLE_MARKS, "rev")
    mirror = cached(tmp_path, "mirror", room._BUNDLE_MARKS, "http")
    theirs = cached(tmp_path, "theirs", ["ownerlocal"], "rev")
    if symlinked:
        site = tmp_path / ".langalpha" / symlinked / "lib/python3.12/site-packages"
        site.mkdir(parents=True)
        (site / "numpy.py").symlink_to(bundle)
    assert sh(room.room_script("c1", 0), tmp_path) == ""
    assert not abandoned.exists()
    assert bundle.exists() is bool(symlinked)
    assert mirror.exists() and theirs.exists()
    assert sh(room.room_script("c1", 1 << 60), tmp_path).startswith("short ")


def test_a_package_goes_before_the_ones_it_needs(tmp_path):
    """torch pins nvidia-nccl-cu13. Installed after a newer one it is refused."""
    site = tmp_path / "venv/lib/python3.12/site-packages"
    needs = {"nvidia-nccl-cu13": [], "stable-baselines3": ["torch<3"],
             "torch": ["nvidia_nccl.cu13==2.32.3; sys_platform == 'linux'", "optree; extra == 'optree'"]}
    for name, requires in needs.items():
        info = site / f"{name.replace('-', '_')}-1.dist-info"
        info.mkdir(parents=True)
        (info / "METADATA").write_text(
            f"Metadata-Version: 2.1\nName: {name}\nVersion: 1\n" + "".join(f"Requires-Dist: {r}\n" for r in requires)
        )
    (tmp_path / "is.json").write_text("[]")
    (tmp_path / "was").write_text("")
    (tmp_path / "was.json").write_text(json.dumps([{"name": n, "version": "1"} for n in needs]))

    def carried():
        return subprocess.check_output(
            [sys.executable, "-I", "-c", _CARRIED, str(tmp_path), "none", "[]", str(tmp_path / "venv")], text=True
        ).splitlines()

    assert carried() == ["stable-baselines3==1", "torch==1", "nvidia-nccl-cu13==1"]
    # From a file it goes first: torch would bring the index's build, which stays.
    (tmp_path / "was").write_text("torch @ file:///x/torch.whl\nnvidia-nccl-cu13 @ file:///x/nccl.whl\n")
    assert carried() == ["nvidia-nccl-cu13 @ file:///x/nccl.whl", "torch @ file:///x/torch.whl", "stable-baselines3==1"]


@pytest.mark.parametrize("said, reason", [
    ("Would uninstall 1 package\n - nccl==2.32.6\n + nccl==2.32.3\n + torch==2",
     "needs nccl 2.32.3, and 2.32.6 is already installed"),
    ("  \u00d7 No solution found when resolving dependencies:\n  \u2570\u2500\u25b6 Because odd==1 depends on numpy<2 and you require\n"
     "      numpy==2.5.5, we can conclude that your requirements are unsatisfiable.",
     "odd==1 depends on numpy<2, but this update installs numpy==2.5.5"),
    ("\x1b[31merror\x1b[0m: \x1b[Kbuild\x1b]8;;http://u:p@h/x\x07 failed\x01\r\n", "error: build failed"),
    ("error: write failed: No space left on device (os error 28)", "no space left on the disk"),
])
def test_what_uv_printed_becomes_one_reason(said, reason):
    out = subprocess.run([sys.executable, "-I", "-c", REASON], input=said.encode(), capture_output=True, check=True)
    assert out.stdout.decode() == reason


def test_a_full_disk_outranks_the_packages_it_stopped():
    carry = f"{WHY_MARK}torch\tneeds nccl 2, and 3 is already installed\n"
    assert Shortfall.read(carry) == Shortfall("packages", "torch: needs nccl 2, and 3 is already installed", ("torch",))
    assert Shortfall.read(carry + "tar: Wrote only 512 of 10240 bytes").kind == "space"
    assert Shortfall.read("anything else").kind == "other"


def test_no_credential_of_a_url_is_kept():
    said = (f"{WHY_MARK}priv\tFailed to fetch `https://me:pw@files.example.com/p/priv-1.whl?token=SECRET` "
            "from git+https://tok@git.example.com/x.git, see file:///home/me/x\n")
    reason = Shortfall.read(said).reason
    assert reason == ("priv: Failed to fetch `https://files.example.com` "
                      "from git+https://git.example.com see file:///home/me/x")


def result(code, out=b"", timed_out=False):
    return SimpleNamespace(exit_code=code, stdout=out, timed_out=timed_out)


@pytest.fixture
def start(monkeypatch):
    """One start's update, with how the install ended and whether the runtime works."""
    told = AsyncMock()
    monkeypatch.setattr(hold, "_noticer", told)

    async def run(ended, *, works=True, switch=False):
        monkeypatch.setattr(hold, "_switch_reader", AsyncMock(side_effect=[switch]))
        runtime = SimpleNamespace(
            id="c1", _target=SimpleNamespace(key_owner="u1"),
            _run_transfer=AsyncMock(return_value="yes" if works else ""),
        )
        install = AsyncMock(side_effect=ended if isinstance(ended, Exception) else [ended])
        return await hold.install_or_keep(runtime, None, PLAN, install())

    run.told = told
    return run


@pytest.mark.asyncio
@pytest.mark.parametrize("ended, kind", [
    (result(1, f"{WHY_MARK}torch\tno".encode()), "packages"),
    (result(None, timed_out=True), "other"),
    (InstallShort(Shortfall("space", "2 GB needed")), "space"),
    (RuntimeError("Command on box failed (exit 1): "), "other"),
    (SSHConnectError("runtime_unavailable", "No: https://a:SECRET@b.example/?t=SECRET"), "other"),
])
async def test_a_failed_update_starts_on_the_former_runtime(start, ended, kind):
    assert await start(ended) is None
    (owner, computer, shortfall), _ = start.told.await_args
    assert (owner, computer, shortfall.kind) == ("u1", "c1", kind)
    assert "SECRET" not in shortfall.reason


@pytest.mark.asyncio
@pytest.mark.parametrize("raised, comes_out", [
    (asyncssh.SFTPFailure("Failure"), SSHConnectError),
    (TimeoutError(), SSHConnectError),
    (asyncssh.SFTPConnectionLost("gone"), asyncssh.SFTPConnectionLost),
])
async def test_a_file_the_machine_would_not_take_is_a_failed_install(tmp_path, raised, comes_out):
    pack = tmp_path / "pack.tar.gz"
    pack.write_bytes(b"x")
    runtime = SimpleNamespace(id="c1", _home=lambda _: "/home/x", _run_transfer=AsyncMock(return_value=""))
    link = SimpleNamespace(upload=AsyncMock(side_effect=raised))
    with pytest.raises(comes_out):
        await RuntimeInstaller(runtime, link, 30).transfer(Artifact("0" * 64, pack, ""))


@pytest.mark.asyncio
async def test_with_no_working_runtime_the_start_fails_saying_why(start):
    with pytest.raises(SSHConnectError, match="could not move.*torch"):
        await start(result(1, f"{WHY_MARK}torch\tno".encode()), works=False)
    unexplained = result(1, b"boom")
    assert await start(unexplained, works=False) is unexplained
    start.told.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_switch_does_not_wait_out_an_older_hold(monkeypatch):
    monkeypatch.setattr(hold, "_switch_reader", AsyncMock(return_value=True))
    release = SimpleNamespace(minimal="m", plan=lambda *_, **__: PLAN)
    runtime = SimpleNamespace(
        id="c1", _target=SimpleNamespace(key_owner="u1"),
        _run=AsyncMock(), _run_transfer=AsyncMock(return_value="held"),
    )
    installer = RuntimeInstaller(runtime, None, 30)
    installer.stage = AsyncMock(side_effect=InstallShort(Shortfall("space", "2 GB needed")))
    with pytest.raises(InstallShort):
        await installer.install(release, RuntimeChoice())


@pytest.mark.asyncio
async def test_an_unread_switch_fails_with_the_installs_own_reason(start, monkeypatch):
    ended = InstallShort(Shortfall("space", "2 GB needed"))
    with pytest.raises(InstallShort):
        await start(ended, switch=RuntimeError("the database is away"))


@pytest.mark.asyncio
@pytest.mark.parametrize("ended", [
    result(1, f"{WHY_MARK}torch\tno".encode()), InstallShort(Shortfall("space", "2 GB needed")),
])
async def test_a_failed_switch_fails_so_the_choice_goes_back(start, ended):
    """Even where the old runtime has all the new choice is asked for, or the
    switch would count as made."""
    with pytest.raises(InstallShort):
        await start(ended, switch=True)
    start.told.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("ended", [result(75), result(None)])
async def test_a_busy_lock_or_lost_channel_is_no_failed_update(start, ended):
    assert await start(ended) is ended
    start.told.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("ended", [SandboxTransientError("gone"), SSHConnectError("timeout", "gone")])
async def test_a_machine_that_went_away_is_dialed_again(start, ended):
    with pytest.raises(type(ended)):
        await start(ended)
    start.told.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("ended", [None, result(0)])
async def test_an_update_that_installs_clears_the_note(start, ended):
    assert await start(ended) is ended
    start.told.assert_awaited_once_with("u1", "c1", None)


@pytest.mark.asyncio
@pytest.mark.parametrize("answer, told", [("held", 0), ("current", 1)])
async def test_only_a_start_waits_and_only_an_answer_clears_the_note(monkeypatch, answer, told):
    noticer = AsyncMock()
    monkeypatch.setattr(hold, "_noticer", noticer)
    release = SimpleNamespace(minimal="m", plan=lambda *_, **__: PLAN)
    runtime = SimpleNamespace(
        id="c1", _target=SimpleNamespace(key_owner="u1"),
        _run=AsyncMock(), _run_transfer=AsyncMock(return_value=answer),
    )
    installer = RuntimeInstaller(runtime, None, 30)
    assert await installer.install(release, RuntimeChoice()) is None
    assert noticer.await_count == told
    assert "echo held" in runtime._run_transfer.await_args.args[1]
    # A switch is asked for now, and says nothing of the runtime in use.
    await installer.install(release, RuntimeChoice(), prepare_for="op")
    assert "echo held" not in runtime._run_transfer.await_args.args[1]
    assert noticer.await_count == told


def test_the_bundle_never_enters_the_shared_cache():
    script = bootstrap.bootstrap_script(lock_wait_s=1, computer="c1", plan=PLAN)
    private = script.index('UV_CACHE_DIR="$w/cache"')
    shared = script.index('export UV_CACHE_DIR="$L/cache/uv"\nrm -rf')
    assert private < script.index("phase packages") < shared < script.index("phase carry\n  carry_packages")
