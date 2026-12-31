"""The backend can delegate a prepare, never the decision to switch."""

import asyncio
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from itertools import combinations
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from harness.config.core import SSHConfig
from harness.core.sandbox.providers import _ssh_bootstrap, _ssh_prepare, ssh
from harness.core.sandbox.providers._script_run import ScriptResult
from harness.core.sandbox.providers._ssh_installer import RuntimeInstaller
from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from harness.core.sandbox.runtime import SandboxTransientError
from helper.src import prepare
from src.config.ssh_release import LinuxRelease, RuntimeChoice

OP = "a" * 32
COMPUTER = "b" * 32
ACTIVE = "Active01"


@pytest.fixture
def plans(tmp_path):
    minimal, extra, base, photo, unused = [c * 64 for c in "01234"]
    wheel = "pillow-9-py3-none-any.whl"
    release = LinuxRelease(
        directory=tmp_path,
        mirror="",
        tools="5" * 64,
        python="6" * 64,
        minimal=minimal,
        extra=extra,
        wheels={
            "minimal": {"mcp-2-py3-none-any.whl": base},
            "extra": {wheel: photo, "pypdf-7-py3-none-any.whl": unused},
        },
        sizes={c * 64: 1 for c in "0123456"},
        options={"images": [wheel], "browsing": [wheel]},
    )
    before = RuntimeChoice("minimal")
    source = release.plan(before, system_python=False).fingerprint
    choice = RuntimeChoice("minimal", False, ("images",))
    plan = release.plan(choice, system_python=False)
    runtime = SimpleNamespace(
        id=COMPUTER,
        _choice=before,
        _helper_prepare_browsing=False,
        _run=AsyncMock(),
        _framed=AsyncMock(return_value=SimpleNamespace(exit_code=0, timed_out=False)),
        _run_transfer=AsyncMock(return_value=f"stale {source} {ACTIVE} -\n"),
    )
    conn = SimpleNamespace(get_extra_info=lambda _: "SSH-2.0-LangAlphaHelper_0.4.0")
    link = SimpleNamespace(conn=conn, helper_prepare=AsyncMock(return_value=None))
    installer = RuntimeInstaller(runtime, link, 60)
    installer.stage = AsyncMock(return_value=({}, {}, 1))
    return installer, release, choice, plan


@pytest.mark.asyncio
async def test_only_selected_wheels_cross_the_authenticated_channel(plans):
    installer, release, choice, plan = plans
    rpc = installer.link.helper_prepare
    rpc.return_value = ScriptResult(
        0, f"{OP} {plan.fingerprint} prep-12345678\n".encode(), b""
    )
    assert await installer.install(release, choice, prepare_for=OP) is None
    header, body = rpc.await_args.args[0].split(b"\n", 1)
    assert header.decode() == COMPUTER
    request = json.loads(body)
    assert "private_links" not in request and not rpc.await_args.kwargs["private_links"]
    assert request["active"] == ACTIVE
    assert request["pin"] == "-"
    assert request["timeout"] == installer.timeout
    assert request["tools"] == release.tools
    assert request["operation"] == OP
    assert set(request["packs"][release.extra]) == {"pillow-9-py3-none-any.whl"}
    assert "PIL" in request["imports"] and "docx" not in request["imports"]
    installer.runtime._framed.assert_not_called()


@pytest.mark.parametrize("timeout", [1800, 1801])
@pytest.mark.asyncio
async def test_only_delegate_if_helper_can_honor_the_timeout(plans, timeout):
    installer, release, choice, plan = plans
    installer.timeout = timeout
    rpc = installer.link.helper_prepare
    rpc.return_value = ScriptResult(
        0, f"{OP} {plan.fingerprint} prep-12345678\n".encode(), b""
    )
    await installer.install(release, choice, prepare_for=OP)
    framed = installer.runtime._framed
    if timeout == 1800:
        rpc.assert_awaited_once()
        framed.assert_not_called()
    else:
        rpc.assert_not_called()
        framed.assert_awaited_once()
        assert framed.await_args.kwargs["timeout"] == timeout


@pytest.mark.asyncio
async def test_large_receipt_uses_bootstrap_before_opening_the_subsystem(plans):
    installer, release, choice, _ = plans
    # Cache paths repeat in the receipt for every package in the archive.
    release.wheels["minimal"].update(
        {f"package{i}-1-py3-none-any.whl": "c" * 64 for i in range(100)}
    )
    installer.stage.return_value = ({release.minimal: "/x" * 1400}, {}, 0)
    await installer.install(release, choice, prepare_for=OP)
    installer.link.helper_prepare.assert_not_called()
    installer.runtime._framed.assert_awaited_once()


@pytest.mark.parametrize("extra", [0, 1])
@pytest.mark.asyncio
async def test_request_limit_excludes_computer_header(plans, extra):
    installer, _, _, plan = plans
    header = COMPUTER.encode() + b"\n"
    body = b"{}" + b" " * (256 * 1024 - 2 + extra)
    request = _ssh_prepare.Request(header + body, OP, plan.fingerprint, 60, False)
    await _ssh_prepare.send(installer.link, request)
    assert installer.link.helper_prepare.await_count == (1 if extra == 0 else 0)


@pytest.mark.parametrize(
    "case", ["refused", "changed", "openssh", "browser", "disabled", "ordinary", "revision"]
)
@pytest.mark.asyncio
async def test_compatibility_installer(plans, case, monkeypatch):
    installer, release, choice, _ = plans
    if case == "revision":
        monkeypatch.setattr(_ssh_bootstrap, "RECIPE_REVISION", 3)
    if case == "changed":
        installer.runtime._run_transfer.return_value = (
            "stale 0000000000000000 Active01\n"
        )
    elif case == "openssh":
        installer.link.conn.get_extra_info = lambda _: "SSH-2.0-OpenSSH"
    elif case in {"browser", "disabled"}:
        installer.runtime._helper_prepare_browsing = case == "browser"
        choice = RuntimeChoice("minimal", False, ("browsing",))
    await installer.install(
        release, choice, prepare_for=None if case == "ordinary" else OP
    )
    assert installer.link.helper_prepare.await_count == int(case in {"refused", "browser"})
    installer.runtime._framed.assert_awaited_once()


@pytest.mark.parametrize("case", ["timeout", "lost", "wrong", "failed", 75, 124, 137])
@pytest.mark.asyncio
async def test_uncertain_or_failed_rpc_never_starts_a_second_installer(plans, case):
    installer, release, choice, plan = plans
    rpc = installer.link.helper_prepare
    if case == "timeout":
        rpc.side_effect = TimeoutError
    else:
        ack = f"{'0' * 32} {plan.fingerprint} prep-12345678".encode()
        rpc.return_value = ScriptResult(
            {"lost": None, "wrong": 0, "failed": 1}.get(case, case), ack, b""
        )
    error = (
        SandboxTransientError
        if case in {"timeout", "lost", 75, 124, 137}
        else SSHConnectError
    )
    with pytest.raises(error):
        await installer.install(release, choice, prepare_for=OP)
    installer.runtime._framed.assert_not_called()


def test_busy_lock_has_a_retryable_exit(tmp_path):
    path = tmp_path / "lock"
    with path.open("a") as holder, path.open("a") as contender:
        prepare.acquire(holder)
        with pytest.raises(SystemExit) as error:
            prepare.acquire(contender, seconds=0)
        assert error.value.code == 75


@pytest.mark.parametrize("change", ["active", "repair", "source"])
def test_recheck_before_publication(plans, tmp_path, monkeypatch, change):
    installer, release, _, plan = plans
    source = release.plan(installer.runtime._choice, system_python=False).fingerprint
    root = tmp_path / ".langalpha"
    folder = root / "computers" / COMPUTER
    folder.mkdir(parents=True)
    runtimes = root / "runtime"
    active = runtimes / ACTIVE
    active.mkdir(parents=True)
    (folder / "runtime").write_text(ACTIVE)
    (folder / "runtime.full").write_text("previous")
    (active / ".bootstrap").write_text(source)
    req = _ssh_prepare.request(
        COMPUTER,
        OP,
        source,
        ACTIVE,
        release,
        plan,
        {},
        pin=prepare.pin_version(folder / "runtime.full"),
    )
    monkeypatch.setattr(prepare, "ROOT", root)
    monkeypatch.setattr(prepare, "RUNTIMES", runtimes)

    def interrupt(*_):
        if change == "active":
            (folder / "runtime").write_text("Active02")
        elif change == "repair":
            (folder / ".repair-runtime").touch()
        else:
            (active / ".bootstrap").write_text("changed")

    monkeypatch.setattr(prepare, "install", interrupt)
    with pytest.raises(ValueError, match="stale"):
        prepare.prepare(COMPUTER, ACTIVE, json.loads(req.payload.splitlines()[1]))
    assert (folder / "runtime.full").read_text() == "previous"
    assert list(runtimes.iterdir()) == [active]


def test_delayed_request_cannot_displace_a_newer_pin(plans, tmp_path, monkeypatch):
    installer, release, _, plan = plans
    source = release.plan(installer.runtime._choice, system_python=False).fingerprint
    folder = tmp_path / "computers" / COMPUTER
    folder.mkdir(parents=True)
    record = folder / "runtime.full"
    runtimes = tmp_path / "runtime"
    active = runtimes / ACTIVE
    active.mkdir(parents=True)
    (active / ".bootstrap").write_text(source)
    (folder / "runtime").write_text(ACTIVE)
    monkeypatch.setattr(prepare, "ROOT", tmp_path)
    monkeypatch.setattr(prepare, "RUNTIMES", runtimes)
    monkeypatch.setattr(prepare, "install", lambda *_: pytest.fail("unexpected build"))
    monkeypatch.setattr(prepare, "verify", lambda *_: None)
    req = _ssh_prepare.request(
        COMPUTER, OP, source, ACTIVE, release, plan, {}, pin="-"
    )
    request = json.loads(req.payload.splitlines()[1])

    # A different job published while this request was waiting for the lock.
    winner = runtimes / "prep-NewEnv01"
    winner.mkdir()
    stamp = winner / ".bootstrap"
    stamp.write_text("other")
    record.write_text(winner.name)
    version = prepare.pin_version(record)
    with pytest.raises(SystemExit) as error:
        prepare.prepare(COMPUTER, ACTIVE, request)
    assert error.value.code == 75
    assert stamp.read_text() == "other"
    assert prepare.pin_version(record) == version

    # A retry of the winning recipe can acknowledge it without republishing.
    stamp.write_text(plan.fingerprint)
    assert prepare.prepare(COMPUTER, ACTIVE, request) == winner.name
    assert prepare.pin_version(record) == version


def test_check_the_bytes_used_even_after_staging(tmp_path, monkeypatch):
    monkeypatch.setattr(prepare, "DOWNLOADS", tmp_path)
    expected = hashlib.sha256(b"wheel").hexdigest()
    (tmp_path / (expected + ".whl")).write_bytes(b"broken")
    with pytest.raises(ValueError, match="damaged"):
        prepare.wheels(tmp_path, {"0" * 64: {"a-1-py3-none-any.whl": [expected]}})


def test_broken_tools_archive_never_provides_executables(tmp_path, monkeypatch):
    monkeypatch.setattr(prepare, "DOWNLOADS", tmp_path)
    (tmp_path / ("a" * 64 + ".tar.gz")).write_bytes(b"broken")
    with pytest.raises(ValueError):
        prepare.unpack_tools(tmp_path / "bin", "a" * 64)
    assert not (tmp_path / "bin").exists()


def test_helper_accepts_catalog_requirements_and_rejects_install_flags(plans):
    installer, release, _, plan = plans
    source = release.plan(installer.runtime._choice, system_python=False).fingerprint
    req = _ssh_prepare.request(
        COMPUTER, OP, source, ACTIVE, release, plan, {}, pin="-"
    )
    request = json.loads(req.payload.splitlines()[1])
    options = set(_ssh_bootstrap.LINUX_OPTIONS)
    for size in range(1, len(options) + 1):
        for selected in combinations(options, size):
            request["requirements"] = _ssh_bootstrap.package_requirements(
                _ssh_bootstrap.MINIMAL_GROUPS.union(selected)
            )
            prepare.validate(COMPUTER, ACTIVE, request)
    request["requirements"] = ["demo[extra]>=3.5,<4"]
    prepare.validate(COMPUTER, ACTIVE, request)
    for bad in ("--index-url", "file:///tmp/demo", "https://example.org/a.whl"):
        request["requirements"] = [bad]
        with pytest.raises(ValueError):
            prepare.validate(COMPUTER, ACTIVE, request)


@pytest.mark.parametrize("missing", [None, "python", "ssl", "venv"])
@pytest.mark.asyncio
async def test_join_miss_only_uses_helper_with_working_python(plans, tmp_path, missing):
    installer, release, choice, plan = plans
    source = release.plan(installer.runtime._choice, system_python=False).fingerprint
    folder = tmp_path / _ssh_bootstrap.COMPUTERS / COMPUTER
    folder.mkdir(parents=True)
    (folder / "runtime").write_text(ACTIVE + "\n")
    for name, stamp in [(ACTIVE, source), ("Other001", plan.fingerprint)]:
        path = tmp_path / _ssh_bootstrap.RUNTIMES / name
        path.mkdir(parents=True)
        (path / ".bootstrap").write_text(stamp + "\n")

    python = tmp_path / _ssh_bootstrap.RUNTIMES / ACTIVE / "venv/bin/python"
    python.parent.mkdir(parents=True)
    if missing in ("ssl", "venv"):
        python.write_text(
            f"#!{sys.executable}\nimport sys\nsys.modules[{missing!r}] = None\n"
            "sys.argv = sys.argv[3:]\nexec(sys.argv[0])\n"
        )
        python.chmod(0o700)
    elif missing is None:
        python.symlink_to(sys.executable)
    record = folder / "runtime.full"
    record.write_text("prep-Former01\n")

    async def probe(link, script, **kwargs):
        # macOS lacks GNU timeout. Still run the actual interpreter probe.
        if sys.platform == "darwin":
            script = 'timeout() { shift 3; "$@"; }\n' + script
        return subprocess.check_output(
            ["bash", "-c", script], env={**os.environ, "HOME": str(tmp_path)}, text=True
        )

    installer.runtime._run_transfer.side_effect = probe
    installer.runtime._framed.return_value.exit_code = _ssh_bootstrap.JOIN_MISSED
    installer.link.helper_prepare.return_value = ScriptResult(
        0, f"{OP} {plan.fingerprint} prep-12345678\n".encode(), b""
    )
    await installer.install(release, choice, prepare_for=OP)
    working = missing is None
    if working:
        payload = installer.link.helper_prepare.await_args.args[0]
        assert json.loads(payload.splitlines()[1])["pin"] == prepare.pin_version(record)
    assert installer.runtime._framed.await_count == (1 if working else 2)
    assert installer.link.helper_prepare.await_count == int(working)


def test_reuse_excludes_failed_carry_and_other_recipes(tmp_path, monkeypatch):
    monkeypatch.setattr(prepare, "RUNTIMES", tmp_path)
    verify = []
    monkeypatch.setattr(prepare, "verify", lambda plan, path: verify.append(path))
    plan = {"target": "a" * 16}
    for i, name in enumerate(
        ["prep-Active01", "prep-Active02", "Active03", "prep-Active04"]
    ):
        candidate = tmp_path / name
        candidate.mkdir()
        (candidate / ".bootstrap").write_text("stale" if i == 0 else plan["target"])
        if i == 1:
            (candidate / ".carry-pending").touch()
    assert prepare.reusable("", plan) == candidate
    assert verify == [candidate]


def test_reuse_skips_python_stages_that_cannot_finish(tmp_path, monkeypatch):
    monkeypatch.setattr(prepare, "RUNTIMES", tmp_path)
    monkeypatch.setattr(prepare, "verify", lambda *_: None)
    plan = {
        "target": "a" * 16, "private_links": True, "layer": "b" * 16,
        "ready": "c" * 16, "browsers": "d" * 16,
    }
    candidate = tmp_path / "prep-Active01"
    candidate.mkdir()
    (candidate / ".bootstrap").write_text(plan["target"])
    layers = candidate / ".bootstrap.layers"
    assert prepare.reusable(candidate.name, plan) is None
    layers.write_text("packages=broken\n")
    assert prepare.reusable(candidate.name, plan) is None
    layers.write_text(f"packages={plan['layer']}\n")
    assert prepare.reusable(candidate.name, plan) == candidate
    (candidate / ".bootstrap").write_text(plan["ready"])
    assert prepare.reusable("", plan) is None
    layers.write_text(f"packages={plan['layer']}\nbrowsers={plan['browsers']}\n")
    assert prepare.reusable("", plan) == candidate
    plan["reuse_finished"] = False
    assert prepare.reusable(candidate.name, plan) is None
    (candidate / ".bootstrap").write_text(plan["target"])
    assert prepare.reusable("", plan) == candidate


def test_collection_reclaims_interrupted_and_unpinned_builds(tmp_path, monkeypatch):
    runtimes = tmp_path / "runtime"
    monkeypatch.setattr(prepare, "ROOT", tmp_path)
    monkeypatch.setattr(prepare, "RUNTIMES", runtimes)
    sibling = tmp_path / "computers" / OP
    sibling.mkdir(parents=True)
    (sibling / "runtime").write_text("prep-Active01\n")
    (sibling / "runtime.full").write_text("prep-Pinned01\n")
    other = tmp_path / "computers" / COMPUTER
    other.mkdir()
    (other / "runtime.full").write_text("prep-Shared01\n")
    for name in [
        "Orphan01",
        "Active01",
        "Pinned01",
        "Source01",
        "Shared01",
        "Killed01",
        "Legacy01",
        "Empty001",
    ]:
        candidate = runtimes / f"prep-{name}"
        candidate.mkdir(parents=True)
        if name == "Legacy01":
            (candidate / "keep").touch()
        elif name != "Empty001":
            (candidate / ".preparing").touch()
    (runtimes / "prep-Shared01/.bootstrap").write_text("verified")
    (runtimes / "prep-Active01/.bootstrap.layers").write_text(
        f"from={runtimes}/prep-Source01\n"
    )
    (runtimes / "prep-Orphan01/.preparing").rename(
        runtimes / "prep-Orphan01/.bootstrap"
    )
    prepare.collect()
    assert sorted(p.name for p in runtimes.iterdir()) == [
        "prep-Active01",
        "prep-Legacy01",
        "prep-Pinned01",
        "prep-Shared01",
        "prep-Source01",
    ]


@pytest.mark.parametrize(
    "holder",
    [None, "runtime", "runtime.full", "expired", "carry", "symlink", "blocked", "interrupted"],
)
def test_replacing_a_pin_preserves_every_other_reader(
    plans, tmp_path, monkeypatch, holder
):
    installer, release, _, plan = plans
    source = release.plan(installer.runtime._choice, system_python=False).fingerprint
    folder = tmp_path / "computers" / COMPUTER
    sibling = tmp_path / "computers" / OP
    folder.mkdir(parents=True)
    sibling.mkdir()
    runtimes = tmp_path / "runtime"
    active = runtimes / ACTIVE
    active.mkdir(parents=True)
    (active / ".bootstrap").write_text(source)
    (folder / "runtime").write_text(ACTIVE)
    old = runtimes / "prep-Former01"
    if holder == "symlink":
        old.symlink_to(active, target_is_directory=True)
    else:
        old.mkdir()
        (old / ".bootstrap").write_text("old")
    (folder / "runtime.full").write_text(old.name + "\n")
    req = _ssh_prepare.request(
        COMPUTER,
        OP,
        source,
        ACTIVE,
        release,
        plan,
        {},
        pin=prepare.pin_version(folder / "runtime.full"),
    )
    if holder in ("runtime", "runtime.full"):
        (sibling / holder).write_text(old.name + "\n")
        if holder == "runtime":
            os.utime(sibling / holder, (0, 0))
    elif holder == "expired":
        pin = sibling / "runtime.full"
        pin.write_text(old.name + "\n")
        expired = time.time() - 25 * 3600
        os.utime(pin, (expired, expired))
    elif holder == "blocked":
        (old / ".bootstrap").rename(old / ".preparing")
        monkeypatch.setattr(prepare.shutil, "rmtree", Mock(side_effect=PermissionError))
    elif holder == "carry":
        (active / ".bootstrap.layers").write_text(f"from={old}\n")
    if holder == "interrupted":
        (old / ".carry-pending").touch()
        monkeypatch.setattr(prepare, "ROOT", tmp_path)
        monkeypatch.setattr(prepare, "RUNTIMES", runtimes)

        def install(plan, target):
            assert not old.exists()
            assert (folder / "runtime").read_text() == ACTIVE

        monkeypatch.setattr(prepare, "install", install)
        name = prepare.prepare(COMPUTER, ACTIVE, json.loads(req.payload.splitlines()[1]))
        assert name != old.name
        assert (folder / "runtime.full").read_text().strip() == name
        return
    replacement = runtimes / "prep-NewEnv01"
    replacement.mkdir()
    (replacement / ".bootstrap").write_text(plan.fingerprint)
    monkeypatch.setattr(prepare, "ROOT", tmp_path)
    monkeypatch.setattr(prepare, "RUNTIMES", runtimes)
    monkeypatch.setattr(prepare, "verify", lambda *_: None)

    assert (
        prepare.prepare(COMPUTER, ACTIVE, json.loads(req.payload.splitlines()[1]))
        == replacement.name
    )
    assert (folder / "runtime.full").read_text().strip() == replacement.name
    assert (active / ".bootstrap").read_text() == source
    assert old.exists() == (holder not in (None, "expired"))
    if holder == "blocked":
        prepare.shutil.rmtree.assert_called_once_with(old)
    elif old.exists():
        assert (old / ".bootstrap").exists()


@pytest.mark.parametrize("enabled", [False, True])
def test_browsing_rollout_is_a_deployment_setting(monkeypatch, enabled):
    section = {"helper_prepare_browsing": True} if enabled else {}
    config = SSHConfig.from_section(section).model_copy(
        update=dict(host="test", username="lab", host_key="ssh-ed25519 test", key_owner="owner")
    )
    monkeypatch.setattr(ssh, "_client_key_loader", AsyncMock())
    runtime = ssh.SSHProvider(config)._runtime(COMPUTER)
    assert runtime._helper_prepare_browsing is enabled


@pytest.mark.asyncio
@pytest.mark.parametrize("finish", [0, 1, 75, None])
async def test_browser_receipt_only_certifies_python(plans, finish):
    installer, release, _, _ = plans
    choice = RuntimeChoice("minimal", False, ("browsing",))
    plan = release.plan(choice, system_python=False)
    installer.runtime._helper_prepare_browsing = True
    stage = _ssh_bootstrap.preparation_stamp(plan)
    assert stage != plan.fingerprint
    installer.link.helper_prepare.return_value = ScriptResult(
        0, f"{OP} {stage} prep-12345678\n".encode(), b""
    )
    framed = installer.runtime._framed
    framed.return_value = SimpleNamespace(exit_code=finish, timed_out=False)
    attempt = installer.install(release, choice, prepare_for=OP)
    if finish in (75, None):
        with pytest.raises(SandboxTransientError):
            await attempt
    else:
        assert await attempt is framed.return_value
    sent = installer.link.helper_prepare.await_args.args[0]
    assert json.loads(sent.splitlines()[1])["target"] == stage
    assert json.loads(sent.splitlines()[1])["private_links"]
    assert installer.link.helper_prepare.await_args.kwargs["private_links"]
    framed.assert_awaited_once()
    assert 0 < framed.await_args.kwargs["timeout"] <= installer.timeout
    assert "prep-12345678" in framed.await_args.args[1]


@pytest.mark.asyncio
async def test_browser_join_miss_skips_finished_helper_candidates(plans):
    installer, release, _, _ = plans
    choice = RuntimeChoice("minimal", False, ("browsing",))
    plan = release.plan(choice, system_python=False)
    installer.runtime._helper_prepare_browsing = True
    probe = installer.runtime._run_transfer
    probe.return_value = probe.return_value.replace("stale ", "join ")
    installer.runtime._framed.side_effect = [
        SimpleNamespace(exit_code=_ssh_bootstrap.JOIN_MISSED),
        SimpleNamespace(exit_code=0, timed_out=False),
    ]
    stage = _ssh_bootstrap.preparation_stamp(plan)
    installer.link.helper_prepare.return_value = ScriptResult(
        0, f"{OP} {stage} prep-12345678\n".encode(), b""
    )
    result = await installer.install(release, choice, prepare_for=OP)
    assert result.exit_code == 0
    payload = installer.link.helper_prepare.await_args.args[0]
    assert not json.loads(payload.splitlines()[1])["reuse_finished"]


@pytest.mark.asyncio
async def test_launcher_slot_and_command_share_the_deadline(plans):
    installer, release, _, _ = plans
    choice = RuntimeChoice("minimal", False, ("browsing",))
    plan = release.plan(choice, system_python=False)
    source = release.plan(installer.runtime._choice, system_python=False).fingerprint

    async def slow_command(*args, **kwargs):
        await asyncio.sleep(0.2)
        return SimpleNamespace(exit_code=0, timed_out=False)

    installer.runtime._framed.side_effect = slow_command
    deadline = asyncio.get_running_loop().time() + 0.05
    with pytest.raises(SandboxTransientError, match="timed out"):
        await installer._finish_browsing(source, ACTIVE, "prep-12345678", plan, deadline)
    installer.runtime._framed.assert_awaited_once()


def test_only_finish_a_still_pinned_browser_build(plans, tmp_path):
    b = _ssh_bootstrap
    installer, release, _, _ = plans
    choice = RuntimeChoice("minimal", False, ("browsing",))
    plan = release.plan(choice, system_python=False)
    source = release.plan(installer.runtime._choice, system_python=False).fingerprint
    active = tmp_path / b.RUNTIMES / ACTIVE
    active.mkdir(parents=True)
    (active / b.STAMP_FILE).write_text(source + "\n")
    candidate = active.parent / "prep-12345678"
    python = candidate / "venv/bin/python"
    python.parent.mkdir(parents=True)
    python.write_text('#!/bin/sh\necho "$PLAYWRIGHT_BROWSERS_PATH/chromium-42/bin/chrome"\n')
    python.chmod(0o755)
    stamp = candidate / b.STAMP_FILE
    stamp.write_text(b.preparation_stamp(plan) + "\n")
    layers = candidate / (b.STAMP_FILE + ".layers")
    layers.write_text(f"packages={b.package_layer(plan.groups, plan.digest)}\n")
    record = tmp_path / b.COMPUTERS / COMPUTER / b.RUNTIME_RECORD
    record.parent.mkdir(parents=True)
    record.write_text(ACTIVE + "\n")
    pin = record.with_suffix(".full")
    script = b.finish_launchers(COMPUTER, source, ACTIVE, candidate.name, plan, 3)

    def finish():
        return subprocess.run(
            ["bash", "-c", script], env={**os.environ, "HOME": str(tmp_path)}
        ).returncode

    pin.write_text("prep-00000000\n")
    assert finish() == 75
    pin.write_text(candidate.name + "\n")
    for marker in (candidate / b.CARRY_PENDING, record.parent / b.REPAIR_REQUEST):
        marker.touch()
        assert finish() == 75
        marker.unlink()
    for file in (layers, record, active / b.STAMP_FILE):
        original = file.read_text()
        file.write_text("changed\n")
        assert finish() == 75
        file.write_text(original)
    # Block publication after setup. An older backend can replay this
    # stage with its own launchers, so it must not inherit our receipt.
    blocked = candidate / (b.STAMP_FILE + ".new")
    blocked.mkdir()
    assert finish() == 1
    launcher = candidate / "ms-playwright/chromium-42/bin/chrome"
    assert os.access(launcher, os.X_OK)
    assert stamp.read_text().strip() == b.preparation_stamp(plan)
    assert "browsers=" in layers.read_text()
    assert "launcher=" not in layers.read_text()
    blocked.rmdir()
    launcher.unlink()
    assert finish() == 0
    assert os.access(launcher, os.X_OK)
    assert stamp.read_text().strip() == plan.fingerprint
    assert f"launcher={b._hash(b.launcher.LAUNCHER)}" in layers.read_text()
    assert finish() == 0
    # A Chromium the old runtime downloaded takes the launcher's place at the
    # switch, while no other computer runs on this stage.
    downloaded = active / "ms-playwright/chromium-42"
    downloaded.mkdir(parents=True)
    (downloaded / "INSTALLATION_COMPLETE").touch()
    assert finish() == 0
    shutil.rmtree(active / "ms-playwright")
    # A sibling started using the finished stage after the helper selected
    # it. Neither the active nor a prior source may displace its launcher.
    sibling = record.parent.parent / "sibling" / b.RUNTIME_RECORD
    sibling.parent.mkdir()
    sibling.write_text(candidate.name + "\n")
    prior = active.parent / "Previous"
    for origin in (active, prior):
        if origin == prior:
            (active / ".bootstrap.layers").write_text(f"from={prior}\n")
        build = origin / "ms-playwright/chromium-42"
        build.mkdir(parents=True)
        marker = build / "INSTALLATION_COMPLETE"
        marker.touch()
        assert finish() == 75
        assert launcher.exists()
        marker.unlink()
        assert finish() == 0
    layers.write_text("packages=changed\n")
    assert finish() == 75
    assert record.read_text().strip() == ACTIVE


@pytest.mark.parametrize("other", [
    "launcher", "complete", "unknown", "live", "copy_error", "interrupted",
    "symlink", "uncached", "prior", "prior_live", "live_add", "race_complete", "race_partial",
    "source_finishes", "shared_source", "unreadable",
])
def test_browser_join_protects_local_chromium(plans, tmp_path, other):
    import shutil

    b = _ssh_bootstrap
    _, release, _, _ = plans
    choice = RuntimeChoice("minimal", False, ("browsing",))
    plan = release.plan(choice, system_python=False)
    record = tmp_path / b.COMPUTERS / COMPUTER / b.RUNTIME_RECORD
    record.parent.mkdir(parents=True)
    record.write_text(ACTIVE + "\n")
    source = tmp_path / b.RUNTIMES / ACTIVE
    candidate = source.parent / "prep-12345678"
    record.with_suffix(".full").write_text(candidate.name + "\n")
    for root in (source, candidate):
        (root / "venv/bin").mkdir(parents=True)
        (root / "venv/bin/python").symlink_to("/usr/bin/true")
        (root / "bin").mkdir()
        for binary in ("uv", "uvx", "rg"):
            (root / "bin" / binary).symlink_to("/usr/bin/true")
    (candidate / b.STAMP_FILE).write_text(plan.fingerprint + "\n")
    browser = "ms-playwright/chromium-42"
    origin = source
    if other in {"prior", "prior_live"}:
        origin = source.parent / "Previous"
        (source / ".bootstrap.layers").write_text(f"from={origin}\n")
    old = origin / browser
    new = candidate / browser
    old.mkdir(parents=True)
    new.mkdir(parents=True)
    (old / "INSTALLATION_COMPLETE").touch()
    (old / "chrome").write_text("cached")
    video = origin / "ms-playwright/ffmpeg-1013"
    video.mkdir()
    (video / "INSTALLATION_COMPLETE").touch()
    (video / "ffmpeg-linux").write_text("video")
    (new / "chrome").write_text("existing")
    if other in {"uncached", "live_add", "race_complete", "race_partial", "source_finishes"}:
        shutil.rmtree(new.parent)
        (old.parent / ".links").mkdir()
        (old.parent / "abandoned").mkdir()
    elif other == "symlink":
        new.rename(tmp_path / "outside")
        new.symlink_to(tmp_path / "outside")
    elif other == "complete":
        (new / "INSTALLATION_COMPLETE").touch()
    elif other != "unknown":
        (new / ".langalpha-launcher").touch()
    if other in {"live", "prior_live", "live_add", "race_complete", "race_partial", "shared_source"}:
        sibling = record.parent.parent / "sibling" / b.RUNTIME_RECORD
        sibling.parent.mkdir()
        sibling.write_text((ACTIVE if other == "shared_source" else candidate.name) + "\n")
    original_inode = (old / "chrome").stat().st_ino

    tools = tmp_path / "tools"
    tools.mkdir()
    for command in ("cp", "mv"):
        path = shutil.which(command)
        if other == "copy_error" and command == "cp":
            path = "/usr/bin/false"
        if other == "source_finishes" and command == "cp":
            # Chromium was incomplete at the start of the FFmpeg copy.
            marker = old / "INSTALLATION_COMPLETE"
            marker.unlink()
            wrapper = tools / command
            wrapper.write_text(f'#!/bin/sh\ntouch "{marker}"\nexec "{path}" "$@"\n')
            wrapper.chmod(0o755)
        elif other.startswith("race_") and command == "cp":
            # Playwright's download lock is independent of the bootstrap lock.
            wrapper = tools / command
            complete = 'touch "$dst/INSTALLATION_COMPLETE"' if other == "race_complete" else ""
            wrapper.write_text(
                f'#!/bin/sh\ndst="{new}"\n'
                'if mkdir "$dst" 2>/dev/null; then\n'
                f'  echo sibling > "$dst/chrome"\n  {complete}\nfi\n'
                f'exec "{path}" "$@"\n'
            )
            wrapper.chmod(0o755)
        elif other == "interrupted" and command == "mv":
            # Stop after the launcher has moved aside, before publishing Chromium.
            wrapper = tools / command
            wrapper.write_text(f'#!/bin/sh\ncase "$2" in */browser) exit 1;; esac\nexec "{path}" "$@"\n')
            wrapper.chmod(0o755)
            # A Mac publishes with perl, which takes its lock too.
            (tools / "perl").write_text('#!/bin/sh\ncase "$3" in */browser) exit 1;; esac\nexec /usr/bin/perl "$@"\n')
            (tools / "perl").chmod(0o755)
        else:
            (tools / command).symlink_to(path)
    env = dict(os.environ, HOME=str(tmp_path), PATH=f"{tools}:{os.environ['PATH']}")
    join = b.bootstrap_script(lock_wait_s=2, computer=COMPUTER, plan=plan, join_only=True)
    if other == "unreadable":
        old.parent.chmod(0)
        try:
            if os.access(old.parent, os.R_OK):
                pytest.skip("this user can read mode 000")
            result = subprocess.run(["bash", "-c", join], env=env, capture_output=True)
            assert result.returncode == 1
            assert b"Check permissions" in result.stderr
            assert record.read_text().strip() == ACTIVE
        finally:
            old.parent.chmod(0o700)
        assert (old / "chrome").read_text() == "cached"
        return
    code = subprocess.run(["bash", "-c", join], env=env).returncode
    if other.startswith("race_"):
        assert (new / "chrome").read_text().strip() == "sibling"
        if other == "race_complete":
            assert code == 0
            assert record.read_text().strip() == candidate.name
        else:
            assert code == 1
            assert record.read_text().strip() == ACTIVE
            assert (old / "chrome").read_text() == "cached"
            assert not (candidate / b.CARRY_PENDING).exists()
            # Once the sibling finishes, this runtime can be joined again.
            (new / "INSTALLATION_COMPLETE").touch()
            assert subprocess.run(["bash", "-c", join], env=env).returncode == 0
            assert record.read_text().strip() == candidate.name
        return
    skip = other in {"live", "prior_live", "symlink", "unknown"}
    if skip or other in {"copy_error", "interrupted"}:
        assert code == (b.JOIN_MISSED if skip else 1)
        assert record.read_text().strip() == ACTIVE
        assert (old / "chrome").read_text() == "cached"
        if other == "interrupted":
            assert not new.exists()
            assert (candidate / b.CARRY_PENDING).exists()
            assert subprocess.run(["bash", "-c", join], env=env).returncode == b.JOIN_MISSED
            # The next full attempt can collect the unusable pin before
            # allocating another venv. No archives exist in this fixture.
            retry = b.bootstrap_script(lock_wait_s=2, computer=COMPUTER, plan=plan)
            assert subprocess.run(["bash", "-c", retry], env=env).returncode != 0
            assert not record.with_suffix(".full").exists()
            assert not candidate.exists()
            assert record.read_text().strip() == ACTIVE
        else:
            assert (new / "chrome").read_text() == "existing"
    else:
        assert code == 0
        assert record.read_text().strip() == candidate.name
        assert (new / "INSTALLATION_COMPLETE").exists()
        if other == "shared_source":
            assert (new / "chrome").stat().st_ino != original_inode
            assert (old / "chrome").read_text() == "cached"
        if other == "launcher":
            assert (new / "chrome").stat().st_ino == original_inode
        assert not (new.parent / ".links").exists()
        assert not (new.parent / "abandoned").exists()
        assert (candidate / "ms-playwright/ffmpeg-1013/ffmpeg-linux").read_text() == "video"
        assert (new / "chrome").read_text() == ("existing" if other == "complete" else "cached")
