"""Exercise the same isolated Python command that the SSH machine receives."""

import asyncio
import errno
import hashlib
import io
import json
import os
import shlex
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from harness.config.core import MCPServerConfig
from harness.core.mcp_schema import MCPToolInfo
from harness.core.paths import SandboxLayout
from harness.core.project_context import ProjectContext
from harness.core.sandbox import (
    _asset_receiver,
    _tool_reconcile,
    asset_batch,
    assets,
    tool_overlay,
)
from harness.core.sandbox._shared import _hash_dict
from harness.core.sandbox.providers.ssh import SSHProvider
from harness.core.sandbox.runtime import ExecResult, SandboxProvider
from harness.core.sandbox.files import FileOverCap
from harness.core.sandbox.sandbox import Sandbox
from harness.core.sandbox.tree_upload import TreeUploadError
from harness.core.tool_generator import ToolFunctionGenerator

pytestmark = pytest.mark.asyncio


class Machine:
    asset_installer = Sandbox.asset_installer
    _read_unified_manifest = assets._read_unified_manifest

    def __init__(self, root):
        self._work_dir = str(root)
        self.layout = SandboxLayout(str(root))
        for directory in self.layout.setup_dirs:
            Path(directory).mkdir(parents=True, exist_ok=True)
        self._unified_manifest_path = self.layout.manifest
        self.provider = object.__new__(SSHProvider)
        self.runtime = object()
        self.archives = []
        self.commands = []

    async def _upload_call(self, data, path, **kwargs):
        self.archives.append(data)
        Path(path).write_bytes(data)

    async def _exec_call(self, cmd, **kwargs):
        self.commands.append(cmd)
        proc = await asyncio.create_subprocess_shell(
            "umask 022; " + cmd,
            env={
                **os.environ,
                "PATH": f"{Path(sys.executable).parent}:{os.environ['PATH']}",
            },
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await proc.communicate()
        return ExecResult(stdout.decode(), stderr.decode(), proc.returncode)

    async def adownload_file_bytes(self, path):
        return Path(path).read_bytes() if Path(path).exists() else None

    async def adownload_file_bytes_capped(self, path, cap):
        data = await self.adownload_file_bytes(path)
        if data and len(data) > cap(data):
            raise FileOverCap(cap(data))
        return data

    def members(self):
        with tarfile.open(fileobj=io.BytesIO(self.archives[-1])) as archive:
            return archive.getnames()[1:]


@pytest.fixture
def machine(tmp_path):
    return Machine(tmp_path / "Bob's computer")


def files(value=b"old"):
    return [(value, Path("pkg/main.py"), None), (b"run", Path("bin/launch"), 0o755)]


def hashes(entries):
    return {str(name): hashlib.sha256(data).hexdigest() for data, name, _ in entries}


async def installed_version(machine):
    return (await asset_batch.package_receipt(machine)).partition(b":")[0] or None


async def test_cold_then_delta_preserves_other_files_and_permissions(machine):
    assert not isinstance(
        SandboxProvider.asset_installer, asset_batch.SSHAssetInstaller
    )
    original = files()
    await machine.asset_installer.upload_packages(machine, original, {})
    assert len(machine.archives) == len(machine.commands) == 1
    root = Path(machine.layout.internal_src)
    private, launcher = root / "pkg/main.py", root / "bin/launch"
    assert stat.S_IMODE(private.stat().st_mode) == 0o600
    assert stat.S_IMODE(launcher.stat().st_mode) == 0o755
    untouched = launcher.stat().st_ino
    (root / "mcp_client.py").write_text("other module")
    changed = files(b"new")
    await machine.asset_installer.upload_packages(machine, changed, hashes(original))
    assert machine.members() == ["_internal/src/pkg/main.py"]
    assert private.read_bytes() == b"new"
    assert launcher.stat().st_ino == untouched
    assert (root / "mcp_client.py").read_text() == "other module"
    assert await installed_version(machine) == _hash_dict(hashes(changed)).encode()


@pytest.mark.parametrize("damage", ["missing", "content", "mode"])
async def test_changed_base_retries_whole_batch_once(machine, damage):
    await machine.asset_installer.upload_packages(machine, files(), {})
    launcher = Path(machine.layout.internal_src, "bin/launch")
    if damage == "missing":
        launcher.unlink()
    elif damage == "content":
        launcher.write_bytes(b"wrong")
    else:
        launcher.chmod(0o600)
    assert await machine.asset_installer.upload_packages(
        machine, files(), hashes(files())
    )
    assert len(machine.archives) == 3
    assert len(machine.members()) == 2
    assert launcher.read_bytes() == b"run"
    assert stat.S_IMODE(launcher.stat().st_mode) == 0o755


@pytest.mark.parametrize("result", ["committed", "superseded", "absent"])
async def test_package_resend_checks_receipt_once(machine, monkeypatch, result):
    execute = machine._exec_call
    receipt = Path(machine.layout.internal, _asset_receiver.RECEIPT)

    async def lose_reply(cmd, **kwargs):
        if len(machine.archives) == 1 or result == "absent":
            return ExecResult("", "", _asset_receiver.ARCHIVE_GONE)
        assert (await execute(cmd, **kwargs)).exit_code == 0
        if result == "superseded":
            receipt.write_bytes(b"other:writer")
        return await execute(cmd, **kwargs)

    monkeypatch.setattr(machine, "_exec_call", lose_reply)
    install = machine.asset_installer.upload_packages(machine, files(), {})
    if result == "committed":
        assert await install
    else:
        with pytest.raises(TreeUploadError):
            await install
    assert len(machine.archives) == 2


@pytest.mark.parametrize("tools", [False, True])
@pytest.mark.parametrize("elapsed", [32, 61])
async def test_replay_waits_for_the_receiver_that_consumed_the_archive(
    machine, monkeypatch, tools, elapsed
):
    execute = machine._exec_call
    internal = Path(machine.layout.internal)
    paused, waiting = internal / "paused", internal / "waiting"

    # Pause the first receiver after it consumes the archive. Release it
    # only when the replay has actually contended on the publication lock.
    async def overlap(cmd, **kwargs):
        point = "                path.unlink()"
        pause = """
                marker = path.parent / "paused"
                marker.touch()
                deadline = time.monotonic() + 8
                while marker.exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
"""
        first = asyncio.create_task(execute(cmd.replace(point, point + pause), **kwargs))
        contended = f"""except BlockingIOError:
            time.monotonic = lambda clock=clock: clock() + {elapsed}
            (Path(sys.argv[1]).parent / "waiting").touch()
            (Path(sys.argv[1]).parent / "paused").unlink(missing_ok=True)"""
        try:
            async with asyncio.timeout(8):
                while not paused.exists():
                    assert not first.done()
                    await asyncio.sleep(0.01)
                replay = cmd.replace("except BlockingIOError:", contended)
                replay = replay.replace("import time\n", "import time\nclock = time.monotonic\n")
                result = await execute(replay, **kwargs)
        finally:
            paused.unlink(missing_ok=True)
            original = await first
        assert original.exit_code == 0
        assert waiting.exists()
        return result

    monkeypatch.setattr(machine, "_exec_call", overlap)
    if tools:
        machine.tool_generator = ToolFunctionGenerator()
        machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[]))
        install = tool_overlay.install_tool_modules(
            machine, project=ProjectContext("alpha", "alpha"),
            mcp_registry=SimpleNamespace(get_all_tools=lambda: {}), tool_version="v1",
        )
    else:
        install = machine.asset_installer.upload_packages(machine, files(), {})
    if elapsed > 60:
        error = tool_overlay.ToolOverlayError if tools else TreeUploadError
        with pytest.raises(error, match="Publication outcome unknown"):
            await install
    else:
        await install
    assert len(machine.archives) == 1


async def test_lost_package_reply_acknowledges_receipt_without_republishing(
    machine, monkeypatch
):
    execute = machine._exec_call

    async def lose_first_reply(cmd, **kwargs):
        result = await execute(cmd, **kwargs)
        if len(machine.commands) == 1:
            assert result.exit_code == 0
            return await execute(cmd, **kwargs)
        return result

    monkeypatch.setattr(machine, "_exec_call", lose_first_reply)
    await machine.asset_installer.upload_packages(machine, files(), {})
    assert len(machine.archives) == 1
    assert len(machine.commands) == 2
    assert await installed_version(machine) == _hash_dict(hashes(files())).encode()
    assert not list(Path(machine.layout.internal).glob(".assets-*"))


@pytest.mark.parametrize(
    "next_folder, interrupted",
    [(None, False), ("alpha", False), ("beta", False), ("beta", True)],
)
async def test_lost_tool_reply_never_republishes(
    machine, monkeypatch, next_folder, interrupted
):
    machine.tool_generator = ToolFunctionGenerator()
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[]))
    execute = machine._exec_call

    async def sync(folder, version):
        await tool_overlay.install_tool_modules(
            machine,
            project=ProjectContext(folder, folder),
            mcp_registry=SimpleNamespace(get_all_tools=lambda: {}),
            tool_version=version,
        )

    async def lose_reply(cmd, **kwargs):
        if machine.commands:
            return await execute(cmd, **kwargs)
        if interrupted:
            cmd = cmd.replace('os.replace(staged, args["ledger"])', "raise SystemExit(44)")
        result = await execute(cmd, **kwargs)
        assert result.exit_code == (44 if interrupted else 0)
        if next_folder:
            await sync(next_folder, "v2")
        return await execute(cmd, **kwargs)

    monkeypatch.setattr(machine, "_exec_call", lose_reply)
    if interrupted or next_folder == "alpha":
        with pytest.raises(tool_overlay.ToolOverlayError):
            await sync("alpha", "v1")
    else:
        await sync("alpha", "v1")
    ledger = json.loads(Path(machine.layout.union_ledger).read_bytes())
    assert ledger["publications"]["alpha"].startswith(":") == interrupted
    if next_folder:
        assert ledger["tool_versions"][next_folder] == "v2"
    else:
        assert ledger["tool_versions"]["alpha"] == "v1"
    assert len(machine.archives) == (2 if next_folder else 1)


@pytest.mark.parametrize("lost_at", ["open", "unlink", "stage", "consumed_during_stage"])
async def test_only_missing_archive_requests_replay(machine, monkeypatch, lost_at):
    path = Path(machine.layout.internal, "test.tar.gz")
    archive, _ = asset_batch._package_archive(
        files(), {}, full=True, expected=b"", publication="one"
    )
    if lost_at != "open":
        path.write_bytes(archive)

    def missing(*args, **kwargs):
        if lost_at == "consumed_during_stage":
            path.unlink()
            raise OSError("legacy link replaced")
        raise FileNotFoundError("lost")

    if lost_at == "unlink":
        original = Path.unlink

        def consumed(path, **kwargs):
            original(path, **kwargs)
            if not kwargs.get("missing_ok"):
                raise FileNotFoundError("lost")

        monkeypatch.setattr(Path, "unlink", consumed)
    elif lost_at in ("stage", "consumed_during_stage"):
        monkeypatch.setattr(_asset_receiver, "stage", missing)

    if lost_at == "stage":
        with pytest.raises(FileNotFoundError, match="lost"):
            _asset_receiver.install(path, hashlib.sha256(archive).hexdigest(), None)
    else:
        with pytest.raises(SystemExit) as exc:
            _asset_receiver.install(path, hashlib.sha256(archive).hexdigest(), None)
        assert exc.value.code == _asset_receiver.ARCHIVE_GONE


async def test_cancel_after_upload_cleans_archive(machine, monkeypatch):
    upload = machine._upload_call

    async def cancel(*args, **kwargs):
        await upload(*args, **kwargs)
        raise asyncio.CancelledError

    monkeypatch.setattr(machine, "_upload_call", cancel)
    with pytest.raises(asyncio.CancelledError):
        await machine.asset_installer.upload_packages(machine, files(), {})
    assert not list(Path(machine.layout.internal).glob(".assets-*"))


async def test_truncated_transfer_and_unsafe_paths_never_publish(machine, monkeypatch):
    root = Path(machine.layout.internal_src)
    outside = root.parent / "other"
    outside.mkdir()
    (root / "bin").symlink_to(outside, target_is_directory=True)
    with pytest.raises(TreeUploadError, match="symlink"):
        await machine.asset_installer.upload_packages(machine, files(), {})
    assert not list(outside.iterdir())
    with pytest.raises(ValueError, match="Invalid asset path"):
        await machine.asset_installer.upload_packages(
            machine, [(b"x", Path("../outside"), None)], {}
        )
    upload = machine._upload_call

    async def truncate(data, *args, **kwargs):
        await upload(data[:-10], *args, **kwargs)

    monkeypatch.setattr(machine, "_upload_call", truncate)
    with pytest.raises(TreeUploadError, match="digest mismatch"):
        await machine.asset_installer.upload_packages(machine, files(), {})
    assert not list(Path(machine.layout.internal).glob(".assets-*"))
    assert not (root / "pkg/main.py").exists()


def receive_locally(monkeypatch):
    """Run the real receiver in-process so a fault can target one filesystem call."""

    async def receive(machine, archive, *, claim=None):
        path = Path(machine.layout.internal, "test.tar.gz")
        path.write_bytes(archive)
        try:
            with redirect_stdout(io.StringIO()) as stdout:
                _asset_receiver.install(
                    path, hashlib.sha256(archive).hexdigest(), _tool_reconcile.reconcile
                )
        except OSError as exc:
            return ExecResult("", str(exc), 1)
        finally:
            assert not path.exists()
        return ExecResult(stdout.getvalue(), "", 0)

    monkeypatch.setattr(asset_batch, "_transfer", receive)


def interrupt_publication(monkeypatch, after=None):
    receive_locally(monkeypatch)
    replace = os.replace

    def interrupt(tmp, out):
        replace(tmp, out)
        if Path(tmp).name.isdigit() and (after is None or Path(out) == after):
            raise OSError("interrupted")

    monkeypatch.setattr(os, "replace", interrupt)


@pytest.mark.parametrize("packages", [{}, hashes(files())])
async def test_missing_receipt_only_allows_empty_packages(machine, packages):
    module = {"files": packages, "version": _hash_dict(packages)}
    manifest = {"schema_version": 1, "modules": {"internal_packages": module}}
    Path(machine.layout.manifest).write_text(json.dumps(manifest))
    result = (await machine.asset_installer.read_snapshot(machine))[0]
    actual = result["modules"]["internal_packages"]
    assert actual == ({"files": packages} if packages else module)


async def test_receipt_read_failure_does_not_authorize_a_fresh_install(
    machine, monkeypatch
):
    async def fail(path, cap):
        raise TimeoutError("receipt unavailable")

    monkeypatch.setattr(machine, "adownload_file_bytes_capped", fail)
    with pytest.raises(TimeoutError, match="receipt unavailable"):
        await machine.asset_installer.upload_packages(machine, files(), {}, force=True)
    assert not machine.archives


async def test_interruption_cannot_fool_worker_requesting_previous_version(
    machine, monkeypatch
):
    original = hashes(files())
    await machine.asset_installer.upload_packages(machine, files(), {})
    manifest = {
        "schema_version": 1,
        "modules": {
            "internal_packages": {"version": _hash_dict(original), "files": original}
        },
    }
    Path(machine.layout.manifest).write_text(json.dumps(manifest))
    assert (await machine.asset_installer.read_snapshot(machine))[0] == manifest
    with monkeypatch.context() as patch:
        interrupt_publication(patch)
        with pytest.raises(TreeUploadError, match="interrupted"):
            await machine.asset_installer.upload_packages(
                machine, files(b"partial"), {}
            )
    path = Path(machine.layout.internal_src, "pkg/main.py")
    assert path.read_bytes() == b"partial"
    # A pre-batch worker reads only the unified manifest. It too must
    # reinstall its packages if we die before restoring a consistent set.
    legacy = await assets._read_unified_manifest(machine)
    assert legacy["modules"]["internal_packages"] == {"files": original}
    partial = (await machine.asset_installer.read_snapshot(machine))[0]
    assert partial["modules"]["internal_packages"] == {"files": original}
    await machine.asset_installer.upload_packages(machine, files(), original)
    assert path.read_bytes() == b"old"
    # The final manifest write belongs to the caller, after all uploads.
    assert await installed_version(machine) == _hash_dict(original).encode()
    Path(machine.layout.manifest).write_text(json.dumps(manifest))
    assert (await machine.asset_installer.read_snapshot(machine))[0] == manifest


async def test_retire_legacy_package_added_after_sender_snapshot(machine):
    upload = machine.asset_installer.upload_packages
    await upload(machine, files(), {})
    receipt = (await machine.asset_installer.read_snapshot(machine)).receipt
    extra = Path(machine.layout.internal_src, "legacy.py")
    extra.write_bytes(b"legacy")
    previous = hashes(files() + [(b"legacy", Path(extra.name), None)])
    manifest = {
        "schema_version": 1,
        "modules": {
            "internal_packages": {"version": _hash_dict(previous), "files": previous},
            "skills": {"version": "unchanged"},
        },
    }
    Path(machine.layout.manifest).write_text(json.dumps(manifest))
    await upload(machine, files(), hashes(files()), expected_receipt=receipt)
    assert not extra.exists()
    del manifest["modules"]["internal_packages"]["version"]
    assert await assets._read_unified_manifest(machine) == manifest


@pytest.mark.parametrize("at_receipt", [False, True])
async def test_interrupted_adoption_leaves_untracked_omitted_file(machine, monkeypatch, at_receipt):
    upload = machine.asset_installer.upload_packages
    await upload(machine, files(), {})
    local = Path(machine.layout.internal_src, "optional.py")
    local.write_bytes(b"local")
    local.chmod(0o600)
    extra = [(b"local", Path("optional.py"), None)]
    with monkeypatch.context() as patch:
        if at_receipt:
            receive_locally(patch)
            replace = os.replace

            def fail_commit(tmp, out):
                if Path(tmp).name == "version":
                    raise OSError("interrupted")
                replace(tmp, out)

            patch.setattr(os, "replace", fail_commit)
        else:
            interrupt_publication(patch)
        with pytest.raises(TreeUploadError, match="interrupted"):
            await upload(machine, files(b"new") + extra, hashes(files() + extra))
    await upload(machine, files(), {})
    assert local.read_bytes() == b"local"
    assert not await upload(machine, files() + extra, hashes(files() + extra))
    with monkeypatch.context() as patch:
        receive_locally(patch)
        replace = os.replace

        def stop_after_dirty(tmp, out):
            replace(tmp, out)
            if Path(tmp).name == "pending":
                raise OSError("lost worker")

        patch.setattr(os, "replace", stop_after_dirty)
        with pytest.raises(TreeUploadError, match="lost worker"):
            await upload(machine, files(), {})
    await upload(machine, files(), {})
    assert not local.exists()


@pytest.mark.parametrize("interruption", ["no_links", "after_rename"])
async def test_retirement_preserves_file_outside_rollback_tree(
    machine, monkeypatch, interruption
):
    upload = machine.asset_installer.upload_packages
    old = files() + [(b"base", Path("pkg/data/item"), None)]
    await upload(machine, old, {})
    internal = Path(machine.layout.internal)
    item = internal / "src/pkg/data/item"
    replace = os.replace

    def stop(src, dst):
        replace(src, dst)
        if src == item:
            raise OSError("interrupted")

    def unsupported(src, dst):
        raise OSError(errno.EOPNOTSUPP, "no hard links")

    with monkeypatch.context() as patch:
        receive_locally(patch)
        if interruption == "after_rename":
            item.write_bytes(b"edited")
            patch.setattr(os, "replace", stop)
            with pytest.raises(TreeUploadError, match="interrupted"):
                await upload(machine, files(), hashes(old))
        else:
            patch.setattr(os, "link", unsupported)
            await upload(machine, files(), hashes(old))
    await upload(machine, files() + [(b"file", Path("pkg/data"), None)], {})
    assert item.parent.read_bytes() == b"file"
    (saved,) = internal.glob(".retired-packages-*/pkg/data/item")
    assert saved.read_bytes() == (b"edited" if interruption == "after_rename" else b"base")


async def test_retired_source_disappears_before_rename(machine, monkeypatch):
    upload = machine.asset_installer.upload_packages
    await upload(machine, files(), {})
    old = Path(machine.layout.internal_src, "pkg/main.py")
    replace = os.replace

    def disappear(src, dst):
        if src == old:
            old.unlink()
        replace(src, dst)

    receive_locally(monkeypatch)
    monkeypatch.setattr(os, "replace", disappear)
    await upload(machine, files()[1:], hashes(files()))
    assert not old.exists()
    assert await installed_version(machine) == _hash_dict(hashes(files()[1:])).encode()


@pytest.mark.parametrize("at_unlink", [False, True])
async def test_open_writer_during_retirement_survives(machine, monkeypatch, at_unlink):
    await machine.asset_installer.upload_packages(machine, files(), {})
    internal = Path(machine.layout.internal)
    digest = _asset_receiver.stream_digest

    unlink = Path.unlink

    def edit_after_hash(source):
        result = digest(source)
        if not at_unlink:
            writer.write(b"new")
            writer.flush()
        return result

    def edit_at_unlink(path):
        if at_unlink:
            writer.write(b"new")
            writer.flush()
        unlink(path)

    monkeypatch.setattr(Path, "unlink", edit_at_unlink)
    monkeypatch.setattr(_asset_receiver, "stream_digest", edit_after_hash)
    with (internal / "src/pkg/main.py").open("r+b") as writer:
        _asset_receiver.retire_packages(
            Path(machine.layout.root), internal,
            {"_internal/src/pkg/main.py": [hashes(files())["pkg/main.py"]]}, {},
        )
    (saved,) = internal.glob(".retired-packages-*/pkg/main.py")
    assert saved.read_bytes() == b"new"


async def test_recovery_keeps_open_edited_inode_on_writable_mount(machine, monkeypatch):
    await machine.asset_installer.upload_packages(machine, files(), {})
    internal = Path(machine.layout.internal)
    pkg = internal / "src/pkg"
    old = pkg / "main.py"
    replace = os.replace
    mkdtemp = tempfile.mkdtemp

    def mounted(src, dst):
        if not dst.is_relative_to(pkg):
            raise OSError(errno.EXDEV, "different devices")
        replace(src, dst)

    def restricted(*args, **kwargs):
        if kwargs["dir"] == internal / "src":
            raise PermissionError("search only")
        return mkdtemp(*args, **kwargs)

    def full(*args):
        raise OSError(errno.ENOSPC, "no room for a second copy")

    monkeypatch.setattr(os, "replace", mounted)
    monkeypatch.setattr(tempfile, "mkdtemp", restricted)
    monkeypatch.setattr(shutil, "copyfileobj", full)
    old.write_bytes(b"edit")
    with old.open("ab") as writer:
        _asset_receiver.retire_packages(
            internal.parent, internal,
            {"_internal/src/pkg/main.py": [hashes(files())["pkg/main.py"]]}, {},
        )
        writer.write(b" after retirement")
    (saved,) = pkg.glob(".retired-packages-*/main.py")
    assert saved.read_bytes() == b"edit after retirement"
    assert not old.exists()


async def test_atomic_save_during_retirement_survives(machine, monkeypatch):
    await machine.asset_installer.upload_packages(machine, files(), {})
    path = Path(machine.layout.internal_src, "pkg/main.py")
    digest = _asset_receiver.stream_digest

    def save_after_hash(source):
        result = digest(source)
        edited = path.with_suffix(".tmp")
        edited.write_bytes(b"mine")
        edited.replace(path)
        return result

    monkeypatch.setattr(_asset_receiver, "stream_digest", save_after_hash)
    _asset_receiver.retire_packages(
        Path(machine.layout.root), Path(machine.layout.internal),
        {"_internal/src/pkg/main.py": [hashes(files())["pkg/main.py"]]}, {},
    )
    assert path.read_bytes() == b"mine"


async def test_tool_claims_publish_with_files_and_recover_under_lock(
    machine, monkeypatch
):
    machine.tool_generator = ToolFunctionGenerator()
    server = MCPServerConfig(
        name="demo", transport="http", url="https://example.invalid", source="user"
    )
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[server]))
    tools = [
        MCPToolInfo("lookup", "Example.", {"type": "object", "properties": {}}, "demo")
    ]
    registry = SimpleNamespace(get_all_tools=lambda: {"demo": tools})

    async def install(name):
        project = ProjectContext(name, name)
        Path(machine.layout.for_workspace(name).tools).mkdir(
            parents=True, exist_ok=True
        )
        await tool_overlay.install_tool_modules(
            machine, project=project, mcp_registry=registry, tool_version="v1"
        )

    ledger = Path(machine.layout.union_ledger)
    await asyncio.gather(install("alpha"), install("beta"))
    assert json.loads(ledger.read_text())["tool_versions"] == {
        "alpha": "v1",
        "beta": "v1",
    }
    assert len(machine.archives) == len(machine.commands) == 2
    assert stat.S_IMODE(Path(machine.layout.tools, "demo.py").stat().st_mode) == 0o600
    for name in ("alpha", "beta"):
        ws = machine.layout.for_workspace(name)
        assert Path(ws.tools, "demo.py").is_file()
        doc = Path(ws.tools_docs, "demo/lookup.md")
        assert stat.S_IMODE(doc.stat().st_mode) == 0o644

    before = ledger.read_bytes()
    with monkeypatch.context() as patch:
        receive_locally(patch)
        original = open

        def denied(path, *args, **kwargs):
            if Path(path) == ledger:
                raise PermissionError("cannot read ledger under lock")
            return original(path, *args, **kwargs)

        patch.setattr(_tool_reconcile, "open", denied, raising=False)
        with pytest.raises(tool_overlay.ToolOverlayError):
            await install("gamma")
    assert ledger.read_bytes() == before

    with monkeypatch.context() as patch:
        interrupt_publication(patch)
        with pytest.raises(tool_overlay.ToolOverlayError):
            await install("alpha")
    dirty = json.loads(ledger.read_text())
    assert dirty["tool_versions"] == {}
    assert dirty["claims"]["demo"] == ["alpha", "beta"]
    assert dirty["publications"]["alpha"].startswith(":")
    await install("alpha")
    assert json.loads(ledger.read_text())["tool_versions"] == {"alpha": "v1"}


async def test_two_workers_updating_different_files_cannot_publish_a_mixed_version(
    machine,
):
    before = hashes(files())
    await machine.asset_installer.upload_packages(machine, files(), {})
    left = files(b"worker A")
    right = [files()[0], (b"worker B", Path("bin/launch"), 0o755)]
    base = await asset_batch.package_receipt(machine)
    results = await asyncio.gather(
        machine.asset_installer.upload_packages(
            machine, left, before, expected_receipt=base
        ),
        machine.asset_installer.upload_packages(
            machine, right, before, expected_receipt=base
        ),
        return_exceptions=True,
    )
    assert results.count(True) == 1
    (error,) = (result for result in results if isinstance(result, BaseException))
    assert isinstance(error, TreeUploadError) and "superseded" in str(error)
    assert len(machine.archives) == 3
    root = Path(machine.layout.internal_src)
    installed = hashes(
        [((root / name).read_bytes(), name, mode) for _, name, mode in files()]
    )
    assert installed in (hashes(left), hashes(right))
    assert await installed_version(machine) == _hash_dict(installed).encode()


@pytest.mark.parametrize(
    "race", ["snapshot", "replay", "force", "full_retry", "same_version"]
)
async def test_delayed_package_cannot_retire_a_successor(machine, monkeypatch, race):
    upload = machine.asset_installer.upload_packages
    initial = files()
    successor = files(b"new") + [(b"extra", Path("extra.py"), None)]
    await upload(machine, initial, {})
    base = (await machine.asset_installer.read_snapshot(machine)).receipt
    root = Path(machine.layout.internal_src)
    execute = machine._exec_call
    if race == "full_retry":
        # Force the first delta to request a full archive.
        (root / "bin/launch").unlink()

    async def intervene(cmd, **kwargs):
        monkeypatch.setattr(machine, "_exec_call", execute)
        if race == "replay":
            assert (await execute(cmd, **kwargs)).exit_code == 0
        if race == "full_retry":
            result = await execute(cmd, **kwargs)
            assert result.exit_code == _asset_receiver.BASE_CHANGED
        await upload(machine, successor, {}, force=True)
        if race == "full_retry":
            return result
        return await execute(cmd, **kwargs)

    if race in ("snapshot", "same_version"):
        await upload(machine, successor, {})
        if race == "same_version":
            await upload(machine, initial, {})
    else:
        monkeypatch.setattr(machine, "_exec_call", intervene)
    with pytest.raises(
        TreeUploadError, match="exit 92" if race == "replay" else "superseded"
    ):
        await upload(
            machine,
            files(b"late"),
            hashes(initial),
            expected_receipt=base,
            force=race == "force",
        )
    winner = initial if race == "same_version" else successor
    assert await installed_version(machine) == _hash_dict(hashes(winner)).encode()
    for data, name, _ in winner:
        assert (root / name).read_bytes() == data
    # A fresh rollback can intentionally retire the extra file.
    await upload(machine, initial, hashes(winner))
    assert not (root / "extra.py").exists()


async def test_out_of_space_before_publication_keeps_previous_install(
    machine, monkeypatch
):
    await machine.asset_installer.upload_packages(machine, files(), {})
    old = await installed_version(machine)
    receive_locally(monkeypatch)
    original_open = Path.open

    def full_disk(self, mode="r", *args, **kwargs):
        if mode == "xb":
            raise OSError(28, "No space left on device")
        return original_open(self, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", full_disk)
    with pytest.raises(TreeUploadError, match="No space left"):
        await machine.asset_installer.upload_packages(
            machine, files(b"update"), hashes(files())
        )
    assert await installed_version(machine) == old
    assert Path(machine.layout.internal_src, "pkg/main.py").read_bytes() == b"old"
    assert not list(Path(machine.layout.internal).glob(".assets-*"))


@pytest.mark.parametrize("stamp", ["absent", "oversized", "legacy"])
async def test_first_sync_verifies_old_files_without_retransmitting(machine, stamp):
    original = hashes(files())
    receipt = Path(machine.layout.internal, asset_batch.RECEIPT)
    if stamp == "legacy":
        receipt.write_text(_hash_dict(original))
    elif stamp == "oversized":
        receipt.write_bytes(b"x" * (asset_batch.RECEIPT_LIMIT + 1))
    root = Path(machine.layout.internal_src)
    for data, name, mode in files():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_bytes(data)
        (root / name).chmod(mode or 0o600)
    await machine.asset_installer.upload_packages(machine, files(), original)
    assert machine.members() == []
    assert len(receipt.read_bytes()) <= asset_batch.RECEIPT_LIMIT
    assert await installed_version(machine) == _hash_dict(original).encode()


@pytest.mark.parametrize("python39", [False, True], ids=["system", "python3.9"])
async def test_system_python_installs_and_verifies_large_member(
    machine, monkeypatch, tmp_path, python39
):
    # A missing env.sh can leave the receiver on macOS system Python 3.9.
    execute = machine._exec_call
    search_path = os.defpath
    if python39:
        interpreter = (
            "/usr/bin/python3"
            if sys.platform == "darwin"
            else shutil.which("python3.9")
        )
        if (
            not interpreter
            or subprocess.run(
                [
                    interpreter,
                    "-I",
                    "-c",
                    "import sys; sys.exit(sys.version_info[:2] != (3, 9))",
                ]
            ).returncode
        ):
            pytest.skip("Python 3.9 unavailable")
        (tmp_path / "python3").symlink_to(interpreter)
        search_path = str(tmp_path)

    async def system_python(cmd, **kwargs):
        return await execute(f"PATH={shlex.quote(search_path)}:$PATH; " + cmd, **kwargs)

    monkeypatch.setattr(machine, "_exec_call", system_python)
    content = b"x" * (512 * 1024) + b"last chunk"
    initial = files(content)
    upload = machine.asset_installer.upload_packages
    await upload(machine, initial, {})
    path = Path(machine.layout.internal_src, "pkg/main.py")
    assert path.read_bytes() == content
    path.write_bytes(content[:-1])
    await upload(machine, initial, hashes(initial))
    assert path.read_bytes() == content
    assert len(machine.archives) == 3  # initial, delta, full retry


async def test_failed_interpreter_launch_cleans_private_archive(machine, monkeypatch):
    execute = machine._exec_call

    async def unavailable(cmd, **kwargs):
        return await execute("python3() { return 127; }; " + cmd, **kwargs)

    monkeypatch.setattr(machine, "_exec_call", unavailable)
    with pytest.raises(TreeUploadError, match="exit 127"):
        await machine.asset_installer.upload_packages(machine, files(), {})
    assert not list(Path(machine.layout.internal).glob(".assets-*"))


@pytest.mark.parametrize("preexisting", [None, b"local", b"value = 2"])
async def test_reverting_interrupted_package_addition_restores_import(
    machine, monkeypatch, preexisting
):
    root = Path(machine.layout.internal_src)
    original = [(b"value = 1", Path("example.py"), None)]
    replacement = [(b"value = 2", Path("example/__init__.py"), None)]
    await machine.asset_installer.upload_packages(machine, original, {})
    (root / "example").mkdir()
    if preexisting:
        (root / "example/__init__.py").write_bytes(preexisting)
    note = root / "example/note"
    note.write_bytes(b"keep me")
    with monkeypatch.context() as patch:
        interrupt_publication(patch)
        with pytest.raises(TreeUploadError, match="interrupted"):
            await machine.asset_installer.upload_packages(
                machine, replacement, hashes(original)
            )
    assert (root / "example/__init__.py").exists()
    await machine.asset_installer.upload_packages(machine, original, hashes(original))
    assert not (root / "example/__init__.py").exists()
    assert note.read_bytes() == b"keep me"
    assert (
        subprocess.check_output(
            [sys.executable, "-B", "-c", "import example; print(example.value)"],
            cwd=root,
        )
        == b"1\n"
    )
    await machine.asset_installer.upload_packages(
        machine, replacement, hashes(original)
    )
    assert not (root / "example.py").exists()


@pytest.mark.parametrize("invalid", [b"\xef\xbb\xbf{}", "{}".encode("utf-16")])
async def test_strict_ledger_matches_receiver_encoding(machine, invalid):
    Path(machine.layout.union_ledger).write_bytes(invalid)
    with pytest.raises(ValueError):
        await tool_overlay.read_union_ledger(machine, machine.layout)


async def test_legacy_manifest_does_not_read_non_files(tmp_path, monkeypatch):
    path = tmp_path / ".sandbox_manifest.json"
    os.mkfifo(path)

    def unexpected(*args):
        pytest.fail("reading the FIFO would block installation")

    monkeypatch.setattr(Path, "read_bytes", unexpected)
    assert _asset_receiver.legacy_manifest(tmp_path) == (None, {}, True)


@pytest.mark.parametrize("failure", ["denied", "malformed"])
async def test_full_sync_recovers_legacy_inventory_after_manifest_write(
    machine, monkeypatch, failure
):
    internal = Path(machine.layout.internal)
    manifest = Path(machine.layout.manifest)
    old = Path(machine.layout.internal_src, "obsolete.py")
    old.parent.mkdir(parents=True, exist_ok=True)
    old.write_bytes(b"legacy")
    legacy = hashes([(b"legacy", Path(old.name), None)])
    module = {"files": legacy, "version": _hash_dict(legacy)}
    legacy_manifest = {"schema_version": 1, "modules": {"internal_packages": module}}
    original = json.dumps(legacy_manifest).encode()
    if failure == "malformed":
        original = b"{"
    manifest.write_bytes(original)

    async def compute(**kwargs):
        current = hashes(files())
        return {
            "schema_version": 1,
            "layout_version": assets.CURRENT_LAYOUT_VERSION,
            "modules": {
                "internal_packages": {"files": current, "version": _hash_dict(current)},
                "tool_modules": {"version": "tools"},
            },
        }

    async def upload(previous, **kwargs):
        return await machine.asset_installer.upload_packages(
            machine, files(), previous, **kwargs
        )

    machine._wait_ready = machine.ensure_sandbox_ready = AsyncMock()
    machine._tool_refresh_lock = asyncio.Lock()
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[]))
    machine.mcp_registry = None
    machine.computer_id = "test"
    machine.assets = Mock()
    machine._skills_manifest = None
    machine._compute_sandbox_manifest = compute
    machine._upload_internal_packages = upload
    machine._start_internal_mcp_servers = AsyncMock()
    machine._cleanup_legacy_manifests = AsyncMock()
    machine._write_unified_manifest = assets._write_unified_manifest.__get__(machine)
    monkeypatch.setattr(
        assets, "run_layout_migrations", AsyncMock(return_value=assets.CURRENT_LAYOUT_VERSION)
    )
    read = Path.read_bytes

    def denied(path):
        if path == manifest:
            raise PermissionError("unreadable")
        return read(path)

    with monkeypatch.context() as patch:
        receive_locally(patch)
        if failure == "denied":
            patch.setattr(Path, "read_bytes", denied)
        await assets.sync_sandbox_assets(machine)
    (saved,) = internal.glob(".legacy-manifest-*/.sandbox_manifest.json")
    assert saved.read_bytes() == original
    assert manifest.read_bytes() != original
    assert b":~" in await asset_batch.package_receipt(machine)
    assert old.exists()

    await assets.sync_sandbox_assets(machine)
    assert b":~" not in await asset_batch.package_receipt(machine)
    assert old.exists() == saved.exists() == (failure == "malformed")
    assert (await assets.sync_sandbox_assets(machine)).refreshed_modules == []


async def test_saved_manifest_survives_interrupted_inventory_write(machine, monkeypatch):
    internal = Path(machine.layout.internal)
    manifest = Path(machine.layout.manifest)
    old = Path(machine.layout.internal_src, "obsolete.py")
    old.parent.mkdir(parents=True, exist_ok=True)
    old.write_bytes(b"legacy")
    module = {"version": "old", "files": hashes([(b"legacy", Path(old.name), None)])}
    manifest.write_text(json.dumps({"schema_version": 1, "modules": {"internal_packages": module}}))
    manifest.chmod(0)
    _asset_receiver.save_legacy_manifest(internal)
    (saved,) = internal.glob(".legacy-manifest-*/.sandbox_manifest.json")
    assert stat.S_IMODE(saved.stat().st_mode) == 0o600
    upload = machine.asset_installer.upload_packages
    with monkeypatch.context() as patch:
        receive_locally(patch)
        patch.setattr(_asset_receiver, "record_inventory", Mock(side_effect=OSError("full")))
        with pytest.raises(TreeUploadError, match="full"):
            await upload(machine, files(), {})
    assert saved.exists() and old.exists()
    await upload(machine, files(), {})
    assert not saved.exists() and not old.exists()


async def test_saved_manifest_is_imported_once_when_unlink_is_deferred(machine, monkeypatch):
    internal = Path(machine.layout.internal)
    old = Path(machine.layout.internal_src, "obsolete.py")
    old.write_bytes(b"legacy")
    module = {"version": "old", "files": hashes([(b"legacy", Path(old.name), None)])}
    Path(machine.layout.manifest).write_text(
        json.dumps({"schema_version": 1, "modules": {"internal_packages": module}})
    )
    _asset_receiver.save_legacy_manifest(internal)
    (saved,) = internal.glob(".legacy-manifest-*/.sandbox_manifest.json")
    upload = machine.asset_installer.upload_packages
    unlink = Path.unlink

    def deny_saved(path, **kwargs):
        if path == saved:
            raise PermissionError()
        unlink(path, **kwargs)

    with monkeypatch.context() as patch:
        receive_locally(patch)
        patch.setattr(Path, "unlink", deny_saved)
        await upload(machine, files(), {})
        assert saved.exists() and not old.exists()
        assert b":~" in await asset_batch.package_receipt(machine)
        old.write_bytes(b"legacy")
        await upload(machine, files(), {})
        assert old.read_bytes() == b"legacy"
    await upload(machine, files(), {})
    assert not saved.exists()
    assert b":~" not in await asset_batch.package_receipt(machine)
    assert old.read_bytes() == b"legacy"


async def test_intervening_legacy_manifest_can_retire_new_files(machine):
    upload = machine.asset_installer.upload_packages
    await upload(machine, files(), {})
    root = Path(machine.layout.internal_src)
    (root / "legacy.py").write_bytes(b"legacy")
    (root / "local.py").write_bytes(b"local")
    previous = hashes(files() + [(b"legacy", Path("legacy.py"), None)])
    manifest = {
        "schema_version": 1,
        "modules": {
            "internal_packages": {"files": previous, "version": _hash_dict(previous)}
        },
    }
    Path(machine.layout.manifest).write_text(json.dumps(manifest))
    # Even when the sender also saw local.py, the current manifest didn't.
    await upload(
        machine, files(), previous | {"local.py": hashlib.sha256(b"local").hexdigest()}
    )
    assert not (root / "legacy.py").exists()
    assert (root / "local.py").read_bytes() == b"local"


def legacy_ledger_write(machine):
    path = Path(machine.layout.union_ledger)
    ledger = json.loads(path.read_bytes())
    for key in ("pending_files", "pending_servers", "publication", "publications"):
        ledger.pop(key, None)
    path.write_text(json.dumps(ledger))


@pytest.mark.parametrize("directory", [None, "doc", "wrapper", "legacy"])
async def test_new_tool_interrupted_before_first_claim(machine, monkeypatch, directory):
    machine.tool_generator = ToolFunctionGenerator()
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[]))
    servers = {}
    registry = SimpleNamespace(get_all_tools=lambda: servers)

    async def sync(name):
        await tool_overlay.install_tool_modules(
            machine,
            project=ProjectContext(name, name),
            mcp_registry=registry,
            tool_version="v1",
        )

    Path(machine.layout.tools).rmdir()
    await sync("alpha")
    for name in ("shared", "extra"):
        machine.config.mcp.servers.append(
            MCPServerConfig(
                name=name,
                transport="http",
                url="https://example.invalid",
                source="user",
            )
        )
        servers[name] = [
            MCPToolInfo(
                "lookup", "Example.", {"type": "object", "properties": {}}, name
            )
        ]
        if name == "shared":
            await sync("beta")
    doc = Path(machine.layout.tools_docs, "extra/lookup.md")
    if directory == "legacy":
        doc.parent.mkdir(parents=True)
        doc.write_bytes(b"local")
    with monkeypatch.context() as patch:
        interrupt_publication(patch, after=doc)
        with pytest.raises(tool_overlay.ToolOverlayError):
            await sync("alpha")
    assert doc.is_file()
    if directory == "legacy":
        assert doc.read_bytes() != b"local"
        legacy_ledger_write(machine)
    wrapper = Path(machine.layout.tools, "extra.py")
    replaced = {"doc": doc, "wrapper": wrapper}.get(directory)
    if replaced:
        replaced.unlink()
        replaced.mkdir()
    note = (replaced or doc.parent) / "unrelated.txt"
    note.write_text("keep")
    servers.clear()
    machine.config.mcp.servers.clear()
    await sync("alpha")
    for path in (doc, wrapper):
        if path != replaced:
            assert not path.exists()
    assert note.read_text() == "keep"
    assert Path(machine.layout.tools, "shared.py").is_file()
    assert Path(machine.layout.tools_docs, "shared/lookup.md").is_file()
    ledger = json.loads(Path(machine.layout.union_ledger).read_text())
    assert ledger["claims"] == {"shared": ["beta"]}
    assert "pending_files" not in ledger


async def test_revoked_first_install_cannot_recreate_workspace(machine, monkeypatch):
    """The SSH command outlives its host, then loses the lock to folder cleanup."""
    receive_locally(monkeypatch)
    machine.tool_generator = ToolFunctionGenerator()
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[]))
    folder = Path(machine.layout.root, "Research")
    folder.mkdir()
    acquire = _tool_reconcile.acquire_flock

    def delete_first(lock):
        with acquire(lock):
            folder.rmdir()
            Path(machine.layout.internal, "test.tar.gz").unlink()
        return acquire(lock)

    with monkeypatch.context() as patch:
        patch.setattr(_tool_reconcile, "acquire_flock", delete_first)
        with pytest.raises(SystemExit) as exc:
            await tool_overlay.install_tool_modules(
                machine,
                project=ProjectContext("alpha", folder.name),
                mcp_registry=SimpleNamespace(get_all_tools=lambda: {}),
            )
    assert exc.value.code == _asset_receiver.ARCHIVE_GONE
    assert not folder.exists()
    assert not Path(machine.layout.union_ledger).exists()
    assert not list(Path(machine.layout.internal).glob(".assets-*"))


async def test_retirement_keeps_a_siblings_launcher_and_shared_runtime(machine):
    machine.tool_generator = ToolFunctionGenerator()
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[
        MCPServerConfig(name="demo", command="uv", args=["run", "python", "demo.py"])
    ]))
    tool = MCPToolInfo("lookup", "Read.", {"type": "object"}, "demo")
    await tool_overlay.install_tool_modules(
        machine,
        project=ProjectContext("alpha", "alpha"),
        mcp_registry=SimpleNamespace(get_all_tools=lambda: {"demo": [tool]}),
        server_files={"demo.py": b"import _bootstrap", "_bootstrap.py": b"shared"},
    )
    machine.config.mcp.servers = []
    await tool_overlay.install_tool_modules(
        machine,
        project=ProjectContext("beta", "beta"),
        mcp_registry=SimpleNamespace(get_all_tools=lambda: {}),
        server_files={},
    )
    folder = Path(machine.layout.mcp_servers)
    assert (folder / "demo.py").read_bytes() == b"import _bootstrap"
    assert (folder / "_bootstrap.py").read_bytes() == b"shared"


async def test_superseded_sync_cannot_replace_or_prune_server_files(machine, tmp_path):
    from tests.unit.core.sandbox.test_sync_partial_failure import _make_sandbox

    sandbox = _make_sandbox([])
    sandbox._work_dir = machine._work_dir
    sandbox._upload_call = machine._upload_call
    sandbox._exec_call = machine._exec_call
    sandbox.adownload_file_bytes = machine.adownload_file_bytes
    sandbox._install_tool_modules = Sandbox._install_tool_modules.__get__(sandbox)
    sandbox.tool_generator = ToolFunctionGenerator()
    source = tmp_path / "demo.py"
    sandbox.config.mcp.servers = [
        MCPServerConfig(name="demo", command="uv", args=["run", "python", str(source)])
    ]
    target = Path(machine.layout.mcp_servers, "demo.py")
    target.parent.mkdir(parents=True, exist_ok=True)

    registry = sandbox.mcp_registry
    project = ProjectContext("alpha", "alpha")
    ledger = Path(machine.layout.union_ledger)

    async def sync(version):
        source.write_text(version)
        registry.get_all_tools.return_value = {
            "demo": [MCPToolInfo("lookup", version, {"type": "object"}, "demo")]
        }
        await assets.sync_sandbox_assets(
            sandbox, project=project, known_layout_version=assets.CURRENT_LAYOUT_VERSION
        )

    await sync("initial")
    snapshot = ledger.read_bytes()
    await sync("winning")
    committed = ledger.read_bytes()
    extra = target.with_name("retired.py")
    extra.write_bytes(b"keep until accepted")
    sandbox.adownload_file_bytes = AsyncMock(return_value=snapshot)
    with pytest.raises(tool_overlay.ToolOverlayError, match="superseded"):
        await sync("stale")
    assert ledger.read_bytes() == committed
    assert target.read_text() == "winning"
    assert extra.exists()
    assert "winning" in Path(machine.layout.tools, "demo.py").read_text()

    sandbox.adownload_file_bytes = machine.adownload_file_bytes
    await sync("current")
    assert target.read_text() == "current"
    assert not extra.exists()
    assert "mcp_servers/demo.py" in machine.members()
    sandbox._upload_mcp_server_files_impl.assert_not_awaited()


async def test_delayed_tool_archive_cannot_restore_a_withdrawn_server(machine, monkeypatch):
    machine.tool_generator = ToolFunctionGenerator()
    server = MCPServerConfig(name="demo", transport="http", url="https://example.invalid")
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[server]))
    tools = {"demo": [MCPToolInfo("lookup", "Example.", {"type": "object"}, "demo")]}

    async def install():
        await tool_overlay.install_tool_modules(
            machine,
            project=ProjectContext("alpha", "alpha"),
            mcp_registry=SimpleNamespace(get_all_tools=lambda: tools),
        )

    await install()
    execute = machine._exec_call

    async def withdraw_first(command, **kwargs):
        monkeypatch.setattr(machine, "_exec_call", execute)
        machine.config.mcp.servers.clear()
        tools.clear()
        await install()
        return await execute(command, **kwargs)

    monkeypatch.setattr(machine, "_exec_call", withdraw_first)
    with pytest.raises(tool_overlay.ToolOverlayError, match="superseded"):
        await install()
    assert not json.loads(Path(machine.layout.union_ledger).read_bytes())["claims"]
    assert not Path(machine.layout.tools, "demo.py").exists()
    assert not Path(machine.layout.tools_docs, "demo/lookup.md").exists()


@pytest.mark.parametrize("existing", ["clean", "legacy", "mixed_case", "unrelated"])
async def test_reserved_server_does_not_replace_package_initializers(machine, existing):
    machine.tool_generator = ToolFunctionGenerator()
    names = ("__init__", "working")
    servers = [
        MCPServerConfig(name=name, transport="http", url="https://example.invalid")
        for name in names
    ]
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=servers))
    tools = {
        name: [MCPToolInfo("lookup", "Example.", {"type": "object"}, name)]
        for name in names
    }
    ws = machine.layout.for_workspace("alpha")
    init = Path(ws.tools, "__init__.py")
    if existing != "clean":
        init.parent.mkdir(parents=True, exist_ok=True)
        target = (
            machine.layout.tools_init
            if existing == "legacy"
            else machine.layout.manifest
        )
        if existing == "mixed_case":
            target = Path(machine.layout.tools, "__INIT__.py")
            init.with_name(target.name).symlink_to(os.path.relpath(target, init.parent))
        else:
            init.symlink_to(os.path.relpath(target, init.parent))

    install = tool_overlay.install_tool_modules(
        machine,
        project=ProjectContext("alpha", "alpha"),
        mcp_registry=SimpleNamespace(get_all_tools=lambda: tools),
    )
    if existing == "unrelated":
        with pytest.raises(tool_overlay.ToolOverlayError, match="exit 1"):
            await install
        assert init.is_symlink() and init.resolve() == Path(machine.layout.manifest)
        assert not Path(machine.layout.manifest).exists()
        return
    await install
    assert set(tools) == set(names)
    assert Path(ws.tools, "working.py").is_file()
    assert not init.with_name("__INIT__.py").is_symlink()
    assert json.loads(Path(machine.layout.union_ledger).read_bytes())["claims"] == {
        "working": ["alpha"]
    }
    for directory in (machine.layout.tools, ws.tools):
        init = Path(directory, "__init__.py")
        assert not init.is_symlink()
        assert init.read_text() == tool_overlay._TOOLS_INIT_BODY


@pytest.mark.parametrize(
    "event", [
        "legacy_repair", "legacy_held", "own_relink", "after_commit", "cleanup_failed",
        "legacy_relink_only", "older_commit", "sibling_after_crash",
    ]
)
async def test_legacy_writer_after_interruption_keeps_only_rebuilt_tools(
    machine, monkeypatch, event
):
    machine.tool_generator = ToolFunctionGenerator()
    server = MCPServerConfig(
        name="demo", transport="http", url="https://example.invalid"
    )
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[server]))
    tools = {"demo": [MCPToolInfo("lookup", "Initial.", {"type": "object"}, "demo")]}
    registry = SimpleNamespace(get_all_tools=lambda: tools)
    ledger = Path(machine.layout.union_ledger)
    journal = Path(str(ledger) + ".pending")
    wrapper = Path(machine.layout.tools, "demo.py")
    doc = Path(machine.layout.tools_docs, "demo/lookup.md")
    link = Path(machine.layout.for_workspace("alpha").tools, "demo.py")

    async def sync(version):
        await tool_overlay.install_tool_modules(
            machine,
            project=ProjectContext("alpha", "alpha"),
            mcp_registry=registry,
            tool_version=version,
        )

    await sync("v1")
    tools["demo"] = [MCPToolInfo("lookup", "Changed.", {"type": "object"}, "demo")]
    if event == "cleanup_failed":
        unlink = Path.unlink

        def denied(path, **kwargs):
            if path == journal:
                raise PermissionError("cleanup")
            return unlink(path, **kwargs)

        with monkeypatch.context() as patch:
            receive_locally(patch)
            patch.setattr(Path, "unlink", denied)
            await sync("v2")
        assert json.loads(ledger.read_bytes())["tool_versions"] == {"alpha": "v2"}
    elif event in ("own_relink", "after_commit"):
        replace = os.replace

        def stop(src, dest):
            if Path(src) == journal.with_suffix(".next"):
                assert Path(dest) == ledger
                if event == "after_commit":
                    replace(src, dest)
                raise OSError("interrupted at commit")
            replace(src, dest)

        with monkeypatch.context() as patch:
            receive_locally(patch)
            patch.setattr(os, "replace", stop)
            with pytest.raises(tool_overlay.ToolOverlayError):
                await sync("v2")
    else:
        with monkeypatch.context() as patch:
            interrupt_publication(patch, after=wrapper)
            with pytest.raises(tool_overlay.ToolOverlayError):
                await sync("v2")
    assert journal.exists()
    if event in ("legacy_repair", "legacy_relink_only", "older_commit", "sibling_after_crash"):
        # The pre-batch worker rebuilds files and relinks only discovered servers.
        wrapper.write_text("repaired")
        doc.write_text("repaired")
        target = os.readlink(link)
        temp = link.with_suffix(".tmp")
        temp.symlink_to(target)
        temp.replace(link)
    if event == "sibling_after_crash":
        # The legacy writer removed the docs link and failed before replacing it.
        Path(machine.layout.for_workspace("alpha").tools_docs, "demo").unlink()
    legacy_ledger_write(machine)
    if event in ("legacy_repair", "older_commit", "sibling_after_crash"):
        state = json.loads(ledger.read_bytes())
        state["tool_versions"]["alpha"] = "legacy"
        if event == "sibling_after_crash":
            state["tool_versions"]["beta"] = "sibling"
        ledger.write_text(json.dumps(state))
        if event == "older_commit":
            # An earlier version exists, but this relink never committed.
            os.utime(ledger, (1, 1))
    tools.clear()
    registry.failed_builtin_remote = {"demo": "offline"}
    await sync("v3")
    keep = event in ("legacy_repair", "after_commit", "cleanup_failed")
    assert link.is_file() == keep
    assert doc.is_file() == keep
    assert ("demo" in json.loads(ledger.read_bytes())["claims"]) == keep
    assert not journal.exists()


@pytest.mark.parametrize("writer", ["none", "owner", "restored", "receiver", "cross_mount"])
async def test_interrupted_first_install_owns_only_replaced_files(
    machine, monkeypatch, writer
):
    machine.tool_generator = ToolFunctionGenerator()
    server = MCPServerConfig(
        name="demo", transport="http", url="https://example.invalid"
    )
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[server]))
    tools = {"demo": [MCPToolInfo("lookup", "Example.", {"type": "object"}, "demo")]}
    registry = SimpleNamespace(get_all_tools=lambda: tools)

    async def sync():
        await tool_overlay.install_tool_modules(
            machine, project=ProjectContext("alpha", "alpha"), mcp_registry=registry
        )

    await sync()
    paths = [
        Path(machine.layout.tools, "demo.py"),
        Path(machine.layout.tools_docs, "demo/lookup.md"),
    ]
    originals = {path: path.read_bytes() for path in paths}
    if writer == "restored":
        for path in paths:
            path.unlink()
    Path(machine.layout.union_ledger).unlink()

    publish = _asset_receiver.publish
    read = Path.read_bytes

    def unreadable_doc(path):
        if path == paths[1]:
            raise PermissionError("old doc")
        return read(path)

    def interrupt(pending, **kwargs):
        if writer in ("receiver", "cross_mount"):
            publish(pending, **kwargs)
        raise OSError("interrupted")

    with monkeypatch.context() as patch:
        receive_locally(patch)
        if writer == "cross_mount":
            force_cross_mount(patch, paths)
        patch.setattr(Path, "read_bytes", unreadable_doc)
        patch.setattr(_asset_receiver, "publish", interrupt)
        with pytest.raises(tool_overlay.ToolOverlayError):
            await sync()
    if writer == "owner":
        for path in paths:
            resave(path)
    elif writer == "restored":
        for path, data in originals.items():
            path.write_bytes(data)
    tools.clear()
    machine.config.mcp.servers.clear()
    await sync()
    if writer in ("receiver", "cross_mount"):
        assert not any(path.exists() for path in paths)
    else:
        assert {path: path.read_bytes() for path in paths} == originals


@pytest.mark.parametrize("operation", ["read_bytes", "is_symlink", "unlink"])
async def test_pending_cleanup_preserves_inaccessible_files(
    machine, monkeypatch, operation
):
    layout = machine.layout
    wrapper = Path(layout.tools, "demo.py")
    doc = Path(layout.tools_docs, "demo/lookup.md")
    doc.parent.mkdir(parents=True)
    wrapper.write_bytes(b"wrapper")
    doc.write_bytes(b"doc")
    pending = {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in (doc, wrapper)
    }
    args = {
        "root": layout.root,
        "unionTools": layout.tools,
        "unionDocs": layout.tools_docs,
    }
    original = getattr(Path, operation)

    def denied(path):
        if path == doc:
            raise PermissionError("unreadable")
        return original(path)

    with monkeypatch.context() as patch:
        patch.setattr(Path, operation, denied)
        deferred = _tool_reconcile.discard_unclaimed(
            args, {"pending_files": {"demo": pending}}
        )
    assert not wrapper.exists()
    assert doc.read_bytes() == b"doc"
    assert deferred == {"demo": {doc.name: [pending[doc.name]]}}
    assert not _tool_reconcile.discard_unclaimed(args, {"pending_files": deferred})
    assert not doc.exists()


@pytest.mark.parametrize("replaced", [False, True])
async def test_pending_retry_can_clean_either_generation(
    machine, monkeypatch, replaced
):
    machine.tool_generator = ToolFunctionGenerator()
    server = MCPServerConfig(
        name="demo", transport="http", url="https://example.invalid"
    )
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[server]))
    tools = {"demo": [MCPToolInfo("lookup", "New.", {"type": "object"}, "demo")]}
    registry = SimpleNamespace(get_all_tools=lambda: tools)

    async def sync():
        await tool_overlay.install_tool_modules(
            machine, project=ProjectContext("alpha", "alpha"), mcp_registry=registry
        )

    doc = Path(machine.layout.tools_docs, "demo/lookup.md")
    doc.parent.mkdir(parents=True)
    doc.write_bytes(b"old")
    pending = {"demo": {doc.name: hashlib.sha256(b"old").hexdigest()}}
    ledger = Path(machine.layout.union_ledger)
    ledger.write_text(json.dumps({"pending_files": pending}))
    read = Path.read_bytes

    def denied(path):
        if path == doc:
            raise PermissionError("unreadable")
        return read(path)

    with monkeypatch.context() as patch:
        interrupt_publication(
            patch, after=doc if replaced else Path(machine.layout.tools, "demo.py")
        )
        patch.setattr(Path, "read_bytes", denied)
        with pytest.raises(tool_overlay.ToolOverlayError):
            await sync()
    assert (doc.read_bytes() != b"old") == replaced
    tools.clear()
    machine.config.mcp.servers.clear()
    await sync()
    assert not doc.exists()
    assert "pending_files" not in json.loads(ledger.read_text())


@pytest.mark.parametrize("parent", [False, True])
async def test_pending_cleanup_leaves_symlinks_and_targets_alone(machine, parent):
    layout = machine.layout
    doc = Path(layout.tools_docs, "demo/lookup.md")
    doc.parent.mkdir(parents=True)
    doc.write_bytes(b"doc")
    link = doc.parent if parent else doc
    target = Path(layout.root, "owner")
    link.rename(target)
    link.symlink_to(target, target_is_directory=parent)
    args = {
        "root": layout.root,
        "unionTools": layout.tools,
        "unionDocs": layout.tools_docs,
    }
    pending = {"demo": {doc.name: hashlib.sha256(b"doc").hexdigest()}}
    _tool_reconcile.discard_unclaimed(args, {"pending_files": pending})
    assert link.is_symlink() and doc.read_bytes() == b"doc"
    with pytest.raises(ValueError, match="symlink"):
        _asset_receiver.destination(
            Path(layout.root), str(doc.relative_to(layout.root))
        )


def resave(path):
    temp = path.with_suffix(".new")
    temp.write_bytes(path.read_bytes())
    temp.replace(path)


def force_cross_mount(patch, paths):
    replace = os.replace

    def rename(src, dst):
        if dst in paths and Path(src).name.isdigit():
            raise OSError(errno.EXDEV, "different mounts")
        replace(src, dst)

    patch.setattr(os, "replace", rename)


@pytest.mark.parametrize("writer", ["owner", "restored", "receiver"])
@pytest.mark.parametrize("cross_mount", [False, True])
async def test_only_the_staged_package_inode_is_owned_after_a_crash(
    machine, monkeypatch, writer, cross_mount
):
    upload = machine.asset_installer.upload_packages
    local = Path(machine.layout.internal_src, "optional.py")
    if writer != "restored":
        local.write_bytes(b"same")
    with monkeypatch.context() as patch:
        receive_locally(patch)
        if cross_mount:
            force_cross_mount(patch, [local])
        replace = os.replace

        def interrupt(tmp, out):
            if out == local and (not cross_mount or not Path(tmp).name.isdigit()):
                if writer == "receiver":
                    replace(tmp, out)
                raise OSError("interrupted")
            replace(tmp, out)

        patch.setattr(os, "replace", interrupt)
        with pytest.raises(TreeUploadError, match="interrupted"):
            await upload(machine, files() + [(b"same", Path(local.name), None)], {})
    if writer == "owner":
        resave(local)
    elif writer == "restored":
        local.write_bytes(b"same")
    await upload(machine, files(), {})
    assert local.exists() == (writer != "receiver")


@pytest.mark.parametrize("managed", [False, True])
async def test_interruption_before_adopting_an_identical_package_file(
    machine, monkeypatch, managed
):
    root = Path(machine.layout.internal_src)
    optional = root / "optional.py"
    optional.write_bytes(b"same")
    incoming = files() + [(b"same", Path(optional.name), None)]
    previous = hashes(incoming[-1:]) if managed else {}
    with monkeypatch.context() as patch:
        interrupt_publication(patch, after=root / "pkg/main.py")
        with pytest.raises(TreeUploadError, match="interrupted"):
            await machine.asset_installer.upload_packages(
                machine, incoming, previous, force=True
            )
    await machine.asset_installer.upload_packages(machine, files(), previous)
    if managed:
        assert not optional.exists()
    else:
        assert optional.read_bytes() == b"same"


@pytest.mark.parametrize("replaced", [False, True])
async def test_unreadable_replacement_is_rechecked_before_retirement(
    machine, monkeypatch, replaced
):
    upload = machine.asset_installer.upload_packages
    path = Path(machine.layout.internal_src, "optional.py")
    path.write_bytes(b"same")
    with monkeypatch.context() as patch:
        interrupt_publication(patch, after=path if replaced else None)
        with pytest.raises(TreeUploadError, match="interrupted"):
            await upload(machine, files() + [(b"same", Path(path.name), None)], {})

    original = Path.is_symlink

    def denied(p):
        if p == path:
            raise PermissionError("unreadable")
        return original(p)

    with monkeypatch.context() as patch:
        receive_locally(patch)
        patch.setattr(Path, "is_symlink", denied)
        await upload(machine, files(), {})
    assert path.read_bytes() == b"same"
    await upload(machine, files(b"changed"), hashes(files()))
    assert path.exists() is not replaced


@pytest.mark.parametrize("first, second", [(False, False), (True, False), (True, True)])
async def test_unreadable_replacement_survives_a_second_interruption(
    machine, monkeypatch, first, second
):
    upload = machine.asset_installer.upload_packages
    path = Path(machine.layout.internal_src, "optional.py")
    path.write_bytes(b"A")
    original = Path.open

    def denied(p, *args, **kwargs):
        if p == path:
            raise PermissionError("unreadable")
        return original(p, *args, **kwargs)

    for data, replaced in [(b"A", first), (b"B", second)]:
        with monkeypatch.context() as patch:
            interrupt_publication(patch, after=path if replaced else None)
            patch.setattr(Path, "open", denied)
            with pytest.raises(TreeUploadError, match="interrupted"):
                await upload(machine, files() + [(data, Path(path.name), None)], {})
    assert path.read_bytes() == (b"B" if second else b"A")
    await upload(machine, files(), {})
    assert path.exists() is not first


async def test_deferred_retirement_retries_before_directory_rollback(
    machine, monkeypatch
):
    upload = machine.asset_installer.upload_packages
    child = Path("pkg/data/sub/item.json")
    original = files() + [(b"child", child, None)]
    await upload(machine, original, {})
    root = Path(machine.layout.internal_src)
    replace = os.replace

    def blocked(path, target):
        if path == root / child:
            raise PermissionError("read-only parent")
        return replace(path, target)

    with monkeypatch.context() as patch:
        receive_locally(patch)
        patch.setattr(os, "replace", blocked)
        await upload(machine, files(), hashes(original))
        assert (root / child).read_bytes() == b"child"

    rollback = files() + [(b"file", Path("pkg/data"), None)]
    note = root / "pkg/data/owner.txt"
    note.write_bytes(b"keep")
    with pytest.raises(TreeUploadError):
        await upload(machine, rollback, hashes(files()))
    assert note.read_bytes() == b"keep"
    note.unlink()
    await upload(machine, rollback, hashes(files()))
    assert (root / "pkg/data").read_bytes() == b"file"


async def test_rollback_remembers_nonempty_retired_directory(machine):
    upload = machine.asset_installer.upload_packages
    root = Path(machine.layout.internal_src)
    old = files() + [(b"child", Path("pkg/data/sub/item"), None)]
    await upload(machine, old, {})
    note = root / "pkg/data/note"
    note.write_bytes(b"mine")
    await upload(machine, files(), hashes(old))
    assert not (root / "pkg/data/sub").exists()
    assert b":~" not in await asset_batch.package_receipt(machine)
    unrelated = root / "pkg/data/sub/item"
    unrelated.mkdir(parents=True)
    await upload(machine, files(b"new"), hashes(files()))
    assert note.read_bytes() == b"mine"
    unrelated.rmdir()
    unrelated.parent.rmdir()
    note.unlink()
    await upload(machine, files() + [(b"file", Path("pkg/data"), None)], {}, force=True)
    assert note.parent.read_bytes() == b"file"


@pytest.mark.parametrize("recreated", [False, True])
async def test_deferred_empty_parent_removal_never_owns_a_new_child(
    machine, monkeypatch, recreated
):
    upload = machine.asset_installer.upload_packages
    root = Path(machine.layout.internal_src)
    child = Path("pkg/data/sub/item.json")
    original = files() + [(b"child", child, None)]
    await upload(machine, original, {})
    rmdir = Path.rmdir

    def blocked(directory):
        if directory == root / "pkg/data":
            raise PermissionError("read-only parent")
        return rmdir(directory)

    with monkeypatch.context() as patch:
        receive_locally(patch)
        patch.setattr(Path, "rmdir", blocked)
        await upload(machine, files(), hashes(original))
    assert not (root / child).exists()
    assert b":~" in await asset_batch.package_receipt(machine)
    rollback = files() + [(b"file", Path("pkg/data"), None)]
    if recreated:
        (root / child).parent.mkdir()
        (root / child).write_bytes(b"child")
        with pytest.raises(TreeUploadError):
            await upload(machine, rollback, hashes(files()))
        assert (root / child).read_bytes() == b"child"
    else:
        await upload(machine, rollback, hashes(files()))
        assert (root / "pkg/data").read_bytes() == b"file"


async def test_interrupted_adoption_can_retire_an_untouched_file(machine, monkeypatch):
    root = Path(machine.layout.internal_src)
    legacy = [(b"old", Path("optional.py"), None)]
    old = root / "optional.py"
    old.write_bytes(b"old")
    incoming = files() + [(b"new", Path("optional.py"), None)]
    with monkeypatch.context() as patch:
        interrupt_publication(patch)
        with pytest.raises(TreeUploadError, match="interrupted"):
            await machine.asset_installer.upload_packages(
                machine, incoming, hashes(legacy)
            )
    assert old.read_bytes() == b"old"
    await machine.asset_installer.upload_packages(
        machine, files(), hashes(legacy), force=True
    )
    assert not old.exists()
    assert not list(root.parent.glob(".retired-packages-*"))


@pytest.mark.parametrize("mounted", [False, True])
async def test_unreadable_file_invalidates_base_and_survives_retirement(
    machine, monkeypatch, mounted
):
    pkg = Path(machine.layout.internal_src, "pkg")
    path = pkg / "data/sub/main.py"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"old")
    path.chmod(0)
    # Root test runners can still open a file with mode 0000.
    original = Path.open

    def denied(self, *args, **kwargs):
        if self.name == path.name and not stat.S_IMODE(self.stat().st_mode):
            raise PermissionError("unreadable")
        return original(self, *args, **kwargs)

    monkeypatch.setattr(Path, "open", denied)
    digest = hashlib.sha256(b"old").hexdigest()
    assert not _asset_receiver.matches(path, digest, 0o600)
    internal = Path(machine.layout.internal)
    if mounted:
        replace = os.replace

        def across_mounts(src, dst):
            if not dst.is_relative_to(pkg):
                raise OSError(errno.EXDEV, "different devices")
            return replace(src, dst)

        monkeypatch.setattr(os, "replace", across_mounts)
    owned = {"_internal/src/pkg/data/sub/main.py": [digest]}
    current = {"_internal/src/pkg/data": ["replacement"]}
    _asset_receiver.retire_packages(internal.parent, internal, owned, current)
    assert not (pkg / "data").exists()
    if mounted:
        (saved,) = pkg.glob(".retired-packages-*/data/sub/main.py")
    else:
        (saved,) = internal.glob(".retired-packages-*/pkg/data/sub/main.py")
    assert stat.S_IMODE(saved.stat().st_mode) == 0
    saved.chmod(0o600)
    assert saved.read_bytes() == b"old"


@pytest.mark.parametrize("linked", [False, True])
async def test_omitted_file_survives_retirement_of_case_variant(machine, linked):
    upload = machine.asset_installer.upload_packages
    old = [(b"keep", Path("pkg/Data.py"), None)]
    new = [(b"keep", Path("pkg/data.py"), None)]
    await upload(machine, old, {})
    path = Path(machine.layout.internal_src, "pkg/data.py")
    retired = path.with_name("Data.py")
    distinct = not path.exists()
    if distinct and linked:
        os.link(retired, path)
    elif distinct:
        path.write_bytes(b"keep")
        path.chmod(0o600)
    elif linked:
        # A second link elsewhere still leaves a single entry in pkg.
        os.link(retired, path.parent.parent / "other")
    await upload(machine, new, hashes(new))
    assert retired.exists() is not distinct
    assert machine.members() == []
    assert path.read_bytes() == b"keep"
    assert await installed_version(machine) == _hash_dict(hashes(new)).encode()


@pytest.mark.parametrize("damage", ["contents", "mode"])
async def test_forced_refresh_verifies_installed_files_and_repairs_damage(
    machine, monkeypatch, damage
):
    upload = machine.asset_installer.upload_packages
    await upload(machine, files(), {})
    root = Path(machine.layout.internal_src)
    launcher = root / "bin/launch"
    main = root / "pkg/main.py"
    note = root.parent.parent / "notebook.ipynb"
    note.write_bytes(b"owner")
    launcher.unlink()
    main.write_bytes(b"corrupt")
    publish = _asset_receiver.publish

    def corrupt(pending, **kwargs):
        publish(pending, **kwargs)
        if damage == "contents":
            main.write_bytes(b"wrong")
        else:
            launcher.chmod(0o600)

    with monkeypatch.context() as patch:
        receive_locally(patch)
        patch.setattr(_asset_receiver, "publish", corrupt)
        with pytest.raises(RuntimeError, match="verification failed"):
            await upload(machine, files(), hashes(files()), force=True)
    assert await installed_version(machine) is None
    await upload(machine, files(), hashes(files()), force=True)
    assert await installed_version(machine) == _hash_dict(hashes(files())).encode()
    assert main.read_bytes() == b"old"
    assert launcher.read_bytes() == b"run"
    assert stat.S_IMODE(launcher.stat().st_mode) == 0o755
    assert note.read_bytes() == b"owner"


async def test_delta_rechecks_omitted_launcher_before_commit(machine, monkeypatch):
    upload = machine.asset_installer.upload_packages
    await upload(machine, files(), {})
    publish = _asset_receiver.publish

    def change_mode(pending, **kwargs):
        assert len(pending) == 1
        publish(pending, **kwargs)
        Path(machine.layout.internal_src, "bin/launch").chmod(0o600)

    receive_locally(monkeypatch)
    monkeypatch.setattr(_asset_receiver, "publish", change_mode)
    with pytest.raises(RuntimeError, match="verification failed"):
        await upload(machine, files(b"new"), hashes(files()))
    assert await installed_version(machine) is None


async def test_missing_member_after_publish_prevents_receipt(machine, monkeypatch):
    upload = machine.asset_installer.upload_packages
    await upload(machine, files(), {})
    publish = _asset_receiver.publish

    def interrupted(pending, **kwargs):
        publish(pending, **kwargs)
        Path(machine.layout.internal_src, "bin/launch").unlink()

    with monkeypatch.context() as patch:
        receive_locally(patch)
        patch.setattr(_asset_receiver, "publish", interrupted)
        with pytest.raises(RuntimeError, match="Missing package file"):
            await upload(machine, files(b"new"), hashes(files()))
    assert await installed_version(machine) is None
    await upload(machine, files(b"new"), hashes(files()))
    assert await installed_version(machine) == _hash_dict(hashes(files(b"new"))).encode()


async def test_package_rollback_respects_volume_case_rules(machine):
    upload = machine.asset_installer.upload_packages
    old = [(b"old", Path("pkg/Data/sub/item.json"), None)]
    new = [(b"new", Path("pkg/data"), None)]
    await upload(machine, old, {})
    parent = Path(machine.layout.internal_src, "pkg/Data")
    target = parent.with_name("data")
    alias = target.exists()
    await upload(machine, new, hashes(old))
    assert target.read_bytes() == b"new"
    if not alias:
        assert (parent / "sub").is_dir()


async def test_package_rollback_removes_only_managed_empty_directories(machine):
    upload = machine.asset_installer.upload_packages
    old = [(b"old", Path("pkg/data"), None)]
    new = [(b"new", Path("pkg/data/sub/item.json"), None)]
    await upload(machine, old, {})
    await upload(machine, new, hashes(old))
    path = Path(machine.layout.internal_src, "pkg/data")
    note = path / "note"
    note.write_bytes(b"mine")
    with pytest.raises(TreeUploadError, match="Directory not empty"):
        await upload(machine, old, hashes(new))
    assert note.read_bytes() == b"mine"
    assert await installed_version(machine) is None
    note.unlink()
    # A different worker may still have the manifest from before the upgrade.
    await upload(machine, old, hashes(old))
    assert path.read_bytes() == b"old"
    assert await installed_version(machine) == _hash_dict(hashes(old)).encode()


@pytest.mark.parametrize("operation", ["is_symlink", "replace"])
async def test_inaccessible_retired_subtree_only_blocks_rollback(
    machine, monkeypatch, operation
):
    layout = machine.layout
    name = "_internal/src/pkg/main.py"
    root = Path(layout.root)
    await machine.asset_installer.upload_packages(machine, files(), {})
    owned = {name: [hashes(files())["pkg/main.py"]]}
    target = os if operation == "replace" else Path
    original = getattr(target, operation)

    def blocked(path, *args, **kwargs):
        if path == root / name:
            raise PermissionError("inaccessible")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(target, operation, blocked)
    _asset_receiver.retire_packages(root, Path(layout.internal), owned, {})
    with pytest.raises(PermissionError, match="inaccessible"):
        _asset_receiver.retire_packages(
            root, Path(layout.internal), owned, {"_internal/src/pkg": []}
        )
    assert (root / name).read_bytes() == b"old"


async def test_owner_directory_at_retired_path_only_tracks_parent_for_rollback(machine):
    upload = machine.asset_installer.upload_packages
    original = files() + [(b"child", Path("pkg/data/item"), None)]
    await upload(machine, original, {})
    path = Path(machine.layout.internal_src, "pkg/data/item")
    path.unlink()
    path.mkdir()
    note = path / "note"
    note.write_bytes(b"mine")
    await upload(machine, files(), hashes(original))
    inventory = Path(machine.layout.internal, ".package-files.json")
    assert json.loads(inventory.read_bytes())["_internal/src/pkg/data/item"] == []
    assert b":~" not in await asset_batch.package_receipt(machine)

    rollback = files() + [(b"rollback", Path("pkg/data"), None)]
    with pytest.raises(TreeUploadError):
        await upload(machine, rollback, {}, force=True)
    assert note.read_bytes() == b"mine"
    note.unlink()
    path.rmdir()
    await upload(machine, rollback, {}, force=True)
    assert path.parent.read_bytes() == b"rollback"


@pytest.mark.parametrize("link_parent", [False, True])
async def test_retirement_ignores_symlinks_but_publication_rejects_them(
    machine, link_parent
):
    upload = machine.asset_installer.upload_packages
    await upload(machine, files(), {})
    path = Path(machine.layout.internal_src, "pkg/main.py")
    link = path.parent if link_parent else path
    target = Path(machine.layout.root, "owner")
    link.rename(target)
    link.symlink_to(target, target_is_directory=link_parent)

    await upload(machine, files()[1:], hashes(files()))
    inventory = Path(machine.layout.internal, ".package-files.json")
    assert "_internal/src/pkg/main.py" not in json.loads(inventory.read_bytes())
    with pytest.raises(TreeUploadError, match="symlink"):
        await upload(machine, files(b"new"), hashes(files()[1:]))
    assert link.is_symlink() and path.read_bytes() == b"old"


async def test_rollback_refuses_symlink_at_tracked_child(machine):
    upload = machine.asset_installer.upload_packages
    await upload(machine, files(), {})
    child = Path(machine.layout.internal_src, "pkg/main.py")
    child.unlink()
    child.symlink_to("missing")
    with pytest.raises(TreeUploadError, match="symlink"):
        await upload(machine, [(b"rollback", Path("pkg"), None)], hashes(files()))
    assert child.is_symlink()
    assert await installed_version(machine) is None


@pytest.mark.parametrize("owner_replaced", [False, True])
async def test_interrupted_mount_copy_does_not_block_rollback(
    machine, monkeypatch, owner_replaced
):
    upload = machine.asset_installer.upload_packages
    subtree = [(b"new", Path("pkg/data/item"), None)]
    rollback = [(b"old", Path("pkg/data"), None)]
    await upload(machine, subtree, {})
    root = Path(machine.layout.internal_src)
    internal = Path(machine.layout.internal)
    journal = internal / ".package-stage.json"
    with monkeypatch.context() as patch:
        code = asset_batch._RECEIVER.replace(
            "shutil.copyfileobj(src, dst)",
            "dst.write(b'partial'); dst.flush(); os._exit(43)",
        )
        # The isolated receiver runs in another process.
        code = code.replace(
            "os.replace(source, target)",
            "raise OSError(errno.EXDEV, 'different devices')",
        )
        patch.setattr(asset_batch, "_RECEIVER", code)
        with pytest.raises(TreeUploadError, match="exit 43"):
            await upload(machine, subtree, {}, force=True)
    staged = Path(machine.layout.root) / json.loads(journal.read_text())["path"]
    assert staged.read_bytes() == b"partial"
    if owner_replaced:
        note = root / "note"
        note.write_bytes(b"owner")
        note.replace(staged)
        with pytest.raises(TreeUploadError, match="Directory not empty"):
            await upload(machine, rollback, hashes(subtree))
        assert staged.read_bytes() == b"owner"
        staged.unlink()
    await upload(machine, rollback, hashes(subtree))
    assert (root / "pkg/data").read_bytes() == b"old"
    assert not journal.exists()


async def test_cross_mount_publish_preserves_mode_and_old_file_on_error(
    tmp_path, monkeypatch
):
    source, target = tmp_path / "source", tmp_path / "target"
    source.write_bytes(b"new")
    source.chmod(0o2755)
    target.write_bytes(b"old")
    replace = os.replace

    def across_mounts(src, dst):
        if src == source:
            raise OSError(errno.EXDEV, "different devices")
        return replace(src, dst)

    monkeypatch.setattr(os, "replace", across_mounts)
    with monkeypatch.context() as patch:

        def out_of_space(src, dst):
            dst.write(b"partial")
            raise OSError(errno.ENOSPC, "out of space")

        patch.setattr(_asset_receiver.shutil, "copyfileobj", out_of_space)
        with pytest.raises(OSError, match="out of space"):
            _asset_receiver.move_file(source, target)
        assert target.read_bytes() == b"old"
        assert source.read_bytes() == b"new"
        assert not list(tmp_path.glob(".assets-stage-*"))
    _asset_receiver.move_file(source, target)
    assert not source.exists()
    assert target.read_bytes() == b"new"
    assert stat.S_IMODE(target.stat().st_mode) == 0o2755


async def test_retirement_preserves_edited_files_outside_import_path(machine):
    await machine.asset_installer.upload_packages(machine, files(), {})
    path = Path(machine.layout.internal_src, "pkg/main.py")
    path.write_bytes(b"local edit")
    await machine.asset_installer.upload_packages(machine, files()[1:], hashes(files()))
    assert not path.exists()
    (saved,) = Path(machine.layout.internal).glob(".retired-packages-*")
    assert stat.S_IMODE(saved.stat().st_mode) == 0o700
    assert (saved / "pkg/main.py").read_bytes() == b"local edit"
    assert await installed_version(machine) == _hash_dict(hashes(files()[1:])).encode()


async def test_held_server_keeps_only_committed_workspace_links(machine, monkeypatch):
    machine.tool_generator = ToolFunctionGenerator()
    server = MCPServerConfig(
        name="demo", transport="http", url="https://example.invalid"
    )
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[server]))
    tools = {"demo": [MCPToolInfo("lookup", "Example.", {"type": "object"}, "demo")]}
    registry = SimpleNamespace(get_all_tools=lambda: tools)
    ws = machine.layout.for_workspace("alpha")

    async def sync():
        await tool_overlay.install_tool_modules(
            machine, project=ProjectContext("alpha", "alpha"), mcp_registry=registry
        )

    def stop_before_claim(*args):
        raise OSError("lost before claim")

    with monkeypatch.context() as patch:
        receive_locally(patch)
        patch.setattr(_tool_reconcile, "commit_tools", stop_before_claim)
        with pytest.raises(tool_overlay.ToolOverlayError):
            await sync()
    wrapper, docs = Path(ws.tools, "demo.py"), Path(ws.tools_docs, "demo")
    assert wrapper.is_file() and docs.is_dir()
    registry.failed_builtin_remote = {"demo": "unreachable"}
    registry.get_all_tools = lambda: {}
    await sync()
    assert not wrapper.is_symlink() and not docs.is_symlink()
    assert not json.loads(Path(ws.mcp_client_config).read_text())["servers"]
    registry.get_all_tools = lambda: tools
    await sync()
    registry.get_all_tools = lambda: {}
    await sync()
    assert wrapper.is_file() and docs.is_dir()
    assert "demo" in json.loads(Path(ws.mcp_client_config).read_text())["servers"]

    # An interrupted refresh can no longer be held. Losing the final claim
    # also withdraws both sets of hints before discovery recovers.
    registry.get_all_tools = lambda: tools
    with monkeypatch.context() as patch:
        receive_locally(patch)
        patch.setattr(_tool_reconcile, "commit_tools", stop_before_claim)
        with pytest.raises(tool_overlay.ToolOverlayError):
            await sync()
    registry.get_all_tools = lambda: {}
    await sync()
    state = json.loads(Path(machine.layout.union_ledger).read_bytes())
    for key in ("claims", "read_only_hints", "rendered_hints"):
        assert "demo" not in state[key]


@pytest.mark.parametrize("legacy", [False, True])
async def test_interrupted_refresh_stays_pending_across_sibling_sync(
    machine, monkeypatch, legacy
):
    machine.tool_generator = ToolFunctionGenerator()
    servers = [
        MCPServerConfig(name=name, transport="http", url="https://example.invalid")
        for name in ("demo", "stable")
    ]
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=servers))

    def tool(name, method):
        return MCPToolInfo(method, "Example.", {"type": "object"}, name)

    tools = {s.name: [tool(s.name, "lookup")] for s in servers}
    registry = SimpleNamespace(get_all_tools=lambda: tools)
    ledger = Path(machine.layout.union_ledger)
    ws = machine.layout.for_workspace("alpha")

    async def sync(name):
        await tool_overlay.install_tool_modules(
            machine,
            project=ProjectContext(name, name),
            mcp_registry=registry,
            tool_version="v1",
        )

    await sync("alpha")
    await sync("beta")
    registry.failed_builtin_remote = {"stable": "unreachable"}
    tools.pop("stable")
    tools["demo"] = [tool("demo", "replacement")]
    with monkeypatch.context() as patch:
        interrupt_publication(patch, after=Path(machine.layout.tools, "demo.py"))
        with pytest.raises(tool_overlay.ToolOverlayError):
            await sync("alpha")
    assert json.loads(ledger.read_bytes())["pending_servers"] == ["demo"]
    if legacy:
        legacy_ledger_write(machine)
        state = json.loads(ledger.read_bytes())
        state["tool_versions"]["beta"] = "v1"
        ledger.write_text(json.dumps(state))
    registry.failed_builtin_remote["demo"] = "unreachable"
    tools.clear()
    await sync("alpha")
    state = json.loads(ledger.read_bytes())
    assert state["pending_servers"] == ["demo"]
    assert state["claims"]["demo"] == ["beta"]
    assert state["tool_versions"] == {}
    assert not Path(ws.tools, "demo.py").is_symlink()
    assert not Path(ws.tools_docs, "demo").is_symlink()
    assert Path(ws.tools, "stable.py").is_file()
    assert set(json.loads(Path(ws.mcp_client_config).read_bytes())["servers"]) == {
        "stable"
    }
    tools["demo"] = [tool("demo", "replacement")]
    await sync("beta")
    state = json.loads(ledger.read_bytes())
    assert "pending_servers" not in state
    assert state["tool_versions"] == {"beta": "v1"}
    assert not Path(machine.layout.tools_docs, "demo/lookup.md").exists()
    await sync("alpha")
    assert Path(ws.tools_docs, "demo/replacement.md").is_file()


@pytest.mark.parametrize(
    ("source", "invalid_last"), [("builtin", False), ("builtin", True), ("user", False)]
)
async def test_colliding_docs_match_the_retained_wrapper(machine, source, invalid_last):
    machine.tool_generator = ToolFunctionGenerator()
    server = MCPServerConfig(
        name="demo", transport="http", url="https://example.invalid", source=source
    )
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[server]))
    first, second = (
        ("get_quote", "get_quote")
        if source == "builtin"
        else ("get-quote", "get.quote")
    )
    schema = {"type": "object"}
    if invalid_last:
        schema.update(properties={"!!!": {"type": "string"}}, required=["!!!"])
    tools = [
        MCPToolInfo(first, "First doc.", {"type": "object"}, "demo"),
        MCPToolInfo(second, "Second doc.", schema, "demo"),
    ]
    await tool_overlay.install_tool_modules(
        machine,
        project=ProjectContext("alpha", "alpha"),
        mcp_registry=SimpleNamespace(get_all_tools=lambda: {"demo": tools}),
    )
    doc = Path(machine.layout.tools_docs, "demo/get_quote.md").read_text()
    wrapper = Path(machine.layout.tools, "demo.py").read_text()
    winner, skipped = (
        ("Second doc.", "First doc.")
        if source == "builtin" and not invalid_last
        else ("First doc.", "Second doc.")
    )
    assert winner in doc and skipped not in doc
    assert winner in wrapper and skipped not in wrapper


@pytest.mark.parametrize("provider", ["ssh", "daytona"])
async def test_shared_examples_converge_across_different_cached_hints(machine, provider, monkeypatch):
    from tests.unit.core.sandbox.fake_provider import fake_provider

    machine.provider = fake_provider(provider)
    machine.tool_generator = ToolFunctionGenerator()

    async def sync(folder, server, *, read_only=False, ledger=None, extra=False):
        config = MCPServerConfig(
            name=server, transport="http", url="https://example.invalid", source="user"
        )
        machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[config]))
        tool = MCPToolInfo("quote", "Get.", {"type": "object"}, server, read_only_hint=read_only)
        agreed = MCPToolInfo("other", "Get.", {"type": "object"}, server, read_only_hint=True)
        tools = [tool, agreed]
        if extra:
            tools.append(MCPToolInfo("added", "Added.", {"type": "object"}, server))
        await tool_overlay.install_tool_modules(
            machine,
            project=ProjectContext(folder, folder),
            mcp_registry=SimpleNamespace(get_all_tools=lambda: {server: tools}),
            tool_version="new" if read_only else "old",
            union_ledger=ledger,
        )
        assert tool.read_only_hint is read_only
        return json.loads(Path(machine.layout.union_ledger).read_bytes())

    await sync("alpha", "shared")
    await sync("other", "separate")
    before = await sync("beta", "shared")
    assert before["tool_versions"] == {"alpha": "old", "beta": "old", "other": "old"}
    page = Path(machine.layout.for_workspace("alpha").tools_docs, "shared/quote.md")
    assert "## Import" in page.read_text()

    wrapper = Path(machine.layout.for_workspace("alpha").tools, "shared.py")
    for folder in ("beta", "alpha", "beta"):
        after = await sync(folder, "shared", read_only=folder == "beta")
        assert "## Import" in page.read_text()
        assert "result = quote()" not in wrapper.read_text()
        assert "result = other()" in wrapper.read_text()
        assert after["config_version"] == before["config_version"]
        assert after["tool_versions"] == {"alpha": "old", "beta": "new", "other": "old"}

    # The last dissenting workspace refreshes, changing actual shared content.
    current = await sync("alpha", "shared", read_only=True)
    assert "result = quote()" in page.read_text()
    assert current["tool_versions"] == {"alpha": "new", "other": "old"}
    assert machine.asset_installer.overlay_due(ProjectContext("beta", "beta"), current, "new")
    current = await sync("beta", "shared", read_only=True)
    assert current["tool_versions"] == {"alpha": "new", "beta": "new", "other": "old"}

    # Alpha withdrew its hint after beta read the ledger. The stale batch
    # must never land, but beta must still finish installing its new tools.
    before_race = await sync("alpha", "shared")
    committed = [path.read_bytes() for path in (page, wrapper)]
    execute = machine._exec_call
    attempts = 0

    async def check_first(command, **kwargs):
        nonlocal attempts
        result = await execute(command, **kwargs)
        attempts += 1
        if attempts == 1:
            assert [path.read_bytes() for path in (page, wrapper)] == committed
            state = json.loads(Path(machine.layout.union_ledger).read_bytes())
            assert state.pop("hint_refusals")["beta"]["withdrawn"] == {"shared": ["quote"]}
            assert state == before_race
        return result

    with monkeypatch.context() as patch:
        patch.setattr(machine, "_exec_call", check_first)
        repaired = await sync("beta", "shared", read_only=True, ledger=current, extra=True)
    assert attempts == 2
    assert repaired["tool_versions"]["beta"] == "new"
    assert "## Import" in page.read_text()
    assert "result = quote()" not in wrapper.read_text()
    assert "result = other()" in wrapper.read_text()
    assert "def added(" in wrapper.read_text()

    # Removing the dissenting owner lets beta publish the example again.
    removed = await sync("alpha", "separate")
    assert "beta" not in removed["tool_versions"]
    assert not page.exists()
    await sync("beta", "shared", read_only=True)
    beta = Path(machine.layout.for_workspace("beta").tools_docs, "shared/quote.md")
    assert "result = quote()" in beta.read_text()


@pytest.mark.parametrize("intervening", [None, "sibling", "same"])
async def test_lost_hint_refusal_recovers_only_the_current_batch(machine, monkeypatch, intervening):
    machine.tool_generator = ToolFunctionGenerator()
    server = MCPServerConfig(name="demo", transport="http", url="https://example.invalid")
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[server]))
    ledger = Path(machine.layout.union_ledger)

    async def sync(folder, version, snapshot=None):
        tools = [
            MCPToolInfo("quote", version, {"type": "object"}, "demo", read_only_hint=folder != "alpha"),
            MCPToolInfo("other", version, {"type": "object"}, "demo", read_only_hint=True),
        ]
        await tool_overlay.install_tool_modules(
            machine,
            project=ProjectContext(folder, folder),
            tool_version=version,
            union_ledger=snapshot,
            mcp_registry=SimpleNamespace(get_all_tools=lambda: {"demo": tools}),
        )
        return json.loads(ledger.read_bytes())

    stale = await sync("beta", "initial")
    await sync("alpha", "dissent")
    execute = machine._exec_call

    async def lose_refusal(command, **kwargs):
        monkeypatch.setattr(machine, "_exec_call", execute)
        refused = await execute(command, **kwargs)
        assert json.loads(refused.stdout)["status"] == "hints_changed"
        if intervening:
            await sync("beta" if intervening == "same" else "gamma", "newer")
        replay = await execute(command, **kwargs)
        assert replay.exit_code == _asset_receiver.ARCHIVE_GONE
        return replay

    monkeypatch.setattr(machine, "_exec_call", lose_refusal)
    wrapper = Path(machine.layout.tools, "demo.py")
    if intervening == "same":
        with pytest.raises(tool_overlay.ToolOverlayError):
            await sync("beta", "candidate", stale)
        assert "newer" in wrapper.read_text()
        assert len(machine.archives) == 4  # two initial installs, refused batch and newer writer
        return
    current = await sync("beta", "candidate", stale)
    assert current["tool_versions"]["beta"] == "candidate"
    assert "candidate" in wrapper.read_text()
    assert "result = quote()" not in wrapper.read_text()
    assert "result = other()" in wrapper.read_text()
    assert not current.get("hint_refusals")


@pytest.mark.parametrize("newer_writer", ["alpha", "beta"])
async def test_hint_retry_keeps_the_workspace_fence_and_bounds_contention(
    machine, monkeypatch, newer_writer
):
    machine.tool_generator = ToolFunctionGenerator()
    server = MCPServerConfig(name="demo", transport="http", url="https://example.invalid")
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[server]))
    ledger = Path(machine.layout.union_ledger)

    async def sync(folder, hints, version, snapshot=None):
        tools = [
            MCPToolInfo(name, version, {"type": "object"}, "demo", read_only_hint=name in hints)
            for name in ("one", "two", "three")
        ]
        await tool_overlay.install_tool_modules(
            machine,
            project=ProjectContext(folder, folder),
            tool_version=version,
            union_ledger=snapshot,
            mcp_registry=SimpleNamespace(get_all_tools=lambda: {"demo": tools}),
        )
        return json.loads(ledger.read_bytes())

    all_hints = {"one", "two", "three"}
    await sync("alpha", all_hints, "start")
    stale = await sync("beta", all_hints, "start")
    await sync("alpha", {"two", "three"}, "withdraw one")
    execute = machine._exec_call
    wrapper = Path(machine.layout.tools, "demo.py")

    async def race_again(command, **kwargs):
        monkeypatch.setattr(machine, "_exec_call", execute)
        result = await execute(command, **kwargs)
        assert json.loads(result.stdout)["status"] == "hints_changed"
        await sync(newer_writer, {"three"}, "newer")
        return result

    monkeypatch.setattr(machine, "_exec_call", race_again)
    if newer_writer == "beta":
        with pytest.raises(tool_overlay.ToolOverlayError, match="superseded"):
            await sync("beta", all_hints, "stale", stale)
        assert "newer" in wrapper.read_text() and "stale" not in wrapper.read_text()
        return

    # A second withdrawal finishes the refresh with imports only. The next
    # ordinary sync restores the remaining agreed call.
    state = await sync("beta", all_hints, "updated", stale)
    assert "updated" in wrapper.read_text() and "Example:" not in wrapper.read_text()
    assert "beta" not in state["tool_versions"]
    repaired = await sync("beta", all_hints, "updated")
    assert repaired["tool_versions"]["beta"] == "updated"
    assert "result = three()" in wrapper.read_text()
    assert "result = one()" not in wrapper.read_text()
    assert "result = two()" not in wrapper.read_text()


async def test_different_descriptions_do_not_start_a_sibling_refresh_loop(machine):
    machine.tool_generator = ToolFunctionGenerator()
    server = MCPServerConfig(name="demo", transport="http", url="https://example.invalid")
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[server]))
    ledger = Path(machine.layout.union_ledger)
    for folder in ("alpha", "beta", "alpha", "beta"):
        project = ProjectContext(folder, folder)
        version = f"version-{folder}"
        state = json.loads(ledger.read_bytes()) if ledger.exists() else {}
        if machine.asset_installer.overlay_due(project, state, version):
            tool = MCPToolInfo(
                "quote", f"Description from {folder}.", {"type": "object"}, "demo", read_only_hint=True
            )
            await tool_overlay.install_tool_modules(
                machine, project=project, tool_version=version, union_ledger=state,
                mcp_registry=SimpleNamespace(get_all_tools=lambda: {"demo": [tool]}),
            )
    assert len(machine.archives) == 2
    assert json.loads(ledger.read_bytes())["tool_versions"] == {
        "alpha": "version-alpha", "beta": "version-beta",
    }
    page = Path(machine.layout.tools_docs, "demo/quote.md").read_text()
    assert "Description from beta." in page and "result = quote()" in page


async def test_legacy_owner_and_held_server_cannot_endorse_new_examples(machine):
    machine.tool_generator = ToolFunctionGenerator()
    server = MCPServerConfig(name="demo", transport="http", url="https://example.invalid")
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[server]))
    ledger = Path(machine.layout.union_ledger)
    page = Path(machine.layout.tools_docs, "demo/quote.md")

    async def sync(folder, *, enabled=True, held=False, hint=True):
        machine.config.mcp.servers = [server] if enabled else []
        tool = MCPToolInfo("quote", "Get.", {"type": "object"}, "demo", read_only_hint=hint)
        registry = SimpleNamespace(
            get_all_tools=lambda: {"demo": [tool]} if enabled and not held else {},
            failed_builtin_remote={"demo": "offline"} if held else {},
        )
        await tool_overlay.install_tool_modules(
            machine, project=ProjectContext(folder, folder), mcp_registry=registry, tool_version="v"
        )
        return json.loads(ledger.read_bytes())

    await sync("alpha")
    legacy = await sync("beta")
    legacy.pop("read_only_hints")
    legacy.pop("rendered_hints")
    ledger.write_text(json.dumps(legacy))
    first = await sync("alpha")
    assert first["read_only_hints"]["demo"]["beta"] == []
    assert "## Import" in page.read_text()
    await sync("beta")
    assert "result = quote()" in page.read_text()

    await sync("alpha", hint=False)
    await sync("beta")
    await sync("alpha", enabled=False)
    for _ in range(2):
        held = await sync("beta", held=True)
        assert "beta" not in held["tool_versions"]
        assert "## Import" in page.read_text()
    repaired = await sync("beta")
    assert repaired["tool_versions"]["beta"] == "v"
    assert "result = quote()" in page.read_text()


@pytest.mark.parametrize("source", ["builtin", "user"])
async def test_fingerprint_follows_wrapper_winner_only_on_collision(machine, source):
    server = MCPServerConfig(
        name="demo", transport="http", url="https://example.invalid", source=source
    )
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[server]))
    tools = [MCPToolInfo(name, "Get.", {}, "demo") for name in ("other", "get-quote")]
    machine.mcp_registry = SimpleNamespace(get_all_tools=lambda: {"demo": tools})
    first = assets._compute_tool_schema_hash(machine)
    tools[0].input_schema = {"properties": {"x": {}, "y": {}}}
    order_hash = assets._compute_tool_schema_hash(machine)
    tools[0].input_schema = {"properties": {"y": {}, "x": {}}}
    assert assets._compute_tool_schema_hash(machine) != order_hash
    tools[0].input_schema = {}
    tools[0].description = "A new return contract."
    assert assets._compute_tool_schema_hash(machine) != first
    tools[0].description = "Get."
    tools[0].read_only_hint = True
    assert assets._compute_tool_schema_hash(machine) != first
    tools[0].read_only_hint = False
    tools.reverse()
    assert assets._compute_tool_schema_hash(machine) == first
    tools.append(MCPToolInfo("get.quote", "Get.", {}, "demo"))
    second = assets._compute_tool_schema_hash(machine)
    tools.reverse()
    assert assets._compute_tool_schema_hash(machine) != second


@pytest.mark.parametrize("invalid_last", [False, True])
async def test_last_callable_builtin_wins_by_wrapper_identifier(machine, invalid_last):
    machine.tool_generator = ToolFunctionGenerator()
    server = MCPServerConfig(
        name="demo", transport="http", url="https://example.invalid"
    )
    machine.config = SimpleNamespace(mcp=SimpleNamespace(servers=[server]))
    schema = {"properties": {"!!!": {}}, "required": ["!!!"]} if invalid_last else {}
    tools = [
        MCPToolInfo("get-quote", "First.", {}, "demo"),
        MCPToolInfo("get.quote", "Middle.", {}, "demo"),
        MCPToolInfo("get-quote", "Last.", schema, "demo"),
    ]
    await tool_overlay.install_tool_modules(
        machine,
        project=ProjectContext("alpha", "alpha"),
        mcp_registry=SimpleNamespace(get_all_tools=lambda: {"demo": tools}),
    )
    method, description = (
        ("get.quote", "Middle.") if invalid_last else ("get-quote", "Last.")
    )
    wrapper = Path(machine.layout.tools, "demo.py").read_text()
    assert wrapper.count("def get_quote(") == 1
    assert f'_call_mcp_tool("demo", "{method}", arguments)' in wrapper
    (doc,) = Path(machine.layout.tools_docs, "demo").glob("*.md")
    assert doc.stem == method
    assert description in doc.read_text() and description in wrapper


@pytest.mark.parametrize(
    "damage",
    [
        pytest.param(None, id="unreadable"),
        b'{"truncated":',
        b"\xff",
        b"[]",
        b'{"_internal/src/pkg/main.py":null}',
    ],
)
async def test_corrupt_inventory_recovers_from_previous_manifest(
    machine, damage, monkeypatch
):
    initial = files() + [(b"old", Path("retired.py"), None)]
    await machine.asset_installer.upload_packages(machine, initial, {})
    root = Path(machine.layout.internal_src)
    inventory = Path(machine.layout.internal, ".package-files.json")
    if damage is None:
        receive_locally(monkeypatch)
        read = Path.read_text

        def denied(path, *args, **kwargs):
            if path == inventory:
                raise PermissionError("unreadable inventory")
            return read(path, *args, **kwargs)

        monkeypatch.setattr(Path, "read_text", denied)
    else:
        inventory.write_bytes(damage)
    (root / "unrelated.py").write_bytes(b"keep")

    updated = files(b"new")
    await machine.asset_installer.upload_packages(machine, updated, hashes(initial))

    assert not (root / "retired.py").exists()
    assert (root / "unrelated.py").read_bytes() == b"keep"
    assert stat.S_IMODE(inventory.stat().st_mode) == 0o600
    records = json.loads(inventory.read_bytes())
    adoption = records.pop("adoption")
    assert adoption["receipt"] == (await asset_batch.package_receipt(machine)).hex()
    assert {**records, **adoption["files"]} == {
        f"_internal/src/{name}": [digest] for name, digest in hashes(updated).items()
    }
    assert await installed_version(machine) == _hash_dict(hashes(updated)).encode()


async def test_partial_inventory_recovery_keeps_interrupted_writes(machine):
    root = Path(machine.layout.internal_src)
    inventory = Path(machine.layout.internal, ".package-files.json")
    previous = {"retired.py": hashlib.sha256(b"old").hexdigest()}
    (root / "retired.py").write_bytes(b"old")
    (root / "pending.py").write_bytes(b"candidate")
    (root / "owner.py").write_bytes(b"keep")
    inventory.write_text(
        json.dumps(
            {
                "_internal/src/pending.py": [hashlib.sha256(b"candidate").hexdigest()],
                "_internal/src/pkg/../owner.py": [hashlib.sha256(b"keep").hexdigest()],
            }
        )
    )
    await machine.asset_installer.upload_packages(machine, files(), previous)
    assert not (root / "pending.py").exists()
    assert not (root / "retired.py").exists()
    assert (root / "owner.py").read_bytes() == b"keep"
    assert not list(root.parent.glob(".retired-packages-*"))
    assert await installed_version(machine) == _hash_dict(hashes(files())).encode()


@pytest.mark.parametrize("force", [False, True])
async def test_adoption_removes_only_retired_manifest_files(machine, force):
    root = Path(machine.layout.internal_src)
    stale = root / "retired.py"
    stale.write_bytes(b"obsolete")
    (root / "mcp_client.py").write_bytes(b"client")
    (root / "pkg").mkdir()
    (root / "pkg/main.py").write_bytes(b"old")
    (root / "pkg/main.py").chmod(0o600)
    previous = hashes(files()[:1]) | {
        "retired.py": hashlib.sha256(b"obsolete").hexdigest()
    }
    await machine.asset_installer.upload_packages(
        machine, files(), previous, force=force
    )
    assert len(machine.members()) == (2 if force else 1)
    assert not stale.exists()
    assert (root / "mcp_client.py").read_bytes() == b"client"


async def test_union_lock_does_not_follow_a_replaced_tools_directory(machine):
    lock = Path(machine.layout.union_lock)
    lock.parent.rmdir()
    outside = Path(machine.layout.root, "other")
    outside.mkdir()
    lock.parent.symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="Invalid tool lock path"):
        _tool_reconcile.acquire_flock(str(lock))
    assert not list(outside.iterdir())
