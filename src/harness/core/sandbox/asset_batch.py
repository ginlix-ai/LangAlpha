"""One authenticated transfer per tool update or SSH package update.

Unlike a skills tree, these files include private data, executables and
workspace files, and a tool update must publish inside the union lock.
"""

from __future__ import annotations

import asyncio
import contextlib
import gzip
import hashlib
import io
import json
import shlex
import tarfile
import uuid
from pathlib import Path
from typing import TYPE_CHECKING

from ..paths import SandboxLayout
from ._asset_receiver import (
    ARCHIVE_GONE,
    BASE_CHANGED,
    RECEIPT,
    RECEIPT_LIMIT,
    PackageIndex,
    ToolIndex,
)
from ._shared import _hash_dict
from .asset_installer import RECONCILE, Asset, AssetInstaller, AssetSnapshot
from .runtime_capabilities import AssetRepair
from .retry import RetryPolicy
from .tree_upload import TreeUploadError

if TYPE_CHECKING:
    from ..project_context import ProjectContext
    from ._tool_reconcile import OverlayArgs
    from .runtime import ExecResult
    from .sandbox import Sandbox

_RECEIVER = Path(__file__).with_name("_asset_receiver.py").read_text(encoding="utf-8")


async def package_receipt(sandbox: Sandbox) -> bytes:
    """An absent receipt is a specific base, never a wildcard."""
    from .files import FileOverCap

    try:
        raw = await sandbox.adownload_file_bytes_capped(
            f"{sandbox.layout.internal}/{RECEIPT}", lambda _: RECEIPT_LIMIT
        )
    except FileOverCap:
        # No valid writer emits an oversized receipt. The receiver checks
        # that it is still invalid before allowing the repair.
        return b""
    return raw or b""


def package_entries(files: list[Asset], previous: dict[str, str] | None = None):
    """The expected files, modes and version for publication and diagnostics."""
    hashes: dict[str, str] = {}
    entries = {}
    members = []
    for src, rel, mode in files:
        if rel.is_absolute() or ".." in rel.parts or not rel.parts:
            raise ValueError("Invalid asset path")
        name = (Path(SandboxLayout.INTERNAL_SRC_DIR) / rel).as_posix()
        if name in entries:
            raise ValueError(f"Duplicate asset path: {name}")
        data = src if isinstance(src, bytes) else src.read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        entries[name] = (digest, mode or 0o600)
        hashes[rel.as_posix()] = digest
        if previous is None or previous.get(rel.as_posix()) != digest:
            members.append((name, data))

    return entries, hashes, members


def _package_archive(
    files: list[Asset],
    previous: dict[str, str],
    *,
    full: bool,
    expected: bytes,
    publication: str,
) -> tuple[bytes, bool]:
    entries, hashes, members = package_entries(files, None if full else previous)
    index: PackageIndex = {
        "operation": "packages",
        "expected": expected.hex(),
        "publication": publication,
        "files": entries,
        "version": _hash_dict(hashes),
        # Adoption can stop before replacing a changed file. A later
        # release may retire it while the previous contents are still there.
        "previous": {
            f"{SandboxLayout.INTERNAL_SRC_DIR}/{name}": digest
            for name, digest in previous.items()
            if full or hashes.get(name) != digest
        },
    }
    return _pack(index, members), bool(members)


def _tool_archive(
    root: Path, uploads: list[tuple[bytes, str]], args: OverlayArgs, publication: str
) -> bytes:
    index: ToolIndex = {
        "operation": "tools",
        "args": args,
        "files": {},
        "publication": publication,
    }
    members = []
    for data, dest in uploads:
        rel = Path(dest).relative_to(root)
        if ".." in rel.parts or not rel.parts:
            raise ValueError("Invalid asset path")
        name = rel.as_posix()
        if name in index["files"]:
            raise ValueError(f"Duplicate asset path: {name}")
        mode = 0o600 if rel.is_relative_to(SandboxLayout.INTERNAL_DIR) else None
        index["files"][name] = (hashlib.sha256(data).hexdigest(), mode)
        members.append((name, data))
    return _pack(index, members)


def _pack(
    metadata: PackageIndex | ToolIndex, members: list[tuple[str, bytes]]
) -> bytes:
    buf = io.BytesIO()
    with (
        gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=1, mtime=0) as gz,
        tarfile.open(fileobj=gz, mode="w") as tar,
    ):
        for name, data in [
            ("index.json", json.dumps(metadata, sort_keys=True).encode()),
            *members,
        ]:
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


async def _transfer(
    sandbox: Sandbox, archive: bytes, *, claim: tuple[str, str] | None = None
) -> ExecResult:
    prefix = (
        sandbox.layout.tool_archive_prefix(*claim)
        if claim is not None
        else f"{sandbox.layout.internal}/.assets-"
    )
    remote = f"{prefix}{uuid.uuid4().hex}.tar.gz"
    digest = hashlib.sha256(archive).hexdigest()
    # Install the cleanup before launching Python. Import errors and missing
    # interpreters never enter the receiver.
    cleanup = f"rm -f {shlex.quote(remote)}"
    if claim is not None:
        cleanup += f" {shlex.quote(remote)}.move"
    lock = (
        sandbox.layout.union_lock
        if claim is not None
        else str(Path(sandbox.layout.internal, RECEIPT).with_suffix(".lock"))
    )
    # Only a replay waits here. Both receivers consume under their lock,
    # so the original has finished by the time the host reads its receipt.
    source = RECONCILE + "\n" + _RECEIVER + """
# Reserve time for exit and SSH framing within the 60-second command.
settle_until = time.monotonic() + 50
try:
    install(Path(sys.argv[1]), sys.argv[2], reconcile)
except SystemExit as exc:
    if exc.code == ARCHIVE_GONE:
        with acquire_flock(sys.argv[3], settle_until=settle_until):
            pass
    raise
"""
    cmd = (
        f"trap {shlex.quote(cleanup)} EXIT; "
        f"python3 -I -c {shlex.quote(source)} {shlex.quote(remote)} {digest} "
        f"{shlex.quote(lock)}"
    )
    try:
        await sandbox._upload_call(archive, remote, retry_policy=RetryPolicy.SAFE)
        return await sandbox._exec_call(cmd, retry_policy=RetryPolicy.SAFE)
    except BaseException:
        # A cancellation between the rename and opening the command channel
        # can miss the shell trap. Don't mask the original error.
        with contextlib.suppress(Exception):
            await sandbox._exec_call(
                cleanup,
                retry_policy=RetryPolicy.SAFE,
                timeout=5,
                total_timeout=5,
            )
        raise


async def install_tool_batch(
    sandbox: Sandbox, uploads: list[tuple[bytes, str]], args: OverlayArgs
) -> ExecResult:
    from .runtime import ExecResult
    from .tool_overlay import read_union_ledger

    publication = uuid.uuid4().hex
    archive = await asyncio.to_thread(
        _tool_archive, Path(sandbox.layout.root), uploads, args, publication
    )
    result = await _transfer(
        sandbox, archive, claim=(args["claim"], args["dirName"])
    )
    if result.exit_code != ARCHIVE_GONE:
        return result
    # Recover only this batch's recorded outcome. A missing archive alone
    # cannot distinguish a lost reply from a revoked or interrupted install.
    ledger = await read_union_ledger(sandbox, sandbox.layout)
    folder = args["dirName"]
    current = ledger.get("publications", {}).get(folder)
    if current != publication:
        refusal = ledger.get("hint_refusals", {}).get(folder, {})
        if current == args["expectedPublication"] and refusal.get("id") == publication:
            return ExecResult(
                json.dumps({"status": "hints_changed", "withdrawn": refusal["withdrawn"]}),
                "",
                0,
            )
        return result
    return ExecResult(
        json.dumps(
            {
                "status": "ok",
                "unionServers": sorted(ledger["claims"]),
                "unionVersion": ledger["union_version"],
                "configVersion": ledger["config_version"],
            }
        ),
        "",
        0,
    )


class SSHAssetInstaller(AssetInstaller):
    requires_tool_project = True

    async def finish_repair(self, sandbox: Sandbox, request: str) -> None:
        await sandbox.runtime.finish_asset_repair(request, sandbox.config.config_file_dir)

    async def _state(self, sandbox: Sandbox) -> tuple[bytes, str]:
        if isinstance(sandbox.runtime, AssetRepair):
            return await sandbox.runtime.asset_state(f"{sandbox.layout.internal}/{RECEIPT}", RECEIPT_LIMIT)
        return await package_receipt(sandbox), ""

    async def read_snapshot(self, sandbox: Sandbox) -> AssetSnapshot:
        manifest, (receipt, request) = await asyncio.gather(
            sandbox._read_unified_manifest(), self._state(sandbox)
        )
        installed, _, writer = receipt.partition(b":")
        packages = (manifest or {}).get("modules", {}).get("internal_packages")
        # An empty source tree skips the upload and has no receipt to verify.
        if (
            packages
            and packages.get("files") == {}
            and packages.get("version") == _hash_dict({})
        ):
            return AssetSnapshot(manifest, receipt, request)
        if packages and installed != str(packages.get("version")).encode():
            # A stale writer or interrupted install leaves only delta hints.
            packages.pop("version", None)
        elif packages and writer.startswith(b"~"):
            packages["retirement_pending"] = True
        return AssetSnapshot(manifest, receipt, request)

    def overlay_due(
        self, project: ProjectContext, ledger: dict, version: str
    ) -> bool:
        # A legacy writer drops the cleanup flags but leaves the companion
        # journal. Reconcile once on return, even for a current root claim.
        return (
            "publication" not in ledger
            or bool(ledger.get("pending_files"))
            or ledger.get("tool_versions", {}).get(project.claim) != version
        )

    async def upload_packages(
        self,
        sandbox: Sandbox,
        files: list[Asset],
        previous: dict[str, str] | None,
        *,
        force: bool = False,
        expected_receipt: bytes | None = None,
    ) -> bool:
        # Cold setup has no preceding manifest read. Capture the base before
        # building the archive and keep it even if a delta needs a full resend.
        if expected_receipt is None:
            expected_receipt = await package_receipt(sandbox)
        hashes = previous if isinstance(previous, dict) else {}
        publication = uuid.uuid4().hex
        full = force or not hashes
        while True:
            archive, replaced = await asyncio.to_thread(
                _package_archive,
                files,
                hashes,
                full=full,
                expected=expected_receipt,
                publication=publication,
            )
            for attempt in range(2):
                result = await _transfer(sandbox, archive)
                if result.exit_code != ARCHIVE_GONE:
                    break
                # The receiver consumes its archive before making changes.
                # Resend once only if the original base still exists.
                receipt = await package_receipt(sandbox)
                version, _, writer = receipt.partition(b":")
                if version and writer.removeprefix(b"~") == publication.encode():
                    return replaced
                if attempt or receipt != expected_receipt:
                    break
            if result.exit_code != BASE_CHANGED or full:
                break
            full = True
        if result.exit_code != 0:
            raise TreeUploadError(
                f"Installing internal packages failed (exit {result.exit_code}): "
                f"{(result.stderr or result.stdout or '').strip()[-500:]}"
            )
        return replaced
