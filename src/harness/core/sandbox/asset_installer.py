"""Provider policy for installing shared packages and workspace tool files."""

from __future__ import annotations

import json
import shlex
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple

if TYPE_CHECKING:
    from ..project_context import ProjectContext
    from ._tool_reconcile import OverlayArgs
    from .runtime import ExecResult
    from .sandbox import Sandbox


Asset = tuple[Path | bytes, Path, int | None]

RECONCILE = Path(__file__).with_name("_tool_reconcile.py").read_text(encoding="utf-8")


def _build_command(args_path: str) -> str:
    # Server config can contain credentials. Only its private path goes in argv.
    source = RECONCILE + "\ninstall_uploaded(sys.argv[1])"
    return f"python3 -I -c {shlex.quote(source)} {shlex.quote(args_path)}"


class AssetSnapshot(NamedTuple):
    manifest: dict | None
    receipt: bytes | None
    repair: str = ""


class AssetInstaller:
    requires_tool_project = False

    async def read_snapshot(self, sandbox: Sandbox) -> AssetSnapshot:
        """Read the manifest and any publication precondition in one pass."""
        return AssetSnapshot(await sandbox._read_unified_manifest(), None)

    async def finish_repair(self, sandbox: Sandbox, request: str) -> None:
        """Confirm an outstanding request after the asset sync commits."""

    def overlay_due(
        self, project: ProjectContext, ledger: dict, version: str
    ) -> bool:
        claimed = ledger.get("tool_versions", {}).get(project.claim)
        return bool(project.dir_name) and claimed != version

    async def upload_packages(
        self,
        sandbox: Sandbox,
        files: list[Asset],
        previous: dict[str, str] | None,
        *,
        force: bool = False,
        expected_receipt: bytes | None = None,
    ) -> bool:
        """Return whether the successful upload replaced package files."""
        from .retry import RetryPolicy

        internal_root = Path(sandbox.layout.internal_src)
        # Collect unique parent dirs → single mkdir command
        parent_dirs = {str((internal_root / rel).parent) for _, rel, _ in files}
        mkdir_cmd = "mkdir -p " + " ".join(shlex.quote(d) for d in sorted(parent_dirs))
        await sandbox._exec_call(
            mkdir_cmd,
            retry_policy=RetryPolicy.SAFE,
        )

        batch: list[tuple[bytes | str, str]] = [
            (
                local_path if isinstance(local_path, bytes) else str(local_path),
                str(internal_root / rel_path),
            )
            for local_path, rel_path, _ in files
        ]
        await sandbox._upload_files_call(
            batch,
            retry_policy=RetryPolicy.SAFE,
        )
        # Uploads land 0644.
        modes: dict[int, list[str]] = {}
        for _, rel_path, mode in files:
            if mode is not None:
                modes.setdefault(mode, []).append(
                    shlex.quote(str(internal_root / rel_path))
                )
        for mode, paths in modes.items():
            await sandbox._exec_call(
                f"chmod {mode:o} {' '.join(paths)}",
                retry_policy=RetryPolicy.SAFE,
            )
        return bool(batch)

    async def install_tools(
        self, sandbox: Sandbox, uploads: list[tuple[bytes, str]], args: OverlayArgs
    ) -> ExecResult:
        from .retry import RetryPolicy

        args_path = f"{sandbox.layout.internal}/.union_args.{uuid.uuid4().hex}.json"
        uploads.append((json.dumps(args).encode("utf-8"), args_path))
        await sandbox._upload_files_call(uploads, retry_policy=RetryPolicy.SAFE)
        return await sandbox._exec_call(
            _build_command(args_path), retry_policy=RetryPolicy.SAFE
        )
