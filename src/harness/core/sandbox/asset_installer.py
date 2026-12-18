"""Provider policy for installing shared packages and workspace tool files."""

from __future__ import annotations

import shlex
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple

if TYPE_CHECKING:
    from ..project_context import ProjectContext
    from .sandbox import Sandbox


Asset = tuple[Path | bytes, Path, int | None]

RECONCILE = Path(__file__).with_name("_tool_reconcile.py").read_text(encoding="utf-8")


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
        has_receipt = bool(project.dir_name) or "publication" in ledger
        return bool(ledger.get("pending_files")) or (has_receipt and claimed != version)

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
