"""Seam: moving a computer to another provider kind.

One file of the ComputerManager split; see the package __init__.

A move is a rebuild on another provider, so it takes the road a size change of
a stopped computer does: every file is backed up, strictly, and the next start
builds a sandbox from the backup. It loses what that loses, the packages
installed outside a workspace and the browser's sign-ins. Unlike a size
change it keeps the old sandbox, stopped, which is what makes a move that has
not started yet undoable: the row names it still, and moving back is a switch
of the kind alone.

An operator asks for a move (``scripts/ops/move_computers.py``) by a note on
the row. A server takes it up, since only one holds what a backup needs, once
the computer has rested for a while.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any

from harness.config.core import KEYED_KINDS
from harness.core.sandbox.providers import provider_class
from harness.core.sandbox.runtime import RuntimeState, SandboxFailureKind

from src.server.contracts.computer_errors import ComputerBusyError, KindMoveRefused
from src.server.database import abandoned_sandboxes
from src.server.database.computer_kind_move import (
    KIND_MOVE_KEY,
    MOVED_FROM_KEY,
    list_due_kind_moves,
    note_kind_move_failure,
    sandboxes_left_behind,
    switch_computer_kind,
)
from src.server.database.workspace_folders import read_folder_rows
from src.server.models.computer import ComputerStatus
from src.server.services.computer_manager._types import ComputerBinding
from src.server.services.computer_usage.causes import computer_cause
from src.server.services.platform_secret_rollout import require_platform_secret_capable
from src.server.services.spec_change import spec_change_from_row

logger = logging.getLogger(__name__)


def moved_original(computer: Mapping[str, Any]) -> dict[str, Any] | None:
    """The sandbox the computer had before it was last moved."""
    return (computer.get("config") or {}).get(MOVED_FROM_KEY)


async def folders_of(computer_id: str) -> dict[str, str]:
    """Which folder on the computer's disk is each workspace's."""
    _, rows = await read_folder_rows(computer_id)
    return {str(row.workspace_id): row.dir_name for row in rows}


async def give_up_moved_original(computer: Mapping[str, Any]) -> None:
    """Hand what *computer*'s last move kept to the sweep that deletes it:
    nothing goes back to it once the computer is retired or moves on."""
    for kind, ref in sandboxes_left_behind(computer):
        await abandoned_sandboxes.record(kind, ref, "left by a computer that moved")


class ComputerKindMoveMixin:
    async def run_asked_kind_moves(self) -> int:
        """Move every rested computer asked to be; returns how many moved.

        One at a time: each starts a sandbox to back it up. Every worker may
        run it, since the machine's key gives one of them each computer."""
        moved = 0
        for row in await list_due_kind_moves():
            if self._shutdown:
                break
            computer_id = str(row["computer_id"])
            try:
                moved += await self._take_asked_kind_move(computer_id)
            except ComputerBusyError as e:
                logger.info(f"Computer {computer_id} is in use; its move waits: {e}")
            except Exception as e:  # noqa: BLE001 - the next pass tries again
                logger.warning(f"Could not take up the move of computer {computer_id}: {e!r}")
        return moved

    async def _take_asked_kind_move(self, computer_id: str) -> bool:
        # Not this worker's own lock on the computer: a turn or a start here
        # then waits on the row, as on any other worker, for as long as it takes.
        async with self._machine_decision_lock(computer_id) as locked:
            if not locked:
                raise ComputerBusyError("another operation holds this computer")
            # Read again under the key: another worker may have moved it, or
            # its owner started it.
            due = await list_due_kind_moves(computer_id=computer_id)
            if not due:
                return False
            try:
                with computer_cause("kind_move"):
                    await self._move_kind_locked(due[0])
            except ComputerBusyError:
                raise
            except Exception as e:  # noqa: BLE001 - kept on the row, and tried again
                logger.warning(f"Could not move computer {computer_id}: {e!r}")
                await note_kind_move_failure(
                    computer_id,
                    due[0]["config"][KIND_MOVE_KEY]["asked_at"],
                    f"{type(e).__name__}: {e}",
                )
                return False
            return True

    async def _move_kind_locked(self, computer: dict[str, Any]) -> None:
        """Back the stopped computer up and put its row on the kind asked for.

        The caller holds the machine's key, under which it read the row as due.

        Raises:
            KindMoveRefused: The computer cannot move there as it is.
            ComputerBusyError: It left 'stopped', or another change holds it.
            DiskTooSmallError: Its files would not fit there.
            BackupIncomplete: The backup could not save every file.
        """
        computer_id = str(computer["computer_id"])
        ref = computer.get("provider_ref")
        asked = computer["config"][KIND_MOVE_KEY]
        kind = asked["kind"]
        disk_guard = self._kind_move_disk_guard(computer, kind)

        original = moved_original(computer)
        # Not started since it was moved: its old sandbox still holds
        # everything, and the kind it is on now knows no sandbox of it.
        untouched = original is not None and original["provider_ref"] == ref
        undo = untouched and original["kind"] == kind
        if untouched and not undo:
            raise KindMoveRefused("it has not started since its last move")
        if undo and original["resource_tier"] != computer.get("resource_tier"):
            # Its old sandbox is still the old size.
            raise KindMoveRefused("its size changed since it was moved; start it once first")
        if undo and original["folders"] != await folders_of(computer_id):
            # A start that failed can have settled renamed or deleted folders
            # on the disk it was building. The old disk has them where they
            # were, and one workspace would read another's files.
            raise KindMoveRefused("its folders changed since it was moved; start it once first")

        if ref and not undo:
            await self._assert_ref_is_foreign(kind, ref)

        async with self._replacement_claim(
            computer_id,
            from_status=ComputerStatus.STOPPED,
            sandbox_id=ref,
            release_on_success=True,
        ) as claim:
            left = None
            if ref and not undo:
                binding = self._binding_from_computer("", computer)
                gone = await self._back_up_stopped_sandbox(
                    binding, ref, disk_guard=disk_guard,
                    origin_workspace_id=computer.get("origin_workspace_id"),
                    user_id=computer.get("user_id"),
                )
                left = await self._leave_sandbox(computer, binding, gone=gone)
            if not undo:
                # Before the row forgets it: a worker that dies in between
                # would leave it to nobody. It is of no use by now either way,
                # since only a move not started since is undone.
                await give_up_moved_original(computer)
            if not await switch_computer_kind(
                computer_id,
                kind=kind,
                asked_at=asked["asked_at"],
                provider_ref=ref,
                moved_from=left,
                start_claim=claim.start_claim,
            ):
                raise ComputerBusyError("it changed while being backed up")
            if left:
                await self._end_replaced_usage_run(computer_id, ref)
        logger.info(
            f"Computer {computer_id} moved from {computer['kind']} to {kind}"
            + (" (undone before its first start)" if undo else "")
        )

    async def _leave_sandbox(
        self, computer: Mapping[str, Any], binding: ComputerBinding, *,
        gone: bool, settle: bool = True,
    ) -> dict[str, Any]:
        """The ``moved_from`` note for the sandbox a move leaves, at rest and
        out of reach by the time this returns. Called after the backup, whose
        connect can settle a rename. ``settle`` is off for one whose provider
        does not answer, which the move leaves as it is."""
        computer_id, ref = str(computer["computer_id"]), computer["provider_ref"]
        if not gone:
            await self._fold_usage_before_delete(computer_id)
            from src.server.services.preview_capabilities import revoke

            # No proxied preview may open the sandbox left behind.
            await revoke(ref)
            if settle:
                await self._settle_left_sandbox(binding, ref)
        return {
            "kind": computer["kind"], "provider_ref": ref, "gone": gone,
            "resource_tier": computer.get("resource_tier"),
            "folders": await folders_of(computer_id),
        }

    async def _settle_left_sandbox(self, binding: ComputerBinding, ref: str) -> None:
        """Leave only the disk of the sandbox a move leaves: once the row is on
        another kind, nothing would stop it or let go of its memory. The
        backup's own stop is best effort, so this one refuses the move."""
        runtime = await self._cached_provider(binding).get(ref)
        if await runtime.refresh_state() not in (RuntimeState.STOPPED, RuntimeState.ARCHIVED):
            await runtime.stop()
        if not await runtime.release_memory():
            raise RuntimeError("its old sandbox did not come to rest")

    def _kind_move_disk_guard(self, computer: Mapping[str, Any], kind: str) -> int:
        """Refuse a move the target could not hold; the disk (GiB) its files
        must fit, asked at any size since not every kind holds a computer to
        its own."""
        if kind == computer["kind"]:
            raise KindMoveRefused(f"it is already on {kind}")
        target = provider_class(kind)
        if not (target.recreatable and provider_class(computer["kind"]).recreatable):
            raise KindMoveRefused("a machine its owner brought is never rebuilt")
        settings = self._provider_settings(kind, None)
        if kind in KEYED_KINDS and not settings.api_key:
            raise KindMoveRefused(f"this server has no credentials for {kind}")
        # What its first start there would be refused for.
        require_platform_secret_capable(self.config, (kind,))
        if computer.get("provider_config"):
            raise KindMoveRefused("it has provider settings of its own")
        change = spec_change_from_row(computer)
        if change is not None and change.state == "in_progress":
            raise ComputerBusyError("its size is being changed")
        tier = computer.get("resource_tier") or "standard"
        size = settings.size_of(tier)
        # By its numbers: one provider's custom size can be another's preset.
        if size is None or settings.tier_for(size) is None:
            raise KindMoveRefused(f"{kind} does not offer the {tier!r} size")
        return size.disk

    async def _assert_ref_is_foreign(self, kind: str, ref: str) -> None:
        """Refuse a move the next start could not finish: it rebuilds only
        where the new provider says plainly that it has no such sandbox."""
        provider = self._cached_provider(
            ComputerBinding(workspace_id="", computer_id="", kind=kind)
        )
        try:
            await provider.get(ref)
        except Exception as e:
            if provider.classify_error(e) is SandboxFailureKind.SANDBOX_GONE:
                return
            raise KindMoveRefused(f"{kind} did not say it lacks the old sandbox: {e}") from e
        raise KindMoveRefused(f"{kind} answers to the old sandbox's name")
