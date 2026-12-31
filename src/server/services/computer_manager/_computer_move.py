"""Seam: moving a whole computer to another one, as its owner asks.

One file of the ComputerManager split; see the package __init__.

The owner's ask runs twice over the files. The first pass backs every
workspace up while nothing may write to them, and says what it could not save
and what no backup holds; then the computer opens again while they read that.
On their word the second pass copies what changed since, and the move follows:

- A cloud computer going to another provider stays the same computer, on a
  sandbox built there from the backup (``_kind_move`` does it for operators).
  Its old sandbox is kept, stopped, for ``KEPT_DAYS``. One that does not start
  there is switched back, so a failed move changes nothing.
- Going back to that kept sandbox after use brings the backup onto its disk
  before the switch: what was installed there is there still, and a routine
  backup never meets the disk's old files.
- Anything else, a machine its owner brought at either end, moves each
  workspace by its own move and Home last. The computer left stays.

A runner that dies is taken over by the sweep (``reap_computer_moves``).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import AsyncIterator, Collection, Iterable, Mapping
from dataclasses import replace
from datetime import datetime
from typing import Any, Optional

from harness.core.sandbox.providers import provider_class
from harness.core.sandbox.runtime import SandboxGoneError
from harness.core.session import Session

from src.server.contracts.computer_errors import ComputerBusyError
from src.server.database.computer import (
    DEFAULT_ROOT_DIR,
    get_computer,
    mark_computer_retirement_pending,
)
from src.server.database.computer_move import (
    computer_move_ended,
    files_left_by,
    heartbeat_computer_move,
    let_go_of_kept_sandboxes,
    switch_computer,
    take_over_stale_computer_moves,
    update_computer_move,
)
from src.server.database.computer_kind_move import MOVED_FROM_KEY, forget_previous_sandbox
from src.server.database.computer_runs import sandbox_first_ran_at
from src.server.database.home_workspace import get_home_workspace_id
from src.server.database.workspace import get_live_workspace_ids_for_computer
from src.server.database.workspace_file import (
    get_live_project_sizes_for_computer,
    last_backup_at,
    list_files_over,
)
from src.server.database.workspace_move import MoveRefused
from src.server.models.computer import ComputerStatus
from src.server.services.computer_manager._kind_move import (
    folders_of,
    give_up_moved_original,
    moved_original,
)
from src.server.services.computer_manager._kept_disk import clear_old_files, set_kept_folders
from src.server.services.computer_manager._move_run import MoveRunMixin, folder_held, running_ref
from src.server.services.computer_manager._stays_behind import list_what_stays
from src.server.services.computer_move import computer_move_error
from src.server.services.computer_room import GIB, Room, disk_needed, room_on
from src.server.services.computer_usage.causes import computer_cause
from src.server.services.persistence.restore import restore_to_sandbox
from src.server.services.persistence.sync_result import BackupIncomplete, UnsavedFile, retried
from src.server.services.persistence.transfer import restore_cap_bytes
from src.server.services.spec_change import SIZED_BY_OWNER
from src.server.services.workspace_move import MoveSourceUnavailable, claim_workspace_move

logger = logging.getLogger(__name__)

# A file caught mid-write is most of what a backup misses, and is usually
# whole a moment later.
_SAVE_AGAIN_AFTER_S = 3.0
_START_TRIES = 2
_START_AGAIN_AFTER_S = 5.0
# How long a workspace's move waits for something short on the computer, such
# as the backup after a turn, before the whole move stops.
_STEP_WAIT_S = 120.0
_STEP_RETRY_S = 3.0
_STEP_WAITS_ON = frozenset({"busy", "move_in_progress"})
# How long a move from the backup spends on putting the sandbox it leaves to
# rest, which may well not answer.
_LEFT_REST_S = 30.0
_LONG_AGO = "1970-01-01T00:00:00+00:00"


class _ReadAgain(Exception):
    """The last pass found what its owner has not been told of."""

    def __init__(self, report: dict[str, Any]):
        super().__init__("the report changed")
        self.report = report


def _by_workspace(skipped: Iterable[Mapping[str, Any]]) -> dict[str, set[str]]:
    """The paths the owner agreed to leave, by workspace."""
    paths: dict[str, set[str]] = {}
    for f in skipped:
        paths.setdefault(f["workspace_id"], set()).add(f["path"])
    return paths


def switches_in_place(move: Mapping[str, Any]) -> bool:
    """Whether the computer itself goes to another sandbox, rather than its
    workspaces to another computer."""
    return move.get("target_computer_id") is None


def _unsaved_entry(workspace_id: str, name: Optional[str], f: Any) -> dict[str, Any]:
    return {
        "workspace_id": workspace_id, "workspace": name or "",
        "path": f.path, "reason": f.reason, "size": f.size,
    }


class ComputerMoveMixin(MoveRunMixin):
    """Whole-computer moves for ComputerManager."""

    async def run_accepted_computer_move(self, move: Mapping[str, Any]) -> None:
        """Run a move accepted behind a 202, from the phase its row is in; the
        row is its only report."""
        move_id, runner = str(move["move_id"]), str(move["runner_id"])
        steps = {
            "backing_up": self._first_backup,
            "moving": self._move_in_place if switches_in_place(move) else self._move_across,
            "starting": self._start_moved,
        }
        try:
            async with self._move_heartbeat(
                move_id, runner, str(move["source_computer_id"]), heartbeat_computer_move
            ) as lost:
                try:
                    with computer_cause("move"):
                        if not await self._unless_lost(steps[move["phase"]](move), lost):
                            await self._drop_target_of_ended(move)
                except _ReadAgain as again:
                    # Made anew if they go on: a report they turn away from
                    # leaves nothing behind.
                    gone = await heartbeat_computer_move(move_id, runner) and (
                        await self._drop_unused_target(move)
                    )
                    if await update_computer_move(
                        move_id, runner, "ready", report=again.report,
                        **({"target_computer_id": None} if gone else {}),
                    ) is None:
                        await self._drop_target_of_ended(move)
                except BaseException as exc:
                    await asyncio.shield(self._end_failed_move(move, exc))
                    raise
        except Exception as e:
            if isinstance(e, MoveRefused) and e.code == "superseded":
                logger.info("Move %s of a computer was cancelled or taken over", move_id)
                return
            logger.exception("Move %s of a computer failed", move_id)

    async def _end_failed_move(self, move: Mapping[str, Any], exc: BaseException) -> None:
        """Record why a run stopped. One a server's shutdown cut short after
        something had moved is left for the sweep to carry on instead."""
        phases = None
        if isinstance(exc, asyncio.CancelledError):
            phases = ("backing_up", "moving") if switches_in_place(move) else ("backing_up",)
        await update_computer_move(
            str(move["move_id"]), str(move["runner_id"]), "failed",
            from_phases=phases, error=computer_move_error(exc),
        )
        if phases is None:
            await self._drop_target_of_ended(move)

    async def _drop_target_of_ended(self, move: Mapping[str, Any]) -> None:
        """Not of one another runner took over, which still goes there."""
        if await computer_move_ended(str(move["move_id"])):
            await self._drop_unused_target(move)

    async def _drop_unused_target(self, move: Mapping[str, Any]) -> bool:
        """Let go of a computer built for a move that put nothing on it."""
        if not (move.get("target_computer_id") and move.get("target")):
            return False
        return await self.retire_if_empty(str(move["target_computer_id"]))

    async def retire_if_empty(self, computer_id: str) -> bool:
        if await get_live_workspace_ids_for_computer(computer_id):
            return False
        await mark_computer_retirement_pending(computer_id)
        return True

    # The first pass.

    async def _first_backup(self, move: Mapping[str, Any]) -> None:
        source_id, user_id = str(move["source_computer_id"]), str(move["user_id"])
        report: dict[str, Any] = {"unsaved": []}
        if move["from_backup"]:
            at = await last_backup_at(source_id)
            report["backup_at"] = at.isoformat() if at else None
        else:
            session = await self._wake_move_source(source_id, user_id)
            async with self._machine_decision_lock(source_id) as acquired:
                if not acquired:
                    raise ComputerBusyError("the computer is busy")
                computer = await get_computer(source_id)
                if running_ref(computer) is None:
                    raise MoveSourceUnavailable(f"computer {source_id} is not running")
                await self._save_kept_edits(session.sandbox, user_id)
                report["unsaved"] = await self._save_workspaces(move, computer, session)
                report |= await self._what_stays(computer, session)
        report["unsaved"] += await self._too_large_there(move, report["unsaved"])
        report |= await self._fit(move)
        await update_computer_move(
            str(move["move_id"]), str(move["runner_id"]), "ready", report=report
        )

    async def _save_workspaces(
        self, move: Mapping[str, Any], computer: Mapping[str, Any], session: Session
    ) -> list[dict[str, Any]]:
        """Back up every workspace on ``computer``; the files left out that its
        owner has not agreed to leave."""
        computer_id = str(computer["computer_id"])
        agreed = _by_workspace(move.get("skipped") or ())
        here = await get_live_workspace_ids_for_computer(computer_id)
        unsaved: list[dict[str, Any]] = []
        for at, workspace_id in enumerate(here):
            await self._note_progress(move, at, len(here))
            for f in await self._save_workspace(
                move, workspace_id, computer, session, agreed.get(workspace_id, ())
            ):
                name = await self._workspace_name(workspace_id)
                unsaved.append(_unsaved_entry(workspace_id, name, f))
        await self._note_progress(move, len(here), len(here))
        return unsaved

    async def _too_large_there(
        self, move: Mapping[str, Any], unsaved: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """The backed-up files a restore could not lay on the target, besides
        those ``unsaved`` names and those the owner agreed to leave."""
        if switches_in_place(move):
            kind = move["target"]["kind"]
        else:
            kind = (await get_computer(str(move["target_computer_id"])) or {}).get("kind")
        if (cap := restore_cap_bytes(kind)) is None:
            return []
        named = {
            (f["workspace_id"], f["path"]) for f in (*unsaved, *(move.get("skipped") or ()))
        }
        return [
            _unsaved_entry(
                workspace_id, await self._workspace_name(workspace_id),
                UnsavedFile(path, "too_large", size),
            )
            for workspace_id in await get_live_workspace_ids_for_computer(
                str(move["source_computer_id"])
            )
            for path, size in await list_files_over(workspace_id, cap)
            if (workspace_id, path) not in named
        ]

    async def _save_workspace(
        self, move: Mapping[str, Any], workspace_id: str, computer: Mapping[str, Any],
        session: Session, leaving: Collection[str],
    ) -> list[Any]:
        """The files one workspace's backup could not save, tried twice where
        another try can help."""
        if move["phase"] == "moving":
            # As a workspace's own move does: a change let in before it ends first.
            async with folder_held(str(computer["computer_id"]), workspace_id):
                pass
        for last in (False, True):
            try:
                await self.backup_project_files(
                    workspace_id,
                    computer_id=str(computer["computer_id"]),
                    strict=True,
                    whole_history=True,
                    leaving=leaving,
                    expected_sandbox_id=str(computer["provider_ref"]),
                    session=session,
                )
                return []
            except BackupIncomplete as e:
                if last or (e.unsaved and not any(retried(f) for f in e.unsaved)):
                    if not e.unsaved:
                        raise
                    return e.unsaved
            await asyncio.sleep(_SAVE_AGAIN_AFTER_S)
        return []

    async def _note_progress(self, move: Mapping[str, Any], done: int, total: int) -> None:
        """Raises ``MoveRefused`` once the move is over or another runner's,
        so nothing more of it starts."""
        if await update_computer_move(
            str(move["move_id"]), str(move["runner_id"]), str(move["phase"]),
            done_count=done, total_count=total,
        ) is None:
            raise MoveRefused("superseded")

    async def _workspace_name(self, workspace_id: str) -> Optional[str]:
        from src.server.database.workspace import get_workspace

        return ((await get_workspace(workspace_id)) or {}).get("name")

    async def _what_stays(
        self, computer: Mapping[str, Any], session: Session
    ) -> dict[str, list[str]]:
        since = None
        if provider_class(computer["kind"]).recreatable:
            since = await sandbox_first_ran_at(computer["kind"], str(computer["provider_ref"]))
        folders = await folders_of(str(computer["computer_id"]))
        return await list_what_stays(
            session.sandbox.runtime,
            root=computer.get("root_dir") or DEFAULT_ROOT_DIR,
            folders=list(folders.values()),
            since=since.timestamp() if since else None,
        )

    async def _fit(self, move: Mapping[str, Any]) -> dict[str, Optional[int]]:
        room = await self._room_for_move(move)
        return {
            "needs_bytes": room.needs_bytes if room else None,
            "has_bytes": room.has_bytes if room else None,
        }

    async def _room_for_move(self, move: Mapping[str, Any]) -> Optional[Room]:
        """The disk the move's workspaces need, and what is there for them;
        None while the target's is not known."""
        source_id = str(move["source_computer_id"])
        if move.get("target_computer_id"):
            target_id = str(move["target_computer_id"])
            here = await get_live_workspace_ids_for_computer(source_id, exclude_stand_in=True)
            if ref := running_ref(await get_computer(target_id)):
                await self.refresh_computer_disk(target_id, sandbox_id=ref)
            return await room_on(target_id, here)
        target = move["target"]
        size = self._provider_settings(target["kind"], None).size_of(target["resource_tier"])
        if size is None:
            return None
        sizes = await get_live_project_sizes_for_computer(source_id)
        return Room(disk_needed(sizes), size.disk * GIB)

    @staticmethod
    async def _assert_still_ours(move: Mapping[str, Any]) -> None:
        if not await heartbeat_computer_move(str(move["move_id"]), str(move["runner_id"])):
            raise MoveRefused("superseded")

    # The move of a cloud computer to another provider's sandbox.

    async def _rest_computer(
        self, move: Mapping[str, Any], computer: Mapping[str, Any]
    ) -> None:
        """Stop a cloud computer so that nothing on it runs on, a script no one
        tracks included, and its next start is a fresh one. A cancel lets new
        work start there at once, so each step asks first."""
        computer_id, ref = str(computer["computer_id"]), str(computer["provider_ref"])
        binding = self._binding_from_computer("", computer)
        try:
            async with self._detached_runtime(ref, binding=binding) as runtime:
                await self._assert_still_ours(move)
                await runtime.end_processes()
            if computer["status"] == ComputerStatus.RUNNING:
                await self._assert_still_ours(move)
                await self.stop_computer(computer_id, back_up=False)
            async with self._detached_runtime(ref, binding=binding) as runtime:
                await runtime.release_memory()
        except Exception as e:
            # A sandbox that has gone runs nothing, and its backup is all there is.
            if not self._is_sandbox_gone(e, binding):
                raise

    async def _move_in_place(self, move: Mapping[str, Any]) -> None:
        source_id, user_id = str(move["source_computer_id"]), str(move["user_id"])
        target, from_backup = move["target"], bool(move["from_backup"])
        computer = await get_computer(source_id)
        if computer is None:
            raise MoveRefused("not_found")
        if not from_backup:
            await self._rest_computer(move, computer)
        async with self._machine_decision_lock(source_id) as acquired:
            if not acquired:
                raise ComputerBusyError("the computer is busy")
            computer = await get_computer(source_id)
            ref = str(computer["provider_ref"])
            binding = self._binding_from_computer("", computer)
            original = moved_original(computer)
            if target.get("back"):
                if original is None or original.get("gone"):
                    raise MoveRefused("nothing_kept")
            else:
                # Asked again: a server without the provider's key, or one
                # another change holds, moves nothing.
                self._kind_move_disk_guard(
                    {**computer, "resource_tier": target["resource_tier"]}, target["kind"]
                )
                await self._assert_ref_is_foreign(target["kind"], ref)
            # From the backup it is taken as it stands: a provider that does
            # not answer could not stop it either.
            standing = computer["status"] if from_backup else ComputerStatus.STOPPED
            if standing in (ComputerStatus.STARTING, ComputerStatus.STOPPING):
                raise ComputerBusyError("the computer is starting or stopping")
            async with self._replacement_claim(
                source_id, from_status=standing, sandbox_id=ref, release_on_success=True,
            ) as claim:
                gone = False
                if not from_backup:
                    async def last_pass(session: Session) -> None:
                        unsaved = await self._save_workspaces(move, computer, session)
                        unsaved += await self._too_large_there(move, unsaved)
                        if unsaved:
                            raise _ReadAgain(await self._report_again(move, unsaved))

                    gone = await self._back_up_stopped_sandbox(
                        binding, ref, disk_guard=None,
                        origin_workspace_id=computer.get("origin_workspace_id"),
                        user_id=user_id, back_up=last_pass,
                    )
                room = await self._room_for_move(move)
                if room is not None and room.short:
                    raise _ReadAgain(await self._report_again(move, []))
                async with self._going_back_to(computer, original if target.get("back") else None):
                    if target.get("back"):
                        await self._lay_on_kept_disk(computer, original)
                    left = {
                        **await self._leave_sandbox(computer, binding, gone=gone, settle=not from_backup),
                        "name": computer.get("name"),
                        "platform_secret_version": computer.get("platform_secret_version"),
                        "sized_by_owner": bool((computer.get("config") or {}).get(SIZED_BY_OWNER)),
                        # What its owner agreed to leave on it is on the move's row:
                        # this one is read with every message.
                        "move_id": str(move["move_id"]),
                        # Its disk may be ahead of the backup, by nobody knows what.
                        **({"unread_since": (move.get("report") or {}).get("backup_at") or _LONG_AGO}
                           if from_backup else {}),
                        # Until the start is over, for a move switched back.
                        **({"previous": original} if original else {}),
                    }
                    if not await switch_computer(
                        dict(move),
                        from_phase="moving", to_phase="starting",
                        expected_ref=ref, start_claim=claim.start_claim,
                        computer={
                            "kind": target["kind"],
                            # The new provider does not know the old name, so the
                            # next start builds there and restores the backup.
                            "provider_ref": original["provider_ref"] if target.get("back") else ref,
                            "resource_tier": target["resource_tier"],
                            "name": target.get("name") or computer.get("name"),
                            "platform_secret_version": (
                                original.get("platform_secret_version")
                                if target.get("back")
                                else computer.get("platform_secret_version")
                            ),
                            "config": {SIZED_BY_OWNER: True},
                        },
                        moved_from=left, keep=True,
                    ):
                        raise ComputerBusyError("it changed while being moved")
                claim.release_to = ComputerStatus.STOPPED
            if from_backup:
                try:
                    await asyncio.wait_for(self._settle_left_sandbox(binding, ref), _LEFT_REST_S)
                except Exception as e:  # noqa: BLE001 - it may be out of reach for good
                    logger.warning("Could not put sandbox %s to rest: %r", ref, e)
            try:
                await self._end_replaced_usage_run(source_id, ref)
            except Exception:
                # The switch has landed; the usage sweep ends the run later.
                logger.warning("Could not end the run of sandbox %s", ref, exc_info=True)
        logger.info(
            "Computer %s moved from %s to %s", source_id, computer["kind"], target["kind"]
        )
        await self._start_moved({**move, "phase": "starting"})

    async def _report_again(
        self, move: Mapping[str, Any], unsaved: list[dict[str, Any]]
    ) -> dict[str, Any]:
        """The report its owner read, with what the last pass found instead:
        the files they agreed to leave are still among those it could not save."""
        return {
            **(move.get("report") or {}),
            "unsaved": [*(move.get("skipped") or ()), *unsaved],
            **await self._fit(move),
        }

    async def _start_moved(self, move: Mapping[str, Any]) -> None:
        """Start the switched computer where it is now, or switch it back."""
        source_id = str(move["source_computer_id"])
        for attempt in range(1, _START_TRIES + 1):
            try:
                await self.start_computer(source_id)
                break
            except Exception as e:  # noqa: BLE001 - every failure ends the same way
                logger.warning(
                    "Computer %s did not start where it moved (try %d): %r", source_id, attempt, e
                )
                if attempt < _START_TRIES:
                    await asyncio.sleep(_START_AGAIN_AFTER_S)
                elif running_ref(await get_computer(source_id)) is None:
                    await self._switch_back(move)
                    return
                # Else a message that waited for it started it in between.
        computer = await get_computer(source_id) or {}
        previous = (moved_original(computer) or {}).get("previous")
        if previous:
            # Only now is the one before it past going back to. One it went
            # back to is the computer's own again, and is not given up.
            await give_up_moved_original({**computer, "config": {MOVED_FROM_KEY: previous}})
            await forget_previous_sandbox(source_id, str(previous["provider_ref"]))
        await update_computer_move(str(move["move_id"]), str(move["runner_id"]), "done")

    async def _switch_back(self, move: Mapping[str, Any]) -> None:
        """Put a computer that never came up where it went back on the sandbox
        it came from. One that did, if only for a while, may hold work the old
        disk lacks, so it stays, with the old one kept to move back to."""
        source_id = str(move["source_computer_id"])
        async with self._machine_decision_lock(source_id) as acquired:
            computer = await get_computer(source_id) if acquired else None
            original = (moved_original(computer) if computer else None) or {}
            unstarted = (
                original.get("provider_ref"),
                (original.get("previous") or {}).get("provider_ref"),
            )
            if (
                not original
                or original.get("gone")
                or computer["status"] not in (ComputerStatus.STOPPED, ComputerStatus.ERROR)
                or computer["provider_ref"] not in unstarted
                # A folder renamed or deleted since is where the old disk does
                # not have it, and one workspace would read another's files.
                or original["folders"] != await folders_of(source_id)
            ):
                raise MoveRefused("stayed_stopped")
            ref = str(computer["provider_ref"])
            async with self._replacement_claim(
                source_id, from_status=computer["status"], sandbox_id=ref,
                release_on_success=True,
            ) as claim:
                claim.release_to = ComputerStatus.STOPPED
                if not await switch_computer(
                    dict(move),
                    from_phase="starting", to_phase="failed",
                    expected_ref=ref, start_claim=claim.start_claim,
                    computer={
                        **{k: original.get(k) for k in (
                            "kind", "provider_ref", "resource_tier", "name",
                            "platform_secret_version",
                        )},
                        "config": {SIZED_BY_OWNER: original["sized_by_owner"]},
                    },
                    moved_from=original.get("previous"),
                    error={"code": "start_failed"},
                ):
                    raise MoveRefused("stayed_stopped")

    def _kept_binding(
        self, computer: Mapping[str, Any], original: Mapping[str, Any]
    ) -> tuple[Any, str]:
        binding = replace(
            self._binding_from_computer("", computer),
            kind=original["kind"], provider_ref=original["provider_ref"],
            resource_tier=original["resource_tier"],
        )
        return binding, str(original["provider_ref"])

    @contextlib.asynccontextmanager
    async def _going_back_to(
        self, computer: Mapping[str, Any], original: Optional[Mapping[str, Any]]
    ) -> AsyncIterator[None]:
        """Put the kept sandbox a failed move back opened to rest: the row does
        not name it until the switch, so nothing else would let go of the
        memory a paused one holds. Does nothing where ``original`` is None."""
        try:
            yield
        except BaseException:
            if original is not None:
                with contextlib.suppress(Exception):
                    await self._settle_left_sandbox(*self._kept_binding(computer, original))
            raise

    async def _lay_on_kept_disk(
        self, computer: Mapping[str, Any], original: Mapping[str, Any]
    ) -> None:
        """Bring the backup onto the sandbox an earlier move kept.

        Each folder takes the name it has now, loses what its workspace no
        longer has, and is laid over with the newest of the rest. Files the
        earlier move left behind stay, as do folders no backup holds. The
        sandbox is not the computer's until the switch, and every step here can
        run again, so a move that fails can be asked for again.
        """
        root = computer.get("root_dir") or DEFAULT_ROOT_DIR
        binding, ref = self._kept_binding(computer, original)
        try:
            async with self._stopped_sandbox_open(binding, ref) as session:
                await self._lay_backup(computer, original, session.sandbox, root)
        except SandboxGoneError as e:
            raise MoveRefused("nothing_kept") from e

    async def _lay_backup(
        self, computer: Mapping[str, Any], original: Mapping[str, Any], sandbox: Any, root: str
    ) -> None:
        computer_id = str(computer["computer_id"])
        now = await folders_of(computer_id)
        await set_kept_folders(
            sandbox.runtime, root, original["folders"], now, since=str(original["at"])
        )
        # None for one an operator's move left, which leaves no file behind.
        move_id = original.get("move_id")
        kept = _by_workspace(await files_left_by(move_id) if move_id else ())
        unread_since = (
            datetime.fromisoformat(original["unread_since"]).timestamp()
            if original.get("unread_since") else None
        )
        for workspace_id in await get_live_workspace_ids_for_computer(computer_id):
            if workspace_id not in now:
                continue
            layout = await self._project_layout(
                workspace_id, computer_id, dir_name=now[workspace_id], root=root
            )
            await clear_old_files(
                sandbox, layout, workspace_id, set(kept.get(workspace_id, ())),
                unread_since=unread_since,
            )
            laid = await restore_to_sandbox(
                workspace_id, sandbox, layout=layout,
                expected_sandbox_id=str(computer["provider_ref"]),
            )
            if laid["errors"]:
                raise RuntimeError(
                    f"{laid['errors']} file(s) of workspace {workspace_id} were not laid"
                )

    # The move of each workspace to a computer that is there.

    async def _move_across(self, move: Mapping[str, Any]) -> None:
        source_id, user_id = str(move["source_computer_id"]), str(move["user_id"])
        target_id = str(move["target_computer_id"])
        source = await get_computer(source_id)
        if source is None:
            raise MoveRefused("not_found")
        home = get_home_workspace_id(user_id)
        done = move.get("done_count") or 0
        if move.get("target"):
            # Built for this move: nothing leaves until it has started.
            try:
                await self.start_computer(target_id)
            except Exception as e:
                logger.warning("New computer %s did not start: %r", target_id, e)
                raise MoveRefused("start_failed") from e
        if not done and not move["from_backup"] and provider_class(source["kind"]).recreatable:
            await self._rest_computer(move, source)
        while True:
            here = await get_live_workspace_ids_for_computer(source_id, exclude_stand_in=True)
            left = [i for i in here if i != home]
            total = done + len(left) + bool(source["is_primary"])
            await self._note_progress(move, done, total)
            if not left:
                break
            await self._move_one(move, left[0], target_id)
            done += 1
        if source["is_primary"]:
            await self._move_one(move, home, target_id, make_primary=True)
            done += 1
        await update_computer_move(
            str(move["move_id"]), str(move["runner_id"]), "done", done_count=done,
        )

    async def _move_one(
        self, move: Mapping[str, Any], workspace_id: str, target_id: str,
        *, make_primary: bool = False,
    ) -> None:
        """Move one workspace by its own move, or Home as the primary changes."""
        user_id = str(move["user_id"])
        from_backup = bool(move["from_backup"])
        leaving = _by_workspace(move.get("skipped") or ()).get(workspace_id, set())
        name = await self._workspace_name(workspace_id)
        deadline = time.monotonic() + _STEP_WAIT_S
        saved_again = False
        while True:
            try:
                if make_primary:
                    step = await self._claim_home_move(
                        user_id, target_id, from_backup=from_backup, step_of=move
                    )
                else:
                    step = await claim_workspace_move(
                        user_id=user_id, workspace_id=workspace_id,
                        target_computer_id=target_id, from_backup=from_backup,
                        step_of=move,
                    )
                if step is not None and not await self._run_move(step, leaving=leaving):
                    raise MoveRefused("interrupted")
                return
            except MoveRefused as e:
                if e.code == "same_computer":
                    return
                e.workspace_name = e.workspace_name or name
                if e.code not in _STEP_WAITS_ON or time.monotonic() > deadline:
                    raise
            except ComputerBusyError:
                if time.monotonic() > deadline:
                    raise
            except BackupIncomplete as e:
                if saved_again or not e.unsaved or not any(retried(f) for f in e.unsaved):
                    if not e.unsaved:
                        raise
                    raise _ReadAgain(await self._report_again(
                        move, [_unsaved_entry(workspace_id, name, f) for f in e.unsaved]
                    )) from e
                saved_again = True
            await asyncio.sleep(_STEP_RETRY_S)

    async def reap_computer_moves(self) -> None:
        """Carry on or end the moves whose runner died, and let the sandboxes
        kept long enough go. Every worker runs this; a takeover hands each
        move to one of them."""
        try:
            while moves := await take_over_stale_computer_moves():
                for move in moves:
                    if move["phase"] == "backing_up" or (
                        move["phase"] == "moving" and switches_in_place(move)
                    ):
                        # Nothing had changed yet, and its owner may have moved on.
                        await update_computer_move(
                            str(move["move_id"]), str(move["runner_id"]), "failed",
                            error={"code": "interrupted"},
                        )
                    else:
                        await self.run_accepted_computer_move(move)
            await let_go_of_kept_sandboxes()
        except Exception:
            logger.exception("Computer move sweep failed")
