"""Repairing an ssh computer that will not start: a reinstall or a reconnect.

Both change what a start reads (the machine's folder, the computer's root, or
its target), so each runs only on a computer that is down, under its decision
lock, re-read under that lock and fenced on what was decided. A machine found
up is stopped first under that lock, since its owner has no stop to ask for.
The route's start (``start``) is claimed under that lock too: the
connection's status writes yield to it, so a machine whose tunnel is up is not
brought back to running between the repair and the start that must run on it.
"""

import asyncio
import logging
from typing import Any, Awaitable, Callable, Dict, Optional, Tuple

from harness.config.core import SSHConfig
from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from src.server.database.runtime_upgrade import pending
from src.server.database.computer import clear_computer_start_failure, get_computer, update_ssh_runtime
from src.server.database.computer_root import move_computer_root, repoint_computer_machine
from src.server.database.workspace_folders import workspace_folders_lock
from src.server.models.computer import (
    CLAIMABLE_FOR_START,
    ComputerSSHReconnectTarget,
    ComputerStatus,
)
from src.server.models.computer_ssh import ComputerSSHInstallation
from src.server.contracts.computer_errors import ComputerRepairRefused
from src.server.services.computer_manager._lifecycle import ComputerHasWork
from src.server.services.computer_usage.causes import computer_cause
from src.server.services.own_machine_status import mark_away
from src.server.services.ssh_computer_repair import (
    RepairWaitingForWork,
    check_new_root,
    check_repairable,
    folder_owner,
    plan_reconnect,
    take_back_folder,
)
from src.server.services.ssh_computers import renew_pairing_tunnel
from src.server.services.windows_start import is_windows, starts_with_windows

logger = logging.getLogger(__name__)

_BUSY = "This computer changed while it was being repaired. Try again."

#: The repaired computer's start, claimed before the decision lock is let go.
RepairStart = Callable[[], Awaitable[Any]]


def _same_machine_row(decided: Dict[str, Any], fresh: Dict[str, Any]) -> bool:
    return decided.get("root_dir") == fresh.get("root_dir") and (
        decided.get("provider_config") or {}
    ) == (fresh.get("provider_config") or {})


class ComputerRepairMixin:
    async def _ssh_runtime(self, computer: dict):
        binding = self._binding_from_computer("", computer)
        if binding.kind != "ssh" or not binding.provider_ref:
            raise ComputerRepairRefused("not_stopped", "Start this SSH computer first.")
        return await self._provider_for(binding).get(binding.provider_ref)

    async def ssh_system_dependencies(self, computer: dict) -> bytes | None:
        runtime = await self._ssh_runtime(computer)
        return await runtime.system_dependencies()

    async def ssh_runtime_details(self, computer: dict) -> dict:
        runtime = await self._ssh_runtime(computer)
        return await runtime.runtime_details()

    async def preview_ssh_runtime(self, computer: dict, options: tuple) -> dict:
        runtime = await self._ssh_runtime(computer)
        return await runtime.preview_install(options)

    async def check_ssh_runtime(self, computer: dict) -> ComputerSSHInstallation:
        runtime = await self._ssh_runtime(computer)
        check = runtime.check_installation(self.config.to_core_config().config_file_dir)
        if not is_windows(computer):
            return ComputerSSHInstallation(**await check, automatic_start=None)
        health, starts = await asyncio.gather(check, starts_with_windows(runtime))
        return ComputerSSHInstallation(**health, automatic_start=starts)

    async def turn_on_automatic_start(self, computer: dict) -> bool | None:
        return await starts_with_windows(await self._ssh_runtime(computer), turn_on=True)

    async def repair_ssh_runtime(self, decided: dict, *, start: RepairStart) -> None:
        """Restart in place with a fresh runtime and the same profile and consent."""
        computer_id = str(decided["computer_id"])
        async with self._machine_decision_lock(computer_id) as locked:
            if not locked:
                raise ComputerRepairRefused("busy", _BUSY)
            if pending(decided):
                raise ComputerRepairRefused("busy", _BUSY)
            fresh = await self._repair_row(computer_id, decided)
            try:
                runtime = await self._ssh_runtime(fresh)
                await runtime.request_repair()
                await self._forget_machine_handles(computer_id, "repairing Python environment")
            except BaseException:
                if decided["status"] == ComputerStatus.RUNNING:
                    try:
                        await start()
                    except Exception:
                        logger.exception("Could not restart %s after failed repair", computer_id)
                raise
            await start()

    async def prepare_ssh_upgrade(self, row: dict, options: tuple, *, operation: str) -> None:
        runtime = await self._ssh_runtime(row)
        await runtime.prepare_upgrade(options, operation=operation)

    async def upgrade_ssh_runtime(self, decided: dict, *, start: RepairStart, options: tuple = ()) -> None:
        """Switch to the prepared runtime under the same lock as a repair."""
        computer_id = str(decided["computer_id"])
        online = decided["status"] == ComputerStatus.RUNNING
        before = (decided.get("provider_config") or {}).get("runtime_options", [])
        choice = {"runtime_profile": "minimal" if options else "full"}
        if before or options:
            choice["runtime_options"] = list(options)
        if options and ((not online and not pending(decided)) or not set(before) < set(options)):
            raise ComputerRepairRefused("busy", "Refresh the running computer before adding packages.")
        async with self._machine_decision_lock(computer_id) as locked:
            if not locked:
                raise ComputerRepairRefused("busy", _BUSY)
            fresh = await self._repair_row(computer_id, decided, require_running=online, upgrade=True)
            updated = await update_ssh_runtime(
                computer_id,
                user_id=str(decided["user_id"]),
                expected=fresh["provider_config"],
                choice=choice,
                decision_locked=True,
            )
            if updated is None:
                raise ComputerRepairRefused("busy", _BUSY)
            try:
                await self._forget_machine_handles(computer_id, "upgraded Python environment")
                await start()
            except BaseException:
                # The worker owns retry and rollback for a durable switch.
                # Cancellation leaves the marker for its successor.
                if pending(decided):
                    raise
                # No claim may have been acquired. Once claimed, its owner
                # alone settles the upgrade and this stopped-only CAS misses.
                try:
                    await update_ssh_runtime(
                        computer_id, user_id=str(decided["user_id"]),
                        expected=updated["provider_config"],
                        choice={"runtime_profile": "minimal", "runtime_options": before},
                        decision_locked=True,
                    )
                except Exception:
                    logger.exception("Could not restore Minimal for computer %s", computer_id)
                raise

    async def _repair_row(self, computer_id: str, decided: Dict[str, Any], *, require_running: bool = False, upgrade: bool = False) -> Dict[str, Any]:
        """The row again under the decision lock, stopped first when the
        repair found the machine up, and refused if it moved since the dial
        was decided on it or is still not down."""
        fresh = check_repairable(await get_computer(computer_id))
        if pending(fresh) and not upgrade:
            raise ComputerRepairRefused("busy", _BUSY)
        if require_running and fresh["status"] != ComputerStatus.RUNNING:
            raise ComputerRepairRefused("busy", _BUSY)
        if not _same_machine_row(decided, fresh) or pending(decided) != pending(fresh):
            raise ComputerRepairRefused("busy", _BUSY)
        if fresh["status"] in CLAIMABLE_FOR_START:
            # A machine its connection stopped is stopped with its turns still
            # running, and they would go on in the folder this moves.
            if await self._machine_has_active_tasks(computer_id):
                raise RepairWaitingForWork()
            return fresh
        await self._stop_for_repair(computer_id, fresh["status"])
        fresh = check_repairable(await get_computer(computer_id))
        if fresh["status"] not in CLAIMABLE_FOR_START:
            # The stop gained work, or a start won the row meanwhile.
            raise RepairWaitingForWork()
        if not _same_machine_row(decided, fresh) or pending(decided) != pending(fresh):
            raise ComputerRepairRefused("busy", _BUSY)
        return fresh

    async def _stop_for_repair(self, computer_id: str, status: str) -> None:
        """Stop a machine of the owner's that a repair found up, since nothing
        else will: its owner has no stop, and its connection may keep it up.

        Under the decision lock, which the connection's status writes yield
        to, so the machine is not brought back before the repair lands.
        """
        with computer_cause("repair"):
            if status == ComputerStatus.ERROR:
                # Nothing runs on an errored computer to tear down; whatever
                # a worker still holds of it is forgotten after the repair.
                await mark_away(computer_id, expected=ComputerStatus.ERROR, cause="repair")
                return
            try:
                await self.stop_computer(computer_id)
            except ComputerHasWork as e:
                raise RepairWaitingForWork() from e

    async def _forget_machine_handles(self, computer_id: str, reason: str) -> None:
        """Drop what this worker holds of the computer's old folder or target.

        Another worker's handle is caught by the identity check of its next
        acquisition, which compares the session's root and target with the
        row's. A new target is a new pool key, so no connection made to the
        old one is reused.
        """
        await self.retire_computer_session_if_present(computer_id, reason=reason)

    async def _take_back_after_repair(
        self,
        computer: Dict[str, Any],
        owner: str,
        *,
        settings: SSHConfig,
        forget_restores: bool = False,
    ) -> None:
        """Clear *owner* from a folder the computer was just moved or pointed
        to. The repair is saved by then, so a refusal is left to the start it
        schedules, which records it with the reinstall that takes the folder
        back."""
        try:
            await take_back_folder(
                computer, owner, settings=settings, forget_restores=forget_restores
            )
        except (ComputerRepairRefused, SSHConnectError) as e:
            logger.warning(
                "Could not take the folder of computer %s from computer %s: %s",
                computer["computer_id"],
                owner,
                e,
            )

    async def reinstall_computer(
        self,
        computer_id: str,
        *,
        folder: str,
        root_dir: Optional[str],
        settings: SSHConfig,
        take_over: Optional[str] = None,
        take_over_unfinished: bool = False,
        start: Optional[RepairStart] = None,
    ) -> Dict[str, Any]:
        """Give a computer a folder it may have, and answer its row.

        ``take_back`` clears the computer whose mark is on its folder from the
        machine, which must be *take_over*, the one its owner was shown, and
        with *take_over_unfinished* still one whose setup never finished; a
        folder with no other mark is left as it is, for the start to claim.
        ``new`` moves it to *root_dir*, where each workspace's files are
        restored from its backup, then clears *take_over* from that folder
        when its mark is there.

        Raises:
            ComputerRepairRefused: The computer cannot be repaired now, or
                the folder cannot be its.
            SSHConnectError: The machine refused or did not answer.
        """
        decided = check_repairable(await get_computer(computer_id))
        if folder == "take_back":
            owner = await folder_owner(decided, settings=settings)
            if owner is not None and owner != take_over:
                # Marked anew since its owner was shown the failure: clearing
                # a computer they never saw is theirs to choose.
                raise ComputerRepairRefused(
                    "folder_marked",
                    "Another computer marked this folder since the start "
                    "failed. Check which one before you take the folder back.",
                    owner=owner,
                )
            async with self._machine_decision_lock(computer_id) as locked:
                if not locked:
                    raise ComputerRepairRefused("busy", _BUSY)
                fresh = await self._repair_row(computer_id, decided)
                if owner is not None:
                    await take_back_folder(
                        fresh,
                        owner,
                        settings=settings,
                        unfinished_only=take_over_unfinished,
                    )
                    logger.info(
                        "Took the folder of computer %s back from computer %s",
                        computer_id,
                        owner,
                    )
                await clear_computer_start_failure(computer_id)
                await self._forget_machine_handles(computer_id, "reinstalled")
                if start is not None:
                    await start()
            return await get_computer(computer_id) or fresh

        assert root_dir is not None
        checked = await check_new_root(
            decided, root_dir, settings=settings, take_over=take_over
        )
        new_root = checked.root_dir
        async with self._machine_decision_lock(computer_id) as locked:
            if not locked:
                raise ComputerRepairRefused("busy", _BUSY)
            fresh = await self._repair_row(computer_id, decided)
            async with workspace_folders_lock(computer_id) as folders:
                if folders is None:
                    raise ComputerRepairRefused("busy", _BUSY)
                moved = await move_computer_root(
                    computer_id, old_root=fresh["root_dir"], new_root=new_root
                )
            if moved is None:
                raise ComputerRepairRefused("busy", _BUSY)
            if checked.take_over is not None:
                # After the move, so a move refused leaves the other computer
                # as it was; a take-over refused here is the start's failure.
                await self._take_back_after_repair(
                    moved, checked.take_over, settings=settings, forget_restores=True
                )
            logger.info(
                "Moved computer %s from %s to %s",
                computer_id,
                fresh["root_dir"],
                new_root,
            )
            await self._forget_machine_handles(computer_id, "moved to a new folder")
            # The mount names the old root; a stopped computer holds no token,
            # but one a failed start left behind would serve files from there.
            await self._revoke_livefs(computer_id)
            if start is not None:
                await start()
        return moved

    async def reconnect_computer(
        self,
        computer_id: str,
        machine: ComputerSSHReconnectTarget,
        *,
        settings: SSHConfig,
        start: Optional[RepairStart] = None,
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """Point a computer at its machine as a pairing reached it again.

        With ``machine.take_over`` naming the computer whose mark is on the
        folder, that computer is cleared through the new target once it is
        saved: the old target may no longer reach the machine, and the new
        pairing would be left with no computer naming it. Answers the row
        after and the row before, whose tunnel the route releases when
        nothing names it any more.

        Raises:
            ComputerRepairRefused: The computer cannot be repaired now, or
                its folder there is another computer's.
            SSHConnectError: The machine refused, did not answer, or its
                tunnel is not the caller's.
            SSHDialBudgetExceeded: As for a probe.
        """
        decided = check_repairable(await get_computer(computer_id))
        plan = await plan_reconnect(
            decided, machine, settings=settings, take_over=machine.take_over
        )
        updated: Optional[Dict[str, Any]] = None
        forgotten = False
        try:
            async with self._machine_decision_lock(computer_id) as locked:
                if not locked:
                    raise ComputerRepairRefused("busy", _BUSY)
                fresh = await self._repair_row(computer_id, decided)
                await renew_pairing_tunnel(
                    str(fresh["user_id"]), plan.tunnel_id, computer_id=computer_id
                )
                updated = await repoint_computer_machine(
                    computer_id,
                    provider_config=plan.provider_config,
                    expected_provider_config=fresh.get("provider_config") or {},
                    moved=plan.moved,
                )
                if updated is None:
                    raise ComputerRepairRefused("busy", _BUSY)
                logger.info(
                    "Reconnected computer %s to %s@%s%s%s",
                    computer_id,
                    machine.username,
                    machine.host,
                    f" through tunnel {machine.tunnel_id[:8]}"
                    if machine.tunnel_id
                    else "",
                    ", a machine it was not on" if plan.moved else "",
                )
                if plan.moved:
                    # The mount and the folders it named are on the old machine.
                    await self._revoke_livefs(computer_id)
                if plan.take_over is not None:
                    # A machine it was not on is a folder it never worked in,
                    # whose restore markers vouch for the other computer's files.
                    await self._take_back_after_repair(
                        updated,
                        plan.take_over,
                        settings=settings,
                        forget_restores=plan.moved,
                    )
                await self._forget_machine_handles(computer_id, "reconnected")
                forgotten = True
                if start is not None:
                    await start()
        finally:
            if updated is not None and not forgotten:
                await self._forget_machine_handles(computer_id, "reconnected")
        return updated, fresh
