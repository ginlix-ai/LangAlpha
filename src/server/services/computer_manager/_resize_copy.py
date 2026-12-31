"""Seam: changing a computer's size by copying its disk.

One file of the ComputerManager split; see the package __init__.

Where the provider ``copies_disk``, a computer whose size changes gets a new
sandbox holding everything the old one's disk did, so the programs installed
on it, its caches and unpushed commits stay. To the start that follows it is a
stopped computer under a new id: nothing is rebuilt or restored. The strict
backup before it still runs, as for any replacement.

A copy that fails leaves the computer on its old sandbox. A rebuild from the
backup is no fallback for it: it would drop what this is for.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Any

from harness.core.sandbox import Sandbox
from harness.core.sandbox.runtime import DiskCopyTooLarge

from src.server.contracts.computer_errors import ComputerBusyError, DiskTooSmallError
from src.server.database import abandoned_sandboxes
from src.server.database.computer import (
    clear_computer_disk,
    get_computer,
    set_computer_resource_tier,
    touch_computer_starting,
    try_bind_computer_provider_ref,
)
from src.server.database.pool import get_db_connection
from src.server.database.sql_fences import StartClaim
from src.server.models.computer import ComputerStatus
from src.server.services.computer_manager._types import ComputerBinding
from src.server.services.platform_secret_rollout import certify_platform_secrets
from src.utils.concurrency import cancel_and_join

logger = logging.getLogger(__name__)

_GIB = 1024**3
# Well inside the sweep's RETRY_AFTER.
_HOLD_RENEW_S = 60.0


class ComputerResizeCopyMixin:
    async def _resize_by_copy(
        self,
        binding: ComputerBinding,
        old: str,
        *,
        tier: str,
        running: bool,
        claim_id: str,
        disk_guard: int | None,
        origin_workspace_id: Any,
        user_id: str | None,
        workspace_id: str | None,
    ) -> None:
        """Change the size of a computer that has sandbox *old*, with or
        without a workspace on it, and leave it as it was, running or stopped.

        ``binding`` carries the size *old* has.
        """
        computer_id = binding.computer_id
        session = (
            await self._assert_machine_is_replaceable(binding, old, workspace_id)
            if running
            else None
        )
        async with self._replacement_claim(
            computer_id,
            from_status=ComputerStatus.RUNNING if running else ComputerStatus.STOPPED,
            sandbox_id=old,
            release_on_success=not running,
        ) as claim:
            if running:
                await self._back_up_running_sandbox(
                    binding, session, old, disk_guard=disk_guard,
                    user_id=user_id, workspace_id=workspace_id,
                )
            elif await self._back_up_stopped_sandbox(
                binding, old, disk_guard=disk_guard,
                origin_workspace_id=origin_workspace_id, user_id=user_id,
            ):
                # Already gone, so there is nothing to copy: the next start
                # rebuilds it at the new size, as for any lost sandbox.
                await clear_computer_disk(computer_id, sandbox_id=old)
                return
            await self._assert_spec_claim_owned(computer_id, claim_id)
            await self._fold_usage_before_delete(computer_id)
            if not running:
                await self._swap_for_copy(
                    binding, old, tier=tier, claim_id=claim_id,
                    start_claim=claim.start_claim, rests=True,
                )
                return
            claim.release_to = ComputerStatus.STOPPED
            await self._retire_session_and_tasks(
                computer_id, session, reason="its sandbox is being copied"
            )
            try:
                row = await self._swap_for_copy(
                    binding, old, tier=tier, claim_id=claim_id,
                    start_claim=claim.start_claim, rests=False,
                )
            except Exception:
                await self._start_again(computer_id, old, claim.start_claim, user_id=user_id)
                raise
            await self._build_started_machine(
                {**row, "start_claim_id": claim.start_claim}, user_id=user_id
            )

    async def _start_again(
        self, computer_id: str, old: str, start_claim: StartClaim, *, user_id: str | None
    ) -> None:
        """Bring a computer back up on the sandbox a failed copy left stopped.
        Never raises: its next use starts it, and the copy's failure is the
        one to report."""
        try:
            if not await touch_computer_starting(computer_id, start_claim=start_claim):
                return
            row = await get_computer(computer_id)
            if row is not None and row.get("provider_ref") == old:
                await self._build_started_machine(
                    {**row, "start_claim_id": start_claim}, user_id=user_id
                )
        except Exception:
            logger.warning(
                "Computer %s stays stopped after a failed copy", computer_id, exc_info=True
            )

    async def _swap_for_copy(
        self,
        binding: ComputerBinding,
        old: str,
        *,
        tier: str,
        claim_id: str | None,
        start_claim: StartClaim,
        rests: bool,
    ) -> dict[str, Any]:
        """Put the computer on a copy of sandbox *old* at *tier*'s size, delete
        *old*, and return the row. The copy is left stopped where the computer
        ``rests``, and up for the caller to start on where it does not.

        The caller holds the computer at 'starting' with ``start_claim``. The
        row names one of the two sandboxes throughout, and the other is the
        abandoned-sandbox sweep's from the moment it exists: whatever ends
        this, a killed process included, nothing is left behind. So a copy
        that is not taken is not deleted here, where the row could only be
        read, and not a bind still landing.

        ``claim_id`` is the size change's own claim, which has written the tier
        already. A start that takes a lapsed size back passes None, and the
        tier lands with the copy.
        """
        computer_id, kind = binding.computer_id, binding.kind
        sandbox = Sandbox(
            self._core_config_for(binding), resource_tier=tier, computer_id=computer_id
        )
        try:
            async with (
                self._computer_start_heartbeat(computer_id, start_claim),
                _held_for_sweep(kind) as hold,
            ):
                try:
                    copy = await sandbox.create_copy_of(old, tier=tier, on_created=hold)
                except DiskCopyTooLarge as e:
                    raise DiskTooSmallError(
                        f"Cannot downgrade: what is on this computer "
                        f"({e.need_bytes / _GIB:.1f} GiB, installed programs included) "
                        f"does not fit the smaller disk "
                        f"({e.free_bytes / _GIB:.1f} GiB free). Free up space first."
                    ) from e
                secret_version = await certify_platform_secrets(
                    sandbox.config, runtime=copy, kind=kind
                )
                if rests:
                    await copy.stop(force=True)
            if claim_id is not None:
                await self._assert_spec_claim_owned(computer_id, claim_id)
            async with get_db_connection() as conn, conn.transaction():
                row = await try_bind_computer_provider_ref(
                    computer_id,
                    provider_ref=copy.id,
                    expected_previous_provider_ref=old,
                    platform_secret_version=secret_version,
                    built_tier=tier,
                    start_claim=start_claim,
                    keeps_start=True,
                    conn=conn,
                )
                if row is None or not await abandoned_sandboxes.release(
                    kind, copy.id, conn=conn
                ):
                    raise ComputerBusyError(
                        "This computer changed while its size was changing; retry"
                    )
                if claim_id is None:
                    await set_computer_resource_tier(computer_id, tier, conn=conn)
                await abandoned_sandboxes.record(
                    kind, old, "replaced by its copy at another size", conn=conn
                )
        finally:
            await sandbox.close()
        logger.info(
            "Computer %s moved from sandbox %s to its copy %s at tier %r",
            computer_id, old, copy.id, tier,
        )
        try:
            await self._destroy_sandbox(old, binding=binding)
            await self._end_replaced_usage_run(computer_id, old)
            await abandoned_sandboxes.drop(kind, old)
        except Exception:
            logger.warning(
                "Could not delete sandbox %s, replaced by its copy; the sweep will",
                old, exc_info=True,
            )
        return row


@asynccontextmanager
async def _held_for_sweep(kind: str):
    """Yields a call that puts a sandbox being made in the sweep's hands,
    which it leaves alone for as long as this runs and a while after."""
    held: list[str] = []

    async def hold(ref: str) -> None:
        await abandoned_sandboxes.hold(kind, ref, "a size change that did not finish")
        held.append(ref)

    async def keep() -> None:
        while True:
            await asyncio.sleep(_HOLD_RENEW_S)
            for ref in held:
                try:
                    await abandoned_sandboxes.renew(kind, ref)
                except Exception as e:
                    logger.warning("Could not renew the hold on sandbox %s: %s", ref, e)

    task = asyncio.create_task(keep())
    try:
        yield hold
    finally:
        await cancel_and_join(task)
