"""What the run of a move needs, a workspace's or a whole computer's.

One file of the ComputerManager split; see the package __init__.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Awaitable, Callable, Mapping, Optional

from src.server.contracts.computer_errors import ComputerBusyError
from src.server.database.computer import update_computer_activity
from src.server.database.sql_fences import MOVE_HEARTBEAT_SECONDS
from src.server.database.workspace_folders import (
    hold_workspace_folder,
    workspace_folders_lock,
)
from src.server.models.computer import ComputerStatus

logger = logging.getLogger(__name__)

# How long setting the folder aside waits for a short holder to let it go,
# such as the backup that runs after every turn, before the move fails busy.
_FOLDER_HOLD_WAIT_S = 30
_FOLDER_HOLD_RETRY_S = 0.5


@asynccontextmanager
async def folder_held(computer_id: str, workspace_id: str) -> AsyncIterator[Any]:
    """The computer's folder lock with this workspace's folder held.

    Both are taken only when free, as a settle takes them, but a move does not
    come back later as a settle does: it would fail a user who moved right
    after a turn, while that turn's backup still reads the folder. So it waits
    a while, letting the folder lock go between tries so a settle can run.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _FOLDER_HOLD_WAIT_S
    while True:
        async with workspace_folders_lock(computer_id) as conn:
            if conn is None:
                busy = "the folder lock is busy"
            elif await hold_workspace_folder(conn, workspace_id):
                yield conn
                return
            else:
                busy = "a file change holds the folder"
        if loop.time() >= deadline:
            raise ComputerBusyError(busy)
        await asyncio.sleep(_FOLDER_HOLD_RETRY_S)


def running_ref(computer: Optional[Mapping[str, Any]]) -> Optional[str]:
    """The sandbox to reach, only while the computer is running one."""
    if computer is None or computer.get("status") != ComputerStatus.RUNNING:
        return None
    return str(computer["provider_ref"]) if computer.get("provider_ref") else None


class MoveRunMixin:
    """The hold a running move keeps on its row and its source computer."""

    move_heartbeat_s: float = MOVE_HEARTBEAT_SECONDS

    @asynccontextmanager
    async def _move_heartbeat(
        self,
        move_id: str,
        runner_id: str,
        source_id: str,
        renew_row: Callable[[str, str], Awaitable[bool]],
    ) -> AsyncIterator[asyncio.Event]:
        """Keep the move's row fresh and its source computer awake while it runs.

        The idle sweep reads the computer's activity stamp, and a stop between
        the backup and the commit would leave nothing to put the folder back
        on. Stops once the row no longer answers to this runner, and sets the
        event it yields.
        """
        lost = asyncio.Event()

        async def renew() -> None:
            while True:
                try:
                    await update_computer_activity(source_id)
                except Exception as e:
                    logger.warning("Could not keep computer %s awake: %s", source_id, e)
                await asyncio.sleep(self.move_heartbeat_s)
                try:
                    if not await renew_row(move_id, runner_id):
                        logger.warning("Move %s is no longer this runner's", move_id)
                        lost.set()
                        return
                except Exception as e:
                    logger.warning("Could not renew move %s: %s", move_id, e)

        task = asyncio.create_task(renew())
        try:
            yield lost
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    @staticmethod
    async def _unless_lost(work: Awaitable[Any], lost: asyncio.Event) -> bool:
        """Await ``work``; False, with it cancelled, once the move stops being ours.

        A cancelled move learns of it at its next write to the row, and a
        backup can run for minutes holding the source's decision lock, which a
        new move or a spec change there would wait on.
        """
        task = asyncio.ensure_future(work)
        waiter = asyncio.ensure_future(lost.wait())
        try:
            await asyncio.wait({task, waiter}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for pending in (task, waiter):
                if not pending.done():
                    pending.cancel()
            await asyncio.gather(task, waiter, return_exceptions=True)
        if task.cancelled():
            return False
        task.result()
        return True
