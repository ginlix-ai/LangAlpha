"""Remove abandoned side chats with the same fence as a user's delete."""

import logging
from typing import Any

from src.server.database import thread_fork
from src.server.services import pending_work
from src.server.services.commands.control import delete_thread_ending_commands
from src.server.services.sweep_loop import JitteredSweeper
from src.server.services.thread_delete import thread_deleted
from src.server.services.thread_mutation import MutationConflict

logger = logging.getLogger(__name__)


class _StillKept(Exception):
    pass


async def _discard(thread_id: str) -> None:
    owner = None

    async def check(conn: Any) -> None:
        nonlocal owner
        owner = await thread_fork.abandoned_owner(thread_id, conn)
        if owner is None:
            raise _StillKept
        await pending_work.thread_deleted(thread_id, conn=conn)

    await delete_thread_ending_commands(thread_id, before_delete=check)
    assert owner is not None
    workspace_id, author = owner
    await thread_deleted(
        user_id=author,
        thread_id=thread_id,
        workspace_id=workspace_id,
        private_to=author,
    )


class SideChatSweeper(JitteredSweeper):
    name = "SideChatSweeper"
    interval = 3600

    async def sweep_once(self) -> None:
        for thread_id in await thread_fork.abandoned_side_chats():
            try:
                await _discard(thread_id)
            except (MutationConflict, _StillKept):
                continue
            except Exception:
                logger.exception("Could not discard abandoned side chat %s", thread_id)
