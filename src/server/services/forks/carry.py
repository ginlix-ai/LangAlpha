"""What a fork's first turn carries over that the fork could not.

The fork is made on the server, where no computer need be awake, so what
lives on the computer (the scratchpad folder) goes at the fork's first turn,
which has the computer. That turn's row also tells the agent it is in a fork,
and the fork is titled after its first message.

The fork's first turn, whatever it starts from (the cut, or an edit or a
regenerate of that first turn), claims the carry once by stamping
``carried_at`` in the lineage, so a later edit back to the cut states and
copies nothing again, and work done to the thread before any message (a
model switch's hand-off, a compaction) does not hide its first turn. A first
turn that fails after the claim keeps what it copied but not its notice. The
title is apart from the claim: the first turn with words in it retitles the
fork, a regenerate before it having none to title by.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import shlex
from dataclasses import dataclass
from typing import Any, Optional

from harness.agent.middleware.runtime_context.turn_context import ForkNotice, TurnContext
from harness.core.paths import WorkspaceLayout
from src.server.database import thread_fork
from src.server.services.forks.model import ForkLineage
from src.server.utils.checkpoint_helpers import FORK_ROOT_CHECKPOINT_ID
from src.utils.cache.redis_cache import get_cache_client

logger = logging.getLogger(__name__)

#: The copy script's exit when the source has no scratchpad folder.
_NOTHING_TO_COPY = 3
#: The first token waits on the copy; a folder slower than this to copy
#: starts the fork without it.
_COPY_TIMEOUT_S = 20
#: How long a title call keeps the next message from making its own. Past the
#: call's length, so one that fails, or whose worker dies, is tried again.
_TITLE_LOCK_MS = 60_000
#: The same once it gave a title: one that comes out as the source's leaves
#: the fork looking untitled.
_TITLED_MS = 24 * 3600 * 1000


@dataclass(frozen=True)
class ForkTurnStart:
    """What a fork's turn still owes it: the carry, on its first turn, and the
    title, until a message retitles it. Nothing on any other thread."""

    lineage: Optional[ForkLineage] = None
    #: The carry is unclaimed.
    carry: bool = False
    #: The turn starts on the state the fork was made with, which the notice
    #: speaks of; false for a fork made with none and for a turn started
    #: from the empty root.
    on_copied_history: bool = False
    #: The fork still has the title it was made with.
    retitle: bool = False

    @classmethod
    def read(cls, lineage: Optional[ForkLineage], request: Any, title: Optional[str]) -> ForkTurnStart:
        if lineage is None or request.hitl_response:
            return cls()
        return cls(
            lineage,
            carry=lineage.carried_at is None,
            on_copied_history=lineage.checkpoint_id is not None
            and request.checkpoint_id != FORK_ROOT_CHECKPOINT_ID,
            retitle=lineage.kind != "side_chat" and title == lineage.title,
        )

    async def begin(
        self,
        turn_context: TurnContext,
        *,
        sandbox: Any,
        layout: Optional[WorkspaceLayout],
        scratchpad: bool,
        thread_id: str,
        user_id: str,
        message: str,
        timezone: Optional[str],
        reply_model: Optional[str] = None,
    ) -> TurnContext:
        """Retitle the fork, claim the carry, seed the scratchpad (the user's
        ``scratchpad`` feature on, and the source still theirs to read) and
        return the turn context with the notice stating what was carried.
        Never fails the turn."""
        lineage = self.lineage
        if lineage is None:
            return turn_context
        if self.retitle and message.strip() and await _titling(thread_id):
            _retitle(
                lineage, thread_id=thread_id, user_id=user_id, message=message, timezone=timezone,
                reply_model=reply_model,
            )
        if not self.carry or not await _claim(thread_id):
            return turn_context
        if lineage.kind == "side_chat":
            return dataclasses.replace(
                turn_context,
                forked=ForkNotice(tasks_copied=False, scratchpad_copied=False, side_chat=True),
            )
        if not self.on_copied_history:
            return turn_context
        copied = bool(
            scratchpad
            and lineage.copy_scratchpad
            and sandbox is not None
            and layout is not None
            and await _can_read(lineage.thread_id, user_id)
            and await _copy_scratchpad(sandbox, layout, lineage.thread_id, thread_id)
        )
        notice = ForkNotice(tasks_copied=lineage.tasks > 0, scratchpad_copied=copied)
        return dataclasses.replace(turn_context, forked=notice)


def _title_lock_key(thread_id: str) -> str:
    return f"fork_title:{thread_id}"


async def _titling(thread_id: str) -> bool:
    """Whether this turn is the one to title the fork, so that no message
    after it pays for another title."""
    lock = await get_cache_client().acquire_lock(_title_lock_key(thread_id), "1", _TITLE_LOCK_MS)
    return lock is True


async def _claim(thread_id: str) -> bool:
    try:
        return await thread_fork.claim_carry(thread_id)
    except Exception:
        logger.warning("[fork] carry claim failed thread=%s", thread_id, exc_info=True)
        return False


async def _can_read(source_id: str, user_id: str) -> bool:
    """Whether the source is still the sender's to read: in a shared
    workspace its starter may have made it private since the fork."""
    from src.server.services.shared_workspaces.access import thread_access

    try:
        await thread_access(source_id, user_id)
        return True
    except Exception:
        logger.info("[fork] source no longer readable, scratchpad not copied source=%s", source_id)
        return False


async def _copy_scratchpad(sandbox: Any, layout: WorkspaceLayout, source_id: str, thread_id: str) -> bool:
    """Copy the source's scratchpad folder into the fork's, keeping any file
    the fork's already has. True when there was a folder and it was copied."""
    if source_id[:8] == thread_id[:8]:
        return False
    src = shlex.quote(layout.join(WorkspaceLayout.scratchpad_subdir(source_id[:8])))
    dst = shlex.quote(layout.join(WorkspaceLayout.scratchpad_subdir(thread_id[:8])))
    script = f"[ -d {src} ] || exit {_NOTHING_TO_COPY}; mkdir -p {dst} && cp -Rpn {src}/. {dst}/"
    try:
        result = await sandbox.execute_bash_command(script, timeout=_COPY_TIMEOUT_S)
    except Exception:
        logger.warning("[fork] scratchpad copy failed thread=%s", thread_id, exc_info=True)
        return False
    code = (result or {}).get("exit_code")
    if code not in (0, _NOTHING_TO_COPY):
        logger.warning("[fork] scratchpad copy failed thread=%s result=%s", thread_id, result)
    return code == 0


def _retitle(
    lineage: ForkLineage, *, thread_id: str, user_id: str, message: str, timezone: Optional[str],
    reply_model: Optional[str] = None,
) -> None:
    """Title the fork after its first message, as a new thread is titled
    after its first. Swapped only against the title the fork was made with,
    so a rename by the user, or an earlier retitle, wins."""
    from src.server.services.runs.coordinator import spawn_protected
    from src.server.services.thread_title import schedule_title_generation

    titling = schedule_title_generation(
        thread_id=thread_id,
        user_id=user_id,
        first_query=message,
        expected_title=lineage.title,
        timezone=timezone,
        reply_model=reply_model,
    )
    if titling is not None:
        spawn_protected(_titled(thread_id, titling), f"fork-titled-{thread_id}")


async def _titled(thread_id: str, titling: asyncio.Task[tuple[Optional[str], bool]]) -> None:
    _, generated = await titling
    if generated:
        await get_cache_client().extend_lock(_title_lock_key(thread_id), "1", _TITLED_MS)
