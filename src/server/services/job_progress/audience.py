"""Who a job's progress events go to, read at most every ``AUDIENCE_TTL_S``.

A job's events go to its user, or, in a shared workspace, to its
organization's channel, where ``SharedFeed`` passes each to the members who
reach the thread (``private_to``, the member's reach). Progress can come
every second per job, so the organization a workspace is shared with and a
thread's private starter are each read once per ``AUDIENCE_TTL_S``, as the
shared feed reads a member's reach: sharing, unsharing or making a thread
private reaches the events within that. In a shared workspace a thread that
is gone fails closed: its events go to nobody, never to the whole
organization. A personal workspace's events go to the owner's channel
without a read of the thread, so a deleted thread's reach its owner alone.
A read that fails or takes longer than ``AUDIENCE_READ_S`` fails closed too
(``AudienceUnread``):
the job's user may be a member removed since, whom only the organization's
channel would filter out. Execution
context of one follower or one end, never consulted as truth.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Callable, Dict, Optional, Tuple

from harness.agent.host import JobAddress

from src.server.ports.thread_lifecycle_feed import PRIVATE_TO_KEY, event_route
from src.server.services.job_progress.snapshot import Route

logger = logging.getLogger(__name__)

#: How stale an organization or a thread's starter may be when an event is
#: routed by it; the shared feed's progress reach is as old at most.
AUDIENCE_TTL_S = 5.0

#: The longest one read of who may see a job's events may take. A read
#: past it is a read that failed: a flush waits for its audience under the
#: job's lock, and a follower's close waits for that flush, so a query that
#: hangs (a dead connection the pool handed out) would hold the follower's
#: stop and its lease with it.
AUDIENCE_READ_S = 3.0

#: Read failed: who may see the event is not known.
_UNREAD = object()


class AudienceUnread(Exception):
    """Who may see a job's events could not be read: its event goes to
    nobody now, and its sender tries again or leaves it to the reads."""


class Audience:
    """The routes of one follower's (or one end's) events."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._orgs: Dict[str, Tuple[float, Optional[str]]] = {}
        self._threads: Dict[str, Tuple[float, bool, Optional[str]]] = {}

    async def route(self, address: JobAddress, event: Dict[str, Any]) -> Optional[Route]:
        """Where ``event`` about the job goes, and as what; None for nobody:
        no thread to name, or a shared workspace's thread that is gone (a
        personal workspace's goes to its owner, the thread unread).

        Raises:
            AudienceUnread: the workspace's organization, or a shared
                thread's row, could not be read. The user's own channel is
                no fallback: it has no reach filter, and the user may be a
                member removed since.
        """
        if not address.thread_id:
            return None
        org = await self._org(address.workspace_id)
        if org is _UNREAD:
            raise AudienceUnread(f"organization of workspace {address.workspace_id}")
        if not org:
            return await event_route(address.user_id, event)
        thread = await self._thread(address.thread_id)
        if thread is None:
            raise AudienceUnread(f"thread {address.thread_id}")
        found, starter = thread
        if not found:
            return None
        if starter is not None:
            event = {**event, PRIVATE_TO_KEY: starter}
        return await event_route(address.user_id, event, shared_org=org, addressed=True)

    async def _org(self, workspace_id: Optional[str]) -> Any:
        from src.server.services.shared_workspaces.access import shared_org_of

        key = workspace_id or ""
        now = self._clock()
        held = self._orgs.get(key)
        if held is not None and now - held[0] < AUDIENCE_TTL_S:
            return held[1]
        try:
            async with asyncio.timeout(AUDIENCE_READ_S):
                org = await shared_org_of(workspace_id)
        except Exception as e:  # noqa: BLE001 - its caller fails closed
            logger.debug(f"[PROGRESS] shared org of {key} unread: {e}")
            return _UNREAD
        self._orgs[key] = (now, org)
        return org

    async def _thread(self, thread_id: str) -> Optional[Tuple[bool, Optional[str]]]:
        from src.server.database.conversation.thread_reach import thread_audience

        now = self._clock()
        held = self._threads.get(thread_id)
        if held is not None and now - held[0] < AUDIENCE_TTL_S:
            return held[1], held[2]
        try:
            async with asyncio.timeout(AUDIENCE_READ_S):
                found, starter = await thread_audience(thread_id)
        except Exception as e:  # noqa: BLE001 - its caller fails closed
            logger.debug(f"[PROGRESS] thread {thread_id} unread: {e}")
            return None
        self._threads[thread_id] = (now, found, starter)
        return found, starter

    def forget(self, keep_threads: set[str]) -> None:
        """Drop what is held for threads no longer followed, and every
        organization read past its time."""
        now = self._clock()
        self._threads = {t: v for t, v in self._threads.items() if t in keep_threads}
        self._orgs = {w: v for w, v in self._orgs.items() if now - v[0] < AUDIENCE_TTL_S}
