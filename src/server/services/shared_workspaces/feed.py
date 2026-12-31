"""Shared workspaces on their members' live feeds.

What happens in a shared workspace (a turn starts or ends, a thread is
renamed, archived or deleted, the members or the workspace change) is
published once, on its organization's channel
(``thread_lifecycle_feed.shared_events_channel``). Every feed connection of a
member of that organization with the feature listens there beside the user's
own channel, and passes an event on only when its account reaches the
workspace at that moment: the reach is read again from Postgres for each event
it may pass on and at each reconcile, so a removal, a suspension or a workspace
closed to everyone stops the next event on every worker, with nothing held in
process memory between connections. An event of a workspace the account was
found not to reach is dropped without that read until the workspace's access
revision, which the event carries, moves (``SharedFeed._still_outside``). An
event about a thread its starter keeps private names them when published, and
goes to them alone. Redis carries the events; the snapshot each connection
reads every 30 seconds is the truth a missed one falls back to.
A ``command_progress`` event, which can come every second, reads the reach at
most every ``PROGRESS_REACH_S``.

A connection whose account stops reaching a workspace says so once
(``shared_access_ended``), naming only that workspace, which the account
could see until then; a deleted workspace is told as deleted to those who
reached it, whether its event or a reach read finds it gone first.

A reach read that fails publishes nothing on the reach held before it, a
snapshot included (:attr:`SharedFeed.fresh`): that reach may be one the
account has lost.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Any, Optional

from src.server.database import shared_workspaces as db
from src.server.services import account
from src.server.services.shared_workspaces import access
from src.server.services.shared_workspaces.viewer import as_seen_by
from src.server.ports.thread_lifecycle_feed import (
    ACCESS_REVISION_KEY,
    EVENT_VERSION,
    PRIVATE_TO_KEY,
    SENDER_KEY,
    publish_user_event,
    publish_user_event_strict,
    shared_events_channel,
)

logger = logging.getLogger(__name__)

#: The members of a workspace changed: someone added or removed, a role, its
#: team, or the workspace opened to everyone in the organization or closed.
MEMBERS_EVENT = "shared_members"
#: The workspace itself changed: ``change`` is ``updated`` or ``deleted``.
WORKSPACE_EVENT = "shared_workspace"
#: Said to one connection: its account no longer reaches the workspace.
ACCESS_ENDED_EVENT = "shared_access_ended"
#: A file's comments changed (``services.artifacts.events``), naming the
#: thread whose queue the change touched.
COMMENT_EVENT = "artifact_comment"
#: Said on one person's own channel when the auth service tells of a change
#: to their organization or teams: each of their feed connections reads its
#: reach again at once, says what it lost, and passes the event on so the
#: client reads its shared workspaces again (what it gained, a role in a
#: team that now manages one).
REACH_EVENT = "shared_reach"
#: A command's live progress, many a minute per command.
PROGRESS_EVENT = "command_progress"
#: How stale a reach a progress event may be passed on by: a removal still
#: stops a member's progress within this.
PROGRESS_REACH_S = 5.0
#: How old a reach read each kind of event may be passed on by; any other
#: event reads the reach again.
_REACH_MAX_AGE_S = {PROGRESS_EVENT: PROGRESS_REACH_S}


@dataclass(frozen=True)
class Reach:
    org_id: str
    workspace_ids: frozenset[str]
    team_ids: tuple[str, ...] = ()


async def reach_of(user_id: str, *, unknown_raises: bool = False) -> Optional[Reach]:
    """The shared workspaces ``user_id`` reaches now, or None when they reach
    none because none can be theirs (the ``teams`` door shut, no organization,
    the feature off, suspended), which reads nothing more than the access
    check would.

    An account that cannot be read reaches none as well, so an outage shows
    a removed member nothing. ``unknown_raises`` is for a caller that holds
    an earlier answer and must not take the outage for a loss."""
    try:
        seat = await access.caller_seat(user_id)
    except account.AccountSuspended:
        return None
    except account.AccountUnknown:
        if unknown_raises:
            raise
        return None
    if seat is None:
        return None
    rows = await db.list_for_member(user_id, seat.org_id, seat.team_ids)
    return Reach(seat.org_id, frozenset(shared.workspace_id for shared, _ in rows), tuple(sorted(seat.team_ids)))


async def _deleted(workspace_id: str, user_id: str) -> bool:
    """Whether a workspace this account lost was deleted while they still
    reached it, by the rule the standing route answers with: someone taken
    out of it first learns only that they lost it, never whether it still
    exists. Unknown counts as not deleted, which says the plainer thing."""
    try:
        return await access.standing(workspace_id, user_id) == "deleted"
    except Exception:
        logger.warning("[shared-feed] workspace read failed ws=%s", workspace_id, exc_info=True)
        return False


def _event(type_: str, workspace_id: str, **extra: Any) -> dict[str, Any]:
    return {"v": EVENT_VERSION, "type": type_, "workspace_id": workspace_id, **extra}


async def publish_members_changed(org_id: str, workspace_id: str) -> None:
    """Sent after the change has committed: each member's connection reads
    its reach again, so the people added see it and the people removed stop
    seeing it."""
    await publish_user_event(
        None, _event(MEMBERS_EVENT, workspace_id), shared_org=org_id
    )


async def publish_reach_changed(user_id: str) -> None:
    """Raises when it cannot be sent, so the auth service sees its notice fail
    and sends it again: no event of a workspace says that an account's own
    side changed (``SharedFeed._still_outside``)."""
    await publish_user_event_strict(user_id, {"v": EVENT_VERSION, "type": REACH_EVENT})


async def publish_workspace_changed(
    org_id: str, workspace_id: str, change: str
) -> None:
    await publish_user_event(
        None, _event(WORKSPACE_EVENT, workspace_id, change=change), shared_org=org_id
    )


class SharedFeed:
    """One feed connection's view of its account's shared workspaces."""

    def __init__(self, user_id: str, reach: Reach) -> None:
        self.user_id = user_id
        self.reach = reach
        self.channel = shared_events_channel(reach.org_id)
        #: The account's reach in another organization, once it has moved
        #: there: this feed listens to the one it was opened in, so the
        #: connection replaces it (``moved_on``).
        self._moved: Optional[Reach] = None
        #: When the reach was last read (monotonic), for the events that may
        #: pass on an older read. This connection's own execution context.
        self._read_at: Optional[float] = None
        #: The last reach read succeeded, so :attr:`reach` may be published
        #: on: a snapshot read on a reach held past a failed read could show
        #: what the account has since lost.
        self.fresh = True
        #: The last read found the account able to reach shared workspaces of
        #: this organization at all. Its not reaching one is the workspace's
        #: answer only then, and otherwise the account's own.
        self._seated = True
        #: The workspaces a read found this account does not reach, each with
        #: the access revision the event that asked carried.
        self._outside: dict[str, int] = {}

    def moved_on(self) -> Optional["SharedFeed"]:
        """The feed to listen with from now on, when the account has moved
        to another organization since this one opened; None otherwise."""
        return SharedFeed(self.user_id, self._moved) if self._moved is not None else None

    @classmethod
    async def open(cls, user_id: str) -> Optional["SharedFeed"]:
        """None for an account that can reach no shared workspace now, whose
        connection then runs exactly as it always has. Once open, a later loss
        of the organization or the feature empties the reach rather than
        ending the connection."""
        try:
            reach = await reach_of(user_id)
        except Exception:
            logger.warning("[shared-feed] reach read failed user=%s", user_id, exc_info=True)
            return None
        return cls(user_id, reach) if reach is not None else None

    @property
    def workspace_ids(self) -> list[str]:
        return sorted(self.reach.workspace_ids)

    async def _refresh(self, max_age_s: float = 0.0) -> Optional[Reach]:
        """The reach read again, or as last read when that was under
        ``max_age_s`` ago; None when the read failed (nothing is passed on
        until one succeeds). An account that cannot be read just now is such
        a failure: taken for a loss, an outage would tell every open page its
        access had ended. Another organization than the one this connection
        listens to reaches nothing on it."""
        if (
            self.fresh
            and self._read_at is not None
            and time.monotonic() - self._read_at < max_age_s
        ):
            return self.reach
        try:
            reach = await reach_of(self.user_id, unknown_raises=True)
        except Exception:
            logger.warning("[shared-feed] reach read failed user=%s", self.user_id, exc_info=True)
            self.fresh = False
            return None
        self._read_at = time.monotonic()
        self.fresh = True
        self._seated = reach is not None and reach.org_id == self.reach.org_id
        if not self._seated:
            # Let back in, it may reach what it did not before.
            self._outside.clear()
        if reach is None:
            return Reach(self.reach.org_id, frozenset())
        if reach.org_id != self.reach.org_id:
            self._moved = reach
            return Reach(self.reach.org_id, frozenset())
        return reach

    async def _settle(
        self, now: Reach, *, told: frozenset[str] = frozenset()
    ) -> list[dict]:
        """Take ``now`` as the reach; the workspaces it lost, as frames. A
        lost workspace that was deleted is told as deleted: the reach can be
        read between the delete and its event, which then finds nothing left
        to tell."""
        lost = self.reach.workspace_ids - now.workspace_ids - told
        self.reach = now
        frames = []
        for w in sorted(lost):
            if await _deleted(w, self.user_id):
                frames.append(_event(WORKSPACE_EVENT, w, change="deleted"))
            else:
                frames.append(_event(ACCESS_ENDED_EVENT, w))
        return frames

    async def reconcile(self, *, attaching: bool = False) -> list[dict]:
        """``attaching`` is the read a connection makes as it subscribes: the
        first progress event it hears still reads the reach itself."""
        now = await self._refresh()
        if attaching:
            self._read_at = None
        return [] if now is None else await self._settle(now)

    def _thread_view(self, event: dict) -> Optional[dict]:
        """The event as this account may have it, or None: a private thread's
        events go to the starter it names, and a file's comment event names
        no thread the account may not see."""
        if event.get(PRIVATE_TO_KEY) in (None, self.user_id):
            return event
        return {**event, "thread_id": None} if event.get("type") == COMMENT_EVENT else None

    def _for_viewer(self, event: dict) -> dict:
        out = dict(event)
        out.pop(PRIVATE_TO_KEY, None)
        out.pop(ACCESS_REVISION_KEY, None)
        sender = out.pop(SENDER_KEY, None)
        status, reason = as_seen_by(
            out.get("status"), out.get("interrupt_reason"), sender, self.user_id
        )
        if status != out.get("status"):
            out.update(status=status, interrupt_reason=reason)
        return out

    def _still_outside(self, workspace_id: str, event: dict) -> bool:
        """Whether the account cannot have come to reach the workspace since a
        read found it outside: nobody's access to it has changed. So a lost
        ``shared_members`` event is caught at the workspace's next event. A
        change on the account's side (its teams, its organization) moves no
        workspace's revision: ``REACH_EVENT`` tells of it, which the auth
        service's notice does not succeed without."""
        if workspace_id in self.reach.workspace_ids or not self.fresh:
            return False
        seen, revision = self._outside.get(workspace_id), event.get(ACCESS_REVISION_KEY)
        return seen is not None and revision is not None and revision <= seen

    async def on_event(self, event: dict) -> list[dict]:
        """The frames an event on the organization's channel gives this
        connection: none unless its account reaches the workspace now, as of
        a read at most ``_REACH_MAX_AGE_S`` old for its kind."""
        workspace_id = event.get("workspace_id")
        if not isinstance(workspace_id, str):
            return []
        if self._still_outside(workspace_id, event):
            return []
        before = self.reach.workspace_ids
        now = await self._refresh(_REACH_MAX_AGE_S.get(event.get("type"), 0.0))
        if now is None:
            return []
        if event.get("type") == WORKSPACE_EVENT and event.get("change") == "deleted":
            # Deleted: no one reaches it now, so those who did until then
            # are told it was deleted rather than that they lost it. The
            # reach held here can be older than a removal, so the account's
            # standing decides, not the reach.
            told = frozenset({workspace_id}) & before
            if told and not await _deleted(workspace_id, self.user_id):
                told = frozenset()
            frames = [self._for_viewer(event)] if told else []
            return frames + await self._settle(now, told=told)
        frames = await self._settle(now)
        if (
            self._seated
            and workspace_id not in now.workspace_ids
            and ACCESS_REVISION_KEY in event
            # Passed by on an older read, it says nothing as of this event.
            and event.get("type") not in _REACH_MAX_AGE_S
        ):
            self._outside[workspace_id] = event[ACCESS_REVISION_KEY]
        shown = self._thread_view(event) if workspace_id in now.workspace_ids else None
        if shown is not None:
            frames.append(self._for_viewer(shown))
        return frames
