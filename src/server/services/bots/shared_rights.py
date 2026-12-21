"""Who may make, change and talk to the bots that live in shared workspaces.

A workspace bot is for the people its workspace reaches
(``access.Seat.reaches``): each of them lists it among their bots, has a
private chat of their own with it, reads its calls and calls it in
the workspace's group chats. Its editors are the workspace's managers, and
whoever acts as one (``access.acts_as_manager``), and its maker
(``bots.created_by``) while they still reach the workspace. Who may make one
is the workspace's ``bot_makers``: anyone it reaches (``members``, the
default) or its managers alone (``managers``), set by its managers or an
organization admin.

Every ``/api/v1/workspace-bots`` route answers 404 while the deployment has
``workspace_bots`` off or the caller does not have it, so the feature reads
as absent. A write reads the account fresh (``recheck``), so a right lost a
moment ago is not used.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any, NoReturn, Optional

from fastapi import HTTPException

from src.config.features import is_feature_enabled_system
from src.server.database import shared_workspaces as shared_db
from src.server.database.shared_workspaces import Role, SharedRow
from src.server.services import membership
from src.server.services.features import Member, org_member
from src.server.services.shared_workspaces import access

FEATURE = "workspace_bots"
#: The ``bot_makers`` value that lets only managers make bots.
MANAGERS = "managers"
#: The refusal's ``type`` where only managers may make a workspace's bots.
MAKERS_MANAGERS = "bot_makers_managers"


def not_found() -> NoReturn:
    """The answer to a route that does not exist, word for word."""
    raise HTTPException(status_code=404, detail="Not Found")


def refuse(status: int, type: str, message: str, **extra: Any) -> NoReturn:
    raise HTTPException(status_code=status, detail={"type": type, "message": message, **extra})


def deployment_on() -> bool:
    return is_feature_enabled_system(FEATURE)


def workspace_not_found() -> NoReturn:
    refuse(404, "workspace_not_found", "That shared workspace was not found.")


@dataclass
class Viewer:
    """Someone who may have workspace bots, as the request read them, with
    their access to each shared workspace asked once per request."""

    user_id: str
    member: Member
    _reached: dict[str, Optional[access.SharedAccess]] = field(default_factory=dict)
    #: Per workspace, whether the caller acts as its manager, or the read
    #: of it in flight, which every concurrent ask of the request awaits.
    _manages: dict[str, "bool | asyncio.Future[bool]"] = field(default_factory=dict)

    @property
    def org_id(self) -> str:
        return self.member.org.id

    @property
    def seat(self) -> access.Seat:
        return access.Seat(self.org_id, self.member.account.teams)

    @property
    def admin(self) -> bool:
        return self.member.org.admin

    def knows(self, rows: Iterable[tuple[SharedRow, Optional[Role]]]) -> None:
        """Take in the shared workspaces a list read already found the caller
        reaches, with their listed role there."""
        seat = self.seat
        for row, role in rows:
            if seat.reaches(row, role):
                self._reached[row.workspace_id] = seat.access(row, self.user_id, role)

    @property
    def reached(self) -> list[access.SharedAccess]:
        """The shared workspaces found so far that the caller reaches."""
        return [s for s in self._reached.values() if s is not None]

    async def access_to(self, workspace_id: Optional[str]) -> Optional[access.SharedAccess]:
        """The caller's access to a live shared workspace they reach; None
        for any other workspace."""
        if not workspace_id:
            return None
        workspace_id = str(workspace_id)
        if workspace_id not in self._reached:
            row = await shared_db.get_shared_workspace(workspace_id)
            found = None
            if row is not None and row.org_id == self.org_id:
                role = await shared_db.get_member_role(workspace_id, self.user_id)
                if self.seat.reaches(row, role):
                    found = self.seat.access(row, self.user_id, role)
            self._reached[workspace_id] = found
        return self._reached[workspace_id]

    async def manages(self, shared: access.SharedAccess) -> bool:
        """Whether the caller does what a manager of the workspace does."""
        found = self._manages.get(shared.workspace_id)
        if found is None:
            found = asyncio.ensure_future(access.acts_as_manager(shared))
            self._manages[shared.workspace_id] = found
        return found if isinstance(found, bool) else await found

    async def may_edit(self, bot: Mapping[str, Any]) -> bool:
        """Change the bot, its memory, move or delete it: a manager of its
        workspace, or its maker while they still reach it."""
        shared = await self.access_to(bot.get("workspace_id"))
        if shared is None:
            return False
        return bot.get("created_by") == self.user_id or await self.manages(shared)

    async def may_make(self, shared: access.SharedAccess) -> bool:
        """Make a bot in this workspace: anyone it reaches, or where its
        managers keep that to themselves, a manager."""
        return shared.row.bot_makers != MANAGERS or await self.manages(shared)

    async def require_make(self, workspace_id: str) -> access.SharedAccess:
        """The workspace a new bot goes in; 404 for one the caller does not
        reach, 403 ``bot_makers_managers`` where only its managers make bots."""
        shared = await self.access_to(workspace_id)
        if shared is None:
            workspace_not_found()
        if not await self.may_make(shared):
            refuse(
                403, MAKERS_MANAGERS,
                "Only this workspace's managers can make its bots.",
            )
        return shared


async def audience_of(user_id: str) -> Optional[Viewer]:
    """The caller as someone who may have workspace bots, as
    :func:`viewer_for` reads them; None while the deployment or the caller
    has them off, or the ``teams`` door is shut. Raises ``AccountUnknown``
    while their account cannot be read."""
    from src.server.services.bots.shared_calls import deployment_on as calls_on

    if not calls_on() or not membership.teams_door_open():
        return None
    member = await org_member(user_id, FEATURE)
    return Viewer(user_id, member) if member is not None else None


async def still_for(bot: Mapping[str, Any], member_ids: Iterable[str]) -> set[str]:
    """Those of ``member_ids`` who still reach the workspace bot ``bot`` (a
    row with ``workspace_id`` and ``holder_id`` or ``user_id``) lives in,
    each as their own request reads them: who may hear of its private chat
    with them. An account that cannot be read is left out."""
    workspace_id = str(bot.get("workspace_id") or "")
    holder = str(bot.get("holder_id") or bot.get("user_id") or "")

    async def one(member_id: str) -> bool:
        if not workspace_id or not holder:
            return False
        found = await access.verdict(access.shared_access(workspace_id, holder, member_id))
        return found == "member"

    members = sorted(set(member_ids))
    found = await asyncio.gather(*(one(m) for m in members))
    return {m for m, ok in zip(members, found) if ok}


async def viewer_for(user_id: str, *, recheck: bool = False) -> Viewer:
    """The caller among workspace bots; 404 while the deployment or the
    caller has them off, and 503 while their account cannot be read."""
    from src.server.services.bots.shared_calls import deployment_on as calls_on

    if not calls_on() or not membership.teams_door_open():
        not_found()
    member = await org_member(user_id, FEATURE, recheck=recheck)
    if member is None:
        not_found()
    return Viewer(user_id, member)
