"""Who a link opens to: anyone, or the members of its owner's organization.

An account in an organization is wholly that organization's, so whose a link's
content is follows from whose its owner's account is: the organization the
auth service names the owner a member of, suspended included (a suspended or
removed member's work stays the organization's and readable by its members).
Nothing about the organization is stored on the link, so it can never name
one its owner is not in.

The ``public_links`` rule governs only links that open to anyone; a
members-only link is the organization sharing inside itself.

A shared workspace's content is its holder's, whose organization is the
workspace's, so its links open to that organization's members, and never to
anyone: the holder's policy refuses public links, which keeps the work of
several people from leaving the organization on one member's say. Its
managers may narrow its links further, to the people in the workspace
(``shared_workspaces.share_out``). A file in a team's or the organization's
Drive is the space's in the same way, and its link never opens to anyone
either.

A file's link that opens to members may name one team of the organization, and
then opens for that team's members alone.
"""

from __future__ import annotations

from typing import Literal

from fastapi import HTTPException

from src.server.services.account import (
    AccountUnknown,
    account_for,
    active_in,
    member_of,
)
from src.server.services.features import org_member
from src.server.services.membership import teams_door_open
from src.server.database.shared_workspaces import is_holder
from src.server.services.policy import PUBLIC_LINKS
from src.server.services.account import require_policy
from src.server.services.shared_workspaces.share_out import link_opens_for
from src.server.database.drive.records import is_space_owner
from src.server.services.account_contract import Account, Team

Audience = Literal["public", "organization"]
PUBLIC: Audience = "public"
ORGANIZATION: Audience = "organization"
#: A file's link that opens to one team, as the API says it. Stored as the
#: organization's audience with the team's id beside it (migration 183).
TEAM: Literal["team"] = "team"

#: The ``type`` a signed-out visitor of a members-only link is answered.
MEMBERS_ONLY = "members_only"

#: One answer for everything a caller may not learn about a link: an unknown
#: code, a private link seen by anyone but its owner, an app seen by anyone
#: else, a members-only link seen by anyone but a member.
LINK_NOT_FOUND = "Shared thread not found"


def members_only() -> HTTPException:
    """A signed-out visitor of a members-only link: naming no organization,
    so the page can only offer to sign in. With the ``teams`` door shut the
    link opens for nobody, so it is not found, and nothing says it is a
    members' link."""
    if not teams_door_open():
        return HTTPException(status_code=404, detail=LINK_NOT_FOUND)
    return HTTPException(
        status_code=401,
        detail={
            "type": MEMBERS_ONLY,
            "message": "Sign in to open this link. It opens only for members of an organization.",
        },
    )


def thread_audience(perms: dict | None) -> Audience:
    return ORGANIZATION if (perms or {}).get("audience") == ORGANIZATION else PUBLIC


def link_audience(stored: str | None) -> Audience:
    return ORGANIZATION if stored == ORGANIZATION else PUBLIC


def shown_audience(stored: str | None, team_id: str | None) -> Literal["public", "organization", "team"]:
    """A file link's audience as the API says it."""
    return TEAM if team_id else link_audience(stored)


def audience_name(
    account: Account | None, stored: str | None, team_id: str | None
) -> str | None:
    """What ``account``'s own organization, or team of it, that a link opens to
    is called; None for a link open to anyone, and where they are in neither."""
    if account is None or link_audience(stored) != ORGANIZATION:
        return None
    if team_id is not None:
        return next((t.name for t in account.teams if t.id == team_id), None)
    return account.org.name if account.org else None


async def offered(owner_id: str, current: Audience = PUBLIC) -> list[Audience]:
    """The audiences the owner may choose now, with the one set already. The
    organization is offered while the owner is an active member of one that
    allows ``teams``; with the door shut nothing is read."""
    audiences: list[Audience] = [] if _held_together(owner_id) else [PUBLIC]
    if teams_door_open():
        account = await account_for(owner_id)
        if account is not None and account.org is not None and not account.suspended:
            audiences.append(ORGANIZATION)
    if current not in audiences:
        audiences.append(current)
    return audiences


def _held_together(owner_id: str) -> bool:
    """Whether what ``owner_id`` holds is several people's: a shared
    workspace's holder, or a team's or organization's Drive."""
    return is_holder(owner_id) or is_space_owner(owner_id)


async def teams_offered(owner_id: str, caller: str) -> list[Team]:
    """The teams ``caller`` may open a link of ``owner_id``'s to
    (``_teams_open``), none while an account cannot be read, as ``offered``
    leaves the organization out then: a record's answer says them beside what
    it is about, and never fails for them."""
    try:
        return await _teams_open(owner_id, caller)
    except AccountUnknown:
        return []


async def _teams_open(owner_id: str, caller: str) -> list[Team]:
    """``caller``'s own teams, by name, in the organization whose content
    ``owner_id``'s is. None for a shared workspace, whose links its managers
    govern. An account that cannot be read is a 503."""
    if is_holder(owner_id) or not teams_door_open():
        return []
    member = await org_member(caller)
    owners = await member_of(owner_id)
    if member is None or owners is None or owners.id != member.org.id:
        return []
    return sorted(member.account.teams, key=lambda t: (t.name.casefold(), t.id))


async def require_team_audience(owner_id: str, caller: str, team_id: str) -> None:
    """Refuse (403) a team ``caller`` is not in, or one of another
    organization than the content's."""
    if all(t.id != team_id for t in await _teams_open(owner_id, caller)):
        raise HTTPException(
            status_code=403,
            detail={
                "type": "audience_unavailable",
                "message": "You can share only with a team you are in.",
            },
        )


async def require_members_audience(owner_id: str) -> None:
    """Refuse choosing the members audience for an owner it is not offered
    to (403), or whose account cannot be read (503)."""
    if await org_member(owner_id) is None:
        raise _not_offered()


async def refuse_public_link_of(owner_id: str) -> None:
    """Refuse turning on a link that opens without signing in as the user
    (403) for content of ``owner_id``'s; turning one off never asks. A shared
    workspace's never opens to anyone (403), whatever its members' own
    rules allow, nor a team's or the organization's Drive."""
    if is_space_owner(owner_id):
        raise HTTPException(
            status_code=403,
            detail={
                "type": SHARED_MEMBERS_ONLY,
                "message": "Links to files in a shared Drive open only to members of its organization.",
            },
        )
    if is_holder(owner_id):
        raise HTTPException(
            status_code=403,
            detail={
                "type": SHARED_MEMBERS_ONLY,
                "message": "Links from a shared workspace open only to members of its organization.",
            },
        )

    (await require_policy(owner_id)).require(PUBLIC_LINKS)


#: The ``type`` of a refusal to open a shared workspace's link to anyone.
SHARED_MEMBERS_ONLY = "shared_members_only"


def _not_offered() -> HTTPException:
    return HTTPException(
        status_code=403,
        detail={
            "type": "audience_unavailable",
            "message": "Only members of an organization can share with its members.",
        },
    )


async def admits_member(
    viewer_id: str | None, owner_id: str | None, team_id: str | None = None
) -> bool:
    """Whether ``viewer_id`` may open a members-only link of ``owner_id``'s:
    an active member of the organization the owner's account is in (for a
    shared workspace that keeps its work in, also one of its people), and of
    the team ``team_id`` where the link names one, unless it is their own. Both are
    read on every request, so a removal or suspension ends access at once.
    With the door shut nobody is admitted. Raises the 503 an unknown account
    gets, for either side, rather than guess."""
    if not viewer_id or not owner_id or not teams_door_open():
        return False
    owners = await member_of(owner_id)
    if owners is None:
        return False
    active = (
        not owners.suspended if viewer_id == owner_id else await active_in(viewer_id, owners.id)
    )
    if active is None:
        raise AccountUnknown()
    if not active:
        return False
    if team_id is not None and viewer_id != owner_id:
        account = await account_for(viewer_id)
        if account is None:
            raise AccountUnknown()
        if team_id not in account.team_ids:
            return False
    if is_holder(owner_id):
        return await link_opens_for(owner_id, viewer_id)
    return True
