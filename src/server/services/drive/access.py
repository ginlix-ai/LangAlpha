"""Who reaches which Drive space: a person their own, and every member of an
organization its space and the spaces of the teams they are in.

Membership is the account's, read on every call (cached within a request by
``features``), never copied into the rows, so a person who leaves a team
loses its space at their next call. Every member edits a space they reach;
only whoever manages it deletes there for good (``Space.manager``).
"""

from __future__ import annotations

import dataclasses
import uuid

from src.server.database.drive import spaces as rows
from src.server.database.drive.records import ORG_FOLDER, TEAM_FOLDER_PREFIX, DriveError, Space
from src.server.services import account as accounts
from src.server.services.account_contract import Team
from src.server.services import features
from src.server.database.shared_workspaces import is_holder
from src.server.services.features import Member

NO_SUCH_SPACE = "No such space"

#: The space kinds this build knows; a space of any other kind is left alone.
KNOWN_KINDS = ("personal", "org", "team")


def canonical_id(value: str, message: str) -> str:
    """``value`` as a canonical id; anything else names nothing."""
    try:
        return str(uuid.UUID(value))
    except (ValueError, TypeError, AttributeError):
        raise DriveError("not_found", message) from None


def reached(space: Space, user_id: str, member: Member | None) -> Space | None:
    """``space`` as ``user_id`` reaches it, a member as ``member`` reads
    (None: in no organization, or suspended there), saying whether they
    manage it: their own space, or a team they are an admin of. Nothing
    tells the server who an organization's admins are, so no one manages its
    space yet. None for a space they may not use, and for one of a kind this
    build does not know, which is left alone."""
    if space.kind not in KNOWN_KINDS:
        return None
    if space.kind == "personal":
        return dataclasses.replace(space, manager=True) if space.user_id == user_id else None
    if member is None or member.org.id != space.org_id:
        return None
    if space.kind == "org":
        return dataclasses.replace(space, manager=False)
    if space.team_id not in member.account.team_ids:
        return None
    teams = member.account.teams
    manager = any(t.id == space.team_id and t.role == "admin" for t in teams)
    return dataclasses.replace(space, manager=manager)


def managing(space: Space) -> None:
    """Refuse what cannot be undone (deleting for good, clearing a file's
    earlier versions) to a caller who does not manage ``space``."""
    if space.manager:
        return
    if space.kind == "team":
        raise DriveError("forbidden", "Only the team's admins can delete for good here.")
    raise DriveError(
        "forbidden", "Files here are deleted for good only when their time in the trash ends."
    )


def _account_unknown() -> DriveError:
    """An account that cannot be read is ``unavailable``, never ``not_found``,
    which a client would take as the space gone."""
    return DriveError("unavailable", "The account could not be read; try again shortly")


async def _member(user_id: str) -> Member | None:
    """The caller as an active member of an organization, or None."""
    try:
        return await features.org_member(user_id)
    except accounts.AccountUnknown:
        raise _account_unknown() from None


async def refusal(user_id: str) -> DriveError:
    """What a user the Drive reads off for is answered: no such space, unless
    their account could not be read, which reads every feature off for as
    long as that lasts."""
    standing = await accounts.read_standing(user_id, unknown_on_cache_error=True)
    if standing.account is None:
        return _account_unknown()
    return DriveError("not_found", NO_SUCH_SPACE)


def _by_name(member: Member) -> list[Team]:
    return sorted(member.account.teams, key=lambda t: (t.name.casefold(), t.id))


async def _team_spaces(user_id: str, member: Member) -> list[Space]:
    """The member's teams' spaces by name: every row read at once, and a team
    with no row yet, or one the account names differently, made or refreshed
    one at a time in name order, so of two teams whose names give one folder
    the first by name takes it."""
    teams = _by_name(member)
    stored = {
        s.team_id: s for s in await rows.team_spaces(member.org.id, [t.id for t in teams])
    }
    made = []
    for t in teams:
        space = stored.get(t.id)
        if space is None or (t.name and space.name != t.name):
            space = await rows.team_space(member.org.id, t.id, t.name)
        made.append(space)
    return [s for s in (reached(m, user_id, member) for m in made) if s is not None]


async def _team_row(member: Member, folder: str) -> Space | None:
    """The row of the member's team whose space appears as ``folder``."""
    found = await rows.team_by_folder(member.org.id, folder)
    if found is not None and found.team_id in member.account.team_ids:
        return found
    # A folder the team's current name gives, which no listing has made or
    # refreshed the row to yet: made or refreshed here, for the teams whose
    # name can give it.
    for t in _by_name(member):
        if folder in rows.team_folders(t.name, t.id):
            made = await rows.team_space(member.org.id, t.id, t.name)
            if made.folder == folder:
                return made
    return None


async def _named(user_id: str, space_ref: str) -> tuple[Space | None, Member | None]:
    """The row ``space_ref`` names, with the caller as a member where the
    answer needs one. A personal space is opened without reading the
    account; one that cannot be read is ``unavailable``."""
    if space_ref == "personal":
        return await rows.personal_space(user_id), None
    if space_ref == ORG_FOLDER or space_ref.startswith(TEAM_FOLDER_PREFIX):
        member = await _member(user_id)
        if member is None:
            return None, None
        if space_ref == ORG_FOLDER:
            return await rows.org_space(member.org.id, member.org.name), member
        return await _team_row(member, space_ref), member
    space = await rows.get_space(canonical_id(space_ref, NO_SUCH_SPACE))
    if space is None or space.kind == "personal":
        return space, None
    return space, await _member(user_id)


async def reach(user_id: str, space_ref: str) -> Space:
    """The space ``space_ref`` names, if the user may use it: ``personal``,
    ``org``, a space id, or a team space's folder.

    A space the user cannot reach answers ``not_found``, as one that does not
    exist would, so a guessed id learns nothing.
    """
    # A shared workspace's holder is no person, so it reaches no space, its
    # synthetic account's organization included.
    if is_holder(user_id):
        raise DriveError("not_found", NO_SUCH_SPACE)
    space, member = await _named(user_id, space_ref)
    found = None if space is None else reached(space, user_id, member)
    if found is None:
        raise DriveError("not_found", NO_SUCH_SPACE)
    return found


async def reach_folder(user_id: str, folder: str) -> Space:
    """``reach`` for a folder name alone, as a path on a computer gives it,
    so a space id written where a folder belongs names nothing."""
    if folder not in ("personal", ORG_FOLDER) and not folder.startswith(TEAM_FOLDER_PREFIX):
        raise DriveError("not_found", NO_SUCH_SPACE)
    return await reach(user_id, folder)


async def folder_shown(user_id: str, space_ref: str) -> str | None:
    """The folder a space the user does not reach appears as on their
    computer, where they may know it: their own, or one of their
    organization's, such as a team they have just left, whose folder the
    computer shows until its daemon is replaced. None for any other, and
    while the account cannot be read, so a guessed id learns nothing."""
    if is_holder(user_id):
        return None
    try:
        space = await rows.get_space(canonical_id(space_ref, NO_SUCH_SPACE))
        if space is None or space.kind not in KNOWN_KINDS:
            return None
        if space.kind == "personal":
            return space.folder if space.user_id == user_id else None
        member = await _member(user_id)
    except DriveError:
        return None
    return space.folder if member is not None and member.org.id == space.org_id else None


async def spaces(user_id: str) -> list[Space]:
    """Every space the user reaches: their own, then their organization's,
    then their teams' by name. Listing makes the ones not made yet and
    refreshes a name the account shows differently. None for a holder,
    which reaches none (``reach``)."""
    if is_holder(user_id):
        return []
    own = dataclasses.replace(await rows.personal_space(user_id), manager=True)
    member = await _member(user_id)
    if member is None:
        return [own]
    org = dataclasses.replace(await rows.org_space(member.org.id, member.org.name), manager=False)
    return [own, org, *await _team_spaces(user_id, member)]
