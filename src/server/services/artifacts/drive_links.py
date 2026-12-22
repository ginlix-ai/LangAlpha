"""Sharing a Drive file as an artifact: its link, published versions and who
may open them.

The link belongs to the space its file is in (``records.OWNER_SQL``), so a
file has one whoever shares it: in a team's or the organization's Drive every
member sees, updates and stops the same link, and it stays when the person
who made it leaves. Whoever may change the file may share it, as with its
other changes. A knowledge base's entries are never shared by link: it
changes only by publishing, and its readers are its members.

A new link in a team's Drive opens to that team and in the organization's to
the organization, until someone chooses otherwise; neither ever opens to
anyone (``share_audience.refuse_public_link_of``). In a person's own Drive a
link follows the rules of a workspace file's.

A link opens only while its file is live, so the trash closes it and a
restore opens it again. A move to another space makes a new file there and
puts this one in the trash, so its link closes too. While the Drive is off
for whoever's the file is, every link is closed (``drive_on``).
"""

from __future__ import annotations

import logging

from src.server.database import artifacts as artifacts_db
from src.server.database.artifacts import Artifact
from src.server.database.drive import reads, spaces
from src.server.database.drive.records import Entry, Space, is_space_owner
from src.server.services.account import NO_ORG, AccountUnknown, account_for
from src.server.services.artifacts import following
from src.server.services.drive import service as drive
from src.server.services.features import org_flags, owner_flags
from src.server.services.served_paths import may_be_artifact
from src.server.services.share_audience import ORGANIZATION
from src.server.services.sweep_loop import JitteredSweeper

logger = logging.getLogger(__name__)


async def shareable(space: Space, entry_ref: str) -> Entry:
    """The live file ``entry_ref`` names in ``space``, if it may be shared,
    which takes a space the caller may change (``read_only``)."""
    drive.refuse_read_only(space)
    entry = await reads.live_file(space.space_id, entry_ref)
    if not may_be_artifact(entry.path):
        raise drive.DriveError("invalid", "This file cannot be shared by link.")
    return entry


async def ensure(space: Space, entry: Entry) -> Artifact:
    """The file's link, made private if it has none."""
    shared = space.kind != "personal"
    return await artifacts_db.ensure_drive_link(
        entry.entry_id,
        audience=ORGANIZATION if shared else None,
        team_id=space.team_id if shared else None,
    )


async def _space_of(artifact: Artifact, caller: str) -> Space | None:
    """The space the link's file is in, or None for a caller who does not reach
    it. Raises ``unavailable`` where that cannot be told now."""
    if artifact.space_id is None:
        return None
    try:
        return await drive.open(caller, artifact.space_id)
    except drive.DriveError as e:
        if e.code == "unavailable":
            raise
        return None


async def reached(artifact_id: str, caller: str) -> tuple[Artifact, Space] | None:
    """A link by its id with the space its file is in, for a caller who may
    share there; None for any other, as for an id that names none."""
    artifact = await artifacts_db.find_drive_link(artifact_id=artifact_id)
    space = await _space_of(artifact, caller) if artifact else None
    return (artifact, space) if artifact and space and space.writable else None


async def place_of(artifact: Artifact, viewer_id: str) -> tuple[str, str] | None:
    """The folder and path the viewer opens the file at in their own Drive, or
    None where they do not reach it. Raises ``unavailable`` as ``_space_of``."""
    space = await _space_of(artifact, viewer_id)
    return (space.folder, artifact.path) if space else None


async def drive_on(owner_id: str, viewer_id: str | None) -> bool:
    """Whether the Drive is on where a link's file is: for the person whose
    space it is, or for the organization, whose member the visitor of a shared
    space's link is. While it is off nobody can reach the file to stop its
    link. Raises ``AccountUnknown``."""
    if is_space_owner(owner_id):
        account = await account_for(viewer_id) if viewer_id else NO_ORG
        flags = org_flags(account) if account is not None else None
    else:
        flags = await owner_flags(owner_id)
    if flags is None:
        raise AccountUnknown()
    return bool(flags.get(drive.FEATURE))


def follow_change(space: Space) -> None:
    """Refresh the space's links that keep updated, in the background, after
    a change in it. A burst of saves is one pass (``claim_change_pass``),
    claimed before anything is read, since most spaces have no such link."""
    from src.server.services.runs.coordinator import spawn_protected

    spawn_protected(_follow(space), f"drive-links-{space.space_id}")


async def _refresh(space: Space) -> None:
    for link in await artifacts_db.list_drive_links(space.space_id, behind=True):
        await following.keep_one(link, space.bytes_owner)


class DriveLinkSweeper(JitteredSweeper):
    """Refreshes the links a change's own pass left behind: its worker
    stopped, or the files could not be read then. It takes no claim, since a
    change that found one taken would count on a read still to come."""

    name = "DriveLinkSweeper"
    interval = 300.0

    async def sweep_once(self) -> None:
        for space_id in await artifacts_db.spaces_behind():
            if (space := await spaces.get_space(space_id)) is not None:
                await _refresh(space)


async def _follow(space: Space) -> None:
    try:
        if not await following.claim_change_pass(space.space_id):
            return
        await following.settle_change_pass()
        await _refresh(space)
    except Exception:
        logger.warning(
            "Keeping links updated in Drive space %s failed", space.space_id, exc_info=True
        )
