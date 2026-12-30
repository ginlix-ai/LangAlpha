"""The address an HTML page in the Drive is framed at.

``/api/v1/drive-pages/<grant>/<path>``: the page is served there as a document
of its own, so what it names by relative path, whether in its markup or from a
script as it runs, is the file beside it in the Drive. The grant is
``d1.<space>.<page>.<viewer>.<exp>.<sig>`` (``services/signed_grants``), and
whoever it was minted for is judged again on every request, so it stops when
they lose the space.

A page of the space's own reads all of it, as a workspace's page reads its
workspace. One saved from someone's link (``drive_entries.from_link``) was
written by a stranger, and its script can send out what it reads, so it reads
the copy it came in and nothing else, wherever that has been moved to.
"""

from __future__ import annotations

import logging
import re

from src.server.database.drive import reads
from src.server.database.drive.records import DriveError
from src.server.services.account import read_standing
from src.server.services.drive import service as drive
from src.server.services.drive.service import Content, Entry, Space
from src.server.services.member_grants import VIEWER
from src.server.services.signed_grants import GrantCodec

logger = logging.getLogger(__name__)

PAGE_ROUTE = "/api/v1/drive-pages/"

#: As a grant for the owner's own workspace files (``file_grants``).
TTL_SECONDS = 12 * 3600

_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")


class DrivePageGrantError(Exception):
    """The presented grant opens no page."""


_CODEC = GrantCodec(
    key_name="drive_page_grant",
    version="d1",
    claim_patterns=(_ID, _ID, VIEWER),
    error=DrivePageGrantError,
    label="drive page grant",
)


async def mint_page_grant(space: Space, viewer: str, page: Entry) -> tuple[str, int]:
    """The prefix ``page`` and its files answer under for ``viewer``, a path on
    the API's origin, and when it stops."""
    claims = (space.space_id, page.entry_id, viewer)
    token, expires_at = await _CODEC.mint(claims, ttl=TTL_SECONDS)
    return f"{PAGE_ROUTE}{token}/", expires_at


async def page_file(grant: str, path: str, seq: int | None = None) -> tuple[Entry, Content] | None:
    """The file at ``path``, or its version ``seq``; None for anything the
    grant does not open."""
    try:
        (space_id, page, viewer), _ = await _CODEC.verify(grant)
        # The grant stands for a person the request does not name, so the
        # account gate every other route passes is asked here.
        if (await read_standing(viewer, unknown_on_cache_error=True)).suspended:
            return None
        space = await drive.open(viewer, space_id)
        entry, found = await drive.content(space, path, seq=seq)
        # By the entry read, not its path, which another file may have taken.
        if not await reads.page_reads(space.space_id, page, entry.entry_id):
            return None
    except DrivePageGrantError as e:
        logger.info("Refusing a Drive page's file: %s", e)
        return None
    except DriveError as e:
        if e.code == "unavailable":
            raise
        logger.info("Refusing a Drive page's file: %s", e)
        return None
    return entry, found
