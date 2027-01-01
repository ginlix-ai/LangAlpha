"""The Drive: a server-held file tree per space, read and written by people
and their agents. A memo keeps every version with who made it and why; any
other file keeps the copy from before its last save, for a while.

Every surface (the REST routes, the agent's file tools, the file mount, the
CLI) goes through these functions, and ``reach`` is the one permission check:
a surface asks it (or ``open``, which checks the ``drive`` feature first) for
the space and hands the answer to everything else.

Postgres holds the tree and the versions; the bytes are ``content``'s.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from types import EllipsisType
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from contextlib import asynccontextmanager
from typing import Any, Literal

from src.config.core import get_infrastructure_config
from src.server.database.blob_keys import blob_key
from src.server.database.drive import copies, memos, reads, retention, writes
from src.server.database.drive import spaces as space_rows
from src.server.database.drive import trash as trash_rows
from src.server.database.drive.keys import normalize
from src.server.database.drive.publishing import Published
from src.server.database.drive.records import (
    Actor,
    Changes,
    Content,
    DriveBusy,
    DriveError,
    Entry,
    HistoryRule,
    Limits,
    Space,
    TrashItem,
    Usage,
    Version,
    read_only,
)
from src.server.database.drive.writes import ContentRef
from src.server.services.drive import content_bytes as _bytes
from src.server.services.drive import extract, feed
from src.server.services.drive.access import (
    NO_SUCH_SPACE,
    Listing,
    canonical_id,
    folder_shown,
    managing,
    reach,
    reach_folder,
    refusal,
    spaces,
)
from src.server.database.shared_workspaces import is_holder
from src.server.database.user import names_of
from src.server.services.drive.content_bytes import TEXT_MAX_BYTES, holding, read_range, stream
from src.server.services import membership
from src.server.services.features import user_feature_enabled, user_feature_enabled_or
from src.utils.storage import get_signed_url, is_storage_enabled, multipart_enabled

logger = logging.getLogger("src.server.services.drive")

__all__ = [
    "FEATURE",
    "Actor",
    "Changes",
    "Content",
    "DriveBusy",
    "DriveError",
    "Entry",
    "Limits",
    "Space",
    "TrashItem",
    "Usage",
    "Version",
    "changes",
    "content",
    "content_by_sha",
    "copy",
    "cursor",
    "enabled",
    "folder_shown",
    "limits",
    "listed",
    "maintain",
    "holding",
    "list_dir",
    "live_paths",
    "mkdir",
    "move",
    "move_between",
    "open",
    "purge",
    "reach",
    "reach_folder",
    "refuse_read_only",
    "require",
    "read_range",
    "rename",
    "restore",
    "restore_version",
    "room_for",
    "save",
    "signed_url",
    "spaces",
    "stat",
    "stream",
    "text_bytes",
    "text_pages",
    "trash",
    "trashed",
    "tree",
    "usage",
    "versions",
    "write",
]

FEATURE = "drive"

NOTE_MAX = 500

#: The longest a ``changes`` call holds for the next change.
CHANGES_WAIT_MAX_S = 30

_TEXT_PAGE = 200
_TEXT_PAGE_BYTES = 16 * 1024 * 1024


# --- access ---------------------------------------------------------------


async def enabled(user_id: str) -> bool:
    """Whether the ``drive`` feature is on for the user."""
    return await user_feature_enabled(user_id, FEATURE)


async def sends_comments(user_id: str) -> bool:
    """Whether comments on the user's Drive files may reach an agent: with
    the Drive off the agent has no Drive to open their paths in. A failed
    read keeps them waiting, the cheaper mistake, and the queue a composer
    shows reads the same answer, so it never shows what a send leaves."""
    return await user_feature_enabled_or(user_id, FEATURE, on_error=False)


async def require(user_id: str) -> None:
    """Refuse a user the Drive is off for: ``not_found``, or ``unavailable``
    while their account cannot be read (``access.refusal``). A shared
    workspace's holder is no person and has no Drive."""
    if is_holder(user_id):
        raise DriveError("not_found", NO_SUCH_SPACE)
    if not await enabled(user_id):
        raise await refusal(user_id)


async def _opened(user_id: str) -> None:
    """The feature, for a surface that has not checked it. A shared
    workspace's holder has no Drive of its own, so no feature to check: it
    reaches granted files and knowledge bases through its organization."""
    if not is_holder(user_id):
        await require(user_id)


async def open(user_id: str, space_ref: str) -> Space:
    """``reach``, for a surface that has not checked the feature (``_opened``)."""
    await _opened(user_id)
    return await reach(user_id, space_ref)


async def open_spaces(user_id: str, listing: Listing = "files") -> list[Space]:
    """``spaces``, for a surface that has not checked the feature (``_opened``)."""
    await _opened(user_id)
    return await spaces(user_id, listing)


def refuse_read_only(space: Space) -> None:
    """Protect knowledge bases and read-only grants at the space lock (``changing``),
    before a save's bytes move (``room_for``), and for the changes that take
    no such lock (clearing a file's versions, a move's original going to the
    trash)."""
    if not space.writable:
        raise read_only(space)


# --- limits ---------------------------------------------------------------


def _config():
    return get_infrastructure_config().drive


#: The most one object the store keeps: the largest file with no cap on bytes.
_STORE_OBJECT_MAX_BYTES = 5 * 1024**4


async def allowance(user_id: str | None) -> int | None:
    """Bytes a person's own space may keep live; None for no cap.

    The allowance the deployment's account service gives the person, when it
    gives one, over the config. With no object storage the database holds
    the bytes, so its own cap stands whatever the account service says.
    """
    cfg = _config()
    if not is_storage_enabled():
        return cfg.max_space_bytes_in_database
    given = await membership.drive_allowance(user_id) if user_id else None
    if given is None:
        return cfg.max_space_bytes
    return None if given < 0 else given


async def _allowance_of(
    space: Space | None, held: dict[str, int] | None = None
) -> tuple[int | None, int | None]:
    """The allowance ``space`` counts against (None: no cap) and what the
    other spaces sharing it keep live; None for that when it shares it with
    none, as a personal space, a missing row and every space while the
    database holds the bytes do. ``held``: ``org_bytes`` of its
    organization, when the caller read it already."""
    if space is None or space.kind == "personal" or not is_storage_enabled():
        owner = space.user_id if space is not None and space.kind == "personal" else None
        return await allowance(owner), None
    if held is None:
        assert space.org_id is not None
        held = await space_rows.org_bytes(space.org_id)
    others = sum(live for space_id, live in held.items() if space_id != space.space_id)
    return _config().max_organization_bytes, others


def _share_allowance(one: Space, other: Space) -> bool:
    """Whether two spaces count against one allowance, as ``_allowance_of``
    reads it for each."""
    return (
        is_storage_enabled()
        and "personal" not in (one.kind, other.kind)
        and one.org_id == other.org_id
    )


def history_rule() -> HistoryRule:
    h = _config().history
    return HistoryRule(
        max_bytes=h.max_bytes, undo_days=h.undo_days, grace_seconds=h.replaced_grace_seconds
    )


async def limits(space: Space | None, held: dict[str, int] | None = None) -> Limits:
    """Everything that bounds the space, resolved once for a call to pass on.
    None: a space no row names any more, which the sweep still keeps up.
    ``held``: as ``_allowance_of`` takes it.

    The largest file is the allowance where the store takes uploads in
    parts, unless the deployment sets less; a store that does not, or none,
    keeps what one request carries. A space on its organization's allowance
    may keep what the organization's other spaces leave of it; its largest
    file follows the whole allowance, as a person's does."""
    cfg = _config()
    allowed, others = await _allowance_of(space, held)
    cap = trash_cap = None
    if allowed is not None:
        # The others' bytes are read before the write takes its space's lock,
        # so spaces of one organization saving at once can together pass its
        # allowance, by what the others' saves in flight add. Accepted: a lock
        # over a whole organization costs more.
        cap = max(0, allowed - (others or 0))
        # Each space's own: a bound shared across spaces would let one
        # space's deletes purge another's trash.
        trash_cap = int(allowed * cfg.trash_max_ratio)
    if not is_storage_enabled():
        largest = max(cfg.max_file_bytes_in_database, TEXT_MAX_BYTES)
    elif multipart_enabled():
        largest = _STORE_OBJECT_MAX_BYTES if allowed is None else allowed
    else:
        largest = cfg.max_request_bytes
    if cfg.max_file_bytes is not None:
        largest = min(largest, cfg.max_file_bytes)
    return Limits(
        max_space_bytes=cap,
        max_entries=cfg.max_entries,
        max_trash_bytes=trash_cap,
        max_file_bytes=largest,
        max_request_bytes=min(largest, cfg.max_request_bytes),
        allowance_bytes=allowed,
        history=history_rule(),
        others_live_bytes=others,
    )


async def _space_limits(space_id: str) -> Limits:
    """The limits of a space known only by id, for the sweep."""
    return await limits(await space_rows.get_space(space_id))


async def usage(space: Space, bounds: Limits | None = None) -> Usage:
    kept, trashed, entries = await reads.usage(space.space_id)
    return _usage(bounds or await limits(space), kept, trashed, entries)


def _usage(bounds: Limits, kept: int, trashed: int, entries: int) -> Usage:
    others = bounds.others_live_bytes
    return Usage(
        bytes=kept,
        trash_bytes=trashed,
        entries=entries,
        max_bytes=bounds.allowance_bytes,
        max_entries=bounds.max_entries,
        max_file_bytes=bounds.max_request_bytes,
        max_upload_bytes=bounds.max_file_bytes,
        pool_bytes=None if others is None else others + kept,
    )


async def names(user_ids: Iterable[str | None]) -> dict[str, str | None]:
    """People's names by id, in one lookup for a whole answer. Empty when
    the lookup fails: the answer may be of a change already made, and a
    client falls back on the id."""
    wanted = sorted({u for u in user_ids if u})
    if not wanted:
        return {}
    try:
        return await names_of(wanted)
    except Exception:  # noqa: BLE001 - a name is never worth the answer
        logger.warning("[Drive] names not read", exc_info=True)
        return {}


async def listed(user_id: str, listing: Listing = "files") -> list[tuple[Space, Usage, int]]:
    """Every space the user reaches (``open_spaces``) with its usage and
    change cursor, for a listing: the organization's bytes read once for all
    its spaces, and every space's counts and cursor in one read, so a listing
    holds one connection at a time however many teams the user is in."""
    found = await open_spaces(user_id, listing)
    org_id = next((s.org_id for s in found if s.kind != "personal"), None)
    held = None
    if org_id is not None and is_storage_enabled():
        held = await space_rows.org_bytes(org_id)
    counts = await reads.usages_and_cursors([s.space_id for s in found])
    out = []
    for space in found:
        if space.space_id not in counts:
            raise DriveError("not_found", "No such space")
        kept, trashed, entries, seq = counts[space.space_id]
        out.append((space, _usage(await limits(space, held), kept, trashed, entries), seq))
    return out


# --- reads ----------------------------------------------------------------


async def live_paths(space: Space, entry_ids: list[str]) -> dict[str, str | None]:
    """Only an explicit null confirms that the ID is no longer live in this space."""
    ids = [canonical_id(value, "No such entry") for value in entry_ids]
    paths = await reads.live_paths(space.space_id, ids)
    return {key: paths.get(key) for key in ids}


async def stat(
    space: Space, path: str | None = None, *, entry_id: str | None = None, conn=None
) -> Entry:
    if entry_id is not None:
        found = await reads.live_entry(
            space.space_id, entry_id=canonical_id(entry_id, "No such entry"), conn=conn
        )
    else:
        found = await reads.live_entry(space.space_id, path=normalize(path or ""), conn=conn)
    if found is None:
        raise DriveError("not_found", f"Nothing at {path}" if path else "No such entry")
    return found


async def look_up(space: Space, path: str | None = None, *, entry_id: str | None = None) -> Entry:
    """:func:`stat` for a link that names a file by id, such as a comment's,
    which tells a file in the trash (``in_trash``) from one that is gone. A
    tombstone (the source of a rename over a file) is gone: nothing can
    restore it, and only a trashed entry has a ``trash_id``."""
    if entry_id is None:
        return await stat(space, path)
    found = await reads.entry_by_id(space.space_id, canonical_id(entry_id, "No such entry"))
    if found is None or (
        found.deleted_at is not None and (found.trash_id is None or _taken_down(space))
    ):
        raise DriveError("not_found", "No such entry")
    if found.deleted_at is not None:
        raise DriveError("in_trash", "The file is in the trash")
    return found


async def _folder(space: Space, path: str) -> str:
    """The stored path of the folder at ``path``; ``''`` is the top."""
    path = normalize(path, root=True)
    if not path:
        return ""
    folder = await stat(space, path)
    if folder.kind != "folder":
        raise DriveError("not_folder", f"{folder.path} is a file")
    return folder.path


async def list_dir(
    space: Space, path: str = "", *, expected_parent_id: str | None = None
) -> list[Entry]:
    if expected_parent_id is None:
        return await reads.children(space.space_id, await _folder(space, path))
    # A move can replace a folder between stat and the children query.
    # Both reads must describe the same committed version of the tree.
    async with reads.snapshot() as conn:
        folder = await stat(space, path, conn=conn)
        if folder.kind != "folder" or folder.entry_id != expected_parent_id:
            raise DriveError("changed", "This path no longer names the folder you opened")
        return await reads.children(space.space_id, folder.path, conn=conn)


async def tree(space: Space, path: str = "") -> list[Entry]:
    """Every live entry, or every one under the folder at ``path``."""
    return await reads.subtree(space.space_id, await _folder(space, path))


async def content(
    space: Space,
    path: str | None = None,
    *,
    entry_id: str | None = None,
    seq: int | None = None,
) -> tuple[Entry, Content]:
    """Where a file's bytes are (its head, or version ``seq``), without
    reading them, so a surface reads only the range it serves."""
    entry = await stat(space, path, entry_id=entry_id)
    if entry.kind != "file":
        raise DriveError("is_folder", f"{entry.path} is a folder")
    found = await reads.content_of(space.space_id, entry.entry_id, seq or entry.head_seq)
    if found is None:
        raise DriveError("not_found", f"{entry.path} has no version {seq}")
    return entry, found


async def kept_content(space: Space, path: str) -> tuple[Entry, Content]:
    """``content`` of the file at ``path`` as it is now, for a record that
    names the version read: a memo's is kept as it stands, so another save in
    the same sitting starts the next version rather than rewriting this one.
    A space the caller only reads is left as it is."""
    entry = await stat(space, path)
    if entry.is_memo and space.writable:
        async with changing(space) as tx:
            entry = await tx.entry(entry.entry_id)
            await memos.keep_head(tx, entry)
    # The entry as it was read, whose version the content is: a save may have
    # landed since.
    _, found = await content(space, entry_id=entry.entry_id, seq=entry.head_seq)
    return entry, found


#: How long a signed download address works.
LINK_TTL_S = 300


async def signed_url(
    found: Content,
    *,
    ttl: int = LINK_TTL_S,
    disposition: str | None = None,
    for_browser: bool = True,
) -> str | None:
    """A short-lived address on the store for ``found``'s bytes, served as
    ``disposition`` names it; None when the store holds no object for them
    or cannot sign one. The store answers ``Range`` itself, and the address
    names the bytes, not a path, so it keeps serving that version after the
    file changes."""
    if found.blob_user_id is None or not is_storage_enabled():
        return None
    key = blob_key(found.blob_user_id, found.sha256)
    return await asyncio.to_thread(
        get_signed_url,
        key,
        ttl,
        content_disposition=disposition,
        content_type=found.content_type,
        for_browser=for_browser,
    )


async def content_by_sha(space: Space, sha256: str) -> Content:
    """Content the space holds under ``sha256``, from any version or the
    trash. Addressed by its bytes, so a read of it never meets a newer save."""
    sha256 = (sha256 or "").strip().lower()
    found = None
    if len(sha256) == 64 and all(c in "0123456789abcdef" for c in sha256):
        found = await reads.content_by_sha(
            space.space_id, sha256, live_only=_taken_down(space)
        )
    if found is None:
        raise DriveError("not_found", "The space holds no such content")
    return found


async def text_pages(
    space: Space, entry_ids: list[str] | None = None, *, under: str | None = None
) -> AsyncIterator[list[tuple[Entry, bytes]]]:
    """Every live text file the database holds, with its bytes as stored, a
    page at a time as read: at most ``_TEXT_PAGE`` files and, past the
    first, ``_TEXT_PAGE_BYTES``, so a whole space is held a page at a time.
    Each entry's ``sha256`` names the bytes that come with it. ``under`` is
    a folder's path, filtered in SQL; a path with nothing at it is
    ``not_found``."""
    stored_under = None
    if under is not None and normalize(under, root=True):
        stored_under = (await stat(space, under)).path
    if entry_ids is not None:
        valid = []
        for entry_id in entry_ids:
            try:
                valid.append(str(uuid.UUID(entry_id)))
            except (ValueError, TypeError, AttributeError):
                continue
        entry_ids = valid
        if not entry_ids:
            return
    after = None
    while page := await reads.texts(
        space.space_id,
        entry_ids,
        after,
        _TEXT_PAGE,
        max_bytes=_TEXT_PAGE_BYTES,
        under=stored_under,
    ):
        yield page
        after = page[-1][0].entry_id


async def text_bytes(
    space: Space, entry_ids: list[str] | None = None, *, under: str | None = None
) -> AsyncIterator[tuple[Entry, bytes]]:
    """``text_pages`` a file at a time."""
    async for page in text_pages(space, entry_ids, under=under):
        for found in page:
            yield found


async def versions(
    space: Space, path: str | None = None, *, entry_id: str | None = None
) -> tuple[Entry, list[Version], bool, int, int]:
    """A file with its mark, its versions newest first (an undo copy with
    when it goes), whether the head is too large to keep as one once
    replaced, and what a clear bound to the listed head drops: ``(versions,
    bytes that leave the counts)``. One snapshot, since a clear is bound to
    the head and the pin shown here: a pin and a save landing between the
    reads would show a count that clear does not keep to."""
    rule = history_rule()
    async with reads.snapshot() as conn:
        entry = await stat(space, path, entry_id=entry_id, conn=conn)
        if entry.kind != "file":
            raise DriveError("is_folder", f"{entry.path} is a folder")
        found, large = await reads.versions(entry.entry_id, rule, conn)
        head = found[0].seq if found else None
        dropped, freed = await reads.clearable(space.space_id, entry.entry_id, rule, head, conn)
    return entry, found, large, dropped, freed


async def clear_history(
    space: Space,
    entry_id: str,
    *,
    before: int | None = None,
    pinned: int | None | EllipsisType = ...,
    actor: Actor,
) -> tuple[int, int]:
    """Drop a file's old versions (all, or those below seq ``before``),
    keeping the head: ``(versions dropped, bytes that left the counts)``.
    Bytes another version or entry references stay. A memo's record shows
    who cleared it. For the person only: no surface an agent uses offers it.
    For whoever manages the space (``access.managing``), as ``purge`` is.
    ``pinned``, when given, is the memo's pinned final as the caller was
    shown it: the clear keeps that version only while it is pinned, so one
    whose pin moved since is refused ``changed`` and drops nothing."""
    refuse_read_only(space)
    managing(space)
    # It only frees, so it is never refused for room. A clear that dropped
    # anything is a change to the file, which the feed carries.
    async with writes.upkeep(space.space_id, await limits(space)) as tx:
        if space.grant_workspace_id:
            await space_rows.hold_grant(tx.cur, space)
        found = await tx.file(entry_id)
        if pinned is not ... and (found.memo.final_seq if found.memo else None) != pinned:
            raise DriveError(
                "changed",
                f"The final version of {found.path} changed since its versions were listed."
                " List them again before clearing.",
            )
        cleared = await retention.clear(tx, found, before)
        if cleared[0] and found.has_record:
            await memos.add_event(tx, found, actor, "clear", note=None, cleared=cleared[0])
    if cleared[0]:
        await feed.announce(space.space_id)
    return cleared


def _taken_down(space: Space) -> bool:
    """Whether what left ``space`` is out of the caller's sight: a knowledge
    base's unpublished and withdrawn files, which only its managers see (a
    team's admins; no one in langalpha for the organization's)."""
    return space.purpose == "knowledge" and not space.manager


async def trashed(space: Space, *, limit: int | None = None) -> list[TrashItem]:
    """Trash items, newest first, at most ``limit`` of them. A knowledge
    base's trash is what was taken down from it, for its managers only."""
    if _taken_down(space):
        raise DriveError(
            "forbidden", "Only the knowledge base's managers see what was unpublished from it."
        )
    return await reads.trashed(space.space_id, limit)


async def cursor(space: Space) -> int:
    """The space's last change number: ``changes`` from it answers what
    comes after."""
    return await reads.cursor(space.space_id)


async def changes(
    space: Space, since: int, *, wait: float = 0, limit: int | None = None
) -> Changes:
    """What changed after ``since``. With ``wait`` (seconds, at most
    ``CHANGES_WAIT_MAX_S``) and nothing yet, holds until something changes
    or the wait ends, then answers empty with the same cursor. Past ``limit``
    changed entries the answer is ``resync``: read the whole space instead."""
    wait = max(0.0, min(float(wait), CHANGES_WAIT_MAX_S))
    if wait == 0:
        return await reads.changes(space.space_id, since, limit)
    deadline = time.monotonic() + wait
    with feed.Waiter(space.space_id) as waiter:
        while True:
            found = await reads.changes(space.space_id, since, limit)
            left = deadline - time.monotonic()
            if found.entries or found.resync or found.cursor != since or left <= 0:
                return found
            await waiter.sleep(left)


# --- writes ---------------------------------------------------------------


def note_of(note: str | None) -> str | None:
    note = (note or "").strip()
    return note[:NOTE_MAX] or None


@asynccontextmanager
async def changing(
    space: Space, bounds: Limits | None = None, *, publishing: bool = False
) -> AsyncIterator[writes.Tx]:
    """A change to the space under its lock; once it commits, a ``changes``
    call waiting on the space wakes, and each file it gave a new head is
    handed on: the one place every committed version passes, whatever made
    it (a save, a rename, a restore, an undo). A space that changes only by
    publishing is refused (``refuse_read_only``) unless this is a publish
    (``publishing``, set only by ``knowledge``)."""
    if not publishing:
        refuse_read_only(space)
    async with writes.locked(space.space_id, bounds or await limits(space)) as tx:
        if space.grant_workspace_id:
            await space_rows.hold_grant(tx.cur, space)
        yield tx
    await _handed_on(space, tx)


@asynccontextmanager
async def _changing_both(
    space: Space, to: Space, *, publishing: bool = False, moving: bool = False
) -> AsyncIterator[tuple[writes.Tx, writes.Tx]]:
    """``changing`` for a change that reads ``space`` and writes ``to``:
    one transaction under both locks, the same one twice when they are one
    space. ``to`` must be writable, or this a publish; ``space`` is only
    read here unless moving the original."""
    if not publishing:
        refuse_read_only(to)
    spaces = {space.space_id: space, to.space_id: to}
    bounds = {space_id: await limits(each) for space_id, each in spaces.items()}
    async with writes.locked_all(bounds, pooled=_share_allowance(space, to)) as txs:
        for key, each in sorted(spaces.items()):
            if each.grant_workspace_id:
                await space_rows.hold_grant(txs[key].cur, each, write=moving or key == to.space_id)
        yield txs[space.space_id], txs[to.space_id]
    for space_id, tx in txs.items():
        await _handed_on(spaces[space_id], tx)


async def _handed_on(space: Space, tx: writes.Tx) -> None:
    """What follows a commit: a ``changes`` call waiting on the space wakes
    when the change shows there, and each file given a new head is handed
    on. A link kept updated follows the files it carries."""
    from src.server.services.artifacts.drive_links import follow_change

    if tx.changed:
        await feed.announce(space.space_id)
        if space.purpose == "files":
            follow_change(space)
    for entry in tx.heads:
        extract.after_write(space, entry)


async def write(
    space: Space,
    path: str,
    data: bytes,
    *,
    actor: Actor,
    expected_entry_id: str | None = None,
    expected_parent_id: str | None = None,
    if_match: str | None = None,
    if_none_match: bool = False,
    note: str | None = None,
    content_type: str | None = None,
    bounds: Limits | None = None,
    mark: dict[str, Any] | None = None,
) -> Entry:
    """Save ``data`` as the file at ``path``, making the folders above it.

    ``if_match`` is the head's sha256 the caller edited, or ``*`` for
    whatever file is there; ``if_none_match`` asks that nothing be at the
    path. Saves by one actor under one sitting are one version; the same
    bytes as the head record nothing. ``bounds``: the space's ``limits``
    when the caller has them already. ``mark``: a new file's memo mark
    (``memos.checked`` keys), set in the save's own transaction, so a file
    is never seen half made; only with ``if_none_match``.
    """
    if mark is not None:
        if not if_none_match or mark.get("memo") is not True:
            raise DriveError("invalid", "A file is made a memo as it is saved only when new")
        mark = memos.checked(mark)
    bounds = bounds or await limits(space)
    path = normalize(path)
    ref = await _bytes.described(path, data, bounds, content_type)
    stored = _bytes.for_store(ref)
    blob_user_id = None
    if stored:
        blob_user_id = space.bytes_owner
        if not await _bytes.registered(blob_user_id, ref.sha256):
            await room_for(
                space,
                path,
                ref,
                actor,
                expected_entry_id=expected_entry_id,
                expected_parent_id=expected_parent_id,
                if_match=if_match,
                if_none_match=if_none_match,
                bounds=bounds,
                note=note,
            )
            await _bytes.upload(blob_user_id, ref.sha256, data)
    return await save(
        space,
        path,
        ref,
        actor,
        data=None if stored else data,
        blob_user_id=blob_user_id,
        expected_entry_id=expected_entry_id,
        expected_parent_id=expected_parent_id,
        if_match=if_match,
        if_none_match=if_none_match,
        note=note,
        bounds=bounds,
        then=None if mark is None else _marking(actor, mark),
    )


def _marking(actor: Actor, mark: dict[str, Any]) -> Callable[[writes.Tx, Entry], Awaitable[None]]:
    async def then(tx: writes.Tx, entry: Entry) -> None:
        await memos.set_mark(tx, entry, actor, mark, note=None)

    return then


async def save(
    space: Space,
    path: str,
    ref: ContentRef,
    actor: Actor,
    *,
    data: bytes | None = None,
    blob_user_id: str | None = None,
    expected_entry_id: str | None = None,
    expected_parent_id: str | None = None,
    if_match: str | None = None,
    if_none_match: bool = False,
    note: str | None = None,
    bounds: Limits | None = None,
    then: Callable[[writes.Tx, Entry], Awaitable[None]] | None = None,
) -> Entry:
    """Record content described by ``ref`` as the file at ``path``: bytes
    the space or the store holds already (``blob_user_id``), or ``data``
    for the database. ``then`` runs in the same transaction, for a caller
    whose own record must land with the version."""
    async with changing(space, bounds) as tx:
        entry = await tx.save(
            normalize(path),
            ref,
            actor,
            data=data,
            blob_user_id=blob_user_id,
            expected_entry_id=expected_entry_id,
            expected_parent_id=expected_parent_id,
            if_match=if_match,
            if_none_match=if_none_match,
            note=note_of(note),
        )
        if then is not None:
            await then(tx, entry)
            entry = await tx.entry(entry.entry_id)
    return entry


async def room_for(
    space: Space,
    path: str,
    ref: ContentRef,
    actor: Actor,
    *,
    expected_entry_id: str | None = None,
    expected_parent_id: str | None = None,
    if_match: str | None,
    if_none_match: bool,
    bounds: Limits,
    note: str | None = None,
) -> None:
    """Refuse, before a file's bytes move, a save its commit would refuse:
    the commit's own code, run and rolled back, so bytes the space already
    holds, a sitting's fold and the history rule count as they will. The
    commit checks again; this spares a transfer that would be refused.
    ``ref`` names the bytes by digest where it is known and by a name no
    digest has where it is not."""
    refuse_read_only(space)

    async def preflight(tx: writes.Tx) -> None:
        if space.grant_workspace_id:
            await space_rows.hold_grant(tx.cur, space)
        await tx.save(
            normalize(path),
            ref,
            actor,
            blob_user_id=space.bytes_owner,
            expected_entry_id=expected_entry_id,
            expected_parent_id=expected_parent_id,
            if_match=if_match,
            if_none_match=if_none_match,
            note=note_of(note),
        )

    await writes.trial(space.space_id, bounds, preflight)


async def mkdir(space: Space, path: str, *, expected_parent_id: str | None = None) -> Entry:
    async with changing(space) as tx:
        return await tx.mkdir(normalize(path), expected_parent_id=expected_parent_id)


async def move(space: Space, src: str, dst: str) -> Entry:
    """Rename or move ``src`` to ``dst``; a folder takes everything under it."""
    async with changing(space) as tx:
        return await tx.move(normalize(src), normalize(dst))


#: Times a copy between spaces runs: once to learn which of the store's
#: bytes its destination lacks, then again each time its source gained more
#: while those were copied.
_LANDING_PASSES = 4


async def copy(
    space: Space, src: str, to: Space, dst: str, *, actor: Actor, keep_both: bool = False
) -> Entry:
    """Copy the entry at ``src`` in ``space``, with everything under a
    folder, to ``dst`` in ``to``, the same space or another: each file as it
    stands, a new file by ``actor``, and a memo still a memo. A name taken
    at ``dst`` refuses it (``exists``) unless ``keep_both``, which puts the
    copy beside under a numbered name."""
    src, dst = normalize(src), normalize(dst)
    landed = await landing(
        space,
        to,
        lambda a, b: copies.copy(
            a, b, src, dst, actor, owner=to.bytes_owner, keep_both=keep_both
        ),
    )
    return landed.entry


async def move_between(
    space: Space, src: str, to: Space, dst: str, *, actor: Actor
) -> copies.Moved:
    """Move the entry at ``src`` in ``space`` to ``dst`` in another space,
    ``to``: copied there as ``copy`` does, each file keeping who last saved
    it and when, and the original into ``space``'s trash (``trash_id``), at
    once or not at all. Its earlier versions and a memo's record stay with
    the original, which the members of ``space`` can restore."""
    if to.space_id == space.space_id:
        raise DriveError("invalid_path", "to_space names the space the entry is in")
    # The original goes to ``space``'s trash, a change there too.
    refuse_read_only(space)
    src, dst = normalize(src), normalize(dst)
    return await landing(
        space, to, lambda a, b: copies.move(a, b, src, dst, actor, owner=to.bytes_owner), moving=True
    )


async def landing[T: copies.Landed | Published](
    space: Space,
    to: Space,
    land: Callable[[writes.Tx, writes.Tx], Awaitable[T]],
    *,
    publishing: bool = False,
    moving: bool = False,
) -> T:
    """Commit what ``land`` writes from ``space`` into ``to``, once ``to``'s
    owner holds every byte of the store's that it names. A pass that finds
    some missing is rolled back, they are copied inside the store with no
    lock held, and it runs again. ``publishing``: as ``changing`` takes it."""
    held: set[str] = set()
    lacking: list[copies.Blob] = []
    for _ in range(_LANDING_PASSES):
        if lacking:
            await _bytes.hold_copies(to.bytes_owner, lacking)
            held.update(blob.sha256 for blob in lacking)
        try:
            async with _changing_both(space, to, publishing=publishing, moving=moving) as (a, b):
                landed = await land(a, b)
                lacking = [blob for blob in landed.blobs if blob.sha256 not in held]
                # Rolled back only once the commit's checks pass, so its own
                # refusals (no room, a name taken) come before any byte is copied.
                b.trial = bool(lacking)
            return landed
        except writes.Trial:
            pass
    raise DriveBusy()


async def rename(
    space: Space, src: str, dst: str, *, actor: Actor, replace: bool
) -> writes.Renamed:
    """A rename on a computer through its mount (``writes.Tx.rename``)."""
    async with changing(space) as tx:
        return await tx.rename(normalize(src), normalize(dst), actor, replace=replace)


async def trash(
    space: Space,
    path: str,
    *,
    actor: Actor,
    kind: Literal["file", "folder"] | None = None,
    empty: bool = False,
    if_match: str | None = None,
) -> str:
    """Move the entry at ``path``, and everything under it, to the trash;
    the answer is the id that restores them together. Deletes by one actor
    in one sitting within a minute share an id. ``kind`` must match
    what is there (``is_folder``, ``not_folder``), and ``empty`` refuses a
    folder that holds anything (``not_empty``), as ``rmdir`` does.
    ``if_match``: only while the file's head is that sha256 (``changed``)."""
    async with changing(space) as tx:
        return await trash_rows.trash(tx, normalize(path), actor, kind, empty, if_match)


async def restore(space: Space, trash_id: str) -> list[Entry]:
    """Bring a trash item back. Each top entry goes beside a live one on its
    path under a numbered name, and folders it sat in are made again."""
    trash_id = canonical_id(trash_id, "Nothing in the trash under that id")
    async with changing(space) as tx:
        return await trash_rows.restore(tx, trash_id)


async def purge(space: Space, trash_id: str | None = None) -> int:
    """Delete for good one delete in the trash, or the whole trash. For a
    person only: surfaces an agent uses do not offer it. A change cursor
    from before the newest purged notice must start over. In a knowledge
    base, the one change besides a publish, for its managers: an unpublished
    entry taken away before its days are up."""
    managing(space)
    if trash_id is not None:
        trash_id = canonical_id(trash_id, "Nothing in the trash under that id")
    async with writes.upkeep(space.space_id, await limits(space)) as tx:
        if space.grant_workspace_id:
            await space_rows.hold_grant(tx.cur, space)
        purged = await trash_rows.purge(tx, trash_id, None)
    if tx.changed:
        await feed.announce(space.space_id)
    return purged


async def maintain(space_id: str) -> None:
    """What the sweep does for a space, under one lock: recount it (a drift
    is corrected and logged), purge the trash and tombstones past their
    days, drop undo copies whose time is up, free released copies past
    their grace; committing bounds the trash."""
    bounds = await _space_limits(space_id)
    # Never refused for room: a recount that raises the live bytes of a
    # space over its allowance must still commit, or it is never healed.
    async with writes.upkeep(space_id, bounds) as tx:
        drift = await retention.reconcile(tx)
        if drift:
            # Counted wrong somewhere; healed here, and shown so it is found.
            logger.warning("[Drive] space %s counters drifted, corrected: %s", space_id, drift)
        await trash_rows.purge(tx, None, _config().trash_days)
        await retention.expire(tx)
        await retention.free_released(tx, older_than_seconds=bounds.history.grace_seconds)
    # Freeing released copies moves no count a client reads; the rest take a
    # change number when they change anything, the trash's bound at commit too.
    if tx.changed:
        await feed.announce(space_id)


async def restore_version(
    space: Space, entry_id: str, seq: int, *, actor: Actor, note: str | None = None
) -> Entry:
    """Make version ``seq``'s content the head again, as a new version that
    names the one it came from."""
    async with changing(space) as tx:
        return await tx.restore_version(entry_id, seq, actor, note_of(note))

