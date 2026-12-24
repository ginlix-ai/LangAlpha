"""Drive reads. None of them lock: a reader sees the last committed change."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from itertools import takewhile
from typing import Any

from psycopg.rows import dict_row, tuple_row

from src.server.database.drive.keys import at_or_below, path_key, split_path
from src.server.database.drive.policy import CLEARED, HISTORY_SQL
from src.server.database.drive.records import (
    COUNTS_SQL,
    ENTRY_COLUMNS,
    ENTRY_FROM,
    EXPIRED_SQL,
    LIVE_SQL,
    TOMBSTONE_HOURS,
    VERSION_COLUMNS,
    Changes,
    Content,
    DriveError,
    Entry,
    HistoryRule,
    TrashItem,
    Version,
    a_file,
    entry_from_row,
    version_from_row,
)
from src.server.database.pool import get_db_connection
from src.server.utils.pg_sanitize import normalize_uuid

async def fetch(sql: str, params: dict[str, Any], conn=None) -> list[dict[str, Any]]:
    """The rows ``sql`` reads, as dicts, on ``conn`` or a pooled connection."""
    async with get_db_connection(conn) as c:
        async with c.cursor(row_factory=dict_row) as cur:
            await cur.execute(sql, params)
            return list(await cur.fetchall())


@asynccontextmanager
async def snapshot() -> AsyncIterator[Any]:
    """A connection whose reads all see one committed state, from its first."""
    async with get_db_connection() as conn:
        async with conn.transaction():
            await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            yield conn


async def live_entry(
    space_id: str, *, path: str | None = None, entry_id: str | None = None, conn=None
) -> Entry | None:
    if entry_id is not None:
        where, params = "e.entry_id = %(id)s", {"id": entry_id}
    else:
        where, params = "e.path_key = %(key)s", {"key": path_key(path or "")}
    found = await fetch(
        f"SELECT {ENTRY_COLUMNS} FROM {ENTRY_FROM}"
        f" WHERE e.space_id = %(space)s AND e.deleted_at IS NULL AND {where}",
        {"space": space_id, **params},
        conn,
    )
    return entry_from_row(found[0]) if found else None


async def live_paths(space_id: str, entry_ids: list[str]) -> dict[str, str]:
    rows = await fetch(
        "SELECT entry_id, path FROM drive_entries WHERE space_id = %(space)s"
        " AND deleted_at IS NULL AND entry_id = ANY(%(ids)s::uuid[])",
        {"space": space_id, "ids": entry_ids},
    )
    return {str(row["entry_id"]): row["path"] for row in rows}


async def entry_by_id(space_id: str, entry_id: str, conn=None) -> Entry | None:
    """The entry ``entry_id`` names, live or deleted (``deleted_at``): in the
    trash (``trash_id``) or a tombstone."""
    found = await fetch(
        f"SELECT {ENTRY_COLUMNS} FROM {ENTRY_FROM}"
        " WHERE e.space_id = %(space)s AND e.entry_id = %(id)s",
        {"space": space_id, "id": entry_id},
        conn,
    )
    return entry_from_row(found[0]) if found else None


async def live_file(space_id: str, entry_id: str, conn=None) -> Entry:
    """The live file ``entry_id`` names, any spelling of an id; refused as
    ``a_file`` refuses."""
    canonical = normalize_uuid(entry_id)
    found = await live_entry(space_id, entry_id=canonical, conn=conn) if canonical else None
    return a_file(found)


async def live_files_at(space_id: str, keys: list[str]) -> list[Entry]:
    """The live files whose paths' keys (``path_key``) are among ``keys``."""
    if not keys:
        return []
    rows = await fetch(
        f"SELECT {ENTRY_COLUMNS} FROM {ENTRY_FROM}"
        " WHERE e.space_id = %(space)s AND e.deleted_at IS NULL"
        " AND e.kind = 'file' AND e.path_key = ANY(%(keys)s::text[])",
        {"space": space_id, "keys": keys},
    )
    return [entry_from_row(r) for r in rows]


async def writers_of(entry_ids: list[str]) -> set[str]:
    """Everyone who saved the files: their versions' savers, and those of the
    versions they dropped or of the file they were copied from. ``not_found``
    when one was purged, since who saved it went with it."""
    rows = await fetch(
        "SELECT e.entry_id::text AS id, e.past_savers || ARRAY("
        "SELECT v.actor_user_id::text FROM drive_versions v WHERE v.entry_id = e.entry_id"
        ") AS savers FROM drive_entries e WHERE e.entry_id = ANY(%(ids)s::uuid[])",
        {"ids": entry_ids},
    )
    if {r["id"] for r in rows} != set(entry_ids):
        raise DriveError("not_found", "A file was deleted for good")
    return {saver for r in rows for saver in r["savers"]}


async def children(space_id: str, parent: str, *, conn=None) -> list[Entry]:
    rows = await fetch(
        f"SELECT {ENTRY_COLUMNS} FROM {ENTRY_FROM}"
        " WHERE e.space_id = %(space)s AND e.deleted_at IS NULL AND e.parent = %(parent)s"
        " ORDER BY e.kind DESC, lower(e.name)",
        {"space": space_id, "parent": parent},
        conn,
    )
    return [entry_from_row(r) for r in rows]


#: Entries at or below a folder, by its key: under byte order (``path_key``
#: is ``COLLATE "C"``) everything below ``k`` sorts from ``k/`` up to ``k0``,
#: ``0`` being the byte after ``/``, so the live path index finds the subtree.
_BELOW = "e.path_key >= %(under_key)s || '/' AND e.path_key < %(under_key)s || '0'"
_AT_OR_BELOW = f"(e.path_key = %(under_key)s OR ({_BELOW}))"


async def subtree(space_id: str, under: str) -> list[Entry]:
    """Every live entry below ``under`` (a folder's own path), or the whole
    space for ``''``."""
    rows = await fetch(
        f"SELECT {ENTRY_COLUMNS} FROM {ENTRY_FROM}"
        " WHERE e.space_id = %(space)s AND e.deleted_at IS NULL"
        + (f" AND {_BELOW}" if under else "")
        + " ORDER BY e.path",
        {"space": space_id, "under_key": path_key(under)},
    )
    return [entry_from_row(r) for r in rows]


async def page_reads(space_id: str, page_id: str, file_id: str) -> bool:
    """Whether a live page's view reads the file: any in its space, unless the
    page came in a copy saved from someone's link. Then it reads at and below
    the top of that copy, the page itself or the highest folder above it with
    every step between of the same copy. A copy saved inside another is one
    of its own."""
    # One committed tree, so a move never parts the page from the folders
    # above it, nor puts another file where one of the copy's was.
    async with snapshot() as conn:
        found = await fetch(
            "SELECT entry_id::text AS id, path, from_link FROM drive_entries"
            " WHERE space_id = %(space)s AND entry_id = ANY(%(ids)s::uuid[])"
            " AND deleted_at IS NULL",
            {"space": space_id, "ids": [page_id, file_id]},
            conn,
        )
        live = {r["id"]: r for r in found}
        if page_id not in live or file_id not in live:
            return False
        page = live[page_id]
        if page["from_link"] is None:
            return True
        steps = [path_key(page["path"])]
        while "/" in steps[-1]:
            steps.append(split_path(steps[-1])[0])
        marked = await fetch(
            "SELECT path_key FROM drive_entries WHERE space_id = %(space)s"
            " AND deleted_at IS NULL AND from_link = %(copy)s AND path_key = ANY(%(steps)s)",
            {"space": space_id, "steps": steps, "copy": page["from_link"]},
            conn,
        )
    keys = {r["path_key"] for r in marked}
    top = list(takewhile(keys.__contains__, steps))[-1]
    return at_or_below(live[file_id]["path"], top)


async def versions(
    entry_id: str, rule: HistoryRule, conn=None
) -> tuple[list[Version], bool]:
    """A file's versions, newest first, and whether its head is too large to
    keep as an undo copy once replaced. ``expires_at`` is the undo copy's
    end (``policy.HISTORY_SQL``): the file's undo window."""
    rows = await fetch(
        f"WITH {HISTORY_SQL}"
        f" SELECT {VERSION_COLUMNS},"
        " CASE WHEN h.role = 'undo' THEN e.undo_until END AS expires_at,"
        " (h.role = 'head' AND NOT h.small AND NOT h.memo) AS head_large"
        " FROM drive_versions v JOIN history h ON h.entry_id = v.entry_id AND h.seq = v.seq"
        " JOIN drive_entries e ON e.entry_id = v.entry_id"
        " ORDER BY v.seq DESC",
        {"ids": [entry_id], "max": rule.max_bytes},
        conn,
    )
    # Popped from every row before any() looks: it stops at the first true.
    flags = [r.pop("head_large") for r in rows]
    large = any(flags)
    return [version_from_row(r) for r in rows], large


async def clearable(
    space_id: str, entry_id: str, rule: HistoryRule, before: int | None = None, conn=None
) -> tuple[int, int]:
    """What clearing a file's history drops, all of it or what lies below
    seq ``before``: how many versions (those ``policy.CLEARED`` names, as the
    clear reads them) and the bytes it takes out of the counts, theirs that
    no version left behind references."""
    rows = await fetch(
        f"WITH {HISTORY_SQL},"
        " dropped AS (SELECT seq, sha256 FROM history WHERE role = ANY(%(roles)s)"
        " AND (%(before)s::int IS NULL OR seq < %(before)s::int))"
        """
        SELECT (SELECT count(*) FROM dropped) AS versions,
               (SELECT COALESCE(sum(c.byte_len), 0) FROM drive_contents c
                 WHERE c.space_id = %(space)s AND c.released_at IS NULL
                   AND c.sha256 IN (SELECT sha256 FROM dropped)
                   AND NOT EXISTS (
                       SELECT 1 FROM drive_versions o
                        WHERE o.space_id = c.space_id AND o.sha256 = c.sha256
                          AND NOT (o.entry_id = %(id)s
                                   AND o.seq IN (SELECT seq FROM dropped)))) AS n
        """,
        {
            "space": space_id,
            "id": entry_id,
            "ids": [entry_id],
            "max": rule.max_bytes,
            "roles": list(CLEARED),
            "before": before,
        },
        conn,
    )
    return int(rows[0]["versions"]), int(rows[0]["n"])


async def content_of(space_id: str, entry_id: str, seq: int) -> Content | None:
    found = await fetch(
        "SELECT c.space_id::text AS space_id, c.sha256, c.byte_len AS size, v.is_text,"
        " v.content_type, c.blob_user_id"
        " FROM drive_versions v JOIN drive_contents c"
        " ON c.space_id = %(space)s AND c.sha256 = v.sha256"
        " WHERE v.entry_id = %(id)s AND v.seq = %(seq)s",
        {"space": space_id, "id": entry_id, "seq": seq},
    )
    return Content(**found[0]) if found else None


async def held_bytes(space_id: str, sha256: str, offset: int, length: int) -> bytes:
    """A slice of bytes the database holds, read without the rest of the row."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(
                "SELECT substring(content FROM %s FOR %s) FROM drive_contents"
                " WHERE space_id = %s AND sha256 = %s AND content IS NOT NULL",
                (offset + 1, length, space_id, sha256),
            )
            row = await cur.fetchone()
    if row is None:
        raise DriveError("not_found", "The file's content is gone")
    return bytes(row[0])


async def content_by_sha(
    space_id: str, sha256: str, *, live_only: bool = False
) -> Content | None:
    """Content the space holds under ``sha256``, whichever version has it.
    ``live_only``: only while a version of a live entry references it, so
    bytes only the trash, a withdrawn file or a released copy holds are
    not found (a knowledge base's reader, who may not see what was taken
    down)."""
    live = (
        " AND EXISTS (SELECT 1 FROM drive_versions v"
        " JOIN drive_entries e ON e.entry_id = v.entry_id AND e.deleted_at IS NULL"
        " WHERE v.space_id = c.space_id AND v.sha256 = c.sha256)"
        if live_only
        else ""
    )
    found = await fetch(
        "SELECT c.space_id::text AS space_id, c.sha256, c.byte_len AS size, c.is_text,"
        " 'application/octet-stream' AS content_type, c.blob_user_id FROM drive_contents c"
        " WHERE c.space_id = %(space)s AND c.sha256 = %(sha)s" + live,
        {"space": space_id, "sha": sha256},
    )
    return Content(**found[0]) if found else None


_CHOSEN = " AND e.entry_id = ANY(%(ids)s::uuid[])"


async def texts(
    space_id: str,
    entry_ids: list[str] | None,
    after: str | None,
    limit: int,
    max_bytes: int,
    under: str | None = None,
) -> list[tuple[Entry, bytes]]:
    """A page of live text files the database holds, by entry id after
    ``after``: at most ``limit`` files and, past the first, ``max_bytes`` of
    text. The sizes are read before the bytes, so a page of large files is
    never all read only to be cut. ``under`` (a stored path) keeps those at
    or below it. Paged on the uuid itself, never its text, so each page
    walks the primary key from where the last one ended."""
    where = (
        " WHERE e.space_id = %(space)s AND e.deleted_at IS NULL AND e.kind = 'file'"
        " AND v.is_text AND c.content IS NOT NULL"
    )
    if after is not None:
        where += " AND e.entry_id > %(after)s::uuid"
    if under is not None:
        where += f" AND {_AT_OR_BELOW}"
    params = {
        "space": space_id,
        "ids": entry_ids,
        "after": after,
        "limit": limit,
        "under_key": path_key(under) if under is not None else None,
    }
    joined = (
        f" FROM {ENTRY_FROM}"
        " JOIN drive_contents c ON c.space_id = e.space_id AND c.sha256 = v.sha256"
    )
    # One snapshot: a head replaced between the two reads would otherwise
    # bring bytes the sizing never counted.
    async with get_db_connection() as conn:
        async with conn.transaction():
            await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            sized = await fetch(
                f"SELECT e.entry_id::text AS entry_id, c.byte_len{joined}{where}"
                f"{'' if entry_ids is None else _CHOSEN} ORDER BY e.entry_id LIMIT %(limit)s",
                params,
                conn,
            )
            chosen, total = [], 0
            for row in sized:
                if chosen and total + row["byte_len"] > max_bytes:
                    break
                chosen.append(row["entry_id"])
                total += row["byte_len"]
            if not chosen:
                return []
            rows = await fetch(
                f"SELECT {ENTRY_COLUMNS}, c.content{joined}{where}{_CHOSEN}"
                " ORDER BY e.entry_id LIMIT %(limit)s",
                {**params, "ids": chosen},
                conn,
            )
    held = [bytes(r.pop("content")) for r in rows]
    return [(entry_from_row(r), data) for r, data in zip(rows, held, strict=True)]


async def trashed(space_id: str, limit: int | None = None) -> list[TrashItem]:
    """Trash items newest first; a rename's tombstone is never one."""
    rows = await fetch(
        f"""
        SELECT * FROM (
            SELECT DISTINCT ON (e.trash_id) {ENTRY_COLUMNS},
                   count(*) OVER (PARTITION BY e.trash_id) AS group_size
              FROM {ENTRY_FROM}
             WHERE e.space_id = %(space)s AND e.ended = 'trash'
             ORDER BY e.trash_id, length(e.path)
        ) t ORDER BY deleted_at DESC, trash_id
        """
        + (" LIMIT %(limit)s" if limit is not None else ""),
        {"space": space_id, "limit": limit},
    )
    return [
        TrashItem(
            trash_id=r["trash_id"],
            entries=r.pop("group_size"),
            deleted_at=r["deleted_at"],
            deleted_by=r["deleted_by"],
            entry=entry_from_row(r),
        )
        for r in rows
    ]


async def usage(space_id: str) -> tuple[int, int, int]:
    """Bytes live files keep, bytes only deleted entries keep, and the
    entries counted against the space's limit: every row, the trash and
    delete notices too. Read off the space's own row (``COUNTS_SQL``)."""
    rows = await fetch(COUNTS_SQL, {"space": space_id})
    if not rows:
        raise DriveError("not_found", "No such space")
    return int(rows[0]["live"]), int(rows[0]["trash"]), int(rows[0]["entries"])


async def usages_and_cursors(space_ids: list[str]) -> dict[str, tuple[int, int, int, int]]:
    """``usage`` and ``cursor`` of each of ``space_ids`` by id, in one
    statement, so a listing reads every space it shows on one connection.
    A space no row names is left out."""
    if not space_ids:
        return {}
    rows = await fetch(
        f"""
        SELECT space_id::text AS space_id,
               {LIVE_SQL} AS live,
               gone_bytes AS trash,
               entry_count AS entries,
               change_seq
          FROM drive_spaces
         WHERE space_id = ANY(%(spaces)s::uuid[])
        """,
        {"spaces": space_ids},
    )
    return {
        r["space_id"]: (int(r["live"]), int(r["trash"]), int(r["entries"]), r["change_seq"])
        for r in rows
    }


async def cursor(space_id: str) -> int:
    """The space's last change number, for ``changes`` to start after."""
    found = await fetch(
        "SELECT change_seq FROM drive_spaces WHERE space_id = %(space)s", {"space": space_id}
    )
    if not found:
        raise DriveError("not_found", "No such space")
    return found[0]["change_seq"]


async def changes(space_id: str, since: int, limit: int | None = None) -> Changes:
    """One snapshot, so the cursor covers exactly the rows returned.

    One change can touch many rows (a folder move takes all under it, at one
    sequence number), so a page cannot end inside it; past ``limit`` rows the
    answer is ``resync``, and the caller reads the whole space instead.
    """
    async with get_db_connection() as conn:
        async with conn.transaction():
            await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            space = await fetch(
                "SELECT change_seq, purged_seq FROM drive_spaces WHERE space_id = %(space)s",
                {"space": space_id},
                conn,
            )
            if not space:
                raise DriveError("not_found", "No such space")
            cursor, purged = space[0]["change_seq"], space[0]["purged_seq"]
            if since < purged or since > cursor:
                return Changes(entries=[], cursor=cursor, resync=True)
            if since == cursor:
                return Changes(entries=[], cursor=cursor, resync=False)
            rows = await fetch(
                f"SELECT {ENTRY_COLUMNS} FROM {ENTRY_FROM}"
                " WHERE e.space_id = %(space)s AND e.changed_seq > %(since)s"
                " ORDER BY e.changed_seq, e.path"
                + (" LIMIT %(limit)s" if limit is not None else ""),
                {"space": space_id, "since": since, "limit": (limit or 0) + 1},
                conn,
            )
    if limit is not None and len(rows) > limit:
        return Changes(entries=[], cursor=cursor, resync=True)
    return Changes(entries=[entry_from_row(r) for r in rows], cursor=cursor, resync=False)


#: The space kinds this build maintains; the sweep passes over any other.
_KNOWN_KIND = "s.kind IN ('personal', 'org', 'team', 'kb_org', 'kb_team')"


async def spaces_to_maintain(trash_days: int, grace_seconds: int, limit: int) -> list[str]:
    """Spaces the sweep has work in: trash or tombstones past their days,
    released copies past their grace, or undo copies whose time is up
    (``ix_drive_entries_undo``), at most ``limit`` of each. Of the last,
    those whose copy has been due longest: a pass ends a batch of each
    space's windows, so with more spaces due than a pass takes, one left
    out is first in a later pass. A space of a kind this build does not know
    is left alone, and is passed over before each limit, so it never takes a
    known space's place in a pass."""
    rows = await fetch(
        f"""
        (SELECT DISTINCT e.space_id::text AS space_id FROM drive_entries e
           JOIN drive_spaces s ON s.space_id = e.space_id
          WHERE {_KNOWN_KIND} AND {EXPIRED_SQL} LIMIT %(limit)s)
        UNION
        (SELECT DISTINCT c.space_id::text FROM drive_contents c
           JOIN drive_spaces s ON s.space_id = c.space_id
          WHERE {_KNOWN_KIND} AND c.released_at < now() - make_interval(secs => %(grace)s) LIMIT %(limit)s)
        UNION
        (SELECT e.space_id::text FROM drive_entries e
           JOIN drive_spaces s ON s.space_id = e.space_id
          WHERE {_KNOWN_KIND} AND e.undo_until <= now() AND e.deleted_at IS NULL
          GROUP BY e.space_id ORDER BY min(e.undo_until) LIMIT %(limit)s)
        """,
        {"days": trash_days, "hours": TOMBSTONE_HOURS, "grace": grace_seconds, "limit": limit},
    )
    return [r["space_id"] for r in rows]
