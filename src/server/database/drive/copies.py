"""Copying an entry and everything under it, into its own space or another.

A copy is a new file: its first version is the source's head, made by
whoever copies, and a memo is still a memo, with a record that starts there
(final only when that head is the version that was made final). A move
between two spaces is that copy and the source into its own space's trash,
in one transaction: the earlier versions and a memo's record stay with the
original, which the members of the space it left can restore, and each
moved file keeps who last saved it and when.

Both spaces' locks are held throughout, so rows are written a table at a
time, whatever the size of the folder; only a memo's mark is set one file at
a time, through ``memos.set_mark``, which owns what a mark means. A publish
to a knowledge base (``publishing``) writes through the same pieces.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from src.server.database.drive import aside, memos, trash
from src.server.database.drive.keys import (
    check_under,
    path_bytes,
    path_depth,
    path_key,
    split_path,
)
from src.server.database.drive.records import ACTOR_COLUMNS, Actor, DriveError, Entry

if TYPE_CHECKING:
    from src.server.database.drive.writes import Tx


@dataclass(frozen=True)
class Blob:
    """Bytes the store holds for the source's space, which the destination's
    owner must hold too before a row there naming them commits."""

    holder: str
    sha256: str
    size: int


@dataclass(frozen=True)
class Landed:
    #: Every entry made at the destination, the top (the file, or the
    #: folder) first.
    made: list[Entry]
    #: The store's bytes the destination had no row for as this ran. The
    #: caller commits only once the destination's owner holds each.
    blobs: list[Blob]

    @property
    def entry(self) -> Entry:
        return self.made[0]


@dataclass(frozen=True)
class Moved(Landed):
    #: The trash item the original went to, in the space it left.
    trash_id: str
    #: The entries that ended there, deepest first, and the change number
    #: they ended at.
    ended: list[str]
    ended_seq: int


#: A live entry and each live entry under it, in path order, found by the
#: range of ``path_key`` below its top (``reads._BELOW``) on the live path
#: index: what a copy reads of its source, and a publish of the entry it
#: brings up to date.
_SUBTREE_SQL = """
    SELECT e.entry_id::text AS id, e.path, e.kind, e.head_seq, v.sha256,
           v.byte_len AS size, v.content_type, v.is_text,
           COALESCE(m.is_memo, false) AS memo, m.tickers,
           -- Revised since it was made final: the head is a draft of the next.
           CASE WHEN m.status = 'final' AND m.final_seq IS DISTINCT FROM e.head_seq
                THEN 'draft' ELSE m.status END AS status
      FROM drive_entries e
      LEFT JOIN drive_versions v ON v.entry_id = e.entry_id AND v.seq = e.head_seq
      LEFT JOIN drive_memos m ON m.entry_id = e.entry_id
     WHERE e.space_id = %(space)s AND e.deleted_at IS NULL
       AND (e.entry_id = %(id)s
            OR (e.path_key >= %(key)s || '/' AND e.path_key < %(key)s || '0'))
     ORDER BY e.path
"""

_UNHELD_SQL = """
    SELECT c.blob_user_id AS holder, c.sha256, c.byte_len AS size
      FROM drive_contents c
     WHERE c.space_id = %(src)s AND c.sha256 = ANY(%(shas)s) AND c.blob_user_id IS NOT NULL
       AND NOT EXISTS (SELECT 1 FROM drive_contents d
                        WHERE d.space_id = %(dst)s AND d.sha256 = c.sha256)
"""

# The destination keeps a row it has, counted again if it was waiting to be
# freed. Text the source's database holds moves into the destination's too
# where its store held those bytes, as ``Tx.retain`` does for a save.
_CONTENTS_SQL = """
    INSERT INTO drive_contents (space_id, sha256, byte_len, is_text, content, blob_user_id)
    SELECT %(dst)s, c.sha256, c.byte_len, c.is_text, c.content,
           CASE WHEN c.blob_user_id IS NOT NULL THEN %(owner)s END
      FROM drive_contents c
     WHERE c.space_id = %(src)s AND c.sha256 = ANY(%(shas)s)
    ON CONFLICT (space_id, sha256) DO UPDATE SET
        released_at = NULL,
        is_text = drive_contents.is_text
                  OR (drive_contents.content IS NULL AND EXCLUDED.content IS NOT NULL),
        content = COALESCE(drive_contents.content, EXCLUDED.content),
        blob_user_id = CASE WHEN EXCLUDED.content IS NULL THEN drive_contents.blob_user_id END
     WHERE drive_contents.released_at IS NOT NULL
        OR (drive_contents.content IS NULL AND EXCLUDED.content IS NOT NULL)
"""

_ENTRIES_SQL = """
    INSERT INTO drive_entries (entry_id, space_id, path, path_key, parent, name, kind,
                               head_seq, changed_seq, created_at, modified_at, past_savers)
    SELECT u.made, %(space)s, u.path, u.key, u.parent, u.name, e.kind,
           CASE WHEN e.kind = 'file' THEN 1 END, %(seq)s,
           CASE WHEN %(moved)s THEN e.created_at ELSE now() END,
           CASE WHEN %(moved)s THEN e.modified_at ELSE now() END,
           ARRAY(SELECT unnest(e.past_savers) UNION
                 SELECT v.actor_user_id FROM drive_versions v WHERE v.entry_id = e.entry_id)
      FROM unnest(%(ids)s::uuid[], %(made)s::uuid[], %(paths)s::text[], %(keys)s::text[],
                  %(parents)s::text[], %(names)s::text[])
           AS u(id, made, path, key, parent, name)
      JOIN drive_entries e ON e.entry_id = u.id
"""

_ACTOR = ", ".join(ACTOR_COLUMNS.values())
# A moved file's one version is its head as it was saved: by whom, when and
# why. Its check-out and its sitting were the source's and are over.
_KEPT = [column for column in ACTOR_COLUMNS.values() if column != "sitting"]

_MOVED_VERSIONS_SQL = f"""
    INSERT INTO drive_versions (entry_id, space_id, seq, sha256, byte_len, content_type,
                                is_text, {", ".join(_KEPT)}, note, created_at)
    SELECT u.made, %(space)s, 1, v.sha256, v.byte_len, v.content_type, v.is_text,
           {", ".join(f"v.{column}" for column in _KEPT)}, v.note, v.created_at
      FROM unnest(%(ids)s::uuid[], %(made)s::uuid[]) AS u(id, made)
      JOIN drive_entries e ON e.entry_id = u.id
      JOIN drive_versions v ON v.entry_id = e.entry_id AND v.seq = e.head_seq
"""

_COPIED_VERSIONS_SQL = f"""
    INSERT INTO drive_versions (entry_id, space_id, seq, sha256, byte_len, content_type,
                                is_text, {_ACTOR})
    SELECT u.made, %(space)s, 1, v.sha256, v.byte_len, v.content_type, v.is_text,
           {", ".join(f"%({field})s" for field in ACTOR_COLUMNS)}
      FROM unnest(%(ids)s::uuid[], %(made)s::uuid[]) AS u(id, made)
      JOIN drive_entries e ON e.entry_id = u.id
      JOIN drive_versions v ON v.entry_id = e.entry_id AND v.seq = e.head_seq
"""


async def copy(
    src: Tx, dst: Tx, path: str, to: str, actor: Actor, *, owner: str, keep_both: bool = False
) -> Landed:
    """Copy the entry at ``path`` in ``src``'s space to ``to`` in ``dst``'s
    (``src`` itself for a copy inside one space), each file a new one by
    ``actor``. ``owner`` holds ``dst``'s bytes in the store.

    A name taken at ``to`` refuses the copy (``exists``) unless
    ``keep_both``, which puts it beside under a numbered name.
    """
    found = await src.found(path)
    rows = await subtree(src, found)
    inside = path_key(to).startswith(path_key(found.path) + "/")
    if src.space_id == dst.space_id and found.kind == "folder" and inside:
        raise DriveError("invalid_path", "A folder cannot be copied into itself")
    return await land(
        src, dst, found, rows, to, actor, owner=owner, keep_both=keep_both, moved=False
    )


async def move(src: Tx, dst: Tx, path: str, to: str, actor: Actor, *, owner: str) -> Moved:
    """Move the entry at ``path`` in ``src``'s space to ``to`` in ``dst``'s,
    another space: copied there, each file as its head was last saved, and
    the original into ``src``'s trash by ``actor``. A name taken at ``to``
    refuses it (``exists``)."""
    found = await src.found(path)
    rows = await subtree(src, found)
    landed = await land(
        src, dst, found, rows, to, actor, owner=owner, keep_both=False, moved=True
    )
    # An item of its own, so restoring it undoes this move and nothing the
    # same person deleted just before it.
    trash_id = str(uuid.uuid4())
    await trash.end(src, found, actor, trash_id)
    for r in rows:
        if r["memo"]:
            # Moved by name, not renamed aside by a command: a save to its
            # old path later does not take it back out of the trash.
            await aside.forget(src, r["id"])
    ended = [r["id"] for r in reversed(rows)]
    return Moved(landed.made, landed.blobs, trash_id, ended, await src.seq())


async def subtree(tx: Tx, top: Entry) -> list[dict[str, Any]]:
    """A row for the live entry ``top`` and each live entry under it, in
    path order (``_SUBTREE_SQL``)."""
    return await tx.all(
        _SUBTREE_SQL, {"space": tx.space_id, "id": top.entry_id, "key": path_key(top.path)}
    )


async def land(
    src: Tx,
    dst: Tx,
    found: Entry,
    rows: list[dict[str, Any]],
    to: str,
    actor: Actor,
    *,
    owner: str,
    keep_both: bool,
    moved: bool,
) -> Landed:
    """Write ``rows`` (``found`` and what is under it) into ``dst`` at
    ``to``: content rows, entries and a first version each, then each memo's
    mark. ``moved`` keeps each file's times and its head's author; else they
    are now and ``actor``."""
    blobs = await carried(src, dst, rows, owner) if src.space_id != dst.space_id else []
    target = await _place(dst, found, to, rows, keep_both=keep_both)
    paths = [target + r["path"][len(found.path) :] for r in rows]
    made = await insert(dst, rows, paths, actor, moved=moved)
    for new, r in zip(made, rows):
        if r["memo"]:
            await marked_as(dst, await dst.entry(new), r, actor)
    return Landed(await dst.entries(made), blobs)


async def insert(
    dst: Tx, rows: list[dict[str, Any]], paths: list[str], actor: Actor, *, moved: bool
) -> list[str]:
    """A new entry in ``dst`` at each of ``paths`` for each of ``rows`` (in
    path order, so a folder comes before what is under it), each file with a
    first version, its source's head: as it was saved where ``moved``, else
    by ``actor`` now. The new ids, in the same order."""
    made = [str(uuid.uuid4()) for _ in rows]
    ids: dict[str, Any] = {"ids": [r["id"] for r in rows], "made": made, "space": dst.space_id}
    await dst.cur.execute(
        _ENTRIES_SQL,
        {
            **ids,
            "paths": paths,
            "keys": [path_key(p) for p in paths],
            "parents": [split_path(p)[0] for p in paths],
            "names": [split_path(p)[1] for p in paths],
            "seq": await dst.seq(),
            "moved": moved,
        },
    )
    if moved:
        await dst.cur.execute(_MOVED_VERSIONS_SQL, ids)
    else:
        await dst.cur.execute(_COPIED_VERSIONS_SQL, {**ids, **actor_params(actor)})
    dst.written.update(new for new, r in zip(made, rows) if r["kind"] == "file")
    return made


def actor_params(actor: Actor) -> dict[str, Any]:
    """``actor`` as the parameters ``ACTOR_COLUMNS`` name."""
    return {field: getattr(actor, field) for field in ACTOR_COLUMNS}


async def carried(src: Tx, dst: Tx, rows: list[dict[str, Any]], owner: str) -> list[Blob]:
    """Every content row the source's files point at, kept in ``dst`` too
    (``_CONTENTS_SQL``); the store's bytes ``dst``'s owner does not hold yet."""
    shas = sorted({r["sha256"] for r in rows if r["sha256"]})
    if not shas:
        return []
    between = {"src": src.space_id, "dst": dst.space_id, "shas": shas}
    blobs = [Blob(**r) for r in await dst.all(_UNHELD_SQL, between)]
    await dst.cur.execute(_CONTENTS_SQL, {**between, "owner": owner})
    return blobs


async def marked_as(dst: Tx, entry: Entry, source: dict[str, Any], actor: Actor) -> Entry:
    """``entry`` marked as its source is: a memo with the source's status
    and tickers, or none where the source is none."""
    if source["memo"]:
        change = {"memo": True, "status": source["status"], "tickers": tuple(source["tickers"] or ())}
    elif entry.is_memo:
        change = {"memo": False}
    else:
        return entry
    marked = await memos.set_mark(dst, entry, actor, change, note=None)
    return marked or entry


async def _place(
    dst: Tx, found: Entry, to: str, rows: list[dict[str, Any]], *, keep_both: bool
) -> str:
    """Where the copy's top lands: ``to`` under the folders it is given,
    made where missing, with room for every row; beside a taken name with
    ``keep_both``. Every path under it keeps the limits."""
    taken = await dst.live(to)
    if taken is not None and not keep_both:
        raise DriveError("exists", f"{taken.path} already exists")
    below = max(path_bytes(r["path"]) for r in rows) - path_bytes(found.path)
    deeper = max(path_depth(r["path"]) for r in rows) - path_depth(found.path)
    wanted = await dst.place(to, len(rows))
    target, n = wanted, 1
    while await dst.live(target) is not None:
        n += 1
        if n > trash.NAMES_TRIED:
            raise DriveError("exists", f"No free name beside {wanted}")
        target = trash.beside(wanted, n, folder=found.kind == "folder", below=below)
    check_under(target, below, deeper)
    return target
