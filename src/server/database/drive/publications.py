"""A knowledge base's record of what was published to it (migration 167): one
``kb_entries`` row per entry, with who published it first, its count of
publishes and whether it was unpublished, and one ``kb_publications`` row
per publish of it, ``seq`` counting its publishes. An entry's title, summary
and source are its last publish's.

Rows are written inside the publish's own locked transaction (``writes.Tx``
on the knowledge base), so a row and the versions it names commit together.
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any

from psycopg.types.json import Jsonb

from src.server.database.activity_events import decode_cursor, encode_cursor
from src.server.database.conversation.thread_reach import visible_sql
from src.server.database.drive.keys import path_key
from src.server.database.drive.reads import fetch

if TYPE_CHECKING:
    from src.server.database.drive.writes import Tx

TITLE_MAX = 200
SUMMARY_MAX = 1000
NOTE_MAX = 500
PAGE_MAX = 200

#: One publish of an entry.
_COLUMNS = """
    p.publication_id::text AS publication_id, p.root_entry_id::text AS root_entry_id,
    p.seq, p.title, p.summary, p.publisher_id, p.note, p.source_kind,
    p.source_space_id::text AS source_space_id, p.source_entry_id::text AS source_entry_id,
    p.source_path, p.source_thread_id::text AS source_thread_id, p.produced, p.published_at
"""

#: An entry as its last publish left it (``p``), with its own row (``k``)
#: and its top in the knowledge base (``d``): ``first_publisher_id``,
#: ``first_published_at``, ``last_published_at`` (the listing's order),
#: ``path``, ``kind``, ``memo`` (its top a memo), the space's ``org_id``, and
#: ``seq`` its count of publishes. Only a live entry has a live top.
_ENTRY = f"""
    SELECT {_COLUMNS}, k.space_id::text AS space_id, k.first_publisher_id,
           k.first_published_at, k.last_published_at, d.path, d.kind,
           COALESCE(m.is_memo, false) AS memo, s.org_id
      FROM kb_entries k
      JOIN kb_publications p ON p.root_entry_id = k.root_entry_id AND p.seq = k.last_seq
      JOIN drive_entries d ON d.entry_id = k.root_entry_id AND d.deleted_at IS NULL
      JOIN drive_spaces s ON s.space_id = k.space_id
      LEFT JOIN drive_memos m ON m.entry_id = k.root_entry_id
"""


async def record(
    tx: Tx,
    *,
    root_entry_id: str,
    title: str,
    summary: str,
    publisher_id: str,
    note: str | None,
    source: dict[str, Any],
    produced: dict[str, int],
) -> dict[str, Any]:
    """The publish just written in ``tx`` as the entry's next row, the entry
    made at its first. ``source`` holds ``source_kind`` and the pointer
    columns it uses; a thread's ``source_thread_ids`` every thread whose
    turns it shows (itself when left out). Under the knowledge base's lock,
    so two publishes of one entry take two numbers."""
    thread = source.get("source_thread_id")
    threads = sorted({*(source.get("source_thread_ids") or ()), *([thread] if thread else [])})
    row = await tx.one(
        f"""
        WITH k AS (
            INSERT INTO kb_entries AS k (root_entry_id, space_id, first_publisher_id)
            VALUES (%(root)s, %(space)s, %(publisher)s)
            ON CONFLICT (root_entry_id) DO UPDATE
               SET last_seq = k.last_seq + 1, last_published_at = now()
            RETURNING k.last_seq)
        INSERT INTO kb_publications AS p (root_entry_id, seq, title, summary, publisher_id, note,
                                          source_kind, source_space_id, source_entry_id,
                                          source_path, source_thread_id, source_thread_ids,
                                          produced)
        SELECT %(root)s, k.last_seq, %(title)s, %(summary)s, %(publisher)s, %(note)s,
               %(kind)s, %(source_space)s, %(source_entry)s, %(source_path)s,
               %(source_thread)s, %(source_threads)s::uuid[], %(produced)s
          FROM k
        RETURNING {_COLUMNS}
        """,
        {
            "space": tx.space_id,
            "root": root_entry_id,
            "title": title,
            "summary": summary,
            "publisher": publisher_id,
            "note": note,
            "kind": source["source_kind"],
            "source_space": source.get("source_space_id"),
            "source_entry": source.get("source_entry_id"),
            "source_path": source.get("source_path"),
            "source_thread": thread,
            "source_threads": threads,
            "produced": Jsonb(produced),
        },
    )
    assert row is not None
    return row


async def end(tx: Tx, root_entry_id: str, by: str) -> bool:
    """Mark a live entry of ``tx``'s knowledge base unpublished; whether it was."""
    row = await tx.one(
        "UPDATE kb_entries SET unpublished_at = now(), unpublished_by = %(by)s"
        " WHERE root_entry_id = %(root)s AND space_id = %(space)s AND unpublished_at IS NULL"
        " RETURNING 1 AS n",
        {"by": by, "space": tx.space_id, "root": root_entry_id},
    )
    return row is not None


async def entry(
    space_id: str | None, *, root: str | None = None, path: str | None = None
) -> dict[str, Any] | None:
    """A live entry (``_ENTRY``'s columns): by its top's id, in ``space_id``
    or, with none, wherever it is (the console names an entry alone); or by
    its top's path in ``space_id``."""
    if root is not None:
        where = "k.root_entry_id = %(root)s AND (%(space)s::uuid IS NULL OR k.space_id = %(space)s)"
    elif path is not None and space_id is not None:
        # On the live path index (``d.space_id``, ``d.path_key``).
        where = "k.space_id = %(space)s AND d.space_id = %(space)s AND d.path_key = %(key)s"
    else:
        raise ValueError("an entry is named by its root, or by its path in a space")
    found = await fetch(
        f"{_ENTRY} WHERE {where} AND k.unpublished_at IS NULL",
        {"space": space_id, "root": root, "key": path_key(path) if path is not None else None},
    )
    return found[0] if found else None


async def versions(
    space_id: str, root: str | None = None, *, path: str | None = None
) -> list[dict[str, Any]]:
    """Every publish of a live entry of the knowledge base, by its top's id
    or its top's path there, oldest first; empty for no such entry."""
    if root is not None:
        named = "%(root)s::uuid"
    elif path is not None:
        named = (
            "(SELECT d.entry_id FROM drive_entries d WHERE d.space_id = %(space)s"
            " AND d.path_key = %(key)s AND d.deleted_at IS NULL)"
        )
    else:
        raise ValueError("an entry is named by its root or its path")
    return await fetch(
        f"""
        SELECT {_COLUMNS}
          FROM kb_entries k JOIN kb_publications p ON p.root_entry_id = k.root_entry_id
         WHERE k.space_id = %(space)s AND k.root_entry_id = {named}
           AND k.unpublished_at IS NULL
         ORDER BY p.seq
        """,
        {"space": space_id, "root": root, "key": path_key(path) if path is not None else None},
    )


async def live_entries(
    space_id: str, *, limit: int = 50, cursor: str | None = None
) -> tuple[list[dict[str, Any]], str | None]:
    """The knowledge base's live entries (``_ENTRY``'s columns), newest
    publish first. A page of at most ``limit``, and the cursor of the next;
    ``ValueError`` for a cursor no page gave."""
    limit = max(1, min(limit, PAGE_MAX))
    after = decode_cursor(cursor)
    found = await fetch(
        f"""
        {_ENTRY}
         WHERE k.space_id = %(space)s AND k.unpublished_at IS NULL
           AND (%(at)s::timestamptz IS NULL
                OR (k.last_published_at, k.root_entry_id) < (%(at)s::timestamptz, %(root)s::uuid))
         ORDER BY k.last_published_at DESC, k.root_entry_id DESC
         LIMIT %(limit)s
        """,
        {
            "space": space_id,
            "at": after[0] if after else None,
            "root": after[1] if after else None,
            "limit": limit + 1,
        },
    )
    more = len(found) > limit
    found = found[:limit]
    last = found[-1] if more and found else None
    return found, encode_cursor(
        {"occurred_at": last["last_published_at"], "event_id": last["root_entry_id"]}
    ) if last else None


async def published_as(
    space_ids: list[str],
    *,
    source_space_id: str | None = None,
    source_entry_id: str | None = None,
    thread_id: str | None = None,
) -> list[dict[str, Any]]:
    """The live entries of the knowledge bases ``space_ids`` whose last
    publish came from a Drive entry (its space and id) or from a thread
    (``_ENTRY``'s columns), by knowledge base: what it was published as."""
    if source_entry_id is not None and source_space_id is not None:
        where = "p.source_entry_id = %(entry)s AND p.source_space_id = %(source)s"
    elif thread_id is not None:
        # The GIN index finds the thread's rows; the last publish's own
        # thread is the one it was published from.
        where = "p.source_thread_ids @> ARRAY[%(thread)s::uuid] AND p.source_thread_id = %(thread)s"
    else:
        raise ValueError("a source is a Drive entry or a thread")
    if not space_ids:
        return []
    return await fetch(
        f"""
        {_ENTRY}
         WHERE {where} AND k.space_id = ANY(%(spaces)s::uuid[]) AND k.unpublished_at IS NULL
         ORDER BY k.space_id, d.path
        """,
        {
            "entry": source_entry_id,
            "source": source_space_id,
            "thread": thread_id,
            "spaces": space_ids,
        },
    )


async def files_of(space_id: str, produced: list[dict[str, int]]) -> dict[str, dict[str, Any]]:
    """Each entry the ``produced`` maps name, by id: its path now and
    whether it is still live in the knowledge base, in one read."""
    ids = sorted({entry_id for p in produced for entry_id in p})
    if not ids:
        return {}
    found = await fetch(
        "SELECT entry_id::text AS entry_id, path, deleted_at IS NULL AS live"
        " FROM drive_entries WHERE space_id = %(space)s AND entry_id = ANY(%(ids)s::uuid[])",
        {"space": space_id, "ids": ids},
    )
    return {r["entry_id"]: r for r in found}


#: Each asked entry's live tree as ``(root, path key below its top, kind,
#: head digest)``, ``%(side)s`` naming which top of ``tops`` it is read
#: under: everything at or below it by the range of ``path_key``
#: (``reads._BELOW``), on the live path index.
def _trees(side: str) -> str:
    return f"""
        SELECT t.root, substr(e.path_key, length(t.{side}_key) + 1) AS rel, e.kind, v.sha256
          FROM tops t
          JOIN drive_entries e ON e.space_id = t.{side}_space AND e.deleted_at IS NULL
               AND (e.entry_id = t.{side}_id
                    OR (e.path_key >= t.{side}_key || '/' AND e.path_key < t.{side}_key || '0'))
          LEFT JOIN drive_versions v ON v.entry_id = e.entry_id AND v.seq = e.head_seq
    """


_SOURCES_DIFFER_SQL = f"""
    WITH asked AS (
        SELECT * FROM unnest(%(roots)s::uuid[], %(src_spaces)s::uuid[], %(src_entries)s::uuid[])
                   AS q(root, src_space, src_entry)),
    tops AS (
        SELECT q.root, k.space_id AS kb_space, k.entry_id AS kb_id, k.path_key AS kb_key,
               s.space_id AS src_space, s.entry_id AS src_id, s.path_key AS src_key
          FROM asked q
          JOIN drive_entries k ON k.entry_id = q.root AND k.space_id = %(space)s
               AND k.deleted_at IS NULL
          JOIN drive_entries s ON s.entry_id = q.src_entry AND s.space_id = q.src_space
               AND s.deleted_at IS NULL),
    a AS ({_trees("src")}),
    b AS ({_trees("kb")}),
    differ AS (
        (SELECT * FROM a EXCEPT SELECT * FROM b)
        UNION (SELECT * FROM b EXCEPT SELECT * FROM a))
    SELECT q.root::text AS root,
           CASE WHEN t.root IS NULL THEN NULL
                ELSE EXISTS (SELECT 1 FROM differ d WHERE d.root = q.root) END AS differs
      FROM asked q LEFT JOIN tops t ON t.root = q.root
"""


async def sources_differ(
    space_id: str, items: list[tuple[str, str, str]]
) -> dict[str, bool | None]:
    """For each ``(root_entry_id, source_space_id, source_entry_id)``, by
    the root: whether the Drive entry it was published from holds anything
    the entry does not, or the other way (a path, a kind or a file's
    bytes); None when either is gone. A page of entries in one read."""
    if not items:
        return {}
    found = await fetch(
        _SOURCES_DIFFER_SQL,
        {
            "space": space_id,
            "roots": [root for root, _, _ in items],
            "src_spaces": [src_space for _, src_space, _ in items],
            "src_entries": [src_entry for _, _, src_entry in items],
        },
    )
    return {r["root"]: r["differs"] for r in found}


async def source_differs(
    space_id: str, root_entry_id: str, source_space_id: str, source_entry_id: str
) -> bool | None:
    """``sources_differ`` for one entry."""
    found = await sources_differ(space_id, [(root_entry_id, source_space_id, source_entry_id)])
    return found.get(str(uuid.UUID(root_entry_id)))


# --- taking down what a thread published ----------------------------------------------


def _live_roots_sql(threads: str) -> str:
    """The live entries any of whose publishes showed turns of a thread of
    ``threads`` (a uuid array, matched against ``source_thread_ids``, a
    fork's sources with it): a thread that stops being shareable takes down
    every entry it ever fed, not only those it fed last."""
    return f"""
        SELECT DISTINCT k.space_id::text AS space_id, k.root_entry_id::text AS root_entry_id
          FROM kb_publications p JOIN kb_entries k ON k.root_entry_id = p.root_entry_id
         WHERE p.source_thread_ids && {threads} AND k.unpublished_at IS NULL
    """


async def live_roots_of_threads(thread_ids: list[str]) -> list[dict[str, Any]]:
    """``{space_id, root_entry_id}`` of each live knowledge base entry any
    publish of which showed turns of one of ``thread_ids``, published from
    it or from a fork borrowing them. An id that is no uuid names no
    thread."""
    threads = sorted({str(t) for t in (_uuid(t) for t in thread_ids) if t is not None})
    if not threads:
        return []
    return await fetch(_live_roots_sql("%(threads)s::uuid[]"), {"threads": threads})


async def live_roots_of_workspace(workspace_id: str) -> list[dict[str, Any]]:
    """``live_roots_of_threads`` for every thread of the workspace."""
    workspace = _uuid(workspace_id)
    if workspace is None:
        return []
    return await fetch(
        _live_roots_sql(
            "ARRAY(SELECT t.conversation_thread_id FROM conversation_threads t"
            " WHERE t.workspace_id = %(workspace)s)"
        ),
        {"workspace": str(workspace)},
    )


#: The rows a takedown's cause changes under its own lock, in the order a
#: workspace's delete takes them (its row, then its threads'): each thread's
#: workspace, its shared row, then the threads, the last read with each
#: thread's state. ``FOR KEY SHARE`` waits on every one of those changes (a
#: ``FOR UPDATE`` each) and on no turn's plain update of a row.
_HOLD_WORKSPACES_SQL = """
    SELECT 1 FROM workspaces
     WHERE workspace_id IN (SELECT workspace_id FROM conversation_threads
                             WHERE conversation_thread_id = ANY(%(ids)s::uuid[]))
     ORDER BY workspace_id FOR KEY SHARE
"""

_HOLD_SHARED_SQL = """
    SELECT 1 FROM shared_workspaces
     WHERE workspace_id IN (SELECT workspace_id FROM conversation_threads
                             WHERE conversation_thread_id = ANY(%(ids)s::uuid[]))
     ORDER BY workspace_id FOR KEY SHARE
"""

_HELD_THREADS_SQL = f"""
    SELECT t.conversation_thread_id::text AS thread_id, w.status IS DISTINCT FROM 'deleted' AS live,
           {visible_sql("t", "w.user_id", "%(reader)s")} AS reached,
           COALESCE(NOT s.everyone AND s.share_out = 'none', false) AS kept_in
      FROM conversation_threads t
      JOIN workspaces w ON w.workspace_id = t.workspace_id
      LEFT JOIN shared_workspaces s ON s.workspace_id = t.workspace_id
     WHERE t.conversation_thread_id = ANY(%(ids)s::uuid[])
     ORDER BY t.conversation_thread_id
       FOR KEY SHARE OF t
"""


async def hold_threads(tx: Tx, thread_ids: list[str], reader: str) -> dict[str, dict[str, Any]]:
    """Hold, until ``tx`` ends, what a takedown's cause changes for each of
    ``thread_ids``: the thread made private, its workspace deleted, or its
    work kept inside it. A change that committed first is read here; one
    still to come waits for ``tx`` to commit, so its takedown finds what
    ``tx`` recorded. Each thread found, by id: ``live`` (its workspace not
    deleted), ``reached`` (``reader`` sees it, ``thread_reach.visible_sql``)
    and ``kept_in`` (its workspace's rule in force is "no one",
    ``share_out.in_force``), each by the id as ``thread_ids`` spells it."""
    spelled = {str(u): t for t in thread_ids if (u := _uuid(t)) is not None}
    if not spelled:
        return {}
    params = {"ids": sorted(spelled), "reader": reader}
    await tx.all(_HOLD_WORKSPACES_SQL, params)
    await tx.all(_HOLD_SHARED_SQL, params)
    return {spelled[r["thread_id"]]: r for r in await tx.all(_HELD_THREADS_SQL, params)}


def _uuid(value: Any) -> uuid.UUID | None:
    try:
        return uuid.UUID(str(value))
    except ValueError:
        return None
