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

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from src.server.database.activity_events import decode_cursor, encode_cursor
from src.server.database.conversation import _sql
from src.server.database.conversation.thread_reach import visible_sql
from src.server.database.drive.keys import path_key
from src.server.database.drive.reads import fetch
from src.server.database.runs.hook_jobs import HookJob
from src.server.database.runs.outbox import enqueue_hooks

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
    turns it shows (itself when left out), a Drive entry's in another
    knowledge base those its entry carries, and ``source_workspace_ids`` the
    workspaces that entry carries (``carried``); the workspaces of the
    threads, held by the caller (``hold_threads``), are recorded with them,
    so a workspace's takedown finds the entry once a thread is gone. The row
    with the entry's ``first_publisher_id`` and ``first_published_at``.
    Under the knowledge base's lock,
    so two publishes of one entry take two numbers. Every publish moves the
    entry's top in the space's change feed, one that wrote no bytes (a new
    title or summary) too: what a client shows of the entry, its listing and
    history, is read again on that feed."""
    thread = source.get("source_thread_id")
    threads = sorted({*(source.get("source_thread_ids") or ()), *([thread] if thread else [])})
    row = await tx.one(
        f"""
        WITH k AS (
            INSERT INTO kb_entries AS k (root_entry_id, space_id, first_publisher_id)
            VALUES (%(root)s, %(space)s, %(publisher)s)
            ON CONFLICT (root_entry_id) DO UPDATE
               SET last_seq = k.last_seq + 1, last_published_at = now()
            RETURNING k.last_seq, k.first_publisher_id, k.first_published_at),
        p AS (
            INSERT INTO kb_publications (root_entry_id, seq, title, summary, publisher_id, note,
                                         source_kind, source_space_id, source_entry_id,
                                         source_path, source_thread_id, source_thread_ids,
                                         source_workspace_ids, produced)
            SELECT %(root)s, k.last_seq, %(title)s, %(summary)s, %(publisher)s, %(note)s,
                   %(kind)s, %(source_space)s, %(source_entry)s, %(source_path)s,
                   %(source_thread)s, %(source_threads)s::uuid[],
                   ARRAY(SELECT t.workspace_id FROM conversation_threads t
                          WHERE t.conversation_thread_id = ANY(%(source_threads)s::uuid[])
                         UNION SELECT unnest(%(source_workspaces)s::uuid[]) ORDER BY 1),
                   %(produced)s
              FROM k
            RETURNING *)
        SELECT {_COLUMNS}, k.first_publisher_id, k.first_published_at FROM p, k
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
            "source_workspaces": sorted(set(source.get("source_workspace_ids") or ())),
            "produced": Jsonb(produced),
        },
    )
    assert row is not None
    await tx.cur.execute(
        "UPDATE drive_entries SET changed_seq = %(seq)s WHERE entry_id = %(root)s",
        {"seq": await tx.seq(), "root": root_entry_id},
    )
    return row


async def last_seq(tx: Tx, root_entry_id: str) -> tuple[int, bool] | None:
    """A live entry of ``tx``'s knowledge base's count of publishes, and
    whether a takedown is owed it (``_owe``), under its lock; None for none.
    Its row held ``FOR SHARE`` to ``tx``'s end, so a mark not yet committed
    is waited out and read, and one still to come waits for ``tx`` and
    covers what it writes (lock order above ``_HOLD_WORKSPACES_SQL``)."""
    row = await tx.one(
        "SELECT last_seq, takedown_owed_at IS NOT NULL AS owed FROM kb_entries"
        " WHERE root_entry_id = %(root)s AND space_id = %(space)s AND unpublished_at IS NULL"
        " FOR SHARE",
        {"space": tx.space_id, "root": root_entry_id},
    )
    return (row["last_seq"], row["owed"]) if row is not None else None


async def carried(tx: Tx, root_entry_id: str) -> tuple[list[str], list[str]]:
    """Every thread whose turns any publish of the entry ``root_entry_id`` of
    ``tx``'s knowledge base showed, and every workspace recorded with them:
    what a copy of it published elsewhere carries, so a takedown of any of
    them reaches the copy too. Fixed while ``tx`` holds the space's lock,
    which every publish of it takes."""
    row = await tx.one(
        "SELECT ARRAY(SELECT DISTINCT t::text FROM kb_publications p"
        "             JOIN kb_entries k ON k.root_entry_id = p.root_entry_id,"
        "                  unnest(p.source_thread_ids) AS t"
        "              WHERE p.root_entry_id = %(root)s AND k.space_id = %(space)s"
        "              ORDER BY 1) AS threads,"
        "       ARRAY(SELECT DISTINCT w::text FROM kb_publications p"
        "             JOIN kb_entries k ON k.root_entry_id = p.root_entry_id,"
        "                  unnest(p.source_workspace_ids) AS w"
        "              WHERE p.root_entry_id = %(root)s AND k.space_id = %(space)s"
        "              ORDER BY 1) AS workspaces",
        {"space": tx.space_id, "root": root_entry_id},
    )
    return (list(row["threads"]), list(row["workspaces"])) if row is not None else ([], [])


async def owed(tx: Tx, root_entry_id: str) -> bool:
    """Whether a takedown is owed the entry ``root_entry_id`` of ``tx``'s
    knowledge base (``_owe``)."""
    row = await tx.one(
        "SELECT takedown_owed_at IS NOT NULL AS owed FROM kb_entries"
        " WHERE root_entry_id = %(root)s AND space_id = %(space)s",
        {"space": tx.space_id, "root": root_entry_id},
    )
    return bool(row and row["owed"])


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


# --- taking down what a shared workspace's change no longer lets be shared -------------

#: The hook outbox job a change owes the knowledge base
#: (``knowledge_takedown.run_job``).
TAKEDOWN_HOOK = "knowledge_takedown"


def _owed_roots_sql(fed: str, owed: str = "true") -> str:
    """The entries, live or unpublished into the trash and still there, any
    of whose publishes ``fed`` matches (a condition on ``p``: turns of a
    thread in ``source_thread_ids``, a fork's sources with it, or a
    workspace in ``source_workspace_ids``), while ``owed`` holds: a thread
    or a workspace that stops being shareable takes down every entry it ever
    fed, not only those it fed last, and leaves none in a trash its
    knowledge base's managers read."""
    return f"""
        SELECT DISTINCT k.space_id::text AS space_id, k.root_entry_id::text AS root_entry_id
          FROM kb_publications p JOIN kb_entries k ON k.root_entry_id = p.root_entry_id
         WHERE {fed} AND {owed}
           AND (k.unpublished_at IS NULL
                OR EXISTS (SELECT 1 FROM drive_entries d
                            WHERE d.entry_id = k.root_entry_id AND d.ended = 'trash'))
         ORDER BY 1, 2
    """


#: Whether the change left the workspace's work owed down: kept inside it
#: (its rule in force "no one", ``share_out.in_force``), or the workspace
#: deleted; a personal workspace's never.
_OWED_SQL = {
    "kept_in": "NOT s.everyone AND s.share_out = 'none'",
    "workspace_deleted": "true",
}


async def lock_takedown_anchor(conn: Any, workspace_id: str) -> str | None:
    """The workspace's thread a takedown job is written against (the outbox
    names a thread), held ``FOR KEY SHARE`` as its change's first lock, so
    the change takes a thread before its shared row as a turn's START does
    and never waits on one while holding the other. None for no thread."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT conversation_thread_id::text AS id FROM conversation_threads"
            " WHERE workspace_id = %s ORDER BY conversation_thread_id LIMIT 1 FOR KEY SHARE",
            (workspace_id,),
        )
        row = await cur.fetchone()
    return row["id"] if row else None


async def owe_takedown_of_thread(conn: Any, thread_id: str, *, by: str) -> bool:
    """On the transaction that made the thread private, under its row's
    lock: a takedown owed every entry it fed (``_owe``)."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            _owed_roots_sql("p.source_thread_ids && ARRAY[%(thread)s::uuid]"), {"thread": thread_id}
        )
        roots = list(await cur.fetchall())
    return await _owe(conn, thread_id, roots, by=by, reason="thread_private")


async def owe_takedown_of_workspace(
    conn: Any, workspace_id: str, *, by: str, reason: str, anchor: str | None = None
) -> bool:
    """On the transaction that kept the workspace's work inside it or
    deleted it, under its shared row's or its row's lock: a takedown owed
    every entry any of its threads fed, a thread deleted since included
    (``source_workspace_ids``), while the change left that owed
    (``_OWED_SQL``), written against ``anchor`` when the change took it first
    (``lock_takedown_anchor``)."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            _owed_roots_sql(
                "p.source_workspace_ids && ARRAY[%(workspace)s::uuid]",
                "EXISTS (SELECT 1 FROM shared_workspaces s"
                f" WHERE s.workspace_id = %(workspace)s AND {_OWED_SQL[reason]})",
            ),
            {"workspace": workspace_id},
        )
        roots = list(await cur.fetchall())
    if roots and anchor is None:
        anchor = await lock_takedown_anchor(conn, workspace_id)
    return await _owe(conn, anchor, roots, by=by, reason=reason)


async def _owe(
    conn: Any, thread_id: str | None, roots: list[dict[str, Any]], *, by: str, reason: str
) -> bool:
    """Mark ``roots`` owed a takedown and write the job naming them, on the
    cause's transaction; whether a job was written. The cause's lock
    serializes it with every publish of these threads (``hold_threads``):
    one that committed first is in ``roots``, one after it waits and is
    refused. Fixed here, so the cause reversed before the job runs keeps it
    owed, and a publish after that is not in it. The mark is the obligation:
    the job, the prompt path, cascades away with its thread and may die, and
    the sweep takes down what is owed still (``owed_to_sweep``). Cleared once
    nothing of the entry is left (``settle``)."""
    if not roots:
        return False
    async with conn.cursor() as cur:
        await cur.execute(
            "UPDATE kb_entries SET takedown_owed_at = now(), takedown_reason = %(reason)s,"
            " takedown_by = %(by)s"
            " WHERE root_entry_id = ANY(%(roots)s::uuid[]) AND takedown_owed_at IS NULL",
            {"reason": reason, "by": by, "roots": [r["root_entry_id"] for r in roots]},
        )
    if thread_id is None:
        return False
    job = HookJob(
        hook_type=TAKEDOWN_HOOK,
        idempotency_key=f"{TAKEDOWN_HOOK}:{uuid.uuid4()}",
        payload={"roots": roots, "by": by, "reason": reason},
    )
    await enqueue_hooks(conn, thread_id=thread_id, jobs=[job])
    return True


async def owed_to_sweep(grace_seconds: int, limit: int) -> list[dict[str, Any]]:
    """Entries owed a takedown for over ``grace_seconds`` (the prompt job's
    time to run first), at most ``limit``, each stamped tried now: each
    one's ``space_id``, ``root_entry_id``, and the ``by`` and ``reason`` it
    was owed for. Untried ones first, oldest owed first, then those tried
    longest ago, so entries that keep failing go behind the rest and never
    hold a pass's every place. One a change holds is left to the next."""
    return await fetch(
        "UPDATE kb_entries SET takedown_tried_at = now()"
        " WHERE root_entry_id IN (SELECT root_entry_id FROM kb_entries"
        "   WHERE takedown_owed_at IS NOT NULL"
        "     AND takedown_owed_at < now() - make_interval(secs => %(grace)s)"
        "   ORDER BY COALESCE(takedown_tried_at, takedown_owed_at), root_entry_id"
        "   LIMIT %(limit)s FOR UPDATE SKIP LOCKED)"
        " RETURNING space_id::text AS space_id, root_entry_id::text AS root_entry_id,"
        " takedown_by AS by, takedown_reason AS reason",
        {"grace": grace_seconds, "limit": limit},
    )


async def trash_item(tx: Tx, root_entry_id: str) -> str | None:
    """The trash item an entry of ``tx``'s knowledge base was unpublished
    into, while it is there."""
    row = await tx.one(
        "SELECT trash_id::text AS trash_id FROM drive_entries"
        " WHERE entry_id = %(root)s AND space_id = %(space)s AND ended = 'trash'",
        {"space": tx.space_id, "root": root_entry_id},
    )
    return row["trash_id"] if row is not None else None


async def settle(tx: Tx, root_entry_id: str) -> dict[str, Any] | None:
    """Clear the takedown owed an entry of ``tx``'s knowledge base, nothing
    of it left; its first publisher and last title, for the activity log."""
    return await tx.one(
        "UPDATE kb_entries k SET takedown_owed_at = NULL, takedown_reason = NULL,"
        " takedown_by = NULL, takedown_tried_at = NULL WHERE root_entry_id = %(root)s AND space_id = %(space)s"
        " RETURNING k.first_publisher_id, (SELECT p.title FROM kb_publications p"
        " WHERE p.root_entry_id = k.root_entry_id AND p.seq = k.last_seq) AS title",
        {"space": tx.space_id, "root": root_entry_id},
    )


#: The rows a takedown's cause changes under its own lock: each thread's
#: workspace, its shared row, then the threads, the last read with each
#: thread's state. ``FOR KEY SHARE`` waits on every one of those changes (a
#: ``FOR UPDATE`` each) and on no turn's plain update of a row.
#:
#: Lock order. A publish takes the knowledge base's space row
#: (``writes.locked``; a Drive source's too, ``drive.landing``), then these,
#: each kind sorted by id, with the listed managers' member rows between the
#: shared rows and the threads, then its entry's ``kb_entries`` row
#: (``last_seq``, ``record``). A thread's publish holds its threads, and a
#: Drive source in a knowledge base the threads its entry carries
#: (``carried``). A cause holds one of them ``FOR UPDATE`` (a thread,
#: ``thread_reach.set_shared``; a shared row,
#: ``shared_workspaces.set_audience``, after its
#: anchor thread; a workspace, ``workspace.delete_workspace``; member rows,
#: by user, ``shared_workspaces.set_role`` and ``remove_member``), then
#: updates ``kb_entries`` rows (``_owe``), and takes no space row; its job's
#: takedowns run later on the space row, then ``kb_entries``. So each waits
#: only on locks later in this order than any it holds, and none on another.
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

#: The listed managers of each thread's shared workspace, held ``FOR SHARE``:
#: a demotion is a plain update of ``role``, no key, which ``FOR KEY SHARE``
#: would let through. One listed since commits after the publish, which read
#: the list first.
_HOLD_MANAGERS_SQL = """
    SELECT 1 FROM shared_workspace_members
     WHERE workspace_id IN (SELECT workspace_id FROM conversation_threads
                             WHERE conversation_thread_id = ANY(%(ids)s::uuid[]))
       AND role = 'manager'
     ORDER BY workspace_id, user_id FOR SHARE
"""


async def publishable_threads(thread_ids: list[str]) -> set[str]:
    """Check the source and borrowed pages before staging any bytes outside
    their workspace. The publishing transaction checks again under lock."""
    spelled = {str(u): t for t in thread_ids if (u := _uuid(t)) is not None}
    rows = await fetch(
        f"""SELECT conversation_thread_id::text AS id FROM conversation_threads t
             WHERE conversation_thread_id = ANY(%(ids)s::uuid[])
               AND {_sql.shareable_thread("t")}""",
        {"ids": list(spelled)},
    )
    return {spelled[row["id"]] for row in rows}


_HELD_THREADS_SQL = f"""
    SELECT t.conversation_thread_id::text AS thread_id, t.workspace_shared_at AS shared_at,
           w.status IS DISTINCT FROM 'deleted' AS live,
           {visible_sql("t", "w.user_id", "%(reader)s")} AS reached,
           COALESCE(NOT s.everyone AND s.share_out = 'none', false) AS kept_in,
           CASE WHEN NOT s.everyone THEN s.share_out END AS rule,
           ARRAY(SELECT m.user_id FROM shared_workspace_members m
                  WHERE m.workspace_id = t.workspace_id AND m.role = 'manager'
                  ORDER BY m.user_id) AS managers
      FROM conversation_threads t
      JOIN workspaces w ON w.workspace_id = t.workspace_id
      LEFT JOIN shared_workspaces s ON s.workspace_id = t.workspace_id
     WHERE t.conversation_thread_id = ANY(%(ids)s::uuid[])
       AND {_sql.shareable_thread("t")}
     ORDER BY t.conversation_thread_id
       FOR KEY SHARE OF t
"""


async def hold_threads(tx: Tx, thread_ids: list[str], reader: str) -> dict[str, dict[str, Any]]:
    """Hold, until ``tx`` ends, what a publish of ``thread_ids`` turns on:
    the thread made private, its workspace deleted, its rule changed, or a
    manager of it demoted or removed. A
    change that committed first is read here; one still to come waits for
    ``tx`` to commit, so the takedown it owes names what ``tx`` recorded
    (``owe_takedown_of_thread``). Side chats are never publishable, even
    as turns borrowed by a fork. Each thread found, by id: ``live`` (its
    workspace not deleted), ``reached`` (``reader`` sees it,
    ``thread_reach.visible_sql``), ``kept_in`` (its workspace's rule in force
    is "no one"), ``rule`` (the rule in force, ``share_out.in_force``),
    ``managers`` (its workspace's listed managers, held as they stand) and
    ``shared_at`` (when shared with its workspace, None while private), each
    by the id as ``thread_ids`` spells it."""
    spelled = {str(u): t for t in thread_ids if (u := _uuid(t)) is not None}
    if not spelled:
        return {}
    params = {"ids": sorted(spelled), "reader": reader}
    await tx.all(_HOLD_WORKSPACES_SQL, params)
    await tx.all(_HOLD_SHARED_SQL, params)
    await tx.all(_HOLD_MANAGERS_SQL, params)
    return {spelled[r["thread_id"]]: r for r in await tx.all(_HELD_THREADS_SQL, params)}


def _uuid(value: Any) -> uuid.UUID | None:
    try:
        return uuid.UUID(str(value))
    except ValueError:
        return None
