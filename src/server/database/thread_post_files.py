"""The files on a group chat's posts (``thread_post_files``, migration 179).

A post's files are written with it (``database.thread_posts``); everything
after that is here: opening one, the files a call to a bot carries or one
message names, where the bot has copies of them (``bot_file_copies``), and
putting each in its chat's shared workspace's folder (``workspace_path``, null while still
owed), which every worker's sweep claims a file at a time.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Literal, Optional

from psycopg.rows import dict_row

from src.server.database import pool
from src.server.utils.pg_sanitize import normalize_uuid

_FILE_COLUMNS = (
    "f.file_id::text AS file_id, f.post_id::text AS post_id, f.name, f.mime_type, f.size,"
    " f.object_key, (f.content IS NOT NULL) AS has_content"
)

#: How many times the sweep tries to place a file before it leaves it to a
#: member's Save.
PLACE_ATTEMPTS_MAX = 12


async def file_of_post(
    thread_id: str, post_id: str, file_id: str
) -> Optional[dict[str, Any]]:
    """The file ``file_id`` of the post ``post_id`` of the chat, without its
    bytes: ``{"post": False}`` when the post is no post of the chat,
    ``{"post": True, "file": None}`` when the file is none of the post's."""
    post_id, file_id = normalize_uuid(post_id), normalize_uuid(file_id)
    if post_id is None:
        return {"post": False}
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT p.post_id::text AS found, p.parent_post_id::text AS parent_id,
                   {_FILE_COLUMNS}
              FROM thread_posts p
              LEFT JOIN thread_post_files f ON f.post_id = p.post_id AND f.file_id = %(file)s
             WHERE p.post_id = %(post)s AND p.thread_id = %(thread)s
            """,
            {"post": post_id, "file": file_id, "thread": thread_id},
        )
        row = await cur.fetchone()
    if row is None:
        return {"post": False}
    return {"post": True, "file": dict(row) if row["file_id"] else None}


#: Where each file a call carries comes from, in the order it is carried:
#: the call's own, its spot's, the quoted post's, the parent message's.
CarriedFrom = Literal["own", "spot", "quote", "parent"]
_CARRIED_FROM: tuple[CarriedFrom, ...] = ("own", "spot", "quote", "parent")


async def file_taken(file_id: str) -> bool:
    """Whether a post took the upload ``file_id`` over, which keeps its id."""
    async with pool.get_db_connection() as conn:
        cur = await conn.execute("SELECT 1 FROM thread_post_files WHERE file_id = %s", (file_id,))
        return await cur.fetchone() is not None


async def files_named(post_id: str) -> list[dict[str, Any]]:
    """The files a post's entry names, each once: its own in order, the one
    its spot is on, and those of a post it quotes whole."""
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            SELECT f.file_id::text AS file_id, f.name, f.mime_type, f.size
              FROM thread_posts p
              JOIN thread_post_files f
                ON f.post_id = p.post_id OR (p.anchor IS NOT NULL AND f.file_id = p.file_id)
                OR (p.quote_text IS NULL AND f.post_id = p.quote_post_id)
             WHERE p.post_id = %s
             ORDER BY f.post_id <> p.post_id, f.post_id, f.ordinal
            """,
            (post_id,),
        )
        return [dict(r) for r in await cur.fetchall()]


async def file_in_chat(file_id: str) -> Optional[dict[str, Any]]:
    """A file by its id, with the chat it is in (``thread_id``)."""
    file_id = normalize_uuid(file_id)
    if file_id is None:
        return None
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"SELECT {_FILE_COLUMNS}, p.thread_id::text AS thread_id"
            " FROM thread_post_files f JOIN thread_posts p ON p.post_id = f.post_id"
            " WHERE f.file_id = %s",
            (file_id,),
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def carried_files(post_id: str, bot_id: str) -> list[dict[str, Any]]:
    """The files a member's call to ``bot_id`` carries, each once, in
    :data:`CarriedFrom` order and then as attached: without their bytes,
    with whether the bot posted it (``bots_own``, with ``source_path``) and
    where it was copied onto the bot's computer for an earlier call
    (``copied_path``, in ``copied_workspace``), its
    post's number (``number``) and writer, as
    ``context.post_author`` reads one. The posts they come from are the
    call's own references, so a client names none of them."""
    post_id = normalize_uuid(post_id)
    if post_id is None:
        return []
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            WITH c AS (
                SELECT post_id, parent_post_id, quote_post_id
                  FROM thread_posts WHERE post_id = %(post)s
            ),
            sources AS (
                SELECT f.file_id, 0 AS rank FROM c
                  JOIN thread_post_files f ON f.post_id = c.post_id
                UNION ALL
                SELECT f.file_id, 1 FROM c
                  JOIN thread_posts sp ON sp.post_id = COALESCE(c.parent_post_id, c.post_id)
                  JOIN thread_post_files f ON f.file_id = sp.file_id
                UNION ALL
                SELECT f.file_id, 2 FROM c JOIN thread_post_files f ON f.post_id = c.quote_post_id
                UNION ALL
                SELECT f.file_id, 3 FROM c JOIN thread_post_files f ON f.post_id = c.parent_post_id
            ),
            found AS (
                SELECT DISTINCT ON (file_id) file_id, rank FROM sources ORDER BY file_id, rank
            )
            SELECT f.file_id::text AS file_id, f.post_id::text AS post_id, f.name, f.mime_type,
                   f.size, f.object_key, (f.content IS NOT NULL) AS has_content, f.source_path,
                   COALESCE(fp.author_kind = 'bot' AND fp.bot_id = %(bot)s, FALSE) AS bots_own,
                   bc.path AS copied_path, bc.workspace_id::text AS copied_workspace,
                   found.rank, fp.number, fp.author_kind, fp.user_id, fu.name AS user_name,
                   fp.bot_id::text AS bot_id, fp.bot_name, fp.bot_handle
              FROM found
              JOIN thread_post_files f ON f.file_id = found.file_id
              JOIN thread_posts fp ON fp.post_id = f.post_id
              LEFT JOIN users fu ON fu.user_id = fp.user_id
              LEFT JOIN bot_file_copies bc ON bc.bot_id = %(bot)s AND bc.file_id = f.file_id
             ORDER BY found.rank, fp.created_at, f.ordinal
            """,
            {"post": post_id, "bot": bot_id},
        )
        rows = [dict(r) for r in await cur.fetchall()]
    for row in rows:
        row["carried_from"] = _CARRIED_FROM[row.pop("rank")]
    return rows


async def record_copies(bot_id: str, workspace_id: str, copies: list[tuple[str, str]]) -> None:
    """That each ``(file_id, path)`` was copied onto the bot's computer in
    ``workspace_id``, replacing an earlier copy's record."""
    if not copies:
        return
    async with pool.get_db_connection() as conn:
        await conn.execute(
            """
            INSERT INTO bot_file_copies (bot_id, file_id, workspace_id, path)
            SELECT %(bot)s, c.file_id, %(workspace)s, c.path
              FROM unnest(%(files)s::uuid[], %(paths)s::text[]) AS c(file_id, path)
              JOIN thread_post_files f ON f.file_id = c.file_id
            ON CONFLICT (bot_id, file_id) DO UPDATE
               SET workspace_id = EXCLUDED.workspace_id, path = EXCLUDED.path
            """,
            {
                "bot": bot_id,
                "workspace": workspace_id,
                "files": [f for f, _ in copies],
                "paths": [p for _, p in copies],
            },
        )


async def claim_unplaced(
    lease: timedelta, *, post_id: Optional[str] = None
) -> Optional[dict[str, Any]]:
    """The file longest due still to be put in its chat's shared workspace's
    folder, of one post with ``post_id``, claimed for ``lease`` by this
    caller alone; None when none is due. Only where the workspace is
    running: one that is off is never started for this, and its files wait
    here until it runs. Read from the running shared workspaces down, through
    their chats to each chat's owed files, so the files of one that is off,
    or deleted, cost nothing however many wait. With the chat's workspace
    (``workspace_id``), whose computer it is (``holder_id``) and its
    organization (``org_id``)."""
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            WITH due AS MATERIALIZED (
                SELECT f.file_id, w.workspace_id, w.user_id AS holder_id, sw.org_id
                  FROM shared_workspaces sw
                  JOIN workspaces w ON w.workspace_id = sw.workspace_id
                  JOIN conversation_threads t
                    ON t.workspace_id = w.workspace_id AND t.group_chat
                  JOIN thread_post_files f ON f.thread_id = t.conversation_thread_id
                 WHERE f.workspace_path IS NULL AND f.place_after <= NOW()
                   AND f.place_attempts < {PLACE_ATTEMPTS_MAX}
                   AND w.status = 'running'
                   AND (%(post)s::uuid IS NULL OR f.post_id = %(post)s::uuid)
                 ORDER BY f.place_after, f.ordinal
                 LIMIT 1
                   FOR UPDATE OF f SKIP LOCKED
            )
            UPDATE thread_post_files f
               SET place_after = NOW() + %(lease)s, place_attempts = f.place_attempts + 1
              FROM due, thread_posts p
             WHERE f.file_id = due.file_id AND p.post_id = f.post_id
            RETURNING {_FILE_COLUMNS}, f.place_attempts,
                      due.workspace_id::text AS workspace_id, due.holder_id, due.org_id,
                      f.thread_id::text AS thread_id, p.parent_post_id::text AS parent_id
            """,
            {"lease": lease, "post": post_id},
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def set_placed(file_id: str, path: str) -> None:
    """Record that the file is at ``path`` in the workspace's folder."""
    async with pool.get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            "UPDATE thread_post_files SET workspace_path = %s WHERE file_id = %s",
            (path, file_id),
        )


async def retry_unplaced(file_id: str, after: Optional[timedelta], *, refund: bool = False) -> None:
    """Give a claimed file back, due again ``after``, or never with None
    (a member's Save still places it); ``refund`` when nothing was tried."""
    async with pool.get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """
            UPDATE thread_post_files
               SET place_after = CASE WHEN %(never)s THEN 'infinity'::timestamptz
                                      ELSE NOW() + %(after)s END,
                   place_attempts = place_attempts - CASE WHEN %(refund)s THEN 1 ELSE 0 END
             WHERE file_id = %(file)s AND workspace_path IS NULL
            """,
            {"never": after is None, "after": after or timedelta(0), "refund": refund,
             "file": file_id},
        )


async def file_content(file_id: str) -> Optional[bytes]:
    """The bytes Postgres holds for a post's file, or None."""
    async with pool.get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            "SELECT content FROM thread_post_files WHERE file_id = %s", (file_id,)
        )
        found = await cur.fetchone()
    return bytes(found[0]) if found is not None and found[0] is not None else None


async def file_content_range(file_id: str, offset: int, length: int) -> Optional[bytes]:
    """``length`` bytes from ``offset`` of what Postgres holds for a post's
    file, or None where it holds none."""
    async with pool.get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            "SELECT substring(content FROM %s FOR %s) FROM thread_post_files WHERE file_id = %s",
            (offset + 1, length, file_id),
        )
        found = await cur.fetchone()
    return bytes(found[0]) if found is not None and found[0] is not None else None
