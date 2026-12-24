"""The owner's comments on a file, a chart or a Drive file, their messages,
and the owner's read cursor.

Every change to a comment's messages locks the comment row first; see the
package docstring for why that orders the thread and keeps ``delivery`` true.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from psycopg.rows import dict_row

from src.server.database.artifacts.routing import require_destination, require_reached
from src.server.database.artifacts.records import (
    COMMENT_RECORDS,
    DELETED_SQL,
    DRIVE_JOIN,
    PLACE_SQL,
    SENDABLE_SQL,
    ArtifactNotFound,
    RecordKind,
    clip_title,
)
from src.server.database.home_workspace import get_home_workspace_id
from src.server.database.pool import get_db_connection
from src.server.utils.pg_sanitize import SafeJson, normalize_uuid

Delivery = Literal["note", "queued", "sent"]
Status = Literal["open", "resolved"]


class CommentNotFound(LookupError):
    """No comment by that id is this user's, where the caller looked."""


class CommentConflict(Exception):
    """The comment is not in a state that allows the change."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class CommentMessage:
    message_id: str
    seq: int
    author: Literal["user", "agent"]
    body: str
    sent_at: datetime | None
    request_key: str | None
    #: An owner's message: the thread a send carried it to. An agent's: the
    #: thread it answered from.
    thread_id: str | None
    created_at: datetime
    #: In a shared workspace, the member who wrote a person's message, and
    #: their name; None for a personal workspace's and for the agent's.
    written_by: str | None = None
    written_by_name: str | None = None


@dataclass(frozen=True)
class Comment:
    comment_id: str
    artifact_id: str
    #: The record's: on a chart, ``path`` is its id and there is no file.
    kind: RecordKind
    number: int
    #: The file's path when the comment was made; a chart's id; a Drive
    #: file's path in its space (``entry_id`` names the file).
    path: str
    #: Both None on a chart, which has no file to hash or title to read.
    file_sha256: str | None
    title: str | None
    anchor: dict[str, Any]
    status: Status
    delivery: Delivery
    #: Queued: the thread it waits for. Sent: the thread it last went to.
    thread_id: str | None
    thread_title: str | None
    thread_archived: bool
    created_at: datetime
    updated_at: datetime
    resolved_at: datetime | None
    #: The ``seq`` of the newest message the owner has seen; 0 for none.
    read_through: int
    #: The agent's messages past ``read_through``.
    unread: int
    messages: tuple[CommentMessage, ...] = ()
    #: On a thread's queue, which spans artifacts: the record's workspace,
    #: where its file is now (``PLACE_SQL``), and a Drive file's entry.
    workspace_id: str | None = None
    place: str | None = None
    entry_id: str | None = None


@dataclass(frozen=True)
class CommentCounts:
    #: The owner's open comments, what a tab's count shows.
    open: int
    #: Comments holding an agent message the owner has not read. Comments,
    #: not messages: a comment is what the owner opens, and opening it clears it.
    unread: int
    #: All of them, resolved ones too: whether there is anything to list.
    total: int


# Comment ``c``'s record as ``k``, the owner's cursor on it as ``r``, and the
# thread it waits for or went to as ``t``: every query that selects
# ``_COMMENT_COLUMNS`` joins all three.
_COMMENT_JOINS = """
    JOIN share_links k ON k.artifact_id = c.artifact_id
    LEFT JOIN artifact_comment_reads r
      ON r.comment_id = c.comment_id AND r.user_id = c.user_id
    LEFT JOIN conversation_threads t
      ON t.conversation_thread_id = c.thread_id
"""

# The agent's messages past the owner's cursor; with no cursor, all of them.
_UNREAD_SQL = """
    (SELECT COUNT(*) FROM artifact_comment_messages um
      WHERE um.comment_id = c.comment_id AND um.author = 'agent'
        AND um.seq > COALESCE(r.read_through, 0))::int
"""

_COMMENT_COLUMNS = f"""
    c.comment_id::text, c.artifact_id::text, c.number, c.path, c.file_sha256,
    c.title, c.anchor, c.status, c.delivery, c.thread_id::text,
    t.title AS thread_title, (t.archived_at IS NOT NULL) AS thread_archived,
    c.created_at, c.updated_at, c.resolved_at,
    COALESCE(r.read_through, 0) AS read_through, {_UNREAD_SQL} AS unread, k.kind
"""

# Moves a reader's cursor forward, never back, and returns a row only when it
# moved, so a read that changes nothing tells no one.
_ADVANCE_CURSOR_SQL = """
    INSERT INTO artifact_comment_reads AS r (comment_id, user_id, read_through)
    VALUES (%s, %s, %s)
    ON CONFLICT (comment_id, user_id) DO UPDATE
       SET read_through = GREATEST(r.read_through, EXCLUDED.read_through),
           updated_at = NOW()
     WHERE r.read_through < EXCLUDED.read_through
    RETURNING r.read_through
"""


async def messages_by_comment(
    cur, comment_ids: list[str]
) -> dict[str, list[CommentMessage]]:
    if not comment_ids:
        return {}
    await cur.execute(
        """
        SELECT m.message_id::text, m.comment_id::text, m.seq, m.author, m.body,
               m.sent_at, m.request_key::text, m.thread_id::text, m.created_at,
               m.written_by, u.name AS written_by_name
          FROM artifact_comment_messages m
          LEFT JOIN users u ON u.user_id = m.written_by
         WHERE m.comment_id = ANY(%s::uuid[])
         ORDER BY m.comment_id, m.seq
        """,
        (comment_ids,),
    )
    grouped: dict[str, list[CommentMessage]] = {cid: [] for cid in comment_ids}
    for row in await cur.fetchall():
        grouped.setdefault(row.pop("comment_id"), []).append(CommentMessage(**row))
    return grouped


async def _with_messages(cur, rows: list[dict[str, Any]]) -> list[Comment]:
    messages = await messages_by_comment(cur, [r["comment_id"] for r in rows])
    return [
        Comment(**row, messages=tuple(messages.get(row["comment_id"], ())))
        for row in rows
    ]


async def _read_comment(cur, comment_id: str) -> Comment:
    await cur.execute(
        f"""
        SELECT {_COMMENT_COLUMNS}
          FROM artifact_comments c {_COMMENT_JOINS}
         WHERE c.comment_id = %s
        """,
        (comment_id,),
    )
    row = await cur.fetchone()
    if row is None:
        raise CommentNotFound(comment_id)
    return (await _with_messages(cur, [row]))[0]


async def _list_comments(cur, artifact_id: str) -> list[Comment]:
    await cur.execute(
        f"""
        SELECT {_COMMENT_COLUMNS}
          FROM artifact_comments c {_COMMENT_JOINS}
         WHERE c.artifact_id = %s
         ORDER BY c.number
        """,
        (artifact_id,),
    )
    return await _with_messages(cur, await cur.fetchall())


async def append_message(
    cur,
    *,
    comment_id: str,
    author: Literal["user", "agent"],
    body: str,
    thread_id: str | None = None,
    written_by: str | None = None,
) -> int:
    """Add a message to a comment's thread under the next ``seq``; returns it.

    The caller holds the comment row's lock (``FOR UPDATE``, or the insert
    that made the row). This statement starts after the lock was granted, so
    its snapshot holds every message committed before, and two writers can
    never take one number or take them out of commit order.
    """
    await cur.execute(
        """
        INSERT INTO artifact_comment_messages
            (comment_id, author, body, thread_id, written_by, seq)
        VALUES (%s, %s, %s, %s, %s, (
            SELECT COALESCE(MAX(seq), 0) + 1
              FROM artifact_comment_messages
             WHERE comment_id = %s
        ))
        RETURNING seq
        """,
        (comment_id, author, body, thread_id, written_by, comment_id),
    )
    return (await cur.fetchone())["seq"]


async def _advance_cursor(cur, *, comment_id: str, user_id: str, through: int) -> bool:
    """Move ``user_id``'s cursor on a comment up to ``through``; whether it moved."""
    if through < 1:
        return False
    await cur.execute(_ADVANCE_CURSOR_SQL, (comment_id, user_id, through))
    return await cur.fetchone() is not None


async def _lock_owned_comment(
    cur, *, user_id: str, artifact_id: str, comment_id: str
) -> dict[str, Any]:
    await cur.execute(
        """
        SELECT c.delivery, c.status, c.thread_id::text
          FROM artifact_comments c
         WHERE c.comment_id = %s AND c.artifact_id = %s AND c.user_id = %s
           FOR UPDATE OF c
        """,
        (comment_id, artifact_id, user_id),
    )
    row = await cur.fetchone()
    if row is None:
        raise CommentNotFound(comment_id)
    return row


def _writer(user_id: str, caller: str) -> str | None:
    """Who a person's message names as its writer: a member writing in a
    shared workspace, whose messages are all its holder's (``user_id``);
    nobody in a personal one, whose messages are all its owner's."""
    return caller if caller != user_id else None


async def _queue_thread(
    cur,
    *,
    user_id: str,
    artifact_id: str,
    current: dict[str, Any] | None,
    thread_id: str | None,
    caller: str,
) -> str | None:
    """The thread a comment queued now waits for: the one named, checked,
    else the one it already waits for.

    A comment already queued keeps its thread unasked, even one a delete has
    cleared, which the app then shows waiting for the default; one newly
    queued must name a thread. ``caller`` must see the thread either way, so
    no words of a member's wait for a private thread they cannot open.
    """
    if thread_id is not None:
        await require_destination(
            cur, user_id=user_id, artifact_id=artifact_id, thread_id=thread_id,
            caller=caller,
        )
        return thread_id
    if current is not None and current["delivery"] == "queued":
        if current["thread_id"]:
            await require_reached(
                cur, user_id=user_id, thread_id=current["thread_id"], caller=caller
            )
        return current["thread_id"]
    raise CommentConflict(
        "destination_required", "Name the thread the comment waits for."
    )


async def create_comment(
    *,
    user_id: str,
    artifact_id: str,
    anchor: dict[str, Any],
    body: str,
    delivery: Literal["note", "queued"],
    thread_id: str | None = None,
    file_sha256: str | None = None,
    title: str | None = None,
    pictures: tuple[CommentPicture, ...] = (),
    caller: str,
) -> Comment:
    """The owner's new comment on the live file, a chart or a Drive file
    (kept under the file's path then), with its first message, written by
    ``caller`` (:func:`_writer`).

    The record row is locked while the comment takes the next number, so two
    comments never share one. A queued comment waits for ``thread_id``, which
    must be a thread its comments may go to. A comment is never created sent:
    only a chat send carries one to the agent (``delivery.claim_comments``).
    The owner has read what they just wrote, so their cursor starts at it.
    A Drive comment's ``pictures`` are written with it, so its anchor never
    names one that is not there.
    """
    async with get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    f"""
                    WITH l AS (
                        UPDATE share_links l
                           SET last_comment_number = l.last_comment_number + 1
                          FROM workspaces w
                         WHERE l.artifact_id = %(artifact_id)s AND {COMMENT_RECORDS}
                           AND w.workspace_id = l.workspace_id
                           AND w.user_id = %(user_id)s AND w.status <> 'deleted'
                        RETURNING l.last_comment_number, l.path, l.drive_entry_id
                    )
                    SELECT l.last_comment_number, {PLACE_SQL} AS path
                      FROM l {DRIVE_JOIN}
                    """,
                    {"artifact_id": artifact_id, "user_id": user_id},
                )
                record = await cur.fetchone()
                if record is None:
                    raise ArtifactNotFound(artifact_id)
                if delivery == "queued":
                    thread_id = await _queue_thread(
                        cur,
                        user_id=user_id,
                        artifact_id=artifact_id,
                        current=None,
                        thread_id=thread_id,
                        caller=caller,
                    )
                else:
                    thread_id = None
                await cur.execute(
                    """
                    INSERT INTO artifact_comments
                        (artifact_id, user_id, number, path, file_sha256, title,
                         anchor, delivery, thread_id)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING comment_id::text
                    """,
                    (
                        artifact_id,
                        user_id,
                        record["last_comment_number"],
                        record["path"],
                        file_sha256,
                        clip_title(title),
                        SafeJson(anchor),
                        delivery,
                        thread_id,
                    ),
                )
                comment_id = (await cur.fetchone())["comment_id"]
                if pictures:
                    await cur.executemany(
                        """
                        INSERT INTO artifact_comment_pictures
                            (comment_id, name, content_type, content)
                        VALUES (%s, %s, %s, %s)
                        """,
                        [(comment_id, p.name, p.content_type, p.content) for p in pictures],
                    )
                # The row is this transaction's until it commits: no other
                # writer can reach it, so the lock is already held.
                seq = await append_message(
                    cur, comment_id=comment_id, author="user", body=body,
                    written_by=_writer(user_id, caller),
                )
                await _advance_cursor(
                    cur, comment_id=comment_id, user_id=user_id, through=seq
                )
                return await _read_comment(cur, comment_id)


async def list_comments(artifact_id: str) -> list[Comment]:
    """Every comment on an artifact with its messages, by pin number."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            return await _list_comments(cur, artifact_id)


async def add_owner_message(
    *,
    user_id: str,
    artifact_id: str,
    comment_id: str,
    body: str,
    delivery: Literal["note", "queued"] | None,
    thread_id: str | None = None,
    caller: str,
) -> tuple[Comment, str | None]:
    """The owner writes again on a comment, which reopens it if resolved.

    The new words have not reached the agent, so the comment waits as
    ``delivery``; left out, it keeps waiting where it was, or as a note when
    everything before had been sent. Queued, it waits for ``thread_id``, or
    the thread it already waits for. Writing under the thread means the owner
    saw it, so their cursor moves to the new message.

    Returns the comment and the thread it waited for or went to before, read
    under the same lock, so both threads' queues can be told.
    """
    async with get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                current = await _lock_owned_comment(
                    cur, user_id=user_id, artifact_id=artifact_id, comment_id=comment_id
                )
                if delivery is None:
                    delivery = (
                        "note" if current["delivery"] == "sent" else current["delivery"]
                    )
                if delivery == "queued":
                    thread_id = await _queue_thread(
                        cur,
                        user_id=user_id,
                        artifact_id=artifact_id,
                        current=current,
                        thread_id=thread_id,
                        caller=caller,
                    )
                else:
                    thread_id = None
                seq = await append_message(
                    cur, comment_id=comment_id, author="user", body=body,
                    written_by=_writer(user_id, caller),
                )
                await _advance_cursor(
                    cur, comment_id=comment_id, user_id=user_id, through=seq
                )
                await cur.execute(
                    """
                    UPDATE artifact_comments
                       SET delivery = %s, thread_id = %s, sent_from = NULL,
                           status = 'open', resolved_at = NULL, updated_at = NOW()
                     WHERE comment_id = %s
                    """,
                    (delivery, thread_id, comment_id),
                )
                comment = await _read_comment(cur, comment_id)
    return comment, current["thread_id"]


async def update_comment(
    *,
    user_id: str,
    artifact_id: str,
    comment_id: str,
    delivery: Literal["note", "queued"] | None = None,
    thread_id: str | None = None,
    status: Status | None = None,
    caller: str,
) -> tuple[Comment, str | None]:
    """Move a comment between note and queued, send it to another thread's
    queue, resolve or reopen it, as ``caller`` (:func:`_queue_thread`).

    Only words that have not reached the agent can wait, so a sent comment
    cannot be moved. Resolving a queued comment drops it back to a note, and
    a resolved one is reopened before it can be queued. ``thread_id`` is
    where a queued comment waits; it means nothing to a note.

    Returns the comment and its thread before, as :func:`add_owner_message`.
    """
    async with get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                current = await _lock_owned_comment(
                    cur, user_id=user_id, artifact_id=artifact_id, comment_id=comment_id
                )
                new_status = status or current["status"]
                new_delivery = current["delivery"]
                moving = delivery is not None and delivery != current["delivery"]
                if moving or (thread_id is not None and delivery != "note"):
                    if current["delivery"] == "sent":
                        raise CommentConflict(
                            "comment_sent",
                            "Everything in this comment has reached the agent.",
                        )
                if delivery is not None:
                    new_delivery = delivery
                if new_status == "resolved" and new_delivery == "queued":
                    if delivery == "queued":
                        raise CommentConflict(
                            "comment_resolved",
                            "Reopen the comment to queue it.",
                        )
                    new_delivery = "note"
                new_thread = current["thread_id"]
                if new_delivery == "queued":
                    new_thread = await _queue_thread(
                        cur,
                        user_id=user_id,
                        artifact_id=artifact_id,
                        current=current,
                        thread_id=thread_id,
                        caller=caller,
                    )
                elif new_delivery == "note":
                    new_thread = None
                await cur.execute(
                    """
                    UPDATE artifact_comments
                       SET delivery = %s, thread_id = %s, status = %s,
                           resolved_at = CASE WHEN %s
                                              THEN COALESCE(resolved_at, NOW())
                                         END,
                           updated_at = NOW()
                     WHERE comment_id = %s
                    """,
                    (
                        new_delivery,
                        new_thread,
                        new_status,
                        new_status == "resolved",
                        comment_id,
                    ),
                )
                comment = await _read_comment(cur, comment_id)
    return comment, current["thread_id"]


async def edit_owner_message(
    *,
    user_id: str,
    artifact_id: str,
    comment_id: str,
    message_id: str,
    body: str,
    caller: str,
) -> Comment:
    """Change the words of an owner's message that no send has taken, as
    the one who wrote it (:func:`_writer`); the anchor stays.

    One statement decides it by the rows' state: it locks the comment row as
    a send's claim does (``claim_comments``), so whichever comes second sees
    the other's outcome. A comment a send took is ``sent``, and a message it
    carried has ``sent_at``; either leaves nothing to change, which is
    refused as reached rather than written where the agent already read it.
    A message the caller did not write, or none by that id, is not found.
    """
    async with get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    WITH c AS (
                        UPDATE artifact_comments
                           SET updated_at = NOW()
                         WHERE comment_id = %(comment_id)s
                           AND artifact_id = %(artifact_id)s
                           AND user_id = %(user_id)s
                           AND delivery <> 'sent'
                        RETURNING comment_id
                    )
                    UPDATE artifact_comment_messages m
                       SET body = %(body)s
                      FROM c
                     WHERE m.comment_id = c.comment_id
                       AND m.message_id = %(message_id)s
                       AND m.author = 'user'
                       AND m.sent_at IS NULL AND m.request_key IS NULL
                       AND m.written_by IS NOT DISTINCT FROM %(writer)s
                    RETURNING m.message_id
                    """,
                    {
                        "comment_id": comment_id,
                        "artifact_id": artifact_id,
                        "user_id": user_id,
                        "message_id": message_id,
                        "body": body,
                        "writer": _writer(user_id, caller),
                    },
                )
                if await cur.fetchone() is None:
                    # Words the caller did not write are not theirs to reach,
                    # as a comment of another user's is not; only their own
                    # words a send took are refused as reached.
                    await cur.execute(
                        """
                        SELECT m.author, m.written_by
                          FROM artifact_comments c
                          LEFT JOIN artifact_comment_messages m
                            ON m.comment_id = c.comment_id
                           AND m.message_id = %s
                         WHERE c.comment_id = %s AND c.artifact_id = %s
                           AND c.user_id = %s
                        """,
                        (message_id, comment_id, artifact_id, user_id),
                    )
                    found = await cur.fetchone()
                    if (
                        found is None
                        or found["author"] != "user"
                        or found["written_by"] != _writer(user_id, caller)
                    ):
                        raise CommentNotFound(comment_id)
                    raise CommentConflict(
                        "comment_sent",
                        "These words have reached the agent, so they can no "
                        "longer be edited.",
                    )
                return await _read_comment(cur, comment_id)


@dataclass(frozen=True)
class DeletedComment:
    #: The thread it waited for or went to.
    thread_id: str | None
    workspace_id: str
    #: The pictures it named, workspace-relative, which its computer may drop
    #: once no comment left in the workspace names them (``unnamed_pictures``).
    pictures: tuple[str, ...]


#: Where a comment's picture is written for the agent: the workspace's own
#: comments folder, so a stored path can only name a picture the app wrote.
PICTURE_PATH = r"^\.agents/comments/[A-Za-z0-9][A-Za-z0-9._-]{0,199}\.(png|jpg|jpeg)$"
#: A Drive comment's picture, named by the server after its box (n from 1):
#: kept beside the comment (``artifact_comment_pictures``), not in a folder.
DRIVE_PICTURE_NAME = r"^box-[1-9][0-9]?\.(png|jpg)$"

PictureType = Literal["image/png", "image/jpeg"]
#: What a picture may be, by its first bytes, and the extension its name takes.
_PICTURE_TYPES: tuple[tuple[bytes, PictureType, str], ...] = (
    (b"\x89PNG\r\n\x1a\n", "image/png", "png"),
    (b"\xff\xd8\xff", "image/jpeg", "jpg"),
)


def picture_type(content: bytes) -> tuple[PictureType, str]:
    """A picture's type and its name's extension, read off its first bytes
    and never taken from the sender; ``ValueError`` for any other file."""
    for magic, content_type, extension in _PICTURE_TYPES:
        if content.startswith(magic):
            return content_type, extension
    raise ValueError("a picture is a PNG or a JPEG")


@dataclass(frozen=True)
class CommentPicture:
    """A picture a Drive comment is saved with."""

    name: str
    content_type: PictureType
    content: bytes

    @classmethod
    def of_box(cls, box: int, content: bytes) -> CommentPicture:
        """The picture of the anchor's box at index ``box``, named after it
        as ``DRIVE_PICTURE_NAME`` reads."""
        content_type, extension = picture_type(content)
        return cls(f"box-{box + 1}.{extension}", content_type, content)


async def comment_picture(*, user_id: str, comment_id: str, name: str) -> bytes | None:
    """A Drive comment's picture, when the comment is on a record of
    ``user_id``'s; None for anything else, so another person's picture reads
    as one that does not exist."""
    comment_id = normalize_uuid(comment_id) or ""
    if not comment_id or not re.fullmatch(DRIVE_PICTURE_NAME, name):
        return None
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT p.content
                  FROM artifact_comment_pictures p
                  JOIN artifact_comments c ON c.comment_id = p.comment_id
                  JOIN share_links l ON l.artifact_id = c.artifact_id
                  JOIN workspaces w ON w.workspace_id = l.workspace_id
                 WHERE p.comment_id = %s AND p.name = %s AND l.kind = 'drive'
                   AND w.user_id = %s AND w.status <> 'deleted'
                """,
                (comment_id, name, user_id),
            )
            row = await cur.fetchone()
    return None if row is None else bytes(row["content"])


def anchor_pictures(anchor: dict[str, Any]) -> list[str]:
    """The pictures an anchor names: a box's on an image or a PDF, a
    region's on a chart. Only what a saved anchor may name counts: the
    anchor is stored as the client sent it, and its pictures are deleted
    with it."""
    parts = [*(anchor.get("boxes") or ()), *(anchor.get("marks") or ())]
    named = (p.get("picture") for p in parts if isinstance(p, dict))
    return list(
        dict.fromkeys(
            p for p in named if isinstance(p, str) and re.fullmatch(PICTURE_PATH, p)
        )
    )


async def unnamed_pictures(workspace_id: str, pictures: list[str]) -> list[str]:
    """Those of ``pictures`` no comment in the workspace names now, in order.

    Asked after the delete has committed, just before the pictures go: a
    comment saved since may name one, and two comments naming the same
    picture deleted at once would each still see the other inside their own
    transactions."""
    if not pictures:
        return []
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT p.picture FROM unnest(%(pictures)s::text[]) AS p(picture)
                 WHERE NOT EXISTS (
                     SELECT 1 FROM artifact_comments c
                       JOIN share_links l ON l.artifact_id = c.artifact_id
                      WHERE l.workspace_id = %(workspace_id)s
                        AND (c.anchor @> jsonb_build_object('boxes',
                                jsonb_build_array(jsonb_build_object('picture', p.picture)))
                          OR c.anchor @> jsonb_build_object('marks',
                                jsonb_build_array(jsonb_build_object('picture', p.picture))))
                 )
                """,
                {"pictures": pictures, "workspace_id": workspace_id},
            )
            unnamed = {r["picture"] for r in await cur.fetchall()}
    return [p for p in pictures if p in unnamed]


async def delete_comment(
    *, user_id: str, artifact_id: str, comment_id: str
) -> DeletedComment | None:
    """Delete a comment and its messages; its number is never reused. None
    when it was not there."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                WITH gone AS (
                    DELETE FROM artifact_comments
                     WHERE comment_id = %s AND artifact_id = %s AND user_id = %s
                    RETURNING thread_id, artifact_id, anchor
                )
                SELECT gone.thread_id::text, l.workspace_id::text, gone.anchor
                  FROM gone JOIN share_links l ON l.artifact_id = gone.artifact_id
                """,
                (comment_id, artifact_id, user_id),
            )
            row = await cur.fetchone()
    if row is None:
        return None
    return DeletedComment(
        thread_id=row["thread_id"],
        workspace_id=row["workspace_id"],
        pictures=tuple(anchor_pictures(row["anchor"] or {})),
    )


async def list_queued_comments(
    *, user_id: str, thread_id: str, drive_on: bool
) -> list[Comment]:
    """The comments waiting for ``thread_id``'s next send, on any artifact of
    a workspace that still stands, the only ones a send can claim
    (``SENDABLE_SQL``, ``drive_on`` the owner's Drive)."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT {_COMMENT_COLUMNS}, l.workspace_id::text,
                       {PLACE_SQL} AS place, de.entry_id::text AS entry_id
                  FROM artifact_comments c
                  JOIN share_links l ON l.artifact_id = c.artifact_id
                  JOIN workspaces w
                    ON w.workspace_id = l.workspace_id AND w.status <> 'deleted'
                  {DRIVE_JOIN}
                  {_COMMENT_JOINS}
                 WHERE c.thread_id = %(thread_id)s AND c.user_id = %(user_id)s
                   AND c.delivery = 'queued' AND {SENDABLE_SQL}
                 ORDER BY l.created_at, l.artifact_id, c.number
                """,
                {"thread_id": thread_id, "user_id": user_id, "drive_on": drive_on},
            )
            return await _with_messages(cur, await cur.fetchall())


async def mark_comment_read(
    *, user_id: str, artifact_id: str, comment_id: str, through: int
) -> tuple[Comment, bool]:
    """Move the owner's cursor on a comment to ``through``, the newest message
    their view displayed. Returns the comment and whether the cursor moved.

    The cursor never moves back, nor past the latest message, so a reply that
    landed after the view drew stays unread. ``FOR KEY SHARE`` only keeps the
    comment from being deleted under the cursor's insert; the comment row
    itself is never written.
    """
    async with get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    SELECT (SELECT COALESCE(MAX(m.seq), 0)
                              FROM artifact_comment_messages m
                             WHERE m.comment_id = c.comment_id) AS latest
                      FROM artifact_comments c
                     WHERE c.comment_id = %s AND c.artifact_id = %s
                       AND c.user_id = %s
                       FOR KEY SHARE
                    """,
                    (comment_id, artifact_id, user_id),
                )
                row = await cur.fetchone()
                if row is None:
                    raise CommentNotFound(comment_id)
                moved = await _advance_cursor(
                    cur,
                    comment_id=comment_id,
                    user_id=user_id,
                    through=min(through, row["latest"]),
                )
                return await _read_comment(cur, comment_id), moved


async def mark_artifact_read(
    *, user_id: str, artifact_id: str
) -> tuple[list[Comment], list[str]]:
    """Move the owner's cursor on every comment of an artifact to its latest
    message. Returns the artifact's comments and the ids whose cursor moved.
    The comments are locked in id order, the order every multi-comment writer
    takes them."""
    async with get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    SELECT comment_id::text
                      FROM artifact_comments
                     WHERE artifact_id = %s AND user_id = %s
                     ORDER BY comment_id
                       FOR KEY SHARE
                    """,
                    (artifact_id, user_id),
                )
                ids = [r["comment_id"] for r in await cur.fetchall()]
                moved: list[str] = []
                if ids:
                    await cur.execute(
                        """
                        INSERT INTO artifact_comment_reads AS r
                            (comment_id, user_id, read_through)
                        SELECT m.comment_id, %s, MAX(m.seq)
                          FROM artifact_comment_messages m
                         WHERE m.comment_id = ANY(%s::uuid[])
                         GROUP BY m.comment_id
                        ON CONFLICT (comment_id, user_id) DO UPDATE
                           SET read_through =
                                   GREATEST(r.read_through, EXCLUDED.read_through),
                               updated_at = NOW()
                         WHERE r.read_through < EXCLUDED.read_through
                        RETURNING r.comment_id::text
                        """,
                        (user_id, ids),
                    )
                    moved = [r["comment_id"] for r in await cur.fetchall()]
                return await _list_comments(cur, artifact_id), moved


async def comment_counts(artifact_id: str, *, user_id: str) -> CommentCounts:
    """The owner's open comments on the artifact, those holding an agent
    message they have not read, and all of them, in one read."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT COUNT(*) FILTER (WHERE c.status = 'open')::int AS open,
                       COUNT(*) FILTER (WHERE {_UNREAD_SQL} > 0)::int AS unread,
                       COUNT(*)::int AS total
                  FROM artifact_comments c
                  LEFT JOIN artifact_comment_reads r
                    ON r.comment_id = c.comment_id AND r.user_id = c.user_id
                 WHERE c.artifact_id = %s AND c.user_id = %s
                """,
                (artifact_id, user_id),
            )
            row = await cur.fetchone()
    return CommentCounts(**row) if row else CommentCounts(open=0, unread=0, total=0)


async def drive_comment_counts(
    *, user_id: str, space_id: str
) -> dict[str, CommentCounts]:
    """:func:`comment_counts` for each file of a Drive space, by entry id, as
    the Drive's lists mark them: only a live file with one of the two, so
    one in the trash only once it is back."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT de.entry_id::text,
                       COUNT(*) FILTER (WHERE c.status = 'open')::int AS open,
                       COUNT(*) FILTER (WHERE {_UNREAD_SQL} > 0)::int AS unread,
                       COUNT(*)::int AS total
                  FROM share_links l
                  JOIN drive_entries de
                    ON de.entry_id = l.drive_entry_id
                   AND de.space_id = %(space_id)s AND NOT {DELETED_SQL}
                  JOIN artifact_comments c
                    ON c.artifact_id = l.artifact_id AND c.user_id = %(user_id)s
                  LEFT JOIN artifact_comment_reads r
                    ON r.comment_id = c.comment_id AND r.user_id = c.user_id
                 WHERE l.workspace_id = %(home_id)s AND l.kind = 'drive'
                 GROUP BY de.entry_id
                """,
                {
                    "user_id": user_id,
                    "space_id": space_id,
                    "home_id": get_home_workspace_id(user_id),
                },
            )
            rows = await cur.fetchall()
    return {
        r["entry_id"]: CommentCounts(open=r["open"], unread=r["unread"], total=r["total"])
        for r in rows
        if r["open"] or r["unread"]
    }
