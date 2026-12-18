"""The numbers of a bot's own chat (``bot_chat_messages``, migration 179).

A bot's chat is a thread of turns: what its user wrote lies in query rows and
steers, what the bot posted in ``send_message`` calls in the checkpoint. A
row here gives one of those messages the number the bot calls it by, and
keeps the words a quote of it shows and where the app finds it.

A message has one live row, found by its ``source_key``, so a retry or a
replayed call meets the number it had. An edit or a regenerate takes messages
out of the chat (:func:`rewind`): their rows stay as ``gone``, so a number is
never given twice, and nothing reads them again.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Optional, Sequence

from psycopg.rows import dict_row

from src.server.contracts.message_refs import QuotedMessage
from src.server.database import pool
from src.server.database.sql_fences import advisory_key
from src.server.utils.pg_sanitize import strip_pg_nul_str

#: The most of a message kept for a quote to show, which is one line.
TEXT_CHARS = 1000
#: The largest number the column holds.
NUMBER_MAX = 2**31 - 1

#: What a row numbers: the message a turn opened on, one the user sent before
#: it that the turn read ahead of it (its input checkpoint holds both), one
#: they sent while the turn ran, or one the bot posted.
Kind = Literal["opener", "ahead", "steer", "post"]


def steer_key(job_id: str) -> str:
    """The ``source_key`` of a steer, by its outbox row: the turn that reads
    it and the turn it opens when none did name it alike, and the SQL that
    ends an unread one (``_outbox_sql._end_thread_steers``) spells it too."""
    return f"steer:{job_id}"


@dataclass(frozen=True)
class Message:
    """A message to number. ``source_key`` is what its send or its call is
    known by wherever it is met again; ``request_key`` is the key the app
    holds a steer by."""

    source_key: str
    kind: Kind
    text: str
    request_key: Optional[str] = None


async def _lock(conn, thread_id: str) -> None:
    # One writer per chat, so two messages never draw one number.
    await conn.execute(
        "SELECT pg_advisory_xact_lock(%s)", (advisory_key("BOT_CHAT", thread_id),)
    )


async def _number(conn, thread_id: str, message: Message, turn_index: Optional[int]) -> int:
    """The message's number, given now if it has none. Under :func:`_lock`."""
    params = {
        "thread": thread_id,
        "key": message.source_key,
        "kind": message.kind,
        "text": (strip_pg_nul_str(message.text) or "")[:TEXT_CHARS],
        "turn": turn_index,
        "request": message.request_key,
    }
    # A steer met again is read in a later turn, or opens one of its own.
    cur = await conn.execute(
        """
        UPDATE bot_chat_messages
           SET kind = %(kind)s, turn_index = %(turn)s, request_key = %(request)s
         WHERE thread_id = %(thread)s AND source_key = %(key)s AND NOT gone
        RETURNING number
        """,
        params,
    )
    if row := await cur.fetchone():
        return row[0]
    cur = await conn.execute(
        """
        INSERT INTO bot_chat_messages
            (thread_id, number, kind, source_key, text, turn_index, request_key)
        SELECT %(thread)s, COALESCE(max(number), 0) + 1, %(kind)s, %(key)s, %(text)s,
               %(turn)s, %(request)s
          FROM bot_chat_messages WHERE thread_id = %(thread)s
        RETURNING number
        """,
        params,
    )
    return (await cur.fetchone())[0]


async def number_messages(
    thread_id: str, messages: Sequence[Message], turn_index: Optional[int]
) -> list[int]:
    """The number of each of the chat's ``messages``, in the order given,
    which is the order the bot reads them in."""
    if not messages:
        return []
    async with pool.get_db_connection() as conn, conn.transaction():
        await _lock(conn, thread_id)
        return [await _number(conn, thread_id, m, turn_index) for m in messages]


async def opener_number(thread_id: str, turn_index: int) -> Optional[int]:
    """The number of the message the turn opened on."""
    async with pool.get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT max(number) FROM bot_chat_messages"
            " WHERE thread_id = %s AND turn_index = %s AND kind = 'opener' AND NOT gone",
            (thread_id, turn_index),
        )
        return (await cur.fetchone())[0]


async def post(
    thread_id: str,
    message: Message,
    turn_index: Optional[int],
    quote: Optional[int] = None,
) -> tuple[Optional[int], Optional[QuotedMessage]]:
    """Number a message the bot posted, with the message ``quote`` numbers as
    a reader is shown it. No number when the chat has no such message: then
    nothing is written. No quote for the message right above the post, which
    it follows anyway.

    One transaction, so the call run over again answers as it first did: the
    post keeps its number, and what stood above it is what stands above it.
    """
    if quote is not None and not 0 < quote <= NUMBER_MAX:
        return None, None
    async with pool.get_db_connection() as conn, conn.transaction():
        await _lock(conn, thread_id)
        cur = await conn.execute(
            "SELECT number FROM bot_chat_messages"
            " WHERE thread_id = %s AND source_key = %s AND NOT gone",
            (thread_id, message.source_key),
        )
        number = row[0] if (row := await cur.fetchone()) else None
        quoted = None
        if quote is not None:
            async with conn.cursor(row_factory=dict_row) as rows:
                await rows.execute(
                    """
                    SELECT number, kind, text, turn_index, request_key, EXISTS (
                        SELECT 1 FROM bot_chat_messages n
                         WHERE n.thread_id = m.thread_id AND n.number > m.number
                           AND NOT n.gone AND (%(post)s::int IS NULL OR n.number < %(post)s)
                    ) AS followed
                      FROM bot_chat_messages m
                     WHERE thread_id = %(thread)s AND number = %(quote)s AND NOT gone
                       AND (%(post)s::int IS NULL OR number < %(post)s)
                    """,
                    {"thread": thread_id, "quote": quote, "post": number},
                )
                quoted = await rows.fetchone()
            if quoted is None:
                return None, None
        if number is None:
            number = await _number(conn, thread_id, message, turn_index)
    if not quoted or not quoted["followed"]:
        return number, None
    kind, request_key = quoted["kind"], quoted["request_key"]
    sent_in_turn = kind in ("ahead", "steer")
    return number, QuotedMessage(
        number=quoted["number"],
        author="bot" if kind == "post" else "user",
        text=quoted["text"],
        # A steer its sender gave no key is one the app cannot tell from the
        # turn's other messages, so it is given no place to look.
        turn_index=None if sent_in_turn and not request_key else quoted["turn_index"],
        request_key=request_key if sent_in_turn else None,
    )


async def rewind(conn, thread_id: str, from_turn: int, *, edit: bool) -> None:
    """Take out of the chat what a fork from ``from_turn`` rewinds, in the
    transaction that cuts its turns. An edit replaces the turn's message, so
    the whole turn goes and what it reads is numbered afresh. A regenerate
    keeps the message it opened on and what it read ahead of it, which its
    input checkpoint holds."""
    await conn.execute(
        """
        UPDATE bot_chat_messages SET gone = true
         WHERE thread_id = %(thread)s AND NOT gone AND turn_index >= %(turn)s
           AND (%(edit)s OR turn_index > %(turn)s OR kind IN ('steer', 'post'))
        """,
        {"thread": thread_id, "turn": from_turn, "edit": edit},
    )
