"""Where bots sit in shared workspaces (``bot_seats``, migration 179).

A bot sits on a whole shared workspace (a row with no ``thread_id``) or in
some of its threads (a row each), never both: :func:`place_bot` moves it
from one to the other in one transaction. Whether a seat counts is not here:
it counts only while the bot's owner reaches the workspace, which is the
account's to say on each request (``services/bots/seats.py``). Every read
here returns what that check needs: the workspace's ``shared_workspaces``
row (its ``member_bots`` switch included), the owner's listed role on it,
and for a thread's seat ``chat_open``, whether that thread is a group
chat of the workspace. Reads skip a deleted workspace.

Locks are taken in the order every writer of these rows takes them: the
workspace, its shared row, the thread, the bot, then its seats. A post holds
its writer's reach on the shared row, then its thread, then the bot and the
seat it writes under, or inserts one for a bot it joins (``thread_posts``);
a bot's delete holds the bot, then takes its seats with it.
"""

from __future__ import annotations

from dataclasses import fields
from typing import Any, Literal, Optional, Union

from psycopg.rows import dict_row

from src.server.database import pool
from src.server.database.bots import hold_live_workspace
from src.server.database.conversation._sql import group_chat
from src.server.database.shared_workspaces import SHARED_COLS, SharedRow

_SHARED_FIELDS = tuple(f.name for f in fields(SharedRow))

def chat_open_sql(seat: str, thread: str) -> str:
    """SQL true when the seat ``seat`` (an alias of ``bot_seats``) is a whole
    workspace's, or its thread ``thread`` (an alias of
    ``conversation_threads``, joined on the seat's ``thread_id``) is a group
    chat of the seat's workspace."""
    return (
        f"({seat}.thread_id IS NULL OR ({thread}.workspace_id = {seat}.workspace_id"
        f" AND {group_chat(thread)}))"
    )


_CHAT_OPEN = chat_open_sql("bs", "ct")

# A seat with its bot, the bot's owner and their listed role, the
# workspace's shared row, and for a thread's seat the thread, on a live
# workspace.
_SEAT_SELECT = f"""
    SELECT {SHARED_COLS}, bs.bot_id::text AS bot_id, bs.thread_id::text AS thread_id,
           bs.added_at, ct.title AS thread_title, {_CHAT_OPEN} AS chat_open,
           b.name AS bot_name, b.handle AS bot_handle, b.settings->'avatar' AS bot_look,
           b.user_id AS owner_id,
           u.name AS owner_name, w.name AS workspace_name, m.role AS owner_role
      FROM bot_seats bs
      JOIN bots b ON b.bot_id = bs.bot_id
      JOIN workspaces w ON w.workspace_id = bs.workspace_id AND w.status <> 'deleted'
      JOIN shared_workspaces s ON s.workspace_id = bs.workspace_id
      LEFT JOIN conversation_threads ct ON ct.conversation_thread_id = bs.thread_id
      LEFT JOIN users u ON u.user_id = b.user_id
      LEFT JOIN shared_workspace_members m
        ON m.workspace_id = bs.workspace_id AND m.user_id = b.user_id
"""


def _seat(row: dict[str, Any]) -> dict[str, Any]:
    """A ``_SEAT_SELECT`` row, its workspace's shared row as ``shared``."""
    out = {k: v for k, v in row.items() if k not in _SHARED_FIELDS}
    out["workspace_id"] = row["workspace_id"]
    out["shared"] = SharedRow(**{k: row[k] for k in _SHARED_FIELDS})
    return out


async def _seats(where: str, params: tuple) -> list[dict[str, Any]]:
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(f"{_SEAT_SELECT} WHERE {where}", params)
        return [_seat(r) for r in await cur.fetchall()]


#: A workspace's seat before a thread's, then oldest first.
_ORDER = "bs.thread_id NULLS FIRST, bs.added_at, bs.thread_id"


async def seats_of_owner(user_id: str) -> list[dict[str, Any]]:
    """Every seat of the person's bots, oldest first."""
    return await _seats(
        "b.user_id = %s ORDER BY bs.added_at, bs.workspace_id, bs.thread_id NULLS FIRST",
        (user_id,),
    )


async def seats_of_bot(bot_id: str) -> list[dict[str, Any]]:
    """Every seat of the bot, oldest first."""
    return await _seats(
        "bs.bot_id = %s ORDER BY bs.added_at, bs.workspace_id, bs.thread_id NULLS FIRST",
        (bot_id,),
    )


async def seats_on_workspace(workspace_id: str) -> list[dict[str, Any]]:
    """Every seat on the workspace, oldest first."""
    return await _seats(
        "bs.workspace_id = %s ORDER BY bs.added_at, bs.bot_id, bs.thread_id NULLS FIRST",
        (workspace_id,),
    )


async def seat_for_thread(
    bot_id: str, workspace_id: str, thread_id: str
) -> Optional[dict[str, Any]]:
    """The bot's seat that covers the thread: on its whole workspace, or in
    that thread."""
    found = await _seats(
        f"bs.bot_id = %s AND bs.workspace_id = %s"
        f" AND (bs.thread_id IS NULL OR bs.thread_id = %s) ORDER BY {_ORDER} LIMIT 1",
        (bot_id, workspace_id, thread_id),
    )
    return found[0] if found else None


#: Why :func:`place_bot` placed nothing: the bot is not the person's, the
#: thread is not one of the workspace's shared with it, or the workspace's
#: managers do not let members bring bots.
NotPlaced = Literal["bot", "thread", "off"]


async def place_bot(
    bot_id: str, user_id: str, workspace_id: str, thread_id: Optional[str] = None
) -> Union[bool, NotPlaced]:
    """Put the person's bot on the whole workspace (no ``thread_id``),
    which takes it out of each thread it sat in there, or in the thread,
    which takes it off the whole workspace and keeps the other threads it
    sits in. True once placed, whether or not it already sat there; raises
    ``WorkspaceGone`` for a workspace deleted since the caller read it.

    The workspace is held first, the order its delete takes the rows in, so
    a delete that comes after finds the seat (``bots.retire_for_workspace``).
    The switch is read under a share lock on the shared row, which a
    manager's change takes for update, so a seat never lands after the
    switch went off. The bot is held for update against another placing of
    it, while a post's share lock on it still goes through."""
    async with pool.get_db_connection() as conn, conn.transaction():
        await hold_live_workspace(conn, workspace_id)
        cur = await conn.execute(
            "SELECT member_bots FROM shared_workspaces WHERE workspace_id = %s FOR KEY SHARE",
            (workspace_id,),
        )
        shared = await cur.fetchone()
        if shared is None or not shared[0]:
            return "off"
        if thread_id is not None:
            cur = await conn.execute(
                f"SELECT 1 FROM conversation_threads ct"
                f" WHERE ct.conversation_thread_id = %s AND ct.workspace_id = %s"
                f" AND {group_chat('ct')} FOR KEY SHARE",
                (thread_id, workspace_id),
            )
            if await cur.fetchone() is None:
                return "thread"
        cur = await conn.execute(
            "SELECT 1 FROM bots WHERE bot_id = %s AND user_id = %s FOR NO KEY UPDATE",
            (bot_id, user_id),
        )
        if await cur.fetchone() is None:
            return "bot"
        # The other kind of seat goes: a thread's seat replaces the whole
        # workspace's, and the whole workspace's every thread's.
        await conn.execute(
            "DELETE FROM bot_seats WHERE bot_id = %s AND workspace_id = %s"
            " AND (thread_id IS NULL) = %s",
            (bot_id, workspace_id, thread_id is not None),
        )
        await conn.execute(
            "INSERT INTO bot_seats (bot_id, workspace_id, thread_id) VALUES (%s, %s, %s)"
            " ON CONFLICT ON CONSTRAINT uq_bot_seats DO NOTHING",
            (bot_id, workspace_id, thread_id),
        )
    return True


async def remove_seats(
    bot_id: str, workspace_id: str, thread_id: Optional[str] = None
) -> int:
    """Take the bot out of the workspace and every thread there, or with
    ``thread_id`` out of that thread alone; how many seats went."""
    async with pool.get_db_connection() as conn:
        if thread_id is None:
            cur = await conn.execute(
                "DELETE FROM bot_seats WHERE bot_id = %s AND workspace_id = %s",
                (bot_id, workspace_id),
            )
        else:
            cur = await conn.execute(
                "DELETE FROM bot_seats WHERE bot_id = %s AND workspace_id = %s"
                " AND thread_id = %s",
                (bot_id, workspace_id, thread_id),
            )
        return cur.rowcount
