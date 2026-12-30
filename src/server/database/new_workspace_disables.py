"""What a user's new workspaces start without, for what has no row to say so.

A server of the user's own carries the choice on its catalog row
(``enabled_in_new_workspaces``). Built-in servers and skills keep the
exception instead, as ``account_disables`` does: a row is off in new
workspaces, absence is on. ``start_new_workspace_selection`` turns each row
into the workspace's own switch when one is created, so an existing workspace
never reads this table.
"""

from dataclasses import dataclass
from typing import Literal

from psycopg.rows import dict_row

from src.server.database.pool import get_db_connection

NewWorkspaceKind = Literal["server", "skill"]


@dataclass(frozen=True)
class NewWorkspaceDisables:
    """One user's names kept out of new workspaces, both kinds, from one read."""

    servers: frozenset[str] = frozenset()
    skills: frozenset[str] = frozenset()


async def list_new_workspace_disables(user_id: str) -> NewWorkspaceDisables:
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT kind, name FROM user_new_workspace_disables WHERE user_id = %s",
                (user_id,),
            )
            rows = await cur.fetchall()
    return NewWorkspaceDisables(
        servers=frozenset(r["name"] for r in rows if r["kind"] == "server"),
        skills=frozenset(r["name"] for r in rows if r["kind"] == "skill"),
    )


async def write_new_workspace_disable(
    cur, user_id: str, kind: NewWorkspaceKind, name: str, *, disabled: bool
) -> None:
    """Write or clear one name, on the caller's cursor and under its
    ``lock_user_writes``, so a workspace create reads the choice either before
    this write or after it."""
    if disabled:
        await cur.execute(
            """
            INSERT INTO user_new_workspace_disables (user_id, kind, name)
            VALUES (%s, %s, %s)
            ON CONFLICT (user_id, kind, name) DO NOTHING
            """,
            (user_id, kind, name),
        )
    else:
        await cur.execute(
            "DELETE FROM user_new_workspace_disables "
            "WHERE user_id = %s AND kind = %s AND name = %s",
            (user_id, kind, name),
        )


async def forget_skill(cur, user_id: str, name: str) -> None:
    """Drop a skill's choice, on the caller's cursor, once the skill it
    described is gone from the account tier: a later skill of the same name is
    a different one."""
    await cur.execute(
        "DELETE FROM user_new_workspace_disables "
        "WHERE user_id = %s AND kind = 'skill' AND name = %s",
        (user_id, name),
    )
