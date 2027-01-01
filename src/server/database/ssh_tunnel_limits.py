"""How much of a tunnel's machine its owner lets the agent use, and the
connection the machine was last given it on (``services.computer_limits``).

``conn`` is the session that holds the tunnel's lock: once that is lost, so is
the right to say what the machine has."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Optional

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from src.server.database.pool import get_db_connection
from src.server.database.sql_fences import FENCE_NOT_DELETED, computer_cols
from src.server.database.ssh_tunnels import LIVE_SQL


async def get_limits(tunnel_id: str, *, conn=None) -> Optional[Dict[str, Any]]:
    """The tunnel's ``limits``, ``connected_at`` and ``limits_settled_for``;
    None when it is gone."""
    async with get_db_connection(conn) as read:
        async with read.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT limits, connected_at, limits_settled_for FROM ssh_tunnels "
                "WHERE tunnel_id = %s::uuid",
                (tunnel_id,),
            )
            return await cur.fetchone()


async def unsettle(tunnel_id: str, *, conn) -> None:
    """Before the machine is given other limits: one left with them by a
    change that never finished is then given the kept ones again."""
    await conn.execute(
        "UPDATE ssh_tunnels SET limits_settled_for = NULL WHERE tunnel_id = %s::uuid",
        (tunnel_id,),
    )


async def settle(
    tunnel_id: str,
    connected_at: Optional[datetime],
    limits: Optional[Dict[str, Any]] = None,
    *,
    conn,
) -> bool:
    """The machine was given its limits on the connection of *connected_at*,
    new ones where *limits* names them. False when the tunnel is gone."""
    cur = await conn.execute(
        "UPDATE ssh_tunnels SET limits_settled_for = %s, limits = COALESCE(%s, limits) "
        "WHERE tunnel_id = %s::uuid",
        (connected_at, None if limits is None else Jsonb(limits), tunnel_id),
    )
    return cur.rowcount > 0


async def unsettled_machines(batch: int) -> List[Dict[str, Any]]:
    """A computer on each connected Linux helper whose machine was not given
    its limits on the connection it has now, ``tunnel_connected_at``."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT * FROM (
                    SELECT DISTINCT ON (t.tunnel_id) {computer_cols("c")},
                           t.connected_at AS tunnel_connected_at
                    FROM (
                        SELECT tunnel_id, connected_at FROM ssh_tunnels
                        WHERE {LIVE_SQL} AND limits_settled_for IS DISTINCT FROM connected_at
                    ) t
                    JOIN computers c ON c.provider_config->>'tunnel' = t.tunnel_id::text
                    WHERE (c.provider_config->>'helper')::boolean
                      AND lower(c.provider_config->>'os') = 'linux'
                      AND c.{FENCE_NOT_DELETED}
                    ORDER BY t.tunnel_id
                ) due
                -- Any of them, so some that never answer hold up no other.
                ORDER BY random()
                LIMIT %s
                """,
                (batch,),
            )
            return list(await cur.fetchall())
