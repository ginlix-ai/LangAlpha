"""Which Linux machines' helpers are due a look (migration 187), and what
the look found. Policy is ``services/ssh_helper_updates``."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Dict, Optional

from psycopg.rows import dict_row

from src.server.database.pool import get_db_connection
from src.server.database.sql_fences import FENCE_NOT_DELETED
from src.server.database.ssh_tunnels import LIVE_SQL

_ON_TUNNEL = (
    f"c.kind = 'ssh' AND c.{FENCE_NOT_DELETED}"
    " AND c.provider_config->>'tunnel' = ssh_tunnels.tunnel_id::text"
)
# A connected Linux helper's machine no one is using.
_IDLE_SQL = f"""
    {LIVE_SQL}
    AND EXISTS (
        SELECT 1 FROM computers c WHERE {_ON_TUNNEL}
          AND c.status = 'running'
          AND c.provider_config->>'os' = 'Linux'
          AND c.provider_config->'helper' = 'true'::jsonb)
    AND NOT EXISTS (
        SELECT 1 FROM computers c WHERE {_ON_TUNNEL}
          AND c.last_activity_at > NOW() - %(quiet)s)
"""


async def claim_due(*, quiet: timedelta, hold: timedelta) -> Optional[Dict[str, Any]]:
    """Take the connected Linux helper machine longest due a look, held off
    every worker for *hold*, which :func:`settle` replaces. One used within
    *quiet* waits: an update restarts its helper.

    ``computer_ids`` are the machine's computers, a running one first."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                WITH due AS (
                    SELECT tunnel_id FROM ssh_tunnels
                    WHERE {_IDLE_SQL}
                      AND (helper_check_at IS NULL OR helper_check_at <= NOW())
                    ORDER BY helper_check_at NULLS FIRST
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE ssh_tunnels SET helper_check_at = NOW() + %(hold)s
                FROM due WHERE ssh_tunnels.tunnel_id = due.tunnel_id
                RETURNING ssh_tunnels.tunnel_id::text AS tunnel_id, helper_auto_update,
                    ARRAY(SELECT c.computer_id::text FROM computers c WHERE {_ON_TUNNEL}
                          ORDER BY (c.status = 'running') DESC, c.computer_id) AS computer_ids
                """,
                {"quiet": quiet, "hold": hold},
            )
            return await cur.fetchone()


async def may_update(tunnel_id: str, *, quiet: timedelta) -> bool:
    """Whether the machine is still idle, on this tunnel and its owner's to
    have updated."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"SELECT 1 FROM ssh_tunnels WHERE tunnel_id = %(id)s::uuid"
                f" AND helper_auto_update AND {_IDLE_SQL}",
                {"id": tunnel_id, "quiet": quiet},
            )
            return await cur.fetchone() is not None


async def settle(
    tunnel_id: str, *, again_in: timedelta, install: Optional[str], failed: bool
) -> None:
    """Keep what a look found, and when the machine is due the next."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "UPDATE ssh_tunnels SET helper_check_at = NOW() + %s, helper_install = %s, "
                "helper_update_failed = %s WHERE tunnel_id = %s::uuid",
                (again_in, install, failed, tunnel_id),
            )


async def postpone(tunnel_id: str, again_in: timedelta) -> None:
    """Look again after *again_in*, what was last found kept."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "UPDATE ssh_tunnels SET helper_check_at = NOW() + %s WHERE tunnel_id = %s::uuid",
                (again_in, tunnel_id),
            )


async def set_auto_update(tunnel_id: str, enabled: bool) -> bool:
    """The owner's choice. Turned on from off, the machine is due a look now,
    behind those already waiting, so no one can keep theirs in front. False
    when the tunnel is gone."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "UPDATE ssh_tunnels SET helper_auto_update = %(on)s, "
                "helper_check_at = CASE WHEN %(on)s AND NOT helper_auto_update "
                "THEN NOW() ELSE helper_check_at END "
                "WHERE tunnel_id = %(id)s::uuid",
                {"on": enabled, "id": tunnel_id},
            )
            return cur.rowcount == 1
