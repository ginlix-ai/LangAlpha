"""One probe per tunnel, with authorization checked per computer.

A check joins only an unfinished probe. Keep the last completed generation
readable while the next runs so even a delayed poll can get a fresh answer.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable

from psycopg import Rollback
from psycopg.rows import dict_row
from psycopg.types.json import Json

from src.server.database.pool import get_db_connection
from src.server.database.ssh_tunnel_health import KICK_INVENTORY, kick_sql
from src.server.database.ssh_tunnels import CONNECTED_SQL, LIVE_SQL

PROBE_SECONDS = 12


class BindingChanged(RuntimeError):
    """The computer no longer belongs to this owner on this tunnel."""


# Computers sharing a tunnel can have different owners after a transfer.
_RUNNING = """
    c.provider_config->>'tunnel' = t.tunnel_id::text
    AND c.kind = 'ssh' AND c.status = 'running'
    AND c.provider_config->'helper' = 'true'::jsonb
    AND lower(c.provider_config->>'os') = 'linux'
"""
_BOUND = f"""EXISTS (SELECT 1 FROM computers c
    WHERE c.computer_id = %s::uuid AND c.user_id = %s AND {_RUNNING}
      AND c.provider_config->>'host_key' IS NOT DISTINCT FROM %s::text)"""
_CAPABLE = "(health = 'connected' AND health_detail->'inventory_v1' IS NOT DISTINCT FROM 'true'::jsonb)"
_PENDING = "inventory_generation > inventory_completed AND inventory_expires > clock_timestamp()"
_WANTED = f"""{_PENDING} AND EXISTS (
    SELECT 1 FROM jsonb_each_text(inventory_readers) AS r(computer, owner)
    JOIN computers c ON c.computer_id = r.computer::uuid AND c.user_id = r.owner
    WHERE {_RUNNING})"""


async def request(
    tunnel: str, computer: str, owner: str, *, host_key: str | None = None
) -> int | None:
    """Join or start a generation under the tunnel lock. None selects pinned SSH."""
    binding = (tunnel, computer, owner, host_key)
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        async with conn.transaction() as tx:
            try:
                # Allow concurrent callers to join a short enrollment write,
                # but leave time in the API budget for an unlocked binding check.
                async with asyncio.timeout(0.5):
                    await cur.execute(
                        f"""SELECT inventory_generation, inventory_readers,
                                   ({_WANTED}) AS pending
                            FROM ssh_tunnels t WHERE tunnel_id = %s::uuid AND {_BOUND}
                              AND {LIVE_SQL} AND {_CAPABLE}
                            FOR UPDATE OF t""",
                        binding,
                    )
            except TimeoutError:
                raise Rollback(tx) from None
            row = await cur.fetchone()
            if row:
                return await _enroll(cur, row, tunnel, computer, owner)

        # Legacy helpers and busy rows both bypass the control channel.
        # A changed owner, tunnel or host key must never take that shortcut.
        await cur.execute(
            f"SELECT 1 FROM ssh_tunnels t WHERE tunnel_id = %s::uuid AND {_BOUND}",
            binding,
        )
        if not await cur.fetchone():
            raise BindingChanged
        return None


async def _enroll(cur, row: dict, tunnel: str, computer: str, owner: str) -> int:
    generation = row["inventory_generation"]
    reader = Json({computer: owner})
    if row["pending"]:
        if row["inventory_readers"].get(computer) != owner:
            await cur.execute(
                """UPDATE ssh_tunnels SET inventory_readers = inventory_readers || %s::jsonb
                   WHERE tunnel_id = %s::uuid""",
                (reader, tunnel),
            )
        return generation
    await cur.execute(
        f"""WITH kicked AS (
            UPDATE ssh_tunnels SET inventory_readers = %s,
                inventory_generation = inventory_generation + 1,
                inventory_expires = clock_timestamp() + interval '{PROBE_SECONDS} seconds'
            WHERE tunnel_id = %s::uuid RETURNING tunnel_id
        ) {kick_sql(KICK_INVENTORY)}""",
        (reader, tunnel),
    )
    return generation + 1


async def pending(tunnel: str) -> str | None:
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""SELECT inventory_generation::text AS id FROM ssh_tunnels t
                WHERE tunnel_id = %s::uuid AND {_WANTED}""",
            (tunnel,),
        )
        row = await cur.fetchone()
        return row["id"] if row else None


async def complete(
    tunnel: str, ask: str, report: dict, *, is_current: Callable[[], bool]
) -> None:
    async with get_db_connection() as conn, conn.transaction() as tx:
        await conn.execute(
            f"""UPDATE ssh_tunnels t SET inventory_report = %s,
                    inventory_completed = inventory_generation, inventory_readers = NULL
                WHERE tunnel_id = %s::uuid AND inventory_generation::text = %s AND {_WANTED}""",
            (Json(report), tunnel, ask),
        )
        # The gateway can switch logins while we wait for the pool or row.
        # Recheck under the row lock before making this generation visible.
        if not is_current():
            raise Rollback(tx)


async def result(
    tunnel: str, computer: str, owner: str, generation: int, *, host_key: str | None = None
) -> dict | None:
    """None while waiting, an empty dict to retry over authenticated SSH."""
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""SELECT CASE WHEN inventory_completed >= %s THEN inventory_report END AS report,
                       (inventory_generation = %s AND {_PENDING}) AS pending,
                       {CONNECTED_SQL} AS connected, {_CAPABLE} AS capable
                FROM ssh_tunnels t WHERE tunnel_id = %s::uuid AND {_BOUND}""",
            (generation, generation, tunnel, computer, owner, host_key),
        )
        row = await cur.fetchone()
        if not row:
            raise BindingChanged
        if row["report"] is None:
            # A forward can be live before hello or after control closes.
            # A later generation cannot extend this reader's deadline.
            if row["connected"] and (not row["capable"] or not row["pending"]):
                return {}
            if not row["pending"]:
                raise TimeoutError
        return row["report"]
