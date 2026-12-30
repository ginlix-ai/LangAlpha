"""Which stopped computers still hold their sandbox's memory, and the release.

``config.memory_released_at`` on the row is the whole record: a stop later than
it left some memory held again.
"""

from __future__ import annotations

from collections.abc import Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any

from psycopg.rows import dict_row

from src.server.database.computer import _computer_cursor
from src.server.database.pool import get_db_connection
from src.server.database.sql_fences import COMPUTER_COLS

# When the provider last let go of the memory a stop left the sandbox holding.
# A stop after it left some again.
MEMORY_RELEASED_KEY = "memory_released_at"
_HOLDS_MEMORY = f"""status = 'stopped' AND provider_ref IS NOT NULL
              AND stopped_at IS NOT NULL
              AND COALESCE((config->>'{MEMORY_RELEASED_KEY}')::timestamptz, '-infinity')
                    < stopped_at"""


async def list_computers_holding_memory(
    kinds: Sequence[str], *, conn=None
) -> list[dict[str, Any]]:
    """Stopped computers of *kinds* whose sandbox may still hold its memory,
    longest stopped first."""
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT {COMPUTER_COLS}
            FROM computers
            WHERE kind = ANY(%s) AND {_HOLDS_MEMORY}
            ORDER BY stopped_at, computer_id
            """,
            (list(kinds),),
        )
        return [dict(r) for r in await cur.fetchall()]


@asynccontextmanager
async def releasing_memory(computer_id: str, provider_ref: str, stopped_at: datetime):
    """Hold a stopped computer still while its sandbox's memory is let go.

    Yields False where it was started (and maybe stopped again), moved to
    another sandbox or released since it was listed, or another worker holds it. Otherwise its row stays
    locked, so a start waits here rather than resume a sandbox being stopped,
    and leaving without an error records the release.
    """
    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT 1 FROM computers
                WHERE computer_id = %s AND provider_ref = %s AND stopped_at = %s
                  AND {_HOLDS_MEMORY}
                FOR UPDATE SKIP LOCKED
                """,
                (computer_id, provider_ref, stopped_at),
            )
            held = await cur.fetchone() is not None
            yield held
            if held:
                await cur.execute(
                    f"""
                    UPDATE computers
                    SET config = jsonb_set(
                        COALESCE(config, '{{}}'::jsonb),
                        '{{{MEMORY_RELEASED_KEY}}}', to_jsonb(NOW()))
                    WHERE computer_id = %s
                    """,
                    (computer_id,),
                )
