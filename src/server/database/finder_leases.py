"""One independently rotating Mac lease per computer. Keep one generation
for a download in flight while the desktop renews its lease. A stop changes
the fence even if best-effort cleanup could not delete the row.
"""

from datetime import datetime
from typing import Any

from psycopg.rows import dict_row

from src.server.database.pool import get_db_connection
from src.server.database.sql_fences import FENCE_BINDABLE


async def save(
    computer_id: str, user_id: str, digest: bytes, expires: datetime
) -> bool:
    async with get_db_connection() as conn:
        cur = await conn.execute(
            f"""
            WITH owner AS (
                SELECT computer_id, user_id, stopped_at FROM computers
                 WHERE computer_id = %s AND user_id = %s AND {FENCE_BINDABLE}
                 FOR SHARE
            )
            INSERT INTO finder_leases AS f (computer_id, user_id, last_stop_at, token_sha256, expires_at)
            SELECT computer_id, user_id, stopped_at, %s, %s FROM owner
            ON CONFLICT (computer_id) DO UPDATE SET
                prev_token_sha256 = CASE WHEN f.user_id = EXCLUDED.user_id
                    AND f.last_stop_at IS NOT DISTINCT FROM EXCLUDED.last_stop_at
                    THEN f.token_sha256 END,
                prev_expires_at = CASE WHEN f.user_id = EXCLUDED.user_id
                    AND f.last_stop_at IS NOT DISTINCT FROM EXCLUDED.last_stop_at
                    THEN f.expires_at END,
                token_sha256 = EXCLUDED.token_sha256, expires_at = EXCLUDED.expires_at,
                user_id = EXCLUDED.user_id, last_stop_at = EXCLUDED.last_stop_at
            """,
            (computer_id, user_id, digest, expires),
        )
        return cur.rowcount == 1


async def load(computer_id: str) -> dict[str, Any] | None:
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT f.*, c.root_dir FROM finder_leases f
              JOIN computers c USING (computer_id, user_id)
             WHERE f.computer_id = %s AND c.{FENCE_BINDABLE}
               AND f.last_stop_at IS NOT DISTINCT FROM c.stopped_at
            """,
            (computer_id,),
        )
        return await cur.fetchone()


async def delete(computer_id: str) -> None:
    async with get_db_connection() as conn:
        await conn.execute(
            "DELETE FROM finder_leases WHERE computer_id = %s", (computer_id,)
        )
