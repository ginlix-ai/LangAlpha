"""What an ssh computer's owner is told of the deployment's key line on its machine."""

from __future__ import annotations

from typing import Optional

from src.server.database.pool import get_db_connection
from src.server.database.sql_fences import FENCE_NOT_DELETED

# Where the sentence is kept: the row's display ``config``, as the machine's
# facts are, so writing it neither bumps ``updated_at`` nor fences on more.
KEY_LINE_NOTE = "key_line_note"


async def record_key_line_note(
    user_id: str,
    *,
    host: str,
    port: int,
    username: str,
    tunnel: str,
    note: Optional[str],
) -> int:
    """Keep ``note`` (None clears it) on every live ssh computer of
    ``user_id`` that logs in to that machine as ``username``: they share the
    one line. Returns how many rows changed."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                UPDATE computers
                SET config = COALESCE(config, '{{}}'::jsonb)
                    || jsonb_build_object('{KEY_LINE_NOTE}', %(note)s::text)
                WHERE user_id = %(user_id)s
                  AND kind = 'ssh'
                  AND {FENCE_NOT_DELETED}
                  AND provider_config->>'host' = %(host)s
                  AND provider_config->>'port' = %(port)s
                  AND provider_config->>'username' = %(username)s
                  AND COALESCE(provider_config->>'tunnel', '') = %(tunnel)s
                  AND (config->>'{KEY_LINE_NOTE}') IS DISTINCT FROM %(note)s::text
                """,
                {
                    "note": note,
                    "user_id": user_id,
                    "host": host,
                    "port": str(port),
                    "username": username,
                    "tunnel": tunnel,
                },
            )
            return cur.rowcount
