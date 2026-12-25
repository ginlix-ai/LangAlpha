"""What an ssh computer's owner is told of a Python update its machine could not take."""

from __future__ import annotations

from typing import Any, Optional

from psycopg.types.json import Json

from src.server.database.pool import get_db_connection
from src.server.database.sql_fences import FENCE_NOT_DELETED

# In the row's display ``config``, for the reasons ``KEY_LINE_NOTE`` is.
RUNTIME_NOTE = "runtime_note"

# As ``machine_id``: before the first start completes, no ref is bound.
_THE_COMPUTER = f"""user_id = %(user_id)s
                  AND kind = 'ssh'
                  AND COALESCE(provider_ref, replace(computer_id::text, '-', '')) = %(sandbox_id)s
                  AND {FENCE_NOT_DELETED}"""


async def record_runtime_note(
    user_id: str, sandbox_id: str, note: Optional[dict[str, Any]]
) -> None:
    """Keep ``note`` on the live computer that is ``sandbox_id``; None clears it."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                UPDATE computers
                SET config = (COALESCE(config, '{{}}'::jsonb) - '{RUNTIME_NOTE}')
                    || %(note)s::jsonb
                WHERE {_THE_COMPUTER}
                  AND (%(kept)s OR config ? '{RUNTIME_NOTE}')
                """,
                {
                    "note": Json({RUNTIME_NOTE: note} if note else {}),
                    "kept": note is not None,
                    "user_id": user_id,
                    "sandbox_id": sandbox_id,
                },
            )


async def switching_runtime(user_id: str, sandbox_id: str) -> bool:
    """Whether the live computer that is ``sandbox_id`` is on a switch of its
    runtime choice, which a failed start takes back (``SSH_RUNTIME_ROLLBACK``)."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                SELECT 1 FROM computers
                WHERE {_THE_COMPUTER}
                  AND config ? 'ssh_runtime_before_upgrade'
                """,
                {"user_id": user_id, "sandbox_id": sandbox_id},
            )
            return await cur.fetchone() is not None
