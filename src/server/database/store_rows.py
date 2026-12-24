"""Guarded writes on the long-term store's rows.

The store's own interface replaces a row whole and has no conditional form,
so a writer that must not put back what another just replaced goes to the
table itself.
"""

from __future__ import annotations

from typing import Any

from langgraph.store.base import Item
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool


async def merge_if_unchanged(pool: AsyncConnectionPool, seen: Item, fields: dict[str, Any]) -> bool:
    """Add ``fields`` to the row ``seen`` was read from, in one statement.

    False, and nothing written, when the row has been saved again since that
    read or is gone.
    """
    async with pool.connection() as conn:
        done = await conn.execute(
            "UPDATE store SET value = value || %s, updated_at = CURRENT_TIMESTAMP"
            " WHERE prefix = %s AND key = %s AND updated_at = %s",
            (Jsonb(fields), ".".join(seen.namespace), seen.key, seen.updated_at),
        )
        return done.rowcount == 1
