"""Sandboxes a create gave up on, kept until the provider has deleted them."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from psycopg.rows import dict_row

from src.server.database.pool import get_db_connection


async def record(kind: str, ref: str, reason: str, *, conn=None) -> None:
    """Note *ref* for the sweep. A name reported twice keeps its first sighting,
    which is what its absence is measured from."""
    async with get_db_connection(conn) as conn:
        await conn.execute(
            """
            INSERT INTO abandoned_sandboxes (kind, ref, reason)
            VALUES (%s, %s, %s)
            ON CONFLICT (kind, ref) DO UPDATE SET reason = EXCLUDED.reason
            """,
            (kind, ref, reason),
        )


async def hold(kind: str, ref: str, reason: str) -> None:
    """Note *ref* for the sweep to delete once nobody has renewed this for its
    ``RETRY_AFTER``: a sandbox being made ready, whose maker may die first."""
    async with get_db_connection() as conn:
        await conn.execute(
            """
            INSERT INTO abandoned_sandboxes (kind, ref, reason, attempted_at)
            VALUES (%s, %s, %s, NOW())
            """,
            (kind, ref, reason),
        )


async def renew(kind: str, ref: str) -> None:
    """Keep *ref* on ``hold``. One the sweep has claimed, or is done with, is
    past renewing."""
    async with get_db_connection() as conn:
        await conn.execute(
            """
            UPDATE abandoned_sandboxes SET attempted_at = NOW()
            WHERE kind = %s AND ref = %s AND attempts = 0
            """,
            (kind, ref),
        )


async def release(kind: str, ref: str, *, conn) -> bool:
    """Take back a sandbox put on ``hold``, in the transaction that puts a
    computer on it. False once the sweep has claimed it, which may be deleting
    it by now: it must not be used."""
    cur = await conn.execute(
        "DELETE FROM abandoned_sandboxes WHERE kind = %s AND ref = %s AND attempts = 0",
        (kind, ref),
    )
    return cur.rowcount > 0


async def is_recorded(kind: str, ref: str) -> bool:
    """Whether *ref* is up for deletion, so nothing may take it on."""
    async with get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT 1 FROM abandoned_sandboxes WHERE kind = %s AND ref = %s", (kind, ref)
        )
        return await cur.fetchone() is not None


async def claim_due(*, retry_after: timedelta, limit: int) -> list[dict[str, Any]]:
    """Take up to ``limit`` rows no worker tried within ``retry_after``,
    marking each tried so no other worker takes it meanwhile. One a live
    computer names is left alone, however it came to be here."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                WITH due AS (
                    SELECT kind, ref FROM abandoned_sandboxes AS s
                    WHERE (attempted_at IS NULL
                           OR attempted_at < NOW() - %(retry_after)s)
                      AND NOT EXISTS (
                          SELECT 1 FROM computers c
                          WHERE c.kind = s.kind AND c.provider_ref = s.ref
                            AND c.status <> 'deleted')
                    ORDER BY attempted_at ASC NULLS FIRST, created_at ASC
                    LIMIT %(limit)s
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE abandoned_sandboxes AS a
                   SET attempted_at = NOW(), attempts = a.attempts + 1
                  FROM due
                 WHERE a.kind = due.kind AND a.ref = due.ref
                RETURNING a.kind, a.ref, a.reason, a.attempts,
                          NOW() - a.created_at AS age
                """,
                {"retry_after": retry_after, "limit": limit},
            )
            return list(await cur.fetchall())


async def drop(kind: str, ref: str) -> None:
    """Forget a sandbox the provider no longer has."""
    async with get_db_connection() as conn:
        await conn.execute(
            "DELETE FROM abandoned_sandboxes WHERE kind = %s AND ref = %s", (kind, ref)
        )


async def note_attempt(kind: str, ref: str, error: str | None) -> None:
    """Record why the last try left the row, or None when it only waits out
    the absence window."""
    async with get_db_connection() as conn:
        await conn.execute(
            "UPDATE abandoned_sandboxes SET last_error = %s WHERE kind = %s AND ref = %s",
            (error, kind, ref),
        )
