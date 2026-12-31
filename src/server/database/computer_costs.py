"""What providers bill for each computer, by the hour (migration 202).

Written by the usage sweep (``services/computer_usage/costs.py``) alone, on the
one worker that holds its collector lock.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import asdict, fields
from datetime import datetime
from typing import Any, Dict, List

from psycopg.rows import dict_row

from harness.core.sandbox.runtime import SandboxCostHour

from src.server.database.pool import get_db_connection

_COLUMNS = tuple(f.name for f in fields(SandboxCostHour))

_STAMP = """
    INSERT INTO computer_cost_reads (provider_kind, provider_sandbox_id, checked_at,
                                     read_through, finished_at, error)
    VALUES (%(kind)s, %(sandbox)s, NOW(), %(through)s, %(finished)s, %(error)s)
    ON CONFLICT (provider_kind, provider_sandbox_id) DO UPDATE SET
        checked_at = EXCLUDED.checked_at,
        read_through = COALESCE(EXCLUDED.read_through, computer_cost_reads.read_through),
        finished_at = EXCLUDED.finished_at,
        error = EXCLUDED.error
"""


async def get_sandboxes_due_costs(
    *, kinds: Sequence[str], every_seconds: float, limit: int, conn=None
) -> List[Dict[str, Any]]:
    """The sandboxes whose bill is due a read, the least recently read first.

    Every sandbox a computer has run on or stands on now (a stopped one given a
    new size stands on one it has yet to run on), until its bill is finished,
    and again if it runs after that. ``released_at`` is when the last hold on it
    ended, None while it runs or its disk is still kept. Each row carries its
    computer's ``provider_config`` and ``root_dir`` for building the provider.
    """
    async with get_db_connection(conn) as owned:
        async with owned.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT s.*, c.provider_config, c.root_dir, k.read_through
                FROM (
                    SELECT provider_kind, provider_sandbox_id,
                           (array_agg(computer_id ORDER BY started_at DESC))[1] AS computer_id,
                           min(started_at) AS started_at, max(started_at) AS last_started_at,
                           CASE WHEN bool_and(held_until IS NOT NULL)
                                THEN max(held_until) END AS released_at
                    FROM (
                        SELECT provider_kind, provider_sandbox_id, computer_id,
                               started_at, held_until
                        FROM computer_runs
                        WHERE provider_kind = ANY(%(kinds)s) AND provider_sandbox_id IS NOT NULL
                        UNION ALL
                        SELECT kind, provider_ref, computer_id,
                               GREATEST(created_at, NOW() - interval '29 days'), NULL
                        FROM computers n
                        WHERE kind = ANY(%(kinds)s) AND provider_ref IS NOT NULL
                          AND status <> 'deleted'
                          AND NOT EXISTS (
                              SELECT 1 FROM computer_runs r
                              WHERE r.provider_kind = n.kind
                                AND r.provider_sandbox_id = n.provider_ref)
                    ) held
                    GROUP BY provider_kind, provider_sandbox_id
                ) s
                JOIN computers c USING (computer_id)
                LEFT JOIN computer_cost_reads k USING (provider_kind, provider_sandbox_id)
                WHERE (k.checked_at IS NULL
                       OR k.checked_at < NOW() - make_interval(secs => %(every)s))
                  AND (k.finished_at IS NULL OR s.last_started_at > k.finished_at)
                ORDER BY k.checked_at NULLS FIRST, s.started_at
                LIMIT %(limit)s
                """,
                {"kinds": list(kinds), "every": every_seconds, "limit": limit},
            )
            return [dict(r) for r in await cur.fetchall()]


async def store_costs(
    kind: str,
    sandbox_id: str,
    hours: Sequence[SandboxCostHour],
    *,
    since: datetime,
    until: datetime,
    finished_at: datetime | None,
    conn=None,
) -> None:
    """Make the hours from *since* to *until* what the bill just read says.

    Replaced whole, so an hour the provider has since taken back goes.
    """
    where = {"kind": kind, "sandbox": sandbox_id}
    async with get_db_connection(conn) as owned:
        async with owned.transaction(), owned.cursor() as cur:
            await cur.execute(
                """
                DELETE FROM computer_cost_hours
                WHERE provider_kind = %(kind)s AND provider_sandbox_id = %(sandbox)s
                  AND hour >= %(since)s AND hour < %(until)s
                """,
                {**where, "since": since, "until": until},
            )
            if hours:
                await cur.executemany(
                    f"""
                    INSERT INTO computer_cost_hours
                        (provider_kind, provider_sandbox_id, {", ".join(_COLUMNS)})
                    VALUES (%(kind)s, %(sandbox)s, {", ".join(f"%({c})s" for c in _COLUMNS)})
                    """,
                    [{**where, **asdict(hour)} for hour in hours],
                )
            await cur.execute(
                _STAMP, {**where, "through": until, "finished": finished_at, "error": None}
            )


async def store_costs_error(kind: str, sandbox_id: str, error: str, *, conn=None) -> None:
    """A read that failed: the sandbox waits its turn, and nothing read is lost."""
    async with get_db_connection(conn) as owned:
        async with owned.cursor() as cur:
            await cur.execute(
                _STAMP,
                {"kind": kind, "sandbox": sandbox_id, "through": None, "finished": None,
                 "error": error},
            )
