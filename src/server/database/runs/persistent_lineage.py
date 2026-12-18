"""Whether a thread's history can start or continue a hosted persistent run.

OpenAI's hosted persistent mode refuses a request whose input already holds
model output from outside the mode ("Use a configuration_update to switch to
persistent reasoning after the first request"), and no request shape gets
around it. Every run records the model and level it ran
(``conversation_responses.metadata``), so the ledger answers ahead of the
call: the thread may run persistent on ``model`` only while every turn before
this one did too. A fork's input also holds the turns it inherited, rows of
the threads it came from; what those ran is read when the fork is made and
kept with it, since the source's rows change when its turns are edited.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import NamedTuple, Optional

from psycopg.rows import tuple_row

from src.server.database import pool
from src.server.utils.pg_sanitize import normalize_uuid


class InheritedSpan(NamedTuple):
    """Turns of another thread in this thread's input: ``first_turn`` to
    ``through_turn`` inclusive, read up to run ``run_horizon``; None leaves
    that bound open."""

    thread_id: str
    first_turn: Optional[int] = None
    through_turn: Optional[int] = None
    run_horizon: Optional[int] = None


#: What a run ran: its model and its reasoning level.
Run = tuple[Optional[str], Optional[str]]

_RUNS_SQL = """
    WITH s AS (
        SELECT *
          FROM unnest(%(threads)s::uuid[], %(firsts)s::int[], %(throughs)s::int[], %(horizons)s::bigint[])
               WITH ORDINALITY AS s(thread_id, first_turn, through_turn, run_horizon, ord)
    ), found AS (
        SELECT s.ord, r.turn_index,
               r.metadata->>'llm_model' AS model, r.metadata->>'reasoning_effort' AS effort
          FROM s
          JOIN conversation_responses r
            ON r.conversation_thread_id = s.thread_id
           AND (s.first_turn IS NULL OR r.turn_index >= s.first_turn)
           AND (s.through_turn IS NULL OR r.turn_index <= s.through_turn)
           AND (s.run_horizon IS NULL OR r.run_seq <= s.run_horizon)
         WHERE r.status <> 'in_progress' OR r.conversation_thread_id IS DISTINCT FROM %(own)s::uuid
    )
    SELECT model, effort FROM found
    UNION
    -- A borrowed segment names turns its thread ran up to a run it saw; one
    -- no longer on record there (an edit deleted its rows) ran something
    -- unknown.
    SELECT NULL, NULL
      FROM s
     WHERE s.run_horizon IS NOT NULL
       AND s.first_turn IS NOT NULL
       AND s.through_turn IS NOT NULL
       AND (SELECT count(DISTINCT f.turn_index) FROM found f WHERE f.ord = s.ord)
           < s.through_turn - s.first_turn + 1
"""


async def newest_run(thread_id: str) -> int:
    """The newest run ``thread_id`` has started (``run_seq``), 0 for none: a
    START told this refuses once any later run has (``run_horizon``)."""
    thread = normalize_uuid(thread_id)
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(
                "SELECT COALESCE(MAX(run_seq), 0) FROM conversation_responses "
                "WHERE conversation_thread_id = %s",
                (thread,),
            )
            return (await cur.fetchone())[0]


async def runs_in(spans: Sequence[InheritedSpan], *, own: Optional[str] = None) -> frozenset[Run]:
    """What the turns in ``spans`` ran. A turn still running counts, except on
    ``own``, the thread about to run: what another thread's running turn wrote
    so far comes with a copy of it.

    A borrowed segment (turns of its thread up to a run horizon) is held whole
    in the copy, so a turn of it missing from the ledger, its rows deleted by
    an edit since, adds ``(None, None)``: it ran something no longer known,
    never nothing."""
    spans = [
        span._replace(thread_id=thread)
        for span in spans
        if (thread := normalize_uuid(span.thread_id)) is not None
    ]
    if not spans:
        return frozenset()
    params = {
        "threads": [s.thread_id for s in spans],
        "firsts": [s.first_turn for s in spans],
        "throughs": [s.through_turn for s in spans],
        "horizons": [s.run_horizon for s in spans],
        "own": normalize_uuid(own) if own else None,
    }
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(_RUNS_SQL, params)
            return frozenset((model, effort) for model, effort in await cur.fetchall())
