"""Steers (SQL layer): a message for a thread's (or a task's) live agent, from
the user or the Chief of Staff.

One ``steer`` row per message, parked at insert (``next_retry_at='infinity'``).
The next model call on the thread holds it (``steered_run_id``) and the step
that reads it confirms it; a row no turn takes becomes due (``due_at``, see
``outbox._PAYLOAD_DUE_SQL``) and its executor starts a turn with it. Every ending
writes an ``outcome`` and closes the row, so a row without one is live.
"""

from datetime import datetime, timedelta
from hashlib import sha256
from typing import Any, Dict, List, Optional, Tuple

from psycopg.rows import dict_row, tuple_row

from src.server.contracts.status import (
    WAITED_STEER_KEY,
    Stopper,
    gives_back,
    waiting_run_sql,
)
from src.server.database import pool, thread_fork
from src.server.database.shared_workspaces import former_member_sql
from src.server.database.runs._outbox_sql import (
    _IS_PLATFORM_SQL,
    _IS_USER_SQL,
    _LIVE_STEER_SQL,
    _NOT_HELD_BY_RUN_SQL,
    _RESUMABLE_BY_RUN_SQL,
    _STEER_HELD_SQL,
    _TAKEABLE_STEER_SQL,
    _TARGET_SQL,
    _THREAD_REPORT_TYPES_SQL,
    _closed_steer_set,
    _end_thread_steers,
    _mark_waited,
    _repark_thread_steers,
    _steer_sql,
)
from src.server.database.runs.alerts import table as alert_table
from src.server.database.runs.hook_jobs import MENTION_RUN_META, MIXED_CALL_SET_SQL
from src.server.database.runs.outbox_alerts import alert_ordering_keys
from src.server.database.runs.report_holds import (
    confirm_steered_report_jobs,
    hold_steered_report_jobs,
    release_steered_report_jobs,
)
from src.server.utils.pg_sanitize import SafeJson


# The run that took a steer in, as text, else NULL: the turn it became
# (``claim_steer_for_turn``, or its executor's ``finish_claimed_steer``), the
# run that read it (``confirm_jobs``), or a running turn holding it for its
# next model call. A hold counts as taken, but a release or its run's ending
# without reading it hands the steer back, so taken can turn queued again.
_STEER_TAKER_SQL = (
    "(CASE WHEN {a}.payload->>'outcome' = 'turn'"
    " THEN {a}.payload->>'dispatched_run_id'"
    " WHEN {a}.payload->>'outcome' = 'delivered'"
    " THEN {a}.payload->>'steered_run_id'"
    " WHEN " + _LIVE_STEER_SQL + " AND " + _STEER_HELD_SQL
    + " THEN {a}.payload->>'steered_run_id' END)"
)


# A steer its sender marked Send now (``send_steer_now``).
_SEND_NOW_SQL = "COALESCE(({a}.payload->>'send_now')::boolean, false)"


# The uploads that messages still queued for a turn of their own name, by id.
QUEUED_UPLOADS_SQL = f"""SELECT ctx->>'attachment_id'
    FROM hook_outbox o,
         jsonb_array_elements(o.payload->'own_turn'->'additional_context') ctx
    WHERE {_steer_sql(_LIVE_STEER_SQL)} AND ctx->>'attachment_id' IS NOT NULL"""


def steer_ordering_key(thread_id: str, task_id: Optional[str] = None) -> str:
    """A steer's chain: the thread's own, apart from its report-backs so a
    parked steer never blocks one, or the task's."""
    if task_id:
        return f"{thread_id}:task:{task_id}"
    return f"{thread_id}:steer"


def _job_dict(row: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if row is None:
        return None
    job = dict(row)
    for key in ("id", "run_id"):
        if job.get(key) is not None:
            job[key] = str(job[key])
    return job


_STEER_JOB_COLUMNS = (
    "hook_outbox_id AS id, status, attempts, run_id, payload, created_at"
)


# Same envelope as chat-input.wire.ts. This only decides whether to
# retain a receipt, never who can read the attachment.
SIDE_CHAT_MARKER = "<summary>[Side chat · "


def steer_receipt(request_key: str) -> str:
    """The archive only needs equality, never the original idempotency key."""
    return sha256(request_key.encode()).hexdigest()


async def missing_shares(thread_id: str, keys: list[str], user_id: str) -> list[str]:
    """Which messages are neither queued nor part of the current parent branch?

    The admitting run can finish before the steer is read. A question that
    starts its own turn survives regeneration on the query, while a mid-turn
    message survives only on the response that read it. The outbox covers
    pending work. Delivery records the receipt before terminal jobs expire.
    """
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT k.request_key
              FROM unnest(%(keys)s::text[], %(questions)s::text[], %(receipts)s::text[])
                   AS k(request_key, question, receipt)
             WHERE NOT EXISTS (
                SELECT 1 FROM hook_outbox o
                 WHERE o.idempotency_key = 'steer:' || k.request_key AND o.ordering_key = %(ordering)s
                   AND o.payload->>'user_id' = %(user)s AND (
                      {_steer_sql(_LIVE_STEER_SQL)} OR
                      (o.payload->>'outcome' = 'delivered' AND EXISTS (
                          SELECT 1 FROM conversation_responses r
                           WHERE r.conversation_thread_id = %(thread)s
                             AND r.conversation_response_id = (o.payload->>'steered_run_id')::uuid
                      ))
                   )
                UNION ALL
                SELECT 1 FROM conversation_queries q
                 WHERE q.conversation_thread_id = %(thread)s
                   AND (q.metadata->>'question_receipt' = k.question
                        OR q.metadata->'input_steer_receipts' ? k.question)
                UNION ALL
                SELECT 1 FROM conversation_responses r
                 WHERE r.conversation_thread_id = %(thread)s
                   AND r.metadata->>'user_id' = %(user)s
                   AND r.metadata->'steer_receipts' ? k.receipt
            )
            """,
            dict(
                thread=thread_id, user=user_id, ordering=steer_ordering_key(thread_id),
                keys=keys, receipts=[steer_receipt(key) for key in keys],
                questions=[steer_receipt(f"{user_id}:{key}") for key in keys],
            ),
        )
        return [row["request_key"] for row in await cur.fetchall()]


async def get_steer_job(idempotency_key: str, conn=None) -> Optional[Dict[str, Any]]:
    """A steer row by its key: ``{id, status, attempts, run_id, payload,
    created_at}``."""
    async with pool.get_db_connection(conn) as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT {_STEER_JOB_COLUMNS} FROM hook_outbox"
                " WHERE idempotency_key = %s AND hook_type = 'steer'",
                (idempotency_key,),
            )
            return _job_dict(await cur.fetchone())


async def _admit(
    cur,
    *,
    owner_sql: str,
    params: Dict[str, Any],
    position_key: str,
    target: str,
) -> Dict[str, Any]:
    """Insert a parked steer only while its owner (``owner_sql``, locked FOR
    SHARE) takes steers; the owner's ending and its cancel stamp both lock
    the row first, so either sees the steer or the steer sees them."""
    await cur.execute(
        f"""
        WITH owner AS ({owner_sql} FOR SHARE)
        INSERT INTO hook_outbox (
            run_id, conversation_thread_id, hook_type, payload,
            ordering_key, idempotency_key, next_retry_at
        )
        SELECT owner.run_id, %(thread_id)s::uuid, 'steer', %(payload)s,
               %(ordering_key)s, %(idempotency_key)s, 'infinity'::timestamptz
        FROM owner
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING hook_outbox_id
        """,
        params,
    )
    inserted = await cur.fetchone()
    if inserted is not None:
        await cur.execute(
            f"""
            SELECT COUNT(*) AS n FROM hook_outbox o
            WHERE o.ordering_key = %s AND {_steer_sql(_LIVE_STEER_SQL)}
              AND {_steer_sql(_TARGET_SQL)} = %s
            """,
            (position_key, target),
        )
        position = (await cur.fetchone())["n"]
        return {
            "state": "accepted",
            "job_id": str(inserted["hook_outbox_id"]),
            "position": int(position),
        }
    existing = await get_steer_job(params["idempotency_key"], conn=cur.connection)
    if existing is not None:
        return {"state": "duplicate", "job": existing}
    return {"state": "not_running"}


async def _lock_steer_parent(cur, thread_id: str) -> None:
    await cur.execute(
        f"SELECT {thread_fork.ATTACHED_PARENT_SQL} AS side_parent FROM conversation_threads t"
        " WHERE conversation_thread_id = %s",
        (thread_id,),
    )
    thread = await cur.fetchone()
    if thread and thread["side_parent"]:
        await thread_fork.lock_side_chat_parent(cur, thread_id, thread["side_parent"])


async def admit_steer(
    *,
    thread_id: str,
    run_id: str,
    payload: Dict[str, Any],
    idempotency_key: str,
    origin_stamp: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Accept a steer into ``run_id``, the thread's live run, in one
    transaction.

    ``{"state": "accepted", "job_id", "position"}``, ``{"state": "duplicate",
    "job"}`` for a key already accepted, ``{"state": "owned_elsewhere"}`` when
    ``origin_stamp`` names a Home thread other than the one the run reports
    to, else ``{"state": "not_running"}`` (the run ended or was stopped).
    ``origin_stamp`` (``origin_home_thread_id``, ``origin_dispatch_gen``)
    stamps the run so its report-back goes to the steer's sender. Both the
    new generation and the one it displaces go into ``dispatch_gens``, so the
    orphan resolver finds each admitted.
    """
    ordering_key = steer_ordering_key(thread_id)
    params = {
        "thread_id": thread_id,
        "run_id": run_id,
        "payload": SafeJson(payload),
        "ordering_key": ordering_key,
        "idempotency_key": idempotency_key,
    }
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await _lock_steer_parent(cur, thread_id)
                if origin_stamp is not None:
                    existing = await get_steer_job(idempotency_key, conn=conn)
                    if existing is not None:
                        return {"state": "duplicate", "job": existing}
                    owner_home = str(origin_stamp["origin_home_thread_id"])
                    gen = str(origin_stamp["origin_dispatch_gen"])
                    await cur.execute(
                        """
                        UPDATE conversation_responses
                        SET metadata = COALESCE(metadata, '{}'::jsonb)
                            || jsonb_build_object(
                                'origin_home_thread_id', %(home)s::text,
                                'origin_dispatch_gen', %(gen)s::text,
                                'dispatch_gens',
                                (COALESCE(metadata->'dispatch_gens', '[]'::jsonb)
                                    - %(gen)s::text
                                    - COALESCE(metadata->>'origin_dispatch_gen', ''))
                                || CASE
                                    WHEN metadata->>'origin_dispatch_gen' IS NULL
                                      OR metadata->>'origin_dispatch_gen' = %(gen)s
                                    THEN '[]'::jsonb
                                    ELSE jsonb_build_array(
                                        metadata->>'origin_dispatch_gen')
                                   END
                                || jsonb_build_array(%(gen)s::text)
                            )
                        WHERE conversation_response_id = %(run_id)s::uuid
                          AND conversation_thread_id = %(thread_id)s::uuid
                          AND status = 'in_progress'
                          AND cancel_requested_at IS NULL
                          AND (metadata->>'origin_home_thread_id' IS NULL
                               OR metadata->>'origin_home_thread_id' = %(home)s)
                        RETURNING conversation_response_id
                        """,
                        {
                            "home": owner_home,
                            "gen": gen,
                            "run_id": run_id,
                            "thread_id": thread_id,
                        },
                    )
                    if await cur.fetchone() is None:
                        await cur.execute(
                            """
                            SELECT 1 FROM conversation_responses
                            WHERE conversation_response_id = %s::uuid
                              AND conversation_thread_id = %s::uuid
                              AND status = 'in_progress'
                              AND cancel_requested_at IS NULL
                            """,
                            (run_id, thread_id),
                        )
                        if await cur.fetchone() is not None:
                            return {"state": "owned_elsewhere"}
                        return {"state": "not_running"}
                return await _admit(
                    cur,
                    owner_sql="""
                        SELECT conversation_response_id AS run_id
                        FROM conversation_responses
                        WHERE conversation_response_id = %(run_id)s::uuid
                          AND conversation_thread_id = %(thread_id)s::uuid
                          AND status = 'in_progress'
                          AND cancel_requested_at IS NULL
                    """,
                    params=params,
                    position_key=ordering_key,
                    target="thread",
                )


async def admit_waiting_steer(
    *, thread_id: str, run_id: str, payload: Dict[str, Any], idempotency_key: str
) -> Dict[str, Any]:
    """Accept a steer into ``run_id``, the thread's latest run, while it waits
    for its computer: the turn that resumes it reads the steer after what it
    was sent. Same answers as :func:`admit_steer` less ``owned_elsewhere``."""
    ordering_key = steer_ordering_key(thread_id)
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await _lock_steer_parent(cur, thread_id)
                return await _admit(
                    cur,
                    owner_sql=f"""
                        SELECT r.conversation_response_id AS run_id
                        FROM conversation_responses r
                        WHERE r.conversation_response_id = %(run_id)s::uuid
                          AND r.conversation_thread_id = %(thread_id)s::uuid
                          AND {waiting_run_sql("r")}
                    """,
                    params={
                        "thread_id": thread_id,
                        "run_id": run_id,
                        "payload": SafeJson(payload),
                        "ordering_key": ordering_key,
                        "idempotency_key": idempotency_key,
                    },
                    position_key=ordering_key,
                    target="thread",
                )


async def admit_task_steer(
    *,
    thread_id: str,
    task_id: str,
    task_run_id: str,
    parent_run_id: Optional[str],
    payload: Dict[str, Any],
    idempotency_key: str,
) -> Dict[str, Any]:
    """Accept a steer into a background task's live run; same answers as
    ``admit_steer`` less ``owned_elsewhere``. The row hangs off the run that
    launched the task, as a task's report-back does."""
    ordering_key = steer_ordering_key(thread_id, task_id)
    params = {
        "thread_id": thread_id,
        "task_id": task_id,
        "task_run_id": task_run_id,
        "parent_run_id": parent_run_id,
        "payload": SafeJson(payload),
        "ordering_key": ordering_key,
        "idempotency_key": idempotency_key,
    }
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                try:
                    await _lock_steer_parent(cur, thread_id)
                except thread_fork.SideChatClosedError:
                    return {"state": "not_running"}
                return await _admit(
                    cur,
                    owner_sql="""
                        SELECT COALESCE(%(parent_run_id)s::uuid, parent_run_id)
                            AS run_id
                        FROM subagent_runs
                        WHERE task_run_id = %(task_run_id)s::uuid
                          AND thread_id = %(thread_id)s::uuid
                          AND task_id = %(task_id)s
                          AND status = 'in_progress'
                          AND cancel_requested_at IS NULL
                          AND COALESCE(%(parent_run_id)s::uuid, parent_run_id)
                              IS NOT NULL
                    """,
                    params=params,
                    position_key=ordering_key,
                    target="task",
                )


async def steer_key_taken(
    conn, request_key: str, *, except_job_id: Optional[str] = None
) -> bool:
    """Whether a send under ``request_key`` was accepted as a steer, other
    than the steer ``except_job_id`` (the one a server-posted turn carries)."""
    async with conn.cursor() as cur:
        await cur.execute(
            """
            SELECT EXISTS (
                SELECT 1 FROM hook_outbox
                WHERE idempotency_key = 'steer:' || %s
                  AND hook_type = 'steer'
                  AND (%s::uuid IS NULL OR hook_outbox_id <> %s::uuid)
            )
            """,
            (request_key, except_job_id, except_job_id),
        )
        row = await cur.fetchone()
        return bool(row and row[0])


async def claim_steer_for_turn(conn, job_id: str, run_id: str) -> bool:
    """Make a parked steer the input of ``run_id``'s turn, in START's
    transaction. False when a live agent holds it or it already ended,
    unless it already is this run's input (a retried START)."""
    async with conn.cursor() as cur:
        await cur.execute(
            f"""
            UPDATE hook_outbox o
            SET {_closed_steer_set("'turn'")}
                || jsonb_build_object('dispatched_run_id', %(run_id)s::text)
            WHERE o.hook_outbox_id = %(job_id)s::uuid
              AND {_steer_sql(_LIVE_STEER_SQL)}
              AND NOT ({_steer_sql(_STEER_HELD_SQL)}
                       AND o.payload->>'steered_run_id' <> %(run_id)s::text)
            RETURNING o.hook_outbox_id
            """,
            {"job_id": job_id, "run_id": run_id},
        )
        if await cur.fetchone() is not None:
            return True
        await cur.execute(
            """
            SELECT 1 FROM hook_outbox
            WHERE hook_outbox_id = %s::uuid AND hook_type = 'steer'
              AND payload->>'outcome' = 'turn'
              AND payload->>'dispatched_run_id' = %s::text
            """,
            (job_id, run_id),
        )
        return await cur.fetchone() is not None


# When a run's input was sent, which steers created before go ahead of: the
# steer the run was started for, else the message an edit's input replaces,
# else the run's own start. ``{r}`` is the run's conversation_responses row.
_INPUT_SENT_AT_SQL = """COALESCE(
    (SELECT min(t.created_at) FROM hook_outbox t
     WHERE t.ordering_key = {okey}
       AND t.hook_type = 'steer'
       AND t.payload->>'outcome' = 'turn'
       AND t.payload->>'dispatched_run_id' = {r}.conversation_response_id::text),
    ({r}.metadata->>'input_sent_at')::timestamptz,
    {r}.created_at
)"""

# Steer payload keys that belong to one pass through a run, not to the steer.
_STEER_PASS_KEYS = (
    "outcome", "steered_run_id", "dispatched_run_id", "returned_run_id",
    "due_at", "kept_by_stop", "exhausted",
)


async def lift_fork_steers(
    conn, thread_id: str, from_turn: int, *, edit: bool
) -> Tuple[List[Dict[str, Any]], Optional[datetime]]:
    """Take out of a fork's truncation the thread steers it must keep, in
    START's transaction, for ``land_fork_steers`` to put back under the
    fork's run once its row is in.

    Truncation deletes the rewound runs, and with them, by cascade, every row
    they own. Kept are the steers still owed to the thread whose owner is
    rewound (sent during a rewound turn, parked by its error or its stop, or
    due for a turn of their own), which the fork's turn reads after its
    input, as a Retry would. An edit also keeps the steers the edited turn
    read ahead of its input: they were sent before the message the edit
    replaces, and its turn opens with them again. A regenerate keeps those in
    the input checkpoint it starts over from. Returns the rows and, for an
    edit, when the replaced message was sent, the edit's ``input_sent_at``.
    A chat-app steer is never owed past its run's end; task steers go with
    their task's turn."""
    okey = steer_ordering_key(thread_id)
    params = {"thread_id": thread_id, "from_turn": from_turn, "okey": okey}
    async with conn.cursor(row_factory=dict_row) as cur:
        # Held against a message joining a run that waits for its computer
        # (``admit_waiting_steer``): one accepted between this read and the
        # truncation would be deleted unseen.
        await cur.execute(
            """
            SELECT 1 FROM conversation_responses
            WHERE conversation_thread_id = %(thread_id)s::uuid
              AND turn_index >= %(from_turn)s
            ORDER BY run_seq FOR UPDATE
            """,
            params,
        )
        input_sent_at = None
        if edit:
            await cur.execute(
                f"""
                SELECT min({_INPUT_SENT_AT_SQL.format(okey="%(okey)s", r="r")}) AS at
                FROM conversation_responses r
                WHERE r.conversation_thread_id = %(thread_id)s::uuid
                  AND r.turn_index = %(from_turn)s
                """,
                params,
            )
            input_sent_at = (await cur.fetchone())["at"]
        await cur.execute(
            f"""
            DELETE FROM hook_outbox o
            USING (
                SELECT array_agg(conversation_response_id) AS ids,
                       array_agg(conversation_response_id::text)
                           FILTER (WHERE turn_index = %(from_turn)s) AS edited
                FROM conversation_responses
                WHERE conversation_thread_id = %(thread_id)s::uuid
                  AND turn_index >= %(from_turn)s
            ) rewound
            WHERE o.ordering_key = %(okey)s
              AND o.hook_type = 'steer'
              AND {_steer_sql(_TARGET_SQL)} = 'thread'
              AND NOT COALESCE((o.payload->>'chat_app')::boolean, false)
              AND (
                  ({_steer_sql(_LIVE_STEER_SQL)} AND o.run_id = ANY(rewound.ids))
                  OR (o.payload->>'outcome' = 'delivered'
                      AND o.payload->>'steered_run_id' = ANY(rewound.edited)
                      AND o.created_at < %(input_sent_at)s::timestamptz)
              )
            RETURNING o.hook_outbox_id, o.conversation_thread_id, o.payload,
                      o.ordering_key, o.idempotency_key, o.created_at
            """,
            {**params, "input_sent_at": input_sent_at},
        )
        rows = [dict(r) for r in await cur.fetchall()]
    return rows, input_sent_at


async def land_fork_steers(conn, rows: List[Dict[str, Any]], run_id: str) -> None:
    """Put back the steers ``lift_fork_steers`` took out, under the fork's
    run, parked for its turn to take in. Each keeps its id, key and sending
    time, which places it against the turn's input."""
    if not rows:
        return
    async with conn.cursor() as cur:
        await cur.executemany(
            """
            INSERT INTO hook_outbox (
                hook_outbox_id, run_id, conversation_thread_id, hook_type,
                payload, ordering_key, idempotency_key, status, next_retry_at,
                created_at
            )
            VALUES (%s, %s, %s, 'steer', %s, %s, %s, 'pending',
                    'infinity'::timestamptz, %s)
            """,
            [
                (
                    row["hook_outbox_id"],
                    run_id,
                    row["conversation_thread_id"],
                    SafeJson({
                        k: v
                        for k, v in (row["payload"] or {}).items()
                        if k not in _STEER_PASS_KEYS
                    }),
                    row["ordering_key"],
                    row["idempotency_key"],
                    row["created_at"],
                )
                for row in rows
            ],
        )


async def list_takeable_jobs(
    thread_id: str,
    hook_types: List[str],
    *,
    target: str = "thread",
    task_id: Optional[str] = None,
    run_id: Optional[str] = None,
    limit: Optional[int] = 50,
) -> List[Dict[str, Any]]:
    """The rows of ``hook_types`` a live agent on the thread may take in,
    oldest first: report-backs as ``list_steerable_report_jobs`` reads them,
    and steers for ``target`` on the task's chain when ``task_id`` is given,
    else on the thread's, that no live agent holds. ``run_id`` is the taking run: it alone takes its chat-app steers,
    and ``before_run`` marks the rows created before its input was sent
    (``_INPUT_SENT_AT_SQL``), so a turn made of one missed steer reads the
    older ones first and the newer ones after. ``limit=None`` reads them all."""
    report_types = [t for t in hook_types if t != "steer"]
    rows: List[Dict[str, Any]] = []
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            if report_types:
                await cur.execute(
                    f"""
                    SELECT hook_outbox_id, hook_type, run_id, payload, created_at,
                           false AS before_run
                    FROM hook_outbox
                    WHERE ordering_key = %s
                      AND hook_type = ANY(%s::varchar[])
                      AND {alert_table().steerable_report_sql}
                    ORDER BY created_at, hook_outbox_id
                    LIMIT %s
                    """,
                    (str(thread_id), report_types, limit),
                )
                rows.extend(dict(r) for r in await cur.fetchall())
            if "steer" in hook_types:
                okey = steer_ordering_key(thread_id, task_id)
                await cur.execute(
                    f"""
                    SELECT o.hook_outbox_id, o.hook_type, o.run_id, o.payload,
                           o.created_at,
                           COALESCE(o.created_at < (
                               SELECT {_INPUT_SENT_AT_SQL.format(okey="%(okey)s", r="r")}
                               FROM conversation_responses r
                               WHERE r.conversation_response_id = %(run_id)s::uuid
                           ), false) AS before_run
                    FROM hook_outbox o
                    WHERE o.ordering_key = %(okey)s
                      AND {_steer_sql(_TAKEABLE_STEER_SQL)}
                      AND {_steer_sql(_TARGET_SQL)} = %(target)s
                    ORDER BY o.created_at, o.hook_outbox_id
                    LIMIT %(limit)s
                    """,
                    {
                        "okey": okey,
                        "run_id": run_id,
                        "limit": limit,
                        "target": target,
                    },
                )
                rows.extend(dict(r) for r in await cur.fetchall())
    return rows


def _owner_sql(owner: Tuple[str, str]) -> str:
    """The owner's row, while it may take a steer in."""
    kind, _ = owner
    if kind == "run":
        return """
            SELECT 1 FROM conversation_responses
            WHERE conversation_response_id = %(owner)s::uuid
              AND status = 'in_progress'
              AND cancel_requested_at IS NULL
        """
    if kind == "task":
        return """
            SELECT 1 FROM subagent_runs
            WHERE task_run_id = %(owner)s::uuid
              AND status = 'in_progress'
              AND cancel_requested_at IS NULL
        """
    raise ValueError(f"unknown steer owner kind {kind!r}")


async def hold_jobs(
    job_ids: List[str], *, owner: Tuple[str, str], ahead_of_input: bool = False
) -> List[str]:
    """Hold rows a live agent is taking in; returns the ids won.

    ``owner`` is ``("run", run_id)`` or ``("task", task_run_id)``, locked
    while it is in progress and, for a steer, not stopped: its ending and its
    cancel stamp both settle the rows it holds, so a hold that commits first
    is settled with them, and one that waits behind them takes nothing. A run
    taking a Chief of Staff hand-off is stamped with its report-back origin
    in the same transaction, as ``admit_steer`` stamps the run it was
    sent into, so the run that reads it is the one that reports back. A run
    taking a steer never posts its closing text as a group chat's answer,
    since it may answer the steer, so the same statement marks the call's
    stamp, for a task's steer on the run that began the task, which reads
    its result; the run's row is locked for that update, not shared, since two
    holds that share it and then update it deadlock. A report-back is held
    as ``hold_steered_report_jobs`` holds it."""
    if not job_ids:
        return []
    kind, owner_id = owner
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                home = None
                if kind == "run":
                    home = await _hand_off_home(cur, job_ids, owner_id)
                # The run's own row is updated below; a task's is only read,
                # and the row marked for it is the run that began it, whose
                # closing text reads the task's result.
                lock = "FOR NO KEY UPDATE" if kind == "run" else "FOR SHARE"
                called = (
                    "%(owner)s::uuid"
                    if kind == "run"
                    else "(SELECT parent_run_id FROM subagent_runs"
                    " WHERE task_run_id = %(owner)s::uuid)"
                )
                mixed = f""", mixed AS (
                    UPDATE conversation_responses
                    SET {MIXED_CALL_SET_SQL}
                    WHERE conversation_response_id = {called}
                      AND metadata ? '{MENTION_RUN_META}'
                      AND EXISTS (SELECT 1 FROM taken)
                )"""
                await cur.execute(
                    f"""
                    WITH owner AS ({_owner_sql(owner)} {lock}), taken AS (
                    UPDATE hook_outbox o
                    SET status = 'pending',
                        next_retry_at = 'infinity'::timestamptz,
                        lease_expires_at = NULL,
                        payload = (o.payload - 'due_at' - 'ahead_of_input')
                            || jsonb_build_object('steered_run_id', %(owner)s::text)
                            || CASE WHEN %(ahead)s THEN '{{"ahead_of_input":true}}'::jsonb
                                    ELSE '{{}}'::jsonb END
                    WHERE o.hook_outbox_id = ANY(%(ids)s::uuid[])
                      AND {_steer_sql(_TAKEABLE_STEER_SQL)}
                      AND (%(home)s::text IS NULL OR COALESCE(
                          o.payload->'origin'->>'origin_home_thread_id',
                          %(home)s::text
                      ) = %(home)s::text)
                      AND EXISTS (SELECT 1 FROM owner)
                    RETURNING o.hook_outbox_id,
                              o.payload->'origin'->>'origin_dispatch_gen' AS gen
                    ){mixed}
                    SELECT hook_outbox_id, gen FROM taken
                    """,
                    {
                        "owner": owner_id,
                        "ids": job_ids,
                        "run_id": owner_id if kind == "run" else None,
                        "ahead": ahead_of_input,
                        "home": home,
                    },
                )
                rows = await cur.fetchall()
                won = [str(r["hook_outbox_id"]) for r in rows]
                gens = [r["gen"] for r in rows if r["gen"]]
                if home and gens:
                    await _stamp_hand_off_origin(cur, owner_id, home, gens)
    rest = [j for j in job_ids if j not in won]
    if kind == "run" and rest:
        won += await hold_steered_report_jobs(rest, run_id=owner_id)
    return won


async def _hand_off_home(cur, job_ids: List[str], run_id: str) -> Optional[str]:
    """The Home thread whose hand-offs ``run_id`` takes from ``job_ids``, its
    row locked against a concurrent stamp: the one it already reports back
    to, else the sender of the oldest takeable hand-off. A run takes only one
    Home's hand-offs, since it reports back to one thread."""
    await cur.execute(
        """
        SELECT metadata->>'origin_home_thread_id' AS home
        FROM conversation_responses
        WHERE conversation_response_id = %s::uuid
          AND status = 'in_progress'
          AND cancel_requested_at IS NULL
        FOR UPDATE
        """,
        (run_id,),
    )
    row = await cur.fetchone()
    if row is None:
        return None
    if row["home"]:
        return row["home"]
    await cur.execute(
        f"""
        SELECT o.payload->'origin'->>'origin_home_thread_id' AS home
        FROM hook_outbox o
        WHERE o.hook_outbox_id = ANY(%(ids)s::uuid[])
          AND {_steer_sql(_TAKEABLE_STEER_SQL)}
          AND o.payload->'origin'->>'origin_home_thread_id' IS NOT NULL
          AND o.payload->'origin'->>'origin_dispatch_gen' IS NOT NULL
        ORDER BY o.created_at, o.hook_outbox_id
        LIMIT 1
        """,
        {"ids": job_ids, "run_id": run_id},
    )
    row = await cur.fetchone()
    return row["home"] if row else None


async def _stamp_hand_off_origin(
    cur, run_id: str, home: str, gens: List[str]
) -> None:
    """Record the generations of the hand-offs ``run_id`` took as admitted
    on it. A run that already reports to ``home`` keeps its own generation,
    which was reserved after any hand-off still parked; one that reported
    nowhere takes the newest."""
    await cur.execute(
        """
        UPDATE conversation_responses
        SET metadata = COALESCE(metadata, '{}'::jsonb)
            || jsonb_build_object(
                'origin_home_thread_id', %(home)s::text,
                'origin_dispatch_gen',
                COALESCE(metadata->>'origin_dispatch_gen', %(latest)s::text),
                'dispatch_gens',
                (COALESCE(metadata->'dispatch_gens', '[]'::jsonb) - %(gens)s::text[])
                || to_jsonb(%(gens)s::text[])
            )
        WHERE conversation_response_id = %(run_id)s::uuid
        """,
        {"home": home, "latest": gens[-1], "gens": gens, "run_id": run_id},
    )


async def release_jobs(job_ids: List[str], *, owner: Tuple[str, str]) -> List[str]:
    """Give back rows ``owner`` holds but will not deliver; they stay parked
    for the next live agent, or for the owner's ending to settle."""
    if not job_ids:
        return []
    kind, owner_id = owner
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                UPDATE hook_outbox o
                SET payload = o.payload - 'steered_run_id'
                WHERE o.hook_outbox_id = ANY(%s::uuid[])
                  AND o.status = 'pending'
                  AND o.payload->>'steered_run_id' = %s::text
                  AND {_steer_sql(_LIVE_STEER_SQL)}
                RETURNING o.hook_outbox_id
                """,
                (job_ids, owner_id),
            )
            won = [str(r[0]) for r in await cur.fetchall()]
    rest = [j for j in job_ids if j not in won]
    if kind == "run" and rest:
        won += await release_steered_report_jobs(rest, run_id=owner_id)
    return won


_CONFIRMED_OUTCOME_SQL = (
    "(CASE WHEN o.payload ? 'resumed_by' THEN 'resumed'"
    " ELSE %(outcome)s::text END)"
)


async def confirm_jobs(
    job_ids: List[str], *, owner: Tuple[str, str], outcome: str = "delivered"
) -> List[str]:
    """Close the rows ``owner`` holds once the step reading them has begun
    (the message carrying them is checkpointed); returns the ids won. A steer
    keeps ``steered_run_id``, the run that read it, unless a resume handed it
    to that run (``hand_off_task_resumes``), which closes it ``resumed``; a
    report-back closes as ``confirm_steered_report_jobs`` closes it."""
    if not job_ids:
        return []
    kind, owner_id = owner
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                WITH delivered AS (
                    UPDATE hook_outbox o
                    SET {_closed_steer_set(_CONFIRMED_OUTCOME_SQL)}
                    WHERE o.hook_outbox_id = ANY(%(ids)s::uuid[])
                      AND o.status = 'pending'
                      AND o.payload->>'steered_run_id' = %(owner)s::text
                      AND {_steer_sql(_LIVE_STEER_SQL)}
                    RETURNING o.hook_outbox_id, o.payload
                ), shares AS (
                    SELECT payload ? 'ahead_of_input' AS ahead,
                           payload->>'user_id' AS sender, payload->>'request_key' AS key
                    FROM delivered
                    WHERE payload->>'outcome' = 'delivered'
                      AND COALESCE(payload->>'target', 'thread') = 'thread'
                      AND payload->>'request_key' IS NOT NULL
                      AND strpos(payload->>'content', %(marker)s) > 0
                ), receipts AS (
                    -- Regeneration keeps the question and its input, but
                    -- replaces the response and any steers read mid-turn.
                    SELECT jsonb_agg(encode(sha256(convert_to(sender || ':' || key, 'UTF8')), 'hex'))
                               FILTER (WHERE ahead) AS input,
                           jsonb_agg(encode(sha256(convert_to(key, 'UTF8')), 'hex'))
                               FILTER (WHERE NOT ahead) AS mid
                    FROM shares
                ), saved_input AS (
                    UPDATE conversation_queries q
                    SET metadata = COALESCE(q.metadata, '{{}}'::jsonb)
                        || jsonb_build_object('input_steer_receipts',
                            COALESCE(q.metadata->'input_steer_receipts', '[]'::jsonb) || receipts.input)
                    FROM conversation_responses r, receipts
                    WHERE receipts.input IS NOT NULL AND r.conversation_response_id = %(owner)s::uuid
                      AND q.conversation_thread_id = r.conversation_thread_id
                      AND q.turn_index = r.turn_index
                ), saved_mid AS (
                    UPDATE conversation_responses r
                    SET metadata = COALESCE(r.metadata, '{{}}'::jsonb)
                        || jsonb_build_object('steer_receipts',
                            COALESCE(r.metadata->'steer_receipts', '[]'::jsonb) || receipts.mid)
                    FROM receipts
                    WHERE receipts.mid IS NOT NULL AND r.conversation_response_id = %(owner)s::uuid
                )
                SELECT hook_outbox_id FROM delivered
                """,
                {"ids": job_ids, "owner": owner_id, "outcome": outcome, "marker": SIDE_CHAT_MARKER},
            )
            won = [str(r["hook_outbox_id"]) for r in await cur.fetchall()]
    rest = [j for j in job_ids if j not in won]
    if kind == "run" and rest:
        won += await confirm_steered_report_jobs(rest, run_id=owner_id)
    return won


async def pending_steer_senders(
    thread_id: str, run_id: Optional[str] = None
) -> list[str]:
    """Who sent the thread steers waiting that ``run_id`` would take in, by
    their first steer: what wakes a turn waiting on its background tasks, and
    what the trigger that wakes it names."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                SELECT COALESCE(o.payload->>'sender', 'user') AS sender
                FROM hook_outbox o
                WHERE o.ordering_key = %(okey)s
                  AND {_steer_sql(_TAKEABLE_STEER_SQL)}
                  AND {_steer_sql(_TARGET_SQL)} = 'thread'
                GROUP BY 1
                ORDER BY MIN(o.created_at), MIN(o.hook_outbox_id::text)
                """,
                {"okey": steer_ordering_key(thread_id), "run_id": run_id},
            )
            return [str(row[0]) for row in await cur.fetchall()]


# Past every id at a time: a read mark with no id is that whole instant.
_LAST_UUID = "ffffffff-ffff-ffff-ffff-ffffffffffff"


def _steer_waits_sql(owner: Tuple[str, str], target: str, *, also: str = "TRUE") -> str:
    """A steer for ``target`` waits under ``%(okey)s`` that the owner would
    take (``_TAKEABLE_STEER_SQL`` and ``also``) while it may still hold one
    (``hold_jobs``): nothing declines one it may take, and one it may not
    would end every wait until it stops. With ``%(now_only)s``, only one
    marked Send now counts."""
    return f"""(EXISTS ({_owner_sql(owner)}) AND EXISTS (
        SELECT 1 FROM hook_outbox o
        WHERE o.ordering_key = %(okey)s
          AND {_steer_sql(_TAKEABLE_STEER_SQL)}
          AND {_steer_sql(_TARGET_SQL)} = '{target}'
          AND {also}
          AND (NOT %(now_only)s OR {_steer_sql(_SEND_NOW_SQL)})))"""


async def run_inbox_arrived(
    thread_id: str,
    run_id: str,
    *,
    steers: bool,
    reports_since: Optional[datetime],
    reports_since_id: Optional[str] = None,
    resumes: bool = False,
    now_only: bool = False,
) -> bool:
    """Whether ``run_id``'s next model call has something new to take in:
    a steer it would take (``_steer_waits_sql``), with ``resumes`` a task
    steer it would resume (``list_resumable_task_steers``), or a report past
    ``reports_since``, the run's last read of its reports (None: none count),
    in the listing's order (after ``reports_since_id`` at that time, if given),
    since one that read left (one its executor keeps, one owed elsewhere)
    would otherwise end every wait after it. Reports read as
    ``list_steerable_report_jobs`` reads them."""
    alerts = alert_table()
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                SELECT (%(steers)s AND {_steer_waits_sql(("run", run_id), "thread")})
                  OR (%(resumes)s AND {_steer_waits_sql(
                      ("run", run_id), "task", also=_RESUMABLE_BY_RUN_SQL)})
                  OR (%(since)s::timestamptz IS NOT NULL AND EXISTS (
                    SELECT 1 FROM hook_outbox
                    WHERE ((ordering_key = %(thread_id)s
                            AND hook_type IN {_THREAD_REPORT_TYPES_SQL})
                           OR (ordering_key = ANY(%(alert_keys)s)
                               AND hook_type IN {alerts.running_types_sql}))
                      AND {alerts.steerable_report_sql}
                      AND (created_at, hook_outbox_id)
                          > (%(since)s::timestamptz, COALESCE(%(since_id)s::uuid, '{_LAST_UUID}'::uuid))))
                """,
                {
                    "okey": steer_ordering_key(thread_id),
                    "run_id": run_id,
                    "owner": run_id,
                    "thread_id": str(thread_id),
                    "alert_keys": alerts.ordering_keys(thread_id, running=True),
                    "steers": steers,
                    "resumes": resumes,
                    "since": reports_since,
                    "since_id": reports_since_id,
                    "now_only": now_only,
                },
            )
            row = await cur.fetchone()
            return bool(row and row[0])


async def task_steer_arrived(
    thread_id: str, task_id: str, task_run_id: str, *, now_only: bool = False
) -> bool:
    """Whether a steer the task's run would take (``take_task``) waits
    (``_steer_waits_sql``)."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                SELECT {_steer_waits_sql(("task", task_run_id), "task")}
                """,
                {
                    "okey": steer_ordering_key(thread_id, task_id),
                    "run_id": None,
                    "owner": task_run_id,
                    "now_only": now_only,
                },
            )
            row = await cur.fetchone()
            return bool(row and row[0])


async def send_steer_now(
    *, ordering_key: str, idempotency_key: str, user_id: str
) -> bool:
    """Mark the user's steer Send now, while it still waits to be read;
    whether one was. A command the agent waits on is then moved to the
    background however busy it is (``run_inbox_arrived``). One queued for the
    next turn becomes a steer of this one, unless it carries files, which only
    a turn of its own can take."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                UPDATE hook_outbox o
                SET payload = (o.payload - 'own_turn') || '{{"send_now": true}}'::jsonb
                WHERE o.ordering_key = %s
                  AND o.idempotency_key = %s
                  AND o.payload->>'user_id' = %s
                  AND {_steer_sql(_LIVE_STEER_SQL)}
                  AND NOT COALESCE((o.payload->>'needs_own_turn')::boolean, false)
                RETURNING o.hook_outbox_id
                """,
                (ordering_key, idempotency_key, user_id),
            )
            return await cur.fetchone() is not None


async def take_back_steer(
    thread_id: str, *, idempotency_key: str, user_id: str
) -> Optional[Dict[str, Any]]:
    """End the user's message while no turn has it, and give it back as they
    wrote it (``_returned_entry``); None when one does, or it already ended.
    One its executor is posting ends too: START then refuses that turn
    (``claim_steer_for_turn``)."""
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                rows = await _end_thread_steers(
                    cur,
                    {
                        "okey": steer_ordering_key(thread_id),
                        "run_id": None,
                        "key": idempotency_key,
                        "user_id": user_id,
                    },
                    "o.idempotency_key = %(key)s"
                    " AND o.payload->>'user_id' = %(user_id)s"
                    f" AND {_IS_USER_SQL}"
                    " AND NOT (o.payload ? 'dispatched_run_id')"
                    f" AND NOT {_steer_sql(_STEER_HELD_SQL)}",
                    "returned",
                )
                await _give_back_comments(conn, rows, thread_id)
    return _returned_entry(rows[0]) if rows else None


async def has_live_hand_off(analyst_thread_id: str, home_thread_id: str) -> bool:
    """Whether a hand-off from ``home_thread_id`` into the analyst's thread is
    still owed: the run that reads it reports back, so a report owed for an
    earlier run waits until it settles."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                SELECT EXISTS (
                    SELECT 1 FROM hook_outbox o
                    WHERE o.ordering_key = %s
                      AND {_steer_sql(_LIVE_STEER_SQL)}
                      AND {_steer_sql(_TARGET_SQL)} = 'thread'
                      AND o.payload->'origin'->>'origin_home_thread_id' = %s
                )
                """,
                (steer_ordering_key(analyst_thread_id), home_thread_id),
            )
            row = await cur.fetchone()
            return bool(row and row[0])


async def finish_claimed_steer(
    job_id: str, *, attempts: int, outcome: str, patch: Optional[Dict[str, Any]] = None
) -> bool:
    """Close a steer its executor holds, fenced to the executor's lease: a
    live agent that took the row since leaves this a no-op."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                UPDATE hook_outbox o
                SET {_closed_steer_set()} || %(patch)s::jsonb
                WHERE o.hook_outbox_id = %(job_id)s::uuid
                  AND o.status = 'claimed' AND o.attempts = %(attempts)s
                  AND {_steer_sql(_LIVE_STEER_SQL)}
                """,
                {
                    "job_id": job_id,
                    "attempts": attempts,
                    "outcome": outcome,
                    "patch": SafeJson(patch or {}),
                },
            )
            return cur.rowcount > 0


# A hand-off: an agent's steer to the thread.
_HAND_OFF_STEER_SQL = (
    "(o.hook_type = 'steer' AND " + _steer_sql(_TARGET_SQL) + " = 'thread'"
    " AND NOT " + _IS_USER_SQL + ")"
)
# A user's steer that a stop answered without (``keep_unanswered_steers``).
_KEPT_BY_STOP_SQL = (
    "COALESCE(o.payload->>'kept_by_stop' = %(run_id)s::text, false)"
)

# The steers a run's ending settles. In a shared workspace's thread, one a
# member keeps for their next move is theirs to settle, not another member's
# run's: only the run it was sent into or a run of that member's moves it, so
# another member's turn ending never makes it due as a turn in their name.
_SETTLED_BY_RUN_SQL = (
    "(NOT (o.payload ? 'member')"
    " OR o.run_id = %(run_id)s::uuid"
    " OR o.payload->>'member' = (SELECT sr.user_id FROM conversation_responses sr"
    " WHERE sr.conversation_response_id = %(run_id)s::uuid))"
)


async def settle_run_steers(
    conn,
    *,
    thread_id: str,
    run_id: str,
    final_status: str,
    stopper: Optional[Stopper],
    resumes: bool = False,
    keeps_users: bool = False,
) -> None:
    """Settle the thread's live steers in the finalize transaction of its run.

    A run that ran out (completed, or cancelled by anything but the user)
    leaves them due, to become the next turn; a chat-app steer goes back to
    the gateway, which resubmits it. An error keeps the user's for whatever
    the user does next, since a turn started for them would fail the same way
    and make the error's Retry stale, and drops the agents' (their senders
    hear of the error from its report-back). A stop by an agent settles as an
    error does, and so does a suspension's or another member's: no one is
    there to take the user's back, and a turn started for them would resume
    the work the agent stopped. A user stop returns the
    user's and drops the rest, as the cancel stamp did. An interrupt keeps
    them for the resume, but a chat-app steer goes back to the gateway: only
    the run it was sent into takes it, and the resume is another run. A run
    that waits for its computer (``resumes``) keeps them the same way, and one
    whose wait ended with no turn (``keeps_users``) the user's, for the user's
    next move. Task steers are their task's to settle."""
    params = {"okey": steer_ordering_key(thread_id), "run_id": run_id}

    def own(where: str) -> str:
        return f"{_SETTLED_BY_RUN_SQL} AND ({where})"

    async with conn.cursor(row_factory=dict_row) as cur:
        if final_status == "interrupted" or (resumes and stopper is None):
            await _end_thread_steers(cur, params, own(_IS_PLATFORM_SQL), "returned")
            await _repark_thread_steers(cur, params, own("true"), due=False)
            if resumes:
                await _mark_waited(cur, params, own("true"))
        elif final_status == "error" or (stopper is not None and not gives_back(stopper)):
            await _end_thread_steers(cur, params, own(_IS_PLATFORM_SQL), "returned")
            await _end_thread_steers(cur, params, own(f"NOT {_IS_USER_SQL}"), "dropped")
            await _repark_thread_steers(
                cur, params, own(_IS_USER_SQL), due=False, claimed_too=True
            )
        elif stopper is not None:
            returned = await _end_thread_steers(
                cur,
                params,
                own(f"{_IS_USER_SQL} AND NOT ({_KEPT_BY_STOP_SQL})"),
                "returned",
            )
            await _give_back_comments(conn, returned, thread_id)
            await _end_thread_steers(
                cur, params, own(f"NOT ({_KEPT_BY_STOP_SQL})"), "dropped"
            )
            await _repark_thread_steers(cur, params, own(_KEPT_BY_STOP_SQL), due=False)
        else:
            await _end_thread_steers(cur, params, own(_IS_PLATFORM_SQL), "returned")
            due = "true"
            if keeps_users:
                await _repark_thread_steers(cur, params, own(_IS_USER_SQL), due=False)
                due = f"NOT {_IS_USER_SQL}"
            await _repark_thread_steers(cur, params, own(due), due=True)


async def stop_hand_off_steers(thread_id: str, run_id: str) -> List[str]:
    """At an agent's stop of ``run_id`` after it ended: drop the agents'
    steers sent into it that no turn has read, and name the live runs that
    took the others in (as their own turn or mid-turn), for the stop to end.
    The hand-off the stop meant outlived the run it was sent to."""
    params = {"okey": steer_ordering_key(thread_id), "run_id": run_id}
    async with pool.get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    f"""
                    SELECT DISTINCT r.conversation_response_id::text AS run_id
                    FROM hook_outbox o
                    JOIN conversation_responses r
                      ON r.conversation_response_id::text = COALESCE(
                             o.payload->>'dispatched_run_id',
                             o.payload->>'steered_run_id')
                    WHERE o.ordering_key = %(okey)s
                      AND o.hook_type = 'steer'
                      AND o.run_id = %(run_id)s::uuid
                      AND NOT {_IS_USER_SQL}
                      AND r.status = 'in_progress'
                      AND r.conversation_response_id <> %(run_id)s::uuid
                    """,
                    params,
                )
                taken = [row["run_id"] for row in await cur.fetchall()]
                await _end_thread_steers(
                    cur,
                    params,
                    f"o.run_id = %(run_id)s::uuid AND NOT {_IS_USER_SQL}",
                    "dropped",
                )
    return taken


def _returned_entry(row: Dict[str, Any]) -> Dict[str, Any]:
    """A user's steer as the user reads it, with the cards sent beside it. One
    carrying file comments is the note they typed and the comments' chips,
    never the block the agent reads."""
    payload = row.get("payload") or {}
    shown = payload.get("artifact_comments")
    entry = {
        "content": (shown.get("note") or "") if shown else payload.get("content") or "",
        "request_key": payload.get("request_key"),
        "timestamp": payload.get("timestamp"),
    }
    if shown:
        entry["artifact_comments"] = shown
    if cards := payload.get("widget_contexts"):
        entry["widget_contexts"] = cards
    if (own_turn := payload.get("own_turn")) is not None:
        entry["next_turn"] = True
        if payload.get("needs_own_turn"):
            entry["needs_own_turn"] = True
        if payload.get("exhausted"):
            entry["refused"] = True
        # Named only: the bytes stay with the message.
        if files := [
            {"name": ctx.get("description") or "", "type": ctx["type"]}
            for ctx in own_turn.get("additional_context") or []
            if ctx.get("type") in ("image", "pdf", "file")
        ]:
            entry["files"] = files
    return entry


async def _give_back_comments(
    conn, returned: List[Dict[str, Any]], thread_id: str
) -> None:
    """The file comments of steers that end unread, with the steers' ending:
    marked ``sent``, they would never go out again. They are the rows of the
    thread's workspace owner, who is the sender everywhere but in a shared
    workspace, where they are its holder's."""
    from src.server.database.artifacts.delivery import release_unread

    carrying = [
        r["payload"]
        for r in returned
        if (r.get("payload") or {}).get("artifact_comments")
        and r["payload"].get("request_key")
    ]
    if carrying:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT w.user_id FROM conversation_threads t
                  JOIN workspaces w ON w.workspace_id = t.workspace_id
                 WHERE t.conversation_thread_id = %s
                """,
                (thread_id,),
            )
            row = await cur.fetchone()
        await release_unread(
            conn,
            user_id=row["user_id"] if row else carrying[0].get("user_id"),
            request_keys=[p["request_key"] for p in carrying],
        )


async def cancel_run_steers(
    conn, *, thread_id: str, run_id: str, by_user: bool = True
) -> List[Dict[str, Any]]:
    """At a stop, in the cancel stamp's transaction: the agents' steers are
    dropped, and at a user stop the user's go back. Returns the user's own
    (not chat-app) steers, oldest first, as ``[{content, request_key,
    timestamp}]``; a chat-app steer reaches its gateway at the run's end
    instead. A stop by an agent leaves the user's for the run's ending to
    settle, as nobody is there to take them back, and what another member of a
    shared workspace keeps stays theirs, as at the run's ending. The rows the
    run holds wait for its ending (``count_held_user_steers``)."""
    params = {"okey": steer_ordering_key(thread_id), "run_id": run_id}
    free = f"{_NOT_HELD_BY_RUN_SQL} AND {_SETTLED_BY_RUN_SQL}"
    async with conn.cursor(row_factory=dict_row) as cur:
        if not by_user:
            await _end_thread_steers(
                cur, params, f"{free} AND NOT {_IS_USER_SQL}", "dropped"
            )
            return []
        returned = await _end_thread_steers(
            cur, params, f"{free} AND {_IS_USER_SQL}", "returned"
        )
        await _give_back_comments(conn, returned, thread_id)
        await _end_thread_steers(cur, params, free, "dropped")
    returned.sort(key=lambda r: r["created_at"])
    return [
        _returned_entry(r)
        for r in returned
        if not (r.get("payload") or {}).get("chat_app")
    ]


async def keep_unanswered_steers(thread_id: str, run_id: str) -> None:
    """At a user stop that answered before ``run_id`` settled: the user's
    steers the run still holds are kept on the thread for the user's next
    move (``pending_steers``), since a return would reach no one. A row the
    run's ending settled first is in ``list_returned_steers`` instead; the
    row lock orders the two."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                UPDATE hook_outbox o
                SET payload = o.payload
                    || jsonb_build_object('kept_by_stop', %(run_id)s::text)
                WHERE o.ordering_key = %(okey)s
                  AND {_steer_sql(_LIVE_STEER_SQL)}
                  AND o.payload->>'steered_run_id' = %(run_id)s::text
                  AND {_IS_USER_SQL} AND NOT ({_IS_PLATFORM_SQL})
                """,
                {"okey": steer_ordering_key(thread_id), "run_id": run_id},
            )


async def drop_former_member_steers(
    workspace_id: str, user_id: Optional[str], *, revision: int | None = None,
) -> int:
    """Drop the messages still queued in a shared workspace's threads by
    ``user_id``, or with None by anyone not listed on it now; how many.

    Only a turn of its own member takes a shared steer in, and someone who
    lost the workspace sends no more turns there, so theirs would sit in
    every member's queued list for good. One a run of theirs still holds
    goes too: that run is being stopped, and its ending would only park it
    again. The file comments they carried go back to unsent."""
    who = former_member_sql(
        "o.payload->>'member'", "%(ws)s::uuid", "%(user)s" if user_id is not None else None,
        "%(revision)s" if revision is not None else None,
    )
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                UPDATE hook_outbox o
                SET {_closed_steer_set()}
                FROM conversation_threads t
                WHERE t.conversation_thread_id = o.conversation_thread_id
                  AND t.workspace_id = %(ws)s::uuid
                  AND {_steer_sql(_LIVE_STEER_SQL)}
                  AND o.payload ? 'member' AND {who}
                RETURNING o.payload, o.conversation_thread_id
                """,
                {"ws": workspace_id, "user": user_id, "revision": revision, "outcome": "dropped"},
            )
            dropped = [dict(r) for r in await cur.fetchall()]
        by_thread: Dict[str, List[Dict[str, Any]]] = {}
        for row in dropped:
            by_thread.setdefault(str(row["conversation_thread_id"]), []).append(row)
        for thread_id, rows in by_thread.items():
            await _give_back_comments(conn, rows, thread_id)
    return len(dropped)


async def count_held_user_steers(conn, *, ordering_key: str, owner_id: str) -> int:
    """The user's own (not chat-app) steers on ``ordering_key`` that the run
    or task run ``owner_id`` still holds: what its stop leaves for its
    ending to confirm or give back."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT COUNT(*) AS n FROM hook_outbox o
            WHERE o.ordering_key = %(okey)s
              AND {_steer_sql(_LIVE_STEER_SQL)}
              AND o.payload->>'steered_run_id' = %(owner)s::text
              AND {_IS_USER_SQL} AND NOT ({_IS_PLATFORM_SQL})
            """,
            {"okey": ordering_key, "owner": owner_id},
        )
        row = await cur.fetchone()
        return int(row["n"]) if row else 0


async def list_held_jobs(
    thread_id: str, *, owner: Tuple[str, str], task_id: Optional[str] = None
) -> List[str]:
    """Ids of the rows ``owner`` still holds on the thread: steers, and for a
    run the report-backs and alerts it took in as steers. Its ending reads
    them against its checkpoint (``report_back.steer.confirm_checkpointed_holds``)."""
    kind, owner_id = owner
    if kind == "task":
        where = f"o.ordering_key = %(okey)s AND {_steer_sql(_LIVE_STEER_SQL)}"
        okey = steer_ordering_key(thread_id, task_id) if task_id else None
        if okey is None:
            return []
    else:
        where = (
            f"((o.ordering_key = %(okey)s AND {_steer_sql(_LIVE_STEER_SQL)})"
            f" OR (o.ordering_key = %(thread)s AND o.{alert_table().report_types_sql})"
            " OR (o.ordering_key = ANY(%(alerts)s)"
            f" AND o.hook_type IN {alert_table().types_sql}))"
        )
        okey = steer_ordering_key(thread_id)
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                SELECT o.hook_outbox_id FROM hook_outbox o
                WHERE {where}
                  AND o.status = 'pending'
                  AND o.payload->>'steered_run_id' = %(owner)s::text
                ORDER BY o.created_at, o.hook_outbox_id
                """,
                {
                    "okey": okey,
                    "thread": str(thread_id),
                    "alerts": alert_ordering_keys(thread_id),
                    "owner": owner_id,
                },
            )
            return [str(r[0]) for r in await cur.fetchall()]


async def _list_run_steers(run_id: str, where: str) -> List[Dict[str, Any]]:
    """Steer rows on ``run_id``'s thread matching ``where``, oldest first."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT o.payload, o.created_at FROM hook_outbox o
                WHERE o.conversation_thread_id = (
                        SELECT conversation_thread_id FROM conversation_responses
                        WHERE conversation_response_id = %(run_id)s::uuid
                    )
                  AND o.ordering_key LIKE '%%:steer'
                  AND o.hook_type = 'steer'
                  AND {_steer_sql(_TARGET_SQL)} = 'thread'
                  AND {where}
                ORDER BY o.created_at, o.hook_outbox_id
                """,
                {"run_id": run_id},
            )
            return [dict(r) for r in await cur.fetchall()]


async def list_returned_steers(run_id: str) -> List[Dict[str, Any]]:
    """The user's own steers ``run_id``'s stop or ending gave back:
    ``[{content, request_key, timestamp}]``, for a ``/cancel`` asked again."""
    rows = await _list_run_steers(
        run_id,
        "o.payload->>'outcome' = 'returned'"
        " AND o.payload->>'returned_run_id' = %(run_id)s::text"
        f" AND NOT ({_IS_PLATFORM_SQL})",
    )
    return [_returned_entry(r) for r in rows]


async def list_returned_platform_steers(run_id: str) -> List[Dict[str, Any]]:
    """The chat-app steers ``run_id`` gave back, oldest first:
    ``[{content, user_id}]``."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT o.payload FROM hook_outbox o
                WHERE o.conversation_thread_id = (
                        SELECT conversation_thread_id FROM conversation_responses
                        WHERE conversation_response_id = %(run_id)s::uuid
                    )
                  AND o.ordering_key LIKE '%%:steer'
                  AND o.hook_type = 'steer'
                  AND {_steer_sql(_TARGET_SQL)} = 'thread'
                  AND o.payload->>'outcome' = 'returned'
                  AND o.payload->>'returned_run_id' = %(run_id)s::text
                  AND {_IS_PLATFORM_SQL}
                ORDER BY o.created_at, o.hook_outbox_id
                """,
                {"run_id": run_id},
            )
            rows = await cur.fetchall()
    return [
        {
            "content": (r["payload"] or {}).get("content") or "",
            "user_id": (r["payload"] or {}).get("user_id"),
        }
        for r in rows
    ]


async def list_delivered_steers(run_id: str) -> List[Dict[str, Any]]:
    """The thread steers ``run_id`` read, oldest first:
    ``[{content, request_key, timestamp}]``."""
    rows = await _list_run_steers(
        run_id,
        "o.payload->>'outcome' = 'delivered'"
        " AND o.payload->>'steered_run_id' = %(run_id)s::text",
    )
    return [_returned_entry(r) for r in rows]


async def list_pending_steers(
    thread_id: str, *, with_sender: bool = False
) -> List[Dict[str, Any]]:
    """The user's own steers waiting on the thread for a turn to read them
    (after an error or an agent's stop, until the user's next move):
    ``[{content, request_key, timestamp}]``, oldest first. ``with_sender``
    adds the ``user_id`` that sent each, which a shared workspace's thread,
    where several people queue, names to its readers."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT o.payload, o.created_at FROM hook_outbox o
                WHERE o.ordering_key = %(okey)s
                  AND {_steer_sql(_LIVE_STEER_SQL)}
                  AND NOT {_steer_sql(_STEER_HELD_SQL)}
                  AND NOT (o.payload ? 'dispatched_run_id')
                  AND {_steer_sql(_TARGET_SQL)} = 'thread'
                  AND {_IS_USER_SQL} AND NOT ({_IS_PLATFORM_SQL})
                ORDER BY o.created_at, o.hook_outbox_id
                """,
                {"okey": steer_ordering_key(thread_id)},
            )
            rows = [dict(r) for r in await cur.fetchall()]
    if not with_sender:
        return [_returned_entry(r) for r in rows]
    return [
        {**_returned_entry(r), "user_id": (r.get("payload") or {}).get("user_id")}
        for r in rows
    ]


async def longest_waited(
    thread_id: str, *, rewound_turn: Optional[int] = None, own_job_id: Optional[str] = None
) -> timedelta:
    """How long the oldest message that waited for the thread's computer has
    waited by now, of those its next turn reads: beside its own input, or as
    it (``own_job_id``). Zero for none. Replacing ``rewound_turn`` brings back
    what that turn read ahead of its input (:func:`lift_fork_steers`), as old
    as it then was."""
    async with pool.get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            f"""
            SELECT MAX(EXTRACT(EPOCH FROM COALESCE(o.completed_at, NOW()))
                       - (o.payload->>'timestamp')::float8)
            FROM hook_outbox o
            WHERE o.ordering_key = %(okey)s AND o.hook_type = 'steer'
              AND {_steer_sql(_TARGET_SQL)} = 'thread'
              AND o.payload ? '{WAITED_STEER_KEY}'
              AND (o.hook_outbox_id = %(own)s::uuid
                   OR (NOT (o.payload ? 'own_turn' OR o.payload ? 'dispatched_run_id')
                       AND ({_steer_sql(_LIVE_STEER_SQL)}
                            OR (o.payload->>'outcome' = 'delivered' AND EXISTS (
                                SELECT 1 FROM conversation_responses r
                                WHERE r.conversation_thread_id = %(thread_id)s::uuid
                                  AND r.turn_index = %(rewound)s
                                  AND r.conversation_response_id::text
                                      = o.payload->>'steered_run_id')
                                AND o.created_at < (
                                    SELECT min({_INPUT_SENT_AT_SQL.format(okey="%(okey)s", r="r")})
                                    FROM conversation_responses r
                                    WHERE r.conversation_thread_id = %(thread_id)s::uuid
                                      AND r.turn_index = %(rewound)s)))))
            """,
            {
                "okey": steer_ordering_key(thread_id),
                "thread_id": thread_id,
                "rewound": rewound_turn,
                "own": own_job_id,
            },
        )
        return timedelta(seconds=max(float((await cur.fetchone())[0] or 0), 0))


async def list_taken_hand_offs(thread_id: str, run_ids: List[str]) -> List[str]:
    """Ids of the hand-offs on the thread that one of ``run_ids`` took in
    (``_STEER_TAKER_SQL``), oldest first."""
    if not run_ids:
        return []
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                SELECT o.hook_outbox_id FROM hook_outbox o
                WHERE o.ordering_key = %(okey)s
                  AND {_HAND_OFF_STEER_SQL}
                  AND {_steer_sql(_STEER_TAKER_SQL)} = ANY(%(runs)s::text[])
                ORDER BY o.created_at, o.hook_outbox_id
                """,
                {"okey": steer_ordering_key(thread_id), "runs": list(run_ids)},
            )
            return [str(r[0]) for r in await cur.fetchall()]
