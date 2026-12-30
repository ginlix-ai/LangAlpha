"""Statements and SQL fragments on ``hook_outbox`` that more than one of the
outbox's modules use (``outbox``, ``steers``, ``task_steers``,
``report_holds``, ``notification_parking``, ``outbox_alerts``,
``handoff_liveness``), each of which imports them from here.
"""

from typing import Any, Dict, List, Sequence

from src.server.contracts.status import WAITED_STEER_KEY
from src.server.database import pool
from src.server.database.agent_messages import AGENT_MESSAGE_HOOK, AUTOMATION_STOPPED_HOOK
from src.server.database.runs.alerts import REPORT_HOOK_TYPES
from src.server.database.runs.alerts import sql_list as _sql_list


# A pending job of these types keeps ``next_retry_at='infinity'`` for its whole
# life, so a build without its executor never sees it: across a blue/green flip
# the old color's drainer claims any pending row whose ``next_retry_at`` is due,
# and a build from before ``outbox.hand_back_unknown_type`` nacks an unknown
# hook type toward dead. When one is due lives in its payload instead
# (``due_at``), which only this build's claim reads (``outbox._PAYLOAD_DUE_SQL``);
# every write that parks one again drops it, so ``'infinity'`` without
# ``due_at`` is parked. These types were added while such builds could still
# run. A type added once none can needs no place here, since a build without
# its executor hands it back uncounted while a live drainer has it. That
# covers a deploy's overlap, not a rollback: with no live drainer to run it,
# the older build nacks the job dead, where a job of these types waits out a
# rollback untouched for a roll forward to deliver.
PAYLOAD_DUE_TYPES = ("steer", AGENT_MESSAGE_HOOK, AUTOMATION_STOPPED_HOOK)
_PAYLOAD_DUE_TYPES_SQL = _sql_list(PAYLOAD_DUE_TYPES)


def _steer_due_at_sql(payload: str, at: str) -> str:
    """``payload`` (a jsonb expression) due at ``at``."""
    return f"(({payload}) - 'due_at') || jsonb_build_object('due_at', {at})"


def due_retry_sql(at: str, a: str = "") -> str:
    """The ``next_retry_at`` that makes a pending job due at ``at``:
    ``'infinity'`` for a type due by its payload (``due_payload_sql``).
    ``a`` is the hook_outbox alias, if any."""
    c = f"{a}." if a else ""
    return (
        f"CASE WHEN {c}hook_type IN {_PAYLOAD_DUE_TYPES_SQL}"
        f" THEN 'infinity'::timestamptz ELSE {at} END"
    )


def due_payload_sql(payload: str, at: str, a: str = "") -> str:
    """``payload`` (a jsonb expression) of a job made due at ``at``: with
    ``due_at`` for a type due by its payload, as it is otherwise."""
    c = f"{a}." if a else ""
    return (
        f"CASE WHEN {c}hook_type IN {_PAYLOAD_DUE_TYPES_SQL}"
        f" THEN {_steer_due_at_sql(payload, at)} ELSE {payload} END"
    )


def parked_sql(a: str) -> str:
    """The job ``a`` waits on something other than the clock: ``'infinity'``
    and not due by its payload."""
    return (
        f"({a}.next_retry_at IS NOT DISTINCT FROM 'infinity'::timestamptz"
        f" AND NOT ({a}.payload ? 'due_at'))"
    )


# The report-backs on a thread's own chain. The report types a live turn may
# take in, the alerts among them, and which of them it may take now, are the
# alert table's (``report_types_sql``, ``steerable_report_sql``).
_THREAD_REPORT_TYPES_SQL = _sql_list(REPORT_HOOK_TYPES)


# A steer still owed to someone.
_LIVE_STEER_SQL = (
    "({a}.hook_type = 'steer' AND {a}.status IN ('pending', 'claimed')"
    " AND NOT ({a}.payload ? 'outcome'))"
)

# Held by a run or task run that is still going: already in that agent's
# messages, waiting for the step that reads it.
_STEER_HELD_SQL = """({a}.payload ? 'steered_run_id' AND (
    EXISTS (
        SELECT 1 FROM conversation_responses hr
        WHERE hr.conversation_response_id = ({a}.payload->>'steered_run_id')::uuid
          AND hr.status = 'in_progress'
    )
    OR EXISTS (
        SELECT 1 FROM subagent_runs hs
        WHERE hs.task_run_id = ({a}.payload->>'steered_run_id')::uuid
          AND hs.status = 'in_progress'
    )
))"""


# What a live agent may take in: live, held by no live agent, not yet the input
# of a turn of its own. A claimed row is taken from its executor (whose fenced
# writes then miss). A chat-app steer belongs to the gateway, which resubmits
# what its run missed, so only the run it was sent into takes it.
# A hand-off from one Home thread is never taken by a run that reports back
# to another: that run's report would go to the wrong Home. Nor is a hand-off
# naming a model taken by a run on another, which keeps the model it started
# on; left untaken, it starts a turn of its own on its model. Nor is a message
# its sender queued for the next turn (``own_turn``) taken by any run.
_TAKEABLE_STEER_SQL = (
    "(" + _LIVE_STEER_SQL + " AND NOT " + _STEER_HELD_SQL
    + " AND NOT ({a}.payload ? 'dispatched_run_id')"
    " AND NOT ({a}.payload ? 'own_turn')"
    " AND (NOT COALESCE(({a}.payload->>'chat_app')::boolean, false)"
    " OR {a}.run_id = %(run_id)s::uuid)"
    " AND NOT EXISTS (SELECT 1 FROM conversation_responses fr"
    " WHERE fr.conversation_response_id = %(run_id)s::uuid"
    " AND fr.metadata->>'origin_home_thread_id'"
    " <> {a}.payload->'origin'->>'origin_home_thread_id')"
    # A shared workspace's steer names its member: only a turn of theirs
    # takes it in. It stays queued under their name until one does.
    " AND (NOT ({a}.payload ? 'member') OR EXISTS ("
    "SELECT 1 FROM conversation_responses mr"
    " WHERE mr.conversation_response_id = %(run_id)s::uuid"
    " AND mr.user_id = {a}.payload->>'member'))"
    " AND NOT (({a}.payload ? 'llm_model') AND EXISTS ("
    "SELECT 1 FROM conversation_responses lr"
    " WHERE lr.conversation_response_id = %(run_id)s::uuid"
    " AND lr.metadata->>'llm_model' IS DISTINCT FROM {a}.payload->>'llm_model')))"
)


def _steer_sql(template: str, alias: str = "o") -> str:
    return template.replace("{a}", alias)


# A row's target. A task's steers move onto the thread's chain when the task
# run ends (to resume it), so the chain alone does not tell them apart.
_TARGET_SQL = "COALESCE({a}.payload->>'target', 'thread')"


def _closed_steer_set(outcome_sql: str = "%(outcome)s::text") -> str:
    """The SET list that closes a steer with an outcome; the hold goes with
    it unless the outcome is a delivery, which names the run that read it."""
    return f"""
        status = 'done', completed_at = NOW(), next_retry_at = NULL,
        lease_expires_at = NULL,
        payload = CASE WHEN {outcome_sql} = 'delivered' THEN o.payload
                       ELSE o.payload - 'steered_run_id' END
            || jsonb_build_object('outcome', {outcome_sql})
    """


# A task steer waiting on the thread that ``%(run_id)s`` has not already
# failed to resume its task with: that run gets no second try at it.
_RESUMABLE_BY_RUN_SQL = "COALESCE(o.payload->>'resume_refused_by', '') <> %(run_id)s::text"


# A thread's steers, for settling at its run's ending or stop.
_THREAD_STEERS_SQL = (
    "o.ordering_key = %(okey)s AND "
    + _steer_sql(_LIVE_STEER_SQL)
    + " AND "
    + _steer_sql(_TARGET_SQL)
    + " = 'thread'"
)
# A steer from a channel gateway (``steer_payload``'s ``chat_app``), not one
# from a surface langalpha draws, which also carries a ``platform``.
_IS_PLATFORM_SQL = "COALESCE((o.payload->>'chat_app')::boolean, false)"
_IS_USER_SQL = "COALESCE(o.payload->>'sender', 'user') = 'user'"


async def _end_thread_steers(
    cur, params: Dict[str, Any], where: str, outcome: str
) -> List[Dict[str, Any]]:
    """End the thread's steers ``where`` picks as given back or dropped:
    unread either way. One a turn of a bot's own chat held has a number
    there (``bot_chat_messages.steer_key``), which goes with it, as the
    message is no part of the chat."""
    await cur.execute(
        f"""
        WITH ended AS (
            UPDATE hook_outbox o
            SET {_closed_steer_set()}
                || CASE WHEN %(outcome)s::text = 'returned'
                        THEN jsonb_build_object('returned_run_id', %(run_id)s::text)
                        ELSE '{{}}'::jsonb END
            WHERE {_THREAD_STEERS_SQL} AND {where}
            RETURNING o.hook_outbox_id, o.payload, o.created_at
        ), unnumbered AS (
            UPDATE bot_chat_messages m SET gone = true
              FROM ended e
             WHERE m.thread_id = split_part(%(okey)s, ':', 1)::uuid
               AND m.source_key = 'steer:' || e.hook_outbox_id::text AND NOT m.gone
        )
        SELECT payload, created_at FROM ended
        """,
        {**params, "outcome": outcome},
    )
    return [dict(r) for r in await cur.fetchall()]


async def _repark_thread_steers(
    cur,
    params: Dict[str, Any],
    where: str,
    *,
    due: bool,
    claimed_too: bool = False,
    exhausted: bool = False,
) -> None:
    """Drop the holds and set when the rows come due: now (``due_at``), or
    never on their own (parked, for the next turn to take in). Either way
    ``next_retry_at`` stays ``infinity`` (see ``_PAYLOAD_DUE_SQL``).
    ``claimed_too`` takes a row back from an executor that has not posted it
    yet. ``exhausted`` keeps the row from the claim safety net."""
    statuses = "('pending', 'claimed')" if claimed_too else "('pending')"
    unheld = "o.payload - 'steered_run_id'"
    await cur.execute(
        f"""
        UPDATE hook_outbox o
        SET status = 'pending', lease_expires_at = NULL,
            next_retry_at = 'infinity'::timestamptz,
            payload = CASE WHEN %(due)s
                           THEN {_steer_due_at_sql(unheld, "NOW()")}
                           ELSE {unheld} - 'due_at' END
                || CASE WHEN %(exhausted)s
                        THEN jsonb_build_object('exhausted', true)
                        ELSE '{{}}'::jsonb END
        WHERE {_THREAD_STEERS_SQL} AND {where}
          AND o.status IN {statuses}
          AND NOT (o.payload ? 'dispatched_run_id')
        """,
        {**params, "due": due, "exhausted": exhausted},
    )


async def _mark_waited(cur, params: Dict[str, Any], where: str) -> None:
    """Mark the rows as waiting for the thread's computer
    (``WAITED_STEER_KEY``), one just claimed too: its turn is refused while
    the thread waits, and its executor parks it again."""
    await cur.execute(
        f"""
        UPDATE hook_outbox o
        SET payload = o.payload || jsonb_build_object('{WAITED_STEER_KEY}', true)
        WHERE {_THREAD_STEERS_SQL} AND {where}
        """,
        params,
    )


# Not held by the run being stopped. A row it holds is already in its
# messages, and its model call may be confirming it right now: the stamp
# leaves it to that confirm, or to the run's ending.
_NOT_HELD_BY_RUN_SQL = "o.payload->>'steered_run_id' IS DISTINCT FROM %(run_id)s::text"


_TASK_STEER_SQL = (
    _steer_sql(_LIVE_STEER_SQL) + " AND " + _steer_sql(_TARGET_SQL) + " = 'task'"
)
_IS_USER_STEER_SQL = "COALESCE(o.payload->>'sender', 'user') = 'user'"


async def _close_task_steers(
    cur, where: str, params: Dict[str, Any]
) -> List[Dict[str, Any]]:
    """Return the user's steers and drop the agent's, writing the returns onto
    each run's ``replay_facts`` in the same transaction, since replay reads a
    run from its checkpoint, where nothing returned ever lands. Returns the
    entries returned, oldest first."""
    from src.server.database import replay_facts as facts_db

    outcome = (
        f"(CASE WHEN {_IS_USER_STEER_SQL} THEN 'returned' ELSE 'dropped' END)"
    )
    await cur.execute(
        f"""
        UPDATE hook_outbox o
        SET {_closed_steer_set(outcome)}
            || CASE WHEN {_IS_USER_STEER_SQL}
                    THEN jsonb_build_object(
                        'returned_run_id', o.payload->>'task_run_id')
                    ELSE '{{}}'::jsonb END
        WHERE {_TASK_STEER_SQL} AND {where}
        RETURNING o.payload, o.created_at
        """,
        params,
    )
    rows = sorted(
        (dict(r) for r in await cur.fetchall()), key=lambda r: r["created_at"]
    )
    by_run: Dict[str, List[Dict[str, Any]]] = {}
    for row in rows:
        payload = row["payload"] or {}
        if payload.get("outcome") != "returned" or not payload.get("task_run_id"):
            continue
        by_run.setdefault(str(payload["task_run_id"]), []).append(
            _task_returned_entry(payload)
        )
    for task_run_id, entries in by_run.items():
        await facts_db.append_returned_steering(
            task_run_id, entries, conn=cur.connection
        )
    return [entry for entries in by_run.values() for entry in entries]


def _task_returned_entry(payload: Dict[str, Any]) -> Dict[str, Any]:
    """A returned task steer, as its ``steering_returned`` frame and its run's
    replay fact name it."""
    return {
        "content": payload.get("content") or "",
        "input_id": payload.get("input_id"),
        "reason": "run_ended",
    }


async def _park_uncounted(
    job_id: str,
    *,
    attempts: int,
    due: str,
    payload_add: str,
    params: Dict[str, Any],
    drop: Sequence[str] = ("steered_run_id", "due_at"),
    where: str = "TRUE",
) -> bool:
    """Make a CLAIMED job pending again, fenced to the caller's lease, without
    counting the claim (``waited``); False when the fence was lost or the row
    failed ``where``. ``due`` is its ``next_retry_at``, ``payload_add`` what
    joins its payload and ``where`` a further condition on the row, all SQL
    over ``params``; ``drop`` names the payload keys it loses."""
    kept = "payload" + "".join(f" - '{key}'" for key in drop)
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                UPDATE hook_outbox
                SET status = 'pending',
                    lease_expires_at = NULL,
                    next_retry_at = {due},
                    payload = ({kept})
                        || jsonb_build_object('waited', COALESCE((payload->>'waited')::int, 0) + 1)
                        || {payload_add}
                WHERE hook_outbox_id = %(job_id)s::uuid AND status = 'claimed'
                  AND attempts = %(attempts)s AND ({where})
                """,
                {**params, "job_id": job_id, "attempts": attempts},
            )
            return cur.rowcount == 1


def _hook_types(hook_type: str | Sequence[str]) -> List[str]:
    return [hook_type] if isinstance(hook_type, str) else list(hook_type)
