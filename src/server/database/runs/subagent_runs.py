"""Subagent run ledger (SQL layer) — the task-run mirror of runs/lifecycle.

A task run IS its subagent_runs row: born 'in_progress' before the writer
spawns, transitioned exactly once by the guarded finalize CAS. Writes are
admission-authoritative from day one — a unique violation here rejects the
spawn/resume; a ledger that tolerates conflicting writers is worse than none.
Constraint names map 1:1 to admission semantics: active slot, duplicate
launch call (checkpoint re-execution), claimed predecessor (resume race).

**Terminal vs billing-settled.** Two separate states, and no terminal implies
the other. A run stays countable until the turn collector inserts its usage row
and stamps ``usage_settled_at`` in that same transaction, whatever status it
finalized on; rows no collector ever claims are settled by the abandoned sweep
instead.

Settling at finalize would be the shorter path, and it is wrong in the one
direction this gate cannot afford. The collector selects on ownership rather
than status, so an error/cancelled run that accrued usage is billed later, and
between an early stamp and that insert its spend counts in neither the in-flight
aggregate nor ``conversation_usages``. A turn admitted in that window is
measured against an understated balance -- and a credit stop lands in it by
construction, which is exactly when a resume is about to be admitted. Waiting
for the insert instead over-reserves an abandoned row for at most the sweep's
grace, which costs a user headroom they get back rather than money they did not
have.
"""

import logging
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Dict, List, Optional

import psycopg
from psycopg.rows import dict_row, tuple_row
from psycopg.types.json import Jsonb

from src.server.database.claude_code_hosted import CLAUDE_CODE_TURN, CLI_COMPUTER, STORED_TURN
from src.server.database.home_workspace import STAND_IN_COMPUTER

from harness.config.agent import RunModel
from src.server.database import pool
from harness.agent.wire import (
    REPORT_BACK_STATUSES,
    RESTART_STOP_ERROR_TYPE,
)
from src.server.contracts.status import TERMINAL_STATUSES
from src.server.utils.pg_sanitize import SafeJson, normalize_uuid

logger = logging.getLogger(__name__)


class SubagentRunError(Exception):
    """Base for task-run-ledger admission/finalize signals."""


class TaskRunSlotBusyError(SubagentRunError):
    """Another run is live for this task (uq_subagent_runs_active_slot)."""

    def __init__(
        self,
        thread_id: str,
        task_id: str,
        active_run: Optional[Dict[str, Any]] = None,
    ):
        self.thread_id = thread_id
        self.task_id = task_id
        self.active_run = active_run
        run_id = active_run.get("task_run_id") if active_run else "unknown"
        super().__init__(f"task {task_id} on thread {thread_id} has a live run ({run_id})")


class DuplicateLaunchError(SubagentRunError):
    """This (parent_run_id, launch_tool_call_id) already spawned a run —
    checkpoint re-execution of the same Task tool call."""

    def __init__(self, existing_run: Dict[str, Any]):
        self.existing_run = existing_run
        super().__init__(
            f"launch call {existing_run.get('launch_tool_call_id')} already "
            f"spawned run {existing_run.get('task_run_id')}"
        )


class PredecessorClaimedError(SubagentRunError):
    """The predecessor run already has a successor (resume race lost)."""

    def __init__(self, predecessor_run_id: str, successor: Optional[Dict[str, Any]] = None):
        self.predecessor_run_id = predecessor_run_id
        self.successor = successor
        run_id = successor.get("task_run_id") if successor else "unknown"
        super().__init__(
            f"run {predecessor_run_id} already resumed as {run_id}"
        )


class ClaudeCodeCapError(SubagentRunError):
    """The run's computer already runs as many Claude Code CLIs as it may,
    the thread's own turn among them where ``own_turn``."""

    def __init__(self, cap: int, own_turn: bool = False):
        self.cap = cap
        self.own_turn = own_turn
        super().__init__(f"the computer already runs {cap} Claude Code CLIs")

    @property
    def alone(self) -> bool:
        """The thread's own turn is all the CLIs the computer runs, so none
        ending makes room while it lasts."""
        return self.own_turn and self.cap == 1


class TaskRunNotFoundError(SubagentRunError):
    """No run row for the given task_run_id."""


class _AlreadyTerminal(Exception):
    """Internal control flow: guarded UPDATE matched zero rows."""


@asynccontextmanager
async def _ledger_connection(conn=None):
    """Yield the caller-pinned session as-is, or a pool connection."""
    if conn is not None:
        yield conn
        return
    async with pool.get_db_connection() as pool_conn:
        yield pool_conn


def _violated_constraint(exc: Exception) -> Optional[str]:
    diag = getattr(exc, "diag", None)
    return getattr(diag, "constraint_name", None) if diag else None


async def start_task_run(
    *,
    task_run_id: str,
    thread_id: str,
    task_id: str,
    cause: str,
    description: str = "",
    subagent_type: str = "general-purpose",
    parent_run_id: Optional[str] = None,
    launch_tool_call_id: Optional[str] = None,
    predecessor_run_id: Optional[str] = None,
    start_checkpoint_id: Optional[str] = None,
    model: Optional[RunModel] = None,
    claude_code: bool = False,
    stored_token: bool = False,
    cli_cap: Optional[tuple[str, int]] = None,
    cli_computer: Optional[str] = None,
    spending_run_id: Optional[str] = None,
    model_override: Optional[str] = None,
    effort_override: Optional[str] = None,
    conn=None,
) -> Dict[str, Any]:
    """The task-run START transaction: task upsert + in_progress run row +
    latest_run_id advance, atomically.

    A run on Claude Code is marked so (``claude_code``), and as one on the
    setup token the user stored (``STORED_TURN``) when the build that
    launches it signs in with it (``stored_token``), so it is stopped with the
    turns when the token goes, and as one whose CLI runs on the own computer
    ``cli_computer`` for a workspace on another (``CLI_COMPUTER``). With
    ``cli_cap``, its computer and how many CLIs it runs at once, is refused
    with ``ClaudeCodeCapError`` when the computer's turns and runs on Claude
    Code already reach that many. Admissions on one computer count one at a
    time; a turn's own admission does not wait on them.

    Raises TaskRunSlotBusyError / DuplicateLaunchError /
    PredecessorClaimedError — each backed by a DB constraint, so two workers
    racing the same spawn cannot both win regardless of what they read.

    ``model`` lands in ``replay_facts`` with the row, since the checkpoint
    never records which model ran and the build that knew is gone by replay.
    ``model_override``, the catalog name a Task named for the run, lands
    there too: a resume that names none runs the task on it again, on
    whichever worker takes it. ``effort_override``, the level it named, is
    kept the same way.

    ``spending_run_id`` is the turn that launched the run, whose sender the
    row's ``user_id`` names: the in-flight spend is summed per account by
    that column, and the account is the person whose turn it is, not the
    workspace's owner. A run with no such row (none named, or a row from
    before ``user_id`` was recorded) names the thread's owner, as before.
    """
    conflict: Optional[str] = None
    try:
        # Malformed reads as none, so the start falls back rather than fails.
        spending_run = str(uuid.UUID(str(spending_run_id))) if spending_run_id else None
    except ValueError:
        spending_run = None
    facts = {
        **({"model": model} if model else {}),
        **({"model_override": model_override} if model_override else {}),
        **({"effort_override": effort_override} if effort_override else {}),
        **({"claude_code": True} if claude_code else {}),
        **(STORED_TURN if stored_token else {}),
        **({CLI_COMPUTER: cli_computer} if cli_computer else {}),
    }

    try:
        async with _ledger_connection(conn) as conn:
            async with conn.transaction():
                from src.server.database.workspace import lock_run_workspace

                await lock_run_workspace(conn, thread_id)

                # Fast-path dedup probe for checkpoint re-execution; the
                # partial unique index below is the race-safe backstop.
                if parent_run_id and launch_tool_call_id:
                    existing = await find_run_by_launch_call(
                        parent_run_id, launch_tool_call_id, conn=conn
                    )
                    if existing:
                        raise DuplicateLaunchError(existing)

                if cli_cap is not None:
                    await _require_cli_room(conn, *cli_cap, thread_id)

                if parent_run_id:
                    # It runs where the turn that started it does.
                    facts.update(await _stand_in_fact(conn, parent_run_id))

                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        INSERT INTO subagent_tasks (
                            thread_id, task_id, description, subagent_type
                        )
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (thread_id, task_id)
                        DO UPDATE SET updated_at = NOW()
                        """,
                        (thread_id, task_id, description, subagent_type),
                    )

                async with conn.cursor(row_factory=dict_row) as cur:
                    await cur.execute(
                        """
                        INSERT INTO subagent_runs (
                            task_run_id, thread_id, task_id, parent_run_id,
                            launch_tool_call_id, predecessor_run_id, cause,
                            start_checkpoint_id, replay_facts, user_id
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s,
                            -- Denormalized account for the in-flight spend
                            -- aggregate: the sender of the launching turn,
                            -- read off its own response row rather than
                            -- threaded through the agent-side ledger port,
                            -- whose callers carry run ids but no identity.
                            COALESCE(
                                (SELECT r.user_id
                                 FROM conversation_responses r
                                 WHERE r.conversation_response_id = %s::uuid),
                                (SELECT w.user_id
                                 FROM conversation_threads t
                                 JOIN workspaces w ON w.workspace_id = t.workspace_id
                                 WHERE t.conversation_thread_id = %s)
                            )
                        )
                        RETURNING *
                        """,
                        (
                            task_run_id,
                            thread_id,
                            task_id,
                            parent_run_id,
                            launch_tool_call_id,
                            predecessor_run_id,
                            cause,
                            start_checkpoint_id,
                            SafeJson(facts) if facts else None,
                            spending_run,
                            thread_id,
                        ),
                    )
                    run_row = dict(await cur.fetchone())

                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        UPDATE subagent_tasks
                        SET latest_run_id = %s, updated_at = NOW()
                        WHERE thread_id = %s AND task_id = %s
                        """,
                        (task_run_id, thread_id, task_id),
                    )

        logger.info(
            f"[subagent_runs] START task_run={task_run_id} thread={thread_id} "
            f"task={task_id} cause={cause} predecessor={predecessor_run_id}"
        )
        return run_row

    except psycopg.errors.UniqueViolation as e:
        conflict = _violated_constraint(e)
        if conflict not in (
            "uq_subagent_runs_active_slot",
            "uq_subagent_runs_launch_call",
            "uq_subagent_runs_predecessor",
        ):
            raise

    # The aborted transaction has rolled back; classify with fresh reads.
    if conflict == "uq_subagent_runs_launch_call":
        existing = await find_run_by_launch_call(parent_run_id, launch_tool_call_id)
        if existing:
            raise DuplicateLaunchError(existing)
        raise SubagentRunError(
            f"launch-call collision vanished for {launch_tool_call_id}"
        )
    if conflict == "uq_subagent_runs_active_slot":
        raise TaskRunSlotBusyError(
            thread_id, task_id, await get_active_task_run(thread_id, task_id)
        )
    raise PredecessorClaimedError(
        str(predecessor_run_id), await find_successor_run(str(predecessor_run_id))
    )


async def _stand_in_fact(conn, run_id: str) -> Dict[str, Any]:
    """The stand-in's computer a turn ran on (``STAND_IN_COMPUTER``), as
    its run row names it; empty for a turn anywhere else."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT metadata ->> %s AS computer_id FROM conversation_responses"
            " WHERE conversation_response_id = %s",
            (STAND_IN_COMPUTER, run_id),
        )
        row = await cur.fetchone()
    computer_id = row["computer_id"] if row else None
    return {STAND_IN_COMPUTER: computer_id} if computer_id else {}


async def _live_clis(cur, computer_id: str) -> int:
    """The Claude Code CLIs the computer runs: turns in progress
    (``CLAUDE_CODE_TURN``) and task runs on Claude Code, each counted on the
    computer its row names as running its CLI (``CLI_COMPUTER``), else on
    its workspace's. Driven by the partial indexes on rows in progress."""
    await cur.execute(
        """
        SELECT
          (SELECT COUNT(*) FROM conversation_responses r
           JOIN conversation_threads t ON t.conversation_thread_id = r.conversation_thread_id
           JOIN workspaces w ON w.workspace_id = t.workspace_id
           WHERE r.status = 'in_progress' AND r.metadata @> %(turn)s
             AND COALESCE(r.metadata ->> %(key)s, w.computer_id::text) = %(computer)s)
        + (SELECT COUNT(*) FROM subagent_runs s
           JOIN conversation_threads t ON t.conversation_thread_id = s.thread_id
           JOIN workspaces w ON w.workspace_id = t.workspace_id
           WHERE s.status = 'in_progress' AND s.replay_facts @> %(run)s
             AND COALESCE(s.replay_facts ->> %(key)s, w.computer_id::text) = %(computer)s) AS live
        """,
        {
            "computer": computer_id, "key": CLI_COMPUTER, "turn": Jsonb(CLAUDE_CODE_TURN),
            "run": Jsonb({"claude_code": True}),
        },
    )
    return (await cur.fetchone())["live"]


async def _require_cli_room(conn, computer_id: str, cap: int, thread_id: str) -> None:
    """Refuse a Claude Code run once the computer runs ``cap`` CLIs, saying
    whether the turn of ``thread_id`` launching it is one of them. The
    lock holds the next admission on the computer until this one's row
    commits."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("SELECT pg_advisory_xact_lock(hashtext('claude_code_cli:' || %s))", (computer_id,))
        if await _live_clis(cur, computer_id) >= cap:
            raise ClaudeCodeCapError(cap, own_turn=await _turn_counted(cur, thread_id, computer_id))


async def _turn_counted(cur, thread_id: str, computer_id: str) -> bool:
    """Whether the thread's turn in progress is one of the computer's CLIs,
    as ``_live_clis`` counts it."""
    await cur.execute(
        """
        SELECT EXISTS (
          SELECT 1 FROM conversation_responses r
          JOIN conversation_threads t ON t.conversation_thread_id = r.conversation_thread_id
          JOIN workspaces w ON w.workspace_id = t.workspace_id
          WHERE r.conversation_thread_id = %(thread)s AND r.status = 'in_progress' AND r.metadata @> %(turn)s
            AND COALESCE(r.metadata ->> %(key)s, w.computer_id::text) = %(computer)s) AS counted
        """,
        {"thread": thread_id, "computer": computer_id, "key": CLI_COMPUTER, "turn": Jsonb(CLAUDE_CODE_TURN)},
    )
    return (await cur.fetchone())["counted"]


async def live_clis(computer_id: str) -> int:
    """How many Claude Code CLIs the computer runs now, as admission counts
    them, for a caller that only reads."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            return await _live_clis(cur, computer_id)


async def cancel_requested_task_runs(task_run_ids: List[str]) -> set[str]:
    """Of ``task_run_ids``, the runs still in progress that carry cancel intent."""
    if not task_run_ids:
        return set()
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT task_run_id FROM subagent_runs
                WHERE task_run_id = ANY(%s::uuid[])
                  AND status = 'in_progress' AND cancel_requested_at IS NOT NULL
                """,
                (task_run_ids,),
            )
            return {str(row["task_run_id"]) for row in await cur.fetchall()}


async def open_task_runs_of_user(
    user_id: str, *, started_before: Optional[datetime] = None
) -> List[Dict[str, Any]]:
    """The user's subagent runs still in progress, started before
    ``started_before`` when given: ``thread_id``, ``task_id`` and
    ``task_run_id`` of each."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT thread_id, task_id, task_run_id FROM subagent_runs
                WHERE user_id = %s AND status = 'in_progress'
                  AND (%s::timestamptz IS NULL OR started_at < %s::timestamptz)
                """,
                (user_id, started_before, started_before),
            )
            return [dict(r) for r in await cur.fetchall()]


async def ran_on_claude_code(thread_id: str, task_id: str) -> bool:
    """Whether the task's latest run ran on Claude Code."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT COALESCE(replay_facts @> %s, false) AS claude_code FROM subagent_runs
                WHERE thread_id = %s AND task_id = %s ORDER BY started_at DESC LIMIT 1
                """,
                (Jsonb({"claude_code": True}), thread_id, task_id),
            )
            row = await cur.fetchone()
    return bool(row and row["claude_code"])


async def _enqueue_report_back_job(conn, run_row: Dict[str, Any]) -> None:
    """Insert the run's task_report_back outbox job on the finalize txn.

    Sanctioned cross-module write: the outbox row must commit atomically with
    the terminal CAS, so this module reaches into its runs/ sibling instead of
    leaving the enqueue to a services-tier caller (whose crash window could
    lose the notification). Keyed per (parent run, task, task_run) — the same
    shape the collector
    enqueue used, so any transitional double-observation dedups on the
    idempotency index. Pointer style only: the executor derives the result
    from the durable archive; nothing volatile rides the payload.
    """
    parent_run_id = run_row.get("parent_run_id")
    if not parent_run_id:
        return
    from src.server.database.runs import notification_parking as parking_db

    task_id = str(run_row["task_id"])
    task_run_id = str(run_row["task_run_id"])
    final_pin = run_row.get("final_checkpoint_id")
    # Task identity (type/description) lives on subagent_tasks, not the runs
    # row — read it on the finalize connection so the payload commits with
    # the real context instead of the fallbacks.
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            SELECT subagent_type, description
            FROM subagent_tasks
            WHERE thread_id = %s AND task_id = %s
            """,
            (run_row["thread_id"], task_id),
        )
        task_row = dict(await cur.fetchone() or {})
    await parking_db.enqueue_compensation_job(
        run_id=str(parent_run_id),
        thread_id=str(run_row["thread_id"]),
        hook_type="task_report_back",
        payload={
            "task_id": task_id,
            "task_run_id": task_run_id,
            "display_id": f"Task-{task_id}",
            "subagent_type": str(task_row.get("subagent_type") or "subagent"),
            "description": str(task_row.get("description") or "")[:500],
            "style": "pointer",
            "final_status": str(run_row["status"]),
            "final_checkpoint_id": str(final_pin) if final_pin else None,
        },
        ordering_key=str(run_row["thread_id"]),
        idempotency_key=(
            f"{parent_run_id}:task:{task_id}:{task_run_id}:report_back"
        ),
        conn=conn,
    )


async def finalize_task_run(
    *,
    task_run_id: str,
    status: str,
    failure: Optional[Dict[str, Any]] = None,
    final_checkpoint_id: Optional[str] = None,
    conn=None,
) -> Dict[str, Any]:
    """Exactly one CAS from in_progress to terminal.

    Committed cancel intent is authoritative (same I3 semantics as root runs):
    a row stamped with cancel_requested_at before this CAS lands finalizes as
    'cancelled' regardless of the requested status — read the terminal status
    from the returned row. Raises _AlreadyTerminal internally; use
    finalize_task_run_idempotent for the applied-flag surface.
    """
    if status not in TERMINAL_STATUSES:
        raise ValueError(f"finalize_task_run: {status!r} is not a terminal status")

    async with _ledger_connection(conn) as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    UPDATE subagent_runs
                    SET status = CASE
                            WHEN cancel_requested_at IS NOT NULL THEN 'cancelled'
                            ELSE %s
                        END,
                        cancel_requested_at = CASE
                            WHEN cancel_requested_at IS NULL AND %s = 'cancelled'
                                THEN NOW()
                            ELSE cancel_requested_at
                        END,
                        -- Only a cancel stamp writes a failure ahead of this one,
                        -- and the stop it names is the run's.
                        failure = COALESCE(failure, %s::jsonb),
                        final_checkpoint_id = COALESCE(%s, final_checkpoint_id),
                        finalized_at = NOW()
                        -- usage_settled_at is deliberately not stamped here:
                        -- terminating is not being billed. See "Terminal vs
                        -- billing-settled" in the module docstring.
                    WHERE task_run_id = %s AND status = 'in_progress'
                    RETURNING *
                    """,
                    (
                        status,
                        status,
                        SafeJson(failure) if failure is not None else None,
                        final_checkpoint_id,
                        task_run_id,
                    ),
                )
                run_row = await cur.fetchone()
            if run_row is not None:
                run_row = await _settle_steers(conn, dict(run_row))
            if run_row is not None and run_row["status"] in REPORT_BACK_STATUSES:
                # Report-back owed ⟺ the run reached a reportable outcome
                # (REPORT_BACK_STATUSES carries the policy rationale): the
                # outbox row commits with the terminal CAS, so no crash
                # window can lose the notification or record it against a run
                # that never terminalized. Eligibility (already delivered,
                # parent still live/interrupted) is the executor's call at
                # claim time, against the ledger — not decided here.
                await _enqueue_report_back_job(conn, dict(run_row))

    if run_row is None:
        raise _AlreadyTerminal()

    run_row = dict(run_row)
    final_status = run_row["status"]
    if final_status != status:
        logger.info(
            f"[subagent_runs] durable cancel intent overrode finalize for "
            f"task_run={task_run_id}: {status} -> {final_status}"
        )
    logger.info(
        f"[subagent_runs] FINALIZE task_run={task_run_id} status={final_status}"
    )
    return run_row


async def _settle_steers(
    conn, run_row: Dict[str, Any], *, at_stamp: bool = False
) -> Dict[str, Any]:
    """Settle the steers sent into the run, in the transaction that stamps its
    cancel or ends it; ``run_row`` comes back with the returns in its
    ``replay_facts``, which the run's ``steering_returned`` frames are read
    from. A run stopped by anyone (the user, a shutdown, a credit stop) gives
    the user's back; a graceful restart's stop, which is offered back for
    resume, and any other ending leave them to resume the task with.
    The stamp leaves the rows the run holds for its ending, which confirms
    the ones its checkpoint read, and stamps ``held_steers`` on ``run_row``
    with how many of the user's those are."""
    from src.server.database.runs import steers as steers_db
    from src.server.database.runs import task_steers as task_steers_db

    task_run_id = str(run_row["task_run_id"])
    returned = await task_steers_db.settle_task_run_steers(
        conn,
        thread_id=str(run_row["thread_id"]),
        task_id=str(run_row["task_id"]),
        # A cancelled ending counts even unstamped: the stamp is best-effort
        # ahead of a local stop, whose steers go back rather than resume it.
        cancelled=(run_row.get("failure") or {}).get("error_type") != RESTART_STOP_ERROR_TYPE
        and (
            run_row.get("cancel_requested_at") is not None
            or run_row.get("status") == "cancelled"
        ),
        spare_held_by=task_run_id if at_stamp else None,
    )
    if at_stamp:
        run_row["held_steers"] = await steers_db.count_held_user_steers(
            conn,
            ordering_key=steers_db.steer_ordering_key(
                str(run_row["thread_id"]), str(run_row["task_id"])
            ),
            owner_id=task_run_id,
        )
    if returned:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT replay_facts FROM subagent_runs WHERE task_run_id = %s",
                (run_row["task_run_id"],),
            )
            facts = await cur.fetchone()
        run_row["replay_facts"] = facts["replay_facts"] if facts else None
    return run_row


async def finalize_task_run_idempotent(**kwargs) -> Dict[str, Any]:
    """finalize_task_run, mapping the zero-row CAS to the survivor row.

    Returns {"applied": bool, "run": row}.
    """
    try:
        run = await finalize_task_run(**kwargs)
        return {"applied": True, "run": run}
    except _AlreadyTerminal:
        run = await get_task_run(kwargs["task_run_id"])
        if run is None:
            raise TaskRunNotFoundError(kwargs["task_run_id"])
        logger.info(
            f"[subagent_runs] finalize no-op: task_run={kwargs['task_run_id']} "
            f"already {run['status']} (wanted {kwargs['status']})"
        )
        return {"applied": False, "run": run}


async def request_task_run_cancel(
    task_run_id: str,
    thread_id: Optional[str] = None,
    *,
    failure: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Durable cancel intent; idempotent, never a recorded losing cancel.

    Two stamp laps for the START-commit visibility race (see
    runs.lifecycle.request_run_cancel). Returns {"state": "requested"|
    "already_requested"|"already_terminal"|"not_found", "run": row|None}.
    The stamp settles the run's steers in its transaction, so none is
    accepted, or read, past it. ``failure`` is stamped with it, and kept
    by the finalize over any failure the run ends with.
    """
    sql = """
        UPDATE subagent_runs
        SET cancel_requested_at = NOW(),
            failure = COALESCE(%s::jsonb, failure)
        WHERE task_run_id = %s
          AND status = 'in_progress'
          AND cancel_requested_at IS NULL
    """
    params: list = [SafeJson(failure) if failure is not None else None, task_run_id]
    if thread_id is not None:
        sql += "  AND thread_id = %s\n"
        params.append(thread_id)
    sql += "        RETURNING *"

    run: Optional[Dict[str, Any]] = None
    for _lap in range(2):
        async with pool.get_db_connection() as conn:
            async with conn.transaction():
                async with conn.cursor(row_factory=dict_row) as cur:
                    await cur.execute(sql, params)
                    row = await cur.fetchone()
                if row:
                    run = await _settle_steers(conn, dict(row), at_stamp=True)
                    return {"state": "requested", "run": run}

        run = await get_task_run(task_run_id)
        if run is None or (
            thread_id is not None and str(run["thread_id"]) != thread_id
        ):
            return {"state": "not_found", "run": None}
        if run["status"] != "in_progress":
            return {"state": "already_terminal", "run": run}
        if run.get("cancel_requested_at"):
            return {"state": "already_requested", "run": run}
    return {"state": "already_requested", "run": run}


async def mark_result_delivered(task_run_id: str) -> bool:
    """Stamp result_delivered_at once, on terminal rows only. Delivery
    legitimately trails the terminal CAS (the trigger permits it) — but a
    still-in_progress row (a transiently failed finalize) must not be
    stamped: recovery may yet terminalize it, and a delivered-but-open run
    is a contradiction the readers would have to special-case."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE subagent_runs
                SET result_delivered_at = NOW()
                WHERE task_run_id = %s
                  AND result_delivered_at IS NULL
                  AND status = ANY(%s)
                """,
                (task_run_id, list(TERMINAL_STATUSES)),
            )
            return cur.rowcount > 0


async def get_task_run(task_run_id: str) -> Optional[Dict[str, Any]]:
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT * FROM subagent_runs WHERE task_run_id = %s",
                (task_run_id,),
            )
            row = await cur.fetchone()
            return dict(row) if row else None


async def get_active_task_run(
    thread_id: str, task_id: str
) -> Optional[Dict[str, Any]]:
    """The task's live run, if any — one row by the slot index."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT * FROM subagent_runs
                WHERE thread_id = %s AND task_id = %s AND status = 'in_progress'
                """,
                (thread_id, task_id),
            )
            row = await cur.fetchone()
            return dict(row) if row else None


async def find_run_by_launch_call(
    parent_run_id: str, launch_tool_call_id: str, conn=None
) -> Optional[Dict[str, Any]]:
    sql = """
        SELECT * FROM subagent_runs
        WHERE parent_run_id = %s AND launch_tool_call_id = %s
    """
    params = (parent_run_id, launch_tool_call_id)
    async with _ledger_connection(conn) as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(sql, params)
            row = await cur.fetchone()
            return dict(row) if row else None


async def find_successor_run(predecessor_run_id: str) -> Optional[Dict[str, Any]]:
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT * FROM subagent_runs WHERE predecessor_run_id = %s",
                (predecessor_run_id,),
            )
            row = await cur.fetchone()
            return dict(row) if row else None


async def list_task_runs(thread_id: str, task_id: str) -> List[Dict[str, Any]]:
    """The task's full run chain, oldest first."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT * FROM subagent_runs
                WHERE thread_id = %s AND task_id = %s
                ORDER BY started_at
                """,
                (thread_id, task_id),
            )
            rows = await cur.fetchall()
            return [dict(r) for r in rows]


async def list_runs_for_thread(thread_id: str) -> List[Dict[str, Any]]:
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT * FROM subagent_runs
                WHERE thread_id = %s
                ORDER BY started_at
                """,
                (thread_id,),
            )
            rows = await cur.fetchall()
            return [dict(r) for r in rows]


async def list_open_runs_for_thread(thread_id: str) -> List[Dict[str, Any]]:
    """The thread's live runs, oldest first — the durable discovery backstop
    for consumers whose Redis-side signal (active set, meta hash) can lapse
    while the run is still open."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT * FROM subagent_runs
                WHERE thread_id = %s AND status = 'in_progress'
                ORDER BY started_at
                """,
                (thread_id,),
            )
            rows = await cur.fetchall()
            return [dict(r) for r in rows]


async def list_open_workflow_runs_for_thread(thread_id: str) -> List[Dict[str, Any]]:
    """Open workflow-kind runs — the cross-worker authority for RunWorkflow's
    per-thread cap (the in-process registry only sees this worker's runs)."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT r.* FROM subagent_runs r
                JOIN subagent_tasks t
                  ON t.thread_id = r.thread_id AND t.task_id = r.task_id
                WHERE r.thread_id = %s
                  AND r.status = 'in_progress'
                  AND t.subagent_type = 'workflow'
                ORDER BY r.started_at
                """,
                (thread_id,),
            )
            rows = await cur.fetchall()
            return [dict(r) for r in rows]


async def list_recently_finalized_runs_for_thread(
    thread_id: str, *, within_seconds: int
) -> List[Dict[str, Any]]:
    """Terminal runs finalized inside the grace window, oldest first — closes
    the mux discovery race where a fast run settles between the control-lane
    snapshot and the open-run seed (or its best-effort announce was lost)."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT * FROM subagent_runs
                WHERE thread_id = %s
                  AND status != 'in_progress'
                  AND finalized_at >= NOW() - make_interval(secs => %s)
                ORDER BY started_at
                """,
                (thread_id, within_seconds),
            )
            rows = await cur.fetchall()
            return [dict(r) for r in rows]


async def list_settled_runs_of_unseen_turns(
    thread_id: str, root_id: Optional[str], within_s: float
) -> List[Dict[str, Any]]:
    """Terminal runs launched by any turn a client's history may have left
    out, oldest first: the one still executing (replay excludes it), the
    ``root_id`` it saw open, and any that finalized inside ``within_s``,
    after a snapshot that could have read it as open. Such a run reaches
    the client only through the mux, however long ago it finalized."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT r.task_run_id, r.task_id, r.started_at
                FROM subagent_runs r
                JOIN conversation_responses c
                  ON c.conversation_response_id = r.parent_run_id
                WHERE r.thread_id = %s
                  AND r.status != 'in_progress'
                  AND c.conversation_thread_id = %s
                  AND (
                    c.status = 'in_progress'
                    OR c.conversation_response_id = %s::uuid
                    OR c.usage_settled_at >= NOW() - make_interval(secs => %s)
                  )
                ORDER BY r.started_at
                """,
                (thread_id, thread_id, root_id, within_s),
            )
            rows = await cur.fetchall()
            return [dict(r) for r in rows]


async def count_open_runs_for_workspace(workspace_id: str) -> int:
    """Live task runs across every thread of the workspace — the durable
    signal that a background subagent still needs the sandbox, regardless of
    which worker owns it or whether any root run is active."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT COUNT(*)
                FROM subagent_runs r
                JOIN conversation_threads t
                  ON t.conversation_thread_id = r.thread_id
                WHERE t.workspace_id = %s AND r.status = 'in_progress'
                """,
                (workspace_id,),
            )
            return (await cur.fetchone())[0]


async def count_open_runs_for_computer(computer_id: str) -> int:
    """Live task runs across every workspace bound to the computer, and
    those whose Claude Code CLI runs on it for a workspace on another
    (``CLI_COMPUTER``), or that run in Home's stand-in on it
    (``STAND_IN_COMPUTER``).

    The machine-scoped twin of ``count_open_runs_for_workspace``. A join, never
    a denormalised counter: this gates tearing a computer down, so the count has
    to be derived from the run rows a crashed worker cannot have skewed. At one
    workspace per computer the two functions return the same thing.
    """
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT COUNT(*) AS open
                FROM subagent_runs r
                JOIN conversation_threads t
                  ON t.conversation_thread_id = r.thread_id
                JOIN workspaces w ON w.workspace_id = t.workspace_id
                WHERE r.status = 'in_progress'
                  AND (w.computer_id = %s OR r.replay_facts @> %s
                       OR r.replay_facts @> %s)
                """,
                (
                    computer_id,
                    Jsonb({CLI_COMPUTER: computer_id}),
                    Jsonb({STAND_IN_COMPUTER: computer_id}),
                ),
            )
            return (await cur.fetchone())["open"]


async def list_open_task_runs() -> List[Dict[str, Any]]:
    """All in_progress task runs, oldest first (orphan-recovery scan input)."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT * FROM subagent_runs
                WHERE status = 'in_progress'
                ORDER BY started_at
                """
            )
            rows = await cur.fetchall()
            return [dict(r) for r in rows]


async def get_latest_run_statuses(
    thread_id: str, task_ids: List[str]
) -> Dict[str, str]:
    """task_id -> latest run's status, for tasks that HAVE a ledgered run.

    Tasks absent from the result (no task row, or dangling latest_run_id)
    are pre-ledger / shadow-damaged — callers fall back to legacy inference.
    """
    if not task_ids:
        return {}
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT t.task_id, r.status
                FROM subagent_tasks t
                JOIN subagent_runs r ON r.task_run_id = t.latest_run_id
                WHERE t.thread_id = %s AND t.task_id = ANY(%s)
                """,
                (thread_id, list(task_ids)),
            )
            rows = await cur.fetchall()
            return {str(r["task_id"]): str(r["status"]) for r in rows}


async def get_task_run_statuses(task_run_ids: List[str]) -> Dict[str, str]:
    """task_run_id -> status, for the ids that HAVE a row.

    Absence means the row does not exist — load-bearing for the retention
    sweeper, which treats a missing v2 run as garbage. That inference is only
    sound because the row is inserted before the run's first XADD.
    """
    if not task_run_ids:
        return {}
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT task_run_id, status
                FROM subagent_runs
                WHERE task_run_id = ANY(%s)
                """,
                (list(task_run_ids),),
            )
            rows = await cur.fetchall()
            return {str(r["task_run_id"]): str(r["status"]) for r in rows}


async def get_latest_run_details(
    thread_id: str, task_ids: List[str]
) -> Dict[str, Dict[str, Any]]:
    """task_id -> {status, error, error_type, last_activity_at,
    latest_run_id, started_at, finalized_at, model} for tasks that HAVE a
    ledgered run.

    ``error`` is the human-readable ``failure->>'error'`` message, present for
    any terminal that settled with a failure payload; ``error_type`` is the
    machine spelling stored beside it, and it is what separates a stop the
    user can act on from one they cannot. ``last_activity_at`` is the latest
    of the run's start, finish and result delivery. Same anchoring as
    :func:`get_latest_run_statuses`; absent task_ids are pre-ledger /
    shadow-damaged and left to the caller.
    """
    if not task_ids:
        return {}
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT t.task_id,
                       t.latest_run_id,
                       r.status,
                       r.failure->>'error' AS error,
                       r.failure->>'error_type' AS error_type,
                       GREATEST(r.started_at, r.finalized_at, r.result_delivered_at)
                           AS last_activity_at,
                       r.started_at,
                       r.finalized_at,
                       r.replay_facts -> 'model' AS model
                FROM subagent_tasks t
                JOIN subagent_runs r ON r.task_run_id = t.latest_run_id
                WHERE t.thread_id = %s AND t.task_id = ANY(%s)
                """,
                (thread_id, list(task_ids)),
            )
            rows = await cur.fetchall()
            return {
                str(r["task_id"]): {
                    "status": str(r["status"]),
                    "error": r["error"],
                    "error_type": r["error_type"],
                    "last_activity_at": r["last_activity_at"],
                    "latest_run_id": str(r["latest_run_id"]),
                    "started_at": r["started_at"],
                    "finalized_at": r["finalized_at"],
                    "model": r["model"],
                }
                for r in rows
            }


async def get_task_run_telemetry(
    thread_id: str, task_run_ids: List[str]
) -> Dict[str, Dict[str, Any]]:
    """task_run_id -> {task_id, started_at, finalized_at, model} for the
    thread's runs among the ids that HAVE a row.

    The per-run counterpart of :func:`get_latest_run_details`: a task card
    replays the run its own launch started, which a later resume has since
    displaced as the task's latest. ``model`` is the one admission recorded
    (``replay_facts.model``), None for a row that recorded none. The ids
    come off stored artifacts, so the read is scoped to the thread (a
    payload must not reach another thread's run) and drops non-UUID ids
    pre-bind so one malformed id can't 22P02 the batch.
    """
    normalized = [nid for nid in (normalize_uuid(r) for r in task_run_ids) if nid]
    if not normalized:
        return {}
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT task_run_id,
                       task_id,
                       started_at,
                       finalized_at,
                       replay_facts -> 'model' AS model
                FROM subagent_runs
                WHERE thread_id = %s AND task_run_id = ANY(%s)
                """,
                (thread_id, normalized),
            )
            rows = await cur.fetchall()
            return {
                str(r["task_run_id"]): {
                    "task_id": str(r["task_id"]),
                    "started_at": r["started_at"],
                    "finalized_at": r["finalized_at"],
                    "model": r["model"],
                }
                for r in rows
            }


# ------------------------------------------------------------ mutation guard


async def find_open_run_from_turn(
    thread_id: str, from_turn_index: int, conn=None
) -> Optional[Dict[str, Any]]:
    """One live run whose dispatching response sits at or past the fork cut.

    It knows the turn cut rather than the row ids, and resolving those
    separately would race the truncation it performs in the same transaction.
    Returns the offending row so the refusal can name it.
    """
    async with _ledger_connection(conn) as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT * FROM subagent_runs
                WHERE thread_id = %s
                  AND status = 'in_progress'
                  AND parent_run_id IN (
                        SELECT conversation_response_id
                        FROM conversation_responses
                        WHERE conversation_thread_id = %s
                          AND turn_index >= %s
                    )
                ORDER BY started_at
                LIMIT 1
                """,
                (thread_id, thread_id, from_turn_index),
            )
            row = await cur.fetchone()
            return dict(row) if row else None


async def count_open_runs_for_thread(thread_id: str, conn=None) -> int:
    """Every live run on the thread — the full-delete case, where the cascade
    reaches all of them regardless of which response dispatched them."""
    async with _ledger_connection(conn) as conn:
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(
                """
                SELECT COUNT(*) FROM subagent_runs
                WHERE thread_id = %s AND status = 'in_progress'
                """,
                (thread_id,),
            )
            return (await cur.fetchone())[0]


async def list_thread_tasks(thread_ids: list[str]) -> List[Dict[str, Any]]:
    """Every task of the given threads with its latest run, oldest first.
    ``borrowed`` marks a task whose latest run is one a fork carried, its
    history read in the thread that holds it (``forks.tasks``)."""
    if not thread_ids:
        return []
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT t.thread_id, t.task_id, t.description, t.subagent_type,
                       t.created_at, r.task_run_id AS latest_run_id, r.status,
                       r.launch_tool_call_id, r.final_checkpoint_id, r.finalized_at,
                       EXISTS (
                           SELECT 1
                           FROM jsonb_array_elements(
                               COALESCE(c.metadata->'fork'->'borrow'->'task_lanes', '[]'::jsonb)
                           ) lane
                           WHERE lane->>'task_id' = t.task_id
                             AND lane->'runs' ? r.task_run_id::text
                       ) AS borrowed
                FROM subagent_tasks t
                LEFT JOIN subagent_runs r ON r.task_run_id = t.latest_run_id
                LEFT JOIN conversation_threads c ON c.conversation_thread_id = t.thread_id
                WHERE t.thread_id = ANY(%s::uuid[])
                ORDER BY t.created_at
                """,
                (list(thread_ids),),
            )
            return [dict(row) for row in await cur.fetchall()]


async def list_reporting_tasks(
    thread_id: str, *, since: Optional[datetime] = None, task_id: Optional[str] = None
) -> List[Dict[str, Any]]:
    """A thread's tasks, each with its latest run, oldest first: by
    ``task_id`` that one task whatever drives it; otherwise those that report
    back to the thread, still running or ended at or after ``since``.

    A workflow's own children have no parent run (they report to their
    driver, never to the thread), so a listing leaves them out."""
    thread_id = normalize_uuid(thread_id)
    if thread_id is None:
        return []
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT t.task_id, t.description, t.subagent_type, r.task_run_id,
                       r.status, r.started_at, r.finalized_at, r.result_delivered_at,
                       r.failure->>'error_type' AS error_type
                FROM subagent_tasks t
                JOIN subagent_runs r ON r.task_run_id = t.latest_run_id
                WHERE t.thread_id = %(thread)s
                  AND (%(task)s::text IS NULL OR t.task_id = %(task)s::text)
                  AND (%(task)s::text IS NOT NULL OR r.parent_run_id IS NOT NULL)
                  AND (%(since)s::timestamptz IS NULL OR r.status = 'in_progress'
                       OR COALESCE(r.finalized_at, r.started_at) >= %(since)s::timestamptz)
                ORDER BY r.started_at
                """,
                {"thread": thread_id, "task": task_id, "since": since},
            )
            return [dict(r) for r in await cur.fetchall()]


async def get_task(thread_id: str, task_id: str) -> Optional[Dict[str, Any]]:
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT * FROM subagent_tasks
                WHERE thread_id = %s AND task_id = %s
                """,
                (thread_id, task_id),
            )
            row = await cur.fetchone()
            return dict(row) if row else None


