"""Per-thread subagent run coordinator — the injected `run_ledger` port.

Server-side coordinator the background-subagent middleware calls through the
registry (`registry.run_ledger`, same injection pattern as
`result_resolver`). The SQL layer (database/runs/subagent_runs.py) is the
ledger; this owns what it doesn't: predecessor resolution for resume chains,
the v2 per-run stream's lane_open/run_end anchors (STREAM_CONTRACT_V2.md),
and the best-effort final checkpoint pin. Admission failures surface as
TaskRunRejected (defined next to the registry so harness code can catch it
without importing server modules).
"""

import json
import logging
import uuid
from datetime import datetime
from typing import Any, Dict, Optional

from harness.agent.middleware.background_subagent.registry import TaskRunRejected
from harness.config.agent import RunModel

from src.server.contracts.run_times import epoch_ms
from harness.agent.wire import REPORT_BACK_STATUSES
from src.server.contracts.status import TaskStopOutcome
from src.server.database import replay_facts as facts_db
from src.server.database.runs import subagent_runs as sr_db

logger = logging.getLogger(__name__)


def v2_stream_key(thread_id: str, task_run_id: str) -> str:
    """Immutable per-run stream: `subagent:stream:{thread}:{task_run_id}`.

    Shares the v1 prefix but cannot collide — v1 keys end in the 6-char
    task_id, v2 in a UUID. A resume creates a new run and a new stream;
    nothing resets or re-incarnates a key readers may hold cursors into.
    """
    return f"subagent:stream:{thread_id}:{task_run_id}"


def _run_end_payload(outcome: str, finalized_at: Optional[datetime]) -> Dict[str, Any]:
    """``run_end``'s payload: the outcome, and when the CAS settled the run
    (``finished``, epoch ms), so a live card ends its run where the ledger
    did rather than whenever the frame reached it."""
    payload: Dict[str, Any] = {"outcome": outcome}
    if finalized_at is not None:
        payload["finished"] = epoch_ms(finalized_at)
    return payload


def _refresh_launching_turn(thread_id: Any, parent_run_id: Any) -> None:
    """Re-project the turn that launched a run, whose stored replay was keyed
    on the run as it was. A run with no parent launched no turn."""
    if not parent_run_id:
        return
    try:
        from src.server.services.history.replay.refresh import (
            schedule_replay_refresh,
        )

        schedule_replay_refresh(str(thread_id), str(parent_run_id))
    except Exception:
        pass


async def record_lane_images(
    thread_id: str, response_id: str, task_id: str, images: Dict[str, str]
) -> bool:
    """Record a lane's captured images on the runs the turn launched for it,
    then re-project that turn, whose stored lines were keyed on the facts
    before these. False when it launched none, as for a workflow's child.

    Raises on a failed write: once the archive retires the lane's capture
    stream, this map is the only record of where its images went.
    """
    recorded = await facts_db.append_lane_images(
        thread_id, response_id, task_id, images
    )
    if recorded:
        _refresh_launching_turn(thread_id, response_id)
    return recorded


class SubagentRunCoordinator:
    """Admission-authoritative task-run coordination for one thread."""

    def __init__(self, thread_id: str) -> None:
        self.thread_id = thread_id

    # ---------------------------------------------------------------- start

    async def start_task_run(
        self,
        *,
        task_id: str,
        cause: str,
        description: str = "",
        subagent_type: str = "general-purpose",
        parent_run_id: Optional[str] = None,
        launch_tool_call_id: Optional[str] = None,
        model: Optional[RunModel] = None,
        claude_code: bool = False,
        stored_token: bool = False,
        claude_code_model: Optional[str] = None,
        cli_computer: Optional[str] = None,
        spending_run_id: Optional[str] = None,
        model_override: Optional[str] = None,
        effort_override: Optional[str] = None,
    ) -> str:
        """Bear the run row (in_progress) and open its v2 stream; returns the
        new task_run_id. ``model`` is the model and level the run will use,
        its launcher's included; the row and ``lane_open`` both carry it, so
        a live card and a replayed one agree. ``model_override`` is
        the catalog name its Task named in place of its subagent's own, which
        the row keeps for a resume that names none, the subagent's own
        model included, so the resume stays on it once that moves;
        ``effort_override``, the level it named, is kept likewise. A run on Claude Code
        (``claude_code``) is refused once the computer that runs its CLI runs
        as many as it may (``hosted.cli_cap``): the own computer
        ``cli_computer`` where one runs it for a workspace on another, which
        the row names, else the thread's; and while the Claude plan it would
        sign in on there is used up for ``claude_code_model``, the model its
        CLI runs (``subagent_plan_refusal``). ``spending_run_id`` is the turn
        that launched it, whose sender the row names
        (``subagent_runs.start_task_run``).

        Called under the task's namespace guard, BEFORE the writer spawns.
        Any constraint conflict raises TaskRunRejected — the spawn/resume
        must not proceed; a ledger that tolerates conflicting writers is
        worse than none. Infra failures raise too (fail closed): a run we
        cannot record is a run we do not start.
        """
        task_run_id = str(uuid.uuid4())
        predecessor_run_id: Optional[str] = None
        start_checkpoint_id: Optional[str] = None

        if cause == "resume":
            pred = await self.get_latest_run(task_id)
            if pred is not None:
                predecessor_run_id = str(pred["task_run_id"])
                # Run N+1's start pin = run N's final pin — this is what
                # partitions namespace-wide private channels across
                # resumes without a checkpointer read at spawn time.
                start_checkpoint_id = pred.get("final_checkpoint_id")
            # pred is None for a pre-ledger task resumed after the ledger
            # shipped: the upsert adopts it with an unchained first run.

        from src.config.settings import HOST_MODE
        from src.server.services.claude_code.hosted import cli_host

        computer = await cli_host(self.thread_id, cli_computer) if claude_code else None
        if computer is not None and claude_code_model:
            from src.server.services.llm.claude_code import subagent_plan_refusal

            # A replay of a Task call that already started its run is told
            # so below (``DuplicateLaunchError``), not that it never started.
            if (refusal := await subagent_plan_refusal(computer, claude_code_model, stored_token)) and not (
                parent_run_id
                and launch_tool_call_id
                and await sr_db.find_run_by_launch_call(parent_run_id, launch_tool_call_id)
            ):
                raise TaskRunRejected(refusal, whole=True)

        try:
            run_row = await sr_db.start_task_run(
                task_run_id=task_run_id,
                thread_id=self.thread_id,
                task_id=task_id,
                cause=cause,
                description=description,
                subagent_type=subagent_type,
                parent_run_id=parent_run_id,
                launch_tool_call_id=launch_tool_call_id,
                predecessor_run_id=predecessor_run_id,
                start_checkpoint_id=start_checkpoint_id,
                model=model,
                claude_code=claude_code,
                stored_token=claude_code and stored_token and HOST_MODE == "platform",
                cli_cap=self._cli_cap(computer),
                cli_computer=cli_computer if claude_code else None,
                spending_run_id=spending_run_id,
                model_override=model_override,
                effort_override=effort_override,
            )
        except sr_db.ClaudeCodeCapError as e:
            from src.server.services.claude_code.hosted import cli_cap_refusal

            raise TaskRunRejected(cli_cap_refusal(e.cap, alone=e.alone), busy=not e.alone, final=e.alone) from e
        except sr_db.DuplicateLaunchError as e:
            raise TaskRunRejected(
                f"this Task call already spawned run "
                f"{e.existing_run.get('task_run_id')} (checkpoint re-execution)",
                existing=e.existing_run,
            ) from e
        except sr_db.TaskRunSlotBusyError as e:
            raise TaskRunRejected(
                f"task {task_id} already has a live run "
                f"({(e.active_run or {}).get('task_run_id', 'unknown')})",
                existing=e.active_run,
            ) from e
        except sr_db.PredecessorClaimedError as e:
            raise TaskRunRejected(
                f"task {task_id} was already resumed "
                f"(run {(e.successor or {}).get('task_run_id', 'unknown')})",
                existing=e.successor,
            ) from e

        try:
            await self._append_v2_frame(
                task_run_id,
                lane=f"task:{task_id}",
                frame_type="lane_open",
                payload={
                    "task_run_id": task_run_id,
                    "task_id": task_id,
                    "cause": cause,
                    "launch_tool_call_id": launch_tool_call_id,
                    "description": description,
                    "subagent_type": subagent_type,
                    **({"model": model} if model else {}),
                },
                required=True,
            )
        except Exception as e:
            # An anchorless stream must not start: without lane_open no
            # reader can causally order this run. Settle the just-born row
            # here rather than strand it for the scanner to reap.
            try:
                await sr_db.finalize_task_run_idempotent(
                    task_run_id=task_run_id,
                    status="error",
                    failure={
                        "error": f"lane_open append failed: {e}",
                        "error_type": "transport_lost",
                    },
                    final_checkpoint_id=None,
                )
            except Exception:
                logger.warning(
                    f"[subagent_coordinator] could not settle run {task_run_id} "
                    f"after lane_open failure; scanner will reap it",
                    exc_info=True,
                )
            else:
                # That error settle enqueued a report-back, but the rejection
                # below becomes the launching call's own reply — and a reply
                # handing the agent a run's terminal fate IS the delivery
                # (background_subagent.tools holds the same contract).
                # Unstamped, the executor still believes a notification is
                # owed and opens a synthetic turn to re-announce a launch
                # failure the agent was handed synchronously.
                await self._mark_delivered_quietly(task_run_id)
            raise TaskRunRejected(
                "subagent event transport unavailable (lane_open failed)"
            ) from e

        # Push-style discovery: lane_open lives inside the stream it
        # announces, so attached consumers learn of the run here. Best
        # effort — ledger reconciliation is the backstop.
        from src.server.services.thread_control_stream import (
            announce_task_run_started,
        )

        await announce_task_run_started(
            self.thread_id,
            task_run_id=task_run_id,
            task_id=task_id,
            cause=cause,
            parent_run_id=parent_run_id,
        )
        return str(run_row["task_run_id"])

    @staticmethod
    def _cli_cap(computer: Optional[Dict[str, Any]]) -> Optional[tuple[str, int]]:
        """The computer that runs the run's CLI and how many Claude Code CLIs
        it runs at once; None where it has none or its size is unknown."""
        from src.server.services.claude_code.hosted import cli_cap

        cap = cli_cap(computer) if computer is not None else None
        return (str(computer["computer_id"]), cap) if cap is not None else None

    async def _mark_delivered_quietly(self, task_run_id: str) -> None:
        """Stamp the delivery, never failing the caller for it.

        A missed stamp costs one redundant notification; raising here would
        cost the launch failure its own reply.
        """
        try:
            await sr_db.mark_result_delivered(task_run_id)
        except Exception:
            logger.warning(
                f"[subagent_coordinator] could not stamp delivery for run "
                f"{task_run_id}; a redundant report-back may follow",
                exc_info=True,
            )

    # ------------------------------------------------------------- finalize

    async def finalize_task_run(
        self,
        task_run_id: str,
        status: str,
        *,
        task_id: Optional[str] = None,
        failure: Optional[Dict[str, Any]] = None,
        defer_run_end: bool = False,
    ) -> Dict[str, Any]:
        """One CAS to terminal, then the cursor-bearing run_end append
        (commit-then-signal). Idempotent: losing the CAS returns the
        survivor row and appends nothing.

        ``defer_run_end=True`` is for the run wrapper, whose steering sweep
        must land between the CAS and run_end — it appends via
        ``append_run_end`` after the sweep. Recovery paths keep the default
        immediate append (they have no sweep)."""
        final_checkpoint_id = (
            await self._read_task_checkpoint_tip(task_id) if task_id else None
        )
        if task_id:
            # Ahead of the settle in the CAS, which would take a row this
            # run held, and whose message it checkpointed, as unread.
            from src.server.services.report_back.steer import (
                confirm_checkpointed_task_holds,
            )

            await confirm_checkpointed_task_holds(
                self.thread_id, task_id, task_run_id
            )
        result = await sr_db.finalize_task_run_idempotent(
            task_run_id=task_run_id,
            status=status,
            failure=failure,
            final_checkpoint_id=final_checkpoint_id,
        )
        if result["applied"]:
            run = result["run"]
            # In the background, not awaited: the export may still be running,
            # or folded into one already under way, when the report-back wakes
            # the parent, so the transcript it reads for this task can lag the
            # run's last word.
            try:
                from src.server.services.transcripts import schedule_thread_export

                schedule_thread_export(self.thread_id)
            except Exception:
                pass
            # The last writer of an archived thread's scratchpad may be this
            # task, outliving the turn that dispatched it.
            try:
                from src.server.services.workspace_manager import prune_if_archived_soon

                prune_if_archived_soon(self.thread_id)
            except Exception:
                pass
            # The launching turn's replay could not be stored while this run
            # still wrote; now it can.
            _refresh_launching_turn(self.thread_id, run.get("parent_run_id"))
            # Search finds what a task reported after its turn ended.
            try:
                from src.server.services.search.tasks import schedule_task_search_index

                schedule_task_search_index(self.thread_id)
            except Exception:
                pass
            if not defer_run_end:
                await self._append_v2_frame(
                    task_run_id,
                    lane=f"task:{run['task_id']}",
                    frame_type="run_end",
                    payload=_run_end_payload(run["status"], run.get("finalized_at")),
                    terminal=True,
                )
            if run["status"] in REPORT_BACK_STATUSES and run.get("parent_run_id"):
                # The report-back job committed with the CAS; wake the
                # drainer so a tail completion notifies promptly instead of
                # riding the poll interval. Best-effort — the job is durable.
                try:
                    from src.server.ports.outbox import nudge

                    nudge()
                except Exception:
                    pass
        return result

    async def append_run_end(
        self,
        task_run_id: str,
        *,
        task_id: str,
        outcome: str,
        finalized_at: datetime,
    ) -> None:
        """Cursor-bearing terminal frame for the wrapper's deferred path —
        appended after the run's steering_returned frames so they precede it
        and nothing follows it. Idempotent by last-frame
        inspection, so it is safe to race a recovery finalizer.
        ``finalized_at`` is the settling row's, from the CAS."""
        try:
            from src.utils.cache.redis_cache import get_cache_client

            cache = get_cache_client()
            if not (getattr(cache, "enabled", False) and cache.client):
                return
            key = v2_stream_key(self.thread_id, task_run_id)
            last = await cache.client.xrevrange(key, count=1)
            if last and last[0][1].get(b"type") == b"run_end":
                return
        except Exception:
            # An unreadable tail falls through to the append: a duplicate
            # run_end is inert (readers close on the first), a missing one
            # costs every reader the reconciliation backstop.
            logger.warning(
                f"[subagent_coordinator] run_end idempotence read failed for "
                f"task_run={task_run_id}; appending anyway",
                exc_info=True,
            )
        await self._append_v2_frame(
            task_run_id,
            lane=f"task:{task_id}",
            frame_type="run_end",
            payload=_run_end_payload(outcome, finalized_at),
            terminal=True,
        )

    async def mark_result_delivered(self, task_run_id: str) -> bool:
        """Boundary adapter: harness consumers reach the ledger only
        through this injected port, never via server DB imports."""
        return await sr_db.mark_result_delivered(task_run_id)

    async def carry_task_lane(self, task_id: str, fence: Any = None) -> None:
        """Boundary adapter: before a resume, write the lane of a task this
        thread carries from the chat it was forked from into the thread
        (``forks.tasks``), through ``fence``, the run's namespace owner
        holding the task's fence. Raises ``TaskRunRejected`` when that lane
        is gone, so the task cannot go on here."""
        from src.server.services.forks.tasks import LANE_GONE, LaneGone, carry_task_lane

        try:
            await carry_task_lane(self.thread_id, task_id, fence)
        except LaneGone:
            raise TaskRunRejected(LANE_GONE, final=True) from None

    async def carried_task(self, task_id: str) -> Optional[Dict[str, Any]]:
        """The ledger row of a task this thread carries without its lane, for
        a resume after a restart to rebuild the task from: the lane's
        checkpoints it would read that from are not in this thread."""
        from src.server.services.forks.tasks import carried_lane

        if await carried_lane(self.thread_id, task_id) is None:
            return None
        return await sr_db.get_task(self.thread_id, task_id)

    async def get_latest_run(self, task_id: str) -> Optional[Dict[str, Any]]:
        """Latest-chain run row for a task, or None (pre-ledger/unknown).

        The duck-typed read TaskOutput uses to answer honestly about a task
        with no live registry entry — running elsewhere, failed, cancelled,
        or completed-with-archive.
        """
        task_row = await sr_db.get_task(self.thread_id, task_id)
        latest = task_row.get("latest_run_id") if task_row else None
        if latest is None:
            return None
        return await sr_db.get_task_run(str(latest))

    async def list_open_workflow_runs(self) -> list[Dict[str, Any]]:
        """This thread's open workflow-kind runs across ALL workers — the
        admission authority for RunWorkflow's per-thread cap (boundary
        adapter for the injected port; the local registry is a per-process
        view and undercounts)."""
        return await sr_db.list_open_workflow_runs_for_thread(self.thread_id)

    async def request_task_run_cancel(self, task_run_id: str) -> Dict[str, Any]:
        """Durable cancel intent, thread-scoped (boundary adapter — binds
        this thread's id for harness consumers of the injected port).
        Stamped before the local writer is signalled so a worker that dies
        mid-unwind recovers as `cancelled`, not `worker_lost`. Idempotent; a
        row that settled first makes this a no-op (terminal is immutable)."""
        return await sr_db.request_task_run_cancel(
            task_run_id, thread_id=self.thread_id
        )

    async def stop_task_for_agent(self, task_id: str, *, wait: bool) -> TaskStopOutcome:
        """The main agent's stop of one of this thread's tasks (boundary
        adapter for ``Task(action="stop")``; ``stop_subagent_task_for_agent``
        owns it)."""
        from src.server.services.cancel_dispatch import stop_subagent_task_for_agent

        return await stop_subagent_task_for_agent(self.thread_id, task_id, wait=wait)

    # ------------------------------------------------------------- internals

    async def _read_task_checkpoint_tip(self, task_id: str) -> Optional[str]:
        """Best-effort final pin: the task namespace's checkpoint tip."""
        try:
            from src.server import runtime

            saver = runtime.checkpointer
            if saver is None:
                return None
            cp = await saver.aget_tuple(
                {
                    "configurable": {
                        "thread_id": self.thread_id,
                        "checkpoint_ns": f"task:{task_id}",
                    }
                }
            )
            if cp is not None:
                return cp.config["configurable"].get("checkpoint_id")
        except Exception:
            logger.warning(
                f"[subagent_coordinator] checkpoint tip read failed for "
                f"task={task_id} thread={self.thread_id}",
                exc_info=True,
            )
        return None

    async def _append_v2_frame(
        self,
        task_run_id: str,
        *,
        lane: str,
        frame_type: str,
        payload: Dict[str, Any],
        terminal: bool = False,
        required: bool = False,
    ) -> None:
        """Contract-grade v2 append (STREAM_CONTRACT_V2.md): active streams
        carry no TTL — the attach-grace clock starts only at a terminal
        append. ``required`` propagates failure to the caller (lane_open:
        an anchorless stream must not start); other frames stay best-effort
        with the ledger row as the durable truth. seq is the XADD id.
        """
        try:
            from src.config.settings import get_redis_ttl_workflow_events
            from src.utils.cache.redis_cache import get_cache_client

            cache = get_cache_client()
            if not (getattr(cache, "enabled", False) and cache.client):
                # No Redis, no stream transport contract — a no-cache
                # deployment runs tasks without streams, so even required
                # frames are skipped rather than refused.
                return
            key = v2_stream_key(self.thread_id, task_run_id)
            from src.config.settings import get_max_stored_messages_per_agent

            await cache.client.xadd(
                key,
                {
                    b"run_id": task_run_id.encode(),
                    b"lane": lane.encode(),
                    b"type": frame_type.encode(),
                    b"payload": json.dumps(
                        payload, ensure_ascii=False, default=str
                    ).encode(),
                },
                # Same 2x MAXLEN backstop the content spill applies — the
                # spill's quota circuit fires long before trim could bite.
                maxlen=get_max_stored_messages_per_agent() * 2,
                approximate=True,
            )
            if terminal:
                # Set-if-absent: never resurrect the shorter post-collection
                # retention window the collector may already have applied.
                await cache.client.expire(
                    key, get_redis_ttl_workflow_events(), nx=True
                )
        except Exception:
            if required:
                raise
            logger.warning(
                f"[subagent_coordinator] v2 {frame_type} append failed for "
                f"task_run={task_run_id}",
                exc_info=True,
            )
