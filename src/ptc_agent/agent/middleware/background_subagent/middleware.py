"""Background subagent execution middleware.

This middleware intercepts 'Task' tool calls and spawns them in the background,
allowing the main agent to continue working without blocking.
"""

import asyncio
import time
from dataclasses import replace
from collections.abc import Awaitable, Callable, Collection, Mapping
from typing import TYPE_CHECKING, Any

import structlog
from langchain.agents.middleware import AgentMiddleware
from langchain_core.messages import ToolMessage
from langgraph.prebuilt.tool_node import ToolCallRequest
from langgraph.types import Command

from ptc_agent.agent.middleware.background_subagent.registry import (
    BackgroundTask,
    BackgroundTaskRegistry,
    TaskRunRejected,
)
from ptc_agent.agent.middleware.background_subagent.task import task_not_found
from ptc_agent.agent.middleware.background_subagent.spawn import (
    NamespaceUnfenced,
    RunLedgerUnavailable,
    TaskRunRefused,
)
from ptc_agent.agent.middleware.background_subagent.tools import (
    create_task_output_tool,
)
from ptc_agent.agent.middleware.background_subagent import (
    run_executor,
    task_actions,
)
from ptc_agent.config.agent import RunOn, TaskModelResolver

#: Why a resume on Claude Code is refused for a task another model last
#: answered (a pin that ran on the turn's model then), as the refusal reads
#: after "could not start <task>".
OTHER_MODEL_TASK_REFUSAL = (
    "another model wrote its last reply, which Claude Code's session does not hold. "
    "To go on with it on Claude Code, launch a new task and give it the task's assignment "
    "and what it found so far, since the new task starts with none of it"
)

if TYPE_CHECKING:
    pass


# Re-exported for compatibility: every consumer historically imported these
# ContextVars from this module, and identity must be preserved.
from ptc_agent.agent.middleware.background_subagent.context import (  # noqa: E402, F401
    current_background_agent_id,
    current_background_token_tracker,
    current_background_tool_call_id,
    steer_resume_for,
)

logger = structlog.get_logger(__name__)


class BackgroundSubagentMiddleware(AgentMiddleware):
    """Intercepts Task tool calls and spawns them as background asyncio tasks.

    Returns an immediate pseudo-result to the main agent so it can continue
    working while subagents execute. The BackgroundSubagentOrchestrator
    collects pending results after the main agent finishes and re-invokes
    it for synthesis.
    """

    def __init__(
        self,
        timeout: float = 60.0,
        *,
        subagent_types: Collection[str],
        enabled: bool = True,
        registry: BackgroundTaskRegistry | None = None,
        checkpointer: Any | None = None,
        namespace_owner: Any | None = None,
        run_on: Mapping[str, RunOn] | None = None,
        task_models: TaskModelResolver | None = None,
    ) -> None:
        """
        Args:
            subagent_types: The Task tool's roster. A launch of any other
                type runs in place, where the Task tool refuses it.
            checkpointer: LangGraph checkpointer used to hydrate tasks from stored
                state when the in-memory registry loses them (e.g. server restart).
            namespace_owner: optional writer fence for task checkpoint namespaces
                (``acquire_task_ns(task_id) -> bool`` / ``release_task_ns``, e.g.
                the run's WriterGuard). None = single-writer deployment; spawn and
                resume skip the fence.
            run_on: what each subagent type's runs are admitted on, for a
                type that runs a model other than the main agent's or runs
                on Claude Code; any other type's on none of that.
            task_models: resolves the model a Task names for that task,
                gated as the turn's own model was; None refuses the argument.
        """
        super().__init__()
        self.registry = registry or BackgroundTaskRegistry()
        self.timeout = timeout
        self.enabled = enabled
        self.checkpointer = checkpointer
        self.namespace_owner = namespace_owner
        self.subagent_types = frozenset(subagent_types)
        self.run_on = dict(run_on or {})
        self.task_models = task_models
        # Task ids with a resume mid-flight: the liveness check and the
        # writer spawn are separated by awaits, so two parallel resume calls
        # in one model step could otherwise both pass and double-spawn (the
        # per-session namespace fence is deliberately idempotent for one
        # run and cannot arbitrate between coroutines sharing it).
        self._resume_claims: set[str] = set()

        # Create native tools for this middleware
        # These allow the main agent to wait for and check on background tasks
        self.tools = [
            create_task_output_tool(self),
        ]

    def wrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], ToolMessage | Command],
    ) -> ToolMessage | Command:
        """Sync path: no background spawn, falls back to blocking execution."""
        return handler(request)

    async def _admit_followup(
        self, task: "BackgroundTask", prompt: str, *, input_id: str | None = None
    ) -> tuple[str, str | None]:
        """Send the main agent's follow-up into the task's live run through
        the server's outbox, marked Send now: a command the subagent waits on
        is set aside, still running, for it to read the follow-up, however
        busy the command is. ``("accepted", input_id)``, ``("not_running",
        status)`` when the run ended or was stopped first (``status`` is its
        ledger status, when known), or ``("unavailable", None)``."""
        inbox = self.registry.report_inbox
        admit = getattr(inbox, "admit_task", None)
        if admit is None or not task.task_run_id:
            return "unavailable", None
        try:
            result = await admit(
                thread_id=self.registry.thread_id or "",
                task_id=task.task_id,
                task_run_id=task.task_run_id,
                content=prompt,
                sender="agent",
                input_id=input_id,
                send_now=True,
            )
        except Exception as e:
            logger.error(
                "Failed to send follow-up", task_id=task.task_id, error=str(e)
            )
            return "unavailable", None
        if result.get("state") in ("accepted", "duplicate"):
            return "accepted", result.get("input_id")
        status = None
        ledger = getattr(self.registry, "run_ledger", None)
        if ledger is not None:
            try:
                row = await ledger.get_latest_run(task.task_id)
                status = (row or {}).get("status")
            except Exception:
                status = None
        # Still in progress means its stop is stamped: no steer gets in.
        return "not_running", "cancelled" if status == "in_progress" else status

    async def _acquire_task_ns(self, task_id: str) -> bool:
        """Fail-closed wrapper around the namespace fence: an acquire error
        refuses the namespace rather than admitting an unfenced writer."""
        try:
            return bool(await self.namespace_owner.acquire_task_ns(task_id))
        except Exception:
            logger.warning(
                "task-ns acquire raised; refusing", task_id=task_id, exc_info=True
            )
            return False

    async def _release_task_ns(self, task_id: str) -> None:
        """Best-effort fence release for admission/setup failure paths — no
        writer will spawn, so the namespace must not stay held."""
        if self.namespace_owner is None:
            return
        try:
            await self.namespace_owner.release_task_ns(task_id)
        except Exception:
            logger.warning(
                "task-ns release failed on admission abort",
                task_id=task_id,
                exc_info=True,
            )

    async def admit_task_run(
        self,
        task: BackgroundTask,
        *,
        cause: str,
        description: str,
        launch_tool_call_id: str,
        parent_run_id: str | None,
        acquire_fence: bool = True,
    ) -> str:
        """Fence the task's namespace and bear its ledger row — everything an
        execution owes before its first spawn side effect. Returns the
        task_run_id ("" when no ledger is injected).

        Refusal raises ``TaskRunRefused`` holding nothing: a run we cannot
        fence or record is a run we do not start, and the fence is released on
        the way out so no writer is stranded behind it. ``acquire_fence=False``
        is for a caller already holding it for its own arbitration (resume).
        The run is admitted on the model its Task named (``runs_on``), else
        on its type's, and records what the Task asked for (``ask``).
        """
        if acquire_fence and self.namespace_owner is not None:
            if not await self._acquire_task_ns(task.task_id):
                # A fresh task_id is practically uncontended, so this is the
                # fence itself being unusable (guard session dead) — refuse
                # rather than spawn an unfenced writer.
                raise NamespaceUnfenced(
                    "its checkpoint namespace could not be fenced. Try again"
                )

        run_on = (
            task.runs_on.run_on
            if task.runs_on is not None
            else self.run_on.get(task.subagent_type, RunOn())
        )
        if task.ask is not None:
            run_on = replace(run_on, ask=task.ask)
        ledger = getattr(self.registry, "run_ledger", None)
        if cause == "resume" and ledger is not None:
            # A task a forked chat carries runs on from its lane at the
            # carried runs' end, written here before anything reads the lane,
            # through the fence this run holds on it.
            await self._through_ledger(
                task, cause, ledger.carry_task_lane(task.task_id, self.namespace_owner)
            )
        if (
            cause == "resume"
            and run_on.claude_code is not None
            and await self._another_model_answered(task)
        ):
            await self._release_task_ns(task.task_id)
            raise TaskRunRefused(OTHER_MODEL_TASK_REFUSAL, final=True)

        if ledger is None:
            return ""
        return await self._through_ledger(
            task,
            cause,
            ledger.start_task_run(
                task_id=task.task_id,
                cause=cause,
                description=description,
                subagent_type=task.subagent_type,
                parent_run_id=parent_run_id,
                launch_tool_call_id=launch_tool_call_id,
                **run_on.admission_kwargs(),
                # The turn the run is spent for: the one resuming it, else the
                # one that launched it, which a workflow's child (no parent)
                # carries too.
                spending_run_id=parent_run_id or task.spawned_run_id,
            ),
        )

    async def _through_ledger(self, task: BackgroundTask, cause: str, call: Awaitable[Any]) -> Any:
        """``call``'s answer, or the run refused with its fence released when
        the ledger refuses it or cannot answer."""
        try:
            return await call
        except TaskRunRejected as e:
            logger.warning(
                "task-run admission rejected",
                task_id=task.task_id,
                cause=cause,
                reason=e.reason,
            )
            await self._release_task_ns(task.task_id)
            raise TaskRunRefused(e.reason, busy=e.busy, whole=e.whole, final=e.final) from e
        except Exception as e:
            logger.error(
                "task-run ledger unavailable; refusing spawn",
                task_id=task.task_id,
                cause=cause,
                exc_info=True,
            )
            await self._release_task_ns(task.task_id)
            raise RunLedgerUnavailable("its run could not be recorded. Try again") from e

    async def _another_model_answered(self, task: BackgroundTask) -> bool:
        """Whether another model wrote the task's last reply, which a Claude
        Code run of it would fail on (``another_model_replied_last``), read
        off its replayed history. A failed read leaves that to the run."""
        from ptc_agent.agent.main_state import MainAgentState
        from ptc_agent.agent.middleware.background_subagent.workflow.ui_snapshot import (
            task_namespace_graph,
        )
        from src.llms.claude_code import another_model_replied_last

        if not self.checkpointer or not self.registry.thread_id:
            return False
        try:
            # A no-op graph that replays the namespace, whose messages are a
            # delta channel a raw checkpoint read does not materialize. Built
            # per read: one kept per saver would keep each run's saver alive.
            graph = task_namespace_graph(MainAgentState, self.checkpointer)
            state = await graph.aget_state(
                {
                    "configurable": {
                        "thread_id": self.registry.thread_id,
                        "checkpoint_ns": f"task:{task.task_id}",
                    }
                }
            )
        except Exception:
            logger.warning(
                "task history read failed", task_id=task.task_id, exc_info=True
            )
            return False
        return another_model_replied_last((state.values or {}).get("messages") or [])

    async def _abort_admitted_run(self, task: BackgroundTask, exc: Exception) -> None:
        """Post-INSERT setup failure: settle the just-born row as error
        through the owner terminal pipeline — an admitted run either spawns
        or terminates, it never strands in_progress. Going through
        ``_settle_terminal_run`` (not a bare ledger finalize) also writes the
        terminal meta and stamps stream retention, so the aborted run's spill
        keys expire instead of leaking without a TTL."""
        await run_executor._settle_terminal_run(
            task,
            ledger_status="error",
            ledger_failure={
                "error": f"setup failed before spawn: {exc}",
                "error_type": type(exc).__name__,
            },
            registry=self.registry,
            namespace_owner=self.namespace_owner,
        )
        # An error settle owes a report-back, but this failure is already on
        # its way to the agent as the launching call's own reply — the same
        # "a reply that hands the agent a terminal fate IS the delivery" rule
        # TaskOutput follows. Without the stamp the executor opens a synthetic
        # turn to announce a failure the agent was handed synchronously.
        await self.registry.mark_result_delivered(task)

    async def _finalize_cancelled_before_spawn(self, task: BackgroundTask) -> None:
        """A stop won the publish race: the admitted run never spawned (or
        its writer was cancelled before its first tick). Settle through the
        same owner terminal pipeline as a real writer — an abbreviated
        finalize would skip the steering sweep (acknowledged input lost
        before run_end), append run_end onto a torn stream, and leave the
        opener's stream without its sentinel/retention stamp."""
        await run_executor._settle_terminal_run(
            task,
            ledger_status="cancelled",
            ledger_failure=None,
            registry=self.registry,
            namespace_owner=self.namespace_owner,
        )

    async def _append_run_opener(self, task: BackgroundTask, prompt: str) -> None:
        """First stream entry of a run's epoch: the instruction that launched
        it (spawn and resume alike) — the live counterpart of the checkpointed
        run-boundary HumanMessage, so live and replay share one transcript
        shape. A resume for messages the last run never read opens with them
        as delivered steers instead, as replay does. Best-effort: the run
        proceeds without it."""
        resumed = steer_resume_for(task.task_id)
        if resumed is not None:
            event = {
                "event": "steering_delivered",
                "data": {"agent": f"task:{task.task_id}", **resumed},
            }
        else:
            event = {
                "event": "user_message",
                "data": {
                    "agent": f"task:{task.task_id}",
                    "role": "user",
                    "content": prompt,
                },
            }
        try:
            await self.registry.append_captured_event(
                task.tool_call_id, {**event, "ts": time.time()}
            )
        except Exception:
            logger.warning(
                "run-opener user_message append failed",
                task_id=task.task_id,
                exc_info=True,
            )

    async def _reset_task_for_resume(
        self,
        task: BackgroundTask,
        *,
        task_run_id: str | None,
        spawned_run_id: str | None,
    ) -> None:
        """Reset a completed task's state so it can be re-run as the round
        ``task_run_id`` of run ``spawned_run_id``.

        Steal-then-delete ordering is load-bearing: the collector claim is
        cleared (and registry membership restored) BEFORE the awaited Redis
        deletes, so an in-flight collector pass can't pass its ownership
        fence mid-reset — evicting the entry, nulling the new writer's
        handles, or claiming the resumed round's result under the prior
        round's response id. The deletes then clear the event keys so the
        resumed run starts fresh (the seq counter resets to 0; leftovers
        would collide on replay), serialized on ``redis_spill_lock`` so a
        stale cleanup delete can't land after them and erase round-2 data.
        """
        # Clearing the status also unseals: append_captured_event drops
        # appends while the task reads cancelled (killed streams are final),
        # and the resumed round is a fresh writer that must not inherit it.
        earlier_round = await self.registry.reclaim_for_resume(
            task, task_run_id=task_run_id, spawned_run_id=spawned_run_id
        )
        task.terminal_status = None
        # Drop the prior round's settled handles: until the publish fence
        # installs the new writer this is a STARTING task, and a stale done
        # handle would make the cancel paths misread it as a finished writer
        # awaiting its done-callback (unstampable) instead.
        task.asyncio_task = None
        task.handler_task = None
        task.result = None
        task.result_seen = False
        task.error = None
        task.stop_at = None
        # tool_usage / per_call_records are not cleared: an earlier run's
        # usage left with the reclaim, so what stays is this run's own
        # earlier round, an unstamped task's, or anything left where no biller
        # is injected, and the resumed round's completion merges into it and
        # bills them together.
        task.redis_write_failed = False
        task.sse_drain_complete = asyncio.Event()
        task.sse_consumer_count = 0
        # Billed before the new round's writer exists: that round's ledger
        # settle also settles the run this usage spent, so its row lands first.
        if earlier_round is not None:
            await self.registry.bill_usage(earlier_round)
        # The spool has to be gone BEFORE the sequence restarts at 1, and the
        # delete has to be known to have happened. A silent failure here leaves
        # the previous epoch resident under the very ids the next writer is
        # about to claim; the fenced append then finds a stream it cannot prove
        # it owns and — correctly — kills the run rather than writing into it.
        #
        # So when the delete cannot be confirmed, don't start a new epoch at
        # all: keep counting where the last one left off. The next write is
        # then an ordinary append with no destructive step to get wrong, and
        # the archive ends up a superset of this task's events rather than a
        # stream two writers disagree about.
        spool_cleared = True
        if self.registry.thread_id:
            try:
                from src.utils.cache.redis_cache import get_cache_client

                cache = get_cache_client()
                if getattr(cache, "enabled", False):
                    from .redis_stream import (
                        legacy_task_events_key,
                        task_meta_key,
                        task_stream_key,
                    )

                    async with task.redis_spill_lock:
                        # Best-effort by contract — nothing reads either key as
                        # an archive, so failing to clear them cannot corrupt a
                        # replay. They go first so a stream-delete failure does
                        # not skip them. The legacy List key is a one-release
                        # backward-compat sweep for pre-cutover workers.
                        await cache.delete(
                            task_meta_key(self.registry.thread_id, task.task_id)
                        )
                        await cache.delete(
                            legacy_task_events_key(
                                self.registry.thread_id, task.task_id
                            )
                        )
                        # Raw client, not ``cache.delete``: that helper reports
                        # a transport failure and an absent key identically, and
                        # only the former may block the epoch reset.
                        await cache.client.delete(
                            task_stream_key(self.registry.thread_id, task.task_id)
                        )
            except Exception:
                spool_cleared = False
                logger.warning(
                    "Failed to clear Redis spool on resume; continuing the "
                    "current event epoch instead of restarting it",
                    task_id=task.task_id,
                    exc_info=True,
                )
        # Two independent axes here. The COUNTERS are per-round totals — the
        # archive completeness gates weigh them against what they recover for
        # THIS round, so carrying a cumulative count into a round that only
        # appends its own events would withhold the whole archive. The
        # SEQUENCE is the stream's identity and only restarts once the old
        # epoch is proven gone; when it has to carry over, the base records
        # where this round starts so readers skip the retained epoch instead
        # of counting it as missing.
        task.captured_event_count = 0
        task.captured_event_bytes = 0
        if spool_cleared:
            task.captured_event_seq = 0
            task.captured_event_seq_base = 0
            # The quota follows the stream, like the sequence.
            task.stream_quota = None
        else:
            task.captured_event_seq_base = task.captured_event_seq
        # Reset so the LLM sees honest staleness for the resumed run, not a
        # leftover value from the prior asyncio.Task.
        task.last_updated_at = time.time()

    async def _resolve_or_error(
        self,
        target_task_id: str | None,
        parent_thread_id: str,
        tool_call_id: str,
        action_name: str | None = None,
    ) -> "BackgroundTask | ToolMessage":
        """Resolve a task by id with hydration fallback, or return a not-found ToolMessage.

        Strips whitespace from ``target_task_id`` — LLMs occasionally emit
        trailing whitespace or newlines when copying IDs from prior tool messages.

        When ``action_name`` is supplied, the "task_id required" error includes
        it for clearer output (e.g. "Error: task_id is required for 'update'
        action.").
        """
        tid = (target_task_id or "").strip()
        if not tid:
            required_msg = (
                f"Error: task_id is required for '{action_name}' action."
                if action_name
                else "Error: task_id is required."
            )
            return ToolMessage(
                content=required_msg,
                tool_call_id=tool_call_id,
                name="Task",
                status="error",
            )

        task = await self.registry.get_by_task_id(tid)
        if task is None:
            task = await self._hydrate_from_checkpoint(tid, parent_thread_id)
        if task is None:
            return ToolMessage(
                content=task_not_found(tid),
                tool_call_id=tool_call_id,
                name="Task",
                status="error",
            )
        return task

    async def _hydrate_from_checkpoint(
        self, task_id: str, parent_thread_id: str
    ) -> BackgroundTask | None:
        """Reconstruct a BackgroundTask from stored checkpoint metadata.

        Called when the in-memory registry loses a task (e.g. another worker
        owns it, or a server restart). The Redis task meta supplies routing
        identity + writer liveness: when it says "running" and a namespace
        fence is wired (multi-writer deployment), the task hydrates as LIVE
        with its real tool_call_id, so 'update' routes follow-ups to the
        steering list the remote writer actually consumes. Without a fence
        this process is the only writer, so a "running" meta is necessarily
        stale — keep the completed-shape hydration.
        Returns the task inserted into the registry, or None.
        """

        if not self.checkpointer or not parent_thread_id:
            return None
        try:
            from ptc_agent.agent.middleware.background_subagent.redis_stream import (
                read_task_meta,
            )

            meta = await read_task_meta(parent_thread_id, task_id)
            running_elsewhere = (
                self.namespace_owner is not None
                and meta is not None
                and meta.get("status") == "running"
            )

            config = {
                "configurable": {
                    "thread_id": parent_thread_id,
                    "checkpoint_ns": f"task:{task_id}",
                }
            }
            checkpoint_tuple = await self.checkpointer.aget_tuple(config)
            metadata = (
                checkpoint_tuple.metadata if checkpoint_tuple else None
            ) or {}
            if not checkpoint_tuple and not running_elsewhere:
                # A task a forked chat carries keeps its lane in the chat it
                # came from until a resume writes it here; its ledger row
                # says what it is.
                ledger = getattr(self.registry, "run_ledger", None)
                metadata = await ledger.carried_task(task_id) if ledger is not None else None
                if not metadata:
                    return None

            subagent_type = metadata.get("subagent_type") or (meta or {}).get(
                "subagent_type", "general-purpose"
            )
            description = metadata.get("description") or (meta or {}).get(
                "description", "Restored subagent"
            )

            # Reconstruct BackgroundTask and insert into registry. The run
            # fence travels with it: without task_run_id, a cross-worker
            # update would land on the legacy task-lifetime queue with
            # expected_task_run_id=null — unreclaimed by the remote run's
            # run-scoped sweep, and delivered unfenced to any later resume.
            task = BackgroundTask(
                tool_call_id=(
                    (meta or {}).get("tool_call_id") or f"hydrated-{task_id}"
                ),
                task_id=task_id,
                description=description,
                prompt=description,
                subagent_type=subagent_type,
                # A shell for a task settled on another worker: which outcome
                # it settled with isn't known here, and the ledger is what
                # TaskOutput reconciles against before reporting either way.
                terminal_status=None if running_elsewhere else "completed",
                result_seen=not running_elsewhere,
                spawned_run_id=(meta or {}).get("spawned_run_id") or None,
                task_run_id=(meta or {}).get("task_run_id") or None,
            )
            async with self.registry._lock:
                # Publish-once CAS: two concurrent resolves of one lost task
                # (parallel resume/update calls racing on the same task_id)
                # both reach here with distinct fresh objects. Letting the
                # later insert win would repoint the registry at an inert
                # duplicate while the earlier object spawns the writer —
                # drains and collectors would then see no writer and release
                # the namespace under it. First insert wins; losers adopt.
                published_tcid = self.registry._task_id_to_tool_call_id.get(
                    task_id
                )
                published = (
                    self.registry._tasks.get(published_tcid)
                    if published_tcid
                    else None
                )
                if published is not None:
                    return published
                self.registry._tasks[task.tool_call_id] = task
                self.registry._task_id_to_tool_call_id[task_id] = task.tool_call_id

            logger.info(
                "Hydrated task from checkpoint",
                task_id=task_id,
                parent_thread_id=parent_thread_id,
                subagent_type=subagent_type,
                running_elsewhere=running_elsewhere,
            )
            return task
        except Exception:
            logger.exception("Failed to hydrate from checkpoint", task_id=task_id)
            return None

    async def awrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    ) -> ToolMessage | Command:
        """Intercept Task tool calls and route them by ``action``
        (init/update/resume — see ``task_actions.handle_task_action``).
        All other tools pass through to the handler."""
        if not self.enabled or request.tool_call.get("name", "") != "Task":
            return await handler(request)
        return await task_actions.handle_task_action(self, request, handler)

    def clear_registry(self) -> None:
        """Clear the task registry; called by the orchestrator after all tasks are handled."""
        self.registry.clear()
        logger.debug("Cleared background task registry")

    async def cancel_all_tasks(self, *, force: bool = False) -> int:
        """Cancel all pending background tasks; returns the number cancelled."""
        return await self.registry.cancel_all(force=force)

    @property
    def pending_task_count(self) -> int:
        """Get the number of pending background tasks."""
        return self.registry.pending_count
