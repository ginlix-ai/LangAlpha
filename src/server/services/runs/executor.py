"""
Local run executor

Executes runs as background asyncio tasks that continue running
independently of SSE client connections. Runs write events to per-run
Redis Streams (``workflow:stream:{thread_id}:{run_id}``); consumers attach by
stream key and read via XREAD BLOCK, sharing no in-process state with the
run. Cleanup runs periodically to evict stale executions.

State is keyed by ``(thread_id, run_id)`` — each POST gets a fresh ``run_id``
at the handler entry, so cross-turn state aliasing is impossible by
construction. Per-thread admission locks still serialize the
``wait_or_steer → coordinator.start_run → executor.start_run`` window because
Pregel doesn't serialize concurrent ``astream`` on the same thread, and the
admission policy lives in our layer.
"""

import asyncio
import logging
from datetime import datetime, timedelta
from typing import Dict, Any, Iterator, Literal, Optional, Callable, Coroutine, Awaitable
from enum import Enum
from dataclasses import dataclass, field
from contextlib import contextmanager, suppress

from src.config.settings import (
    get_checkpoint_flush_timeout,
    get_max_concurrent_workflows,
    get_workflow_result_ttl,
    get_abandoned_workflow_timeout,
    get_cleanup_interval,
    is_intermediate_storage_enabled,
    get_max_stored_messages_per_agent,
    get_max_stream_bytes_per_run,
    get_event_storage_backend,
    get_redis_ttl_workflow_events,
    get_shutdown_timeout,
    get_wait_for_persistence_timeout,
)
from src.server.contracts.status import (
    COLLECTED_ENDINGS,
    COMPUTER_LOST_REASON,
    bills_subagents,
    run_end_stopper,
)
from src.server.services.computer_wait import turn_lost_computer
from src.server.services.runs import (
    admission,
    finalization,
    restart_drain,
    stream_writer,
    subagent_collection,
    teardown,
)
from src.server.services.runs.finalization import FinalizeVerdict
from src.server.services.runs.teardown import StopTeardown
from src.server.dependencies.usage_limits import release_burst_slot
from src.utils.cache.stream_quota import StreamQuota

logger = logging.getLogger(__name__)


class LocalRunStatus(str, Enum):
    """Background task execution status."""

    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    INTERRUPTED = "interrupted"

    @property
    def terminal(self) -> bool:
        return self is not LocalRunStatus.RUNNING


@dataclass
class LocalRunExecution:
    """Information about a background workflow task."""
    thread_id: str
    run_id: str
    status: LocalRunStatus
    created_at: datetime
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    last_access_at: datetime = field(default_factory=datetime.now)

    task: Optional[asyncio.Task] = None
    inner_task: Optional[asyncio.Task] = None
    error: Optional[str] = None

    explicit_cancel: bool = False
    # True only when the user pressed Stop (HTTP /cancel). System cancels
    # (graceful shutdown, stale-sandbox recovery) set ``explicit_cancel`` for
    # the flush+teardown gate but leave this False so they are NOT persisted as
    # user-cancelled "Stopped" turns. See ``_finalize_run``.
    user_stop: bool = False
    # True when a graceful restart cancelled it, so its finalize records it
    # for the next process to resume (``runs/restart_drain``).
    restart: bool = False
    # What found its computer gone, when that cancelled it: stopped to be
    # resumed as a restart's is, once the computer is back.
    lost_computer: Optional[BaseException] = None
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)

    active_connections: int = 0

    metadata: Dict[str, Any] = field(default_factory=dict)

    # Attached as an explicit cancel's teardown starts and filled in place by
    # it; None for a run no explicit cancel tore down.
    stop_teardown: Optional[StopTeardown] = None

    completion_callback: Optional[Callable[["LocalRunExecution"], Coroutine[Any, Any, None]]] = None

    persistence_complete: asyncio.Event = field(default_factory=asyncio.Event)

    # Set when this run's finalize raised, leaving the row in_progress as far
    # as this process knows; it runs the owner's terminal effects the raise
    # skipped, and the coordinator tail when ``tail`` is set. Cleanup calls it
    # on the first sweep after the row is settled (settling it itself when no
    # recovery scanner runs) and drops the entry, instead of holding it
    # RUNNING (workspace busy, slot taken) until the abandoned timeout.
    finish_failed_finalize: Optional[Callable[..., Coroutine[Any, Any, None]]] = None

    graph: Optional[Any] = None

    # The run's event stream budget, made at its first append. Only the run's
    # own consume loop charges it, one awaited append at a time.
    stream_quota: Optional[StreamQuota] = None


#: Execution metadata: seconds a run may go unwatched before the cleanup
#: sweep reaps it, over the configured ``abandoned_timeout`` (a persistent
#: turn's day).
ABANDON_AFTER_META = "abandon_after_s"

# Type alias for the key used throughout the manager.
TaskKey = tuple[str, str]


class LocalRunExecutor:
    """Manages background workflow task execution.

    Singleton. State keyed by ``(thread_id, run_id)`` — each POST gets a
    fresh ``run_id`` so concurrent turns on the same thread are isolated
    by construction.
    """

    _instance: Optional['LocalRunExecutor'] = None

    def __init__(self):
        # Keyed by (thread_id, run_id). One slot per turn; no cross-turn
        # aliasing because run_id is fresh per POST.
        self.executions: Dict[TaskKey, LocalRunExecution] = {}
        self.task_lock = asyncio.Lock()
        # Runs started here since the worker started (``heap_settle``).
        self.runs_started = 0
        # Per-thread admission locks remain thread-keyed: admission policy
        # (wait_or_steer / one foreground turn at a time) is a thread-level
        # invariant, independent of the per-turn key.
        self._admission_locks: Dict[str, asyncio.Lock] = {}
        # Runs past START whose stream is still acquiring their computer,
        # before ``start_run`` registers them: the event ends that wait.
        self._awaiting_computer: Dict[TaskKey, asyncio.Event] = {}

        # Configuration
        self.max_concurrent = get_max_concurrent_workflows()
        self.result_ttl = get_workflow_result_ttl()
        self.abandoned_timeout = get_abandoned_workflow_timeout()
        self.cleanup_interval = get_cleanup_interval()
        self.enable_storage = is_intermediate_storage_enabled()
        self.max_stored_messages = get_max_stored_messages_per_agent()
        self.max_stream_bytes = get_max_stream_bytes_per_run()

        self.event_storage_backend = get_event_storage_backend()
        self.redis_event_ttl = get_redis_ttl_workflow_events()

        self.cleanup_task: Optional[asyncio.Task] = None

        # Per-thread map of live orphan-collector tasks to their owning
        # run_id. Tracked so the stop teardown can cancel the stopped run's
        # collector that would otherwise mutate the persisted response after
        # the user has stopped the turn.
        self._orphan_collectors: Dict[str, dict[asyncio.Task, str]] = {}
        # A stopped run's shielded teardown and finalize, which outlive its
        # task when a second cancel lands mid-teardown (``_shielded``).
        self._shielded_tasks: set[asyncio.Task] = set()
        # When a shutdown stops waiting, set by its first call.
        self._shutdown_deadline: float | None = None

        # Compaction/mutation admission gating is owned by ThreadMutationRunner
        # (v4 Phase 2.4): exclusive T(thread) + a Redis op-liveness key replace
        # the old in-memory _compacting/_compaction_tasks maps, so the guard
        # holds across workers, not just this process.

    @classmethod
    def get_instance(cls) -> 'LocalRunExecutor':
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    # ---------- helpers ----------

    def _find_latest_for_thread(self, thread_id: str) -> Optional[LocalRunExecution]:
        """Return the most-recently-created LocalRunExecution for ``thread_id`` or None.

        Used for thread-scoped lookups (e.g., /status?thread_id=...) where
        the caller didn't provide a run_id.
        """
        best: Optional[LocalRunExecution] = None
        for (tid, _rid), info in self.executions.items():
            if tid != thread_id:
                continue
            if best is None or info.created_at > best.created_at:
                best = info
        return best

    def _find_active_for_thread(self, thread_id: str) -> Optional[LocalRunExecution]:
        """Return the most-recently-created active (non-terminal) LocalRunExecution."""
        best: Optional[LocalRunExecution] = None
        for (tid, rid), info in self.executions.items():
            if tid != thread_id or info.status is not LocalRunStatus.RUNNING:
                continue
            if best is None or info.created_at > best.created_at:
                best = info
        return best

    def running_count(self) -> int:
        """The runs this worker is running, a cancelled one until it ends."""
        return sum(
            1 for info in self.executions.values()
            if info.status is LocalRunStatus.RUNNING
        )

    def has_live_runs(self) -> bool:
        """Whether this worker admits a turn (its setup holds the thread's
        admission lock until the run registers), still collects a run's
        subagents after its task ended (an orphan collector), or any run's
        task is still going: a run's finalize and a cancelled one's unwind
        run after its status is terminal, and a stopped run's shielded
        teardown even after its task was cancelled again."""
        return (
            any(lock.locked() for lock in self._admission_locks.values())
            or bool(self._orphan_collectors)
            or bool(self._shielded_tasks)
            or any(
                not task.done()
                for info in self.executions.values()
                for task in (info.task, info.inner_task)
                if task is not None
            )
        )

    async def uncancelled_runs(self) -> list[TaskKey]:
        """The runs this worker is running, or acquiring a computer for, that
        no cancel has reached yet."""
        async with self.task_lock:
            return [
                key for key, info in self.executions.items()
                if info.status is LocalRunStatus.RUNNING and not info.explicit_cancel
            ] + [
                key for key, stopped in self._awaiting_computer.items()
                if not stopped.is_set()
            ]

    @contextmanager
    def awaiting_computer(self, thread_id: str, run_id: str) -> Iterator[asyncio.Event]:
        """While a run's stream acquires its computer, the event a stop of
        that run sets (:meth:`signal_cancel`), so the wait ends at once rather
        than when the provider answers. The nudge and the reconcile that
        signal registered runs reach it the same way, on whichever worker
        holds the wait.

        A restart's drain sets it too, and on a draining process it is set
        from the start: the provider may not answer before the process exits,
        so the wait ends then and its settle marks the turn for resume. Every
        other stop is recorded on the run's row first, and the finalize reads
        who asked from there."""
        key = (thread_id, run_id)
        stopped = asyncio.Event()
        if restart_drain.draining():
            stopped.set()
        self._awaiting_computer[key] = stopped
        try:
            yield stopped
        finally:
            if self._awaiting_computer.get(key) is stopped:
                del self._awaiting_computer[key]

    async def has_active_tasks_for_workspace(self, workspace_id: str) -> bool:
        """Check if any active tasks exist for a workspace.

        Local root turns first (cheap), then the durable ledgers: in_progress
        response rows cover other workers' root turns, in_progress subagent
        runs cover tail-mode subagents that outlive every root run. A probe
        failure counts as active — callers gate sandbox teardown/recreate,
        where a false "idle" is destructive and a false "active" only defers.
        """
        async with self.task_lock:
            for info in self.executions.values():
                if (
                    info.metadata.get("workspace_id") == workspace_id
                    and info.status is LocalRunStatus.RUNNING
                ):
                    return True
        try:
            from src.server.database.runs import subagent_runs as sr_db
            from src.server.database.runs import lifecycle as tl_db

            if await tl_db.workspace_has_active_run(workspace_id):
                return True
            return await sr_db.count_open_runs_for_workspace(workspace_id) > 0
        except Exception:
            logger.warning(
                f"Workspace activity probe failed for {workspace_id}; "
                "treating as active",
                exc_info=True,
            )
            return True

    async def has_active_tasks_for_computer(
        self, computer_id: str, *, workspace_id: str | None = None
    ) -> bool:
        """Whether any workspace bound to the computer still has work running.

        What gates tearing a machine down, where ``has_active_tasks_for_workspace``
        would answer for one project on it. ``workspace_id`` is the project the
        caller already has in hand, used only for the cheap in-process
        pre-check; the durable half spans the whole computer either way. Same
        fail-closed contract: a probe failure counts as active.
        """
        if workspace_id is not None:
            async with self.task_lock:
                for info in self.executions.values():
                    if (
                        info.metadata.get("workspace_id") == workspace_id
                        and info.status is LocalRunStatus.RUNNING
                    ):
                        return True
        try:
            from src.server.database.runs import subagent_runs as sr_db
            from src.server.database.runs import lifecycle as tl_db

            if await tl_db.computer_has_active_run(computer_id):
                return True
            return await sr_db.count_open_runs_for_computer(computer_id) > 0
        except Exception:
            logger.warning(
                f"Computer activity probe failed for {computer_id}; "
                "treating as active",
                exc_info=True,
            )
            return True

    async def is_run_live(self, thread_id: str, run_id: str) -> bool:
        """True while this exact run's workflow task (or inner task) is still
        executing. A live executor owns the ledger row, the tracker, and all
        terminal transport — callers must not finalize a live run."""
        async with self.task_lock:
            ti = self.executions.get((thread_id, run_id))
            for t in (ti.task if ti else None, ti.inner_task if ti else None):
                if t is not None and not t.done():
                    return True
        return False

    async def has_active_task_for_thread(self, thread_id: str) -> bool:
        """True if any RUNNING task exists for the thread.

        Used by the /cancel safety net so it only wipes a thread's registry
        when nothing else owns it — a run-targeted cancel that misses (the run
        already tore down) must NOT clear a *different*, still-running turn's
        subagents.
        """
        async with self.task_lock:
            return self._find_active_for_thread(thread_id) is not None

    async def start_cleanup_task(self):
        """Start periodic cleanup background task."""
        if self.cleanup_task is None or self.cleanup_task.done():
            self.cleanup_task = asyncio.create_task(self._cleanup_loop())
            logger.info(
                f"LocalRunExecutor: Cleanup task started "
                f"(max_concurrent={self.max_concurrent}, "
                f"result_ttl={self.result_ttl}s, "
                f"abandoned_timeout={self.abandoned_timeout}s)"
            )

    async def stop_cleanup_task(self):
        """Stop periodic cleanup background task."""
        if self.cleanup_task and not self.cleanup_task.done():
            self.cleanup_task.cancel()
            try:
                await self.cleanup_task
            except asyncio.CancelledError:
                pass
            logger.info("[LocalRunExecutor] Stopped cleanup task")

    def _unsettled(self) -> set[asyncio.Task]:
        """Every task that may still write a run's ending or its usage. By
        task, not status: a run reads terminal before its finalize has written
        what follows, its subagents' usage among it."""
        from src.server.services.background_registry_store import (
            BackgroundRegistryStore,
        )

        return {
            *(
                info.task
                for info in self.executions.values()
                if info.task is not None and not info.task.done()
            ),
            *self._shielded_tasks,
            *(t for bucket in self._orphan_collectors.values() for t in bucket),
            *subagent_collection.unfinished_collectors(),
            *BackgroundRegistryStore.unfinished_bills(),
        }

    async def shutdown(self, timeout: float | None = None):
        """Settle what this process still runs and record what it used.

        A second call catches what started after the first, by the deadline
        the first one set: whoever kills this process allows for one."""
        if timeout is None:
            timeout = get_shutdown_timeout()
        loop = asyncio.get_running_loop()
        if self._shutdown_deadline is None:
            self._shutdown_deadline = loop.time() + timeout
        logger.info("[LocalRunExecutor] Starting graceful shutdown...")

        await self.stop_cleanup_task()

        async with self.task_lock:
            running = [
                key
                for key, info in self.executions.items()
                if info.status is LocalRunStatus.RUNNING
            ]
        for thread_id, run_id in running:
            # System shutdown, NOT a user stop: flush + kill subagents, but do
            # not persist the interrupted turn as a user-cancelled "Stopped".
            await self.signal_cancel(thread_id, run_id, user_initiated=False)

        while unsettled := self._unsettled():
            _, waiting = await asyncio.wait(
                unsettled, timeout=max(0.0, self._shutdown_deadline - loop.time())
            )
            if not waiting:
                continue
            # Forced only where the run has not ended: past that, a cancel
            # could only cut off what it is writing. Read now, not from the
            # list above: a run may have been admitted since.
            stuck = [
                info.task
                for info in self.executions.values()
                if info.status is LocalRunStatus.RUNNING
                and info.task is not None
                and not info.task.done()
            ]
            logger.warning(
                f"[LocalRunExecutor] {len(waiting)} task(s) not settled in "
                f"time; forcing {len(stuck)} stuck run(s)"
            )
            for task in stuck:
                task.cancel()
            if stuck:
                _, hung = await asyncio.wait(
                    stuck,
                    timeout=max(0.0, self._shutdown_deadline + 5.0 - loop.time()),
                )
                if hung:
                    logger.error(
                        f"[LocalRunExecutor] {len(hung)} tasks did not respond "
                        f"to force cancellation"
                    )
            break

        logger.info("[LocalRunExecutor] Shutdown complete")

    async def _cleanup_loop(self):
        while True:
            try:
                await asyncio.sleep(self.cleanup_interval)
                await self._cleanup_abandoned_tasks()
            except asyncio.CancelledError:
                logger.info("[LocalRunExecutor] Cleanup loop cancelled")
                break
            except Exception as e:
                logger.error(f"[LocalRunExecutor] Error in cleanup loop: {e}")

    async def _cleanup_abandoned_tasks(self):
        """Clean up abandoned and completed tasks based on TTL."""
        now = datetime.now()
        abandoned_threshold = now - timedelta(seconds=self.abandoned_timeout)
        completed_threshold = now - timedelta(seconds=self.result_ttl)

        to_remove: list[TaskKey] = []
        dead_handles: list = []
        cold_running: list[TaskKey] = []
        unfinalized: list[tuple[TaskKey, Callable]] = []

        async with self.task_lock:
            for key, info in self.executions.items():
                if info.status.terminal:
                    if info.completed_at and info.completed_at < completed_threshold:
                        to_remove.append(key)
                        logger.info(
                            f"[LocalRunExecutor] Cleanup: removing completed task "
                            f"{key} (age: {now - info.completed_at})"
                        )

                elif info.status == LocalRunStatus.RUNNING:
                    finish = info.finish_failed_finalize
                    if finish is not None and (info.task is None or info.task.done()):
                        unfinalized.append((key, finish))
                    own = info.metadata.get(ABANDON_AFTER_META)
                    threshold = (
                        now - timedelta(seconds=max(own, self.abandoned_timeout))
                        if isinstance(own, (int, float))
                        else abandoned_threshold
                    )
                    if info.active_connections == 0 and info.last_access_at < threshold:
                        # Locally cold — candidate only. The cross-worker
                        # consumer signal is consulted outside the lock
                        # before anything is cancelled.
                        cold_running.append(key)

            for key in to_remove:
                del self.executions[key]

            # Admission locks are NOT reclaimed here. ``get_admission_lock``
            # returns the Lock object under ``task_lock`` but the caller
            # then awaits ``acquire()`` outside the lock — if cleanup were
            # to delete the entry in that gap, a concurrent ``get_admission_lock``
            # would create a fresh Lock and both POSTs would acquire
            # different lock objects, defeating admission. The dict is
            # tiny (one entry per thread that has ever seen traffic);
            # leave it.

        # With the writer fence on, the recovery scanner settles a run whose
        # finalize failed, with its salvage and terminal frame, so the entry
        # only waits for the row to leave in_progress. Without it recovery
        # runs only at startup, and this process settles the run itself. An
        # unreadable row keeps the entry for the next sweep.
        settled: list[TaskKey] = []
        if unfinalized:
            from src.server.database.runs import lifecycle as tl_db
            from src.server.services import writer_guard as wg
            from src.server.services.runs.coordinator import RunCoordinator

            async def read_row(run_id: str) -> Optional[Dict[str, Any]]:
                async with asyncio.timeout(10):
                    return await tl_db.get_run(run_id)

            for key, finish in unfinalized:
                thread_id, run_id = key
                try:
                    row = await read_row(run_id)
                    if (
                        row is not None
                        and row["status"] == "in_progress"
                        and not wg.guard_enabled()
                        and await RunCoordinator.get_instance().reconcile_orphaned_dispatch(
                            thread_id,
                            run_id,
                            error_text="the turn could not be saved",
                            label="LocalRunExecutor",
                        )
                    ):
                        row = await read_row(run_id)
                except Exception:
                    logger.warning(
                        f"[LocalRunExecutor] Cleanup: row read failed for {key}",
                        exc_info=True,
                    )
                    continue
                if row is not None and row["status"] == "in_progress":
                    continue
                if row is not None:
                    # The owner's effects run whoever settled the row. Every
                    # settle by another owner stamps ``recovery`` and runs the
                    # coordinator tail itself; a row without the stamp is this
                    # finalize's own commit, whose acknowledgement was lost.
                    try:
                        await finish(
                            row, tail=not (row.get("metadata") or {}).get("recovery")
                        )
                    except Exception:
                        logger.warning(
                            f"[LocalRunExecutor] Cleanup: terminal effects "
                            f"failed for {key}",
                            exc_info=True,
                        )
                settled.append(key)
            async with self.task_lock:
                for key in settled:
                    if self.executions.pop(key, None) is not None:
                        to_remove.append(key)
                        logger.info(
                            f"[LocalRunExecutor] Cleanup: removing task {key} "
                            f"whose failed finalize is settled"
                        )

        # Redis probe outside the lock: a locally-cold run may be watched
        # entirely through a sibling worker. None (Redis unreachable) means
        # unknown — never reap on unknown.
        abandoned: list[TaskKey] = []
        for key in cold_running:
            if await stream_writer.remote_consumer_signal(*key) == 0:
                abandoned.append(key)

        dead_removed: list[TaskKey] = []
        async with self.task_lock:
            for key in abandoned:
                info = self.executions.get(key)
                # Re-validate under the lock — a watcher or a finalize may
                # have landed during the probe.
                if (
                    info is None
                    or info.status is not LocalRunStatus.RUNNING
                    or info.active_connections != 0
                    or info.last_access_at >= abandoned_threshold
                ):
                    continue
                if info.task and not info.task.done():
                    # Cancel but KEEP the entry: the cancellation
                    # teardown's _finalize_run must still find this
                    # LocalRunExecution to settle the durable row. The entry
                    # leaves via the terminal-TTL branch above on a
                    # later pass. cancelling() gates re-cancels so a
                    # slow teardown isn't re-interrupted every sweep.
                    if not info.task.cancelling():
                        # System cancel, not a user stop: explicit_cancel
                        # gates the checkpoint flush + teardown (a bare
                        # .cancel() would skip both); user_stop stays False
                        # so the turn is not persisted as user-"Stopped".
                        info.cancel_event.set()
                        info.explicit_cancel = True
                        if info.inner_task and not info.inner_task.done():
                            info.inner_task.cancel()
                        info.task.cancel()
                        logger.warning(
                            f"[LocalRunExecutor] Cleanup: cancelling "
                            f"abandoned task {key} (no connections for "
                            f"{now - info.last_access_at}); entry retained "
                            f"until finalize"
                        )
                else:
                    # Task object gone or settled without ever
                    # finalizing — nothing will settle the durable
                    # row from here; fail it open outside the lock.
                    del self.executions[key]
                    dead_removed.append(key)
                    handle = info.metadata.get("run_handle")
                    if handle is not None:
                        dead_handles.append(handle)
                    logger.warning(
                        f"[LocalRunExecutor] Cleanup: removing dead "
                        f"RUNNING task {key} (task settled without finalize)"
                    )
        to_remove.extend(dead_removed)

        # Dead RUNNING entries whose task died without finalizing: settle the
        # durable row (outside the lock — fail_open_run does DB I/O).
        if dead_handles:
            from src.server.services.runs.coordinator import RunCoordinator

            for handle in dead_handles:
                await RunCoordinator.get_instance().fail_open_run(
                    handle, "worker task died without finalizing (abandoned cleanup)"
                )

        if to_remove:
            logger.info(
                f"[LocalRunExecutor] Cleaned up {len(to_remove)} tasks: {to_remove}"
            )

    async def get_admission_lock(self, thread_id: str) -> asyncio.Lock:
        """Return the per-thread admission lock, creating it on first use.

        Serializes ``wait_or_steer → start_run → start_run``
        on a given thread so two simultaneous cold POSTs can't both pass
        ``wait_or_steer`` and race on the same ``turn_index``.
        """
        async with self.task_lock:
            lock = self._admission_locks.get(thread_id)
            if lock is None:
                lock = asyncio.Lock()
                self._admission_locks[thread_id] = lock
        return lock

    # ---------- workflow lifecycle ----------

    async def start_run(
        self,
        thread_id: str,
        run_id: str,
        workflow_generator: Any,
        metadata: Optional[Dict[str, Any]] = None,
        completion_callback: Optional[Callable[["LocalRunExecution"], Coroutine[Any, Any, None]]] = None,
        graph: Optional[Any] = None,
        on_registered: Optional[Callable[[], None]] = None,
    ) -> LocalRunExecution:
        """Start a workflow as a background task.

        The executor owns the run's cleanup from the moment it is registered,
        and ``on_registered`` runs right then, before this method's first
        await: a caller cancelled on a later await must not settle the run
        from its own death path while the workflow is already running.
        """
        key = (thread_id, run_id)
        async with self.task_lock:
            if key in self.executions:
                raise RuntimeError(
                    f"Workflow {key} already exists with status "
                    f"{self.executions[key].status}"
                )

            running_count = self.running_count()
            if running_count >= self.max_concurrent:
                raise ValueError(
                    f"Max concurrent workflows reached ({self.max_concurrent}). "
                    f"Currently running: {running_count}"
                )

            task_info = LocalRunExecution(
                thread_id=thread_id,
                run_id=run_id,
                status=LocalRunStatus.RUNNING,
                created_at=datetime.now(),
                metadata=metadata or {},
                completion_callback=completion_callback,
                graph=graph,
            )
            task_info.task = asyncio.create_task(
                self._run_workflow(
                    thread_id, run_id, workflow_generator,
                    cancel_event=task_info.cancel_event,
                )
            )
            task_info.task.add_done_callback(
                lambda t, info=task_info: self._drop_finished_task(info, t)
            )
            task_info.started_at = datetime.now()

            self.executions[key] = task_info
            self.runs_started += 1
            if on_registered is not None:
                on_registered()

            logger.info(
                f"[LocalRunExecutor] Started workflow thread_id={thread_id} "
                f"run_id={run_id} (running: {running_count + 1}/{self.max_concurrent})"
            )

            started = task_info

        run_handle = (metadata or {}).get("run_handle")

        # I2: the guard monitor aborts the run on session loss before it can
        # act on a stale view — same force path as a user stop (cooperative
        # event + inner-task cancel), classified by the guard-lost downgrade.
        # Wired before the first await, so a cancelled caller cannot skip it.
        if (
            started is not None
            and run_handle is not None
            and run_handle.guard is not None
        ):

            def _abort_on_session_loss() -> None:
                info = self.executions.get(key)
                if info is None:
                    return
                info.cancel_event.set()
                if info.inner_task is not None and not info.inner_task.done():
                    info.inner_task.cancel()

            run_handle.guard.attach_abort(_abort_on_session_loss)

        # A turn this process admits while it drains is left to the next one.
        if started is not None and restart_drain.draining():
            await self.signal_cancel(
                thread_id, run_id, user_initiated=False, restart=True
            )

        # Handoff intent recheck: a /cancel between START and this registration
        # stamped durable intent on the row but found no LocalRunExecution to signal
        # (the QUEUED placeholder that used to fill this gap is gone — the
        # in_progress row committed by priming is the only pre-registration
        # identity). The row is the authority — re-derive the local signal
        # from it now that a task exists. Detached: a Stop click also drops
        # the stream, whose cancellation must not take the Stop down with it.
        if run_handle is not None:
            from src.server.database.runs import lifecycle as tl_db
            from src.server.services.runs.coordinator import protected_finalize

            async def _recheck_cancel_intent() -> None:
                run_row = None
                try:
                    run_row = await tl_db.get_run(run_handle.run_id)
                except Exception:
                    logger.warning(
                        f"[LocalRunExecutor] handoff cancel-intent recheck "
                        f"failed for {key}",
                        exc_info=True,
                    )
                if (
                    run_row
                    and run_row.get("cancel_requested_at")
                    and run_row.get("status") == "in_progress"
                ):
                    logger.info(
                        f"[LocalRunExecutor] durable cancel intent found at "
                        f"handoff for {key}; signalling cancel"
                    )
                    await self.signal_cancel(thread_id, run_id)

            await protected_finalize(
                _recheck_cancel_intent(), label=f"handoff-{run_id}"
            )
        return started

    async def _run_workflow(
        self,
        thread_id: str,
        run_id: str,
        workflow_generator: Any,
        cancel_event: asyncio.Event,
    ):
        """Drive the workflow generator with cooperative + forced cancellation.

        Lifecycle is driven solely by ``cancel_event``; no SSE consumer holds a
        reference to this task post-Streams cutover, so disconnect cannot
        cascade and the inner task is awaited directly. A user stop force-cancels
        only ``inner_task`` (see ``signal_cancel``), so the ``CancelledError``
        handler below runs in a non-cancelled context and can ``await`` the
        single-owner teardown.
        """
        key = (thread_id, run_id)
        try:
            async def consume_workflow(wf_gen):
                try:
                    async for event in wf_gen:
                        if cancel_event.is_set():
                            raise asyncio.CancelledError("Explicitly cancelled by user")

                        if self.enable_storage:
                            # A TransportLostError is fatal (I6): the close
                            # below stops the graph at this event boundary, so
                            # the failure handler finalizes
                            # failed(transport_lost) instead of the run
                            # completing with holes in its archive.
                            await self._buffer_event_redis(thread_id, run_id, event)
                finally:
                    # Every way out closes the stream before the handlers below
                    # flush or finalize, a stop cancelling this task mid-write
                    # included: left open, the graph's model calls and tools
                    # would run on until the garbage collector reached it. A
                    # stop landing inside the graph has already unwound it, and
                    # this is then a no-op.
                    aclose = getattr(wf_gen, "aclose", None)
                    if aclose is not None:
                        with suppress(Exception):
                            await aclose()

            inner_task = asyncio.create_task(consume_workflow(workflow_generator))

            async with self.task_lock:
                task_info = self.executions.get(key)
                if task_info:
                    task_info.inner_task = inner_task

            # A stop that landed before inner_task was published set cancel_event
            # but couldn't cancel the not-yet-created task; honor it now so a long
            # first step doesn't run to its next event boundary uncancelled.
            if cancel_event.is_set() and not inner_task.done():
                inner_task.cancel()

            await inner_task

            # No pre-finalize sentinel (1.5): the visible run_end frame is
            # written by _finalize_run AFTER the CAS commits, carrying the
            # adopted outcome. Consumers close on run_end, with the
            # two-empty-round handshake as the finalize-failure fallback.
            await self._finalize_run(thread_id, run_id, kind="stream_end")

        # =====================================================================
        # Single-owner stop teardown (decision 1A). On a user stop only
        # ``inner_task`` is force-cancelled, so this handler runs uncancelled
        # and owns the entire deterministic sequence:
        #
        #   except asyncio.CancelledError (consume_workflow):
        #     1. _flush_checkpoint(thread_id)        # if explicit_cancel
        #     2. cancel this run's orphan collectors # no post-stop mutation
        #     3. cancel_run_tasks(force=True,        # kill this run's subagents,
        #          claim_for=run_id)                 #   claiming the settled ones
        #     4. drain killed-subagent events        # bounded (~stop_drain_timeout)
        #     5. _finalize_run(kind="cancelled")     # record provenance + run_end frame,
        #                                            #   bill the claim if the user stopped it
        #     6. raise
        #
        # Steps 2-4 are teardown_subagents_on_stop's own order, and the kill
        # MUST precede the drain: the drain reads its high-water at drain
        # start, so a pre-kill snapshot misses the frames a task emits between
        # snapshot and kill. The claim rides the kill because the kill evicts
        # the entries that hold the usage, before anyone knows whose ending
        # this is. The drain must in turn complete before _finalize_run, so
        # the merged subagent events are in place before persistence reads
        # them.
        # =====================================================================
        except asyncio.CancelledError:
            stop = StopTeardown()
            async with self.task_lock:
                ti = self.executions.get(key)
                explicit = bool(ti.explicit_cancel) if ti else False
                # Attached before the teardown starts: a second cancel can
                # send the finalize in while the kill is still unwinding, and
                # the stop bills the claim the kill publishes into it.
                if ti is not None and explicit:
                    ti.stop_teardown = stop

            try:
                # NB: suppress(Exception) below catches flush/teardown FAILURES
                # only — NOT CancelledError (a BaseException). A second external
                # cancel landing mid-teardown still propagates to `finally`; the
                # asyncio.shield wrappers, not suppress, are what let these awaits
                # finish across that re-cancel. Don't drop a shield assuming
                # suppress already covers the cancellation case.
                #
                # No sentinel here (1.5): consumers close on the run_end frame
                # _finalize_run writes after the CAS in step 5.
                if explicit:
                    # 1. Flush the LangGraph checkpoint so the next message
                    #    resumes from the last committed boundary. Gated on
                    #    explicit_cancel, set by every deliberate cancel:
                    #    user stop, graceful shutdown, and stale-sandbox
                    #    recovery cancel the INNER task (this handler stays
                    #    live to flush); abandoned-task cleanup sets it too
                    #    but also cancels the OUTER task, so this path can
                    #    run already-re-cancelled — the shields below, per
                    #    the NB above, are what carry these awaits through.
                    #    Best-effort: a flush failure must not block
                    #    persistence (step 5).
                    with suppress(Exception):
                        await self._shielded(self._flush_checkpoint(thread_id, run_id))

                    # 2-4. Cancel orphan collectors, kill and claim the
                    #      run's subagents, then drain their events. The
                    #      result fills ``stop_teardown`` for _finalize_run
                    #      to archive and, on a user stop, bill.
                    with suppress(Exception):
                        await self._shielded(
                            self._teardown_subagents_on_stop(thread_id, run_id, stop)
                        )
            finally:
                # 5. Persist the cancellation. In a ``finally`` + ``shield`` so a
                #    SECOND cancel (graceful shutdown force-cancelling the OUTER
                #    task at its timeout, or abandoned cleanup) lands DURING
                #    teardown can't skip or tear a mid-write: burst-slot release,
                #    tracker status, and registry cleanup always run to
                #    completion rather than leaving half-state.
                await self._shielded(
                    self._finalize_run(thread_id, run_id, kind="cancelled")
                )
            raise

        except Exception as e:
            from src.server.services.runs.sse_producer import TurnTimeLimitError

            if turn_lost_computer(e):
                # Stopped where its checkpoint stands, to be resumed once
                # the computer answers again, as a restart's stop is: its
                # subagents too, so the resume offers them back.
                logger.warning(
                    f"[LocalRunExecutor] Workflow {key} lost its computer; stopping it for a resume: {e}"
                )
                stop = StopTeardown()
                async with self.task_lock:
                    ti = self.executions.get(key)
                    if ti is not None:
                        ti.stop_teardown = stop
                        if not ti.user_stop:
                            ti.restart = True
                try:
                    with suppress(Exception):
                        await self._shielded(self._teardown_subagents_on_stop(thread_id, run_id, stop))
                finally:
                    await self._shielded(self._finalize_run(thread_id, run_id, kind="cancelled", exc=e))
                return
            if isinstance(e, TurnTimeLimitError):
                # Planned, so no traceback: it would only show the producer's
                # own raise, and read as a crash in the logs.
                logger.warning(
                    f"[LocalRunExecutor] Workflow {key} reached its time limit: {e}"
                )
            else:
                logger.error(
                    f"[LocalRunExecutor] Workflow {key} failed: {e}",
                    exc_info=True
                )
            await self._finalize_run(
                thread_id, run_id, kind="failed", error=str(e), exc=e
            )

    async def _flush_checkpoint(self, thread_id: str, run_id: str) -> None:
        """Resolve the run's graph and flush its checkpoint on user stop.

        Only a run that wrote a step has one in flight to discard. One stopped
        before that leaves the thread as the run before it did, and on a card
        that run paused for, a write on top would plan the waiting call again
        under a new interrupt id, so the user's answer would miss it and the
        card be asked again. The ownership read and the flush share the one
        deadline the next send's admission allows the stop.
        """
        from src.server.utils.checkpoint_helpers import newest_checkpoint

        async with self.task_lock:
            task_info = self.executions.get((thread_id, run_id))
            graph = task_info.graph if task_info else None

        if not graph:
            return
        try:
            async with asyncio.timeout(get_checkpoint_flush_timeout()):
                newest = await newest_checkpoint(graph.checkpointer, thread_id)
                if newest is None or newest.run_id != run_id:
                    return
                await teardown.flush_checkpoint(graph, thread_id)
        except TimeoutError:
            logger.warning(
                f"[LocalRunExecutor] Checkpoint flush timed out for {thread_id}"
            )

    def _shielded(self, coro: Coroutine[Any, Any, Any]) -> Awaitable[Any]:
        """``asyncio.shield`` of ``coro``, kept in ``_shielded_tasks`` until it
        ends: a cancel of the awaiting run task leaves it running."""
        task = asyncio.ensure_future(coro)
        self._shielded_tasks.add(task)
        task.add_done_callback(self._shielded_tasks.discard)
        return asyncio.shield(task)

    def _track_orphan_collector(
        self, thread_id: str, run_id: str, task: asyncio.Task
    ) -> None:
        """Register a live orphan-collector task for stop-time cancellation,
        keyed by the run whose collection it continues.

        The done-callback discards the finished task and drops the per-thread
        bucket once it empties, so threads whose collectors complete naturally
        (turn ends without a user stop) don't leak empty sets on a long-lived
        server. The ``is bucket`` guard keeps a fresh bucket from a later turn
        on the same thread from being removed by this callback.
        """
        bucket = self._orphan_collectors.setdefault(thread_id, {})
        bucket[task] = run_id

        def _discard(t: asyncio.Task) -> None:
            bucket.pop(t, None)
            if not bucket and self._orphan_collectors.get(thread_id) is bucket:
                self._orphan_collectors.pop(thread_id, None)

        task.add_done_callback(_discard)

    async def _teardown_subagents_on_stop(
        self, thread_id: str, run_id: str, stop: StopTeardown
    ) -> None:
        """Run the stop teardown into ``stop``, lending it this executor's
        orphan-collector bucket, as a restart's stop when a restart cancelled
        the run."""
        ti = self.executions.get((thread_id, run_id))
        await teardown.teardown_subagents_on_stop(
            thread_id,
            run_id,
            stop,
            orphan_collectors=self._orphan_collectors.get(thread_id, {}),
            drain=self._drain_killed_subagent_events,
            restart=bool(ti and ti.restart),
        )

    async def _drain_killed_subagent_events(
        self, thread_id: str, tasks: list
    ) -> list[dict]:
        """Snapshot a killed run's subagent events (body in runs/teardown.py)."""
        return await teardown.drain_killed_subagent_events(thread_id, tasks)

    async def _buffer_event_redis(self, thread_id: str, run_id: str, event: str):
        """Append a workflow event to the per-run Redis Stream.

        Local gate only — the transport contract (fatal-on-loss, I6) lives
        in ``stream_writer.buffer_event``. Only the memory backend
        (explicitly configured, no stream consumers) keeps best-effort
        semantics.
        """
        key = (thread_id, run_id)
        async with self.task_lock:
            info = self.executions.get(key)
        if info is None:
            return

        if self.event_storage_backend != "redis":
            return  # memory backend: no stream transport to lose

        if info.stream_quota is None:
            info.stream_quota = StreamQuota(
                max_events=self.max_stored_messages,
                max_bytes=self.max_stream_bytes,
            )
        await stream_writer.buffer_event(
            thread_id, run_id, event, quota=info.stream_quota
        )

    async def append_run_end_event(
        self,
        thread_id: str,
        run_id: str,
        outcome: Optional[str],
        *,
        error_frame: Optional[Dict[str, Any]] = None,
        stopped_by: Optional[str] = None,
    ) -> None:
        """Write the closing frames to the per-run Stream (I6), exactly once.

        Delegates to ``stream_writer.append_run_end_event`` — see there for
        the SETNX gate and retention-stamp contract. A terminal frame also
        carries the thread's token totals: every caller has committed the
        finalize, and with it the run's own usage row, so the count holds
        every call the run recorded, whether or not its stream reported it,
        and the run's own verdict on whether the chat draws it.
        """
        if self.event_storage_backend != "redis":
            return
        from src.server.services.thread_status import UNREAD, read_next_summary

        token_totals = None
        next_summary = UNREAD
        settled = finalization.SettledRun()
        closing_frames: list[str] = []
        if outcome is not None:
            from src.server.database.conversation.usage import (
                get_thread_token_totals,
            )

            # An interrupted run resumes where it stopped, past its turn start.
            token_totals, next_summary, settled = await asyncio.gather(
                get_thread_token_totals(thread_id),
                read_next_summary(thread_id) if outcome != "interrupted" else asyncio.sleep(0),
                finalization.settled_run(run_id),
            )
            # Ahead of ``run_end``: a gateway stops reading there, and every
            # reader of the stream, a reconnect included, then sees it once.
            returned = await stream_writer.steering_returned_frame(thread_id, run_id)
            if returned:
                closing_frames.append(returned)
        waiting = None
        if stopped_by == COMPUTER_LOST_REASON:
            from src.server.services.computer_wait_actions import read_wait

            try:
                waiting = await read_wait(thread_id)
            except Exception:  # noqa: BLE001 - the client reads the status for it
                logger.warning("Could not read the wait of thread %s", thread_id, exc_info=True)
        await stream_writer.append_run_end_event(
            thread_id, run_id, outcome,
            error_frame=error_frame,
            token_totals=token_totals,
            next_summary=next_summary,
            images=settled.images,
            posted_nothing=settled.posted_nothing,
            reply_model=settled.model,
            times=settled.times,
            closing_frames=closing_frames,
            stopped_by=stopped_by,
            waiting_for_computer=waiting,
            redis_event_ttl=self.redis_event_ttl,
            max_stored_messages=self.max_stored_messages,
        )

    # ========== Subagent collection ==========

    async def _collect_subagent_results_for_turn(
        self,
        thread_id: str,
        response_id: str,
        tasks: list,
        workspace_id: str,
        recorded_as: str,
        timeout: float | None = None,
        is_byok: bool = False,
        sandbox=None,
    ) -> None:
        await subagent_collection.collect_subagent_results_for_turn(
            thread_id, response_id, tasks,
            workspace_id, recorded_as, timeout=timeout, is_byok=is_byok,
            sandbox=sandbox,
            track_orphan_collector=self._track_orphan_collector,
        )

    # ========== Terminal handlers ==========

    def _release_terminal_refs(
        self,
        thread_id: str,
        run_id: str,
    ) -> None:
        """Drop heavy in-process refs once a LocalRunExecution is in terminal state."""
        info = self.executions.get((thread_id, run_id))
        if not info:
            return
        info.graph = None
        info.completion_callback = None
        if info.inner_task is not None and info.inner_task.done():
            info.inner_task = None
        info.metadata.pop("handler", None)
        info.metadata.pop("token_callback", None)
        info.metadata.pop("sandbox", None)
        info.metadata.pop("run_handle", None)
        info.metadata.pop("artifact_hook", None)
        info.stop_teardown = None
        info.lost_computer = None

    @staticmethod
    def _drop_finished_task(info: LocalRunExecution, task: asyncio.Task) -> None:
        """Let go of the run's tasks once it finishes.

        A task keeps its copied context alive, and with it every request-scoped
        object that context references. The entry itself stays for the
        result TTL, so holding the done task would pin all of that for as long.
        Every reader already treats a missing task as a finished one.
        """
        if not task.cancelled() and (exc := task.exception()) is not None:
            logger.error(
                f"[LocalRunExecutor] Run task ({info.thread_id}, {info.run_id}) "
                f"ended with an unhandled error",
                exc_info=exc,
            )
        if info.task is task:
            info.task = None
        # The inner task copied the same context; _release_terminal_refs
        # only drops it when finalize concludes, so a failed finalize kept it.
        if info.inner_task is not None and info.inner_task.done():
            info.inner_task = None

    @staticmethod
    async def _note_credential_refusal(
        handler, user_id, exc: Optional[BaseException]
    ) -> None:
        """Tell the credential store which subscription tokens the turn's model
        calls had refused (a 401), after the run is settled. A fact about the
        credentials, not the run, so a lost finalize race does not skip it;
        best effort, bounded. Every call counts, a fallback's included, since
        each subscription in the fallback list is held on its own token."""
        from src.server.services.oauth_health import failed_model_calls, note_token_refusals
        from src.server.services.runs.stream_errors import find_resilience_trace

        agent_config = getattr(handler, "agent_config", None)
        # The main client knows its provider where the manifest does not
        # (a custom model on a subscription).
        client_meta = getattr(getattr(agent_config, "llm_client", None), "metadata", None)
        client_meta = client_meta if isinstance(client_meta, dict) else {}

        def provider_of(model):
            if model and model == client_meta.get("manifest_model"):
                return client_meta.get("pricing_provider")
            return None

        try:
            record = getattr(handler, "record", None)
            calls = failed_model_calls(
                find_resilience_trace(exc) if exc is not None else None,
                record().model_fallbacks if callable(record) else None,
            )
            if not calls:
                return
            await asyncio.wait_for(note_token_refusals(user_id, calls, provider_of), timeout=5.0)
        except Exception:
            logger.warning(
                "[LocalRunExecutor] noting a refused OAuth token failed",
                exc_info=True,
            )

    async def _finalize_run(
        self,
        thread_id: str,
        run_id: str,
        *,
        kind: Literal["stream_end", "cancelled", "failed"],
        error: Optional[str] = None,
        exc: Optional[BaseException] = None,
    ):
        """Resolve the run's outcome in-band and drive the single finalize CAS.

        Replaces the pre-v4 ``_mark_completed``/``_mark_failed``/
        ``_mark_cancelled`` trio. Interrupted-vs-completed comes from the
        streaming handler's durability barrier (the timeout-prone
        ``aget_state`` probe survives only as a no-handler fallback), and the
        terminal write is ``RunCoordinator.finalize_run`` — one CAS
        transaction carrying usage rows with it, so a persist failure can no
        longer be swallowed into a zombie-ACTIVE turn.
        """
        key = (thread_id, run_id)
        async with self.task_lock:
            task_info = self.executions.get(key)
            if not task_info:
                return
            metadata = task_info.metadata
            cancelled_by_user = bool(task_info.user_stop)
            restart = task_info.restart
            exc = exc or task_info.lost_computer
            completion_callback = task_info.completion_callback
            graph = task_info.graph
            stop = task_info.stop_teardown

        handle = metadata.get("run_handle")
        handler = metadata.get("handler")
        workspace_id = metadata.get("workspace_id")
        user_id = metadata.get("user_id")
        recorded_as = metadata.get("recorded_as")

        (
            status,
            phase,
            interrupt_reason,
            pause_message,
            error,
        ) = await finalization.classify_outcome(
            kind, handler=handler, graph=graph, thread_id=thread_id, error=error
        )
        # The stop drain's events the finalize records, copied: a teardown a
        # second cancel left draining still appends after the CAS, and the
        # lanes it adds then are archived once their writers settle instead.
        carried_events = list(stop.events) if stop and status == "cancelled" else []

        outcome = await finalization.assemble_finalize_artifacts(
            key,
            metadata=metadata,
            status=status,
            phase=phase,
            interrupt_reason=interrupt_reason,
            pause_message=pause_message,
            error=error,
            handler=handler,
            cancelled_by_user=cancelled_by_user,
            restart=restart,
            workspace_id=workspace_id,
            recorded_as=recorded_as,
            stop_events=carried_events,
            exc=exc,
        )

        # ---- the single terminal transition ----
        # verdict.applied gates every terminal business effect below: losers
        # of the finalize race (and failed finalizes) do nothing. The
        # handle-less legacy path keeps its local effects so it can't wedge.
        if handle is not None:
            # I5: terminal hooks (burst release, report-back dispatch,
            # needs-input wake, watch clear) ride the finalize transaction
            # as durable outbox jobs — finalize_run derives them from the
            # row's START-stamped metadata, so no explicit factory here.
            # I2 tail mode: subagent writers that survive the turn checkpoint
            # through the run's pinned session, so its release must wait for
            # them (N(root) drops at finalize either way).
            tail_drain = None
            if handle.guard is not None:
                guard = handle.guard

                async def tail_drain() -> None:
                    await self._drain_run_subagent_writers(thread_id, run_id, guard)

            verdict = await finalization.drive_finalize_cas(
                key, handle, outcome, tail_drain=tail_drain
            )
        else:
            logger.error(
                f"[LocalRunExecutor] no run_handle for {key}; durable "
                f"finalize skipped (legacy path?)"
            )
            verdict = FinalizeVerdict(
                applied=True,
                status=status,
                bills_subagents=bills_subagents(
                    {"status": status, "metadata": outcome.metadata}
                ),
            )

        # ---- local terminal mark (after the CAS: a losing finalize adopts
        # the survivor's status instead of relabeling the winner's). A THROWN
        # finalize (applied=False, no survivor) marks no status: the row is
        # still in_progress, so the entry stays RUNNING, with its run_handle,
        # until cleanup sees the row settled or the abandoned timeout fails it
        # open. ----
        if verdict.concluded:
            local_status = verdict.survivor_status or verdict.status
            async with self.task_lock:
                task_info.status = {
                    "cancelled": LocalRunStatus.CANCELLED,
                    "error": LocalRunStatus.FAILED,
                    "interrupted": LocalRunStatus.INTERRUPTED,
                }.get(local_status, LocalRunStatus.COMPLETED)
                task_info.completed_at = datetime.now()
                if error:
                    task_info.error = error
        else:
            async def finish(row: Dict[str, Any], *, tail: bool) -> None:
                if tail:
                    from src.server.services.runs.coordinator import RunCoordinator

                    RunCoordinator.get_instance().post_finalize_tail(thread_id, row)
                await self._apply_post_terminal_effects(
                    thread_id,
                    run_id,
                    FinalizeVerdict(
                        applied=True,
                        status=row["status"],
                        bills_subagents=bills_subagents(row),
                        stopped_by=run_end_stopper(row),
                    ),
                    kind=kind,
                    stop=stop,
                    carried_events=carried_events,
                    task_info=task_info,
                    completion_callback=completion_callback,
                    execution_time=outcome.execution_time,
                    interrupt_reason=interrupt_reason,
                    error=error,
                    metadata=metadata,
                    workspace_id=workspace_id,
                    recorded_as=recorded_as,
                )
                task_info.persistence_complete.set()
                # Recovery settled the row this run's own finalize could not:
                # the failure is reported here, once, as the applied path does,
                # after the run reads as settled, since the report can wait.
                if row["status"] == "error" and exc is not None:
                    await self._capture_internal_failure(exc, thread_id, run_id, user_id, workspace_id)

            task_info.finish_failed_finalize = finish

        if verdict.applied:
            await self._apply_post_terminal_effects(
                thread_id,
                run_id,
                verdict,
                kind=kind,
                stop=stop,
                carried_events=carried_events,
                task_info=task_info,
                completion_callback=completion_callback,
                execution_time=outcome.execution_time,
                interrupt_reason=interrupt_reason,
                error=error,
                metadata=metadata,
                workspace_id=workspace_id,
                recorded_as=recorded_as,
            )

        await self._note_credential_refusal(handler, user_id, exc)

        if handle is None and user_id:
            # Legacy fallback only: without a durable run row there are no
            # outbox jobs, so the burst slot must release inline.
            await release_burst_slot(user_id, metadata.get("burst_slot_id"))

        # A thrown finalize also withholds persistence_complete: the row is
        # not terminal, so waiters must time out rather than read it as done.
        if verdict.concluded:
            task_info.persistence_complete.set()
            async with self.task_lock:
                self._release_terminal_refs(thread_id, run_id)

        # Only the finalize that wrote the failure reports it, once the run
        # reads as settled: a loser of the race, or a run a cancel ended
        # first, sends nothing.
        if verdict.applied and verdict.status == "error" and exc is not None:
            await self._capture_internal_failure(exc, thread_id, run_id, user_id, workspace_id)

    @staticmethod
    async def _capture_internal_failure(
        exc: BaseException,
        thread_id: str,
        run_id: str,
        user_id: Optional[str],
        workspace_id: Optional[str],
    ) -> None:
        from src.server.telemetry.sentry import capture_turn_failure
        from src.server.services.runs.stream_errors import failure_kind_metadata

        if failure_kind_metadata(exc).get("error_kind") == "internal":
            await capture_turn_failure(
                exc, thread_id=thread_id, run_id=run_id, user_id=user_id, workspace_id=workspace_id
            )

    async def _drain_run_subagent_writers(
        self, thread_id: str, run_id: str, guard
    ) -> None:
        """Wait until no writer fenced by this run's guard session can touch
        the checkpointer anymore. Ownership is keyed on the guard's own
        namespace set — the same membership check_write_ns enforces — not on
        ``spawned_run_id`` bookkeeping, so any writer this session admitted
        (spawned or resumed) holds the release, and foreign writers (another
        run's tail) never do. Collectors are not writers (they read Redis
        and persist via the app pool).

        Fail-closed: raises on registry failure or on a writer that will not
        stop (``drain_tail_writers``), so the guard teardown discards the
        session instead of clean-releasing it under writers it could not
        account for."""
        from src.server.services.background_registry_store import (
            BackgroundRegistryStore,
        )
        from harness.agent.middleware.background_subagent.tail_drain import (
            drain_tail_writers,
        )

        await drain_tail_writers(
            lambda: BackgroundRegistryStore.get_instance().get_registry(thread_id),
            lambda task: guard.owns_task_ns(task.task_id),
            run_id=run_id,
        )

    async def _apply_post_terminal_effects(
        self,
        thread_id: str,
        run_id: str,
        verdict: FinalizeVerdict,
        *,
        kind: Literal["stream_end", "cancelled", "failed"],
        stop: Optional[StopTeardown],
        carried_events: list[dict],
        task_info,
        completion_callback,
        execution_time,
        interrupt_reason: Optional[str],
        error: Optional[str],
        metadata: dict,
        workspace_id: Optional[str],
        recorded_as: Optional[str],
    ) -> None:
        """Local effects after a WON finalize CAS (never touch run status
        again). Isolated: a side-effect failure must not propagate back into
        _run_workflow's failure handler and trigger a second finalize."""
        key = (thread_id, run_id)
        status = verdict.status
        collected = kind == "stream_end" and status in COLLECTED_ENDINGS
        try:
            # A collected run's subagents are claimed, and the settled ones
            # billed, before its run_end, so the token totals the frame
            # carries count them. Never raises.
            turn_subagents = (
                await subagent_collection.claim_turn_subagents(
                    thread_id, run_id, metadata, workspace_id, recorded_as
                )
                if collected
                else []
            )

            # Visible run_end AFTER the commit, carrying the adopted
            # status (I6). Attached consumers yield it and close. Losers
            # of a finalize race skip it — their consumers close via the
            # terminal handshake once the local mark lands.
            await self.append_run_end_event(
                thread_id, run_id, status,
                stopped_by=verdict.stopped_by,
            )

            if status == "completed" and completion_callback:
                try:
                    await completion_callback(task_info)
                except Exception:
                    logger.error(
                        f"[LocalRunExecutor] completion side-effect callback "
                        f"failed for {key} (run remains completed)",
                        exc_info=True,
                    )

            # The run's subagents end by the ADOPTED status. A run that ended
            # completed/interrupted gets a collector. Any other ending has
            # them killed, claimed and archived: a lane the finalize did not
            # carry (no teardown ran, or its drain withheld the lane while a
            # writer unwound) is archived once its writers settle. Which
            # endings bill them, finished ones included, is
            # ``bills_subagents``'s to say. The kill is run-scoped, so prior
            # turns' orphan collectors and claims survive.
            if collected:
                self._spawn_subagent_collector(
                    thread_id, run_id, turn_subagents, metadata,
                    workspace_id, recorded_as,
                )
            elif status in ("error", "cancelled"):
                try:
                    await subagent_collection.end_run_subagents(
                        thread_id,
                        run_id,
                        workspace_id,
                        recorded_as,
                        claimed_at_stop=stop.claimed if stop else [],
                        carried_events=carried_events,
                        bill=verdict.bills_subagents,
                        is_byok=metadata.get("is_byok", False),
                        sandbox=metadata.get("sandbox"),
                    )
                except Exception:
                    logger.warning(
                        f"[LocalRunExecutor] run-scoped subagent "
                        f"teardown failed for {key}",
                        exc_info=True,
                    )
        except Exception:
            logger.error(
                f"[LocalRunExecutor] post-terminal side effects failed for "
                f"{key} (run remains {status})",
                exc_info=True,
            )

    def _spawn_subagent_collector(
        self,
        thread_id: str,
        run_id: str,
        tasks: list,
        metadata: dict,
        workspace_id: Optional[str],
        recorded_as: Optional[str],
    ) -> None:
        """Collect the run's claimed subagents' events post-terminal."""
        subagent_collection.spawn_subagent_collector(
            thread_id, run_id, tasks, metadata, workspace_id, recorded_as,
            collect_for_turn=self._collect_subagent_results_for_turn,
        )

    async def wait_for_persistence(
        self, thread_id: str, run_id: str, timeout: float | None = None
    ) -> bool:
        """Wait until _finalize_run has finished persisting for the given turn.

        Captures the ``persistence_complete`` event reference under the lock
        so a concurrent admission deletion of the entry doesn't make us drop a
        still-pending wait on the floor.
        """
        if timeout is None:
            timeout = get_wait_for_persistence_timeout()
        async with self.task_lock:
            task_info = self.executions.get((thread_id, run_id))
            event = task_info.persistence_complete if task_info else None
        if event is None:
            return False
        try:
            await asyncio.wait_for(event.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            logger.warning(
                f"[LocalRunExecutor] wait_for_persistence timed out for "
                f"thread_id={thread_id} run_id={run_id} after {timeout}s"
            )
            return False

    # ---------- status & introspection ----------

    async def get_local_run(
        self, thread_id: str, run_id: Optional[str] = None
    ) -> Optional[LocalRunExecution]:
        """Get full task info for a specific run, or latest on thread."""
        async with self.task_lock:
            if run_id is not None:
                task_info = self.executions.get((thread_id, run_id))
            else:
                task_info = self._find_latest_for_thread(thread_id)
            if task_info:
                task_info.last_access_at = datetime.now()
            return task_info

    async def increment_connection(
        self, thread_id: str, run_id: Optional[str] = None
    ) -> bool:
        found = False
        async with self.task_lock:
            if run_id is not None:
                task_info = self.executions.get((thread_id, run_id))
            else:
                task_info = self._find_latest_for_thread(thread_id)
            if task_info:
                task_info.active_connections += 1
                task_info.last_access_at = datetime.now()
                run_id = task_info.run_id
                found = True
        # Remote bump even without a local entry: watching a foreign
        # worker's run is exactly the case the counter exists for.
        if run_id is not None:
            await stream_writer.bump_remote_consumers(
                thread_id, run_id, 1, ttl_seconds=self.abandoned_timeout
            )
        return found

    async def decrement_connection(
        self, thread_id: str, run_id: Optional[str] = None
    ) -> bool:
        found = False
        async with self.task_lock:
            if run_id is not None:
                task_info = self.executions.get((thread_id, run_id))
            else:
                task_info = self._find_latest_for_thread(thread_id)
            if task_info:
                task_info.active_connections = max(0, task_info.active_connections - 1)
                run_id = task_info.run_id
                found = True
        if run_id is not None:
            await stream_writer.bump_remote_consumers(
                thread_id, run_id, -1, ttl_seconds=self.abandoned_timeout
            )
        return found

    async def signal_cancel(
        self, thread_id: str, run_id: Optional[str] = None,
        *, user_initiated: bool = True, restart: bool = False,
        lost_computer: Optional[BaseException] = None,
    ) -> bool:
        """Cancel a running workflow immediately.

        ``user_initiated`` distinguishes a user pressing Stop (HTTP /cancel,
        the default) from a system-driven cancel (graceful shutdown). Only
        user stops are persisted as cancelled-by-user "Stopped" turns.
        ``restart`` marks a system cancel the next process resumes, and
        ``lost_computer``, what found the run's computer gone, one the
        computer's return does.

        ``run_id`` may be omitted — falls back to the most recent active
        run on the thread.

        Sets the cooperative cancel flag AND force-cancels the in-flight
        ``inner_task`` so a long LLM/tool/sandbox step is interrupted now
        rather than at the next event boundary. Only ``inner_task`` is
        cancelled (mirroring ``cancel_stale_workflow``), so the outer task's
        ``except asyncio.CancelledError`` teardown runs uncancelled and can
        flush + persist. Does NOT block the HTTP response on exit.
        """
        async with self.task_lock:
            if run_id is not None:
                task_info = self.executions.get((thread_id, run_id))
            else:
                task_info = self._find_active_for_thread(thread_id)

            if not task_info:
                stopped = next(
                    (
                        event
                        for (thread, run), event in self._awaiting_computer.items()
                        if thread == thread_id and run_id in (None, run)
                    ),
                    None,
                )
                if stopped is not None:
                    stopped.set()
                    logger.info(
                        f"[LocalRunExecutor] Cancellation signaled while "
                        f"acquiring the computer: thread_id={thread_id} "
                        f"run_id={run_id}"
                    )
                    return True
                logger.warning(
                    f"[LocalRunExecutor] Cannot cancel "
                    f"thread_id={thread_id} run_id={run_id}: workflow not found"
                )
                return False

            if task_info.status is not LocalRunStatus.RUNNING:
                logger.info(
                    f"[LocalRunExecutor] Cannot cancel "
                    f"thread_id={thread_id} run_id={task_info.run_id}: "
                    f"status={task_info.status}"
                )
                return False

            task_info.cancel_event.set()
            task_info.explicit_cancel = True
            # Only ever raise user_stop; never let a later system cancel
            # (user_initiated=False, e.g. graceful shutdown) downgrade a turn the
            # user explicitly stopped — that would mislabel it as system-cancelled.
            # A user's stop also wins over a restart's, so nothing resumes it.
            if user_initiated:
                task_info.user_stop = True
                task_info.restart = False
            elif (restart or lost_computer is not None) and not task_info.user_stop:
                task_info.restart = True
                task_info.lost_computer = lost_computer
            if task_info.inner_task and not task_info.inner_task.done():
                task_info.inner_task.cancel()
            logger.debug(
                f"[LocalRunExecutor] Cancellation signaled: "
                f"thread_id={thread_id} run_id={task_info.run_id}"
            )
            return True

    async def cancel_stale_workflow(
        self,
        thread_id: str,
        timeout: float = 10.0,
        *,
        is_stale: Optional[Callable[[str], bool]] = None,
    ) -> bool:
        """Cancel a stale workflow on the given thread. ``is_stale`` judges
        the workspace that workflow runs in, which for a Home turn in its
        stand-in is not the thread's own."""
        async with self.task_lock:
            task_info = self._find_active_for_thread(thread_id)
            if not task_info or task_info.metadata.get("own_session"):
                return False
            runs_in = task_info.metadata.get("runs_in") or task_info.metadata.get(
                "workspace_id"
            )
            if is_stale is not None and not is_stale(runs_in):
                return False

            task_info.cancel_event.set()
            task_info.explicit_cancel = True

            if task_info.inner_task and not task_info.inner_task.done():
                task_info.inner_task.cancel()
            stale_task = task_info.task

        if stale_task and not stale_task.done():
            done, _ = await asyncio.wait({stale_task}, timeout=timeout)
            if not done:
                logger.warning(
                    f"[LocalRunExecutor] Stale workflow thread_id={thread_id} "
                    f"did not exit within {timeout}s"
                )
        return True

    async def wait_for_admission(
        self,
        thread_id: str,
    ) -> tuple[
        Literal["fresh", "running", "stopping", "compacting"],
        Optional[Dict[str, Any]],
    ]:
        """Decide whether a new turn can start on ``thread_id``.

        Delegates to ``runs.admission.wait_for_admission``, lending it this
        process's task registry as the stopping-teardown fast path.
        """
        return await admission.wait_for_admission(
            thread_id, local_task_probe=self._local_task_probe
        )

    async def _local_task_probe(
        self, thread_id: str, run_id: str
    ) -> Optional[asyncio.Task]:
        """The run's writer task when THIS worker hosts it, else None."""
        async with self.task_lock:
            info = self.executions.get((thread_id, run_id))
            return info.task if info else None
