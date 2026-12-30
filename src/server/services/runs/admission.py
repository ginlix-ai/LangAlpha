"""Thread admission: the pre-START wait policy, RunScope, and the START entry.

``wait_for_admission`` decides whether a new turn may start on a thread
(ledger-driven, identical on every worker); ``RunScope`` owns the
admitted run's resources until handoff to the executor.

The burst-slot lease, the per-thread admission lock, and the open START row
were previously tracked by hand-rolled flags (``slot_owned`` /
``admission_held``) duplicated across both workflow generators, the HTTP
handlers, and the error path — 26 scattered release sites. RunScope is the
one state machine: it owns failure cleanup from admission until ownership is
handed to the executor (``transfer_to_executor``, at the BTM done-callback);
after that the executor/outbox owns the durable release. Every release is
idempotent under the ownership flag.
"""

import asyncio
import logging
from functools import partial
from typing import (
    TYPE_CHECKING,
    Any,
    Awaitable,
    Callable,
    Dict,
    Literal,
    NamedTuple,
    Optional,
)

from fastapi import HTTPException

from src.server.models.chat import ChatRequest

from src.config.settings import (
    get_admission_compaction_wait_timeout,
    get_checkpoint_flush_timeout,
    get_compaction_timeout,
)

# Module import (not symbol) so definition-site patches on
# usage_limits.release_burst_slot intercept every scope-routed release.
from src.server.dependencies import usage_limits

if TYPE_CHECKING:
    from src.server.database.runs.lifecycle import FinalizeResult
    from src.server.services.shared_workspaces.turn import TurnIdentity

logger = logging.getLogger(__name__)


class RunScope:
    def __init__(
        self, *, user_id: Optional[str], burst_slot_id: Optional[str]
    ) -> None:
        self._user_id = user_id
        self._burst_slot_id = burst_slot_id
        self._slot_owned = True
        self._handed_off = False
        self._admission_lock: Optional[asyncio.Lock] = None
        self._run_handle: Any = None

    @property
    def user_id(self) -> Optional[str]:
        """The sender this run is for."""
        return self._user_id

    @property
    def slot_owned(self) -> bool:
        return self._slot_owned

    @property
    def handed_off(self) -> bool:
        """The executor holds the run: an error from here on is the
        reader's, not the run's."""
        return self._handed_off

    @property
    def owned_run_handle(self) -> Any:
        """The open START row, only while this scope still owns cleanup.

        After handoff (or release) the run belongs to the executor — error
        paths must not finalize it from here.
        """
        return self._run_handle if self._slot_owned else None

    def attach_run(self, run_handle: Any) -> None:
        self._run_handle = run_handle

    def hold_admission(self, lock: asyncio.Lock) -> None:
        self._admission_lock = lock

    def release_admission(self) -> None:
        """Idempotent: safe from both the controlled paths and the finally."""
        if self._admission_lock is not None:
            self._admission_lock.release()
            self._admission_lock = None

    def hold_admission_until(self, task: asyncio.Future) -> None:
        """Hand the admission lock to ``task``, released once it is done.

        For a START that goes on after its request was cancelled: until it
        commits and is settled, the next send's admission would read the
        thread as idle and race it for the slot.
        """
        lock, self._admission_lock = self._admission_lock, None
        if lock is not None:
            task.add_done_callback(lambda _done: lock.release())

    async def release_slot(self) -> None:
        """Release the burst lease at most once from in-process paths.

        Detached and never suspending: error paths release first and settle
        after, often on a stream task a disconnect is cancelling, so this
        must give that cancellation no await to land on. The release itself
        still lands, since the lease spans the user's every thread."""
        if not self._slot_owned:
            return
        self._slot_owned = False
        from src.server.services.runs.coordinator import spawn_protected

        spawn_protected(
            usage_limits.release_burst_slot(self._user_id, self._burst_slot_id),
            "burst-slot-release",
        )

    def transfer_to_executor(self) -> None:
        """Executor's done-callback is armed — it owns cleanup from here."""
        self._slot_owned = False
        self._handed_off = True

    async def fail_open(
        self,
        reason: str,
        *,
        status: str = "cancelled",
        metadata: Optional[Dict[str, Any]] = None,
        sent_beside: Optional[Dict[str, Any]] = None,
    ) -> Optional["FinalizeResult"]:
        """Death-path teardown: release the lease and settle the open run.

        The caller is usually a stream task a client disconnect cancelled,
        and that cancellation is level-triggered: every await in its handler
        is cancelled again at once. So both steps start before the first
        suspension, side by side: the release never suspends, and
        ``fail_open_run`` settles in a protected task. A run left unsettled
        here keeps its thread's fence and 409s every later turn. The
        finalize's result, None when nothing was settled.
        """
        run_handle = self.owned_run_handle
        await self.release_slot()
        if run_handle is None:
            return None
        from src.server.services.runs.coordinator import RunCoordinator

        return await RunCoordinator.get_instance().fail_open_run(
            run_handle, reason, status=status, metadata=metadata, sent_beside=sent_beside
        )


# Margin added to the checkpoint-flush timeout when a new turn waits for a
# stopping turn's teardown to finish. Teardown does more than flush (subagent
# drain, registry clear, persist), so the wait must outlast the flush alone;
# past it, admission returns "stopping" → 409 retry rather than racing a
# second checkpoint writer.
ADMISSION_TEARDOWN_MARGIN_S = 2.0

# Admission floors its compaction wait at compaction_timeout + this margin so
# a healthy in-progress compaction is never 409'd before its own call budget
# self-terminates. The margin covers the compaction's post-LLM work (state
# write + persistence) and the except-handler cleanup that finally sets the
# guard's Event after the call returns or times out.
COMPACTION_ADMISSION_MARGIN_S = 20.0

# The answers of ``wait_for_admission`` that mean a turn or a mutation holds
# the thread. Each is also the code of the 409 a caller that may not steer
# gets (``admission_gate``), which is how an automation knows to wait.
BUSY_STATES = frozenset({"running", "stopping", "compacting"})

async def wait_for_admission(
    thread_id: str,
    *,
    local_task_probe: Callable[[str, str], Awaitable[Optional[asyncio.Task]]],
) -> tuple[
    Literal["fresh", "running", "stopping", "compacting"],
    Optional[Dict[str, Any]],
]:
    """Decide whether a new turn can start on ``thread_id``.

    Ledger-driven (v4 2.4c): the thread's in_progress row decides, so
    the answer is identical on every worker — a run live on a peer must
    route to steering, never to a doomed START. ``local_task_probe``
    (the executor registry's lookup) is consulted only as a fast path
    for awaiting a stopping run's teardown. Returns ``(state, active_row)``:

    - ``("fresh", None)`` — no live run: start a new turn.
    - ``("running", row)`` — a run is live (any worker): steer it
      (or 409 if steering fails). The row lets the caller run-stamp.
    - ``("stopping", row)`` — durable cancel intent whose teardown
      outlived the wait: 409 "stopping, retry" (never start a second
      writer while the checkpoint flush may still be running).
    - ``("compacting", None)`` — a thread mutation outlived the wait:
      409 "compacting, retry".
    """
    # Hold the new turn until any in-progress mutation finishes (a local
    # op's done-Event, or another worker's advertised op key), then read
    # the slot: an auto compaction leaves the turn's row in_progress
    # (caller steers); a manual mutation leaves no row (caller starts
    # fresh).
    from src.server.services.thread_mutation import ThreadMutationRunner

    runner = ThreadMutationRunner.get_instance()
    if await runner.is_mutating(thread_id):
        # Floor the wait at compaction_timeout + margin so a healthy
        # compaction is never 409'd before its own call budget self-
        # terminates and the runner's finally closes the op.
        backstop = max(
            get_admission_compaction_wait_timeout(),
            get_compaction_timeout() + COMPACTION_ADMISSION_MARGIN_S,
        )
        if not await runner.wait_until_idle(thread_id, timeout=backstop):
            logger.warning(
                f"[Admission] Mutation on thread {thread_id} "
                f"did not finish within admission wait; rejecting new turn "
                f"with 409 (compacting)"
            )
            return "compacting", None

    from src.server.database.runs import lifecycle as tl_db

    row = await tl_db.get_active_run(thread_id)
    if row is None:
        return "fresh", None
    if row["cancel_requested_at"] is None:
        return "running", row

    # Stopping: durable cancel intent on the live row. Wait for the
    # teardown to settle — awaiting the local task when this worker
    # hosts the run (NEVER bare-await: it ends via CancelledError, and
    # ``asyncio.wait`` swallows it), else polling the slot until a
    # peer's finalize or the recovery scanner clears it.
    run_id = str(row["conversation_response_id"])
    local_task = await local_task_probe(thread_id, run_id)
    timeout = get_checkpoint_flush_timeout() + ADMISSION_TEARDOWN_MARGIN_S
    logger.info(
        f"[Admission] Waiting for stopping run "
        f"({thread_id}, {run_id}) to finish teardown (timeout={timeout}s)"
    )
    if local_task is not None:
        await asyncio.wait({local_task}, timeout=timeout)
    else:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            current = await tl_db.get_active_run(thread_id)
            if (
                current is None
                or str(current["conversation_response_id"]) != run_id
            ):
                break
            await asyncio.sleep(1.0)

    row = await tl_db.get_active_run(thread_id)
    if row is None:
        return "fresh", None
    if row["cancel_requested_at"] is None:
        # A new run raced in while the stopped one drained.
        return "running", row
    logger.warning(
        f"[Admission] Stopping run on {thread_id} still live "
        f"after {timeout}s; rejecting new turn with 409"
    )
    return "stopping", row


class KeyedRun(NamedTuple):
    """The run that took a key's message. ``steered`` when the message went
    into it as a steer: its turn is another message's, so a client must not
    retry or adopt it as the send's own."""

    run: Dict[str, Any]
    steered: bool


def steer_idempotency_key(request_key: str) -> str:
    """A user steer's outbox key, which START's idempotency check matches."""
    return f"steer:{request_key}"


async def send_steer_now(thread_id: str, request_key: str, user_id: str) -> bool:
    """Mark the user's own queued steer Send now; false once it was read or
    settled."""
    from src.server.database.runs import steers as steers_db

    return await steers_db.send_steer_now(
        ordering_key=steers_db.steer_ordering_key(thread_id),
        idempotency_key=steer_idempotency_key(request_key),
        user_id=user_id,
    )


async def take_back_steer(
    thread_id: str, request_key: str, user_id: str
) -> Optional[Dict[str, Any]]:
    """Give the user back their own message while no turn has read it."""
    from src.server.database.runs import steers as steers_db

    return await steers_db.take_back_steer(
        thread_id,
        idempotency_key=steer_idempotency_key(request_key),
        user_id=user_id,
    )


def steer_job_run_id(job: Dict[str, Any]) -> tuple[Optional[str], bool]:
    """The run a steer job names, and whether the message went into it as a
    steer: the turn it became (its own input, so not steered), else the run
    holding it, else the run it was sent into."""
    payload = job.get("payload") or {}
    if payload.get("dispatched_run_id"):
        return str(payload["dispatched_run_id"]), False
    run_id = payload.get("steered_run_id") or job.get("run_id")
    return (str(run_id) if run_id else None), True


async def run_named_by_key(
    thread_id: str, request_key: str, *, except_job_id: Optional[str] = None
) -> Optional[KeyedRun]:
    """The run that took this key's message: the one it started, else the
    one its steer job names. None when the key reached no run.

    ``except_job_id`` is the steer job a server-posted turn carries, which
    names that turn's own message rather than a copy of it.
    """
    from src.server.database.runs import lifecycle as tl_db
    from src.server.database.runs import steers as steers_db

    existing = await tl_db.find_run_by_request_key(request_key)
    if existing is not None:
        return KeyedRun(existing, steered=False)
    job = await steers_db.get_steer_job(steer_idempotency_key(request_key))
    if job is None or (except_job_id and str(job["id"]) == str(except_job_id)):
        return None
    run_id, steered = steer_job_run_id(job)
    run = await tl_db.get_run(run_id) if run_id else None
    return KeyedRun(run, steered=steered) if run is not None else None


async def refuse_copy_read_as_steer(
    thread_id: str, request_key: str, conn, *, except_job_id: Optional[str] = None
) -> None:
    """START's last check of its key, with the thread's slot already held.

    Another copy of this send can have gone into a turn as a steer after this
    copy's admission read found the thread idle. A steer is admitted only
    into an in_progress run, and this START holds the thread's slot, so no
    steer with this key can be admitted after the read: it is final. Read on
    ``conn``, START's own connection, so it waits on no second pool slot
    under START's locks.
    """
    from src.server.database.runs import lifecycle as tl_db
    from src.server.database.runs import steers as steers_db

    if not await steers_db.steer_key_taken(
        conn, request_key, except_job_id=except_job_id
    ):
        return
    job = await steers_db.get_steer_job(steer_idempotency_key(request_key), conn=conn)
    run_id, steered = steer_job_run_id(job) if job else (None, True)
    run = await tl_db.get_run_brief(conn, run_id) if run_id else None
    raise tl_db.DuplicateRequestError(
        run
        or {
            "conversation_response_id": run_id,
            "conversation_thread_id": thread_id,
            "request_key": request_key,
            "status": None,
        },
        steered=steered,
    )


async def claim_steer_or_refuse(conn, steer_job_id: str, run_id: str) -> None:
    """Take the parked steer a server-posted turn carries, in START's
    transaction, or refuse the turn: a running turn already read it, or
    another turn took it."""
    from src.server.database.runs import steers as steers_db

    if not await steers_db.claim_steer_for_turn(conn, steer_job_id, run_id):
        raise HTTPException(
            status_code=409,
            detail={
                "code": "steer_taken",
                "message": "This message was already delivered.",
            },
        )


async def dedup_retransmit_or_raise(
    thread_id: str,
    request_key: Optional[str],
    *,
    except_job_id: Optional[str] = None,
) -> None:
    """Resolve a retransmitted request_key to the run that took it, or pass.

    Must run under the admission lock BEFORE any steering, fork, or retry
    path can act on the duplicate: steering would inject the retransmit
    into the live run as a new message; a fork retransmit would truncate
    the very rows holding the key. START's unique index and its steer check
    remain the race-safe backstop for keys that haven't produced a row yet,
    and the steer job's unique key for keys that haven't produced a steer.
    """
    if not request_key:
        return
    from src.server.services.runs.coordinator import DuplicateRequestError

    keyed = await run_named_by_key(
        thread_id, request_key, except_job_id=except_job_id
    )
    if keyed is not None:
        raise DuplicateRequestError(keyed.run, steered=keyed.steered)


async def resolve_retry_of(request: ChatRequest, thread_id: str):
    """Resolve and re-validate the attempt-chain predecessor for a retry.

    The /retry route validated latest-attempt + retryable-terminal before
    dispatch, but the generator may run later (dispatched flows), so the
    thread's latest attempt is read again: a retry it no longer names is
    refused here as stale, ahead of the slot or attempt conflict its START
    would meet first. A run that lands between this read and START is
    refused by START itself (``StaleRetryError``). Returns the predecessor
    row, or None when this isn't a retry.
    """
    if not request.retry_of_run_id:
        return None
    if request.fork_from_turn is not None:
        # A fork truncates; a retry chains. Combining them would truncate
        # first and then chain onto a deleted predecessor.
        raise HTTPException(
            status_code=400,
            detail="retry_of_run_id cannot be combined with fork_from_turn",
        )
    from src.server.database.runs import lifecycle as tl_db
    from src.server.services.runs.pending_input import can_retry

    prev = await tl_db.get_latest_attempt(thread_id)
    if prev is None or str(prev["conversation_response_id"]) != str(
        request.retry_of_run_id
    ):
        # Provenance is route-internal, so a predecessor gone from the thread
        # means a fork/delete truncated it after route validation.
        gone = await tl_db.get_run(request.retry_of_run_id)
        raise stale_retry(
            prev,
            "The run to retry no longer exists on this thread."
            if gone is None or str(gone["conversation_thread_id"]) != thread_id
            else "The run to retry is no longer the latest attempt.",
        )
    if not can_retry(prev):
        raise HTTPException(
            status_code=409,
            detail={
                "code": "not_retryable",
                "message": f"Run to retry is {prev['status']}, not a failed run.",
            },
        )
    return prev


def stale_retry(
    latest: Optional[dict],
    message: str = "The run to retry is no longer the latest attempt.",
) -> HTTPException:
    """The 409 for a retry whose run is no longer the thread's latest attempt.
    Its code is an admission conflict (``ADMISSION_CONFLICT_CODES``): the
    stream answers it as a refusal the client refreshes on, not as a failed
    turn to retry or resend."""
    return HTTPException(
        status_code=409,
        detail={
            "code": "stale_retry",
            "message": message,
            "latest_run_id": (
                str(latest["conversation_response_id"]) if latest else None
            ),
            "latest_status": latest["status"] if latest else None,
        },
    )


async def begin_run(
    request: "ChatRequest",
    *,
    scope: RunScope,
    thread_id: str,
    run_id: str,
    workspace_id: Optional[str],
    identity: "TurnIdentity",
    is_byok: bool,
    query_content,
    query_type,
    feedback_action,
    query_metadata: dict,
    fork,
    is_checkpoint_replay: bool,
    extra_run_metadata: Optional[dict] = None,
    in_start: Optional[Callable[[Any], Awaitable[None]]] = None,
    runs_in: Optional[str] = None,
    run_horizon: Optional[int] = None,
):
    """The one START-txn entrypoint: maps a ChatRequest onto the durable
    attempt chain — retries chain onto the failed run's turn, forked
    checkpoint replays pin their turn and reuse the preserved query row,
    everything else allocates MAX+1 — so the derivation can never drift
    between agent modes. ``fork`` (a ForkSpec) executes its truncation +
    checkpoint pin inside the same transaction.

    The run goes to ``scope``, even when START raised once its row had
    committed: no executor ever takes that run, so the turn's error path
    settles it, as the failed attempt ``/retry`` chains onto.

    A keyed START refuses, before it commits, a key another copy of the send
    already steered with (``refuse_copy_read_as_steer``), and a START posted
    for a parked steer claims that job in the same transaction
    (``claim_steer_or_refuse``). START runs in a task of its own, which a
    client leaving mid-START does not cancel: the run of a START whose
    request was cancelled is settled as stopped, message kept, once START
    is done. ``in_start`` runs inside that transaction too, on its
    connection, for a write that must commit with the run or not at all.
    ``runs_in`` is the workspace the turn runs in when not its thread's
    (``refuse_moved_off``)."""
    from uuid import uuid4

    from src.server.services.runs.coordinator import (
        QuerySpec,
        RunCoordinator,
        spawn_protected,
    )
    from src.server.database.runs.lifecycle import StaleRetryError
    from src.server.services.runs.pending_input import executor_input_stamp

    retry_of = await resolve_retry_of(request, thread_id)
    user_id, recorded_as = identity.sender, identity.recorded_as
    if identity.shared:
        # A shared workspace's turn: its sender must still reach the
        # workspace, and the thread it starts in, when the run commits. A
        # removal, an audience change or a starter making the thread private
        # since the route's check would have ended either.
        in_start = partial(
            _refuse_unreached_workspace,
            identity.owner,
            user_id,
            await _sender_seat(user_id),
            then=in_start,
        )
        in_start = partial(_refuse_private_thread, thread_id, user_id, then=in_start)
    row = dict(
        thread_id=thread_id,
        workspace_id=workspace_id,
        user_id=user_id,
        recorded_as=recorded_as,
        is_byok=is_byok,
    )
    # The response is replaced on regeneration. Tie the sender's receipt
    # to the question so an edit on another device invalidates it too.
    from src.server.database.runs.steers import SIDE_CHAT_MARKER, steer_receipt

    if (
        request.request_key and not is_checkpoint_replay and retry_of is None
        and isinstance(query_content, str) and SIDE_CHAT_MARKER in query_content
    ):
        query_metadata = {
            **query_metadata,
            "question_receipt": steer_receipt(f"{user_id}:{request.request_key}"),
        }
    started: list = []
    start = spawn_protected(
        RunCoordinator.get_instance().start_run(
            thread_id=thread_id,
            run_id=run_id,
            request_key=request.request_key,
            workspace_id=workspace_id,
            user_id=user_id,
            recorded_as=recorded_as,
            is_byok=is_byok,
            # A retry is another attempt at a turn whose first attempt wrote the
            # query row; rewriting it would let a retry change what was asked.
            query=(
                None
                if is_checkpoint_replay or retry_of is not None
                else QuerySpec(
                    query_id=str(uuid4()),
                    content=query_content,
                    query_type=query_type,
                    feedback_action=feedback_action,
                    metadata=query_metadata,
                )
            ),
            fork=fork,
            # A HITL answer resumes the pause it read; a hosted persistent
            # turn starts on the history it was judged on.
            run_horizon=request.resume_run_horizon if request.hitl_response else run_horizon,
            turn_index=(
                retry_of["turn_index"]
                if retry_of is not None
                else request.fork_from_turn
                if (fork is not None and is_checkpoint_replay)
                else None
            ),
            attempt_no=(retry_of["attempt_no"] + 1 if retry_of is not None else 1),
            retry_of_run_id=(
                str(retry_of["conversation_response_id"])
                if retry_of is not None
                else None
            ),
            # Durable on the row so the startup sweep can enqueue this run's
            # terminal hooks (burst release, watch clear) without any in-process
            # context surviving the crash.
            run_metadata={
                "user_id": user_id,
                "burst_slot_id": request.burst_slot_id,
                # /retry builds its attempt from the row, and a retry body
                # carries only the per-attempt model choices.
                **(
                    {"subagents_enabled": request.subagents_enabled}
                    if request.subagents_enabled is not None
                    else {}
                ),
                **(extra_run_metadata or {}),
            },
            pending_input=executor_input_stamp(request),
            on_started=started.append,
            before_commit=(
                partial(
                    _start_checks,
                    request,
                    thread_id=thread_id,
                    run_id=run_id,
                    then=in_start,
                    runs_in=runs_in,
                )
                if (
                    request.request_key
                    or request.steer_job_id
                    or request.checked_computer_id
                    or in_start
                )
                else None
            ),
        ),
        f"start-{run_id}",
        log_failure=False,
    )
    try:
        handle = await asyncio.shield(start)
    except StaleRetryError as e:
        # Raised before START commits, so there is no run to hold.
        raise stale_retry(e.latest) from e
    except Exception:
        committed = started[0] if started else await _committed_start(
            run_id, **row
        )
        if committed is not None:
            scope.attach_run(committed)
        raise
    except BaseException:
        # A cancel lands again on every await here, so a detached task waits
        # for START and settles its run.
        scope.hold_admission_until(
            spawn_protected(
                _settle_after_start(start, started, run_id, **row),
                f"start-settle-{run_id}",
            )
        )
        raise
    scope.attach_run(handle)
    return handle


async def _start_checks(
    request: "ChatRequest",
    conn,
    *,
    thread_id: str,
    run_id: str,
    then: Optional[Callable[[Any], Awaitable[None]]] = None,
    runs_in: Optional[str] = None,
) -> None:
    if request.request_key:
        await refuse_copy_read_as_steer(
            thread_id, request.request_key, conn, except_job_id=request.steer_job_id
        )
    if request.steer_job_id:
        await claim_steer_or_refuse(conn, request.steer_job_id, run_id)
    if then is not None:
        await then(conn)
    # After ``then``: a turn in Home's stand-in takes there the lock a
    # removal of the stand-in's computer holds, which this read relies on.
    if request.checked_computer_id:
        from src.server.database.workspace import refuse_moved_off

        await refuse_moved_off(
            conn, thread_id, request.checked_computer_id, runs_in=runs_in
        )


async def _refuse_private_thread(
    thread_id: str,
    user_id: str,
    conn,
    *,
    then: Optional[Callable[[Any], Awaitable[None]]] = None,
) -> None:
    """Read on START's connection: START has written the thread row by then,
    so this comes after any make-private that committed first, and one still
    to come waits on START's row lock and then sees this run."""
    from src.server.database.conversation.thread_reach import hidden, is_outside_conversation

    # A call to a workspace bot from another workspace's chat runs as its
    # caller in a conversation no one is the starter of; the send read their
    # reach of the chat, and what runs a turn there is the call alone.
    if await hidden([thread_id], user_id, conn=conn) and not await is_outside_conversation(
        thread_id, conn=conn
    ):
        raise HTTPException(status_code=404, detail="Thread not found")
    if then is not None:
        await then(conn)


async def _sender_seat(user_id: str):
    """The sender's seat, read before START: the auth service is never asked
    inside its transaction, so which teams they are in is as of here. A
    sender who may no longer use shared workspaces is refused as a thread
    they do not reach."""
    from src.server.services.shared_workspaces.access import caller_seat

    seat = await caller_seat(user_id)
    if seat is None:
        raise HTTPException(status_code=404, detail="Thread not found")
    return seat


async def _refuse_unreached_workspace(
    holder_id: str,
    user_id: str,
    seat,
    conn,
    *,
    then: Optional[Callable[[Any], Awaitable[None]]] = None,
) -> None:
    """Read on START's connection under the rows that grant the sender's
    reach (``reach_held``), so a removal or audience change either committed
    first and refuses the run, or waits for it and then stops it."""
    from src.server.database.shared_workspaces import reach_held

    if not await reach_held(conn, holder_id, user_id, seat.org_id, seat.team_ids):
        raise HTTPException(status_code=404, detail="Thread not found")
    if then is not None:
        await then(conn)


async def _settle_after_start(
    start: asyncio.Task, started: list, run_id: str, **identity: Any
) -> None:
    """Settle as stopped the run of a START whose request was cancelled.

    Waits for START itself, since a single read of the ledger can come before
    its COMMIT and leave the run open to fence the thread until recovery."""
    from src.server.services.runs.coordinator import RunCoordinator

    try:
        committed = await start
    except Exception:
        committed = started[0] if started else await _committed_start(
            run_id, **identity
        )
    if committed is not None:
        await RunCoordinator.get_instance().fail_open_run(
            committed, "client disconnected during START", status="cancelled"
        )


async def _committed_start(
    run_id: str,
    *,
    thread_id: str,
    workspace_id: Optional[str],
    user_id: Optional[str],
    recorded_as: Optional[str],
    is_byok: bool,
):
    """The run a failed START left open on the ledger, if its row committed.

    A commit whose acknowledgement was lost, or was still awaited when the
    request was cancelled, leaves an in_progress row that the request holding
    it cannot see from its own state."""
    from src.server.database.runs import lifecycle as tl_db
    from src.server.services.runs.coordinator import RunHandle
    from src.server.services.runs.pending_input import read_untaken_input

    try:
        row = await tl_db.get_run(run_id)
    except Exception:
        logger.warning(
            f"[START] Could not read run={run_id} after its START failed; "
            "the recovery scanner settles it if it committed",
            exc_info=True,
        )
        return None
    if row is None or row["status"] != "in_progress":
        return None
    return RunHandle(
        run_id=run_id,
        thread_id=thread_id,
        turn_index=row["turn_index"],
        attempt_no=row["attempt_no"],
        workspace_id=workspace_id,
        user_id=user_id,
        recorded_as=recorded_as,
        is_byok=is_byok,
        started_at=row["created_at"],
        # A disconnect settles this run as stopped, from the stamp START kept.
        pending_input=read_untaken_input(row),
    )
