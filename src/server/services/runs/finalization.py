"""State-free half of the run finalize: outcome classification, artifact
assembly, and the single terminal CAS.

Called from ``LocalRunExecutor._finalize_run``, which owns the
executor-local half (task-table reads, local terminal mark, post-terminal
effects). Everything here operates on values the caller resolved — no task
table, no locks.
"""

import asyncio
import logging
from dataclasses import dataclass, field, replace
from typing import Literal, Mapping, Optional

from harness.agent.middleware.image_capture import CAPTURE_TIMEOUT_SECONDS
from harness.core.sandbox.unreachable import unanswered_code
from src.config.settings import get_checkpoint_flush_timeout
from src.llms.claude_code import computer_lost
from harness.agent.wire import INTERRUPT_REASON_CREDIT_PAUSE
from src.server.contracts.run_times import run_times
from src.server.contracts.status import (
    COMPUTER_LOST_REASON,
    GATEWAY_OUTAGE_META,
    RESTART_INTERRUPTED_META,
    RESTART_REASON_META,
    bills_subagents,
    classify_interrupts,
    drew_nothing,
    run_end_stopper,
)
from src.server.database.runs.hook_jobs import (
    IDLE_COMPACTION_META,
    POSTED_NOTHING_META,
    PROMPT_SUGGESTION_META,
    REPLY_PAYER_META,
    WAKEUP_QUIET_META,
)
from src.server.database.runs.lifecycle import (
    ProducerRecord,
    RunOutcome,
    get_run_settled,
)
from src.server.services.prompt_suggestion.context import context_for
from src.server.services.answer_model import AnswerModel, ReplyModel, reply_model_fields
from src.server.services.thread_status import UNREAD
from src.server.services.runs.stream_errors import (
    COMPUTER_UNREACHABLE,
    failure_kind_metadata,
    model_call_failure,
    plan_stop_metadata,
    unreachable_failure,
    upstream_failure,
)
from src.server.utils.persistence_utils import (
    calculate_execution_time,
    get_token_usage_from_callback,
    get_tool_usage_from_handler,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class FinalizeVerdict:
    """What one finalize CAS settled, for the effects that follow it.

    ``applied`` gates every terminal business effect: only the winner runs
    them, with the status it adopted. A loser carries the survivor's status
    for its local mark and runs nothing. ``bills_subagents`` is read off the
    winning row, so a stop another worker took counts.
    """

    applied: bool
    status: str
    survivor_status: Optional[str] = None
    bills_subagents: bool = False
    #: Who stopped the winning row, when not its user: its account's
    #: suspension or its lost computer, which its ``run_end`` names so a
    #: reader tells it from the user's own stop (``run_end_stopper``).
    stopped_by: Optional[str] = None

    @property
    def concluded(self) -> bool:
        """The row is terminal. False only for a thrown finalize, which leaves
        it in_progress for recovery."""
        return self.applied or self.survivor_status is not None


async def classify_outcome(
    kind: Literal["stream_end", "cancelled", "failed"],
    *,
    handler,
    graph,
    thread_id: str,
    error: Optional[str],
) -> tuple[str, str, Optional[str], Optional[str], Optional[str]]:
    """In-band outcome classification -> (status, phase, interrupt_reason,
    pause_message, error). Interrupted-vs-completed comes from the streaming
    handler's durability barrier; the timeout-prone aget_state probe survives
    only for handler-less runs."""
    interrupt_reason: Optional[str] = None
    pause_message: Optional[str] = None
    if kind == "cancelled":
        status, phase = "cancelled", "cancellation"
    elif kind == "failed":
        status, phase = "error", "error"
    elif handler is not None and getattr(handler, "saw_interrupt", False):
        if handler.interrupt_verified:
            status, phase = "interrupted", "interrupt"
            # Already classified by the handler's durability barrier
            # (classify_interrupts over the buffered payloads) — never
            # respelled here.
            interrupt_reason = handler.interrupt_reason
            pause_message = handler.pause_message
        else:
            # I8: a pause that never reached the checkpointer must not
            # advertise resumability.
            status, phase = "error", "error"
            error = error or (
                "interrupt_not_durable: the pause was not checkpointed"
            )
    elif handler is not None:
        status, phase = "completed", "completion"
    else:
        # Handler-less run (defensive): legacy state probe as fallback.
        status, phase = "completed", "completion"
        try:
            if graph:
                snapshot = await asyncio.wait_for(
                    graph.aget_state({"configurable": {"thread_id": thread_id}}),
                    timeout=get_checkpoint_flush_timeout(),
                )
                if snapshot and snapshot.next:
                    status, phase = "interrupted", "interrupt"
                    interrupt_reason, pause_message = classify_interrupts(
                        intr
                        for task in (snapshot.tasks or ())
                        for intr in (getattr(task, "interrupts", ()) or ())
                    )
        except Exception:
            logger.warning(
                f"[Finalize] fallback state probe failed for "
                f"({thread_id}, ...)",
                exc_info=True,
            )
    return status, phase, interrupt_reason, pause_message, error


async def assemble_finalize_artifacts(
    key: tuple,
    *,
    metadata: dict,
    status: str,
    phase: str,
    interrupt_reason: Optional[str],
    pause_message: Optional[str],
    error: Optional[str],
    handler,
    cancelled_by_user: bool,
    workspace_id: Optional[str],
    recorded_as: Optional[str],
    stop_events: Optional[list[dict]] = None,
    exc: Optional[BaseException] = None,
    restart: bool = False,
) -> RunOutcome:
    """Build everything the finalize CAS writes: usage records, the persist
    metadata and the producer's record.

    ``stop_events`` are the subagent events a stop teardown drained from the
    tasks its kill evicted, which the caller passes only for a cancelled run.
    """
    execution_time = calculate_execution_time(metadata)
    thread_id = key[0]
    _, per_call_records = get_token_usage_from_callback(metadata, phase, thread_id)
    tool_usage = get_tool_usage_from_handler(metadata, phase, thread_id)

    persist_metadata = {
        "stock_code": metadata.get("stock_code"),
        "agent_llm_preset": metadata.get("agent_llm_preset", "default"),
        "deepthinking": metadata.get("deepthinking", False),
        "is_byok": metadata.get("is_byok", False),
    }
    for extra in ("workspace_id", "sandbox_id", "locale", "timezone"):
        if metadata.get(extra):
            persist_metadata[extra] = metadata[extra]
    if status == "cancelled":
        persist_metadata["cancelled_by_user"] = cancelled_by_user
        if restart:
            persist_metadata[RESTART_INTERRUPTED_META] = True
            if computer_lost(exc) is not None:
                persist_metadata[RESTART_REASON_META] = COMPUTER_LOST_REASON
    if exc is not None:
        config = getattr(handler, "agent_config", None)
        persist_metadata.update(model_call_failure(exc, config))
        if status == "error":
            kind = failure_kind_metadata(exc)
            persist_metadata.update(kind)
            if kind.get("error_kind") == COMPUTER_UNREACHABLE:
                # Which machine did not answer, as the live frame named it,
                # so a reload of a run that went mid-turn names it too.
                persist_metadata.update(
                    await unreachable_failure(exc, workspace_id=workspace_id)
                )
            if unanswered_code(exc) == "gateway_unreachable":
                persist_metadata[GATEWAY_OUTAGE_META] = True
            if kind.get("error_kind") == "upstream":
                # Who pays decides the card, so a reload of a run that sent
                # no frame words it as the live one would have.
                persist_metadata["upstream"] = upstream_failure(exc, config)
            persist_metadata.update(plan_stop_metadata(exc))
    # The pause's own words, which settling the run's automation relays. A
    # pause without words is stamped null, so settling knows there is
    # nothing to relay.
    if interrupt_reason == INTERRUPT_REASON_CREDIT_PAUSE:
        persist_metadata["credit_pause_message"] = pause_message
    persist_metadata.update(_silence(handler, status))
    answer = getattr(handler, "answer_model", None)
    if isinstance(answer, AnswerModel):
        persist_metadata.update(answer.settled_metadata(status=status))
    # Whether the completed turn owes the idle compaction job: only for a
    # user who opted in, so no one else's turn writes or reads anything for it.
    agent_config = getattr(handler, "agent_config", None)
    if agent_config is not None and agent_config.feature_enabled("idle_compaction"):
        persist_metadata[IDLE_COMPACTION_META] = True
    if payer := getattr(agent_config, "credential_payer", None):
        persist_metadata[REPLY_PAYER_META] = payer.payer
    if status == "completed" and agent_config is not None:
        if (context := context_for(agent_config)) is not None:
            persist_metadata[PROMPT_SUGGESTION_META] = context
    # Steering inputs archive on the owning response (v4 identity model:
    # steering = no run, no turn), from the steer rows this run confirmed
    # delivered.
    steering_inputs = await _delivered_steering_inputs(key)
    if steering_inputs:
        persist_metadata["steering_inputs"] = steering_inputs
    if not (workspace_id and recorded_as):
        # Usage rows need both; without them the ledger transition still
        # happens, billing artifacts are simply absent.
        per_call_records = None
        tool_usage = None

    return RunOutcome(
        status=status,
        interrupt_reason=interrupt_reason,
        metadata=persist_metadata,
        errors=[error] if error else None,
        execution_time=execution_time,
        per_call_records=per_call_records,
        tool_usage=tool_usage,
        record=await _producer_record(key, handler, stop_events, status),
        images=await _turn_images(key, metadata, handler),
    )


def _silence(handler, status: str) -> dict:
    """The stamps that make a settled turn news to nobody, from the stream
    handler's record. A turn that posted in its bot's conversation is news
    whatever else it did, a quiet ending included. A settle with no handler
    has no such record and announces the turn."""
    if handler is None or getattr(handler, "posted", False):
        return {}
    stamps: dict = {}
    # A wake turn the agent ended quietly, which the settle keeps the thread
    # seen over when it changed nothing.
    quiet = getattr(handler, "quiet", None)
    if quiet is not None:
        stamps[WAKEUP_QUIET_META] = {"changed": quiet["changed"]}
    # A turn the server posted in a bot's conversation shows only what it
    # posts, so one that completed posting nothing draws nothing. A quiet
    # ending that changed the plan is shown, so it is not stamped.
    if (
        status == "completed"
        and getattr(handler, "posted_nothing", False)
        and (quiet is None or not quiet["changed"])
    ):
        stamps[POSTED_NOTHING_META] = True
    return stamps


async def _delivered_steering_inputs(key: tuple) -> list[str]:
    """The steers this run read, oldest first. Empty on a read fault: the
    archive is a record, and the run must still settle."""
    from src.server.database.runs import steers as steers_db

    try:
        rows = await steers_db.list_delivered_steers(key[1])
    except Exception:
        logger.warning(
            f"[Finalize] delivered steers unreadable for run {key[1]}",
            exc_info=True,
        )
        return []
    return [row["content"] for row in rows if row.get("content")]


async def _turn_images(key: tuple, metadata: dict, handler) -> dict[str, str]:
    """The URL of every sandbox image the run's saved text names: those the
    model-time capture caught, and those it missed, captured now. The text
    keeps the paths, so the live view (through run_end) and a replay show
    these in their place."""
    return {
        **(handler.captured_images if handler is not None else {}),
        **await _late_images(key, metadata, handler),
    }


@dataclass(frozen=True)
class SettledRun:
    images: dict[str, str] | None = None
    posted_nothing: bool | None = None
    model: ReplyModel | None | object = UNREAD
    times: Mapping[str, int] = field(default_factory=dict)


async def settled_run(run_id: str) -> SettledRun:
    """Read the winning finalize's row for run_end, whoever emits it.
    A read fault costs the extra fields, never the terminal frame."""
    from src.server.services.history.replay.facts import images_of

    try:
        row = await get_run_settled(run_id)
    except Exception:
        logger.warning(f"[Finalize] settled row of run {run_id} unreadable", exc_info=True)
        return SettledRun()
    if row is None:
        return SettledRun()
    return SettledRun(
        images_of(row.get("replay_facts")), drew_nothing(row),
        reply_model_fields(row).get("reply_model", UNREAD),
        run_times(row),
    )


async def _late_images(key: tuple, metadata: dict, handler) -> dict[str, str]:
    """The URLs of the sandbox images the run's saved text names that the
    model-time capture missed. Captured on every ending,
    since a stopped, failed or paused run kept its earlier steps' text, and
    bounded like that capture: a run whose sandbox died must still settle."""
    artifact_hook = metadata.get("artifact_hook")
    image_paths = getattr(handler, "saved_image_paths", None)
    if not (artifact_hook and image_paths):
        return {}
    try:
        return await asyncio.wait_for(
            artifact_hook(image_paths), CAPTURE_TIMEOUT_SECONDS
        )
    except Exception:
        logger.warning(
            f"[Finalize] late image capture failed for {key}; left as paths",
            exc_info=True,
        )
        return {}


async def _producer_record(
    key: tuple, handler, stop_events, status: str
) -> Optional[ProducerRecord]:
    """The producer's record, or None when it cannot be read: a raise here
    would leave the row in_progress, where a missing record only costs the
    row its replay facts."""
    from src.server.services.history.committed import UNSAVED_RESULT_ENDINGS

    if handler is None:
        return None
    try:
        record = handler.record(stop_events)
        if status != "error":
            # Replay shows the frame only beside the failure the row records.
            record = replace(record, error_frame=None)
        if status not in UNSAVED_RESULT_ENDINGS:
            # Every step of a run that ended otherwise committed its notices.
            return replace(record, model_fallbacks=[])
        if record.provenance:
            record = replace(
                record, provenance=await _saved_provenance(key, record.provenance)
            )
        return record
    except Exception:
        logger.warning(f"[Finalize] producer record unavailable for {key}", exc_info=True)
        return None


async def _saved_provenance(key: tuple, provenance: list[dict]) -> list[dict]:
    """A stopped or failed run's provenance for the tool calls its
    checkpoints saved. The stop can land after one of a step's parallel calls
    streamed its sources and before the step saved its result, which the
    turn then never shows. Reads that outlast the flush timeout keep them
    all, as a lane whose read fails does."""
    from src.server.services.history.committed import saved_lane_provenance

    thread_id, run_id = key
    try:
        return await asyncio.wait_for(
            saved_lane_provenance(
                thread_id, provenance, run_id=run_id, log_tag="[Finalize]"
            ),
            timeout=get_checkpoint_flush_timeout(),
        )
    except Exception:
        logger.error(
            f"[Finalize] checkpoint reads failed for {key}; its provenance is "
            f"recorded unchecked",
            exc_info=True,
        )
        return provenance


async def drive_finalize_cas(
    key: tuple, handle, outcome, *, tail_drain=None
) -> FinalizeVerdict:
    """One finalize CAS, and the verdict the post-terminal effects act on.

    Winners adopt the row's final status (durable cancel intent can flip
    it); losers report the survivor's. A failed persist leaves the row
    in_progress, honest and recoverable, never a masked terminal turn.
    """
    from src.server.services.runs.coordinator import RunCoordinator

    status = outcome.status
    try:
        # 1.5: no post_commit DEL — the stream is retained to its
        # redis_event_ttl so post-terminal reconnects replay from
        # Redis and see the run_end frame appended after the commit.
        result = await RunCoordinator.get_instance().finalize_run(
            handle,
            outcome,
            tail_drain=tail_drain,
        )
        run = result.run or {}
        if result.applied:
            final_status = run.get("status")
            if final_status and final_status != status:
                logger.info(
                    f"[Finalize] finalize adopted durable "
                    f"cancel for {key}: {status} -> {final_status}"
                )
                status = final_status
            return FinalizeVerdict(
                applied=True,
                status=status,
                bills_subagents=bills_subagents(run),
                stopped_by=run_end_stopper(run),
            )
        survivor_status = run.get("status")
        logger.warning(
            f"[Finalize] lost finalize race for {key}: "
            f"row already {survivor_status} (wanted {status}); "
            f"terminal side effects skipped"
        )
        return FinalizeVerdict(
            applied=False, status=status, survivor_status=survivor_status
        )
    except Exception as e:
        from src.server.telemetry.sentry import capture_finalize_failure

        capture_finalize_failure(e, thread_id=key[0], run_id=key[1])
        logger.critical(
            f"[Finalize] FINALIZE FAILED for {key}: run row "
            f"remains in_progress for recovery",
            exc_info=True,
        )
        return FinalizeVerdict(applied=False, status=status)
