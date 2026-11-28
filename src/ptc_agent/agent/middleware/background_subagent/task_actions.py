"""Task-tool action routing: init / update / resume / stop for background subagents.

``handle_task_action`` is the dispatcher behind
``BackgroundSubagentMiddleware.awrap_tool_call``; init and resume share the
writer spawn pipeline in ``_spawn_writer``.
"""

import asyncio
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, get_args

import structlog
from langchain_core.messages import ToolMessage
from langgraph.prebuilt.tool_node import ToolCallRequest
from langgraph.types import Command

from ptc_agent.agent.middleware.background_subagent.context import (
    current_background_agent_id,
    current_background_tool_call_id,
    hand_off_steer_resume,
    steer_resume_busy,
    steer_resume_final,
)
from ptc_agent.agent.middleware.background_subagent.registry import (
    BackgroundTask,
    TaskWriterLive,
)
from ptc_agent.agent.middleware.background_subagent.task import (
    WORKFLOW_SUBAGENT_TYPE,
    TaskAction,
    bare_task_id,
    missing_task_argument,
    resume_call,
    task_not_found,
)
from ptc_agent.agent.middleware.background_subagent.spawn import (
    SpawnSetupError,
    SpawnStoppedError,
    TaskRunRefused,
    settle_never_started,
    spawn_task_writer,
    stopped_launch_artifact,
)
from ptc_agent.config.agent import TaskAsk, TaskModel, TaskModelRefused
from src.llms.model_identity import client_effort
from src.llms.reasoning import DELEGATED_LEVELS, effort_shortfall

if TYPE_CHECKING:
    from ptc_agent.agent.middleware.background_subagent.middleware import (
        BackgroundSubagentMiddleware,
    )

logger = structlog.get_logger(__name__)


def _truncate_description(description: str, max_sentences: int = 2) -> str:
    """Return the first N sentences of description (period-delimited)."""
    sentences = []
    remaining = description
    for _ in range(max_sentences):
        period_idx = remaining.find(".")
        if period_idx == -1:
            sentences.append(remaining)
            break
        sentences.append(remaining[: period_idx + 1])
        remaining = remaining[period_idx + 1 :].lstrip()
        if not remaining:
            break
    return " ".join(sentences)


async def handle_task_action(
    mw: "BackgroundSubagentMiddleware",
    request: ToolCallRequest,
    handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
) -> ToolMessage | Command:
    """Route an intercepted Task tool call by its ``action`` argument, once
    the arguments that action requires are there (``missing_task_argument``).

    1. ``action="update"`` + ``task_id`` → send a follow-up into the running task
    2. ``action="resume"`` + ``task_id`` → reset a completed or stopped task and respawn it
    3. ``action="stop"`` + ``task_id`` → stop the running task, leaving it resumable
    4. ``action="init"`` (default) → new task spawn
    """
    tool_call = request.tool_call
    tool_call_id = tool_call.get("id", "unknown")
    if not tool_call_id or tool_call_id == "unknown":
        raise RuntimeError("Tool call ID is required for background tasks")
    args = tool_call.get("args", {})
    action = args.get("action", "init")
    if action not in get_args(TaskAction):
        # Malformed: the Task tool's own schema refuses it in place.
        return await handler(request)
    if missing := missing_task_argument(action, args.get("description"), args.get("prompt")):
        return _refusal(missing, tool_call_id)
    description = args.get("description") or ""
    prompt = args.get("prompt") or ""
    target_task_id = bare_task_id(args.get("task_id"))
    subagent_type = args.get("subagent_type")
    model = args.get("model")
    if model is not None and not isinstance(model, str):
        # Malformed: the Task tool's own schema refuses it in place.
        return await handler(request)
    effort = args.get("effort")
    if effort is not None and effort not in DELEGATED_LEVELS:
        # Malformed: the Task tool's own schema refuses it in place.
        return await handler(request)
    ask = TaskAsk(model.strip() or None if model else None, effort)

    # Extract parent_thread_id for hydration fallback
    parent_thread_id = (
        (request.runtime.config.get("configurable") or {}).get("thread_id", "")
        if request.runtime
        else ""
    )

    # Extract the current turn's run_id from the LangGraph config so the
    # registry can stamp it on newly-spawned subagents without relying on
    # ``registry.current_run_id`` (which races when two concurrent turns
    # on the same thread share the per-thread registry). Config metadata
    # is the reliable channel: LangChain strips the top-level ``run_id``
    # from child configs by the time a tool call executes, while metadata
    # is inherited verbatim (build_graph_config stamps run_id into both).
    runtime_config = request.runtime.config if request.runtime else {}
    current_run_id = (runtime_config.get("metadata") or {}).get(
        "run_id"
    ) or runtime_config.get("run_id")

    if action == "stop":
        return await _handle_stop(
            mw,
            target_task_id=target_task_id,
            parent_thread_id=parent_thread_id,
            tool_call_id=tool_call_id,
        )
    if action == "update":
        if ask:
            return ToolMessage(
                content=(
                    "Error: model and effort apply to init and resume; a running "
                    "task keeps both."
                ),
                tool_call_id=tool_call_id,
                name="Task",
                status="error",
            )
        return await _handle_update(
            mw,
            target_task_id=target_task_id,
            subagent_type=subagent_type,
            description=description,
            prompt=prompt,
            parent_thread_id=parent_thread_id,
            tool_call_id=tool_call_id,
            input_id=_call_input_id(request, tool_call_id),
        )
    elif action == "resume":
        return await _handle_resume(
            mw,
            request,
            handler,
            target_task_id=target_task_id,
            subagent_type=subagent_type,
            description=description,
            prompt=prompt,
            args=args,
            ask=ask,
            parent_thread_id=parent_thread_id,
            tool_call_id=tool_call_id,
            current_run_id=current_run_id,
        )
    if (subagent_type or "general-purpose") not in mw.subagent_types:
        # The Task tool refuses a type it has no graph for before it starts
        # anything, so the call runs in place: spawned, the refusal reached
        # the model only after a reply saying the subagent was deployed. An
        # omitted type means general-purpose, which the user can turn off.
        return await handler(request)
    return await _handle_init(
        mw,
        request,
        handler,
        subagent_type=subagent_type,
        description=description,
        prompt=prompt,
        ask=ask,
        tool_call_id=tool_call_id,
        current_run_id=current_run_id,
    )


async def _resolve_model(
    mw: "BackgroundSubagentMiddleware", ask: TaskAsk, subagent_type: str
) -> TaskModel | TaskModelRefused | None:
    """What ``ask`` runs one task of ``subagent_type`` on, gated as the
    turn's own model was (``TaskModelResolver.resolve``)."""
    if mw.task_models is None:
        return TaskModelRefused(
            "Error: a task cannot be given a model or effort of its own here. "
            "Leave model and effort out.",
            "a task cannot be given a model or effort of its own here",
        )
    try:
        return await mw.task_models.resolve(ask, subagent_type)
    except Exception:
        logger.warning(
            "task model resolution failed", model=ask.model, effort=ask.effort, exc_info=True
        )
        return TaskModelRefused(
            f"Error: {ask.model or 'its model'} could not be checked just now. Try "
            "again, or leave model and effort out.",
            "it could not be checked just now",
        )


async def _last_ask(mw: "BackgroundSubagentMiddleware", task: BackgroundTask) -> TaskAsk:
    """What a resume naming nothing runs the task on: what its last run was
    asked for, read off the ledger, since another worker may have resumed it
    on something else since; with no ledger, the one this process kept. A
    failed read raises: the subagent's own in its place would be recorded on
    the new run, and every later resume would follow it."""
    ledger = mw.registry.run_ledger
    if ledger is None:
        return task.ask or TaskAsk()
    row = await ledger.get_latest_run(task.task_id)
    return TaskAsk.from_facts((row or {}).get("replay_facts") or {})


def _refusal(content: str, tool_call_id: str) -> ToolMessage:
    return ToolMessage(content=content, tool_call_id=tool_call_id, name="Task", status="error")


def _settle_resume_failure(task: BackgroundTask, exc: Exception) -> None:
    """Pre-spawn settle for a resume: errored, not inert.

    The task's durable result survives in its ``task:{id}`` checkpoint, so a
    resume that never got off the ground has to leave the entry resumable —
    marking it never-started would both bar the retry and mark the result
    seen, silently dropping the turn notification.
    """
    task.terminal_status = "error"
    task.error = f"resume setup failed before spawn: {exc}"


async def _hand_off_steers(
    mw: "BackgroundSubagentMiddleware",
    task: BackgroundTask,
    task_run_id: str,
    tool_call_id: str,
) -> ToolMessage | None:
    """Hand the steers a resume opens with to the run it admitted, before the
    writer starts. Its first model call confirms them, once its opener is
    checkpointed, and its ending settles them if it never gets there: no
    worker lost in between takes them with it. A hand-off that fails
    refuses the resume, so the launching run gives them back."""
    try:
        if await hand_off_steer_resume(task.task_id, task_run_id):
            return None
        error: Exception = RuntimeError("its messages were no longer held for it")
    except Exception as e:
        error = e
    logger.warning(
        "steer hand-off to the resumed run failed",
        task_id=task.task_id,
        task_run_id=task_run_id,
        error=str(error),
    )
    await mw._abort_admitted_run(task, error)
    _settle_resume_failure(task, error)
    return ToolMessage(
        content=(
            f"Error: could not resume {task.display_id}: its messages could "
            f"not be handed to the new run. Try again."
        ),
        tool_call_id=tool_call_id,
        name="Task",
        status="error",
    )


async def _spawn_writer(
    mw: "BackgroundSubagentMiddleware",
    task: BackgroundTask,
    request: ToolCallRequest,
    handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    *,
    prompt: str,
    description: str,
    tool_call_id: str,
    action: str,
) -> ToolMessage | None:
    """The Task tool's face on the canonical spawn (``spawn_task_writer``).

    Adds only what the tool call needs: a ToolMessage per refusal instead of
    an exception, and the resume settle — a failed resume keeps its durable
    result in the ``task:{id}`` checkpoint, so the entry stays resumable
    rather than going inert. Returns None once the writer is spawned.
    """
    resume = action == "resume"
    try:
        await spawn_task_writer(
            mw,
            task,
            handler,
            prompt=prompt,
            label="Resumed background subagent" if resume else "Background subagent",
            name=(
                f"background_subagent_resume_{task.display_id}"
                if resume
                else f"background_subagent_{task.display_id}"
            ),
            action=action,
            request=request,
            description=description,
            on_setup_failure=(
                _settle_resume_failure if resume else settle_never_started
            ),
        )
    except SpawnSetupError:
        return ToolMessage(
            content=(
                f"Error: could not resume {task.display_id} — setup "
                f"failed before the subagent spawned. Try again."
                if resume
                else f"Error: could not start {task.display_id} — setup "
                f"failed before the subagent spawned. Try again."
            ),
            tool_call_id=tool_call_id,
            name="Task",
            status="error",
        )
    except SpawnStoppedError:
        return ToolMessage(
            content=(
                f"Background subagent {task.display_id} was stopped "
                + ("before the resume started." if resume else "before it started.")
            ),
            tool_call_id=tool_call_id,
            name="Task",
            artifact=stopped_launch_artifact(),
        )
    return None


def _call_input_id(request: ToolCallRequest, tool_call_id: str) -> str | None:
    """The follow-up's key, from the model message that made the call, so a
    Retry that runs a saved call again gets the first acceptance back. The
    message id joins the call id because a provider may reuse call ids across
    turns; without it, the follow-up takes a fresh key."""
    state = getattr(request, "state", None)
    if not isinstance(state, dict):
        return None
    for message in reversed(state.get("messages") or []):
        calls = getattr(message, "tool_calls", None) or []
        if any(call.get("id") == tool_call_id for call in calls):
            if not message.id:
                return None
            return uuid.uuid5(uuid.NAMESPACE_URL, f"{message.id}:{tool_call_id}").hex
    return None


async def _handle_update(
    mw: "BackgroundSubagentMiddleware",
    *,
    target_task_id: str | None,
    subagent_type: str | None,
    description: str,
    prompt: str,
    parent_thread_id: str,
    tool_call_id: str,
    input_id: str | None = None,
) -> ToolMessage:
    """UPDATE: instruct a running task through the steer outbox."""
    resolved = await mw._resolve_or_error(
        target_task_id,
        parent_thread_id,
        tool_call_id,
        action_name="update",
    )
    if isinstance(resolved, ToolMessage):
        return resolved
    task = resolved

    if task.cancelled:
        return ToolMessage(
            content=f"Error: Task-{target_task_id} was cancelled and cannot be updated.",
            tool_call_id=tool_call_id,
            name="Task",
            status="error",
        )

    if task.terminal_status == "never_started":
        return ToolMessage(
            content=(
                f"Error: Task-{target_task_id} never started "
                f"({task.error}) — there is no running subagent to instruct. "
                f"Dispatch it again with action='init'."
            ),
            tool_call_id=tool_call_id,
            name="Task",
            status="error",
        )

    # Validate subagent_type if explicitly provided
    if subagent_type and subagent_type != task.subagent_type:
        return ToolMessage(
            content=f"Error: Task-{target_task_id} is a '{task.subagent_type}' agent, not '{subagent_type}'.",
            tool_call_id=tool_call_id,
            name="Task",
            status="error",
        )

    if not task.is_pending:
        return ToolMessage(
            content=f"Error: Task-{target_task_id} is not running. Use action='resume' to resume a completed or stopped task.",
            tool_call_id=tool_call_id,
            name="Task",
            status="error",
        )

    state, detail = await mw._admit_followup(task, prompt, input_id=input_id)
    if state == "accepted":
        input_id = detail
        task.last_updated_at = time.time()
        logger.info(
            "Queued follow-up for running task",
            task_id=target_task_id,
            display_id=task.display_id,
            input_id=input_id,
        )
        return ToolMessage(
            content=f"Follow-up sent to **{task.display_id}**. The subagent will receive your instructions before its next reasoning step.",
            tool_call_id=tool_call_id,
            name="Task",
            additional_kwargs={
                "task_artifact": {
                    "task_id": task.task_id,
                    "task_run_id": task.task_run_id,
                    "action": "update",
                    "description": description,
                    "prompt": prompt,
                    "input_id": input_id,
                }
            },
        )
    if state == "not_running" and detail:
        # The run ended between the liveness check above and admission.
        return ToolMessage(
            content=(
                f"Error: Task-{target_task_id} finished "
                f"({detail}) before the follow-up could be "
                f"delivered. Read its result with "
                f"TaskOutput(task_id='{target_task_id}'), or use action='resume' to "
                f"continue it with new instructions."
            ),
            tool_call_id=tool_call_id,
            name="Task",
            status="error",
        )
    return ToolMessage(
        content=f"Error: Could not deliver follow-up to {task.display_id} -- message queue not available.",
        tool_call_id=tool_call_id,
        name="Task",
        status="error",
    )


_STOP_WAIT_S = 10.0
"""How long a stop waits for this worker's own writer of the task to end."""


async def _handle_stop(
    mw: "BackgroundSubagentMiddleware",
    *,
    target_task_id: str | None,
    parent_thread_id: str,
    tool_call_id: str,
) -> ToolMessage:
    """STOP: the user's stop of a task of this thread, settled as the agent's
    through the run ledger's port (@@@@stop_task_for_agent@@@@), so it reaches a
    writer on any worker."""
    resolved = await mw._resolve_or_error(
        target_task_id, parent_thread_id, tool_call_id, action_name="stop"
    )
    if isinstance(resolved, ToolMessage):
        return resolved
    task = resolved
    if task.terminal_status == "never_started":
        return _refusal(
            f"Error: {task.display_id} never started ({task.error}), so there is "
            f"nothing to stop.",
            tool_call_id,
        )
    cannot_stop = f"Error: could not stop {task.display_id} just now. Try again."
    ledger = mw.registry.run_ledger
    if ledger is None:
        return _refusal(cannot_stop, tool_call_id)
    # This worker's own writer ends the run, so it is the one thing to wait
    # on here; any other writer is waited on through the ledger.
    writer = task.asyncio_task if task.asyncio_task and not task.asyncio_task.done() else None
    try:
        outcome = await ledger.stop_task_for_agent(task.task_id, wait=writer is None)
    except Exception:
        logger.warning("task stop failed", task_id=task.task_id, exc_info=True)
        return _refusal(cannot_stop, tool_call_id)
    if outcome == "stopping" and writer is not None:
        await asyncio.wait({writer}, timeout=_STOP_WAIT_S)
        if writer.done():
            outcome = "stopped"
    if outcome == "not_found":
        return _refusal(task_not_found(task.task_id), tool_call_id)
    if outcome in ("already_stopped", "already_finished"):
        ended = "was already stopped" if outcome == "already_stopped" else "already finished"
        return _refusal(
            f"Error: {task.display_id} {ended}, so there is nothing to stop. "
            f'TaskOutput(task_id="{task.task_id}") has what it left.',
            tool_call_id,
        )
    logger.info("Stopped task for the agent", task_id=task.task_id, outcome=outcome)
    resume = (
        ""
        if task.subagent_type == WORKFLOW_SUBAGENT_TYPE
        else f" Its prior work is preserved: {resume_call(task.task_id)} continues "
        f"it with new instructions."
    )
    return ToolMessage(
        content=(
            f"Stopped **{task.display_id}**."
            if outcome == "stopped"
            else f"Stopping **{task.display_id}**; it is still winding down."
        )
        + " It does not report back."
        + resume,
        tool_call_id=tool_call_id,
        name="Task",
    )


async def _handle_resume(
    mw: "BackgroundSubagentMiddleware",
    request: ToolCallRequest,
    handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    *,
    target_task_id: str | None,
    subagent_type: str | None,
    description: str,
    prompt: str,
    args: dict[str, Any],
    parent_thread_id: str,
    tool_call_id: str,
    current_run_id: str | None,
    ask: TaskAsk,
) -> ToolMessage:
    """RESUME: reset a completed task and respawn it in the background.

    The run goes on what ``ask`` names, else what the task last ran on,
    resolved again here: a model the user could run then may be off their
    plan or out of keys now.
    """
    resolved = await mw._resolve_or_error(
        target_task_id,
        parent_thread_id,
        tool_call_id,
        action_name="resume",
    )
    if isinstance(resolved, ToolMessage):
        return resolved
    task = resolved

    # Never-started tasks are refused here rather than retried through the
    # resume pipeline: there is no checkpoint to continue from, and a resume
    # would re-admit a ledger row for work that has to go back through init
    # (a refused workflow run task would come back as an unknown subagent).
    if task.terminal_status == "never_started":
        return ToolMessage(
            content=(
                f"Error: Task-{target_task_id} never started "
                f"({task.error}) — there is nothing to resume. Dispatch it "
                f"again with action='init'."
            ),
            tool_call_id=tool_call_id,
            name="Task",
            status="error",
        )

    # A workflow run's task is a driver entry, not a subagent. Resuming it
    # would admit a fresh ledger row and hand it to the ordinary spawn path,
    # which answers an unknown type with prose *as a successful result* — so
    # the new run completes, becomes the task's latest, and TaskOutput starts
    # resolving against it instead of the workflow's archived result. Refused
    # before admission for the same reason `never_started` is: the damage is
    # the row, not the spawn.
    if task.subagent_type == WORKFLOW_SUBAGENT_TYPE:
        return ToolMessage(
            content=(
                f"Error: Task-{target_task_id} is a workflow run and cannot be "
                f'resumed. Use TaskOutput(task_id="{target_task_id}") for its '
                f"result, or RunWorkflow to start a new run."
            ),
            tool_call_id=tool_call_id,
            name="Task",
            status="error",
        )

    # Validate subagent_type if explicitly provided
    if subagent_type and subagent_type != task.subagent_type:
        return ToolMessage(
            content=f"Error: Task-{target_task_id} is a '{task.subagent_type}' agent, not '{subagent_type}'.",
            tool_call_id=tool_call_id,
            name="Task",
            status="error",
        )

    # The Task tool refuses a type it has no graph for, but a resume reaches
    # it only inside the spawned writer: by then the reply has said the task
    # resumed, and the admission and reset below have made the refusal its
    # latest run. Running in place, as an init does, would lose the task's
    # own type to the tool's general-purpose fallback.
    if task.subagent_type not in mw.subagent_types:
        # Local: subagent imports middleware, which imports this module.
        from ptc_agent.agent.middleware.background_subagent.subagent import (
            _unknown_type_refusal,
        )

        return ToolMessage(
            content=_unknown_type_refusal(
                task.subagent_type, sorted(mw.subagent_types), resuming=True
            ),
            tool_call_id=tool_call_id,
            name="Task",
            status="error",
        )

    locally_live = (
        task.asyncio_task is not None and not task.asyncio_task.done()
    )
    if locally_live:
        return ToolMessage(
            content=f"Error: Task-{target_task_id} is still running. Use action='update' to send instructions to a running task.",
            tool_call_id=tool_call_id,
            name="Task",
            status="error",
        )
    # Claim the resume before the first await: two parallel resume
    # calls in one model step would otherwise both observe not-live
    # and double-spawn writers for one namespace (the session fence
    # is idempotent for this run and admits both).
    if task.task_id in mw._resume_claims:
        return ToolMessage(
            content=f"Error: Task-{target_task_id} is already being resumed. Use action='update' to send instructions to it.",
            tool_call_id=tool_call_id,
            name="Task",
            status="error",
        )
    mw._resume_claims.add(task.task_id)
    try:
        # Before the fence, so a refused model holds nothing once the claim
        # drops on the way out.
        try:
            runs = ask if ask.complete else ask.over(await _last_ask(mw, task))
        except Exception:
            logger.warning("latest run read failed", task_id=task.task_id, exc_info=True)
            return _refusal(
                f"Error: the model {task.display_id} last ran on could not be checked "
                "just now. Try again.",
                tool_call_id,
            )
        override = await _resolve_model(mw, runs, task.subagent_type) if runs else None
        if isinstance(override, TaskModelRefused):
            # A model carried over is one the agent never named on this call.
            carried = runs.model if ask.model is None else None
            return _refusal(
                override.message
                if carried is None
                else (
                    f"Error: {task.display_id} ran on {carried}, which is not available now "
                    f"({override.reason}). Resume it with model set to another from "
                    "`la models list`."
                ),
                tool_call_id,
            )
        if mw.namespace_owner is not None:
            # Not live in THIS process: the namespace lock is the
            # cluster-wide arbiter. Contended = a writer on another
            # worker (or a prior run's tail) still owns it; free =
            # safe to resume even if a stale meta/hydration said
            # "running".
            if not await mw._acquire_task_ns(task.task_id):
                return ToolMessage(
                    content=(
                        f"Error: Task-{target_task_id} is still running "
                        f"(its writer is live elsewhere). Use "
                        f"action='update' to send instructions to it."
                    ),
                    tool_call_id=tool_call_id,
                    name="Task",
                    status="error",
                )
        elif task.is_pending:
            # No fence available (single-writer deployment): a pending
            # task here means a registered-but-unstarted local writer.
            return ToolMessage(
                content=f"Error: Task-{target_task_id} is still running. Use action='update' to send instructions to a running task.",
                tool_call_id=tool_call_id,
                name="Task",
                status="error",
            )

        logger.info(
            "Resuming completed task in background",
            task_id=target_task_id,
            display_id=task.display_id,
            checkpoint_ns=task.task_id,
        )

        # A resume is a NEW run: bear its ledger row under the fence
        # BEFORE the v1 reset destroys the prior round's streams — a
        # rejected resume must leave them intact.
        resume_run_id = current_run_id or mw.registry.current_run_id
        task.runs_on = override
        task.ask = runs
        try:
            admitted = await mw.admit_task_run(
                task,
                cause="resume",
                # Args aren't backfilled yet at admission time; a model
                # that omitted description would otherwise ledger the
                # schema default instead of the task's real one.
                description=args.get("description") or task.description or "",
                launch_tool_call_id=tool_call_id,
                parent_run_id=resume_run_id,
                # Held since the liveness arbitration above.
                acquire_fence=False,
            )
        except TaskRunRefused as refusal:
            # No settle: the task keeps the result of its last run and stays
            # resumable, so this refusal costs the model only a retry.
            if refusal.busy:
                steer_resume_busy(task.task_id)
            elif refusal.final:
                steer_resume_final(task.task_id)
            return ToolMessage(
                content=refusal.reason if refusal.whole
                else f"Error: could not start {task.display_id} — {refusal.reason}.",
                tool_call_id=tool_call_id,
                name="Task",
                status="error",
            )

        # This run owns the writer now: rebind run ownership so its
        # drain/stop teardown and collector account for the resumed
        # writer (the original spawner may be another, long-finalized
        # run — under whose id nothing would ever await it). Stamp
        # unconditionally: None is safe (collectors treat it as
        # claimable-by-any-run), whereas keeping the stale spawner id
        # detaches the writer from every run's teardown. The reset rebinds
        # both ids inside its reclaim, which first takes the usage an earlier
        # run spent, under the ids that spent it.
        await mw._reset_task_for_resume(
            task, task_run_id=admitted or None, spawned_run_id=resume_run_id
        )
        if admitted:
            failure = await _hand_off_steers(mw, task, admitted, tool_call_id)
            if failure is not None:
                return failure

        # Set ContextVars for the resumed task
        current_background_tool_call_id.set(task.tool_call_id)
        current_background_agent_id.set(task.agent_id)

        # Backfill args the model may omit on resume (the task already
        # carries them): the downstream Task tool schema requires
        # `description`, so a missing one would fail validation inside
        # the spawned writer — an instant no-op resume that still
        # reports success.
        arg_fills = {}
        if subagent_type is None:
            arg_fills["subagent_type"] = task.subagent_type
        if not args.get("description"):
            arg_fills["description"] = task.description or prompt[:200]
            description = arg_fills["description"]
        if arg_fills:
            args = {**args, **arg_fills}
            tool_call = {**request.tool_call, "args": args}
            request = request.override(tool_call=tool_call)

        failure = await _spawn_writer(
            mw,
            task,
            request,
            handler,
            prompt=prompt,
            description=description,
            tool_call_id=tool_call_id,
            action="resume",
        )
        if failure is not None:
            return failure
    finally:
        # Safe to drop once the writer is spawned (locally_live now
        # gates), and must drop on refusal/error so a later resume
        # can retry.
        mw._resume_claims.discard(task.task_id)

    short_description = _truncate_description(description, max_sentences=2)
    pseudo_result = (
        f"Resumed **{task.display_id}** in background with new instructions.\n"
        f"- Type: {task.subagent_type}\n"
        f"{_model_line(override)}"
        f"- New task: {short_description}\n"
        f"- Status: Running (resumed with full previous context)\n\n"
        f"You will be notified when it finishes."
    )

    return ToolMessage(
        content=pseudo_result,
        tool_call_id=tool_call_id,
        name="Task",
        additional_kwargs={
            "task_artifact": {
                "task_id": task.task_id,
                "task_run_id": task.task_run_id,
                "action": "resume",
                "description": description,
                "prompt": prompt,
                "type": task.subagent_type,
                **_model_artifact(override),
            }
        },
    )


def _model_line(override: TaskModel | None) -> str:
    """The reply's model line, with the level the run sends when its Task
    named one and a note where that is not the level named."""
    if override is None:
        return ""
    if override.effort is None:
        return f"- Model: {override.display_name}\n"
    runs_at = client_effort(override.client)
    line = f"- Model: {override.display_name}" + (f", effort {runs_at}\n" if runs_at else "\n")
    note = effort_shortfall(override.display_name, override.effort, runs_at)
    return line + (f"- Note: {note}\n" if note else "")


def _model_artifact(override: TaskModel | None) -> dict[str, str]:
    return {"model": override.name} if override is not None else {}


async def _handle_init(
    mw: "BackgroundSubagentMiddleware",
    request: ToolCallRequest,
    handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    *,
    subagent_type: str | None,
    description: str,
    prompt: str,
    tool_call_id: str,
    current_run_id: str | None,
    ask: TaskAsk,
) -> ToolMessage:
    """INIT (default): register, admit, and spawn a new background task."""
    if subagent_type is None:
        subagent_type = "general-purpose"

    # Before the task exists, so a refused model leaves nothing registered.
    override = await _resolve_model(mw, ask, subagent_type) if ask else None
    if isinstance(override, TaskModelRefused):
        return _refusal(override.message, tool_call_id)

    # Register the task first to get the task_id. A checkpoint
    # re-execution of an already-spawned call raises TaskWriterLive
    # (atomically, under the registry lock): re-registering would
    # displace the live writer's routing identity (events would
    # attribute to an inert replacement without its task_run_id/v2
    # stream) and ledger admission would reject the duplicate anyway
    # — answer idempotently with the live task instead.
    try:
        task = await mw.registry.register(
            tool_call_id=tool_call_id,
            description=description,
            prompt=prompt,
            subagent_type=subagent_type,
            asyncio_task=None,  # Will be set after task creation
            run_id=current_run_id,
        )
    except TaskWriterLive as exc:
        existing = exc.task
        logger.info(
            "Task tool call re-executed while its writer is alive; "
            "returning the existing task",
            tool_call_id=tool_call_id,
            task_id=existing.task_id,
        )
        return ToolMessage(
            content=(
                f"Background subagent already running: "
                f"**{existing.display_id}**\n"
                f"- Type: {existing.subagent_type}\n"
                f"- Status: Running in background\n\n"
                f"You will be notified when it finishes."
            ),
            tool_call_id=tool_call_id,
            name="Task",
            additional_kwargs={
                "task_artifact": {
                    "task_id": existing.task_id,
                    "task_run_id": existing.task_run_id,
                    "action": "init",
                    "description": existing.description,
                    "prompt": existing.prompt,
                    "type": existing.subagent_type,
                }
            },
        )
    logger.info(
        "Intercepting task tool call for background execution",
        tool_call_id=tool_call_id,
        task_id=task.task_id,
        display_id=task.display_id,
        subagent_type=subagent_type,
        description=description[:100],
        model_override=ask.model,
        effort_override=ask.effort,
    )

    task.runs_on = override
    task.ask = ask
    try:
        admitted = await mw.admit_task_run(
            task,
            cause="init",
            description=description,
            launch_tool_call_id=tool_call_id,
            parent_run_id=task.spawned_run_id,
        )
    except TaskRunRefused as refusal:
        # Nothing will ever run under this entry, so leave it inert — no
        # collector claims it and no scanner retries it.
        task.mark_never_started(refusal.settle_reason)
        return ToolMessage(
            content=refusal.reason if refusal.whole
            else f"Error: could not start {task.display_id} — {refusal.reason}.",
            tool_call_id=tool_call_id,
            name="Task",
            status="error",
        )
    task.task_run_id = admitted or None

    current_background_tool_call_id.set(tool_call_id)
    current_background_agent_id.set(task.agent_id)

    failure = await _spawn_writer(
        mw,
        task,
        request,
        handler,
        prompt=prompt,
        description=description,
        tool_call_id=tool_call_id,
        action="init",
    )
    if failure is not None:
        return failure

    # Return immediate pseudo-result with Task-N format
    short_description = _truncate_description(description, max_sentences=2)
    pseudo_result = (
        f"Background subagent deployed: **{task.display_id}**\n"
        f"- Type: {subagent_type}\n"
        f"{_model_line(override)}"
        f"- Task: {short_description}\n"
        f"- Status: Running in background\n\n"
        f"You will be notified when it finishes."
    )

    return ToolMessage(
        content=pseudo_result,
        tool_call_id=tool_call_id,
        name="Task",
        additional_kwargs={
            "task_artifact": {
                "task_id": task.task_id,
                "task_run_id": task.task_run_id,
                "action": "init",
                "description": description,
                "prompt": prompt,
                "type": subagent_type,
                **_model_artifact(override),
            }
        },
    )
