"""Steering for chat workflows.

A main-thread steer is a ``hook_outbox`` row (``admission_gate.wait_or_steer``
admits it), read by SteeringMiddleware before the thread's next model call.
A steer into a background subagent task is one too, on the task's chain
(``steer_subagent``), read by SubagentSteeringMiddleware.
"""

import logging
import time
from collections.abc import Sequence
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from fastapi import HTTPException

from harness.agent.middleware.runtime_context.surface import is_chat_app
from harness.agent.transcript.sender import MEMBER_SENDER_KEY, MemberSender
from src.server.contracts.status import WAITED_STEER_KEY
from src.server.models.additional_context import (
    MultimodalContext,
    SkillContext,
    WidgetContext,
)
from src.server.models.chat import ShownSend

if TYPE_CHECKING:
    from src.server.contracts.message_refs import OwnChat
    from src.server.models.chat import ChatRequest

# Same hard-coded logger name request_prep uses — existing log routing keys off it.
logger = logging.getLogger("src.server.handlers.chat_handler")


def reads_stop_as_answer(platform: str | None) -> bool:
    """Whether a turn's sender takes a stopped run for its answer: a chat
    app's gateway, whose turn so never waits for its computer by stopping."""
    return is_chat_app(platform)


def fresh_input_message_id(request, input_state) -> str | None:
    """The id of a fresh turn's own input message, or None.

    Steers sent before a fresh turn started go ahead of its input, so the
    model reads them in the order they were sent. A retry, a HITL resume and
    a checkpoint replay have no input of their own: a steer they read goes
    after whatever the thread already holds, where it was sent.
    """
    if request.retry_of_run_id or request.hitl_response:
        return None
    if not isinstance(input_state, dict):
        return None
    for message in reversed(input_state.get("messages") or []):
        if message.get("role") == "user" and message.get("id"):
            return str(message["id"])
    return None


async def open_with_steers_ahead(
    thread_id: str, run_id: str, request, input_state, chat: "OwnChat | None" = None
) -> str | None:
    """Put the steers sent before this fresh turn ahead of its input, and
    return the input's id (None for a turn with no input of its own).

    In the input itself, so the turn's input checkpoint holds them: a
    regenerate starts over from that checkpoint, and would otherwise lose
    what the model read ahead of the input. ``chat`` is the bot's own chat
    the turn is in, whose steers are numbered."""
    input_id = fresh_input_message_id(request, input_state)
    if not input_id:
        return None
    from harness.agent.middleware.steering import steers_ahead_message
    from src.server.services.report_back.steer import take_steers_ahead

    steers = await take_steers_ahead(thread_id, run_id, chat)
    if steers:
        messages = input_state["messages"]
        at = next(
            i
            for i, m in enumerate(messages)
            if isinstance(m, dict) and str(m.get("id")) == input_id
        )
        messages.insert(at, steers_ahead_message(steers, run_id))
    return input_id


async def opening_message_ref(
    request: "ChatRequest",
    chat: "OwnChat | None",
    run_id: str,
    text: str,
    file_names: Sequence[str],
    *,
    again: bool,
) -> str | None:
    """What its bot may call the message a turn opened on, in the bot's own
    chat (``services/bots/own_chat.py``). Only a message its user wrote has
    an id: not a report or a wake the server posted, work an automation or an
    agent sent, or the answer to a pause. ``again`` is a turn run over on the
    message it holds (a retry, a regenerate), whose request carries none."""
    if chat is None or request.origin is not None or request.hitl_response:
        return None
    from src.server.contracts.turn_kinds import posted_by_server
    from src.server.database.bot_chat_messages import steer_key
    from src.server.services.bots.own_chat import opener_ref, user_message
    from src.server.services.report_back.steer import number_opening

    if again:
        return await opener_ref(chat)
    if posted_by_server(request.query_type, request.platform):
        return None
    shown = request.artifact_comments
    if request.steer_job_id:
        # A steer no turn read, opening one of its own: the number a turn
        # that held it gave it stays its number.
        key = steer_key(request.steer_job_id)
    else:
        # A send with no key of its own is this run's alone.
        key = f"send:{request.request_key or run_id}"
    opener = user_message(
        key, "opener", text, shown=shown.model_dump(mode="json") if shown else None
    )
    if not opener.text:
        opener = replace(opener, text=", ".join(file_names))
    return await number_opening(chat, run_id, opener)


def needs_own_turn(request: "ChatRequest") -> bool:
    """A steer carries text, its cards' included, so a file or a picture sent
    with it would never reach the agent. The web app asks the same
    (``needsOwnTurn``) of a turn it knows is running. A chat app's picture
    comes inline, and its message steers without it.

    A card waits too beside anything a steer would drop, such as a skill or
    subagents the user picked. Only a skill the page attaches to every send,
    which has an instruction, may be dropped: it goes with the next one."""
    contexts = request.additional_context or ()
    inline_waits = not is_chat_app(request.platform)
    if any(
        isinstance(ctx, MultimodalContext)
        and (inline_waits or ctx.attachment_id is not None)
        for ctx in contexts
    ):
        return True
    return any(isinstance(ctx, WidgetContext) and ctx.text for ctx in contexts) and any(
        not isinstance(ctx, WidgetContext)
        and not (isinstance(ctx, SkillContext) and ctx.instruction)
        for ctx in contexts
    )


#: The steer payload key naming the member a shared thread's steer is for.
MEMBER_KEY = "member"

#: The ``ChatRequest`` fields a message held for the next turn keeps, which a
#: steer drops because the running turn already settled them. ``chart_views``
#: goes with them: what was on screen as the person wrote is what they meant.
_OWN_TURN_FIELDS = {
    "locale",
    "timezone",
    "additional_context",
    "chart_views",
    "llm_model",
    "reasoning_effort",
    "speed",
    "keep_full_context",
    "subagents_enabled",
}


def own_turn_fields(request: "ChatRequest") -> dict[str, Any]:
    """What the turn a held message opens is sent with beyond a steer's
    payload, so it runs as the send would have."""
    return request.model_dump(
        mode="json", include=_OWN_TURN_FIELDS, exclude_none=True
    )


def steer_payload(
    content: str,
    user_id: str,
    *,
    sender: str = "user",
    workspace_id: str | None = None,
    platform: str | None = None,
    device: str | None = None,
    request_key: str | None = None,
    origin: dict | None = None,
    artifact_comments: ShownSend | None = None,
    widget_contexts: list[dict[str, Any]] | None = None,
    member: str | None = None,
    written_by: MemberSender | None = None,
    checked_computer_id: str | None = None,
    llm_model: str | None = None,
    own_turn: dict[str, Any] | None = None,
    needs_own_turn: bool = False,
    waited: bool = False,
) -> dict[str, Any]:
    """A main-thread steer job's payload, before any lifecycle key.

    ``artifact_comments`` is what a reader is shown for a send carrying file
    comments, kept with it whichever turn reads it. ``widget_contexts`` is
    the cards sent with it, as the query row keeps a turn's: whichever turn
    reads the steer reads them after its words, and a reader is shown them
    beside it. ``member`` is the sender
    of a steer in a shared workspace's thread: only a turn of theirs takes it
    in (``_outbox_sql._TAKEABLE_STEER_SQL``), so a message one member queued never
    becomes another member's words. ``written_by`` is that member as the
    model reads them, fixed when they sent it (``TurnIdentity.message_sender``),
    so the turn that takes the steer tags it as their messages are.
    ``checked_computer_id`` goes with it too,
    so a steer no turn read starts its own turn held to the computer its send
    was checked on. ``llm_model`` is the model a hand-off named: only a run on
    it reads the steer, and one no run read starts its own turn on it.
    ``device`` is the layout it was sent from, so a steer that becomes its own
    turn is answered for that device as the send would have been.
    ``own_turn`` (:func:`own_turn_fields`) marks a message its sender queued
    for the next turn: no running turn reads it (``_TAKEABLE_STEER_SQL``), and
    the turn it opens is sent with these fields. ``needs_own_turn`` says it
    carries what a steer cannot, so Send now cannot make it one. ``waited``
    says it was sent while the thread waited for its computer
    (``WAITED_STEER_KEY``).
    """
    # Half a surrogate pair gets through the request's JSON parser but cannot
    # be stored as JSONB or encoded for the wire.
    content = content.encode("utf-16", "surrogatepass").decode("utf-16", "replace")
    payload = {
        "target": "thread",
        "sender": sender,
        "content": content,
        "user_id": user_id,
        "workspace_id": workspace_id,
        "timestamp": time.time(),
        "platform": platform or None,
        # A chat app's gateway resubmits what its run missed itself; a steer
        # from a surface langalpha draws becomes the next turn instead.
        "chat_app": is_chat_app(platform),
        "request_key": request_key,
        "origin": origin,
    }
    if artifact_comments is not None:
        payload["artifact_comments"] = artifact_comments.model_dump(mode="json")
    if widget_contexts:
        payload["widget_contexts"] = widget_contexts
    if member is not None:
        payload[MEMBER_KEY] = member
    if written_by is not None:
        payload[MEMBER_SENDER_KEY] = written_by.to_record()
    if checked_computer_id is not None:
        payload["checked_computer_id"] = checked_computer_id
    if llm_model:
        payload["llm_model"] = llm_model
    if device:
        payload["device"] = device
    if own_turn is not None:
        payload["own_turn"] = own_turn
        if needs_own_turn:
            payload["needs_own_turn"] = True
    if waited:
        payload[WAITED_STEER_KEY] = True
    return payload


async def _launch_call_id(thread_id: str, task_id: str) -> str:
    """The task's original Task call id, constant across resumes: the id the
    client knows the task's card by. 404 when the ledger knows no launch."""
    from src.server.database.runs import subagent_runs as sr_db

    chain = await sr_db.list_task_runs(thread_id, task_id)
    init_call = next(
        (
            r["launch_tool_call_id"]
            for r in chain
            if r.get("cause") == "init" and r.get("launch_tool_call_id")
        ),
        None,
    )
    if not init_call:
        raise HTTPException(
            status_code=404,
            detail=f"Task-{task_id} not found in thread {thread_id}",
        )
    return str(init_call)


async def steer_subagent(
    thread_id: str,
    task_id: str,
    content: str,
    user_id: str,
    input_id: str | None = None,
    written_by: MemberSender | None = None,
) -> dict:
    """Send the user's message into a running background task.

    Accepted only while the task's run takes steers, in the same transaction
    that reads it (``admit_task_steer``); SubagentSteeringMiddleware reads it
    before the run's next model call, and the run's ending settles it if it
    never does. A resend of an accepted ``input_id`` gets the original
    acceptance, whatever the task did since.

    Args:
        thread_id: The thread the task belongs to
        task_id: The subagent task ID (e.g., 'k7Xm2p')
        content: The message text to send
        user_id: User identifier
        input_id: The caller's id for this message, carried on the delivery
            or return that settles it; generated when not given
        written_by: The member who wrote it, in a shared workspace, named
            on the task's run as their messages are

    Returns:
        Dict with success status and queue position
    """
    from src.server.database.runs import subagent_runs as sr_db
    from src.server.services.report_back.task_steer import (
        admit_task_message,
        live_task_run,
    )

    try:
        result = None
        if input_id:
            # The original acceptance first: the task may have ended since.
            result = await admit_task_message(
                thread_id=thread_id,
                task_id=task_id,
                task_run_id=None,
                content=content,
                sender="user",
                user_id=user_id,
                input_id=input_id,
                written_by=written_by,
            )
            if result["state"] != "duplicate":
                result = None
        if result is None:
            active = await live_task_run(thread_id, task_id)
            if active is None:
                statuses = await sr_db.get_latest_run_statuses(thread_id, [task_id])
                status = statuses.get(task_id)
                if status == "in_progress":
                    status = "cancelled"  # stopped, not yet ended
                if status:
                    raise HTTPException(
                        status_code=409,
                        detail=f"Task-{task_id} has already {status}",
                    )
                raise HTTPException(
                    status_code=404,
                    detail=f"Task-{task_id} not found in thread {thread_id}",
                )
            tool_call_id = await _launch_call_id(thread_id, task_id)
            result = await admit_task_message(
                thread_id=thread_id,
                task_id=task_id,
                task_run_id=str(active["task_run_id"]),
                content=content,
                sender="user",
                user_id=user_id,
                input_id=input_id,
                written_by=written_by,
            )
            if result["state"] == "not_running":
                raise HTTPException(
                    status_code=409,
                    detail=(
                        f"Task-{task_id} finished before the message could be "
                        "delivered"
                    ),
                )
        else:
            tool_call_id = await _launch_call_id(thread_id, task_id)
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"[SUBAGENT_MSG] Failed to steer subagent: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Failed to steer subagent: {e}",
        )

    logger.info(
        f"[SUBAGENT_MSG] Steering for subagent: thread_id={thread_id} "
        f"task=Task-{task_id} position={result['position']} ({result['state']})"
    )
    return {
        "success": True,
        "tool_call_id": tool_call_id,
        "display_id": f"Task-{task_id}",
        "queue_position": result["position"],
        "input_id": result["input_id"],
    }
