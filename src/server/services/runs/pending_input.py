"""A turn attempt that never reached the graph.

An attempt that fails before the executor takes it leaves nothing in any
checkpoint, and replaying the thread's latest one would run something else.
A send or an edit has written the user's message only to the turn's query
row, so the replay would answer the turn before it and drop the message. A
regenerate pinned its fork base, but the thread's newest checkpoint is still
the old branch's tip, which a replay that names no checkpoint takes, so it
would answer from the wrong branch. The failed run row therefore records the
input still pending, in the same finalize write as the error, and ``/retry``
runs that input again.

The latest attempt alone decides, and each attempt is stamped from its own
request, so a retry never inherits a stale stamp. The query row keeps one text,
so input beyond it (history, other roles, image parts) is stamped for the
client to send again, and context sent beside it (attachments, widgets, skills)
reruns only with a retry that brings it again. Either way the retry never
answers something the turn did not ask.
"""

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Mapping, Optional

from fastapi import HTTPException
from pydantic import TypeAdapter, ValidationError

from src.server.contracts.status import PENDING_INPUT_KEY, is_user_stop, waited_for_computer
from src.server.contracts.turn_kinds import KNOWN_QUERY_TYPES, WAKE_QUERY_TYPE
from src.server.models.additional_context import sent_context
from src.server.models.chat import (
    ChatMessage,
    ChatRequest,
    ReportSource,
    ShownSend,
    ThreadOrigin,
)
from src.server.models.workflow import RetryRequest

if TYPE_CHECKING:
    from src.server.database.runs.lifecycle import NewestCheckpoint


@dataclass(frozen=True)
class PendingInput:
    # What the input ran against: None for a send, which takes the thread's
    # latest checkpoint, or the fork base of an edit or a regenerate. The
    # thread's newest checkpoint is still the old branch's tip, so the base is
    # kept here.
    checkpoint_id: Optional[str]
    # A regenerate: the checkpoint is the whole input, no message runs again.
    replay: bool = False
    # Input the query row does not hold whole; only the client can send it.
    resend: bool = False
    # Context sent beside the text, which the query row does not keep. A send
    # that waits for its computer has it kept for its resume (``resume_input``).
    context: bool = False


def _held_by_query_row(messages: list[ChatMessage]) -> bool:
    if len(messages) != 1 or messages[0].role not in ("user", "human"):
        return False
    content = messages[0].content
    return isinstance(content, str) or (
        all(part.type == "text" for part in content)
        and sum(1 for part in content if part.text) <= 1
    )


def pending_input_stamp(request: ChatRequest) -> dict:
    """Run-row metadata for an attempt whose input never reached the graph.

    A HITL resume's answers are kept by no row, so only the client can send
    them again; a checkpoint replay would raise the same pause unanswered.
    """
    if request.hitl_response:
        return {PENDING_INPUT_KEY: {"resend": True}}
    if request.messages:
        if not _held_by_query_row(request.messages):
            return {PENDING_INPUT_KEY: {"resend": True}}
        stamp: dict[str, Any] = {"checkpoint_id": request.checkpoint_id}
        if sent_context(request.additional_context):
            stamp["context"] = True
        return {PENDING_INPUT_KEY: stamp}
    if request.checkpoint_id:
        return {
            PENDING_INPUT_KEY: {"checkpoint_id": request.checkpoint_id, "replay": True}
        }
    return {}


def executor_input_stamp(request: ChatRequest) -> dict:
    """The stamp for a run that fails in its executor before the graph takes
    its input (``RunHandle.pending_input``).

    A HITL resume is left out: the error path asks its client to send the
    answers again while it still holds them, but the executor's failure has
    the client retry, and replaying the checkpoint raises the pause again for
    the user to answer.
    """
    return {} if request.hitl_response else pending_input_stamp(request)


# START keeps a run's ``executor_input_stamp`` on its row under this key, which
# ``/retry`` does not read: the recovery scanner settles a dead worker's run
# from the row alone, with no request to stamp from.
UNTAKEN_INPUT_KEY = "untaken_input"


def untaken_input_metadata(stamp: Mapping[str, Any]) -> dict:
    pending = stamp.get(PENDING_INPUT_KEY)
    return {UNTAKEN_INPUT_KEY: pending} if pending else {}


def read_untaken_input(run: Optional[Mapping[str, Any]]) -> dict:
    pending = ((run or {}).get("metadata") or {}).get(UNTAKEN_INPUT_KEY)
    return {PENDING_INPUT_KEY: pending} if isinstance(pending, dict) else {}


def untaken_input_stamp(
    stamp: Mapping[str, Any], run_id: str, newest: Optional["NewestCheckpoint"]
) -> dict:
    """``stamp`` for a failed or stopped attempt when no step of the thread is
    its run's, ``newest`` being the thread's newest step as a read that
    succeeded found it.

    The graph stamps every checkpoint it writes with its run, the input's
    first, so none means the run ended before the graph took the input, in
    its executor as much as before handoff or with its worker. ``/retry`` then
    sends that input again: a replay of the thread's checkpoint would answer
    the turn before it, or, for an edit, run nothing at the fork's base. A
    regenerate of the turn sends it again the same way.
    """
    if newest is not None and newest.run_id == run_id:
        return {}
    return dict(stamp)


def read_pending_input(run: Optional[Mapping[str, Any]]) -> Optional[PendingInput]:
    pending = ((run or {}).get("metadata") or {}).get(PENDING_INPUT_KEY)
    if not isinstance(pending, dict):
        return None
    return PendingInput(
        checkpoint_id=pending.get("checkpoint_id"),
        replay=pending.get("replay") is True,
        resend=pending.get("resend") is True,
        context=pending.get("context") is True,
    )


def can_retry(run: Mapping[str, Any]) -> bool:
    """Whether ``/retry`` may run this attempt again.

    A failed run, or one a disconnect cancelled before the graph took its
    input: nothing ran, and the client whose connection died during setup
    still wants its answer. One the user stopped stays stopped.
    """
    status = run.get("status")
    if status == "error":
        return True
    return (
        status == "cancelled"
        and read_pending_input(run) is not None
        and not is_user_stop(run)
    )


async def cache_clock_attempt(
    thread_id: str, latest: Optional[Mapping[str, Any]]
) -> Optional[Mapping[str, Any]]:
    """The attempt whose settle time the thread's prompt cache counts from
    (``run_settled_at``): ``latest``, its newest attempt, unless that one's
    input never reached the graph, so it made no model call and refreshed no
    cache; then the newest attempt before it whose input did, read again, which
    is never a turn that has started since."""
    if read_pending_input(latest) is None:
        return latest
    from src.server.database.runs import lifecycle as tl_db

    return await tl_db.get_latest_attempt(
        thread_id, before_run=latest.get("run_seq"), without_key=PENDING_INPUT_KEY
    )


def needs_resend(stamp: Mapping[str, Any]) -> bool:
    return (stamp.get(PENDING_INPUT_KEY) or {}).get("resend") is True


def _resend_required() -> HTTPException:
    return HTTPException(
        status_code=409,
        detail={
            "code": "resend_required",
            "message": "The failed turn's input was more than its stored "
            "message; send it again.",
        },
    )


def _message_gone() -> HTTPException:
    return HTTPException(
        status_code=409,
        detail={
            "code": "not_retryable",
            "message": "The failed turn's message is no longer on the thread.",
        },
    )


def _type_unknown() -> HTTPException:
    return HTTPException(
        status_code=409,
        detail={
            "code": "not_retryable",
            "message": "The turn was posted by something this server no longer runs.",
        },
    )


_REPORT_SOURCE = TypeAdapter(ReportSource)


def _stored_turn_fields(query: Mapping[str, Any]) -> dict[str, Any]:
    """The server-set fields a turn's query row keeps, for a request that runs
    the turn again: its type, so a system turn (a report-back) runs as one and
    a wake turn may still end quietly, and the report or notices it announces,
    which label it in history and the live stream. A send of comments keeps
    its record too, since the agent's guidance for them is decided from it on
    the turn's input (``stamp_send``) and a rerun without it reads the
    comments bare."""
    # A pack no longer here wrote the row, and its turn cannot be written
    # again under a type this server does not know.
    if query.get("type") is not None and query["type"] not in KNOWN_QUERY_TYPES:
        raise _type_unknown()
    metadata = query.get("metadata") or {}
    stored = metadata.get("report_source") or None
    try:
        report_source = _REPORT_SOURCE.validate_python(stored) if stored else None
    except ValidationError:
        report_source = None
    market_target = metadata.get("market_target")
    wakeup = metadata.get("wakeup")
    try:
        shown = (
            ShownSend.model_validate(metadata["artifact_comments"])
            if metadata.get("artifact_comments")
            else None
        )
    except ValidationError:
        shown = None
    return {
        "query_type": query.get("type"),
        "report_source": report_source,
        "market_target": market_target if isinstance(market_target, dict) else None,
        "wakeup": wakeup if isinstance(wakeup, dict) else None,
        "artifact_comments": shown,
    }


def stored_origin(query: Mapping[str, Any]) -> Optional[ThreadOrigin]:
    """Who sent the turn, as its query row keeps it (``provenance_metadata``),
    for a retry that runs it again: an automation's or another agent's turn
    keeps its reach and is not read as the user writing. None for a person's
    turn, and for a record this server cannot read."""
    stored = (query.get("metadata") or {}).get("origin")
    if not isinstance(stored, dict):
        return None
    try:
        return ThreadOrigin.model_validate(stored)
    except ValidationError:
        return None


async def retried_replay_fields(thread_id: str, turn_index: int) -> dict[str, Any]:
    """What a retry that replays a turn's checkpoint takes from its query row:
    its origin, and a wake turn's type and notices.

    The checkpoint holds the wake block with its quiet hint, so the retry must
    still be a wake turn, or quiet would be refused against the very message
    it replays and the live row would lose what fired.
    """
    from src.server.database.conversation.queries import get_query_at_turn

    query = await get_query_at_turn(thread_id, turn_index)
    if query is None:
        return {}
    fields: dict[str, Any] = {"origin": stored_origin(query)}
    if query.get("type") == WAKE_QUERY_TYPE:
        stored = _stored_turn_fields(query)
        fields.update(query_type=stored["query_type"], wakeup=stored["wakeup"])
    return fields


async def unstarted_regenerate_request(
    thread_id: str,
    request: ChatRequest,
    turn_index: int,
    latest_run: Optional[Mapping[str, Any]],
) -> ChatRequest:
    """A regenerate of a turn whose run never reached the graph, as the edit
    that sends its message again.

    The branch holds no input for that turn, so a replay at the tip would
    answer the turn before it. The message comes from the turn's query row, as
    a retry's does, and only when the thread's latest attempt, ``latest_run``,
    is that turn's and was stamped as held by the row: an attempt that left no
    stamp says nothing about what else its input carried. The row's type and
    report come too, since the edit replaces the row, and how long the
    message has waited for its computer: it is no newer for this.
    """
    from src.server.database.conversation.queries import get_query_at_turn

    pending = (
        read_pending_input(latest_run)
        if latest_run is not None and latest_run["turn_index"] == turn_index
        else None
    )
    if (
        pending is None
        or pending.resend
        or pending.replay
        or (pending.context and not request.additional_context)
    ):
        raise _resend_required()
    query = await get_query_at_turn(thread_id, turn_index)
    if query is None:
        raise _message_gone()
    return request.model_copy(
        update={
            "messages": [ChatMessage(role="user", content=query["content"])],
            "waited_s": waited_for_computer(latest_run).total_seconds(),
            **_stored_turn_fields(query),
        }
    )


async def input_rerun_request(
    thread_id: str,
    failed_run: Mapping[str, Any],
    pending: PendingInput,
    *,
    workspace_id: str,
    body: Optional[RetryRequest],
) -> ChatRequest:
    """The retry of a pending input, as the send it stood in for.

    The text, its type and its report come from the turn's query row, never
    the client, so a retry cannot rewrite what the turn asked, and a system
    turn reruns as one. Context the turn carried (attachments, widgets) comes from the
    client, which holds it until a reload, or, for a message that waited for
    its computer, from what the wait kept, as do its charts and the model it
    was sent at; the client's own win. A retry with neither is refused rather
    than run as a different question.
    """
    from src.server.database.conversation.queries import get_query_at_turn
    from src.server.database.runs import resume_input

    if not pending.resend:
        kept = await resume_input.read(str(failed_run["conversation_response_id"]))
        if kept:
            own = (
                body.model_dump(exclude_none=True, exclude_unset=True)
                if body
                else {"workspace_id": workspace_id}
            )
            if body and body.chart_views:
                own["chart_views"] = body.chart_views
            body = RetryRequest.model_validate({**kept, **own})
    if pending.resend or (pending.context and not (body and body.additional_context)):
        raise _resend_required()
    query = await get_query_at_turn(thread_id, failed_run["turn_index"])
    if query is None:
        raise _message_gone()
    run_meta = failed_run.get("metadata") or {}
    return ChatRequest(
        workspace_id=workspace_id,
        messages=[{"role": "user", "content": query["content"]}],
        **_stored_turn_fields(query),
        origin=stored_origin(query),
        checkpoint_id=pending.checkpoint_id,
        additional_context=body.additional_context if body else None,
        chart_views=body.chart_views if body else None,
        locale=run_meta.get("locale"),
        timezone=run_meta.get("timezone"),
        subagents_enabled=run_meta.get("subagents_enabled"),
        request_key=body.request_key if body else None,
        llm_model=body.llm_model if body else None,
        reasoning_effort=body.reasoning_effort if body else None,
        speed=body.speed if body else None,
        keep_full_context=bool(body and body.keep_full_context),
    )
