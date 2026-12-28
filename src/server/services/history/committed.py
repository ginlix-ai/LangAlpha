"""What a turn's checkpoints committed, for readers outside replay.

A thread's output (``GET /threads/{id}/output``, ``la threads output``)
reads its newest turns while the caller waits. A turn's stored slice serves
it while the slice is the turn's on the current branch, by the rule replay
applies (``slices.stored_spans``); only a turn without one waits for its
projection. Replay's stored lines would
serve the same text, but checking them reads every row of the thread, which
costs this path several times what the slice read does. A legacy turn its
checkpoints never covered reads the stream its row archived instead, which is
what its replay shows.

A lane whose stream outlived its checkpoints (a worker lost mid-turn, a
subagent that failed) keeps the provenance of only the tool calls whose
results were saved: what replay shows of the lane is what the checkpoints
hold, and a source no saved result came from is one nothing shown ever read.
A source no tool call read (market watch injects prices into the model's
context) has no result to lose, so it is kept.

A turn's reply is what the chat shows as its answer: in a bot's conversation,
the messages the turn posted, in call order and a blank line apart; else its
text. A turn that posted nothing replies with its text, as the app's fallback
does, except one the chat draws nothing of (``drew_nothing``), which has no
reply: the thread's output and search, which read the reply, skip it by its
row before reading.

What people sent while the turn ran (``SentDuring``) has no row of its own: the
turn's checkpoints alone hold it, so it is read with the reply.
"""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from langchain_core.messages import AIMessage, ToolMessage

from src.llms.reply_end import EARLY_ENDS, EarlyEnd
from src.server.contracts.conversation_messages import MESSAGE_TOOL, marks_post
from src.server.database.conversation import turn_slices as slices_db
from src.server.database.conversation.replay_rows import (
    get_branch_pointer,
    get_replay_responses,
)
from src.server.database.pool import DATABASE_UNAVAILABLE
from src.server.database.replay_facts import archived_stream
from src.server.services.artifacts.comments import sent_words
from src.server.services.history import slices
from src.server.services.history.projector import (
    NOTICE_OPEN,
    MemberSender,
    entry_sender,
    history_events_to_sse,
    messages_to_history_events,
)
from src.server.services.history.reader import CheckpointHistoryReader, TurnAnchor
from src.server.services.history.replay.errors import CheckpointReplayUnavailable
from src.server.utils.checkpoint_helpers import CheckpointBranchTipNotFound

logger = logging.getLogger(__name__)

# The endings that can leave a streamed result unsaved: a step stopped or
# failed after some of its tool calls finished keeps their results only as
# pending writes, which the thread's next input discards. A completed run
# saved everything it streamed, and an interrupted run's finished calls are
# committed by its resume.
UNSAVED_RESULT_ENDINGS = frozenset({"cancelled", "error"})

# Turns read at once from stored slices and archived rows, which are light.
_TURNS_PER_READ = 50


@dataclass(frozen=True)
class SentDuring:
    """A message a person sent while the turn was running, as the chat shows it."""

    #: The key it was sent under, which its bubble carries. One sent with none
    #: (from a chat app) is told apart by its place among those of the turn,
    #: which the app counts off their bubbles (``sentDuring``, focusTurn.ts).
    id: str
    text: str
    #: None on a delivery from before it named the account.
    user_id: str | None
    sent_at: datetime | None


@dataclass(frozen=True)
class _TurnTexts:
    reply: str
    sent: tuple[SentDuring, ...]
    end: EarlyEnd | None


@dataclass(frozen=True)
class CommittedTexts:
    #: The reply each response's turn committed (``reply_text``); an empty
    #: one for a turn that committed none (tool calls only, cancelled
    #: before it wrote).
    replies: dict[str, str]
    #: The responses whose text exists but could not be read this time (a
    #: checkpoint or projection failed, or the branch itself): not ones that
    #: said nothing, so a reader that keeps the text reads them again.
    unread: frozenset[str]
    #: What people sent while each response's turn ran, oldest first.
    sent: Mapping[str, tuple[SentDuring, ...]] = field(default_factory=dict)
    #: How the last reply of a response's turn stopped short, for one that did.
    ends: Mapping[str, EarlyEnd] = field(default_factory=dict)


async def read_committed_texts(
    thread_id: str,
    turns: Mapping[str, Any],
    *,
    schedule_claims_pass: bool = True,
) -> CommittedTexts:
    """The main agent's text in each of ``turns`` (response id to turn
    index), cut from the turn's stored slice, which a turn without one has
    projected first, as its settle would have. A turn whose lanes wait on the
    thread's claims pass is read straight from its checkpoints instead: the
    pass places subagent launches, which its main lane never needs; it is
    left to this process's replay runner, unless ``schedule_claims_pass`` is
    off (a backfill, which must not start whole-thread work it does not
    pace). A turn with no checkpoint boundary reads the stream its row
    archived. A database fault raises instead: its turns would read as ones
    that said nothing.

    The branch is read once; the turns' slices ``_TURNS_PER_READ`` at a
    time and their checkpoints replay's ``PROJECT_BATCH`` at a time, so a
    long thread's backfill holds a bounded part of it at once."""
    found, branch_read = await _anchors(thread_id, turns)
    anchors = list(found.items())
    texts: dict[str, _TurnTexts] = {}
    for i in range(0, len(anchors), _TURNS_PER_READ):
        texts.update(
            await _anchored_texts(
                thread_id,
                dict(anchors[i : i + _TURNS_PER_READ]),
                schedule_claims_pass=schedule_claims_pass,
            )
        )
    unread = [rid for rid in turns if rid not in texts]
    for i in range(0, len(unread), _TURNS_PER_READ):
        texts.update(await _archived_texts(unread[i : i + _TURNS_PER_READ]))
    return CommittedTexts(
        {rid: said.reply for rid, said in texts.items()},
        frozenset(
            rid
            for rid in turns
            if rid not in texts and (rid in found or not branch_read)
        ),
        {rid: said.sent for rid, said in texts.items()},
        {rid: said.end for rid, said in texts.items() if said.end},
    )


async def _anchored_texts(
    thread_id: str,
    anchors: Mapping[str, TurnAnchor],
    *,
    schedule_claims_pass: bool,
) -> dict[str, _TurnTexts]:
    from src.server.services.history.replay.refresh import refresh_thread

    texts = await _slice_texts(thread_id, anchors)
    missing = {rid for rid in anchors if rid not in texts}
    if missing:
        await refresh_thread(
            thread_id,
            missing,
            claims_pass=False,
            schedule_claims_pass=schedule_claims_pass,
        )
        texts.update(
            await _slice_texts(
                thread_id, {rid: anchors[rid] for rid in missing}
            )
        )
    if unread := {rid: a for rid, a in anchors.items() if rid not in texts}:
        texts.update(await _checkpoint_texts(thread_id, unread))
    return texts


async def _anchors(
    thread_id: str, turns: Mapping[str, Any]
) -> tuple[dict[str, TurnAnchor], bool]:
    """Each response's turn on the current branch, paired as replay pairs
    them, and whether the branch was read: a thread with no branch, or one
    that does not pair, has none to read; a branch whose read failed is
    unknown."""
    from src.server.services.history.replay.pages import pair_anchors

    try:
        pointer = await get_branch_pointer(thread_id)
        if pointer is None:
            return {}, True
        tip, persisted = pointer
        anchors, _ = await CheckpointHistoryReader.get_instance().aget_turn_anchors(
            thread_id, tip
        )
        paired = dict(pair_anchors(anchors, persisted))
    except (CheckpointBranchTipNotFound, CheckpointReplayUnavailable) as e:
        logger.debug("no branch to read for %s: %s", thread_id, e)
        return {}, True
    except DATABASE_UNAVAILABLE:
        raise
    except Exception:
        logger.warning("branch read failed for %s", thread_id, exc_info=True)
        return {}, False
    return {rid: paired[ti] for rid, ti in turns.items() if ti in paired}, True


async def _slice_texts(
    thread_id: str, anchors: Mapping[str, TurnAnchor]
) -> dict[str, _TurnTexts]:
    """Main-lane texts by response id, for the turns with a usable slice."""
    if not anchors:
        return {}
    try:
        serde = CheckpointHistoryReader.get_instance().serde
        rows = await slices_db.get_turn_slices(list(anchors))
    except Exception:
        logger.warning("turn slice read failed", exc_info=True)
        return {}
    return _span_texts(thread_id, slices.stored_spans(serde, anchors, rows))


async def _checkpoint_texts(
    thread_id: str, anchors: Mapping[str, TurnAnchor]
) -> dict[str, _TurnTexts]:
    """Main-lane texts by response id, cut from each turn's checkpoints,
    ``PROJECT_BATCH`` turns' states in hand at once. A batch whose read
    fails is left out."""
    from src.server.services.history.replay.cold import PROJECT_BATCH

    reader = CheckpointHistoryReader.get_instance()
    items = list(anchors.items())
    out: dict[str, _TurnTexts] = {}
    for i in range(0, len(items), PROJECT_BATCH):
        batch = dict(items[i : i + PROJECT_BATCH])
        try:
            turns = await reader.aget_turn_slices(thread_id, list(batch.values()))
        except DATABASE_UNAVAILABLE:
            raise
        except Exception:
            logger.warning("turn read failed", exc_info=True)
            continue
        out.update(_span_texts(thread_id, dict(zip(batch, turns))))
    return out


async def _archived_texts(response_ids: list[str]) -> dict[str, _TurnTexts]:
    """Main-lane texts by response id, for the rows that archived their
    stream."""
    rows = await get_replay_responses(response_ids)
    return {
        response_id: _texts(stream)
        for response_id, row in rows.items()
        if (stream := archived_stream(row)) is not None
    }


def _span_texts(
    thread_id: str, spans: Mapping[str, slices.SpanDelta]
) -> dict[str, _TurnTexts]:
    out: dict[str, _TurnTexts] = {}
    for response_id, span in spans.items():
        try:
            items = history_events_to_sse(
                messages_to_history_events(span.messages), thread_id=thread_id
            )
        except Exception:
            logger.warning(
                "turn slice projection failed for response %s",
                response_id,
                exc_info=True,
            )
            continue
        out[response_id] = _texts(items)
    return out


def posted_in(messages: Iterable[Any]) -> list[tuple[str, str]]:
    """The (call id, text) of each message posted among a turn's
    checkpointed ``messages``, by the rule ``posted_messages`` reads a
    stream by."""
    messages = list(messages)
    return _posts(
        (c for m in messages if isinstance(m, AIMessage) for c in m.tool_calls or ()),
        {
            m.tool_call_id
            for m in messages
            if isinstance(m, ToolMessage) and marks_post(getattr(m, "artifact", None))
        },
    )


def reply_text(posted: Sequence[str], text: str) -> str:
    """A turn's answer as the chat shows it: the messages it ``posted`` in
    its bot's conversation, a blank line apart, else its ``text``."""
    return "\n\n".join(posted) if posted else text


def _texts(items: Iterable[dict[str, Any]]) -> _TurnTexts:
    items = list(items)
    return _TurnTexts(
        reply_text(posted_messages(items), _main_text(items)),
        tuple(_sent_during(items)),
        _main_end(items),
    )


def _sent_during(items: Iterable[dict[str, Any]]) -> Iterator[SentDuring]:
    """The words of each message the main agent took in mid-turn from a
    person, by the entries the app draws their bubbles from: not a report, a
    notice or what another agent sent."""
    entries = (
        entry
        for i in items
        if i.get("event") == "steering_delivered"
        and _lane(i) == "main"
        and isinstance(d := i.get("data"), dict)
        for entry in d.get("messages") or ()
        if isinstance(entry, dict)
    )
    keyless = 0
    for entry in entries:
        # A report or a notice is drawn as a row, not as a sent message.
        if any(entry.get(row) is not None for row in ("report_source", "market_alert", "wakeup")):
            continue
        # Every sent message drawn has its place, an agent's and one with
        # nothing to search too, or the app would count another.
        key = entry.get("request_key")
        if not key and any(
            entry.get(part) for part in ("content", "artifact_comments", "widget_contexts")
        ):
            keyless += 1
        sent_as = str(key) if key else str(keyless)
        if entry_sender(entry) != "user" or not sent_as.isprintable():
            continue
        # A comment send's content is the block the agent read; its bubble
        # shows the note, and a chip for each comment.
        shown = entry.get("artifact_comments")
        text = entry.get("content")
        if isinstance(text, str) and isinstance(shown, dict):
            text = sent_words(text, shown)
        if not isinstance(text, str) or not text.strip():
            continue
        # A send of comments, or one recorded as a member's, is a person's
        # whatever it says (``people_wrote``).
        if text.startswith(NOTICE_OPEN) and not isinstance(shown, dict) and MemberSender.of(entry) is None:
            continue
        user_id, at = entry.get("user_id"), entry.get("timestamp")
        yield SentDuring(
            sent_as,
            text,
            user_id if isinstance(user_id, str) else None,
            datetime.fromtimestamp(at, UTC) if isinstance(at, int | float) else None,
        )


def _main_text(items: Iterable[dict[str, Any]]) -> str:
    return "".join(
        d["content"]
        for i in items
        if i.get("event") == "message_chunk"
        and _lane(i) == "main"
        and isinstance(d := i.get("data"), dict)
        and d.get("content_type") == "text"
        and isinstance(d.get("content"), str)
        and d["content"]
    )


def _main_end(items: Sequence[dict[str, Any]]) -> EarlyEnd | None:
    """How the main agent's last reply stopped short, by the frame that ended it."""
    for i in reversed(items):
        d = i.get("data")
        if i.get("event") not in ("message_chunk", "tool_calls") or _lane(i) != "main" or not isinstance(d, dict):
            continue
        end = d.get("early_end") if i["event"] == "tool_calls" else d.get("finish_reason")
        # Calls finish with a frame of its own after theirs, which name the end.
        if i["event"] == "tool_calls" or end not in (None, "tool_calls"):
            return end if end in EARLY_ENDS else None
    return None


def posted_messages(items: Iterable[dict[str, Any]]) -> list[str]:
    """The messages the main agent posted in its bot's conversation, in call
    order: a ``send_message`` call with text and no target whose result
    carries the ``CONVERSATION_MESSAGE`` artifact, the rule the app reads a
    settled reply by (``conversationMessage.ts``). A send the tool refused
    has no artifact; one to a chat app names a target."""
    main = [
        (i.get("event"), i["data"])
        for i in items
        if isinstance(i.get("data"), dict) and _lane(i) == "main"
    ]
    calls = (c for e, d in main if e == "tool_calls" for c in d.get("tool_calls") or ())
    marked = {
        d.get("tool_call_id")
        for e, d in main
        if e == "tool_call_result" and marks_post(d.get("artifact"))
    }
    return [text for _, text in _posts(calls, marked)]


def _posts(calls: Iterable[Any], marked: Collection[Any]) -> list[tuple[str, str]]:
    """The (call id, text) of each ``send_message`` call among ``calls``
    with text and no target whose id is in ``marked``, the results that
    carry the post artifact, in call order. Shared by the stream and the
    checkpoint readers so both agree on what a post is."""
    texts: dict[str, str] = {}
    for call in calls:
        if not isinstance(call, dict) or call.get("name") != MESSAGE_TOOL:
            continue
        args = call.get("args")
        if not isinstance(args, dict):
            continue
        text, target = args.get("text"), args.get("target")
        if (
            isinstance(text, str)
            and text.strip()
            and not (isinstance(target, str) and target.strip())
            and isinstance(call.get("id"), str)
        ):
            texts.setdefault(call["id"], text)
    return [(call_id, text) for call_id, text in texts.items() if call_id in marked]


def saved_tool_calls(messages: Iterable[Any]) -> frozenset[str]:
    """The tool calls whose results ``messages`` hold."""
    return frozenset(
        m.tool_call_id
        for m in messages
        if isinstance(m, ToolMessage) and isinstance(m.tool_call_id, str)
    )


def saved_provenance(
    events: Iterable[dict[str, Any]], saved: Collection[str]
) -> list[dict[str, Any]]:
    """The ``provenance`` events of the tool calls in ``saved``, and those
    no tool call read."""
    return [
        event
        for event in events
        if isinstance(event, dict)
        and event.get("event") == "provenance"
        and _kept(event, saved)
    ]


async def saved_lane_provenance(
    thread_id: str,
    events: Iterable[dict[str, Any]],
    *,
    run_id: str | None = None,
    log_tag: str,
) -> list[dict[str, Any]]:
    """The ``provenance`` events among ``events`` whose tool call was saved,
    in order: a ``task:{id}`` lane's by that task's newest checkpoint and,
    given ``run_id``, the main agent's by the run's (without it, the main
    agent's are left out). A lane whose read fails keeps them all: these rows
    are the only record of its sources, and listing one it never read costs
    less than losing the ones it did."""
    provenance = [
        (_lane(event), event)
        for event in events
        if isinstance(event, dict) and event.get("event") == "provenance"
    ]
    lanes = [
        lane
        for lane in dict.fromkeys(lane for lane, _ in provenance)
        if lane != "main" or run_id is not None
    ]
    reads = await asyncio.gather(
        *(
            run_saved_tool_calls(thread_id, run_id)
            if lane == "main"
            else task_saved_tool_calls(thread_id, lane.removeprefix("task:"))
            for lane in lanes
        ),
        return_exceptions=True,
    )
    saved: dict[str, frozenset[str] | None] = {}
    for lane, read in zip(lanes, reads):
        if isinstance(read, BaseException):
            logger.error(
                f"{log_tag} {lane}: checkpoint read failed; its provenance is "
                f"recorded unchecked",
                exc_info=read,
            )
            read = None
        saved[lane] = read
    kept = [
        (lane, event)
        for lane, event in provenance
        if lane in saved and (saved[lane] is None or _kept(event, saved[lane]))
    ]
    found = Counter(lane for lane, _ in provenance)
    left = Counter(lane for lane, _ in kept)
    for lane in saved:
        if left[lane] < found[lane]:
            logger.info(
                f"{log_tag} {lane}: kept {left[lane]} of {found[lane]} "
                f"provenance entries, the rest from tool calls it never saved"
            )
    return [event for _, event in kept]


def _kept(event: dict[str, Any], saved: Collection[str]) -> bool:
    tool_call_id = _source(event).get("tool_call_id")
    return not tool_call_id or tool_call_id in saved


def _lane(event: dict[str, Any]) -> str:
    """``task:{id}`` for a subagent's event, else ``main``."""
    agent = _source(event).get("agent")
    return agent if isinstance(agent, str) and agent.startswith("task:") else "main"


def _source(event: dict[str, Any]) -> dict[str, Any]:
    data = event.get("data")
    return data if isinstance(data, dict) else event


async def run_saved_tool_calls(thread_id: str, run_id: str) -> frozenset[str]:
    """The tool calls whose results ``run_id``'s newest checkpoint holds."""
    state = await CheckpointHistoryReader.get_instance().aget_run_state(
        thread_id, run_id
    )
    if state is None:
        return frozenset()
    return saved_tool_calls((state.values or {}).get("messages") or ())


async def task_saved_tool_calls(thread_id: str, task_id: str) -> frozenset[str]:
    """The tool calls whose results the task's newest checkpoint holds."""
    history = await CheckpointHistoryReader.get_instance().aget_task_history(
        thread_id, task_id
    )
    return saved_tool_calls(history.messages)
