"""Sending another of the user's conversations a message (``message_agent``).

A send checks its reach against Postgres, counts the pair against the loop
limit in Redis, and writes the message's outbox job on the receiving
thread's chain (``database/agent_messages.py``), which delivers it
(``report_back/agent_message.py``).

Reach: the user's own threads in a personal workspace, on any of their
computers, never the sender's own thread, nor one archived, in a deleted
workspace, or a side chat its parent's deletion closed. A message is the user's agents talking to each other, so it
crosses computers without the approval ``la`` asks before it starts work on
another (``dependencies/cli_approval``). The Chief of Staff hands an
analyst a new task with ``delegate_to_analyst`` rather than a message.

Report-back: a send may ask to be told when the receiver's turn that reads
the message ends, finished, stopped or failed, as a hand-off is. The send
only checks that the watch could be set up (``reserve.precheck``) and keeps
the request on the message's job; the watch itself, the one a hand-off
takes under the same caps, is reserved where the message is taken in,
around that admission, as a hand-off's is around its own
(``report_back.agent_message``). Only an analyst's conversation reports
back, never Home or a bot's.

Loop limit: at most ``PAIR_LIMIT`` messages between the same two threads, in
either direction, since the user last wrote in either. Each thread keeps a
generation in Redis, a fresh token each time the user's message into it is
admitted (``note_user_wrote``), and a pair's count is keyed by both
generations, so a user's message starts the count again without knowing
which pairs the thread is in. Redis is coordination only: a send it cannot
count goes ahead, since the limit only guards against two agents talking
past the user.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from dataclasses import dataclass
from typing import Any, Literal, Mapping, Optional

from harness.agent.wire import TurnOrigin
from src.server.database import agent_messages as db
from src.server.database.home_workspace import is_home_id
from src.server.utils.pg_sanitize import normalize_uuid

logger = logging.getLogger(__name__)

#: Messages between two threads since the user last wrote in either.
PAIR_LIMIT = 6

_WROTE_TTL = 30 * 24 * 3600
# Shorter than a generation's: a thread whose generation expired reads as
# having none again, and the count it kept before the user first wrote in it
# is gone by then.
_PAIR_TTL = 7 * 24 * 3600
#: The generation of a thread the user has not written in (lately).
_NO_GENERATION = "0"

# One step, so a send counting the pair between the two cannot be undone by
# the delete. A key that expired meanwhile would otherwise stay at -1 with no
# expiry, an extra message for the pair for good.
_UNCOUNT = """
local left = redis.call('DECR', KEYS[1])
if left <= 0 then redis.call('DEL', KEYS[1]) end
return left
"""

Refusal = Literal[
    "bad_target",
    "self",
    "not_found",
    "archived",
    "loop_limit",
    "report_back_cap_thread",
    "report_back_cap_user",
    "failed",
    # The tool's own, before any send: a turn answering a teammate's call.
    "teammate_call",
]

#: The report-back a send that asked for one goes with: ``requested`` when the
#: turn that takes the message in is to set it up; else why not: it is no
#: analyst's conversation (Home or a bot's), it already reports back to
#: another thread, or report-backs cannot be armed here now.
ReportBack = Literal["requested", "not_analyst", "elsewhere", "unavailable"]
_REPORT_BACKS = frozenset(("requested", "not_analyst", "elsewhere", "unavailable"))


@dataclass(frozen=True)
class SendResult:
    """How a send went, with the receiving thread as read where it was
    read: its title, workspace name, whether it is Home's, and the bot
    whose conversation it is (``bot_of``)."""

    thread_id: Optional[str]
    refusal: Optional[Refusal] = None
    message_id: Optional[str] = None
    title: Optional[str] = None
    workspace_name: Optional[str] = None
    home: bool = False
    bot: Optional[dict[str, str]] = None
    #: The report-back of a send that asked for one; None for one that did
    #: not, or that was refused.
    report_back: Optional[ReportBack] = None
    #: The limit a refusal names: the loop limit, or the cap on watches.
    limit: Optional[int] = None

    @property
    def sent(self) -> bool:
        return self.refusal is None


def _canonical(thread_id: str) -> str:
    """One spelling per thread, so every caller counts under the same key."""
    return normalize_uuid(thread_id) or thread_id


def wrote_key(thread_id: str) -> str:
    return f"agent_messages:user_wrote:{_canonical(thread_id)}"


def pair_key(a: str, a_gen: str, b: str, b_gen: str) -> str:
    """The count of messages between ``a`` and ``b`` since the user last
    wrote in either, keyed by the two in a fixed order. A generation is
    opaque: a token, or ``_NO_GENERATION``."""
    (x, xg), (y, yg) = sorted(((_canonical(a), str(a_gen)), (_canonical(b), str(b_gen))))
    return f"agent_messages:pair:{x}:{y}:{xg}:{yg}"


def written_by_user(request: Any) -> bool:
    """Whether a send into a thread is the user's own words: not a turn the
    server posts (a report, a wake, a message from another agent), not work
    another agent sends (a hand-off, ``la threads send``), not an
    automation's run, and not a parked steer the server posts as its own
    turn, which was counted when the user sent it. A retry that replays a
    turn's checkpoint brings no new words, whoever's turn it replays."""
    from src.server.contracts.turn_kinds import is_notification_type

    origin = getattr(request, "origin", None)
    replay = (
        getattr(request, "checkpoint_id", None)
        and not getattr(request, "messages", None)
        and not getattr(request, "hitl_response", None)
    )
    return (
        not replay
        and not is_notification_type(getattr(request, "query_type", None))
        and not getattr(request, "steer_job_id", None)
        and (origin is None or origin.type not in ("agent", "automation"))
    )


async def note_user_wrote(thread_id: str) -> None:
    """Start every count the thread is in again: the user wrote in it. The
    generation is a fresh token rather than a counter, which would start
    over once it expired and read a count left under an old number.
    Never raises: a missed reset only refuses a message sooner."""
    from src.utils.cache.redis_cache import get_cache_client

    try:
        await get_cache_client().set(wrote_key(thread_id), uuid.uuid4().hex, _WROTE_TTL)
    except Exception:
        logger.warning(
            f"[AGENT_MESSAGE] Noting the user's message in {thread_id} failed",
            exc_info=True,
        )


async def _count_pair(a: str, b: str) -> tuple[Optional[str], int]:
    """Count one more message between ``a`` and ``b``: the pair's key and its
    count with this one, or no key when Redis could not count it."""
    from src.utils.cache.redis_cache import get_cache_client

    cache = get_cache_client()
    try:
        gens = await cache.mget([wrote_key(a), wrote_key(b)], strict=True)
        key = pair_key(a, gens[0] or _NO_GENERATION, b, gens[1] or _NO_GENERATION)
        count = await cache.bump(key, _PAIR_TTL)
    except Exception:
        logger.warning(
            f"[AGENT_MESSAGE] Counting messages between {a} and {b} failed; "
            f"sending uncounted",
            exc_info=True,
        )
        return None, 0
    return (key, count) if count is not None else (None, 0)


async def _uncount(key: Optional[str]) -> None:
    if key is None:
        return
    from src.utils.cache.redis_cache import get_cache_client

    try:
        client = get_cache_client().client
        if client is not None:
            await client.eval(_UNCOUNT, 1, key)
    except Exception:
        logger.warning(f"[AGENT_MESSAGE] Uncounting {key} failed", exc_info=True)


def bot_of(thread: Optional[Mapping[str, Any]]) -> Optional[dict[str, str]]:
    """The bot whose conversation ``thread`` is, as ``db.read_thread``
    reads it: ``{bot_id, name, handle}``, or None for any other thread."""
    if not thread or not thread.get("bot_id"):
        return None
    return {
        "bot_id": str(thread["bot_id"]),
        "name": thread["bot_name"],
        "handle": thread["bot_handle"],
    }


def _sender_fields(
    user_id: str, sender: Optional[dict[str, Any]], origin: Optional[TurnOrigin]
) -> dict[str, Any]:
    """Who the message is from, as the reader is told and the row shows.
    ``sender_bot`` only when the sender is a bot's conversation."""
    workspace_id = (sender or {}).get("workspace_id")
    home = is_home_id(user_id, workspace_id)
    automation = origin is not None and origin.kind == "automation"
    if automation:
        kind = "automation"
    else:
        kind = "home" if home else "workspace"
    fields = {
        "sender_workspace_id": None if home else workspace_id,
        "sender_workspace_name": None if home else (sender or {}).get("workspace_name"),
        "sender_kind": kind,
        "sender_name": origin.name if automation else None,
    }
    if bot := bot_of(sender):
        fields["sender_bot"] = bot
    return fields


def place_refusal(user_id: str, target: Optional[Mapping[str, Any]]) -> Optional[Refusal]:
    """What a send to ``target``, as ``db.read_thread`` reads it, is refused
    for; None when it reaches it: ``not_found`` for a thread not the user's
    or not in a personal workspace, ``archived`` for one archived, in a
    deleted workspace, or a closed side chat. The sender's own thread is the
    caller's to refuse. The listing and the write state the same rule in SQL
    (``db._RECEIVER_SQL``); ``tests/integration/test_agent_targets_page_db.py``
    holds the two together."""
    if target is None or str(target.get("user_id")) != user_id or not target.get("personal"):
        return "not_found"
    return closed_refusal(target)


def closed_refusal(target: Mapping[str, Any]) -> Optional[Refusal]:
    """``archived`` for a thread archived, in a deleted workspace, or a
    closed side chat; None while it is open."""
    if (
        target.get("archived_at") is not None
        or target.get("workspace_status") == "deleted"
        or target.get("side_chat_closed")
    ):
        return "archived"
    return None


def _receiver_fields(user_id: str, target: Optional[Mapping[str, Any]]) -> dict[str, Any]:
    """The receiving thread as a ``SendResult`` shows it."""
    if target is None:
        return {}
    home = is_home_id(user_id, target.get("workspace_id"))
    return dict(
        title=target.get("title"),
        workspace_name=None if home else target.get("workspace_name"),
        home=home,
        bot=bot_of(target),
    )


async def send(
    *,
    user_id: str,
    sender_thread_id: str,
    run_id: Optional[str],
    origin: Optional[TurnOrigin] = None,
    target_thread_id: Optional[str],
    text: str,
    message_id: str,
    unscoped_message_id: Optional[str] = None,
    report_back: bool = False,
    requested_from: Optional[dict[str, Any]] = None,
) -> SendResult:
    """Send ``text`` from ``sender_thread_id`` to ``target_thread_id``, or
    refuse. ``origin`` is the sending turn's
    (``TurnContext.origin``). ``target_thread_id`` is None when the agent
    named no thread. A retry with the same ``message_id`` sends once, and is
    answered with the thread the first copy went to, whatever its target
    names now (a handle given to another thread meanwhile), and with the
    report-back the first copy wired. ``report_back`` asks for the
    receiver's report-back; ``requested_from`` is where the sending turn
    came from (``requested_from.of_turn``), which that report recalls.
    ``unscoped_message_id`` is the id the same call had before message ids
    were scoped by their sender, for a call saved then and run again now."""
    # The route takes a thread id in any spelling, and the tool hands it on.
    sender_thread_id = _canonical(sender_thread_id)
    # Answered as sent before anything is weighed or counted, so a retry at
    # the limit, or after its receiver was archived, does not read as refused.
    if (replay := await _sent_already(user_id, message_id)) is not None:
        return replay
    if unscoped_message_id and (
        replay := await _sent_unscoped(user_id, sender_thread_id, unscoped_message_id)
    ):
        return replay
    if target_thread_id is None:
        return SendResult(None, "bad_target")
    if target_thread_id == sender_thread_id:
        return SendResult(target_thread_id, "self")

    target, sender = await asyncio.gather(
        db.read_thread(target_thread_id), db.read_thread(sender_thread_id)
    )
    refusal = place_refusal(user_id, target)
    if refusal == "not_found":
        return SendResult(target_thread_id, "not_found")
    read = _receiver_fields(user_id, target)
    if refusal is not None:
        return SendResult(target_thread_id, refusal, **read)

    key, count = await _count_pair(sender_thread_id, target_thread_id)
    if count > PAIR_LIMIT:
        await _uncount(key)
        # A copy of this send may have written it after the read above, and
        # this one's count is what went over.
        if (replay := await _sent_already(user_id, message_id)) is not None:
            return replay
        return SendResult(target_thread_id, "loop_limit", **read, limit=PAIR_LIMIT)

    payload = {
        "message_id": message_id,
        "text": text,
        "sender_thread_id": sender_thread_id,
        "user_id": user_id,
        "sent_by_run_id": run_id,
        # This attempt's own mark: a copy of the send (a retry of its tool
        # call) writes the same message id, and the write found after a lost
        # answer or a cancel is this attempt's only if it carries this.
        "attempt": (attempt := uuid.uuid4().hex),
        **_sender_fields(user_id, sender, origin),
    }
    try:
        watch = await _watch_on_send(
            report_back, read, sender_thread_id, target_thread_id, user_id
        )
    except asyncio.CancelledError:
        # Nothing of this attempt is written yet: its count goes back.
        await asyncio.shield(_uncount(key))
        raise
    if watch in ("cap_thread", "cap_user"):
        await _uncount(key)
        return SendResult(
            target_thread_id, f"report_back_cap_{watch[4:]}", **read, limit=_cap(watch)
        )
    if watch is not None:
        # Kept with the message: the request the turn that takes it in sets
        # up (``requested``), and what every replay of the send is told.
        payload["report_back"] = watch
        if watch == "requested" and requested_from is not None:
            payload["requested_from"] = requested_from
    try:
        outcome = await db.enqueue_agent_message(
            receiver_thread_id=target_thread_id,
            user_id=user_id,
            message_id=message_id,
            payload=payload,
        )
    except asyncio.CancelledError:
        await asyncio.shield(_settle_cancelled(key, message_id, attempt))
        raise
    except Exception:
        logger.warning(
            f"[AGENT_MESSAGE] Writing message {message_id} to {target_thread_id} failed",
            exc_info=True,
        )
        # The write may have committed before its answer was lost: then the
        # message goes, and the model is told so rather than sending again.
        # Unreadable, it may have gone: the slot stays counted, which only
        # refuses a message sooner.
        try:
            first = await db.written(message_id)
        except Exception:
            return SendResult(target_thread_id, "failed", **read)
        if first is None:
            await _uncount(key)
            return SendResult(target_thread_id, "failed", **read)
        await _settle_written(key, first, attempt)
        return await _replay(user_id, message_id, first)
    if outcome == "no_receiver":
        # Archived, deleted or moved since the read.
        await _uncount(key)
        return SendResult(target_thread_id, "archived", **read)
    if outcome == "duplicate":
        # A copy of this send wrote it first: this one's count goes back.
        await _uncount(key)
        if (replay := await _sent_already(user_id, message_id)) is not None:
            return replay
        return SendResult(target_thread_id, None, message_id, **read)
    _nudge()
    logger.info(
        f"[AGENT_MESSAGE] {sender_thread_id} -> {target_thread_id} message {message_id} "
        f"({count}/{PAIR_LIMIT} since the user wrote"
        f"{', asking for a report-back' if watch == 'requested' else ''})"
    )
    return SendResult(target_thread_id, None, message_id, **read, report_back=watch)


async def _sent_already(user_id: str, message_id: str) -> Optional[SendResult]:
    """A send already written, answered as its first write went: where it
    went and the report-back it took. None while it is not written."""
    first = await db.written(message_id)
    return None if first is None else await _replay(user_id, message_id, first)


async def _sent_unscoped(
    user_id: str, sender_thread_id: str, message_id: str
) -> Optional[SendResult]:
    """A send written under the id its call had before ids were scoped by
    their sender (``message_id_for``), answered as its first write went.
    Only a row this thread wrote for this account is its own: an unscoped id
    may be another account's."""
    first = await db.written(message_id)
    if (
        first is None
        or first.user_id != str(user_id)
        or first.sender_thread_id != sender_thread_id
    ):
        return None
    return await _replay(user_id, message_id, first)


async def _replay(user_id: str, message_id: str, first: db.Written) -> SendResult:
    # A message id is scoped to its sending thread (``message_id_for``), so
    # a written row of another account is never this send's: answered with
    # nothing of it.
    if first.user_id is not None and first.user_id != str(user_id):
        return SendResult(None, "failed")
    watch = first.report_back if first.report_back in _REPORT_BACKS else None
    thread = await db.read_thread(first.thread_id)
    return SendResult(
        first.thread_id,
        None,
        message_id,
        **_receiver_fields(user_id, thread),
        report_back=watch,
    )


async def _settle_written(key: Optional[str], first: db.Written, attempt: str) -> None:
    """Keep this attempt's count when the write found is its own (it
    carries ``attempt``); a copy's write counted for itself, so this one's
    goes back."""
    if first.attempt != attempt:
        await _uncount(key)


async def _settle_cancelled(key: Optional[str], message_id: str, attempt: str) -> None:
    """Settle a send cancelled while its write was out: its count stays if
    the write it made committed, and goes back if nothing was written or a
    copy wrote it. A failed read keeps it, which only refuses a message
    sooner."""
    try:
        first = await db.written(message_id)
    except Exception:
        logger.warning(
            f"[AGENT_MESSAGE] Reading message {message_id} after a cancel failed",
            exc_info=True,
        )
        return
    if first is None:
        await _uncount(key)
        return
    await _settle_written(key, first, attempt)


async def _watch_on_send(
    asked: bool,
    read: Mapping[str, Any],
    sender_thread_id: str,
    target_thread_id: str,
    user_id: str,
) -> Optional[str]:
    """The report-back a send goes with, or the cap that refuses it: None
    when none was asked, ``requested`` when the turn that takes the message in
    is to set it up, else why it cannot be (``not_analyst``, ``elsewhere``,
    ``unavailable``). A precheck, binding nothing: the watch is reserved
    where the message is taken in (``report_back.agent_message``), as a
    hand-off's is around its own admission."""
    if not asked:
        return None
    if _not_analyst(read):
        return "not_analyst"
    from src.server.services.report_back.handoff.reserve import precheck

    answer = await precheck(sender_thread_id, target_thread_id, user_id)
    if answer in ("cap_thread", "cap_user"):
        return answer
    return {"free": "requested", "cross": "elsewhere"}.get(answer, "unavailable")


def _cap(cap: str) -> int:
    from src.server.services.report_back.handoff.reserve import (
        MAX_DISPATCH_PER_THREAD,
        MAX_DISPATCH_PER_USER,
    )

    return MAX_DISPATCH_PER_USER if cap == "cap_user" else MAX_DISPATCH_PER_THREAD


def _not_analyst(read: Mapping[str, Any]) -> bool:
    """Whether the receiver, as ``_receiver_fields`` shows it, cannot report
    back: only an analyst's conversation does, never Home's or a bot's,
    whose turns answer whoever wrote in them."""
    return bool(read.get("home") or read.get("bot"))


async def last_step_messages(thread_id: str) -> set[str]:
    """The messages the newest tool-calling step on ``thread_id`` sent, read
    from its checkpoint: the model message that took the step names its
    ``message_agent`` calls, whose ids follow from it as the tool gave them
    (``message_id_for``). The caller keeps those its run delivered, so a step
    of an earlier turn names none of them. Raises on a failed read, for the
    report-back to try again."""
    from langchain_core.messages import AIMessage

    from src.server.services.history.reader import CheckpointHistoryReader
    from src.tools.agent_messages.tool import TOOL_NAME, message_id_for

    state = await CheckpointHistoryReader.get_instance().graph.aget_state(
        {"configurable": {"thread_id": thread_id, "checkpoint_ns": ""}}
    )
    messages = ((state.values or {}) if state else {}).get("messages") or []
    for message in reversed(messages):
        if isinstance(message, AIMessage) and message.tool_calls:
            if not message.id:
                return set()
            # A call saved before ids were scoped by their sender sent under
            # the unscoped one; only ids the run delivered are kept.
            return {
                message_id
                for call in message.tool_calls
                if call.get("name") == TOOL_NAME
                for sender in (thread_id, None)
                if (message_id := message_id_for(message.id, None, call.get("id"), sender=sender))
            }
    return set()


def _nudge() -> None:
    """Wake this worker's drainer for the job just written; any worker's
    poll finds it anyway."""
    try:
        from src.server.ports.outbox import nudge

        nudge()
    except Exception:
        logger.debug("[AGENT_MESSAGE] Nudging the outbox drainer failed", exc_info=True)
