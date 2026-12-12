"""Sending another of the user's conversations a message (``message_agent``).

A send checks its reach against Postgres, counts the pair against the loop
limit in Redis, and writes the message's outbox job on the receiving
thread's chain (``database/agent_messages.py``), which delivers it
(``report_back/agent_message.py``).

Reach: the user's own threads in a personal workspace, never the sender's
own thread, nor one archived or in a deleted workspace. An analyst reaches
the threads of every workspace on its computer and Home's; the Chief of
Staff reaches Home's. Either reaches the thread that started its turn, the
thread that saved the automation running it, and a thread that messaged its
own thread lately, so the answer the message asks for is never refused.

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
from typing import Any, Literal, Optional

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
    "other_computer",
    "analyst_thread",
    "loop_limit",
    "failed",
]


@dataclass(frozen=True)
class SendResult:
    """How a send went. ``thread`` is the receiving thread as read (its
    title, workspace name and whether it is Home's), where it was read."""

    thread_id: Optional[str]
    refusal: Optional[Refusal] = None
    message_id: Optional[str] = None
    title: Optional[str] = None
    workspace_name: Optional[str] = None
    home: bool = False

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


async def _uncount_unless_written(key: Optional[str], message_id: str) -> None:
    """Give a cancelled send's slot back, unless its write committed before
    the cancel reached it. A failed read keeps the slot: that only refuses
    a message sooner."""
    try:
        if await db.message_written(message_id):
            return
    except Exception:
        logger.warning(
            f"[AGENT_MESSAGE] Reading message {message_id} after a cancel failed",
            exc_info=True,
        )
        return
    await _uncount(key)


def _origin_threads(origin: Optional[TurnOrigin]) -> set[str]:
    """The threads a turn's origin makes reachable: the thread whose agent
    sent the turn, or the thread that saved the automation running it."""
    if origin is None:
        return set()
    found = {origin.thread_id, origin.saved_from}
    return {normalize_uuid(t) for t in found if t} - {None}


def _sender_fields(
    user_id: str, sender: Optional[dict[str, Any]], origin: Optional[TurnOrigin]
) -> dict[str, Any]:
    """Who the message is from, as the reader is told and the row shows."""
    workspace_id = (sender or {}).get("workspace_id")
    home = is_home_id(user_id, workspace_id)
    automation = origin is not None and origin.kind == "automation"
    if automation:
        kind = "automation"
    else:
        kind = "home" if home else "workspace"
    return {
        "sender_workspace_id": None if home else workspace_id,
        "sender_workspace_name": None if home else (sender or {}).get("workspace_name"),
        "sender_kind": kind,
        "sender_name": origin.name if automation else None,
    }


async def send(
    *,
    user_id: str,
    role: str,
    sender_thread_id: str,
    run_id: Optional[str],
    origin: Optional[TurnOrigin] = None,
    target_thread_id: Optional[str],
    text: str,
    message_id: str,
) -> SendResult:
    """Send ``text`` from ``sender_thread_id`` to ``target_thread_id`` as
    the agent of ``role``, or refuse. ``origin`` is the sending turn's
    (``TurnContext.origin``). ``target_thread_id`` is None when the agent
    named no thread. A retry with the same ``message_id`` sends once."""
    if target_thread_id is None:
        return SendResult(None, "bad_target")
    # The route takes a thread id in any spelling, and the tool hands it on.
    sender_thread_id = _canonical(sender_thread_id)
    if target_thread_id == sender_thread_id:
        return SendResult(target_thread_id, "self")

    target = await db.read_thread(target_thread_id)
    if (
        target is None
        or str(target.get("user_id")) != user_id
        or not target.get("personal")
    ):
        return SendResult(target_thread_id, "not_found")
    home = is_home_id(user_id, target.get("workspace_id"))
    read = dict(
        title=target.get("title"),
        workspace_name=None if home else target.get("workspace_name"),
        home=home,
    )
    if target.get("archived_at") is not None or target.get("workspace_status") == "deleted":
        return SendResult(target_thread_id, "archived", **read)

    sender = await db.read_thread(sender_thread_id)
    reached = home or target_thread_id in _origin_threads(origin)
    if not reached and role != "chief_of_staff":
        reached = bool(
            sender
            and sender.get("computer_id")
            and sender.get("computer_id") == target.get("computer_id")
        )
    if not reached:
        reached = await db.has_messaged(target_thread_id, sender_thread_id)
    if not reached:
        refusal: Refusal = "analyst_thread" if role == "chief_of_staff" else "other_computer"
        return SendResult(target_thread_id, refusal, **read)

    # A retry of a send that went through is answered as sent before it is
    # counted, so one at the limit does not read as refused.
    if await db.message_written(message_id):
        return SendResult(target_thread_id, None, message_id, **read)
    key, count = await _count_pair(sender_thread_id, target_thread_id)
    if count > PAIR_LIMIT:
        await _uncount(key)
        # A copy of this send may have written it after the read above, and
        # this one's count is what went over.
        if await db.message_written(message_id):
            return SendResult(target_thread_id, None, message_id, **read)
        return SendResult(target_thread_id, "loop_limit", **read)

    payload = {
        "message_id": message_id,
        "text": text,
        "sender_thread_id": sender_thread_id,
        "user_id": user_id,
        "sent_by_run_id": run_id,
        **_sender_fields(user_id, sender, origin),
    }
    try:
        outcome = await db.enqueue_agent_message(
            receiver_thread_id=target_thread_id,
            user_id=user_id,
            message_id=message_id,
            payload=payload,
        )
    except asyncio.CancelledError:
        await asyncio.shield(_uncount_unless_written(key, message_id))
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
            written = await db.message_written(message_id)
        except Exception:
            return SendResult(target_thread_id, "failed", **read)
        if written:
            return SendResult(target_thread_id, None, message_id, **read)
        await _uncount(key)
        return SendResult(target_thread_id, "failed", **read)
    if outcome == "no_receiver":
        # Archived, deleted or moved since the read.
        await _uncount(key)
        return SendResult(target_thread_id, "archived", **read)
    if outcome == "duplicate":
        # A retry of a send already counted and written.
        await _uncount(key)
        return SendResult(target_thread_id, None, message_id, **read)
    _nudge()
    logger.info(
        f"[AGENT_MESSAGE] {sender_thread_id} -> {target_thread_id} message {message_id} "
        f"({count}/{PAIR_LIMIT} since the user wrote)"
    )
    return SendResult(target_thread_id, None, message_id, **read)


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
            return {
                message_id
                for call in message.tool_calls
                if call.get("name") == TOOL_NAME
                and (message_id := message_id_for(message.id, None, call.get("id")))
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
