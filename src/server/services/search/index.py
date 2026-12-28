"""Fill ``thread_search_turns``: each settled turn's message and answer.

The answer is the turn's reply as the chat shows it (``read_committed_texts``):
in a bot's conversation the messages the turn posted, else the main agent's
committed text, the same reading a thread's output (``la threads output``)
takes, so tool output, code and subagent work are left out by construction
(what a subagent reports back is indexed apart, ``tasks.py``).
A failed or cancelled turn keeps whatever it committed; a turn the chat draws
nothing of (``drew_nothing``) has no answer. The user's side is the turn's message, except for
a turn the server started (a report-back, a wakeup, a price watch), whose
message is a notice nobody typed.

A turn is indexed when its run settles (``schedule_search_index``), newest two
turns as the replay refresh reprojects them, since a turn's answered
interrupts reach its text only at the next turn's resume. That trigger lives in
this process and is lost with it; the sweep (``sweep.py``) finds what it
missed.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Collection
from dataclasses import dataclass

from src.server.contracts.status import drew_nothing
from src.server.contracts.turn_kinds import is_notification_type
from src.server.database.search import index as db
from src.server.utils.pg_sanitize import strip_pg_nul_str
from src.utils.concurrency import CoalescingRunner

logger = logging.getLogger(__name__)

# Per side, in characters (code points): enough for a long answer, and it
# bounds what a search's match and snippet read per row.
MAX_CHARS = 32_000
_QUOTE_OPEN = '<quote source="'
_QUOTE_CLOSE = "</quote>"
# The person's reply to a quote, read as their words.
_REPLY_OPEN = re.compile(r"\s*<reply>")
_REPLY_CLOSE = "</reply>"


def _quoted_spans(text: str) -> list[tuple[int, int]]:
    """Where each quoted passage starts and ends, in one forward pass, so a
    message of openers with no close costs no more than reading it."""
    spans: list[tuple[int, int]] = []
    at = 0
    # Fences the person typed so far, not counting what they quoted: inside
    # one, a quote is an example of one, as the parser reads it.
    fences = typed = 0
    last_reply = text.rfind(_REPLY_CLOSE)
    while (opener := text.find(_QUOTE_OPEN, at)) >= 0:
        # The source ends at its first quote mark, which must close the tag.
        head = text.find('"', opener + len(_QUOTE_OPEN))
        if head < 0:
            break
        if not text.startswith(">", head + 1):
            # Not a tag, but one may open inside its source, as the pattern
            # the parser reads quotes with would find.
            at = opener + len(_QUOTE_OPEN)
            continue
        end = text.find(_QUOTE_CLOSE, head + 2)
        if end < 0:
            break
        fences += text.count("```", typed, opener)
        typed = opener
        at = end + len(_QUOTE_CLOSE)
        if fences % 2 == 0:
            spans.append((head + 2, end))
            typed = at
        if (reply := _REPLY_OPEN.match(text, at)) and reply.end() <= last_reply:
            at = text.find(_REPLY_CLOSE, reply.end()) + len(_REPLY_CLOSE)
    return spans


@dataclass(frozen=True)
class Indexed:
    #: Rows written or changed.
    written: int
    #: Turns whose answer exists but could not be read: their rows hold the
    #: message alone, marked for the sweep to read again.
    unread: int


def clean_text(text: str | None) -> str:
    """The text as a TEXT column takes it: no NUL, and half a surrogate pair
    (which cannot be encoded) replaced, so one bad turn never fails the
    statement that writes its thread's turns. A long message loses the ends
    of what it quotes, each in proportion, before any of what the person typed,
    and keeps each quote's close, so a passage is never read as their words."""
    text = strip_pg_nul_str(text) or ""
    text = text.encode("utf-16", "surrogatepass").decode("utf-16", "replace")
    if len(text) <= MAX_CHARS:
        return text
    spans = _quoted_spans(text)
    quoted = sum(end - start for start, end in spans)
    if quoted:
        keep = max(0, quoted - (len(text) - MAX_CHARS))
        parts, at = [], 0
        for start, end in spans:
            parts.append(text[at : start + (end - start) * keep // quoted])
            at = end
        text = "".join(parts) + text[at:]
    return text[:MAX_CHARS]


async def index_turns(
    thread_id: str,
    *,
    turn_indexes: Collection[int] | None = None,
    newest: int | None = None,
) -> Indexed:
    """Index the thread's settled turns at ``turn_indexes``, or its ``newest``
    few. A database fault raises. A turn whose answer cannot be read is
    indexed with its message alone and counted ``unread``; its row keeps an
    answer read before."""
    from src.server.services.artifacts.comments import sent_words
    from src.server.services.history.committed import (
        CommittedTexts,
        read_committed_texts,
    )

    sources, read_at = await db.turns_to_index(
        thread_id, turn_indexes=turn_indexes, newest=newest
    )
    if not sources:
        return Indexed(0, 0)
    # A turn the chat draws nothing of has no answer to find.
    told = {
        s.response_id: s.turn_index
        for s in sources
        if not drew_nothing({"status": s.status, "metadata": s.stamps})
    }
    # Never the whole-thread claims pass: a turn waiting on it is read from
    # its checkpoints, and the sweep that calls this paces only its own reads.
    read = (
        await read_committed_texts(thread_id, told, schedule_claims_pass=False)
        if told
        else CommittedTexts({}, frozenset())
    )
    written = await db.write_turns(
        thread_id,
        [
            db.IndexedTurn(
                response_id=s.response_id,
                user_text=""
                if is_notification_type(s.query_type)
                else clean_text(
                    sent_words(s.user_text or "", s.comments) if s.comments else s.user_text
                ),
                answer_text=clean_text(read.replies.get(s.response_id))
                if s.response_id in told
                else "",
                answer_read=s.response_id not in read.unread,
                turn_at=s.turn_at,
                sent_during=[
                    db.SentMessage(m.id, clean_text(m.text), m.user_id, m.sent_at)
                    for m in read.sent.get(s.response_id, ())
                ],
            )
            for s in sources
        ],
        read_at=read_at,
    )
    return Indexed(written, len(read.unread))


async def _index_newest(thread_id: str, _: None) -> None:
    from src.server.services.history.replay.refresh import REFRESHES

    try:
        # The refresh scheduled beside this trigger projects the same turns;
        # reading after it finds their slices stored instead of projecting
        # them a second time.
        await REFRESHES.wait(thread_id)
        await index_turns(thread_id, newest=2)
    except Exception:
        logger.warning(
            "[SEARCH] indexing failed for thread %s", thread_id, exc_info=True
        )


# Execution context only: coalesces this process's turn-end triggers per
# thread. A trigger landing on another worker, or lost with this one, is
# found by the sweep.
_INDEXING: CoalescingRunner[None] = CoalescingRunner(_index_newest, lambda: None)


async def _index_all(thread_id: str, _: None) -> None:
    try:
        await index_turns(thread_id)
    except Exception:
        logger.warning(
            "[SEARCH] indexing failed for thread %s", thread_id, exc_info=True
        )


_INDEXING_ALL: CoalescingRunner[None] = CoalescingRunner(_index_all, lambda: None)


def schedule_thread_search_index(thread_id: str) -> None:
    """Fire-and-forget: index every settled turn of a thread that was made
    with turns already in it (a fork), which no turn end announced."""
    _INDEXING_ALL.schedule(thread_id)


def schedule_search_index(thread_id: str) -> None:
    """Fire-and-forget: index the thread's newest two turns, and what the
    tasks it launched reported. At most one runner per thread; a trigger
    landing while it runs folds into one more pass."""
    from src.server.services.search.tasks import schedule_task_search_index

    _INDEXING.schedule(thread_id)
    schedule_task_search_index(thread_id)
