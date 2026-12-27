"""A group chat's messages as a bot reads them.

What a call pushes with it is read here (:func:`recent_messages`,
:func:`recent_comments`): the newest posts of the place it was made in, the
chat's messages or one message's comments. What the bot pulls itself is
``la groups`` (``thread_posts.bot_reads``), rendered by the same
:func:`entry`: ``#41 [time] who: text`` on its first line, every further
line of the text indented, so nothing a message says can start a line of
its own and pass for another entry. The number is the post's in its chat,
which ``send_message`` and ``la groups`` take. What a post quotes sits in
its header on one line, and so do the names of its files
(:func:`files_mark`) and the place in a file it is on (:func:`spot_mark`).
The call's frame escapes the same lines inside its block.

A workspace bot keeps a conversation per group chat, so a call from a chat of
its own workspace also pushes what it answered in the others there
(:func:`answered_elsewhere`): one bot to everyone, whichever chat asks.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

from src.server.contracts.group_chat import message_address
from src.server.contracts.wakeup_clock import Zone
from src.server.database import thread_posts as posts_db
from src.server.services.report_back.agent_message import escape_body, quote_name
from src.server.services.shared_workspaces.turn import member_label
from src.server.services.thread_posts.context import post_author, post_recipients, quoted_row

logger = logging.getLogger(__name__)

#: What a mention pushes: its newest messages, the oldest dropped first to
#: fit, each cut at ``PUSHED_MESSAGE_CHARS``; ``la groups read`` reads the rest.
PUSHED_MESSAGES = 8
PUSHED_CHARS = 3_000
PUSHED_MESSAGE_CHARS = 1_000
#: What a workspace bot's call pushes of its answers in its workspace's other
#: group chats: the newest within ``ELSEWHERE_DAYS``, at most
#: ``ELSEWHERE_PER_CHAT`` a chat, each question and answer on one line.
ELSEWHERE_ANSWERS = 6
ELSEWHERE_PER_CHAT = 2
ELSEWHERE_DAYS = 14
ELSEWHERE_CHARS = 2_400
ELSEWHERE_ASKED_CHARS = 160
ELSEWHERE_ANSWER_CHARS = 320
#: The indent of a message's further lines.
_INDENT = "  "
#: The most of a quote an entry's header shows, on one line.
QUOTE_LINE_CHARS = 200
#: How many of a message's files its entry names, and the most of each name.
FILES_NAMED = 3
FILE_NAME_CHARS = 80


@dataclass(frozen=True)
class ChatMessage:
    number: int
    at: datetime
    #: Who wrote it and, for a member's that called one, the bot, as
    #: ``context`` names them.
    author: str
    text: str
    #: The message's address, ``group:<handle>#<number>``.
    address: str
    to: Optional[str] = None
    #: What it quotes: its number and writer, and the words, one line.
    quoting: Optional[str] = None
    #: How many comments a top-level message has.
    comments: int = 0
    #: For a comment, the number of the message it is on.
    comment_on: Optional[int] = None
    #: Its files' names, in the order attached.
    files: tuple[str, ...] = ()
    #: For a message that opened a spot, the file and the place, as one mark.
    spot: Optional[str] = None
    #: Whether its entry names files: its own, its spot's or its quote's.
    names_files: bool = False


def _one_line_quote(text: str, cap: int = QUOTE_LINE_CHARS) -> str:
    """Quoted words in an entry's header: one line, cut at ``cap``, its
    double quotes made single so they cannot end the quote around them."""
    flat = _one_line(text).replace('"', "'")
    if len(flat) > cap:
        flat = flat[:cap].rstrip() + "…"
    return f'"{flat}"'


def _quoted_files(row: dict[str, Any]) -> tuple[str, ...]:
    """The files of a post quoted whole."""
    return () if row.get("quote_text") else tuple(row.get("quote_file_names") or ())


def _quoting(row: dict[str, Any]) -> Optional[str]:
    words = row.get("quote_text") or row.get("quote_post_text")
    names = _quoted_files(row)
    if not (words or names):
        return None
    quoted = quoted_row(row)
    who = f"#{row['quote_number']} {_one_line(post_author(quoted))}" if quoted else ""
    return " ".join(x for x in (who, _one_line_quote(words) if words else "", files_mark(names)) if x)


def _file_name(name: str) -> str:
    """A file's name in a mark: one line, capped, its brackets made round
    so it cannot end the mark."""
    flat = _one_line(name)[:FILE_NAME_CHARS] or "file"
    return flat.replace("[", "(").replace("]", ")")


def files_mark(names: Sequence[str]) -> str:
    """``[files: a.pdf, b.xlsx +2 more]``, or "" for none."""
    if not names:
        return ""
    shown = ", ".join(_file_name(n) for n in names[:FILES_NAMED])
    more = f" +{len(names) - FILES_NAMED} more" if len(names) > FILES_NAMED else ""
    return f"[files: {shown}{more}]"


def spot_words(row: dict[str, Any]) -> Optional[str]:
    """What a spot's place in its file reads as to people: the words picked,
    or the place's name."""
    from src.server.services.artifacts.comments import shown_anchor

    anchor = row.get("spot_anchor")
    if not isinstance(anchor, dict):
        return None
    return shown_anchor(anchor, "quote") or shown_anchor(anchor, "label")


def spot_mark(row: dict[str, Any]) -> Optional[str]:
    """``[on deck.pdf: "the words"]`` for a message that opened a spot, or
    None; its comments name the message, which says it."""
    if not row.get("spot_opens"):
        return None
    name = _file_name(row.get("spot_file_name") or "a file")
    words = spot_words(row)
    return f"[on {name}: {_one_line_quote(words)}]" if words else f"[on {name}]"


def chat_messages(
    rows: Iterable[Mapping[str, Any]], handle: str, summaries: Mapping[str, dict[str, Any]]
) -> list[ChatMessage]:
    out = []
    for row in rows:
        files = tuple(f["name"] for f in row.get("files") or ())
        spot = spot_mark(row)
        out.append(
            ChatMessage(
                number=row["number"],
                at=row["created_at"],
                author=post_author(row),
                text=row.get("text") or "",
                address=message_address(handle, row["number"]),
                to=post_recipients(row),
                quoting=_quoting(row),
                comments=int((summaries.get(row["post_id"]) or {}).get("count") or 0),
                comment_on=row.get("parent_number"),
                files=files,
                spot=spot,
                names_files=bool(files or spot or _quoted_files(row)),
            )
        )
    return out


async def with_comment_counts(rows: list[dict[str, Any]], handle: str) -> list[ChatMessage]:
    """Posts as a bot reads them, its messages with how many comments each has."""
    tops = [r["post_id"] for r in rows if r.get("parent_id") is None]
    summaries = await posts_db.comment_summaries(tops) if tops else {}
    return chat_messages(rows, handle, summaries)


@dataclass(frozen=True)
class Pushed:
    """What a call pushes of the place it was made in."""

    #: Oldest first, each escaped to sit inside the frame's block.
    entries: tuple[str, ...] = ()
    #: The number of the oldest, where the chat has ones before it.
    earlier_than: Optional[int] = None
    #: Whether an entry names files.
    names_files: bool = False


def _pushed(message: ChatMessage, zone: Zone) -> str:
    return escape_body(entry(message, zone, cap=PUSHED_MESSAGE_CHARS))


async def recent_messages(thread_id: str, zone: Zone, *, leave_out: str, handle: str) -> Pushed:
    """What a call pushes of its chat (:data:`PUSHED_MESSAGES`), comments
    and the call itself left out. A read that fails pushes none, so a
    mention is never held up by its context."""
    try:
        rows, _ = await posts_db.page(thread_id, limit=PUSHED_MESSAGES, leave_out=leave_out)
        messages = await with_comment_counts(rows, handle)
    except Exception:
        logger.warning("[thread_posts] reading the messages of %s failed", thread_id, exc_info=True)
        return Pushed()
    kept = newest_within([_pushed(m, zone) for m in messages], chars=PUSHED_CHARS)
    shown = messages[len(messages) - len(kept):]
    return Pushed(
        tuple(kept),
        shown[0].number if shown and shown[0].number > 1 else None,
        any(m.names_files for m in shown),
    )


async def recent_comments(
    thread_id: str, parent: dict[str, Any], zone: Zone, *, leave_out: str, handle: str
) -> Pushed:
    """What a call from the comments on ``parent`` (a top-level post's row)
    pushes: that message always, then its newest comments but the call
    itself, within what is left of the same caps. A read that fails pushes
    the message alone."""
    try:
        (message,) = await with_comment_counts([parent], handle)
        first = _pushed(message, zone)
    except Exception:
        logger.warning("[thread_posts] reading the message %s failed", parent.get("post_id"), exc_info=True)
        return Pushed()
    try:
        rows, _ = await posts_db.page(
            thread_id, limit=PUSHED_MESSAGES - 1, leave_out=leave_out, parent=parent["post_id"]
        )
        comments = chat_messages(rows, handle, {})
    except Exception:
        logger.warning("[thread_posts] reading the comments on %s failed", parent["post_id"], exc_info=True)
        comments = []
    rest = newest_within([_pushed(m, zone) for m in comments], chars=PUSHED_CHARS - len(first) - 1)
    shown = [message, *comments[len(comments) - len(rest):]]
    return Pushed((first, *rest), None, any(m.names_files for m in shown))


async def answered_elsewhere(
    bot_id: str, conversation_id: str, chat_id: str, zone: Zone
) -> tuple[tuple[str, ...], Optional[int]]:
    """What the workspace bot answered in its workspace's other group chats
    that this conversation was not told yet (``posts_db.answers_elsewhere``),
    oldest first, each escaped to sit inside the frame's block, and the
    ``post_seq`` it is told up to now, None while told none. A read that fails pushes none,
    as :func:`recent_messages`, and leaves them to the next call."""
    from src.server.services.thread_handles import handles, shown

    try:
        rows, told_to = await posts_db.answers_elsewhere(
            bot_id, conversation_id, chat_id,
            days=ELSEWHERE_DAYS, limit=ELSEWHERE_ANSWERS, per_chat=ELSEWHERE_PER_CHAT,
        )
        held = await handles({r["thread_id"] for r in rows}) if rows else {}
        lines = [_elsewhere(r, shown(r["thread_id"], held), zone) for r in reversed(rows)]
    except Exception:
        logger.warning("[thread_posts] reading bot %s's other answers failed", bot_id, exc_info=True)
        return (), None
    return tuple(newest_within(lines, chars=ELSEWHERE_CHARS)), told_to


def _elsewhere(row: Mapping[str, Any], handle: str, zone: Zone) -> str:
    """``group:capex-4248#12 "Capex" [time] Ana (a1b2c3) asked "…"; you
    answered "…"``: the address is the answer's, which reads it whole."""
    title = f' "{quote_name(row["title"])}"' if row.get("title") else ""
    asked = ""
    if row.get("asked_by"):
        who = member_label(str(row["asked_by"]), row.get("asked_name"))
        words = _one_line_quote(row["asked_text"], ELSEWHERE_ASKED_CHARS) if row["asked_text"] else ""
        asked = f"{who} asked {words}; " if words else f"{who} called you; "
    said = (
        f"you answered {_one_line_quote(row['text'], ELSEWHERE_ANSWER_CHARS)}"
        if row["text"].strip()
        else "you posted files"
    )
    at = f"{row['created_at'].astimezone(zone):%Y-%m-%d %H:%M}"
    return f"{message_address(handle, row['number'])}{title} [{at}] {escape_body(asked + said)}"


# -- rendering -----------------------------------------------------------------


def _one_line(text: str) -> str:
    return " ".join(text.split())


def entry(message: ChatMessage, zone: Zone, *, cap: Optional[int] = None) -> str:
    """One message as the bot reads it. A text past ``cap`` is cut with a
    mark saying how to read it whole."""
    text = message.text.strip()
    if cap is not None:
        text = cut(text, cap, len(text), more=f"; `la groups read {message.address}` shows it whole")
    who = _one_line(message.author)
    if message.to:
        who += f" to {_one_line(message.to)}"
    if message.spot:
        who += f" {message.spot}"
    if message.quoting:
        who += f", quoting {message.quoting}"
    if message.files:
        who += f" {files_mark(message.files)}"
    if message.comments:
        who += f" [{message.comments} comment{'' if message.comments == 1 else 's'}]"
    if message.comment_on:
        who += f" [comment on #{message.comment_on}]"
    body = f"\n{_INDENT}".join(text.splitlines()) if text else ""
    head = f"#{message.number} [{message.at.astimezone(zone):%Y-%m-%d %H:%M}] {who}:"
    return f"{head} {body}" if body else head


def cut(text: str, cap: int, whole: int, *, more: str = "") -> str:
    """``text``, of ``whole`` characters, cut at ``cap`` with a mark saying
    so (``more`` added inside it); as it is within ``cap``."""
    if whole <= cap:
        return text
    return f"{text[:cap].rstrip()} [cut at {cap:,} of {whole:,} characters{more}]"


def newest_within(entries: list[str], *, chars: int) -> list[str]:
    """The newest of ``entries`` (oldest first) that fit ``chars`` together,
    a line break apart, oldest first."""
    kept: list[str] = []
    size = 0
    for text in reversed(entries):
        if size + len(text) + 1 > chars:
            break
        kept.append(text)
        size += len(text) + 1
    return kept[::-1]
