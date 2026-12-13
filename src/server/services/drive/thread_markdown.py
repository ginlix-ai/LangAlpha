"""A thread as Markdown for someone in the organization to read: what was
said, by whom, and what the agent did, from the thread's stored transcript
segments (``harness.agent.transcript.render``).

Each turn shows its sender and the agent's visible text; each tool call is
one line (its name and the short description its call gave, or the file
it named), with no other arguments and no results; attachments are named,
never embedded. A turn the server posted (a report-back, a wakeup, an alert
a pack's watcher raised) is a one-line notice, since its message was
written for the model, not by a person; a kind the base does not word reads
as a plain notice. Pure: the caller reads the segments and the facts around
them.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from src.server.utils.thread_stamp import stamped_title

TITLE_CHARS = 120
_DESCRIPTION_CHARS = 100
#: The call arguments that describe a call rather than carry its work, in
#: the order one is picked: a tool's own description first. A ``query`` or
#: ``url`` is never shown: either can carry a token or a person's data.
_DESCRIBED_BY = ("description", "title")
#: The arguments naming a file, shown as its path with no query or fragment.
_FILE_ARGS = ("file_path", "path")

#: The notices the base words, by the query type of the turn the server
#: posted, or by the sender a steer nobody sent names. Any other type is a
#: pack's (an alert its watcher raised) or one this server no longer runs,
#: and reads as ``_NOTICE``. An alert a live turn takes in is a report in
#: the transcript, not a steer (``harness.agent.transcript.render``).
_NOTICES = {
    "system": "A background task reported back.",
    "wakeup": "A scheduled wakeup fired.",
}
_NOTICE = "A notice arrived."
_SENDERS = {"chief_of_staff": "Chief of Staff", "agent": "Parent agent"}
_AGENT = "Agent"

_IMAGE = re.compile(r"^\[image\]$", re.MULTILINE)
_FILE = re.compile(r"^\[file: (.+)\]$", re.MULTILINE)

Partial = Literal["running", "behind"]


@dataclass(frozen=True)
class ThreadFacts:
    """What the segments do not say about their thread."""

    title: str | None = None
    workspace: str | None = None
    #: Who wrote a message that names no member: the workspace's owner.
    person: str = "User"
    #: The message text of each turn the server posted, by its query type.
    notices: Mapping[str, str] = field(default_factory=dict)
    #: Dates for the header when no segment carries a time.
    created_at: datetime | None = None
    updated_at: datetime | None = None
    #: Why the newest turn is missing: still running, or not saved yet.
    partial: Partial | None = None
    #: A fork whose turns before its own could not be read.
    earlier_missing: bool = False


def parse_segment(data: bytes) -> list[dict[str, Any]]:
    """A segment file's events; a line that is not an event is skipped."""
    events = []
    for line in data.decode(errors="replace").splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if isinstance(event, dict):
            events.append(event)
    return events


def one_line(text: str, limit: int) -> str:
    """``text`` on one line of at most ``limit`` characters."""
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def _file_named(value: str) -> str | None:
    """A file argument as a path: none for a URL, and never its query."""
    if "://" in value:
        return None
    return re.split(r"[?#]", value, maxsplit=1)[0].strip() or None


def describe_call(event: Mapping[str, Any]) -> str:
    """A tool call as one line: its name, and what its call said it does or
    the file it named."""
    line = f"- `{event.get('tool') or 'tool'}`"
    args = event.get("args")
    if isinstance(args, dict):
        for key in _DESCRIBED_BY:
            value = args.get(key)
            if isinstance(value, str) and value.strip():
                return f"{line}: {one_line(value, _DESCRIPTION_CHARS)}"
        for key in _FILE_ARGS:
            value = args.get(key)
            named = _file_named(value) if isinstance(value, str) else None
            if named:
                return f"{line}: {one_line(named, _DESCRIPTION_CHARS)}"
    return line


def _attachments_named(text: str) -> str:
    text = _IMAGE.sub("*(image attached)*", text)
    return _FILE.sub(lambda m: f"*(file attached: {m.group(1)})*", text)


def _at(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def _date_range(times: list[datetime], facts: ThreadFacts) -> str | None:
    if not times:
        times = [t for t in (facts.created_at, facts.updated_at) if t is not None]
    if not times:
        return None
    first, last = min(times).date(), max(times).date()
    return str(first) if first == last else f"{first} to {last}"


def _stamp(at: datetime | None) -> str:
    if at is None:
        return ""
    zone = at.tzname()
    return f" · {at:%Y-%m-%d %H:%M}" + (f" {zone}" if zone else "")


class _Page:
    """Blocks of Markdown, a speaker's name heading each change of speaker."""

    def __init__(self) -> None:
        self.blocks: list[str] = []
        self.speaker: str | None = None
        self.listing = False

    def say(self, speaker: str, text: str, at: datetime | None = None) -> None:
        if speaker != self.speaker or at is not None:
            self.blocks.append(f"**{speaker}**{_stamp(at)}")
            self.speaker = speaker
        self.blocks.append(text.strip())
        self.listing = False

    def call(self, line: str) -> None:
        if self.speaker != _AGENT:
            self.blocks.append(f"**{_AGENT}**")
            self.speaker = _AGENT
        if self.listing:
            self.blocks[-1] += "\n" + line
        else:
            self.blocks.append(line)
            self.listing = True

    def note(self, text: str) -> None:
        self.blocks.append(f"_{text}_")
        self.speaker = None
        self.listing = False

    def rule(self) -> None:
        if self.blocks and self.blocks[-1] != "---":
            self.blocks.append("---")
        self.speaker = None
        self.listing = False


def _steer_speaker(event: Mapping[str, Any], facts: ThreadFacts) -> str | None:
    """Who sent a steer, or None for one nobody sent (a notice)."""
    sender = event.get("from")
    member = event.get("sender")
    if sender in _NOTICES:
        return None
    if sender:
        label = _SENDERS.get(sender) or sender.replace("_", " ").capitalize()
        return f"{label} (for {member})" if member else label
    return member or facts.person


def _is_notice(event: Mapping[str, Any], facts: ThreadFacts) -> bool:
    """A turn the server posted: its text is one of ``facts.notices`` and no
    member wrote it. A member who quotes a wakeup is still the member. The
    transcript carries no query id, so a person alone in a workspace who
    quotes one word for word cannot be told apart."""
    return not event.get("sender") and str(event.get("text") or "").strip() in facts.notices


def _steer_notice(event: Mapping[str, Any]) -> str | None:
    if event.get("report") or (
        # A report steered in before reports were marked: nobody types this.
        not event.get("from")
        and not event.get("sender")
        and str(event.get("text", "")).lstrip().startswith("<system>")
    ):
        return _NOTICES["system"]
    return _NOTICES.get(event.get("from") or "")


def first_message(segments: Iterable[list[dict[str, Any]]], facts: ThreadFacts) -> str | None:
    """The first message a person wrote, as an untitled thread is titled."""
    for events in segments:
        for event in events:
            text = event.get("text")
            if (
                event.get("type") == "user"
                and not event.get("steering")
                and isinstance(text, str)
                and text.strip()
                and not _is_notice(event, facts)
            ):
                return text
    return None


def thread_title(segments: list[list[dict[str, Any]]], facts: ThreadFacts) -> str:
    if facts.title and facts.title.strip():
        return one_line(facts.title, TITLE_CHARS)
    first = first_message(segments, facts)
    if first:
        words = _FILE.sub("", _IMAGE.sub("", stamped_title(first)))
        return one_line(words, TITLE_CHARS) or "Thread"
    return "Thread"


def render_thread(segments: list[list[dict[str, Any]]], facts: ThreadFacts) -> tuple[str, str]:
    """``(title, markdown)`` of a thread's turns, ``segments`` being each
    turn's events, oldest first."""
    title = thread_title(segments, facts)
    page = _Page()
    times: list[datetime] = []
    if facts.earlier_missing:
        page.note("The turns before this thread was forked are not included.")
    for events in segments:
        page.rule()
        for event in events:
            kind = event.get("type")
            at = _at(event.get("at"))
            if at is not None:
                times.append(at)
            if kind == "user":
                text = str(event.get("text") or "")
                if event.get("steering"):
                    notice = _steer_notice(event)
                    if notice is not None:
                        page.note(notice)
                        continue
                    speaker = _steer_speaker(event, facts)
                elif _is_notice(event, facts):
                    page.note(_NOTICES.get(facts.notices[text.strip()], _NOTICE))
                    continue
                else:
                    speaker = event.get("sender") or facts.person
                if text.strip():
                    page.say(speaker or facts.person, _attachments_named(text), at)
            elif kind == "assistant":
                text = str(event.get("text") or "")
                if text.strip():
                    page.say(_AGENT, text)
            elif kind == "tool_call":
                page.call(describe_call(event))
    if page.blocks and page.blocks[-1] == "---":
        page.blocks.pop()

    header = [f"# {title}"]
    about = " · ".join(
        part for part in (facts.workspace, _date_range(times, facts)) if part
    )
    if about:
        header.append(about)
    footer = []
    if facts.partial == "running":
        footer = ["---", "_A turn was still running when this was published; it is not included._"]
    elif facts.partial == "behind":
        footer = ["---", "_The newest turn was not saved yet when this was published; it is not included._"]
    return title, "\n\n".join([*header, *page.blocks, *footer]) + "\n"
