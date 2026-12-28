"""What people wrote in a thread, for a page others read.

A transcript keeps each message as the agent read it: file names and where
they are saved ahead of the words, comments as the block they travel in, and
after them context and skill instructions written for the agent alone. The
turn's stored query keeps what was sent, so a message that opened a turn is
shown from its query alone (``match_queries``), whatever the text holds. What
has none, a message sent while the agent worked above all, is read back out
of the text, which then shows nothing from the first thing the server added.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from operator import add
from typing import Any, NamedTuple

from src.server.contracts.turn_kinds import is_notification_type
from src.server.services.artifacts.comments import COMMENT_BLOCK, sent_words
from src.server.utils.thread_stamp import quotes_as_markdown

#: The event key a turn's stored query is matched under.
QUERY = "query"

#: A block ahead of the words (``inject_multimodal_context``): its label, whose
#: file name may hold anything, then the placeholder a transcript writes.
_AHEAD = re.compile(
    r"\s*\[Attached (?:PDF|image): .*?\](?:\n\[image\]|\n\[file: [^\n]*\])?(?:\n|\Z)", re.DOTALL
)
_PLACEHOLDER = re.compile(r"^\[(?:image|file: (.+))\](?:\n|\Z)", re.MULTILINE)
_REMINDER = re.compile(r"(?:\A\s*|\n\n)<system-reminder>\n")
#: Skills go after the reminders of a message that opens a turn
#: (``build_skill_content``), and are not marked where one is not reloaded.
_SKILL = re.compile(r'(?:\A\s*|\n\n)\[Instruction(?:: |s\]\n)|(?:\A\s*|\n)<loaded-skill name="[^"\n]+"')
_ADDED = re.compile(f"{_REMINDER.pattern}|{_SKILL.pattern}")
#: What may follow a file's name in its label.
_NAMED = re.compile(r"\]|, \d+ pages?\b|, from | \(saved to ")
_COMMAND = re.compile(r"\A/\S+\s*")


def _attached(name: str | None, image: bool) -> str:
    kind = "image" if image else "file"
    return f"*({kind} attached: {' '.join(name.split())})*" if name else f"*({kind} attached)*"


def _placeholders(text: str) -> tuple[str, tuple[str, ...]]:
    """``text`` without the lines standing for its images and files, and a
    line naming each."""
    found = tuple(_attached(m[1], image=m[1] is None) for m in _PLACEHOLDER.finditer(text))
    return (_PLACEHOLDER.sub("", text) if found else text).strip(), found


def _before_added(text: str) -> str:
    """``text`` up to the first thing the server added to a message that
    opened a turn. A comment's words may look like a skill's opening, but no
    reminder is ever inside the block they travel in."""
    if reminder := _REMINDER.search(text):
        text = text[: reminder.start()]
    first = _ADDED.search(text)
    if first and (block := COMMENT_BLOCK.search(text)) and block.start() < first.start():
        first = _ADDED.search(text, block.end())
    return text[: first.start()] if first else text


@dataclass(frozen=True)
class Message:
    """A message as its sender meant it to be read."""

    words: str
    #: A line for each file sent with it.
    files: tuple[str, ...] = ()

    @classmethod
    def of(cls, event: Mapping[str, Any]) -> Message:
        """The message of a transcript's ``user`` event."""
        if (query := event.get(QUERY)) is not None:
            sent = _content(query)
            comments = (query.get("metadata") or {}).get("artifact_comments")
            files = tuple(_attached(f["name"], f.get("type") == "image") for f in _files(query))
            return cls(sent_words(sent) if comments else sent, files)
        text = str(event.get("text") or "")
        if event.get("steering") and str(event.get("id")).startswith("steering-"):
            # Delivered by the steering middleware, not a message that opens
            # as one did before it. Only cards are sent beside it, in reminders
            # that close it: a transcript from before it said where they begin
            # shows nothing from the first, though the sender may have typed it,
            # and one that does not say takes a comment block for comments.
            end = event.get("said_chars")
            if end is None and text.endswith("</system-reminder>") and (beside := _REMINDER.search(text)):
                end = beside.start()
            said = text[:end]
            return cls((sent_words(said) if event.get("comments", True) else said).strip())
        while ahead := _AHEAD.match(text):
            text = text[ahead.end() :]
        words, files = _placeholders(_before_added(text))
        return cls(sent_words(words), files)

    @property
    def markdown(self) -> str:
        return "\n".join(part for part in (quotes_as_markdown(self.words).strip(), *self.files) if part)


def posted_type(event: Mapping[str, Any]) -> str | None:
    """The query type of a turn the server posted, or None for a person's."""
    if (query := event.get(QUERY)) is not None:
        return str(query["type"]) if is_notification_type(query.get("type")) else None
    unsent = not event.get("sender") and not event.get("from")
    # No query to say so, or a report steered in before they were marked:
    # nobody types this.
    return "system" if unsent and str(event.get("text") or "").lstrip().startswith("<system>") else None


def match_queries(
    segments: Iterable[Sequence[dict[str, Any]]], queries: Sequence[Mapping[str, Any]]
) -> None:
    """Put each stored query of one thread on the event of the message it
    opened a turn with, under ``QUERY``. Both are in the order sent, and a
    transcript names no query, so they are paired in that order, as many as
    can be, each message with a query that says exactly what it does; of the
    ways to, the one that fits best (``_Sent.opened``), then the earliest. A
    query with no message (an answer to a pause, a run that failed before it
    began) is left out."""
    sent = [_Sent.of(query) for query in queries]
    openers = [
        event
        for events in segments
        for event in events
        if event.get("type") == "user" and not event.get("steering") and str(event.get("text") or "").strip()
    ]
    # The best pairing of the messages so far with the first n queries: how
    # well it fits, and its last pair linked to those before.
    best: list[tuple[_Fit, Any]] = [(_Fit(), None)] * (len(sent) + 1)
    for event in openers:
        fits = {i: fit for i, query in enumerate(sent) if (fit := query.opened(event))}
        if not fits:
            continue
        first = min(fits)
        now = best[: first + 1]
        for i in range(first, len(sent)):
            top = max(now[i], best[i + 1], key=lambda pairing: pairing[0])
            if fit := fits.get(i):
                before, pairs = best[i]
                if (total := _Fit(*map(add, before, fit))) > top[0]:
                    top = total, (event, i, pairs)
            now.append(top)
        best = now
    pairs = best[-1][1]
    while pairs:
        event, i, pairs = pairs
        event[QUERY] = queries[i]
    for event in openers:
        # What the server posted never reads as a person's, even out of order.
        if QUERY not in event:
            posted = (i for i, query in enumerate(sent) if query.posted and query.opened(event))
            if (found := next(posted, None)) is not None:
                event[QUERY] = queries[found]


def _content(query: Mapping[str, Any]) -> str:
    return str(query.get("content") or "").strip()


def _files(query: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    entries = (query.get("metadata") or {}).get("attachments") or ()
    return [e for e in entries if isinstance(e, Mapping) and e.get("name")]


class _Fit(NamedTuple):
    """How well queries fit their messages, what says most first."""

    messages: int = 0
    #: How much of the text is their words.
    words: int = 0
    #: What the server posted before a person's words that say the same.
    posted: int = 0
    #: Files sent with them that the message names.
    files: int = 0
    #: A skill came where one was asked for, and only there. One already
    #: loaded leaves no sign, so this only tells apart what is else alike.
    skills: int = 0


class _Sent(NamedTuple):
    """A query as every message after it is held against, worked out once."""

    #: Its words, and as the agent may be shown them: without their command.
    words: tuple[str, ...]
    files: tuple[str, ...]
    #: Whether a skill was asked for with it, picked or by its command.
    skilled: bool
    posted: bool

    @classmethod
    def of(cls, query: Mapping[str, Any]) -> _Sent:
        # The answer to a pause goes on with a turn already open.
        if query.get("type") == "resume_feedback":
            return cls((), (), False, False)
        context = (query.get("metadata") or {}).get("additional_context") or ()
        content = _content(query)
        return cls(
            (content, _COMMAND.sub("", content)),
            tuple(str(f["name"]) for f in _files(query)),
            any(isinstance(c, Mapping) and c.get("type") == "skills" for c in context),
            is_notification_type(query.get("type")),
        )

    def opened(self, event: Mapping[str, Any]) -> _Fit | None:
        """How well the message fits, None where it is not these words with
        nothing around them but what the server adds."""
        # No member writes what the server posts.
        if self.posted and event.get("sender"):
            return None
        text = str(event["text"])
        said = _past_files(text, self.files).lstrip()
        for words in self.words:
            if said.startswith(words) and _only_added(rest := said[len(words) :]):
                # Words sent twice are told apart by their files, which the
                # server names around the words: the words may name one too.
                around = text[: len(text) - len(said)] + rest
                if not self.posted and any(name not in around for name in self.files):
                    return None
                skills = self.skilled == bool(_SKILL.search(rest))
                return _Fit(1, len(words), self.posted, len(self.files), skills)
        return None


def _only_added(rest: str) -> bool:
    return not rest.strip() or _ADDED.match(rest) is not None


def _past_files(text: str, names: Sequence[str]) -> str:
    """``text`` past the files so named, each labelled ahead of the words with
    the placeholder its block leaves (``inject_multimodal_context``)."""
    names = sorted(names, key=len, reverse=True)
    openings = [(f"[Attached {kind}: {n}", block) for n in names for kind, block in (("image", "[image]"), ("PDF", f"[file: {n}]"))]
    while found := next(
        ((o, block) for o, block in openings if text.startswith(o) and _NAMED.match(text, len(o))), None
    ):
        opening, block = found
        text = text[len(opening) :].partition("]")[2].lstrip("\n").removeprefix(block).lstrip("\n")
    return text
