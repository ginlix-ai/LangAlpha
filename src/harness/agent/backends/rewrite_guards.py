"""What a rewrite of a file many conversations save to must know of it.

Two of them hold copies of the same index or list, and the later rewrite, made
from the older copy, would undo what the other saved. A tier names such files
by key (``StoreBackend``), each with a guard that follows what the agent has
seen of it this turn and refuses, once, a rewrite made without the rest. What
a refusal shows counts as seen, so writing again is the agent's choice.
"""

from __future__ import annotations

from typing import Protocol

from harness.agent.backends.read_window import MAX_READ_CHARS
from harness.agent.backends.results import RouteRefused

#: What Read's clip mark, and the number and break of each line, may take.
_READ_MARGIN_CHARS = 2_000
_READ_NUMBER_CHARS = 10

#: Seen in place of a text the agent has not read, which no file equals: an
#: empty one would be taken for read.
_UNREAD = "\0"

#: The most of the file a refusal shows; past it the agent reads it instead.
_SHOWN_CHARS = 4_000


class DroppedLinesError(RouteRefused, ValueError):
    """Raised for a rewrite that drops lines the agent has not read this turn."""


class StaleRewriteError(RouteRefused, ValueError):
    """Raised for a rewrite of a file that changed since the agent saw it."""


class RewriteGuard(Protocol):
    """One file's guard, for the turn whose backend holds it."""

    #: What a save of the file is answered with beside its result.
    note: str | None

    def check(self, name: str, current: str, content: str) -> None:
        """Refuse ``content`` over ``current`` by raising."""

    def was_read(self, window: str, content: str) -> None:
        """Read showed ``window`` of ``content``."""

    def was_written(self, content: str) -> None: ...

    def was_edited(self, before: str, after: str) -> None: ...


class IndexGuard:
    """A tier's index, to which every conversation adds lines: refuses a
    rewrite that drops one the agent neither read nor wrote. What its context
    shows of the index does not count: it may be cut, or older than the file."""

    #: Its pointer only follows the save it points to, which said it.
    note: str | None = None

    def __init__(self) -> None:
        self._seen: set[str] = set()

    def check(self, name: str, current: str, content: str) -> None:
        known = self._seen.union(content.splitlines())
        dropped = [line for line in current.splitlines() if line.strip() and line not in known]
        if not dropped:
            return
        many = len(dropped) != 1
        head = (
            f"Nothing was written: this drops {len(dropped)} line{'s' if many else ''} of {name}, "
            "which other conversations add to as well."
        )
        lines = "\n".join(dropped)
        if len(lines) > _SHOWN_CHARS:
            raise DroppedLinesError(f"{head} Read it first, then write it.")
        self._seen.update(dropped)
        them = "them" if many else "it"
        raise DroppedLinesError(
            f"{head} Add yours with Edit, or write it again with {them} kept, or without {them} "
            f"if you mean to drop {them}:\n{lines}"
        )

    def was_read(self, window: str, content: str) -> None:
        self._seen.update(_lines_shown(window))

    def was_written(self, content: str) -> None:
        self._seen.update(content.splitlines())

    def was_edited(self, before: str, after: str) -> None:
        # Its own lines alone: the edit shows it no other's.
        self._seen.update(set(after.splitlines()) - set(before.splitlines()))


class WholeFileGuard:
    """A list where a line's section says how things stand (a bot's open
    work), so one moved or closed meanwhile is undone by a rewrite that drops
    nothing: refuses any not made from the file as it stands, whole. The copy
    the turn's context shows counts (``was_shown``), or every rewrite would
    cost a read."""

    def __init__(self, *, note: str | None = None) -> None:
        self.note = note
        self._seen = ""

    def check(self, name: str, current: str, content: str) -> None:
        if current.strip() == self._seen.strip():
            return
        head = (
            f"Nothing was written: {name} is not as you last saw it, as your "
            "other conversations save it too."
        )
        if len(current) > _SHOWN_CHARS:
            raise StaleRewriteError(f"{head} Read it first, then write it.")
        self._seen = current
        raise StaleRewriteError(
            f"{head} Make your change to what it holds now, with Edit or by writing it whole:\n{current}"
            if current.strip()
            else f"{head} It is empty now: write only what is still open."
        )

    def was_shown(self, content: str) -> None:
        """The turn's context holds the whole of ``content``."""
        self._seen = content

    def was_read(self, window: str, content: str) -> None:
        if _lines_shown(window) == content.splitlines():
            self._seen = content

    def was_written(self, content: str) -> None:
        self._seen = content

    def was_edited(self, before: str, after: str) -> None:
        # Over text it had not seen, it knows its own edit alone.
        self._seen = after if before == self._seen else _UNREAD


def _lines_shown(window: str) -> list[str]:
    """The lines of ``window`` Read shows whole: numbered, and clipped past
    ``MAX_READ_CHARS``. Counted short rather than long, as a line taken for
    seen may be dropped."""
    room = MAX_READ_CHARS - _READ_MARGIN_CHARS
    shown: list[str] = []
    for line in window.splitlines():
        room -= len(line) + _READ_NUMBER_CHARS
        if room < 0:
            break
        shown.append(line)
    return shown
