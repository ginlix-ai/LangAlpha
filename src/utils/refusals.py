r"""One way for every guard to say it refused something, so a deployment can
find all of it in the log.

A guard that refuses a request, a connection or an operation, withholds
something, or falls back to a weaker way of working reports it through
``refused``. The line is a warning that starts with ``[guard:<name>]``, so
``grep '\[guard:'`` on the server's log lists every one of them, and the name
says which guard spoke.

A refusal a caller can repeat at will is passed a ``key`` (the host, origin,
user or tool it was about). Lines for the same guard and key are then written
at most once a minute, the next one saying how many were left out, and one
guard writes at most ``_MAX_LINES`` such lines a minute whatever their keys, so
the log cannot be filled through a guard. Control characters in an argument
are written escaped, so a value a caller chose stays on the guard's own line.
"""

from __future__ import annotations

import logging
import re
import threading
import time

__all__ = ["PREFIX", "refused"]

#: What every line starts with, before the guard's name.
PREFIX = "[guard:"

_QUIET_SECONDS = 60.0
#: The keys remembered for one guard, and the keyed lines it may write within
#: one quiet period.
_MAX_KEYS = 256
_MAX_LINES = 20

_CONTROL = re.compile("[\x00-\x1f\x7f-\x9f\u2028\u2029]")


def _escaped(found: re.Match[str]) -> str:
    return found.group().encode("unicode_escape").decode("ascii")


class _OneLine:
    """An argument as the log shows it: itself, with control characters escaped."""

    __slots__ = ("value",)

    def __init__(self, value: object) -> None:
        self.value = value

    def __str__(self) -> str:
        return _CONTROL.sub(_escaped, str(self.value))

    def __repr__(self) -> str:
        return _CONTROL.sub(_escaped, repr(self.value))


class _Guard:
    """What one guard wrote lately for its keyed refusals."""

    __slots__ = ("keys", "began", "written", "over")

    def __init__(self, now: float) -> None:
        #: key -> [when a line was last written, how many were left out since].
        self.keys: dict[str, list[float]] = {}
        #: When the current quiet period began, the lines written in it, and
        #: the ones left out of it for being past ``_MAX_LINES``.
        self.began = now
        self.written = 0
        self.over = 0


_lock = threading.Lock()
#: guard -> what it wrote lately.
_seen: dict[str, _Guard] = {}


def refused(
    logger: logging.Logger,
    guard: str,
    message: str,
    *args: object,
    key: object | None = None,
    level: int = logging.WARNING,
) -> None:
    """Log that ``guard`` refused, withheld or fell back.

    Args:
        logger: The calling module's logger, so the line keeps its origin.
        guard: A short dotted name for the guard, stable across releases
            (``egress.destination``, ``cors.origin``).
        message: What was refused and, where a setting decides it, the setting
            to change, with ``%`` placeholders for ``args``. Never a secret, a
            token, a URL's query or a user's content.
        key: What the refusal was about, when a caller can cause it again and
            again. Lines for the same guard and key are written at most once a
            minute, and the guard's keyed lines are capped together.
        level: ``logging.WARNING`` unless the server cannot work until an
            operator acts, which is an error.
    """
    left_out = over = 0
    if key is not None:
        now = time.monotonic()
        name = str(key)[:200]
        with _lock:
            state = _seen.get(guard)
            if state is None:
                state = _seen[guard] = _Guard(now)
            entry = state.keys.get(name)
            if entry is not None and now - entry[0] < _QUIET_SECONDS:
                entry[1] += 1
                return
            if now - state.began >= _QUIET_SECONDS:
                over = state.over
                state.began, state.written, state.over = now, 0, 0
            if state.written >= _MAX_LINES:
                state.over += 1
                return
            state.written += 1
            if entry is not None:
                left_out = int(entry[1])
            elif len(state.keys) >= _MAX_KEYS:
                # The oldest key goes: a dict keeps the order keys were added in.
                state.keys.pop(next(iter(state.keys)))
            state.keys[name] = [now, 0]
    if left_out:
        message += " (%d more like this since the last line)"
        args = (*args, left_out)
    if over:
        message += " (%d more from this guard were left out before it)"
        args = (*args, over)
    logger.log(
        level,
        f"{PREFIX}{guard}] {message}",
        *(arg if isinstance(arg, (int, float)) else _OneLine(arg) for arg in args),
    )
