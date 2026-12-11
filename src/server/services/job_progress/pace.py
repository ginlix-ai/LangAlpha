"""How fast this worker's followers read progress by held reads.

A follower of a computer whose runtime cannot stream, or whose kind's
``progress_stream`` is off, reads every followed file in one exec a tick.
The deployment's sandbox settings give each kind its tick
(``progress_tick_s``) and every worker a budget of such execs a second
(``progress_exec_budget``); past the budget every held-read follower's tick
stretches to fit. A streamed follower costs no exec a tick, but opening its
stream costs a few calls on the computer's provider, so each open counts as
one exec of the same budget, as does a held read that does not wait (a
follower's first, or one after a failure), which no tick paces, and a
second's of them stretch the held reads' ticks as their followers do. Every
exec start, a ticked read's included, takes its turn in one budget, a
fractional one too, so ticks shape the cadence and the budget holds however
they fall. Execution context, like a semaphore: nothing reads it as truth.
"""

from __future__ import annotations

import asyncio
import math
import time
from collections import deque
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Optional

from harness.config.core import ResourceTieredConfig, SandboxConfig

from src.server import runtime


def sandbox_settings() -> SandboxConfig:
    """The loaded sandbox settings, or their defaults in a process that
    loaded none (a script, a test)."""
    config = runtime.agent_config
    return config.sandbox if config is not None else SandboxConfig()


@dataclass(frozen=True)
class Pace:
    """How a follower of one computer reads: streamed where its runtime can
    and ``stream`` allows, else by held reads every ``tick_s`` seconds,
    inside ``budget`` such reads a second for the worker."""

    tick_s: float
    budget: float
    stream: bool = True

    @classmethod
    def of(cls, kind: str | None) -> Pace:
        """The pace of a computer of ``kind``; a kind with no settings of
        its own reads at the defaults."""
        sandbox = sandbox_settings()
        try:
            settings: ResourceTieredConfig = sandbox.settings_for(kind or sandbox.provider)
        except ValueError:
            settings = ResourceTieredConfig()
        return cls(settings.progress_tick_s, sandbox.progress_exec_budget, settings.progress_stream)


class Pacer:
    """This process's followers reading by held reads, and the streams its
    followers opened in the last second."""

    def __init__(self) -> None:
        self.followers = 0
        self._opens: deque[float] = deque()
        #: Exec starts the budget allows now (a bucket a second's budget
        #: deep, at least one), and when it was last filled (monotonic).
        self._room: Optional[float] = None
        self._filled_at = 0.0

    @contextmanager
    def following(self) -> Iterator[None]:
        """One follower, for as long as it follows."""
        self.followers += 1
        try:
            yield
        finally:
            self.followers -= 1

    def tick_for(self, pace: Pace) -> int:
        """The tick a follower reads at now, in whole seconds: its kind's,
        or as long as keeps every follower, and the opens, inside the
        budget."""
        return math.ceil(max(pace.tick_s, (self.followers + self.opens()) / pace.budget))

    def opens(self) -> int:
        """Streams opened in the last second."""
        now = time.monotonic()
        while self._opens and now - self._opens[0] >= 1.0:
            self._opens.popleft()
        return len(self._opens)

    async def open(self, pace: Pace, *, ticked: bool = False) -> None:
        """Wait until one more exec start fits the budget, and count it: a
        stream's open or a held read that does not wait, which stretch the
        ticks, or a read a tick paces (``ticked``), which does not."""
        while True:
            now = time.monotonic()
            depth = max(pace.budget, 1.0)
            if self._room is None:
                self._room = depth
            else:
                self._room = min(depth, self._room + (now - self._filled_at) * pace.budget)
            self._filled_at = now
            if self._room >= 1.0:
                break
            await asyncio.sleep((1.0 - self._room) / pace.budget)
        self._room -= 1.0
        if not ticked:
            self._opens.append(now)


#: This process's pacer.
PACER = Pacer()
