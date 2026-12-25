"""Telling the host application that a reconnect found, and maybe started, a
sandbox.

The reconnect is the only code that sees the provider's state before a start
(stopped, archived, paused) and times the provider's own start call, which
is what separates a slow archive restore from a slow setup of ours. The
library knows nothing of the server's records, so it reports to one listener
the server registers at startup. A listener failure is never the reconnect's.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Protocol

import structlog

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class RuntimeStartReport:
    sandbox_id: str
    provider_kind: Optional[str]
    #: The provider's state when the reconnect read it; an archive in
    #: progress reads ``archiving``.
    state_before: str
    #: Whether this reconnect called the provider's start. False when the
    #: sandbox was running, or another caller's start brought it up: that
    #: caller's reconnect reports it.
    started: bool
    #: From the state read to the runtime up: the provider's start and any
    #: wait for a start or stop already under way. None when not started.
    start_ms: Optional[int]


class RuntimeListener(Protocol):
    """What the server is told of a sandbox a reconnect found down."""

    async def found_down(
        self, sandbox_id: str, provider_kind: str, asked_at: float
    ) -> None:
        """The provider reported it down, asked at *asked_at*
        (``time.monotonic()``), and the reconnect is about to start it. Another
        caller may have started it since."""

    async def came_up(self, report: RuntimeStartReport) -> None:
        """The reconnect found it running, or its start finished."""


_listener: Optional[RuntimeListener] = None


def set_runtime_listener(listener: Optional[RuntimeListener]) -> None:
    global _listener
    _listener = listener


async def report_runtime_down(
    sandbox_id: str, provider_kind: str, asked_at: float
) -> None:
    if _listener is None:
        return
    try:
        await _listener.found_down(sandbox_id, provider_kind, asked_at)
    except Exception as e:
        logger.debug("Runtime listener raised; ignoring", error=str(e))


async def report_runtime_start(report: RuntimeStartReport) -> None:
    if _listener is None:
        return
    try:
        await _listener.came_up(report)
    except Exception as e:
        logger.debug("Runtime listener raised; ignoring", error=str(e))
