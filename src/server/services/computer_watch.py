"""What a running turn does when its computer stops answering mid-task.

The agent's tool wrapper asks this (``ComputerUnreachableStopMiddleware``):
whether the machine came back within the minute most drops last, and, past
that, to stop the turn where its checkpoint stands so it goes on by itself
once the machine is back (``computer_wait``).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Any, Optional

from harness.core.sandbox.providers.ssh_errors import SSHConnectError, connect_failure
from src.server.services.computer_wait import retry_gaps, waitable

logger = logging.getLogger(__name__)


class TurnComputerWatch:
    """One turn's watch over its computer. ``pauses`` is False for a turn a
    chat app sent, whose reader takes a stopped run for its answer."""

    def __init__(self, *, thread_id: str, run_id: str, pauses: bool) -> None:
        self._pauses = pauses
        self._thread_id = thread_id
        self._run_id = run_id
        self._waiting: Optional[asyncio.Task[bool]] = None
        self._calls = 0
        self._gone = False

    def pauses(self, failure: BaseException) -> bool:
        """Whether the turn stops to go on later: not for a machine that will
        not be back by itself, whose owner took it off the account."""
        return self._pauses and not self._gone and waitable(failure) is not None

    async def back(
        self, failure: BaseException, reach: Callable[[], Awaitable[Any]]
    ) -> bool:
        """Whether the machine answers ``reach`` within the time a turn tries
        it for. The turn's calls that failed together wait as one, and once a
        stop has taken the last of them nothing goes on trying."""
        away = waitable(failure)
        if away is None:
            return False
        if self._waiting is None or self._waiting.done():
            self._waiting = asyncio.create_task(self._watch(away, reach))
        waiting = self._waiting
        self._calls += 1
        try:
            return await asyncio.shield(waiting)
        finally:
            self._calls -= 1
            if not self._calls:
                # Let go of first: a call that comes before the cancel lands
                # would share it, and end with it.
                self._waiting = None
                waiting.cancel()

    async def _watch(
        self, away: SSHConnectError, reach: Callable[[], Awaitable[Any]]
    ) -> bool:
        for gap in retry_gaps(away):
            await asyncio.sleep(gap)
            try:
                await reach()
                return True
            except Exception as e:  # noqa: BLE001 - the next look asks again
                failure = connect_failure(e)
                if failure is not None and failure.answered:
                    # It is up and refuses, which the turn's next call says.
                    return True
                if failure is not None and waitable(e) is None:
                    self._gone = True
                    return False
                logger.debug(f"Run {self._run_id}'s computer is still away: {e}")
        return False

    async def pause(self, failure: BaseException) -> bool:
        """Stop the whole turn for its computer, from a subagent of it, which
        the turn's stop then ends too. False when no turn of it runs here:
        one that ended leaves its subagents to finish on their own."""
        from src.server.services.runs.executor import LocalRunExecutor

        return await LocalRunExecutor.get_instance().signal_cancel(
            self._thread_id, self._run_id, user_initiated=False, lost_computer=failure
        )
