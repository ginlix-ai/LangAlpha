"""A call's job, its live progress watched from its launch to its end.

A Bash or ExecuteCode call watches each job it launches through the host's
``JobProgress`` (``LIVE_PROGRESS.md``) and unwatches it when the job ends in
the call. A job that outlives the call is handed over with its watch: to the
run's shelf, which ends the watch when it ends the job, or to the thread's
ledger, whose settle ends it in the application. The watch goes with the
ledger's row as the row's write turns out, a cancel meanwhile included
(``command_handoff._Held``), so a job the ledger owns is never unwatched by
the call that wrote its row. What a job printed is found by its call whoever
ends the watch, so a cancelled call has its output kept (``keep_output``)
apart from it. Progress is shown, never waited for, so nothing here holds a
call up or fails it.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING

import structlog

from harness.agent.host import JobAddress, host
from harness.agent.tools.command_handoff import run_id_of
from harness.core.sandbox.jobs.runner import JobRef

if TYPE_CHECKING:
    from harness.agent.tools.command_handoff import CommandCall

logger = structlog.get_logger(__name__)

#: The longest a call waits on the host over its job.
_TELL_TIMEOUT_S = 2.0


class ProgressWatch:
    """The job of one call whose progress is watched, while it is that
    call's to end. Execution context of the call that holds it."""

    def __init__(self, call: CommandCall) -> None:
        self._call = call
        self._address: JobAddress | None = None
        #: The newest job, for ``keep_output``: whoever its watch went to.
        self._newest: JobAddress | None = None

    async def launched(self, ref: JobRef) -> None:
        """Watch a job about to launch (``JobContext.on_launch``); a code
        run's rerun is a job of its own, and the one before it has ended."""
        await self.ended()
        address = self._newest = progress_address(self._call, ref)
        progress = host().progress
        if address is not None and progress is not None:
            self._address = address
            await _tell("watch the progress", progress.watch, address)

    def hand_over(self) -> ProgressWatch:
        """The watch, for whoever keeps the job past the call: the call's
        own end leaves it alone from now on."""
        kept = ProgressWatch(self._call)
        kept._address, self._address = self._address, None
        kept._newest = self._newest
        return kept

    def take_back(self, kept: ProgressWatch) -> None:
        """A watch handed over to a keeper that never took the job (a row
        that was not written): the call's to end again."""
        self._address, kept._address = kept._address, None

    async def ended(self) -> None:
        """The job ended: its progress closes."""
        address, self._address = self._address, None
        progress = host().progress
        if address is not None and progress is not None:
            await _tell("unwatch the progress", progress.unwatch, address)

    async def keep_output(self) -> None:
        """No result carries what the job printed: its log stays findable."""
        outputs = host().outputs
        if self._newest is not None and outputs is not None:
            await _tell("keep the output", outputs.keep, self._newest)


async def _tell(
    what: str, act: Callable[[JobAddress], Awaitable[None]], address: JobAddress
) -> None:
    try:
        async with asyncio.timeout(_TELL_TIMEOUT_S):
            await asyncio.shield(act(address))
    except Exception as e:  # noqa: BLE001 - neither ever fails a call
        logger.debug(f"Could not {what} of a job", command_id=address.command_id, error=str(e))


def progress_address(call: CommandCall, ref: JobRef) -> JobAddress | None:
    """Where a job's progress is shown; None for a call with no computer to
    read it on. A subagent's call runs under its task's checkpoint
    namespace, ``task:<id>``, which names its lane."""
    computer_id = call.computer_id()
    if computer_id is None:
        return None
    configurable = (call.config or {}).get("configurable") or {}
    namespace = str(configurable.get("checkpoint_ns") or "").split("|", 1)[0]

    def text(key: str) -> str | None:
        value = configurable.get(key)
        return str(value) if value else None

    return JobAddress(
        command_id=ref.command_id,
        computer_id=computer_id,
        job_ref=ref.to_dict(),
        thread_id=text("thread_id"),
        workspace_id=text("workspace_id"),
        user_id=text("user_id"),
        tool_call_id=call.tool_call_id,
        agent=namespace if namespace.startswith("task:") else "main",
        run_id=run_id_of(call.config),
    )
