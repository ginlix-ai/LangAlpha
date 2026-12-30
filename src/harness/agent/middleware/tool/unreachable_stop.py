"""What a turn does once its computer stops answering a tool call.

Most machines that drop are back within a minute, so the call first waits for
its own (``ComputerWatch``, the server's). Back in time, the failed result says
the connection dropped and that the call may have taken effect, and the agent
goes on. Still away, the turn stops where its checkpoint stands, to be resumed
once the machine is back: every further call would fail the same way while each
model call in between is paid for.

A turn that cannot stop for it (a chat app's, one with no watch) goes on with a
note that the computer is offline and that retrying will not bring it back,
since the error text alone has led an agent to probe an offline machine
hundreds of times. While it is the tunnel gateway that is silent, the call's
own error says so and no note blames the computer. One of those that nobody
watches ends instead, finalizing as a failed run whose ``error_kind`` is
``computer_unreachable``, as a turn that could not reach the machine at its
start does.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import replace
from typing import Any

from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ToolCallRequest
from langchain_core.messages import ToolMessage
from langgraph.config import get_stream_writer
from langgraph.types import Command

from harness.agent.middleware.background_subagent.context import (
    current_background_tool_call_id,
)
from harness.agent.host import ComputerWatch
from harness.agent.wire import COMPUTER_WAIT_EVENT_TYPE
from harness.core.sandbox.providers.ssh_errors import connect_failure
from harness.core.sandbox.unreachable import unreachable_code, watch_unreachable


_WAITING = "waiting"
_OVER = "over"

# How long the machine has to run nothing, for a look at whether it is back.
_ANSWER_WITHIN_S = 15

# How long a subagent's call outlasts the stop it asked its turn for.
_STOPPED_WITHIN_S = 60.0

OFFLINE_NOTE = (
    "The computer is offline. Calls that need it (Bash, ExecuteCode, the file tools) "
    "will fail until its owner brings it back; retrying, probing or sleeping will not "
    "bring it back sooner. Don't call them again: finish what you can without it, "
    "then stop and tell the user their computer is offline."
)


BACK_NOTE = (
    "The connection to the computer dropped during this call, and the computer is back "
    "now. The call may have taken effect or may still be running: check that before you "
    "run it again."
)

# Times in a row a call may find the machine silent though it reads as back,
# before it is taken as away: it would otherwise be called for ever.
_BACK_IN_VAIN = 2


def _with_note(result: ToolMessage, note: str) -> ToolMessage:
    """``result`` with ``note`` after its text, once."""
    content = result.content
    if isinstance(content, str):
        if note in content:
            return result
        return result.model_copy(update={"content": f"{content}\n\n{note}"})
    if isinstance(content, list):
        if any(isinstance(b, dict) and b.get("text") == note for b in content):
            return result
        return result.model_copy(
            update={"content": [*content, {"type": "text", "text": note}]}
        )
    return result


def _command_with_note(result: Any, tool_call_id: str | None, note: str) -> Any:
    """``result`` with ``note`` on the call's own message, for a
    middleware inside this one (the skill loader) that returns the failed
    result inside a ``Command``."""
    if not isinstance(result, Command) or not isinstance(result.update, dict):
        return result
    messages = result.update.get("messages")
    if not isinstance(messages, list):
        return result
    noted = [
        _with_note(m, note)
        if isinstance(m, ToolMessage) and m.tool_call_id == tool_call_id
        else m
        for m in messages
    ]
    return replace(result, update={**result.update, "messages": noted})


class ComputerUnreachableError(RuntimeError):
    """The turn's computer did not answer a tool call, and the turn ends for it.

    Raised from the connect failure, which the run's failure classifiers find
    on the cause chain for its code. The message is the sentence its owner can
    act on, the one a turn that failed at its start shows.
    ``unreachable_computer_id`` names the computer that did not answer, when
    the caller knows it (``ssh_errors.unreachable_computer_id``), and
    ``resumes_with_computer`` a turn to be resumed once the computer is back,
    rather than failed.
    """

    def __init__(
        self,
        failure: BaseException,
        *,
        computer_id: str | None = None,
        pauses: bool = False,
    ) -> None:
        connect = connect_failure(failure)
        super().__init__(connect.for_owner if connect is not None else str(failure))
        self.unreachable_computer_id = computer_id
        self.resumes_with_computer = pauses


class ComputerUnreachableStopMiddleware(AgentMiddleware):
    """After a tool call whose calls on ``sandbox`` ended with its machine not
    answering, wait for it (``watch``) and note that it is back, or raise
    :class:`ComputerUnreachableError`, or add the offline note to the result.

    Must sit outside ``ToolErrorHandlingMiddleware``, which would turn the
    raise back into a tool result. In a subagent a pause stops its whole turn
    from the server's side, so the turn's stop keeps the subagent's work for
    the resume; any other stop ends the subagent's run, whose failure its
    parent reads.
    """

    def __init__(
        self,
        sandbox: Any,
        *,
        computer_id: str | None = None,
        stop: bool = True,
        watch: ComputerWatch | None = None,
    ) -> None:
        super().__init__()
        self._sandbox = sandbox
        self._computer_id = computer_id
        self._stop = stop
        self._watch = watch
        self._in_vain = 0
        # The returns so far, which tell the calls of one drop, whenever each
        # of them fails, from a call made since.
        self._returns = 0

    def wrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], ToolMessage | Command],
    ) -> ToolMessage | Command:
        # Sandbox calls are async; a sync tool never reaches the machine.
        return handler(request)

    async def awrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    ) -> ToolMessage | Command:
        returns = self._returns
        with watch_unreachable(self._sandbox) as watched:
            result = await handler(request)
        if watched.failure is None:
            if watched.served:
                self._in_vain = 0
            return result
        if await self._back(watched.failure, returns):
            return self._noted(result, request, BACK_NOTE)
        if self._watch is not None and self._watch.pauses(watched.failure):
            if current_background_tool_call_id.get() is None:
                raise ComputerUnreachableError(
                    watched.failure, computer_id=self._computer_id, pauses=True
                ) from watched.failure
            if await self._watch.pause(watched.failure):
                # The turn's stop cancels this call; bounded, for one that
                # ended by itself meanwhile and stops nothing.
                await asyncio.sleep(_STOPPED_WITHIN_S)
        if self._watch is not None:
            _tell(_OVER, self._computer_id)
        if unreachable_code(watched.failure) is None:
            return result
        if self._stop:
            raise ComputerUnreachableError(
                watched.failure, computer_id=self._computer_id
            ) from watched.failure
        return self._noted(result, request, OFFLINE_NOTE)

    async def _back(self, failure: BaseException, returns: int) -> bool:
        """Whether the machine came back while the turn tried it, for a call
        made after ``returns`` of its returns. The wait is told over only
        where the turn goes on: a turn that pauses waits still, and its end
        says so."""
        if self._watch is None or (
            returns == self._returns and self._in_vain >= _BACK_IN_VAIN
        ):
            return False
        _tell(_WAITING, self._computer_id)
        back = await self._watch.back(failure, self._reach)
        if back:
            _tell(_OVER, self._computer_id)
            if returns == self._returns:
                self._returns += 1
                self._in_vain += 1
        return back

    async def _reach(self) -> None:
        await self._sandbox.runtime.exec("true", timeout=_ANSWER_WITHIN_S)

    @staticmethod
    def _noted(
        result: ToolMessage | Command, request: ToolCallRequest, note: str
    ) -> ToolMessage | Command:
        if isinstance(result, ToolMessage):
            return _with_note(result, note)
        return _command_with_note(result, request.tool_call.get("id"), note)


def _tell(signal: str, computer_id: str | None) -> None:
    """Say on the turn's stream that it waits for its computer, or no longer."""
    try:
        get_stream_writer()(
            {"type": COMPUTER_WAIT_EVENT_TYPE, "signal": signal, "computer_id": computer_id}
        )
    except Exception:  # noqa: BLE001 - outside a graph there is no stream to tell
        pass
