"""End a turn nobody is watching once its computer stops answering.

A tool hands a failed call back to the model as text, so an interactive turn
lets the agent decide what to do about a machine that went to sleep. On a turn
nobody is watching (an automation's run, a wake, a report-back, a hand-off),
nobody can wake the machine, and every further call fails the same way while
each model call in between is paid for. So such a turn ends on the first tool
call that found its machine not answering, finalizing as a failed run whose
``error_kind`` is ``computer_unreachable``, as a turn that could not reach the
machine at its start does.

On every turn, watched or not, the failed result also carries a note saying the
computer is offline and that retrying will not bring it back, since the error
text alone has led an agent to probe an offline machine hundreds of times.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import replace
from typing import Any

from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ToolCallRequest
from langchain_core.messages import ToolMessage
from langgraph.types import Command

from harness.core.sandbox.providers.ssh_errors import connect_failure
from harness.core.sandbox.unreachable import watch_unreachable


OFFLINE_NOTE = (
    "The computer is offline. Calls that need it (Bash, ExecuteCode, the file tools) "
    "will fail until its owner brings it back; retrying, probing or sleeping will not "
    "bring it back sooner. Don't call them again: finish what you can without it, "
    "then stop and tell the user their computer is offline."
)


def _with_offline_note(result: ToolMessage) -> ToolMessage:
    """``result`` with the offline note after its text, once."""
    content = result.content
    if isinstance(content, str):
        if OFFLINE_NOTE in content:
            return result
        return result.model_copy(update={"content": f"{content}\n\n{OFFLINE_NOTE}"})
    if isinstance(content, list):
        if any(isinstance(b, dict) and b.get("text") == OFFLINE_NOTE for b in content):
            return result
        return result.model_copy(
            update={"content": [*content, {"type": "text", "text": OFFLINE_NOTE}]}
        )
    return result


def _command_with_offline_note(result: Any, tool_call_id: str | None) -> Any:
    """``result`` with the offline note on the call's own message, for a
    middleware inside this one (the skill loader) that returns the failed
    result inside a ``Command``."""
    if not isinstance(result, Command) or not isinstance(result.update, dict):
        return result
    messages = result.update.get("messages")
    if not isinstance(messages, list):
        return result
    noted = [
        _with_offline_note(m)
        if isinstance(m, ToolMessage) and m.tool_call_id == tool_call_id
        else m
        for m in messages
    ]
    return replace(result, update={**result.update, "messages": noted})


class ComputerUnreachableError(RuntimeError):
    """The turn's computer did not answer a tool call on a turn nobody watches.

    Raised from the connect failure, which the run's failure classifiers find
    on the cause chain for its code. The message is the sentence its owner can
    act on, the one a turn that failed at its start shows.
    ``unreachable_computer_id`` names the computer that did not answer, when
    the caller knows it (``unreachable.unreachable_computer_id``).
    """

    def __init__(self, failure: BaseException, *, computer_id: str | None = None) -> None:
        connect = connect_failure(failure)
        super().__init__(connect.for_owner if connect is not None else str(failure))
        self.unreachable_computer_id = computer_id


class ComputerUnreachableStopMiddleware(AgentMiddleware):
    """After a tool call whose calls on ``sandbox`` ended with its machine not
    answering, raise :class:`ComputerUnreachableError` (``stop``, a turn nobody
    watches) or add the offline note to the result (every other turn).

    Must sit outside ``ToolErrorHandlingMiddleware``, which would turn the
    raise back into a tool result. In a subagent it ends the subagent's run,
    whose failure its parent reads; the parent's own next call on the machine
    then ends the turn.
    """

    def __init__(
        self, sandbox: Any, *, computer_id: str | None = None, stop: bool = True
    ) -> None:
        super().__init__()
        self._sandbox = sandbox
        self._computer_id = computer_id
        self._stop = stop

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
        with watch_unreachable(self._sandbox) as watch:
            result = await handler(request)
        if watch.failure is None:
            return result
        if self._stop:
            raise ComputerUnreachableError(
                watch.failure, computer_id=self._computer_id
            ) from watch.failure
        if isinstance(result, ToolMessage):
            return _with_offline_note(result)
        return _command_with_offline_note(result, request.tool_call.get("id"))
