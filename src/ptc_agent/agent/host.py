"""What the application an agent runs in keeps for it.

A few things the agent reads or writes live only in the application around
it, such as the ledger a handed-off command is recorded in. Each is a service
on one ``Host``, installed once where the process starts, beside the agent's
parts, and the same on every worker. ``Host()`` is an agent with no
application behind it: every service is absent, and each reader says what it
does without one.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, fields
from datetime import datetime
from typing import Any, Protocol, get_args, get_type_hints, runtime_checkable


@runtime_checkable
class CommandLedger(Protocol):
    """The thread's record of the commands its calls handed off, which the
    application follows to their end and reports back from."""

    async def record_handoff(
        self,
        *,
        command_id: str,
        thread_id: str,
        user_id: str,
        workspace_id: str,
        computer_id: str,
        run_id: str | None,
        tool_call_id: str | None,
        tool: str,
        description: str,
        command_preview: str,
        log_path: str,
        job_ref: dict[str, Any],
        started_at: datetime,
        mcp_trace: list[dict[str, Any]] | None = None,
    ) -> Any:
        """Write a handed-off command's row; raises when it cannot."""

    async def command(
        self, thread_id: str, command_id: str, *, with_trace: bool = False
    ) -> Mapping[str, Any] | None:
        """The command's row, None when this thread has none by that id;
        ``with_trace`` adds the MCP calls it made (``mcp_trace``)."""

    async def spared_by_idle_sweep(self, computer_id: str) -> bool | None:
        """Whether the idle sweep never stops the computer, so nothing stops
        a command there an hour after its turn; None when there is no such
        computer."""


@dataclass(frozen=True)
class Host:
    """The services the application lends every agent this process builds;
    None where it lends none."""

    commands: CommandLedger | None = None


_host = Host()


def install_host(new: Host) -> None:
    """Set the host of every agent this process builds, replacing any set
    before. Called where the process starts, with the parts; a host whose
    service lacks a method its protocol names is refused, and the one before
    it stays installed."""
    global _host
    if not isinstance(new, Host):
        raise TypeError(f"expected a Host, got {type(new).__name__}")
    hints = get_type_hints(Host)
    for service in fields(Host):
        value = getattr(new, service.name)
        if value is None:
            continue
        (protocol,) = (t for t in get_args(hints[service.name]) if t is not type(None))
        if not isinstance(value, protocol):
            raise TypeError(
                f"Host.{service.name} is a {type(value).__name__}, which is no "
                f"{protocol.__name__}"
            )
    _host = new


def host() -> Host:
    return _host
