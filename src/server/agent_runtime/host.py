"""The server as the host of the agents it builds.

Each service reads the server's tables when called, never when this module
loads, so loading the host imports nothing it lends.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from ptc_agent.agent.host import Host


class _CommandLedger:
    """The ``command_runs`` ledger, which the command watcher follows."""

    async def record_handoff(self, **row: Any) -> Any:
        from src.server.database.runs.command_runs import record_handoff

        return await record_handoff(**row)

    async def command(
        self, thread_id: str, command_id: str, *, with_trace: bool = False
    ) -> Mapping[str, Any] | None:
        from src.server.database.runs.command_runs import get_thread_command

        return await get_thread_command(thread_id, command_id, with_trace=with_trace)

    async def spared_by_idle_sweep(self, computer_id: str) -> bool | None:
        from src.server.database.computer import get_computer
        from src.server.services.idle_policy import spared_by_idle_sweep

        computer = await get_computer(computer_id)
        if computer is None:
            return None
        try:
            return spared_by_idle_sweep(computer)
        except ValueError:
            # No provider knows its kind, so the sweep never stops it.
            return True


HOST = Host(commands=_CommandLedger())
