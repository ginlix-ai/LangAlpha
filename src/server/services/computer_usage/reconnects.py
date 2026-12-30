"""What a reconnect tells the usage ledger and the start and stop events.

A reconnect starts a sandbox its provider stopped, often while the computer
still reads running, so no status write says the sandbox was down. Every
reconnect passes here, whichever path asked for it.
"""

from __future__ import annotations

from harness.core.sandbox.start_report import RuntimeStartReport, set_runtime_listener

from src.server.services.computer_usage.events import note_runtime_start
from src.server.services.computer_usage.transitions import (
    note_sandbox_down,
    note_sandbox_up,
)


class _Reconnects:
    async def found_down(
        self, sandbox_id: str, provider_kind: str, asked_at: float
    ) -> None:
        await note_sandbox_down(provider_kind, sandbox_id, asked_at)

    async def came_up(self, report: RuntimeStartReport) -> None:
        if report.started:
            note_runtime_start(report)
        # Another caller's start too: it may have died before it said so.
        await note_sandbox_up(report.provider_kind, report.sandbox_id)


def install_reconnect_listener() -> None:
    set_runtime_listener(_Reconnects())
