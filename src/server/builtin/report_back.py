"""Report-backs: an analyst's hand-off and a subagent's result reaching the
thread that asked for them."""

from __future__ import annotations

from src.packs import Pack, ServerPart
from src.server.builtin._singleton import singleton


def _handoffs() -> None:
    from src.server.services.report_back.handoff import core

    core.register_outbox_executors()


def _subagents() -> None:
    from src.server.services.report_back import subagent

    subagent.register_outbox_executors()


PACK = Pack(
    name="server.report_back",
    server=ServerPart(
        outbox_executors=(_handoffs, _subagents),
        services=(
            # One PSUBSCRIBE per worker feeds every open /watch, instead of one pinned
            # Redis connection per viewer.
            singleton("ThreadWakeListener", "src.server.services.report_back.handoff.wake_listener"),
        ),
    ),
)
