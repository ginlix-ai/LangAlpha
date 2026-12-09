"""Automations: their triggers, the runs they start, and how a run
settles."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.automations import router as automations_router

    return HttpPart(
        routers=(
            automations_router,  # /api/v1/automations/* - Scheduled automation triggers
        ),
    )


def _handoffs() -> None:
    from src.server.services import automation_executor

    automation_executor.register_outbox_executors()


def _settlements() -> None:
    from src.server.services import automation_settlement

    automation_settlement.register_outbox_executors()


async def _stop_scheduler() -> None:
    from src.server.services.automation_scheduler import AutomationScheduler

    await AutomationScheduler.get_instance().shutdown()


PACK = Pack(
    name="server.automations",
    server=ServerPart(
        http=_http,
        outbox_executors=(_handoffs, _settlements),
        # The scheduler fires time-based automations.
        turn_starters=(("AutomationScheduler", _stop_scheduler),),
    ),
)
