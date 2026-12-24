"""Workflows: reusable JavaScript the agent runs, where orchestration is on."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.config.settings import get_workflow_orchestration_config
    from src.server.app.workflows import router as workflows_router

    if not get_workflow_orchestration_config().enabled:
        return HttpPart()
    return HttpPart(
        routers=(
            workflows_router,  # /api/v1/workflows/* - Reusable JavaScript workflows
        ),
    )


PACK = Pack(name="server.workflows", server=ServerPart(http=_http))
