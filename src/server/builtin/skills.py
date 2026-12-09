"""Skills and subagents: what the agent can be given to do, the user's and
a workspace's."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.skills import router as skills_router
    from src.server.app.skills import workspace_router as workspace_skills_router
    from src.server.app.subagents import router as subagents_router

    return HttpPart(
        routers=(
            skills_router,  # /api/v1/skills - Available agent skills
            subagents_router,  # /api/v1/subagents - The user's subagents (Plugins pane)
            workspace_skills_router,  # /api/v1/workspaces/{id}/skills - Workspace-scoped skills
        ),
    )


PACK = Pack(name="server.skills", server=ServerPart(http=_http))
