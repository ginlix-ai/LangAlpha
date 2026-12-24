"""``la message agents``: where ``message_agent`` reaches, for the turn whose
command asks (``services.agent_targets``).

The turn is the one the command filed (``CliCall``): its main agent's, since
a subagent sends nothing. A person's command, or one run outside any turn,
is answered for no conversation. A shared workspace's computer never gets
here: its credential is refused before any route but Drive's.
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, HTTPException, Query, Request

from src.server.app.app_cli import refuse_unless_main
from src.server.dependencies.principal import ReadPrincipal, filed_call
from src.server.services import agent_targets
from src.server.utils.pg_sanitize import normalize_uuid

router = APIRouter(prefix="/api/v1/message-agents", tags=["Messaging"])


@router.get("")
async def list_agents(
    request: Request,
    principal: ReadPrincipal,
    workspace_id: Optional[str] = None,
    limit: int = Query(agent_targets.PAGE, ge=1, le=agent_targets.PAGE_MAX),
    offset: int = Query(0, ge=0),
) -> dict[str, str]:
    call = filed_call(request.scope)
    if call is not None and call.thread_id is not None:
        refuse_unless_main(call, "`la message agents`")
    workspace = None
    if workspace_id is not None and (workspace := normalize_uuid(workspace_id)) is None:
        raise HTTPException(status_code=422, detail="workspace_id is not a workspace id")
    thread_id = call.thread_id if call else None
    text = await agent_targets.listing(
        principal.user_id, thread_id, workspace_id=workspace, limit=limit, offset=offset
    )
    return {"text": text}
