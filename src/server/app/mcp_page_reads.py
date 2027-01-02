"""What the app asks of the server for a page the agent wrote that reads the
user's connectors (``services/mcp_page_reads``).

Endpoints (all require_workspace_owner):
- POST /api/v1/workspaces/{id}/mcp/page-reads/tools
- POST /api/v1/workspaces/{id}/mcp/page-reads/call
"""

from __future__ import annotations

import logging
from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from src.server.database.workspace import get_workspace
from src.server.services import mcp_page_reads
from src.server.utils.api import CurrentUserId, handle_api_exceptions, require_workspace_owner

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/workspaces", tags=["MCP page reads"])

#: The tools one page may say it reads.
MAX_TOOLS = 50

_STATUS = {"reauth": 409, "rate": 429, "refused": 403, "tool": 422, "failed": 502, "unavailable": 404}


class ToolName(BaseModel):
    server: str = Field(min_length=1, max_length=256)
    tool: str = Field(min_length=1, max_length=256)


class ToolsRequest(BaseModel):
    tools: list[ToolName] = Field(max_length=MAX_TOOLS)


class ToolVerdict(ToolName):
    access: mcp_page_reads.Access
    connector: str | None
    label: str
    reason: str | None
    code: str | None


class ToolsAnswer(BaseModel):
    tools: list[ToolVerdict]


class CallRequest(ToolName):
    #: The connector the user allowed the page to read.
    connector: str = Field(min_length=1, max_length=64)
    arguments: dict[str, Any] = Field(default_factory=dict)
    #: The user allowed this tool though nothing marks it as a read.
    allowed_by_name: bool = False


async def _owned(workspace_id: str, user_id: str) -> dict[str, Any]:
    workspace = await get_workspace(workspace_id)
    require_workspace_owner(workspace, user_id=user_id)
    return workspace


@router.post("/{workspace_id}/mcp/page-reads/tools")
@handle_api_exceptions("judge a page's tools", logger)
async def judge_page_tools(
    workspace_id: str, body: ToolsRequest, user_id: CurrentUserId
) -> ToolsAnswer:
    await _owned(workspace_id, user_id)
    verdicts = await mcp_page_reads.judge_tools(
        user_id, workspace_id, [(t.server, t.tool) for t in body.tools]
    )
    return ToolsAnswer(
        tools=[
            ToolVerdict(
                server=v.server, tool=v.tool, access=v.access, connector=v.connector,
                label=v.label, reason=v.reason, code=v.code,
            )
            for v in verdicts
        ]
    )


@router.post("/{workspace_id}/mcp/page-reads/call")
@handle_api_exceptions("read a tool for a page", logger)
async def call_page_tool(
    workspace_id: str, body: CallRequest, user_id: CurrentUserId
) -> dict[str, Any]:
    workspace = await _owned(workspace_id, user_id)
    try:
        return await mcp_page_reads.read_tool(
            user_id,
            workspace,
            server=body.server,
            tool=body.tool,
            connector=body.connector,
            arguments=body.arguments,
            allowed_by_name=body.allowed_by_name,
        )
    except mcp_page_reads.ReadFailed as e:
        raise HTTPException(
            status_code=_STATUS[e.code], detail={"code": e.code, "message": str(e)}
        ) from e
