"""What the app asks of the server for a page the agent wrote that reads the
user's connectors (``services/mcp_page_reads``).

Endpoints (all require_workspace_owner):
- POST /api/v1/workspaces/{id}/mcp/page-reads/tools
- POST /api/v1/workspaces/{id}/mcp/page-reads/call
- GET  /api/v1/workspaces/{id}/mcp/page-reads/spend?page=
"""

from __future__ import annotations

import logging
from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from src.server.database.workspace import get_workspace
from src.server.dependencies.principal import ReadUserId
from src.server.services import mcp_page_reads, page_paid
from src.server.utils.api import CurrentUserId, handle_api_exceptions, require_workspace_owner

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/workspaces", tags=["MCP page reads"])

#: The tools one page may say it reads.
MAX_TOOLS = 50

_STATUS = {"reauth": 409, "rate": 429, "refused": 403, "tool": 422, "failed": 502, "unavailable": 404, "scope": 403, "limit": 402}


class ToolName(BaseModel):
    server: str = Field(min_length=1, max_length=256)
    tool: str = Field(min_length=1, max_length=256)


class ToolAsked(ToolName):
    #: The call the page would make, to say what it costs.
    arguments: dict[str, Any] | None = None


class ToolsRequest(BaseModel):
    tools: list[ToolAsked] = Field(max_length=MAX_TOOLS)


class ToolVerdict(ToolName):
    #: The tool as its server names it, which the user's answer is kept by and
    #: a call says: the page's own spelling can come to mean another tool.
    name: str
    access: mcp_page_reads.Access
    connector: str | None
    label: str
    reason: str | None
    code: str | None
    #: The most one call with the arguments asked about should cost, in
    #: credits; null for a free tool, and where only the vendor says.
    credits: float | None = None


class ToolsAnswer(BaseModel):
    tools: list[ToolVerdict]


class CallRequest(ToolName):
    #: The connector the user allowed the page to read.
    connector: str = Field(min_length=1, max_length=64)
    arguments: dict[str, Any] = Field(default_factory=dict)
    #: The user allowed this tool though nothing marks it as a read.
    allowed_by_name: bool = False
    #: What the page's grants are kept under, and how often it asks again.
    page: str | None = Field(default=None, max_length=256)
    every_s: float | None = Field(default=None, gt=0)


async def _owned(workspace_id: str, user_id: str) -> dict[str, Any]:
    workspace = await get_workspace(workspace_id)
    require_workspace_owner(workspace, user_id=user_id)
    return workspace


@router.post("/{workspace_id}/mcp/page-reads/tools")
@handle_api_exceptions("judge a page's tools", logger)
async def judge_page_tools(
    workspace_id: str, body: ToolsRequest, user_id: ReadUserId
) -> ToolsAnswer:
    await _owned(workspace_id, user_id)
    verdicts = await mcp_page_reads.judge_tools(
        user_id, workspace_id, [(t.server, t.tool) for t in body.tools]
    )
    return ToolsAnswer(
        tools=[
            await _said(user_id, v, asked.arguments)
            for v, asked in zip(verdicts, body.tools, strict=True)
        ]
    )


async def _said(
    user_id: str, v: mcp_page_reads.Verdict, arguments: dict[str, Any] | None
) -> ToolVerdict:
    """A verdict, and with the call's arguments what it costs, or that this
    call is one a page may not make."""
    said = ToolVerdict(
        server=v.server, tool=v.tool, name=v.name or v.tool, access=v.access, connector=v.connector,
        label=v.label, reason=v.reason, code=v.code,
    )
    if v.meter is not None and arguments is not None:
        try:
            said.credits = await page_paid.quote(user_id, v.meter, v.name, arguments)
        except mcp_page_reads.ReadFailed as e:
            said.access, said.reason, said.code = "refused", str(e), e.code
    return said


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
            page=body.page,
            every_s=body.every_s,
        )
    except mcp_page_reads.ReadFailed as e:
        raise HTTPException(
            status_code=_STATUS[e.code], detail={"code": e.code, "message": str(e)}
        ) from e


class Spend(BaseModel):
    #: Credits the page's paid reads cost over the last 24 hours.
    credits: float


@router.get("/{workspace_id}/mcp/page-reads/spend")
@handle_api_exceptions("read a page's spend", logger)
async def page_spend(workspace_id: str, page: str, user_id: CurrentUserId) -> Spend:
    await _owned(workspace_id, user_id)
    return Spend(credits=await page_paid.spent(user_id, page))
