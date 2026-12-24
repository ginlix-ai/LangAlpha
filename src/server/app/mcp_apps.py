"""What a connector's page (an MCP App) shown in the chat asks of the server.

Endpoints (all require_workspace_owner):
- POST /api/v1/workspaces/{id}/mcp/servers/{name}/app/page
- POST /api/v1/workspaces/{id}/mcp/servers/{name}/app/call
- POST /api/v1/workspaces/{id}/mcp/servers/{name}/app/resource
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable
from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from src.server.database.workspace import get_workspace
from src.server.services import mcp_apps
from src.server.utils.api import CurrentUserId, handle_api_exceptions, require_workspace_owner

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/workspaces", tags=["MCP Apps"])


class AppRequest(BaseModel):
    tool: str = Field(min_length=1, max_length=256)
    #: The server the shown call went to (``connector_key``).
    connector: str = Field(min_length=1, max_length=64)


class PageRequest(AppRequest):
    uri: str = Field(pattern=r"^ui://", max_length=2048)


class ResourceRequest(AppRequest):
    uri: str = Field(min_length=1, max_length=2048)


class AppCall(AppRequest):
    arguments: dict[str, Any] = Field(default_factory=dict)


async def _owned(workspace_id: str, user_id: str) -> dict[str, Any]:
    workspace = await get_workspace(workspace_id)
    require_workspace_owner(workspace, user_id=user_id)
    return workspace


async def _answer(name: str, work: Awaitable[dict[str, Any]]) -> dict[str, Any]:
    try:
        return await work
    except mcp_apps.AppRefused as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        logger.warning("[MCP_APP] %r did not answer: %s", name, e)
        raise HTTPException(status_code=502, detail=f"{name} did not answer") from e


@router.post("/{workspace_id}/mcp/servers/{name}/app/page")
@handle_api_exceptions("read MCP app page", logger)
async def read_app_page(
    workspace_id: str, name: str, body: PageRequest, user_id: CurrentUserId
) -> dict[str, Any]:
    workspace = await _owned(workspace_id, user_id)
    return await _answer(
        name, mcp_apps.read_page(user_id, workspace, name, body.tool, body.connector, body.uri)
    )


@router.post("/{workspace_id}/mcp/servers/{name}/app/call")
@handle_api_exceptions("call MCP app tool", logger)
async def call_app_tool(
    workspace_id: str, name: str, body: AppCall, user_id: CurrentUserId
) -> dict[str, Any]:
    workspace = await _owned(workspace_id, user_id)
    return await _answer(
        name, mcp_apps.call_tool(user_id, workspace, name, body.tool, body.connector, body.arguments)
    )


@router.post("/{workspace_id}/mcp/servers/{name}/app/resource")
@handle_api_exceptions("read MCP app resource", logger)
async def read_app_resource(
    workspace_id: str, name: str, body: ResourceRequest, user_id: CurrentUserId
) -> dict[str, Any]:
    workspace = await _owned(workspace_id, user_id)
    return await _answer(
        name, mcp_apps.read_resource(user_id, workspace, name, body.tool, body.connector, body.uri)
    )
