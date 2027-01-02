"""The host's side of an MCP App: a connector's own page, shown in the chat.

A tool may name a page (``ui://…``) its result is drawn in. The chat frames the
page with no origin of its own, so everything it needs of its server comes
here: the page itself, and each tool it calls. Both go out through the relay on
the user's own grant, under the rules an agent's call to that server is held to.
"""

from __future__ import annotations

import asyncio
import base64
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from src.config.env import EGRESS_RELAY_SECRET
from src.server.database.egress_grants import active_relay_grants_for_computer, fetch_grant_for_relay
from src.server.services import connector_families
from src.server.services.egress.direct_tools import relay_mcp_client
from src.server.services.egress.relay_jwt import CALLER_HOST, PageBudget, mint_relay_jwt
from src.server.services.egress.standing import Standing, connection_standing
from src.server.services.mcp_app_meta import APP_MIME, app_visible, connector_key

#: A page is one self-contained document, its scripts inlined.
MAX_PAGE_BYTES = 10 * 1_048_576
CALL_TIMEOUT_S = 60.0


class AppRefused(Exception):
    """Why the page or its call was not served, in words for the person."""


async def _standing(
    user_id: str, workspace: dict[str, Any], server: str, tool: str, connector: str
) -> Standing:
    """The user's connection, while it lets ``tool`` run and is still the one
    the shown call went to."""
    standing = await connection_standing(
        user_id, server, tool, workspace_id=str(workspace["workspace_id"])
    )
    if isinstance(standing, str):
        raise AppRefused(standing)
    if connector_key(standing.url) != connector:
        raise AppRefused(f"{server} is another connector now")
    return standing


@asynccontextmanager
async def host_session(
    user_id: str,
    workspace: dict[str, Any],
    server: str,
    connector: str,
    *,
    lane: str | None = None,
    page: PageBudget | None = None,
    timeout_s: float = CALL_TIMEOUT_S,
    refusals: list[str] | None = None,
) -> AsyncIterator[Any]:
    """One relay session on the user's own grant, bounded as a whole. ``lane``
    is whose budget it spends there (``relay_jwt``), ``page`` the page a paid
    call is charged for, ``refusals`` what the
    relay refused it with (``relay_http_client``).

    The grant has to dial ``connector`` too: an organization's connector takes
    a name over from the user's own, whose row stays as it was.
    """
    computer_id = workspace.get("computer_id")
    grants = (
        await active_relay_grants_for_computer(str(computer_id), user_id=user_id)
        if computer_id and EGRESS_RELAY_SECRET
        else {}
    )
    if (grant_id := grants.get(server)) is None:
        raise AppRefused(f"{server} is not connected in this workspace")
    grant = await fetch_grant_for_relay(grant_id)
    if grant is None or connector_key(grant["destination_url"]) != connector:
        raise AppRefused(f"{server} is another connector now")
    minted = mint_relay_jwt(
        EGRESS_RELAY_SECRET,
        user_id=user_id,
        workspace_id=str(workspace["workspace_id"]),
        sandbox_id=None,
        computer_id=str(computer_id),
        caller=CALLER_HOST,
        lane=lane,
        page=page,
    )
    async with asyncio.timeout(timeout_s):
        async with relay_mcp_client(
            grant_id, token=minted.token, check_results=False, refusals=refusals
        ) as client:
            yield client


async def read_page(
    user_id: str, workspace: dict[str, Any], server: str, tool: str, connector: str, uri: str
) -> dict[str, Any]:
    """The page ``tool``'s result is drawn in, what it asks of the frame, and
    the tools it may call.

    The chat holds the page to that list, once per load rather than by asking
    the server again on every call: a page reaches this server only through
    the chat, and nothing on the list is more than its own server can do.
    """
    await _standing(user_id, workspace, server, tool, connector)
    async with host_session(user_id, workspace, server, connector) as client:
        contents, tools = await asyncio.gather(client.read_resource(uri), client.list_tools())
    page = next((c for c in contents if c.mime_type == APP_MIME), None)
    if page is None:
        raise AppRefused(f"{server} has no page at {uri}")
    text = getattr(page, "text", None)
    html = text if text is not None else base64.b64decode(page.blob).decode()
    if len(html.encode()) > MAX_PAGE_BYTES:
        raise AppRefused(f"{server}'s page is too large to show")
    ui = (page.meta or {}).get("ui")
    ui = ui if isinstance(ui, dict) else {}
    return {
        "html": html,
        "csp": ui.get("csp") or {},
        "permissions": ui.get("permissions") or {},
        # Unsaid is for the host to choose, and a card in the chat has one.
        "border": ui.get("prefersBorder") is not False,
        "tools": [t.name for t in tools if app_visible(t.meta)],
    }


async def call_tool(
    user_id: str,
    workspace: dict[str, Any],
    server: str,
    tool: str,
    connector: str,
    arguments: dict[str, Any],
) -> dict[str, Any]:
    """One call the page made, answered with the server's own result.

    It can do nothing here the server could not do by itself, so nothing is
    asked of the user, save for a governed tool (a brokerage's order): those
    run only from a turn, where the approval lives.
    """
    standing = await _standing(user_id, workspace, server, tool, connector)
    if connector_families.governed_action(standing.vendor, tool) is not None:
        raise AppRefused(f"{tool} runs only from the chat, where you can approve it")
    async with host_session(user_id, workspace, server, connector) as client:
        result = await client.call_tool_mcp(tool, arguments)
    return result.model_dump(mode="json", by_alias=True, exclude_none=True)


async def read_resource(
    user_id: str, workspace: dict[str, Any], server: str, tool: str, connector: str, uri: str
) -> dict[str, Any]:
    """One resource of its own server the page asked for, as the server gives it."""
    await _standing(user_id, workspace, server, tool, connector)
    async with host_session(user_id, workspace, server, connector) as client:
        result = await client.read_resource_mcp(uri)
    return result.model_dump(mode="json", by_alias=True, exclude_none=True)
