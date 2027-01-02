"""What a page the agent wrote reads from the user's connectors by itself.

A custom dashboard asks for a tool's data with no turn behind it: the app
framing it asks the user once, then calls here on each refresh. The call goes
out as a connector's own page's does (``mcp_apps``), on the user's grant and
through the relay, with two differences. The page is code nobody is watching,
so it may call only what reads; and it is counted apart from the agent at the
relay (``LANE_PAGE``), so a page left open never crowds out a turn's calls.

What reads is decided here, never by the page. At a curated connector (a
brokerage) it is our own reading of the tool, or the vendor's hint; nothing
else there may be called, since a tool nobody has classified can be a new way
to place an order. At any other server a tool with no hint is the user's to
allow by name, and the app says so in asking.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from src.server.database.mcp_oauth import SERVABLE, get_connection
from src.server.database.mcp_servers import get_catalog_server
from src.server.services import connector_families
from src.server.services.egress.errors import RelayError
from src.server.services.egress.grant_resync import sync_workspace_grants_now
from src.server.services.egress.grant_scope import user_snapshots
from src.server.services.egress.naming import fold_tool_name
from src.server.services.egress.relay_jwt import LANE_PAGE
from src.server.services.egress.standing import connection_standing
from src.server.services.mcp_app_meta import connector_key
from src.server.services.mcp_apps import AppRefused, host_session
from src.server.services.mcp_config import user_row_to_server_config
from src.server.services.mcp_discovery import ToolSnapshotIndex, tools_by_name
from src.utils.refusals import refused

logger = logging.getLogger(__name__)

#: ``read``: known to only read. ``ask``: nothing says so, the user may allow it.
Access = Literal["read", "ask", "refused"]
#: Why a read gave no data, in the words the page's code branches on.
FailureCode = Literal["reauth", "rate", "refused", "tool", "failed"]

#: The largest whole number a browser reads exactly. Past it an account or
#: order id would change on its way into the page.
_MAX_SAFE_INT = 2**53 - 1

_RELAY_CODES: dict[str, FailureCode] = {
    RelayError.NEEDS_REAUTH: "reauth",
    RelayError.LIMITED_RATE: "rate",
    RelayError.LIMITED_CONCURRENCY: "rate",
    RelayError.TOOL_BLOCKED: "refused",
    RelayError.POLICY_WITHHELD: "refused",
    RelayError.ACCOUNT_SUSPENDED: "refused",
}


class ReadFailed(Exception):
    """A read that gave no data: a code for the page, a sentence for a person."""

    def __init__(self, code: FailureCode, message: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class Verdict:
    """Whether a page may call one tool."""

    server: str
    #: As the page spells it.
    tool: str
    access: Access
    #: The connector the name stands for now, which the user's answer is kept
    #: with. None where nothing answers to the name.
    connector: str | None = None
    #: The connector's name for a person.
    label: str = ""
    #: Why it is refused.
    reason: str | None = None
    code: FailureCode | None = None
    #: The tool as its server names it, which is what a call says.
    name: str = ""


async def _judge(
    user_id: str, workspace_id: str, server: str, tool: str, snapshots: ToolSnapshotIndex
) -> Verdict:
    standing = await connection_standing(user_id, server, tool, workspace_id=workspace_id)
    if isinstance(standing, str):
        if await _signed_out(user_id, server):
            reason = _FAILURE_WORDS["reauth"].format(server=server)
            return Verdict(server, tool, "refused", label=server, reason=reason, code="reauth")
        return Verdict(server, tool, "refused", label=server, reason=standing, code="refused")
    connector = connector_key(standing.url)
    known = connector_families.preset_for_url(standing.url)
    label = known.label if known is not None else server

    def no(reason: str) -> Verdict:
        return Verdict(server, tool, "refused", connector, label, reason, "refused")

    name, hinted = tool, False
    snapshot = snapshots.ok(user_row_to_server_config(dict(standing.row)))
    if snapshot is not None:
        listed = tools_by_name(snapshot).get(fold_tool_name(tool))
        if listed is None:
            return no(f"{server} has no tool named {tool}")
        name, hinted = listed["name"], listed.get("read_only_hint") is True
    if name != tool:
        # The page used the spelling its code has; consent is kept by the server's.
        standing = await connection_standing(user_id, server, name, workspace_id=workspace_id)
        if isinstance(standing, str):
            return no(standing)
    policy = connector_families.curated(standing.vendor)
    if policy.governed_action(name) is not None:
        return no(f"{tool} runs only from the chat, where you can approve it")
    if hinted or policy.reads(name):
        return Verdict(server, tool, "read", connector, label, name=name)
    if policy.curates():
        return no(f"{tool} is not known to only read, so a page may not call it")
    return Verdict(server, tool, "ask", connector, label, name=name)


async def _signed_out(user_id: str, server: str) -> bool:
    """Whether signing in would give ``server`` back: its sign-in lapsed or was
    undone, or it is a brokerage, which only a sign-in reaches, and has none."""
    connection = await get_connection(user_id, server)
    if connection is not None:
        return connection.status not in SERVABLE
    row = await get_catalog_server(user_id, server)
    vendor = connector_families.member_for_url(row.get("url")) if row else None
    return connector_families.curated(vendor).curates()


async def judge_tools(
    user_id: str, workspace_id: str, asked: Sequence[tuple[str, str]]
) -> list[Verdict]:
    """A verdict on each tool a page says it reads, in the order asked."""
    snapshots = await user_snapshots(user_id)
    return list(
        await asyncio.gather(
            *(_judge(user_id, workspace_id, server, tool, snapshots) for server, tool in asked)
        )
    )


async def read_tool(
    user_id: str,
    workspace: dict[str, Any],
    *,
    server: str,
    tool: str,
    connector: str,
    arguments: dict[str, Any],
    allowed_by_name: bool,
) -> dict[str, Any]:
    """One read, as the plain data the page draws and when it was read.

    ``connector`` is the one the user's answer was given for: a name given to
    another server since reaches nothing. ``allowed_by_name`` says the user
    allowed this tool knowing nothing marks it as a read.
    """
    workspace_id = str(workspace["workspace_id"])
    (verdict,) = await judge_tools(user_id, workspace_id, [(server, tool)])
    if verdict.access == "refused" or (verdict.access == "ask" and not allowed_by_name):
        reason = verdict.reason or f"{tool} was not allowed by name"
        refused(
            logger, "page_read.tool_refused",
            "a page's call to %r on %r was refused: %s", tool, server, reason,
            key=(user_id, server, tool),
        )
        raise ReadFailed(verdict.code or "refused", reason)
    if verdict.connector != connector:
        raise ReadFailed("refused", f"{server} is another connector now")
    return await _call(user_id, workspace, server, verdict.name, connector, arguments)


async def _call(
    user_id: str,
    workspace: dict[str, Any],
    server: str,
    tool: str,
    connector: str,
    arguments: dict[str, Any],
) -> dict[str, Any]:
    relay_codes: list[str] = []

    async def once() -> Any:
        async with host_session(
            user_id, workspace, server, connector, lane=LANE_PAGE, refusals=relay_codes
        ) as client:
            return await client.call_tool_mcp(tool, arguments)

    try:
        try:
            result = await once()
        except AppRefused:
            # A connector added since the last turn here has no grant yet: a
            # turn's start is what makes them, and a page needs no turn.
            await sync_workspace_grants_now(str(workspace["workspace_id"]), user_id)
            result = await once()
    except AppRefused as e:
        raise ReadFailed("refused", str(e)) from e
    except Exception as e:
        code = next((_RELAY_CODES[c] for c in relay_codes if c in _RELAY_CODES), "failed")
        logger.warning(
            "[PAGE_READ] %r/%r did not answer (%s): %s", server, tool, relay_codes or code, e
        )
        raise ReadFailed(code, _FAILURE_WORDS[code].format(server=server)) from e
    data = _data(result.model_dump(mode="json", by_alias=True, exclude_none=True))
    return {"data": data, "as_of": datetime.now(UTC).isoformat()}


_FAILURE_WORDS: dict[FailureCode, str] = {
    "reauth": "{server} needs to be reconnected before it can be used",
    "rate": "{server} is being asked too often; slow down",
    "refused": "{server} refused this call",
    "tool": "{server} answered with an error",
    "failed": "{server} did not answer",
}


def _data(result: dict[str, Any]) -> Any:
    """A tool's answer as the code the agent writes on the computer gets it
    (``_unwrap_mcp_content`` in ``mcp_client_runtime.py``): the structured
    content, else the one text block, parsed when it is JSON. An error, by the
    flag or by our own servers' ``error`` field, is raised."""
    structured = result.get("structuredContent")
    content = result.get("content") or []
    if isinstance(structured, dict):
        value: Any = structured["result"] if set(structured) == {"result"} else structured
    elif len(content) == 1 and content[0].get("type") == "text":
        value = _parsed(content[0].get("text") or "")
    else:
        value = content
    if result.get("isError") or (isinstance(value, dict) and value.get("error")):
        raise ReadFailed("tool", _error_text(value, content))
    return _browser_safe(value)


def _parsed(text: str) -> Any:
    if not text.lstrip().startswith(("{", "[")):
        return text
    try:
        return json.loads(text)
    except ValueError:
        return text


def _error_text(value: Any, content: list[dict[str, Any]]) -> str:
    said = value.get("error") if isinstance(value, dict) else None
    if not isinstance(said, str):
        said = " ".join(b.get("text") or "" for b in content if b.get("type") == "text")
    return said.strip()[:500] or "The tool answered with an error"


def _browser_safe(value: Any) -> Any:
    """``value`` with every whole number a browser would round as a string."""
    if isinstance(value, dict):
        return {k: _browser_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_browser_safe(v) for v in value]
    if isinstance(value, int) and abs(value) > _MAX_SAFE_INT:
        return str(value)
    return value
