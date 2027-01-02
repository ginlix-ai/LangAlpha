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
to place an order. A tool that costs the user credits is read only within the
daily limit they gave the page (``page_paid``). At any other server a tool with
no hint is the user's to allow by name, and the app says so in asking.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal

from harness.config.core import MCPServerConfig
from src.server.database.mcp_oauth import SERVABLE, get_connection
from src.server.database.mcp_servers import get_catalog_server
from src.server.services import connector_families, page_builtins, page_paid
from src.server.services.egress.errors import RelayError
from src.server.services.egress.grant_resync import sync_workspace_grants_now
from src.server.services.egress.grant_scope import relayable, user_snapshots
from src.server.services.egress.limits import RelayLimited
from src.server.services.egress.naming import fold_tool_name
from src.server.services.egress.relay_jwt import LANE_PAGE, PageBudget
from src.server.services.egress.standing import connection_standing
from src.server.services.mcp_app_meta import connector_key
from src.server.services.mcp_apps import CALL_TIMEOUT_S, AppRefused, host_session
from src.server.services.mcp_config import (
    Origin,
    ResolvedServer,
    builtin_names,
    user_row_to_server_config,
)
from src.server.services.mcp_discovery import ToolSnapshotIndex, tools_by_name
from src.server.services.page_read_errors import FailureCode, ReadFailed
from src.utils.cache.redis_cache import get_cache_client
from src.utils.refusals import refused

if TYPE_CHECKING:
    from src.server.services.egress.metering import Meter

logger = logging.getLogger(__name__)

#: ``open``: the deployment's own data, which needs no leave. ``read``: known to
#: only read. ``ask``: nothing says so, the user may allow it. ``paid``: costs
#: the user credits, which they allow with a daily limit.
Access = Literal["open", "read", "ask", "paid", "refused"]

#: The largest answer a page is given, serialized.
MAX_ANSWER_BYTES = 2 * 1_048_576

#: The largest whole number a browser reads exactly. Past it an account or
#: order id would change on its way into the page.
_MAX_SAFE_INT = 2**53 - 1

#: How often one page's refused calls may have a server's grants made again.
_RESYNC_EVERY_MS = 60_000

#: How many tools of one request are judged at once: each reads the user's
#: connections, and a page may name fifty.
_JUDGED_AT_ONCE = 8

_RELAY_CODES: dict[str, FailureCode] = {
    RelayError.NEEDS_REAUTH: "reauth",
    RelayError.LIMITED_RATE: "rate",
    RelayError.LIMITED_CONCURRENCY: "rate",
    RelayError.TOOL_BLOCKED: "refused",
    RelayError.POLICY_WITHHELD: "refused",
    RelayError.ACCOUNT_SUSPENDED: "refused",
    RelayError.BAD_REQUEST: "refused",
    RelayError.TERMS_REQUIRED: "refused",
    RelayError.CALL_REFUSED: "refused",
    RelayError.PAGE_LIMIT: "limit",
    RelayError.CREDITS_EXHAUSTED: "limit",
    RelayError.COST_EXCEEDS_BALANCE: "limit",
    RelayError.CHARGES_PENDING: "limit",
    RelayError.CREDIT_CHECK_UNAVAILABLE: "failed",
}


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
    #: The deployment's own server behind the name, when this process calls it.
    builtin: MCPServerConfig | None = None
    #: What prices a paid tool's calls.
    meter: Meter | None = field(default=None, compare=False)


def _judge_builtin(config: MCPServerConfig | None, server: str, tool: str) -> Verdict:
    """A verdict on a tool of a name the deployment holds; ``config`` is None
    when it is off for the workspace."""

    def no(reason: str, code: FailureCode = "refused") -> Verdict:
        return Verdict(server, tool, "refused", label=server, reason=reason, code=code)

    if config is None:
        return no(f"{server} is switched off in this workspace")
    meter = page_paid.meter_of(config)
    if meter is None and not page_builtins.callable_here(config):
        return no(f"{server} runs on the computer, so a page cannot read it", "unavailable")
    tools = page_builtins.listed_tools(server)
    if tools is None:
        return no(f"{server} is not ready yet", "failed")
    listed = tools_by_name(
        {"tools": [{"name": t.name, "read_only_hint": t.read_only_hint} for t in tools]}
    ).get(fold_tool_name(tool))
    if listed is None:
        return no(f"{server} has no tool named {tool}")
    if meter is not None:
        if listed["name"] not in meter.page_tools:
            return no(f"{tool} is not one a page may call")
        return Verdict(
            server, tool, "paid", connector_key(config.url), meter.label,
            name=listed["name"], meter=meter,
        )
    if not listed["read_only_hint"]:
        return no(f"{tool} is not known to only read, so a page may not call it")
    return Verdict(
        server, tool, "open", connector_key(config.url), server, name=listed["name"], builtin=config
    )


async def _judge(
    user_id: str,
    workspace_id: str,
    server: str,
    tool: str,
    snapshots: ToolSnapshotIndex,
    active: Mapping[str, ResolvedServer],
) -> Verdict:
    here = active.get(server)
    if server in builtin_names():
        config = here.config if here is not None and here.origin is Origin.BUILTIN else None
        return _judge_builtin(config, server, tool)
    standing = await connection_standing(user_id, server, tool, workspace_id=workspace_id)
    if isinstance(standing, str):
        if await _signed_out(user_id, server):
            reason = _FAILURE_WORDS["reauth"].format(server=server)
            return Verdict(server, tool, "refused", label=server, reason=reason, code="reauth")
        return Verdict(server, tool, "refused", label=server, reason=standing, code="refused")
    connector = connector_key(standing.url)
    known = connector_families.preset_for_url(standing.url)
    label = known.label if known is not None else server

    def no(reason: str, code: FailureCode = "refused") -> Verdict:
        return Verdict(server, tool, "refused", connector, label, reason, code)

    # Another workspace on the computer may hold a grant for a server that is
    # off in this one.
    if here is None or here.origin is not Origin.USER:
        return no(f"{server} is switched off in this workspace")
    if not relayable(here.config):
        return no(f"{server} is not served over HTTP, so a page cannot read it", "unavailable")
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
    active = await page_builtins.active_servers(user_id, workspace_id)
    places = asyncio.Semaphore(_JUDGED_AT_ONCE)

    async def judged(server: str, tool: str) -> Verdict:
        async with places:
            return await _judge(user_id, workspace_id, server, tool, snapshots, active)

    return list(await asyncio.gather(*(judged(server, tool) for server, tool in asked)))


async def read_tool(
    user_id: str,
    workspace: dict[str, Any],
    *,
    server: str,
    tool: str,
    connector: str,
    arguments: dict[str, Any],
    allowed_by_name: bool,
    page: str | None = None,
    every_s: float | None = None,
) -> dict[str, Any]:
    """One read, as the plain data the page draws and when it was read.

    ``connector`` is the one the user's answer was given for: a name given to
    another server since reaches nothing. ``tool`` is the server's own name for
    it, which a verdict gives: another spelling could have come to mean a tool
    the user was never asked about. ``allowed_by_name`` says the user
    allowed this tool knowing nothing marks it as a read. ``page`` is what its
    grants are kept under and ``every_s`` how often it asks again, both read
    for a paid tool alone.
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
    if verdict.name != tool:
        raise ReadFailed("refused", f"{server} has no tool named {tool}")
    if verdict.meter is not None:
        grant = f"mcp:{server}/{tool}@{connector}$"

        async def leave() -> PageBudget:
            budget = await page_paid.budget_for(user_id, page, grant)
            if budget is None:
                raise ReadFailed(
                    "scope", f"the user has not allowed this page to spend on {verdict.label}", sent=False
                )
            return budget

        await leave()
        bounded = page_paid.bounded(verdict.meter, tool, arguments)

        async def buy() -> dict[str, Any]:
            return _answer(
                server, tool,
                await _call(user_id, workspace, server, tool, connector, bounded, leave),
            )

        return await page_paid.buy_once(
            user_id, connector, tool, bounded, age_s=page_paid.max_age(every_s), buy=buy
        )
    if verdict.builtin is not None:
        result = await _call_builtin(verdict.builtin, user_id, tool, arguments)
    else:
        result = await _call(user_id, workspace, server, tool, connector, arguments)
    return _answer(server, tool, result)


def _answer(server: str, tool: str, result: Any) -> dict[str, Any]:
    data = _data(result.model_dump(mode="json", by_alias=True, exclude_none=True))
    size = len(json.dumps(data, ensure_ascii=False).encode())
    if size > MAX_ANSWER_BYTES:
        logger.warning("[PAGE_READ] %r/%r answered %d bytes, too many for a page", server, tool, size)
        raise ReadFailed("tool", f"{tool} answered with too much for a page; ask it for less")
    return {"data": data, "as_of": datetime.now(UTC).isoformat()}


async def _call_builtin(
    config: MCPServerConfig, user_id: str, tool: str, arguments: dict[str, Any]
) -> Any:
    try:
        return await page_builtins.call_builtin(
            config, user_id, tool, arguments, max_bytes=2 * MAX_ANSWER_BYTES
        )
    except RelayLimited as e:
        raise ReadFailed("rate", _FAILURE_WORDS["rate"].format(server=config.name)) from e
    except Exception as e:
        logger.warning("[PAGE_READ] %r/%r did not answer: %s", config.name, tool, e)
        raise ReadFailed("failed", _FAILURE_WORDS["failed"].format(server=config.name)) from e


async def _call(
    user_id: str,
    workspace: dict[str, Any],
    server: str,
    tool: str,
    connector: str,
    arguments: dict[str, Any],
    leave: Callable[[], Awaitable[PageBudget]] | None = None,
) -> Any:
    relay_codes: list[str] = []

    async def once() -> Any:
        # Read for each try, after whatever it waited on: the user may have
        # lowered the limit or taken it back since the page asked.
        budget = await leave() if leave is not None else None
        async with host_session(
            user_id, workspace, server, connector, lane=LANE_PAGE, page=budget,
            timeout_s=page_paid.CALL_TIMEOUT_S if budget else CALL_TIMEOUT_S,
            refusals=relay_codes,
        ) as client:
            # What the relay said of the handshake is not its word on the call.
            relay_codes.clear()
            return await client.call_tool_mcp(tool, arguments)

    try:
        try:
            return await once()
        except AppRefused:
            # A connector added since the last turn here has no grant yet: a
            # turn's start is what makes them, and a page needs no turn. Once a
            # minute, since a page asks again however often it is refused, and
            # not at all without Redis to count them.
            tried = f"page_read:grants:{user_id}:{workspace['workspace_id']}:{server}"
            if not await get_cache_client().acquire_lock(tried, "1", _RESYNC_EVERY_MS):
                raise
            await sync_workspace_grants_now(str(workspace["workspace_id"]), user_id)
            return await once()
    except ReadFailed:
        raise
    except AppRefused as e:
        raise ReadFailed("refused", str(e), sent=False) from e
    except Exception as e:
        # Each of these codes is the relay's word before anything is sent.
        said = next((c for c in relay_codes if c in _RELAY_CODES), None)
        code: FailureCode = _RELAY_CODES[said] if said else "failed"
        logger.warning(
            "[PAGE_READ] %r/%r did not answer (%s): %s", server, tool, relay_codes or code, e
        )
        words = _RELAY_WORDS.get(said or "", _FAILURE_WORDS[code])
        raise ReadFailed(code, words.format(server=server), sent=said is None) from e


_RELAY_WORDS: dict[str, str] = {
    RelayError.PAGE_LIMIT: "This page has reached its daily limit for paid data",
    RelayError.CALL_REFUSED: "{server} refused this call; check its arguments, an account id first",
    RelayError.CHARGES_PENDING: "Earlier paid data is still being charged, so {server} is paused until it is",
    RelayError.TERMS_REQUIRED: "The user has to accept {server}'s terms first, which the app is asking",
}


_FAILURE_WORDS: dict[FailureCode, str] = {
    "reauth": "{server} needs to be reconnected before it can be used",
    "rate": "{server} is being asked too often; slow down",
    "refused": "{server} refused this call",
    "tool": "{server} answered with an error",
    "failed": "{server} did not answer",
    "unavailable": "{server} cannot be read from a page here",
    "scope": "{server} was not allowed",
    "limit": "There are not enough credits left for {server}",
}


def _data(result: dict[str, Any]) -> Any:
    """A tool's answer as the code the agent writes on the computer gets it
    (``_unwrap_mcp_content`` in ``mcp_client_runtime.py``): the structured
    content, else the one text block, parsed when it is JSON, else the result
    as it came. An error, by the
    flag or by our own servers' ``error`` field, is raised."""
    structured = result.get("structuredContent")
    content = result.get("content") or []
    if isinstance(structured, dict):
        value: Any = structured["result"] if set(structured) == {"result"} else structured
    elif len(content) == 1 and content[0].get("type") == "text":
        value = _parsed(content[0].get("text") or "")
    else:
        value = result
    if result.get("isError") or (isinstance(value, dict) and value.get("error")):
        raise ReadFailed("tool", _error_text(value, content))
    return _browser_safe(value)


def _parsed(text: str) -> Any:
    if not text.lstrip().startswith(("{", "[")):
        return text
    try:
        return json.loads(text)
    except (ValueError, RecursionError):
        return text


def _error_text(value: Any, content: list[dict[str, Any]]) -> str:
    # Our own servers name the kind in ``error`` and say it in ``detail``.
    said = (value.get("detail") or value.get("error")) if isinstance(value, dict) else None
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
