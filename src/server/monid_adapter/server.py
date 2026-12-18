"""The adapter's MCP server: ``run_channel`` on streamable HTTP at ``/mcp``."""

from __future__ import annotations

import asyncio
import ipaddress
import json
import logging
import os
import sys
from typing import Annotated, Any
from urllib.parse import urlsplit

import httpx
import uvicorn
from mcp.server.mcpserver import Context, MCPServer
from mcp_types import CallToolResult, TextContent
from pydantic import Field
from starlette.applications import Starlette

from src.config.env import MONID_API_BASE_URL
from src.config.logging_config import configure_logging
from src.server.monid_adapter.runner import REQUEST_TIMEOUT_S, Runner

logger = logging.getLogger(__name__)

#: The relay dials the adapter here; the bundle names the same address.
DEFAULT_LISTEN = "127.0.0.1:7782"
MCP_PATH = "/mcp"
#: The most the relay lets this call cost, in micro-dollars: the card's cap
#: lowered to what the user has left. It can only lower the cap.
MAX_COST_HEADER = "x-relay-max-cost-micro-usd"

_DESCRIPTION = """\
Run one alt-data channel and return its records. Read the channel's card in \
the alt-data skill first: it gives the inputs and what a record holds.

Returns:
    dict: {channel, data, count, as_of, source, next, cost_micro_usd, saved_to},
    plus total when the provider counts every match.
    data: list of records, each with exactly the card's fields, null where the
    provider sent none. as_of: when the run finished, ISO 8601 UTC. next: pass
    it back as the card's cursor input for the next page; null on the last page.
    cost_micro_usd: what the run cost, null when unknown. saved_to: the saved
    reply's path, absent if it was not saved.
    On error: {channel, error: <code>, detail, retryable, data: null, count: 0,
    next: null, cost_micro_usd, saved_to}, with retry_after_s on some."""


def _max_cost(raw: str | None) -> int | None:
    """The header as an integer, or None. The runner applies it only when it
    lowers the card's cap to a positive figure."""
    if raw is None:
        return None
    try:
        return int(raw.strip())
    except ValueError:
        return None


def build_server(runner: Runner) -> MCPServer:
    server = MCPServer("monid")

    @server.tool(name="run_channel", description=_DESCRIPTION)
    async def run_channel(
        channel: Annotated[
            str, Field(description="Channel id from its card, e.g. reddit.search")
        ],
        ctx: Context,
        inputs: Annotated[
            dict[str, Any] | None,
            Field(description="Inputs as the channel's card lists them"),
        ] = None,
    ) -> CallToolResult:
        headers = ctx.headers or {}
        result = await runner.run(
            channel,
            inputs or {},
            headers.get("authorization"),
            _max_cost(headers.get(MAX_COST_HEADER)),
        )
        # structuredContent is what the relay meters and the sandbox returns;
        # the text block is the same JSON for clients that read only content.
        return CallToolResult(
            content=[
                TextContent(type="text", text=json.dumps(result, ensure_ascii=False))
            ],
            structured_content=result,
        )

    return server


def build_app(runner: Runner, host: str = "127.0.0.1") -> Starlette:
    return build_server(runner).streamable_http_app(
        streamable_http_path=MCP_PATH,
        stateless_http=True,
        json_response=True,
        host=host,
    )


def _listen() -> tuple[str, int]:
    raw = os.environ.get("MONID_ADAPTER_LISTEN") or DEFAULT_LISTEN
    host, _, port = raw.rpartition(":")
    if not host or not port.isdigit():
        raise ValueError(f"MONID_ADAPTER_LISTEN must be host:port, not {raw!r}")
    return host.strip("[]"), int(port)


def _base_url(raw: str) -> str:
    """Monid's base URL, refused unless https: every call carries the
    deployment's Monid key. Plain http is allowed only to a loopback host
    (a local fake)."""
    parts = urlsplit(raw)
    if parts.scheme == "https" and parts.hostname:
        return raw
    if parts.scheme == "http" and _loopback(parts.hostname):
        return raw
    raise ValueError(
        f"MONID_API_BASE_URL must be an https URL (http only to a loopback host), "
        f"not {raw!r}"
    )


def _loopback(host: str | None) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host or "").is_loopback
    except ValueError:
        return False


async def _serve(host: str, port: int, base_url: str) -> None:
    async with httpx.AsyncClient(timeout=REQUEST_TIMEOUT_S) as client:
        app = build_app(Runner(client=client, base_url=base_url), host=host)
        config = uvicorn.Config(
            app, host=host, port=port, log_config=None, access_log=False
        )
        logger.info(
            "[monid-adapter] listening on %s:%d%s, Monid at %s",
            host,
            port,
            MCP_PATH,
            base_url,
        )
        await uvicorn.Server(config).serve()


def main() -> None:
    configure_logging()
    try:
        host, port = _listen()
        base_url = _base_url(MONID_API_BASE_URL)
    except ValueError as e:
        logger.error("%s", e)
        sys.exit(1)
    asyncio.run(_serve(host, port, base_url))
