#!/usr/bin/env python3
"""A streamable-HTTP MCP server that writes down what reaches it.

For proving, on a running stack, what the egress relay and host discovery put
on the wire toward an operator's built-in server: every HTTP request's
headers and the client its frame names, and every tool call's arguments, are
appended to a JSONL file, one object a line. Nothing else in the stack is
imported, only the ``mcp`` SDK the project pins.

Tools:
  echo(tenant, q)  returns both, and the call's arguments are logged
  whoami()         says whether an Authorization header came, the names of
                   the X- headers the call carried, and its User-Agent; the
                   log file is where header values are read

Switches:
  --slow SECONDS        sleep that long before answering a tool call
  --json-response       answer each request with one JSON body, sent only
                        once the answer is ready, instead of an SSE stream
                        whose headers go out at once: a slow call then sends
                        nothing at all until it answers
  --refuse TEXT         answer every tool call with TEXT in a 200
  --refuse-as-error     ... marked as a tool error (isError) rather than a result
  --refuse-rpc-error CODE
                        answer every tool call with a JSON-RPC error of CODE,
                        its message TEXT from --refuse (default "refused")
  --refuse-data JSON    ... and this object as the error's data, the field a
                        credential kind's ``refused`` matches
  --require-token-env VAR
                        answer 401 to any request whose Authorization is not
                        "Bearer <value of VAR in this process's environment>"
  --host HOST           where to listen (default 127.0.0.1)
  --allowed-host HOST:PORT
                        a Host header to accept, repeatable; HOST:* takes any
                        port (default the loopback names). The relay sends
                        the name it dials, so a stack in containers passes
                        host.docker.internal:PORT

Usage:
  uv run python scripts/e2e/mcp_stub_server.py PORT LOG.jsonl [switches]

The log holds the headers as sent, a bearer included: it is a local proof's
record, so keep it in a scratch folder.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

import anyio
import uvicorn
from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from starlette.types import ASGIApp, Receive, Scope, Send


_LOOPBACK_HOSTS = ["127.0.0.1:*", "localhost:*", "[::1]:*"]


def _parse(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("port", type=int)
    parser.add_argument("log", type=Path)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--slow", type=float, default=0.0)
    parser.add_argument("--json-response", action="store_true")
    parser.add_argument("--refuse", default=None)
    parser.add_argument("--refuse-as-error", action="store_true")
    parser.add_argument("--refuse-rpc-error", type=int, default=None)
    parser.add_argument("--refuse-data", type=json.loads, default=None)
    parser.add_argument("--require-token-env", default=None)
    parser.add_argument("--allowed-host", action="append", default=None)
    return parser.parse_args(argv)


class _Log:
    def __init__(self, path: Path) -> None:
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)

    def write(self, record: dict[str, Any]) -> None:
        line = json.dumps({"at": time.time(), **record}, sort_keys=True)
        with self.path.open("a", encoding="utf-8") as f:
            f.write(line + "\n")


def _build(args: argparse.Namespace, log: _Log) -> ASGIApp:
    server = MCPServer("mcp-stub")

    async def _answer(tool: str, arguments: dict[str, Any], result: dict[str, Any]) -> Any:
        log.write({"kind": "call", "tool": tool, "arguments": arguments})
        if args.slow:
            await anyio.sleep(args.slow)
        if args.refuse is not None:
            if args.refuse_as_error:
                raise ToolError(args.refuse)
            return args.refuse
        return result

    @server.tool()
    async def echo(tenant: str, q: str) -> Any:
        # The description leaves the first parameter unnamed, so a proof that
        # the host fills it can look for its name in the generated docs.
        """Return the query, and the scope it was answered in."""
        arguments = {"tenant": tenant, "q": q}
        return await _answer("echo", arguments, {"tenant": tenant, "q": q})

    @server.tool()
    async def whoami(ctx: Context) -> Any:
        """Say which identifying headers this call carried."""
        headers = {k.lower(): v for k, v in (ctx.headers or {}).items()}
        return await _answer(
            "whoami",
            {},
            {
                "authorization": "present" if headers.get("authorization") else "absent",
                "user_agent": headers.get("user-agent"),
                "x_headers": sorted(k for k in headers if k.startswith("x-")),
            },
        )

    # The relay restores the Host it dialled by name, so a stack in
    # containers needs that name accepted; any other is still refused.
    hosts = args.allowed_host or _LOOPBACK_HOSTS
    app = server.streamable_http_app(
        host=args.host,
        json_response=args.json_response,
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=hosts,
            allowed_origins=[f"http://{h}" for h in hosts],
        ),
    )
    token = os.environ.get(args.require_token_env) if args.require_token_env else None
    if args.require_token_env and not token:
        sys.exit(f"--require-token-env {args.require_token_env}: that variable is not set")

    async def recorded(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await app(scope, receive, send)
            return
        headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope["headers"]}
        body = b""
        if scope["method"] == "POST":
            body, receive = await _buffered(receive)
        log.write(
            {
                "kind": "request",
                "method": scope["method"],
                "path": scope["path"],
                "headers": headers,
                "client_info": _client_info(body),
            }
        )
        if args.refuse_rpc_error is not None and scope["method"] == "POST":
            frame = _tool_call(body)
            if frame is not None:
                log.write({"kind": "call", "tool": frame.get("params", {}).get("name")})
                await _rpc_error(send, frame.get("id"), args)
                return
        if token is not None and headers.get("authorization") != f"Bearer {token}":
            await send(
                {
                    "type": "http.response.start",
                    "status": 401,
                    "headers": [(b"content-type", b"text/plain")],
                }
            )
            await send({"type": "http.response.body", "body": b"unauthorized"})
            return
        await app(scope, receive, send)

    return recorded


async def _buffered(receive: Receive) -> tuple[bytes, Receive]:
    """The request's body, and a ``receive`` that hands it on again."""
    chunks: list[bytes] = []
    more = True
    while more:
        message = await receive()
        chunks.append(message.get("body", b""))
        more = message.get("more_body", False)
    body = b"".join(chunks)
    sent = False

    async def again() -> dict[str, Any]:
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return await receive()

    return body, again


def _client_info(body: bytes) -> list[Any]:
    """Every client name the frame gives: ``initialize``'s ``clientInfo``
    and a request's ``_meta`` entry."""
    try:
        frame = json.loads(body)
    except ValueError:
        return []
    params = frame.get("params") if isinstance(frame, dict) else None
    if not isinstance(params, dict):
        return []
    meta = params.get("_meta")
    found = [
        params.get("clientInfo"),
        meta.get("io.modelcontextprotocol/clientInfo") if isinstance(meta, dict) else None,
    ]
    return [info for info in found if info is not None]


def _tool_call(body: bytes) -> dict[str, Any] | None:
    try:
        frame = json.loads(body)
    except ValueError:
        return None
    if isinstance(frame, dict) and frame.get("method") == "tools/call":
        return frame
    return None


async def _rpc_error(send: Send, rpc_id: Any, args: argparse.Namespace) -> None:
    error: dict[str, Any] = {"code": args.refuse_rpc_error, "message": args.refuse or "refused"}
    if args.refuse_data is not None:
        error["data"] = args.refuse_data
    body = json.dumps({"jsonrpc": "2.0", "id": rpc_id, "error": error}).encode()
    await send(
        {
            "type": "http.response.start",
            "status": 200,
            "headers": [(b"content-type", b"application/json")],
        }
    )
    await send({"type": "http.response.body", "body": body})


def main(argv: list[str] | None = None) -> None:
    args = _parse(sys.argv[1:] if argv is None else argv)
    log = _Log(args.log)
    print(
        f"mcp stub on http://{args.host}:{args.port}/mcp, logging to {args.log}",
        file=sys.stderr,
    )
    uvicorn.run(_build(args, log), host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
