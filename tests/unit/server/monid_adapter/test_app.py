"""The adapter's streamable-HTTP app, in process: discovery without a key,
and a call whose reply the relay's meter can read."""

from __future__ import annotations

import json

import httpx
import pytest

from src.server.monid_adapter.server import _base_url, build_app
from src.server.services.egress.jsonrpc import tool_result

from tests.unit.server.monid_adapter.test_run_channel import (
    BEARER,
    _polling,
    _run,
    _runner,
)

pytestmark = pytest.mark.asyncio

_HEADERS = {
    "Accept": "application/json, text/event-stream",
    "Content-Type": "application/json",
}


async def _post(
    client: httpx.AsyncClient, frame: dict, **headers: str
) -> httpx.Response:
    return await client.post(
        "/mcp", content=json.dumps(frame), headers={**_HEADERS, **headers}
    )


async def test_list_and_call_over_http() -> None:
    final = _run(
        "COMPLETED",
        providerResponse={"httpStatus": 200},
        cost={"value": 0.0003, "currency": "USD"},
        completedAt="2026-12-17T03:51:00Z",
        output={"data": {"posts": [{"id": "a", "author": "x"}], "nextCursor": None}},
    )
    runner, seen = _runner(_polling(final))
    app = build_app(runner)

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:7782"
        ) as client:
            listed = await _post(
                client, {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
            )
            called = await _post(
                client,
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "run_channel",
                        "arguments": {
                            "channel": "reddit.search",
                            "inputs": {"query": "NVDA"},
                        },
                    },
                },
                Authorization=BEARER,
            )

    assert listed.status_code == 200, listed.text
    tools = listed.json()["result"]["tools"]
    assert [t["name"] for t in tools] == ["run_channel"]

    assert called.status_code == 200, called.text
    assert seen[0].headers["authorization"] == BEARER
    result = tool_result(called.content)
    assert result == {
        "channel": "reddit.search",
        "data": [{"id": "a", "title": None, "score": None}],
        "count": 1,
        "as_of": "2026-12-17T03:51:00Z",
        "source": "anyapi /reddit.search",
        "next": None,
        "cost_micro_usd": 300,
    }


@pytest.mark.parametrize(
    ("header", "max_cost"),
    [
        ("300", 0.0003),
        (" 300 ", 0.0003),
        ("abc", 0.0008),
        ("0", 0.0008),
        ("1.5", 0.0008),
    ],
)
async def test_relay_max_cost_header_reaches_the_submit(
    header: str, max_cost: float
) -> None:
    final = _run(
        "COMPLETED",
        providerResponse={"httpStatus": 200},
        cost={"value": 0.0001, "currency": "USD"},
        output={"data": {"posts": []}},
    )
    runner, seen = _runner(_polling(final, polls_running=0))
    app = build_app(runner)

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:7782"
        ) as client:
            called = await _post(
                client,
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {
                        "name": "run_channel",
                        "arguments": {
                            "channel": "reddit.search",
                            "inputs": {"query": "NVDA"},
                        },
                    },
                },
                Authorization=BEARER,
                **{"X-Relay-Max-Cost-Micro-Usd": header},
            )

    assert called.status_code == 200, called.text
    assert json.loads(seen[0].content)["maxCost"] == max_cost


@pytest.mark.parametrize(
    "url",
    [
        "https://api.monid.ai",
        "http://127.0.0.1:9000",
        "http://localhost:9000",
        "http://[::1]:9000",
    ],
)
async def test_base_url_is_https_or_loopback(url: str) -> None:
    assert _base_url(url) == url


@pytest.mark.parametrize(
    "url",
    [
        "http://api.monid.ai",
        "http://10.0.0.5",
        "ftp://api.monid.ai",
        "https://",
        "api.monid.ai",
    ],
)
async def test_plain_http_to_monid_is_refused(url: str) -> None:
    # Every call carries the deployment's Monid key.
    with pytest.raises(ValueError, match="https"):
        _base_url(url)
