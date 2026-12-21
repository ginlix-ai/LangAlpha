"""GET /api/v1/message-agents: ``la message agents``, answered for the turn
the command filed. A subagent's call is refused, as for ``la message
targets``; a turn in a shared workspace is answered, the service saying it
has no ``message_agent``."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from fastapi import Request
from httpx import ASGITransport, AsyncClient

from src.server.app import agent_targets as route
from src.server.dependencies.principal import _CLI_CALL, CliCall, Principal, get_principal
from src.server.services import agent_targets as service
from src.server.services import cli_tokens
from tests.conftest import create_test_app

USER = "user-1"
PRINCIPAL = Principal(USER, "computer", scopes=cli_tokens.SCOPES, computer_id="computer-1")
TEXT = "Where message_agent reaches."


def _call(**changes) -> CliCall:
    fields = {"run_id": "run-1", "agent": "main", "platform": "web", **changes}
    return CliCall(PRINCIPAL, "call-0123456789", "thread-1", "ws-1", **fields)


class _World:
    def __init__(self) -> None:
        self.call: CliCall | None = _call()
        self.listing = AsyncMock(return_value=TEXT)


@pytest.fixture
def world(monkeypatch) -> _World:
    state = _World()
    monkeypatch.setattr(service, "listing", state.listing)
    return state


@pytest_asyncio.fixture
async def client(world):
    app = create_test_app(route.router)

    async def as_the_computer(request: Request) -> Principal:
        if world.call is not None:
            request.scope.setdefault("state", {})[_CLI_CALL] = world.call
        return PRINCIPAL

    app.dependency_overrides[get_principal] = as_the_computer
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


@pytest.mark.asyncio
async def test_it_lists_for_the_thread_the_command_filed(client, world):
    resp = await client.get("/api/v1/message-agents")

    assert (resp.status_code, resp.json()) == (200, {"text": TEXT})
    world.listing.assert_awaited_once_with(
        USER, "thread-1", workspace_id=None, limit=service.PAGE, offset=0
    )


@pytest.mark.asyncio
async def test_it_passes_the_page_and_the_workspace(client, world):
    ws = "33333333-3333-4333-8333-333333333333"

    resp = await client.get(
        "/api/v1/message-agents", params={"workspace_id": ws.upper(), "limit": 50, "offset": 20}
    )

    assert resp.status_code == 200
    world.listing.assert_awaited_once_with(USER, "thread-1", workspace_id=ws, limit=50, offset=20)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "params",
    [
        pytest.param({"workspace_id": "news"}, id="a-name"),
        pytest.param({"limit": 0}, id="no-rows"),
        pytest.param({"limit": service.PAGE_MAX + 1}, id="too-many"),
        pytest.param({"offset": -1}, id="negative-offset"),
    ],
)
async def test_a_bad_page_or_workspace_is_refused(client, world, params):
    resp = await client.get("/api/v1/message-agents", params=params)

    assert resp.status_code == 422
    world.listing.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "call",
    [
        pytest.param(None, id="no-call"),
        pytest.param(CliCall(PRINCIPAL, None, None), id="a-persons"),
    ],
)
async def test_a_command_outside_any_turn_lists_for_no_thread(client, world, call):
    world.call = call

    resp = await client.get("/api/v1/message-agents")

    assert resp.status_code == 200
    assert world.listing.await_args.args == (USER, None)


@pytest.mark.asyncio
async def test_a_subagents_call_is_refused(client, world):
    world.call = _call(agent="research")

    resp = await client.get("/api/v1/message-agents")

    assert resp.status_code == 403
    assert resp.json()["detail"]["type"] == "subagent"
    world.listing.assert_not_awaited()


def test_the_cli_part_serves_it():
    from src.server.builtin.cli import PACK

    assert route.router in PACK.server.http().routers
