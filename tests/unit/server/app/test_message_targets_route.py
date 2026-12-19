"""GET /api/v1/message-targets: ``la message targets``, answered for the turn
the command filed, with no feature flag in front of it. Like ``la <app>``,
only a main agent's turn outside a shared workspace is answered."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from fastapi import Request
from httpx import ASGITransport, AsyncClient

from src.server.app import message_targets as route
from src.server.database import turn_targets
from src.server.dependencies.principal import _CLI_CALL, CliCall, Principal, get_principal
from src.server.services import cli_tokens
from src.server.services import message_targets as service
from tests.conftest import create_test_app

USER = "user-1"
COMPUTER = "computer-1"
PRINCIPAL = Principal(USER, "computer", scopes=cli_tokens.SCOPES, computer_id=COMPUTER)
TEXT = "Where send_message can reach people. Pass an address as target."


def _call(**changes) -> CliCall:
    fields = {"run_id": "run-1", "agent": "main", "platform": "slack", **changes}
    return CliCall(PRINCIPAL, "call-0123456789", "thread-1", "ws-1", **fields)


class _World:
    def __init__(self) -> None:
        self.call: CliCall | None = _call()
        self.listing = AsyncMock(return_value=TEXT)
        self.shared = AsyncMock(return_value=False)


@pytest.fixture
def world(monkeypatch) -> _World:
    state = _World()
    monkeypatch.setattr(service, "listing", state.listing)
    monkeypatch.setattr(turn_targets, "in_shared_workspace", state.shared)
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
async def test_it_lists_for_the_turn_the_command_filed(client, world):
    resp = await client.get("/api/v1/message-targets")

    assert (resp.status_code, resp.json()) == (200, {"text": TEXT})
    world.listing.assert_awaited_once_with(
        service.Asker(USER, thread_id="thread-1", run_id="run-1", platform="slack")
    )
    world.shared.assert_awaited_once_with(workspace_id="ws-1", thread_id="thread-1")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "call",
    [
        pytest.param(None, id="no-call"),
        # A person's command on the machine names no call, no agent.
        pytest.param(CliCall(PRINCIPAL, None, None), id="a-persons"),
    ],
)
async def test_a_command_outside_any_turn_lists_for_no_conversation(client, world, call):
    world.call = call

    resp = await client.get("/api/v1/message-targets")

    assert (resp.status_code, resp.json()) == (200, {"text": TEXT})
    world.listing.assert_awaited_once_with(service.Asker(USER))
    world.shared.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_subagents_call_is_refused(client, world):
    world.call = _call(agent="research")

    resp = await client.get("/api/v1/message-targets")

    assert resp.status_code == 403
    assert resp.json()["detail"]["type"] == "subagent"
    world.listing.assert_not_awaited()
    world.shared.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "shared", [True, RuntimeError("db down")], ids=["shared", "check-failed"]
)
async def test_a_turn_in_a_shared_workspace_is_refused(client, world, shared):
    """A failed check counts as shared: the sender's chats are not for a
    turn other members steer."""
    if isinstance(shared, Exception):
        world.shared.side_effect = shared
    else:
        world.shared.return_value = shared

    resp = await client.get("/api/v1/message-targets")

    assert resp.status_code == 403
    assert resp.json()["detail"] == {
        "type": "shared_workspace",
        "message": "`la message targets` is not available in a shared workspace",
    }
    world.listing.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_call_whose_filing_is_gone_is_asked_again(client, world):
    world.call = CliCall(PRINCIPAL, "call-0123456789", None)

    resp = await client.get("/api/v1/message-targets")

    assert resp.status_code == 503
    assert resp.json()["detail"]["type"] == "call_unknown"
    world.listing.assert_not_awaited()
    world.shared.assert_not_awaited()


def test_the_cli_part_serves_it():
    from src.server.builtin.cli import PACK

    routers = PACK.server.http().routers
    assert route.router in routers
