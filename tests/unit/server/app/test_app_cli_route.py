"""POST /apps/{app}/cli: `la <app>` from the agent's Bash, passed to the
messaging service for the conversation whose command it is.

What it refuses before the service hears of it, what the service is told,
and how a service that fails reads as a command that failed.
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock

import httpx
import pytest
import pytest_asyncio
from fastapi import Request
from httpx import ASGITransport, AsyncClient
from starlette.requests import Request as StarletteRequest

from harness.core.sandbox.livefs_mount import CallContext
from src.config import env
from src.server.database import turn_targets
from src.server.app import app_cli as app_cli_route
from src.server.dependencies import principal as principal_mod
from src.server.dependencies.principal import _CLI_CALL, CliCall, Principal, get_principal
from src.server.services import cli_tokens
from src.server.services.livefs import outcomes
from src.tools.messaging import tools as messaging
from tests.conftest import create_test_app

GATEWAY = "http://gateway.test/api/prefix"
TOKEN = "svc-token"
USER = "user-1"
COMPUTER = "computer-1"
CALL = "call-0123456789"
COMPUTER_PRINCIPAL = Principal(USER, "computer", scopes=cli_tokens.SCOPES, computer_id=COMPUTER)


class _World:
    def __init__(self) -> None:
        self.principal = COMPUTER_PRINCIPAL
        self.call: CliCall | None = CliCall(
            COMPUTER_PRINCIPAL,
            CALL,
            "thread-1",
            "ws-1",
            run_id="run-1",
            agent="main",
            platform="slack",
        )
        #: ``turn_targets.in_shared_workspace``, as the route reads it.
        self.shared = AsyncMock(return_value=False)
        self.requests: list[httpx.Request] = []
        self.reply: httpx.Response | Exception = httpx.Response(
            200, json={"exit_code": 0, "stdout": "Opened #q3-review\n", "stderr": ""}
        )

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if isinstance(self.reply, Exception):
            raise self.reply
        return self.reply

    def sent(self) -> dict:
        assert len(self.requests) == 1
        return json.loads(self.requests[0].content)


@pytest.fixture
def world(monkeypatch) -> _World:
    state = _World()
    monkeypatch.setattr(env, "CHANNEL_GATEWAY_URL", GATEWAY)
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)
    transport = httpx.MockTransport(state.handle)
    monkeypatch.setattr(messaging, "_client", lambda: httpx.AsyncClient(transport=transport))
    monkeypatch.setattr(turn_targets, "in_shared_workspace", state.shared)
    return state


@pytest_asyncio.fixture
async def client(world):
    app = create_test_app(app_cli_route.router)

    async def as_the_world(request: Request) -> Principal:
        if world.call is not None:
            request.scope.setdefault("state", {})[_CLI_CALL] = world.call
        return world.principal

    app.dependency_overrides[get_principal] = as_the_world
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


def _post(client, argv, stdin=None, app="slack"):
    return client.post(f"/api/v1/apps/{app}/cli", json={"argv": argv, "stdin": stdin})


def _call(**changes) -> CliCall:
    fields = {
        "thread_id": "thread-1",
        "workspace_id": "ws-1",
        "run_id": "run-1",
        "agent": "main",
        "platform": "slack",
        **changes,
    }
    return CliCall(COMPUTER_PRINCIPAL, CALL, **fields)


# -- refusals ------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_person_or_another_token_is_refused(client, world):
    world.principal = Principal(USER, "session")
    world.call = None

    resp = await _post(client, ["open", "--title", "Q3"])

    assert resp.status_code == 403
    assert resp.json()["detail"]["message"] == "`la slack` runs only as a command inside a computer"
    assert world.requests == []


@pytest.mark.asyncio
async def test_with_no_messaging_service_configured_it_says_so(client, world, monkeypatch):
    monkeypatch.setattr(env, "CHANNEL_GATEWAY_URL", "")

    resp = await _post(client, ["open"])

    assert resp.status_code == 503
    detail = resp.json()["detail"]
    assert detail["type"] == "not_configured"
    assert "`la slack`" in detail["message"]
    assert world.requests == []


@pytest.mark.asyncio
async def test_a_service_url_without_the_service_token_is_not_configured(client, world, monkeypatch):
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", " ")

    resp = await _post(client, ["open"])

    assert resp.status_code == 503
    assert world.requests == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "call",
    [
        # A person's command on the machine names no call.
        CliCall(COMPUTER_PRINCIPAL, None, None),
        # A call whose filing is gone (Redis lost it, or the command outlived it).
        CliCall(COMPUTER_PRINCIPAL, CALL, None),
    ],
)
async def test_a_command_tied_to_no_conversation_is_refused(client, world, call):
    world.call = call

    resp = await _post(client, ["comments"])

    assert resp.status_code == 403
    detail = resp.json()["detail"]
    assert detail["type"] == "no_conversation"
    assert "`la slack` has no chat" in detail["message"]
    assert world.requests == []


@pytest.mark.asyncio
@pytest.mark.parametrize("agent", ["research", None])
async def test_only_the_main_agent_runs_it(client, world, agent):
    world.call = _call(agent=agent)

    resp = await _post(client, ["publish", "report.md"])

    assert resp.status_code == 403
    detail = resp.json()["detail"]
    assert detail["type"] == "subagent"
    assert detail["message"].startswith("Only the main agent runs `la slack`")
    assert world.requests == []


@pytest.mark.asyncio
async def test_a_shared_workspace_is_refused_and_unknown_counts_as_shared(client, world):
    world.shared.return_value = True
    detail = (await _post(client, ["open"])).json()["detail"]
    assert detail == {
        "message": "`la slack` is not available in a shared workspace",
        "type": "shared_workspace",
    }
    world.shared.assert_awaited_with(workspace_id="ws-1", thread_id="thread-1")

    world.shared.side_effect = RuntimeError("db")
    assert (await _post(client, ["open"])).status_code == 403
    assert world.requests == []


@pytest.mark.asyncio
async def test_a_shared_thread_is_refused_when_its_command_filed_no_workspace(client, world):
    # A command the agent runs on another computer files no workspace; its
    # thread still says it is a shared workspace's.
    world.call = _call(workspace_id=None)
    world.shared.side_effect = lambda *, workspace_id, thread_id: thread_id == "thread-1"

    resp = await _post(client, ["open"])

    assert resp.status_code == 403
    assert resp.json()["detail"]["type"] == "shared_workspace"
    world.shared.assert_awaited_once_with(workspace_id=None, thread_id="thread-1")
    assert world.requests == []


# -- what the service is told ----------------------------------------------------


@pytest.mark.asyncio
async def test_the_command_goes_with_the_turn_it_ran_in(client, world):
    resp = await _post(client, ["channel", "open", "--title", "Q3 model review"])

    assert resp.status_code == 200
    assert resp.json() == {"exit_code": 0, "stdout": "Opened #q3-review\n", "stderr": ""}
    request = world.requests[0]
    assert str(request.url) == f"{GATEWAY}/agent/apps/slack/cli"
    assert request.headers["X-Service-Token"] == TOKEN
    assert request.headers["X-User-Id"] == USER
    assert world.sent() == {
        "argv": ["channel", "open", "--title", "Q3 model review"],
        "stdin": None,
        "thread_id": "thread-1",
        "run_id": "run-1",
        "workspace_id": "ws-1",
        "turn_platform": "slack",
        "call_id": CALL,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("app", ["feishu", "x", "some-app2"])
async def test_any_well_formed_app_is_passed_on_in_the_url(client, world, app):
    # Which apps have commands is the messaging service's to say, so a new
    # app needs nothing here.
    resp = await _post(client, ["help"], app=app)

    assert resp.status_code == 200
    assert str(world.requests[0].url) == f"{GATEWAY}/agent/apps/{app}/cli"


@pytest.mark.asyncio
@pytest.mark.parametrize("app", ["Slack", "1slack", "-slack", "sl_ack", "a" * 33, "sl.ack"])
async def test_a_malformed_app_name_is_refused_before_anything_else(client, world, app):
    world.principal = Principal(USER, "session")

    resp = await _post(client, ["help"], app=app)

    assert resp.status_code == 422
    assert world.requests == []


@pytest.mark.asyncio
async def test_a_path_that_is_no_app_name_matches_no_route(client, world):
    resp = await client.post("/api/v1/apps/../cli", json={"argv": []})
    assert resp.status_code == 404
    resp = await client.post("/api/v1/apps/a/b/cli", json={"argv": []})
    assert resp.status_code == 404
    assert world.requests == []


@pytest.mark.asyncio
async def test_stdin_goes_only_with_a_lone_dash(client, world):
    await _post(client, ["publish", "-", "--name", "Report"], stdin="# Report\n")
    assert world.sent()["stdin"] == "# Report\n"

    world.requests.clear()
    await _post(client, ["publish", "report.md"], stdin="stray")
    assert world.sent()["stdin"] is None


@pytest.mark.asyncio
async def test_a_turn_on_another_surface_says_so(client, world):
    world.call = _call(platform=None, workspace_id=None)

    await _post(client, ["comments"])

    sent = world.sent()
    assert (sent["turn_platform"], sent["workspace_id"]) == (None, None)


@pytest.mark.asyncio
async def test_the_services_exit_code_and_output_come_back_as_they_are(client, world):
    world.reply = httpx.Response(
        200, json={"exit_code": 2, "stdout": "", "stderr": "usage: la slack channel open --title T\n"}
    )

    resp = await _post(client, ["open"])

    assert resp.json() == {
        "exit_code": 2,
        "stdout": "",
        "stderr": "usage: la slack channel open --title T\n",
    }


@pytest.mark.asyncio
async def test_stdin_past_the_cli_limit_is_refused(client, world):
    resp = await _post(client, ["publish", "-"], stdin="x" * (app_cli_route.MAX_STDIN + 1))

    assert resp.status_code == 422
    assert world.requests == []


# -- a service that fails ----------------------------------------------------------


def _failed_with(resp) -> str:
    assert resp.status_code == 200
    body = resp.json()
    assert body["exit_code"] == 1 and body["stdout"] == ""
    return body["stderr"]


@pytest.mark.asyncio
async def test_an_unreachable_service_ran_nothing(client, world):
    world.reply = httpx.ConnectError("refused")

    stderr = _failed_with(await _post(client, ["open"]))

    assert "could not be reached" in stderr
    assert "did not run" in stderr


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reply",
    [
        httpx.ReadTimeout("slow"),
        httpx.RemoteProtocolError("broke"),
        httpx.Response(502, text="bad gateway"),
        httpx.Response(200, text="not json"),
        httpx.Response(200, json={"exit_code": "0", "stdout": "", "stderr": ""}),
        httpx.Response(200, json={"exit_code": True, "stdout": "", "stderr": ""}),
        httpx.Response(200, json={"exit_code": 0, "stdout": None, "stderr": ""}),
    ],
)
async def test_an_answer_lost_after_sending_says_not_to_run_it_again(client, world, reply):
    world.reply = reply

    stderr = _failed_with(await _post(client, ["publish", "report.md"]))

    assert "unknown" in stderr
    assert "Do not run it again" in stderr


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("reply", "said"),
    [
        (httpx.Response(422, json={"detail": "argv: too long"}), "argv: too long"),
        (httpx.Response(404, text="no route"), "failed (404)"),
        (httpx.Response(401, json={"detail": "bad token"}), "refused this server's credentials"),
    ],
)
async def test_a_refusal_before_anything_ran_says_so(client, world, reply, said):
    world.reply = reply

    stderr = _failed_with(await _post(client, ["open"]))

    assert said in stderr
    assert "did not run" in stderr


# -- the call as the principal reads it ------------------------------------------


@pytest.mark.asyncio
async def test_a_computers_call_carries_its_turns_run_agent_and_surface(monkeypatch):
    monkeypatch.setattr(
        cli_tokens,
        "authenticate",
        AsyncMock(return_value=cli_tokens.CliIdentity(COMPUTER, USER)),
    )
    filed = CallContext(
        workspace_id="ws-1", thread_id="thread-1", run_id="run-1", agent="main", platform="slack"
    )
    monkeypatch.setattr(outcomes, "call_context", AsyncMock(return_value=filed))
    request = StarletteRequest(
        {"type": "http", "method": "POST", "path": "/", "headers": [(b"x-langalpha-call", CALL.encode())]}
    )

    await principal_mod._computer_principal(request, "lac1.token")

    call = principal_mod.computer_call(request.scope)
    assert call is not None
    assert (call.call_id, call.thread_id, call.workspace_id) == (CALL, "thread-1", "ws-1")
    assert (call.run_id, call.agent, call.platform) == ("run-1", "main", "slack")
