"""Which model a send runs, and what the thread keeps, in ``_handle_send_message``.

Effort and speed follow the same order. An analyst hand-off also keeps
any explicit effort, guarded by the value the route read.

One thread read authorizes the send and gives the model the thread holds; the
named and held models go to ``thread_model.turn_model`` for one decision, and
only a named model is handed to the run generator to keep on the thread. Retry
and HITL resume reach the same handler.
"""

from contextlib import contextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from httpx import ASGITransport, AsyncClient

from harness.config.agent import CredentialSource
from tests.conftest import create_test_app, pin_chat_limit
from tests.unit.server.thread_rows import thread_row
from src.server.database.conversation.thread_settings import Pick
from src.server.handlers.chat.thread_picks import ThreadPicks

THREADS_MOD = "src.server.app.threads.messaging"
THREAD_MODEL_MOD = "src.server.services.llm.thread_model"
USER = "usr-caller-001"


def _make_config():
    cfg = MagicMock()
    cfg.credential_source = CredentialSource.PLATFORM
    cfg.llm_client = None
    cfg.llm = MagicMock()
    cfg.llm.name = "claude-sonnet-placeholder"
    return cfg


def _empty_async_gen(*_args, **_kwargs):
    async def _gen():
        if False:
            yield ""

    return _gen()


def _app():
    from src.server.app.threads import router
    from src.server.dependencies.usage_limits import ChatAuthResult

    app = create_test_app(router)
    pin_chat_limit(
        app, ChatAuthResult(user_id=USER, access_tier=0)
    )
    return app


@contextmanager
def _send_stubs(
    *, owner_id, stored_model=None, turn_model=None, stored_effort=None, stored_speed=None,
    latest_run=None,
):
    """Everything past the route stubbed; yields the mocks a test asserts on.

    ``turn_model`` is what ``thread_model.turn_model`` answers.
    """
    from src.server import runtime

    wm_singleton = MagicMock()
    wm_singleton.has_ready_session.return_value = True
    meta = (
        thread_row(
            user_id=owner_id,
            workspace_id="ws-placeholder",
            llm_model=stored_model,
            reasoning_effort=stored_effort,
            speed=stored_speed,
        )
        if owner_id is not None
        else None
    )
    mocks = {
        "meta": AsyncMock(return_value=meta),
        "turn_model": AsyncMock(return_value=turn_model),
        "resolve": AsyncMock(return_value=_make_config()),
        "astream": MagicMock(side_effect=_empty_async_gen),
    }

    with (
        patch(f"{THREADS_MOD}.get_thread_auth_meta", new=mocks["meta"]),
        patch(f"{THREAD_MODEL_MOD}.turn_model", new=mocks["turn_model"]),
        patch(
            "src.server.database.workspace.get_workspace",
            new=AsyncMock(
                return_value={
                    "workspace_id": "ws-placeholder",
                    "user_id": USER,
                    "status": "running",
                }
            ),
        ),
        patch.object(runtime, "agent_config", MagicMock()),
        patch("src.server.services.llm.config.resolve_llm_config", new=mocks["resolve"]),
        patch("src.server.dependencies.usage_limits.enforce_credit_limit", new=AsyncMock()),
        patch(
            "src.server.services.workspace_manager.WorkspaceManager.get_instance",
            return_value=wm_singleton,
        ),
        patch("src.server.handlers.chat.astream_agent_workflow", new=mocks["astream"]),
        patch(f"{THREADS_MOD}.observe_chat_stream", side_effect=lambda gen, **_: gen),
        patch("src.server.dependencies.usage_limits.release_burst_slot", new=AsyncMock()),
        patch(f"{THREADS_MOD}._assert_stream_transport_ready", new=AsyncMock()),
        patch(
            "src.server.database.runs.lifecycle.get_latest_attempt",
            new=AsyncMock(return_value=latest_run),
        ),
    ):
        yield mocks


async def _send(
    path="/api/v1/threads/tid-mine/messages",
    llm_model=None,
    workspace_id="ws-placeholder",
    headers=None,
    tuning=None,
):
    body = {
        "messages": [{"role": "user", "content": "test query"}],
        **(tuning or {}),
    }
    if workspace_id is not None:
        body["workspace_id"] = workspace_id
    if llm_model is not None:
        body["llm_model"] = llm_model
    async with AsyncClient(transport=ASGITransport(app=_app()), base_url="http://test") as c:
        return await c.post(path, json=body, headers=headers)


def _resolved_model(resolve):
    # resolve_llm_config(agent_config, user_id, llm_model, is_byok, ...)
    return resolve.await_args.args[2]


@pytest.mark.asyncio
async def test_a_turn_naming_no_model_runs_the_threads_own():
    with _send_stubs(owner_id=USER, stored_model="m-pin", turn_model="m-pin") as m:
        resp = await _send()

    assert resp.status_code == 200
    m["meta"].assert_awaited_once_with("tid-mine")
    m["turn_model"].assert_awaited_once_with(
        USER, "tid-mine", named=None, held="m-pin", clear_dead=True
    )
    assert _resolved_model(m["resolve"]) == "m-pin"
    # Nothing new was named, so there is nothing to keep.
    assert m["astream"].call_args.kwargs["thread_picks"].model is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stored", "sent", "runs"),
    [
        ((None, None), {}, (None, None)),
        (("xhigh", "fast"), {}, ("xhigh", "fast")),
        (("xhigh", "fast"), {"reasoning_effort": "low", "speed": "flex"}, ("low", "flex")),
        (("xhigh", "fast"), {"fast_mode": False}, ("xhigh", "standard")),
    ],
    ids=["settings", "threads-own", "sends-own", "phone-app-sends-own"],
)
async def test_a_turn_runs_the_sends_tuning_else_the_threads_own(stored, sent, runs):
    # None reaches the resolver, which applies Settings.
    with _send_stubs(
        owner_id=USER, stored_effort=stored[0], stored_speed=stored[1]
    ) as m:
        resp = await _send(tuning=sent)

    assert resp.status_code == 200
    kwargs = m["resolve"].await_args.kwargs
    assert (kwargs["reasoning_effort"], kwargs["speed"]) == runs


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("sent", "runs"),
    [
        ({"query_type": "system"}, ("flex", "chat")),
        ({"query_type": "system", "speed": "standard"}, ("standard", "chat")),
        ({"query_type": "wakeup"}, ("fast", "wakeup")),
        ({}, ("fast", "chat")),
    ],
    ids=["a-report", "naming-its-own", "a-wake", "a-persons"],
)
async def test_a_turn_past_an_automations_run_resolves_at_its_speed(sent, runs):
    fired = {"status": "completed", "metadata": {"automation_id": "a-1", "speed": "flex"}}
    with (
        _send_stubs(owner_id=USER, stored_speed="fast", latest_run=fired) as m,
        patch(f"{THREADS_MOD}._get_service_token", return_value="svc-token"),
    ):
        resp = await _send(headers={"X-Service-Token": "svc-token"}, tuning=sent)

    assert resp.status_code == 200
    kwargs = m["resolve"].await_args.kwargs
    assert (kwargs["speed"], kwargs["use"]) == runs


@pytest.mark.asyncio
@pytest.mark.parametrize("admitted", [True, False], ids=["admitted", "refused"])
async def test_home_is_bound_only_once_the_admission_gates_pass(admitted):
    from fastapi import HTTPException

    from src.server.services.turn_runtime import TurnRoute

    credit = AsyncMock(
        side_effect=None if admitted else HTTPException(status_code=402, detail="quota")
    )
    route = MagicMock(return_value=TurnRoute("home-ws", "chief_of_staff", USER))
    bind = AsyncMock(return_value="home-ws")
    with (
        _send_stubs(owner_id=USER),
        patch("src.server.dependencies.usage_limits.enforce_credit_limit", new=credit),
        patch("src.server.services.turn_runtime.turn_route", new=route),
        patch("src.server.services.turn_runtime.ensure_home", new=bind),
        patch(
            "src.server.services.home_placement.place_home_turn",
            new=AsyncMock(return_value=None),
        ) as place,
    ):
        resp = await _send()

    assert resp.status_code == (200 if admitted else 402)
    assert bind.await_count == (1 if admitted else 0)
    assert place.await_count == (1 if admitted else 0)


@pytest.mark.asyncio
async def test_the_default_runs_when_the_thread_has_no_usable_model():
    with _send_stubs(owner_id=USER, stored_model="retired", turn_model=None) as m:
        resp = await _send()

    assert resp.status_code == 200
    assert _resolved_model(m["resolve"]) is None


@pytest.mark.asyncio
async def test_a_named_model_runs_and_is_kept():
    with _send_stubs(owner_id=USER, stored_model="m-pin", turn_model="m-named") as m:
        resp = await _send(llm_model="m-named")

    assert resp.status_code == 200
    m["turn_model"].assert_awaited_once_with(
        USER, "tid-mine", named="m-named", held="m-pin", clear_dead=True
    )
    assert _resolved_model(m["resolve"]) == "m-named"
    # Kept only while the thread still holds the model this send read.
    assert m["astream"].call_args.kwargs["thread_picks"].model == Pick("m-named", seen="m-pin")


@pytest.mark.asyncio
async def test_a_hand_off_passes_both_picks_and_the_values_it_saw():
    """A Chief of Staff hand-off is a background dispatch with the service
    token; its named model is judged and kept as a person's send is."""
    from fastapi.responses import JSONResponse

    prime = AsyncMock(return_value=JSONResponse({"status": "dispatched"}))
    with (
        _send_stubs(
            owner_id=USER, stored_model="m-pin", turn_model="m-named", stored_effort="low"
        ) as m,
        patch(f"{THREADS_MOD}._get_service_token", return_value="svc-token"),
        patch(f"{THREADS_MOD}._prime_dispatch", new=prime),
    ):
        resp = await _send(
            llm_model="m-named",
            tuning={
                "origin": {"type": "agent", "agent": "chief_of_staff", "id": "home"},
                "reasoning_effort": "high",
            },
            headers={
                "X-Service-Token": "svc-token",
                "X-User-Id": USER,
                "X-Dispatch": "background",
            },
        )

    assert resp.status_code == 200
    assert _resolved_model(m["resolve"]) == "m-named"
    kwargs = m["astream"].call_args.kwargs
    assert kwargs["dispatched"] is True
    assert kwargs["thread_picks"].model == Pick("m-named", seen="m-pin")
    assert m["resolve"].await_args.kwargs["reasoning_effort"] == "high"
    assert kwargs["thread_picks"].effort == Pick("high", seen="low")


def _refusal(kind):
    from fastapi import HTTPException

    return HTTPException(status_code=400, detail={"message": "refused", "type": kind})


@pytest.mark.asyncio
async def test_a_service_turn_naming_no_model_runs_the_default_when_the_threads_cannot_run():
    """A channel turn on a thread whose account lapsed would otherwise be
    refused and dropped, with nobody there to reconnect it."""
    with (
        _send_stubs(owner_id=USER, stored_model="m-oauth", turn_model="m-oauth") as m,
        patch(f"{THREADS_MOD}._get_service_token", return_value="svc-token"),
    ):
        m["resolve"].side_effect = [_refusal("oauth_required"), _make_config()]
        resp = await _send(headers={"X-Service-Token": "svc-token"})

    assert resp.status_code == 200
    assert [call.args[2] for call in m["resolve"].await_args_list] == ["m-oauth", None]


@pytest.mark.asyncio
async def test_a_persons_send_naming_no_model_is_refused_when_the_threads_cannot_run():
    """A client names no model while it has not read the thread yet; the
    person gets the reconnect refusal, not an answer from another model."""
    with _send_stubs(owner_id=USER, stored_model="m-oauth", turn_model="m-oauth") as m:
        m["resolve"].side_effect = [_refusal("oauth_required"), _make_config()]
        resp = await _send()

    assert resp.status_code == 400
    assert resp.json()["detail"]["type"] == "oauth_required"
    assert m["resolve"].await_count == 1


@pytest.mark.asyncio
async def test_a_named_model_that_cannot_run_is_refused():
    with _send_stubs(owner_id=USER, stored_model="m-pin", turn_model="m-oauth") as m:
        m["resolve"].side_effect = _refusal("oauth_required")
        resp = await _send(llm_model="m-oauth")

    assert resp.status_code == 400
    assert m["resolve"].await_count == 1


@pytest.mark.asyncio
async def test_a_new_thread_holds_no_model():
    with _send_stubs(owner_id=None) as m:
        resp = await _send(path="/api/v1/threads/messages")

    assert resp.status_code == 200
    assert m["turn_model"].await_args.kwargs == {"named": None, "held": None, "clear_dead": True}
    assert _resolved_model(m["resolve"]) is None


@pytest.mark.asyncio
async def test_the_thread_read_also_gives_the_workspace():
    with _send_stubs(owner_id=USER) as m:
        resp = await _send(workspace_id=None)

    assert resp.status_code == 200
    m["meta"].assert_awaited_once_with("tid-mine")
    assert m["resolve"].await_args.kwargs["workspace_id"] == "ws-placeholder"


@pytest.mark.asyncio
async def test_another_users_thread_is_refused_before_any_model_decision():
    with _send_stubs(owner_id="usr-other-002", stored_model="m-pin") as m:
        resp = await _send()

    assert resp.status_code == 403
    m["turn_model"].assert_not_awaited()
    m["resolve"].assert_not_awaited()


# ---------------------------------------------------------------------------
# The thread row only keeps a model once the turn is admitted
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "named_model, remembers", [(Pick("m-a", seen="m-pin"), True), (None, False)]
)
@pytest.mark.asyncio
async def test_foreground_send_keeps_only_a_named_model(named_model, remembers):
    picks = ThreadPicks(model=named_model)
    with patch("src.server.handlers.chat.thread_picks.remember_picks") as remember:
        await picks.after_admission("t-1", USER, "ws-1")

    if remembers:
        remember.assert_awaited_once_with("t-1", model=named_model, effort=None)
    else:
        remember.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "turn",
    [
        {"wakeup": {"v": 1, "notices": []}},
        {"origin": {"type": "automation", "id": "a-1"}},
        {"origin": {"type": "agent", "id": "cos-1", "agent": "chief_of_staff"}},
        {"query_type": "system"},
    ],
    ids=["a-wakeup", "an-automation", "a-chief-of-staff-hand-off", "a-report-back"],
)
async def test_a_turn_nobody_started_runs_on_the_setup_token_the_user_stored(turn):
    from src.server.services.llm.claude_code import Admitted

    with (
        _send_stubs(owner_id=USER, stored_model="m-pin", turn_model="m-pin") as m,
        patch(f"{THREADS_MOD}._get_service_token", return_value="svc-token"),
    ):
        m["resolve"].return_value.claude_code_admitted = Admitted("stored_token", "stored_token")
        resp = await _send(headers={"X-Service-Token": "svc-token"}, tuning=turn)

    assert resp.status_code == 200
    m["astream"].assert_called_once()
