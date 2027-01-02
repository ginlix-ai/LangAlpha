"""The ChatGPT subscription can live on another computer than the workspace."""

import json
import os
import time
from contextlib import asynccontextmanager, nullcontext
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call
from uuid import uuid4

import httpx2
import pytest
from fastapi import HTTPException

from src.server.models.chatgpt_relay import Change
from src.server.services import chatgpt_relay as relay
from src.server.services.chatgpt_relay import runner, transport
from src.server.services.llm.clients import resolve_oauth_llm_client


def assert_no_fallback(model):
    from harness.agent.middleware.model_resilience import ModelResilienceMiddleware

    middleware = ModelResilienceMiddleware(primary_name="chatgpt")
    assert middleware._on_its_payer(model, [("server", MagicMock())]) == []


@pytest.fixture
def selection():
    return relay.Selection(computer_id=uuid4(), account_id="e" * 64)


@pytest.mark.asyncio
async def test_an_own_machine_is_required_even_if_an_id_is_known(
    monkeypatch, selection
):
    monkeypatch.setattr(relay.settings, "chatgpt_relay_enabled", lambda: True)
    for computer in (
        None,
        {"user_id": "other", "kind": "ssh"},
        {"user_id": "user", "kind": "docker"},
    ):
        monkeypatch.setattr(relay, "get_computer", AsyncMock(return_value=computer))
        with pytest.raises(HTTPException) as exc:
            async with relay.channel("user", selection.computer_id):
                pytest.fail("dialed an unowned computer")
        assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_do_not_fallback_when_a_hosted_deployment_disables_the_relay(
    monkeypatch, selection
):
    monkeypatch.setattr(relay.settings, "multi_user", lambda: True)
    monkeypatch.delenv("CHATGPT_RELAY_ENABLED", raising=False)
    with pytest.raises(HTTPException) as exc:
        async with relay.channel("user", selection.computer_id):
            pytest.fail("dialed a disabled computer")
    assert exc.value.status_code == 403


@pytest.mark.asyncio
@pytest.mark.parametrize("custom", [False, True])
async def test_sdk_streams_only_through_the_picked_computer(
    monkeypatch, selection, custom
):
    opened = []
    process = MagicMock()
    process.stdout.readline = AsyncMock(return_value=b"200\n")
    process.stdout.read = AsyncMock(
        side_effect=[
            b'data: {"type":"response.output_text.delta","delta":"one"}\n\n',
            b'data: {"type":"response.completed","response":{"id":"resp_1","output":[]}}\n\n',
            b"",
        ]
    )
    process.stdin.drain = AsyncMock()
    process.wait_closed = AsyncMock()
    process.exit_status = 0

    @asynccontextmanager
    async def hold(wait):
        yield SimpleNamespace(start=AsyncMock(return_value=process))

    @asynccontextmanager
    async def channel(user, cid):
        opened.append((user, cid))
        yield SimpleNamespace(cli_hold=hold), {"provider_ref": cid.hex}

    monkeypatch.setattr(transport, "channel", channel)
    model = await resolve_oauth_llm_client(
        "user",
        "gpt-6-luna-oauth",
        speed="fast" if custom else "standard",
        model_pref={relay.KEY: selection.model_dump(mode="json")},
        custom_entry={
            "name": "listed",
            "model_id": "gpt-6-luna",
            "provider": "codex-oauth",
        }
        if custom
        else None,
    )
    assert_no_fallback(model)
    from src.llms.api_call import maybe_disable_streaming

    maybe_disable_streaming(model)
    assert model.streaming
    body = model._get_request_payload(
        [("system", "rules"), ("user", "hello")],
        tools=[
            {"type": "function", "name": "lookup", "parameters": {"type": "object"}}
        ],
    )
    stream = await model.root_async_client.responses.create(**body)
    assert [event.type async for event in stream] == [
        "response.output_text.delta",
        "response.completed",
    ]
    assert opened == [("user", selection.computer_id)]
    sent = json.loads(process.stdin.write.call_args.args[0])
    assert sent["input"][0]["type"] == "additional_tools"
    assert sent["input"][1]["role"] == "developer"
    assert sent["store"] is False and sent["stream"] is True
    if custom:
        assert sent["service_tier"] == "priority"
    assert "tools" not in sent
    process.close.assert_called_once()

    # WebFetch copies its override and runs LangChain's ainvoke, which must
    # consume the streamed output before handing the tool its answer.
    from src.tools.web.fetch import _extract_with_llm, fetch_llm_client_override
    from tests.unit.llms.responses_mock import message, response, sse, stream_events

    reply = response("resp_2", [message("msg_2", "Kiwi")])
    process.stdout.read.side_effect = [sse(stream_events(reply)).content, b""]
    token = fetch_llm_client_override.set(model)
    try:
        assert (
            await _extract_with_llm("Fresh Kiwi", "Which fruit?", "gpt-6-luna-oauth")
            == "Kiwi"
        )
    finally:
        fetch_llm_client_override.reset(token)


@pytest.mark.asyncio
async def test_offline_is_terminal_and_the_server_token_is_never_read(
    monkeypatch, selection
):
    monkeypatch.setattr(relay, "get_computer", AsyncMock(return_value=None))
    monkeypatch.setattr(relay.settings, "chatgpt_relay_enabled", lambda: True)
    client = transport.RelayTransport("user", selection)
    request = httpx2.Request("POST", "https://api.openai.com/v1/responses", json={})
    response = await client.handle_async_request(request)
    assert response.json()["error"]["code"] == "chatgpt_computer_unavailable"
    with pytest.raises(RuntimeError):
        client.handle_request(request)


def test_refresh_is_saved_before_use_and_a_changed_account_cannot_send(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(runner, "HOME", tmp_path)
    monkeypatch.setattr(runner, "SESSION", tmp_path / "session")
    runner.save(
        {
            "client_id": "client",
            "sub": "subject",
            "refresh_token": "old",
            "scope": runner.USE,
        }
    )
    calls = []

    def request(url, **kwargs):
        calls.append(url)
        assert kwargs["form"]["refresh_token"] == "old"
        return BytesIO(
            b'{"access_token":"fresh","refresh_token":"next","expires_in":3600}'
        )

    monkeypatch.setattr(runner, "request", request)
    for _ in range(2):
        with pytest.raises(ValueError, match="Changed account"):
            runner.run("other")
    assert calls == [runner.AUTH + "/oauth/token"]
    saved = json.loads(runner.SESSION.read_bytes())
    assert saved["expires_at"] > time.time() and saved["refresh_token"] == "next"
    assert runner.SESSION.stat().st_mode & 0o777 == 0o600


def test_revoked_refresh_token_keeps_only_the_registration(monkeypatch, tmp_path):
    from urllib.error import HTTPError

    monkeypatch.setattr(runner, "HOME", tmp_path)
    monkeypatch.setattr(runner, "SESSION", tmp_path / "session")
    registration = {"host": "host", "client_id": "client", "sub": "person"}
    runner.save(
        {
            **registration,
            "refresh_token": "old",
            "access_token": "stale",
            "id_token": "expired",
        }
    )

    def refused(url, **kwargs):
        raise HTTPError(url, 400, "refused", {}, BytesIO(b'{"error":"invalid_grant"}'))

    monkeypatch.setattr(runner, "request", refused)
    with pytest.raises(runner.LoginRequired):
        runner.run("check")
    assert json.loads(runner.SESSION.read_bytes()) == registration


@pytest.mark.asyncio
async def test_disabled_computer_can_be_deselected_without_contacting_it(
    monkeypatch, selection
):
    from src.server.app.oauth import use_chatgpt_server

    save = AsyncMock()
    monkeypatch.setattr(relay, "use_server", save)
    monkeypatch.setattr(relay.settings, "chatgpt_relay_enabled", lambda: False)
    assert await use_chatgpt_server(
        "user", selection.computer_id, selection.account_id
    ) == {"success": True}
    save.assert_awaited_once_with(
        "user", selection.computer_id, selection.account_id, None
    )


@pytest.fixture
def active_connection(monkeypatch, selection):
    from src.server.app import oauth

    conn = object()
    row = {
        "computer_id": str(selection.computer_id),
        "relay_method": selection.method,
        "account_id": selection.account_id,
    }
    current = AsyncMock(return_value=row)

    async def snapshot(*args, **kwargs):
        stored = await current(*args, **kwargs)
        return stored, stored.get("revision") if stored else None

    row["revision"] = "a" * 32
    monkeypatch.setattr(oauth, "connection_change", lambda *_: nullcontext(conn))
    monkeypatch.setattr(relay, "try_relay_change", lambda *_, **kw: nullcontext(conn))
    monkeypatch.setattr(relay, "invalidate_oauth_active_cache", AsyncMock())
    for module in (oauth, relay):
        monkeypatch.setattr(module, "get_oauth_connection", current)
        monkeypatch.setattr(module, "get_oauth_snapshot", snapshot)
    monkeypatch.setattr(
        relay,
        "channel",
        lambda *_, **kw: nullcontext(
            (None, {"provider_ref": selection.computer_id.hex})
        ),
    )
    monkeypatch.setattr(oauth, "require_policy", AsyncMock(return_value=MagicMock()))
    return current, conn


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["logout", "disconnect"])
async def test_switch_routes_before_removing_either_sign_in(
    active_connection, selection, action
):
    from src.server.app import oauth

    current, conn = active_connection
    with pytest.raises(relay.OAuthRefusal) as exc:
        if action == "logout":
            change = Change(computer_id=selection.computer_id, action="logout")
            await oauth.change_chatgpt_computer("user", change)
        else:
            await oauth.oauth_disconnect("codex", "user")
    assert exc.value.status_code == 409
    assert exc.value.error["code"] == "computer_in_use"
    assert current.await_args.kwargs["conn"] is conn


@pytest.mark.asyncio
@pytest.mark.parametrize("custom", [False, True])
async def test_codex_uses_existing_client_and_preserves_large_request_and_limit_headers(
    monkeypatch, selection, custom
):
    import openai
    import zstandard

    from src.llms.extension.codex import ChatCodexOpenAI

    local = selection.model_copy(update={"method": "codex"})
    observe = AsyncMock()
    monkeypatch.setattr(transport, "observe_plan", observe)
    process = MagicMock()
    process.stdout.readline = AsyncMock(
        return_value=b'[429, {"x-codex-primary-used-percent":"100","x-codex-plan-type":"pro","set-cookie":"private"}]\n'
    )
    process.stdout.read = AsyncMock(
        side_effect=[b'{"error":{"code":"usage_limit_reached"}}', b""]
    )
    process.stdin.drain = AsyncMock()
    process.wait_closed = AsyncMock()
    process.exit_status = 0
    start = AsyncMock(return_value=process)

    @asynccontextmanager
    async def hold(wait):
        yield SimpleNamespace(start=start)

    @asynccontextmanager
    async def channel(user, cid):
        assert (user, cid) == ("user", local.computer_id)
        yield SimpleNamespace(cli_hold=hold), {"provider_ref": cid.hex}

    monkeypatch.setattr(transport, "channel", channel)
    model = await resolve_oauth_llm_client(
        "user",
        "gpt-6-luna-oauth",
        speed="fast" if custom else "standard",
        cache_key="relay-thread",
        model_pref={relay.KEY: local.model_dump(mode="json")},
        custom_entry={
            "name": "listed",
            "model_id": "gpt-6-luna",
            "provider": "codex-oauth",
        }
        if custom
        else None,
    )
    assert type(model) is ChatCodexOpenAI
    assert_no_fallback(model)
    from src.llms.api_call import maybe_disable_streaming

    maybe_disable_streaming(model)
    assert model.streaming
    body = model._get_request_payload(
        [("system", "rules"), ("user", "a" * 600000)],
        tools=[
            {"type": "function", "name": "lookup", "parameters": {"type": "object"}}
        ],
    )
    with pytest.raises(openai.RateLimitError) as exc:
        await model.root_async_client.responses.create(
            **body, extra_headers={"x-test": "private"}
        )
    assert exc.value.response.headers["x-codex-primary-used-percent"] == "100"
    assert "set-cookie" not in exc.value.response.headers
    start.assert_awaited_once()
    observe.assert_awaited_once_with("user", local, "pro")
    assert "codex/runner.pyz responses" in start.await_args.args[0]
    meta, sent = (
        json.loads(process.stdin.write.call_args_list[0].args[0]),
        process.stdin.write.call_args_list[1].args[0],
    )
    assert "authorization" not in meta and "x-test" not in meta
    assert meta["session-id"] and meta["content-encoding"] == "zstd"
    payload = json.loads(zstandard.decompress(sent))
    if custom:
        assert payload["service_tier"] == "priority"
    assert payload["tools"][0]["name"] == "lookup"
    assert payload["input"][0]["role"] == "developer"


@pytest.mark.asyncio
async def test_two_methods_on_same_host_have_independent_sign_out(
    monkeypatch, selection, active_connection
):
    from src.server.app import oauth

    run = AsyncMock(return_value=SimpleNamespace(exit_code=0))
    monkeypatch.setattr(relay, "_run", run)
    save = AsyncMock()
    monkeypatch.setattr(relay, "upsert_user_preferences", save)
    monkeypatch.setattr(relay, "_changed", AsyncMock())
    change = Change(computer_id=selection.computer_id, method="codex", action="logout")
    assert await oauth.change_chatgpt_computer("user", change) == {"removed": True}
    assert "codex/runner.pyz logout" in run.await_args.args[1]
    assert set(save.await_args.kwargs["model_preference"]) == {"chatgpt_relay_revision"}


def test_old_computer_selections_keep_official_login(selection):
    assert (
        relay.Selection(
            computer_id=selection.computer_id, account_id=selection.account_id
        ).method
        == "official"
    )


@pytest.mark.asyncio
async def test_codex_session_refresh_is_local_and_never_switches_accounts(
    tmp_path, monkeypatch
):
    from datetime import datetime, timedelta, timezone

    from src.server.services.chatgpt_relay import codex_runner
    from src.server.services.oauth_protocol import TokenSet

    monkeypatch.setattr(codex_runner, "HOME", tmp_path)
    monkeypatch.setattr(codex_runner, "SESSION", tmp_path / "session.json")
    now = datetime.now(timezone.utc)
    expired = TokenSet(
        "expired", "first", now, account_id="account", subject="user", plan_type="plus"
    )
    fresh = TokenSet(
        "new",
        "next",
        now + timedelta(hours=1),
        account_id="account",
        subject="user",
        plan_type="plus",
    )
    refresh = AsyncMock(return_value=fresh)
    monkeypatch.setattr(codex_runner.codex_oauth, "refresh_tokens", refresh)
    codex_runner.save(expired)
    with pytest.raises(ValueError, match="Changed account"):
        await codex_runner.current("another")
    refresh.assert_not_awaited()
    for _ in range(2):
        assert await codex_runner.current(codex_runner.identity(expired)) == fresh
    refresh.assert_awaited_once_with("first")
    from dataclasses import replace

    other_member = replace(fresh, subject="other")
    with pytest.raises(ValueError, match="Changed account"):
        await codex_runner.current(codex_runner.identity(other_member))
    with pytest.raises(ValueError, match="subject"):
        codex_runner.save(replace(fresh, subject=None))
    codex_runner.expire_refused(expired)
    assert await codex_runner.current(codex_runner.identity(fresh)) == fresh
    refresh.assert_awaited_once_with("first")
    codex_runner.expire_refused(fresh)
    assert await codex_runner.current(codex_runner.identity(fresh)) == fresh
    refresh.assert_awaited_with("next")
    assert codex_runner.SESSION.stat().st_mode & 0o777 == 0o600
    monkeypatch.setattr(codex_runner, "login", AsyncMock(return_value=other_member))
    with pytest.raises(codex_runner.AccountChanged):
        await codex_runner.run("login")
    with pytest.raises(codex_runner.AccountChanged):
        await codex_runner.run("logout", codex_runner.identity(other_member))
    assert await codex_runner.current(codex_runner.identity(fresh)) == fresh
    await codex_runner.run("logout", codex_runner.identity(fresh))
    assert not codex_runner.SESSION.exists()
    await codex_runner.run("login")
    assert (
        await codex_runner.current(codex_runner.identity(other_member)) == other_member
    )


@pytest.mark.asyncio
async def test_codex_and_official_catalogs_on_same_machine_are_separate(
    monkeypatch, selection
):
    from src.server.services.llm.provider_models import service

    selected = AsyncMock(return_value=selection)
    models = AsyncMock(
        return_value=[
            {"slug": "gpt-6-luna", "visibility": "list", "supported_in_api": True}
        ]
    )
    monkeypatch.setattr(relay, "selected", selected)
    monkeypatch.setattr(relay, "models", models)
    monkeypatch.setattr(service, "_cache_read", AsyncMock(return_value=None))
    write = AsyncMock()
    monkeypatch.setattr(service, "_cache_write", write)
    await service.available_models("user", "codex-oauth")
    selected.return_value = selection.model_copy(update={"method": "codex"})
    await service.available_models("user", "codex-oauth")
    assert (
        write.await_args_list[0].args[2]["fingerprint"]
        != write.await_args_list[1].args[2]["fingerprint"]
    )


def test_prepared_codex_application_contains_the_shared_device_flow(tmp_path):
    import base64
    import subprocess
    import sys

    folder = tmp_path / "codex"
    folder.mkdir()
    package = folder / "runner.pyz"
    package.write_bytes(base64.b64decode(relay.codex_bundle()))
    # The remote interpreter has no server packages on its import path.
    subprocess.run(
        [sys.executable, "-IB", str(package), "logout"],
        cwd=tmp_path,
        check=True,
        timeout=10,
    )
    assert (folder / "lock").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "code,reason",
    [
        ("computer_unreachable", "unreachable"),
        ("relay_unavailable", "unreachable"),
        ("relay_account_changed", "needs_reauth"),
        ("relay_login_required", "needs_reauth"),
        ("relay_setup_failed", "needs_reauth"),
    ],
)
async def test_catalog_refusal_uses_manifest_without_touching_server_login(
    monkeypatch, selection, code, reason
):
    from src.server.services.llm.provider_models import service

    monkeypatch.setattr(relay, "selected", AsyncMock(return_value=selection))
    monkeypatch.setattr(
        relay, "models", AsyncMock(side_effect=relay.OAuthRefusal(409, code, "Failed"))
    )
    monkeypatch.setattr(service, "_cache_read", AsyncMock(return_value=None))
    expire = AsyncMock()
    monkeypatch.setattr(service, "_expire_refused_token", expire)
    result = await service.available_models("user", "codex-oauth")
    assert result["status"] == "fallback" and result["reason"] == reason
    expire.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("unchanged", [True, False])
async def test_plan_refresh_depends_on_the_connection_still_being_current(
    monkeypatch, selection, active_connection, unchanged
):
    chosen = selection.model_copy(update={"method": "codex", "plan_type": "plus"})
    account = relay.Account(
        account_id=chosen.account_id, plan_type="pro", models=["gpt-6-luna"]
    )
    monkeypatch.setattr(relay, "check", AsyncMock(return_value=account))
    update = AsyncMock(return_value=unchanged)
    invalidate = AsyncMock()
    monkeypatch.setattr(relay, "update_relay_plan", update)
    monkeypatch.setattr(relay, "invalidate_user_prefs_cache", invalidate)
    await relay.models("user", chosen)
    update.assert_awaited_once_with(
        "user", {**chosen.model_dump(mode="json"), "plan_type": "plus"}, "pro"
    )
    assert invalidate.await_count == int(unchanged)


@pytest.mark.asyncio
async def test_switch_invalidates_preferences_after_committing(
    monkeypatch, active_connection, selection
):
    events = []

    @asynccontextmanager
    async def changing(*args, **kwargs):
        yield "connection"
        events.append("commit")

    async def invalidate(user):
        events.append("invalidate")

    monkeypatch.setattr(relay, "try_relay_change", changing)
    monkeypatch.setattr(relay, "invalidate_user_prefs_cache", invalidate)
    monkeypatch.setattr(relay, "_store", AsyncMock())
    monkeypatch.setattr(
        "src.server.services.oauth_health.connection_changed", AsyncMock()
    )
    with pytest.raises(relay.OAuthRefusal, match="changed"):
        await relay.use_server("user", uuid4(), selection.account_id, "a" * 32)
    with pytest.raises(relay.OAuthRefusal, match="changed"):
        await relay.use_server("user", selection.computer_id, "a" * 64, "a" * 32)
    with pytest.raises(relay.OAuthRefusal, match="changed"):
        await relay.use_server(
            "user", selection.computer_id, selection.account_id, "b" * 32
        )
    relay._store.assert_not_called()
    await relay.use_server(
        "user", selection.computer_id, selection.account_id, "a" * 32
    )
    assert events == ["commit", "invalidate"]


@pytest.mark.asyncio
@pytest.mark.parametrize("later", ["logout", "login"])
async def test_pending_codex_login_cannot_overwrite_newer_choice(
    tmp_path, monkeypatch, later
):
    from datetime import datetime, timedelta, timezone
    from src.server.services.chatgpt_relay import codex_runner as runner
    from src.server.services.oauth_protocol import TokenSet

    monkeypatch.setattr(runner, "HOME", tmp_path)
    monkeypatch.setattr(runner, "SESSION", tmp_path / "session.json")
    expires = datetime.now(timezone.utc) + timedelta(hours=1)
    first = TokenSet("first", "r1", expires, account_id="team", subject="member1")
    second = TokenSet("second", "r2", expires, account_id="team", subject="member2")

    async def approve_old():
        monkeypatch.setattr(runner, "login", AsyncMock(return_value=second))
        await runner.run(later)
        return first

    monkeypatch.setattr(runner, "login", approve_old)
    with pytest.raises(ValueError, match="superseded"):
        await runner.run("login")
    if later == "logout":
        assert not runner.SESSION.exists()
    else:
        assert await runner.current(runner.identity(second)) == second
        with pytest.raises(ValueError, match="Changed account"):
            await runner.current(runner.identity(first))


@pytest.mark.asyncio
async def test_restricted_user_can_remove_only_the_confirmed_connection(
    monkeypatch, selection, active_connection
):
    from src.server.app import oauth

    current, conn = active_connection
    oauth.require_policy.side_effect = AssertionError(
        "Removal needs no permission to connect"
    )
    run = AsyncMock(return_value=SimpleNamespace(exit_code=0, stderr=""))
    store, changed = AsyncMock(), AsyncMock()
    monkeypatch.setattr(relay, "_run", run)
    monkeypatch.setattr(relay, "_store", store)
    monkeypatch.setattr(relay, "_changed", changed)
    change = Change(
        computer_id=selection.computer_id,
        action="remove",
        expected_account=selection.account_id,
        expected_revision="a" * 32,
    )
    with pytest.raises(relay.OAuthRefusal, match="changed"):
        await oauth.change_chatgpt_computer(
            "user", change.model_copy(update={"expected_revision": "b" * 32})
        )
    with pytest.raises(relay.OAuthRefusal, match="changed"):
        await oauth.change_chatgpt_computer(
            "user", change.model_copy(update={"method": "codex"})
        )
    with pytest.raises(relay.OAuthRefusal, match="changed"):
        await oauth.change_chatgpt_computer(
            "user", change.model_copy(update={"expected_account": "b" * 64})
        )
    run.assert_not_called()
    store.assert_not_called()
    assert await oauth.change_chatgpt_computer("user", change) == {"revoked": True}
    assert current.await_args.kwargs["conn"] is conn
    assert store.await_args_list == [
        call("user", {}, conn),
        call("user", {relay.KEY: None}, conn),
    ]
    changed.assert_awaited_once_with("user")


@pytest.mark.asyncio
async def test_stalled_stream_counts_as_cut_and_terminates_the_runner(monkeypatch):
    import asyncio
    from contextlib import AsyncExitStack
    from src.llms.error_classification import UnfinishedReplyError, is_cut_stream

    process = MagicMock(exit_status=None)

    async def stalled(size):
        await asyncio.Event().wait()

    process.stdout.read = stalled
    process.wait_closed = AsyncMock()
    stack = AsyncExitStack()
    stack.push_async_callback(transport._stop, process)
    body = transport._Body(stack, process)
    monkeypatch.setattr(transport, "STREAM_CHUNK_TIMEOUT_S", 0.01)
    with pytest.raises(UnfinishedReplyError) as error:
        await anext(body.__aiter__())
    assert is_cut_stream(error.value)
    await body.aclose()
    process.terminate.assert_called_once()
    process.kill.assert_called_once()
    process.close.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "observed", [{}, {"expected_revision": None}, {"expected_revision": "b" * 32}]
)
async def test_late_desktop_approval_preserves_the_newer_route(
    monkeypatch, active_connection, selection, observed
):
    current, conn = active_connection
    # Another tab chose a computer, or switched away and back to the same one.
    check = AsyncMock()
    monkeypatch.setattr(relay, "check", check)
    with pytest.raises(relay.OAuthRefusal) as exc:
        await relay.manage(
            "user",
            Change(
                computer_id=uuid4(),
                action="select",
                expected_account=selection.account_id,
                **observed,
            ),
        )
    assert exc.value.error["code"] == "connection_changed"
    assert current.await_args.kwargs["conn"] is conn
    check.assert_not_awaited()


@pytest.mark.asyncio
async def test_slow_check_releases_pool_and_cannot_commit_after_logout(
    monkeypatch, active_connection, selection
):
    current, conn = active_connection
    locked = False

    @asynccontextmanager
    async def writer(*args, **kwargs):
        nonlocal locked
        assert not locked
        locked = True
        try:
            yield conn
        finally:
            locked = False

    async def check(*args):
        assert not locked
        # Another worker finished signing out while the list was in flight.
        current.return_value["revision"] = "b" * 32
        return relay.Account(account_id=selection.account_id, models=[])

    monkeypatch.setattr(relay, "try_relay_change", writer)
    monkeypatch.setattr(relay, "check", check)
    store = AsyncMock()
    monkeypatch.setattr(relay, "_store", store)
    with pytest.raises(relay.OAuthRefusal) as exc:
        await relay.manage(
            "user",
            Change(computer_id=uuid4(), action="select", expected_revision="a" * 32),
        )
    assert exc.value.error["code"] == "connection_changed"
    assert current.await_args.kwargs["conn"] is conn
    store.assert_not_awaited()


@pytest.mark.asyncio
async def test_desktop_select_requires_the_approved_account(
    monkeypatch, active_connection, selection
):
    store = AsyncMock()
    monkeypatch.setattr(relay, "_store", store)
    monkeypatch.setattr(
        relay,
        "check",
        AsyncMock(return_value=relay.Account(account_id="f" * 64, models=[])),
    )
    with pytest.raises(HTTPException) as error:
        await relay.manage(
            "user",
            Change(
                computer_id=selection.computer_id,
                action="select",
                expected_revision="a" * 32,
                expected_account=selection.account_id,
            ),
        )
    assert error.value.status_code == 409
    store.assert_not_awaited()


def test_official_login_explains_account_mismatch_after_logout(
    monkeypatch, tmp_path, capsys
):
    from io import StringIO

    import jwt

    monkeypatch.setattr(runner, "HOME", tmp_path)
    monkeypatch.setattr(runner, "SESSION", tmp_path / "session.json")
    registration = {"host": "host", "client_id": "client", "sub": "original"}
    runner.save({**registration, "access_token": "old"})
    runner.run("logout")
    monkeypatch.setattr(runner.sys, "argv", ["runner.py", "login", "App", "--desktop"])
    monkeypatch.setattr(
        runner.sys, "stdin", StringIO('{"state":"state","code":"test"}')
    )
    monkeypatch.setattr(runner.secrets, "token_urlsafe", lambda _: "state")
    monkeypatch.setattr(
        runner, "exchange", lambda session, **kw: session.update(id_token="new")
    )
    monkeypatch.setattr(jwt, "PyJWKClient", MagicMock())
    monkeypatch.setattr(
        jwt, "decode", lambda *a, **kw: {"nonce": "state", "sub": "other"}
    )

    with pytest.raises(SystemExit) as exc:
        runner.run("login")
    assert exc.value.code == 4
    assert "original account" in capsys.readouterr().err
    assert json.loads(runner.SESSION.read_bytes()) == registration


def test_official_logout_supersedes_browser_approval(monkeypatch, tmp_path):
    monkeypatch.setattr(runner, "HOME", tmp_path)
    monkeypatch.setattr(runner, "SESSION", tmp_path / "session.json")
    monkeypatch.setattr(runner.sys, "argv", ["runner.py", "login", "App", "--desktop"])

    def approve(session, name, desktop):
        assert desktop
        runner.run("logout")
        session.update(client_id="old", sub="member", access_token="obsolete")

    monkeypatch.setattr(runner, "login", approve)
    with pytest.raises(ValueError, match="superseded"):
        runner.run("login")
    assert "access_token" not in json.loads(runner.SESSION.read_text())


@pytest.mark.parametrize("cancel", [True, False])
def test_desktop_stays_open_until_official_exchange_finishes(
    monkeypatch, tmp_path, capsys, cancel
):
    monkeypatch.setattr(runner, "HOME", tmp_path)
    monkeypatch.setattr(runner, "SESSION", tmp_path / "session.json")
    monkeypatch.setattr(runner.sys, "argv", ["runner.py", "login", "App", "--desktop"])
    signed_in = {"client_id": "client", "sub": "member", "access_token": "private"}
    read, write = os.pipe()
    with os.fdopen(read) as stdin, os.fdopen(write, "w") as desktop:
        monkeypatch.setattr(runner.sys, "stdin", stdin)

        def exchange(session, *_):
            assert stdin.readline() == "callback\n"
            if cancel:
                desktop.close()
            session.update(signed_in)

        monkeypatch.setattr(runner, "login", exchange)
        print("callback", file=desktop, flush=True)
        if cancel:
            with pytest.raises(ValueError, match="cancelled"):
                runner.run("login")
            assert not runner.SESSION.exists()
            assert not capsys.readouterr().out
        else:
            runner.run("login")
            assert json.loads(capsys.readouterr().out) == {
                "account": runner.account_id(signed_in)
            }
            assert json.loads(runner.SESSION.read_text()) == signed_in


@pytest.mark.asyncio
async def test_policy_blocks_using_an_existing_computer_before_ssh(
    monkeypatch, selection
):
    from src.server.services import account
    from src.server.services.workspace_manager import WorkspaceManager

    monkeypatch.setattr(relay.settings, "chatgpt_relay_enabled", lambda: True)
    computer = {"kind": "ssh", "user_id": "user"}
    monkeypatch.setattr(relay, "get_computer", AsyncMock(return_value=computer))
    policy = AsyncMock(side_effect=HTTPException(403))
    monkeypatch.setattr(account, "refuse_machine_use", policy)
    manager = MagicMock()
    monkeypatch.setattr(WorkspaceManager, "get_instance", manager)
    with pytest.raises(HTTPException) as exc:
        await relay.models("user", selection)
    assert exc.value.status_code == 403
    policy.assert_awaited_once_with("ssh", "user")
    manager.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "new_route",
    [None, {"computer_id": "other", "relay_method": "codex", "revision": "b" * 32}],
)
async def test_a_slow_dial_cannot_overwrite_a_newer_route(
    monkeypatch, active_connection, selection, new_route
):
    import asyncio

    current, _ = active_connection
    started, resume = asyncio.Event(), asyncio.Event()

    @asynccontextmanager
    async def dial(*args, **kwargs):
        started.set()
        await resume.wait()
        yield None, {}

    monkeypatch.setattr(relay, "channel", dial)
    store = AsyncMock()
    monkeypatch.setattr(relay, "_store", store)
    old = asyncio.create_task(
        relay.manage(
            "user",
            Change(computer_id=uuid4(), action="select", expected_revision="a" * 32),
        )
    )
    await asyncio.wait_for(started.wait(), 2)
    current.return_value = new_route
    resume.set()
    with pytest.raises(relay.OAuthRefusal, match="changed"):
        await old
    store.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["prepare", "remove", "logout"])
async def test_lost_channel_never_confirms_a_change(
    monkeypatch, active_connection, selection, action
):
    _, conn = active_connection

    async def lost_reply(*args, **kwargs):
        if action != "prepare":
            store.assert_awaited_once_with("user", {}, conn)
        return SimpleNamespace(exit_code=None)

    run = AsyncMock(side_effect=lost_reply)
    monkeypatch.setattr(relay, "_run", run)
    monkeypatch.setattr(relay, "setup", lambda *_: ("folder", "script"))
    store = AsyncMock()
    monkeypatch.setattr(relay, "_store", store)
    with pytest.raises(relay.OAuthRefusal):
        await relay.manage(
            "user",
            Change(
                computer_id=selection.computer_id,
                action=action,
                method="codex" if action == "logout" else "official",
                expected_revision="a" * 32,
                expected_account=selection.account_id,
            ),
        )
    run.assert_awaited_once()
    if action != "prepare":
        assert run.await_args.kwargs["long"]
        store.assert_awaited_once_with("user", {}, conn)
    else:
        store.assert_not_called()


@pytest.mark.asyncio
async def test_selection_cannot_probe_an_account_during_logout(
    monkeypatch, active_connection
):
    monkeypatch.setattr(relay, "try_relay_change", lambda *_, **kw: nullcontext(None))
    check = AsyncMock()
    monkeypatch.setattr(relay, "check", check)
    with pytest.raises(relay.OAuthRefusal) as exc:
        await relay.manage(
            "user",
            Change(computer_id=uuid4(), action="select", expected_revision="a" * 32),
        )
    assert exc.value.status_code == 409
    check.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "code, reason",
    [
        (1, "relay_unavailable"),
        (None, "relay_unavailable"),
        (3, "relay_login_required"),
        (2, "relay_setup_failed"),
        (127, "relay_setup_failed"),
    ],
)
async def test_model_list_outage_is_not_a_sign_out(monkeypatch, code, reason):
    monkeypatch.setattr(
        relay, "_run", AsyncMock(return_value=SimpleNamespace(exit_code=code))
    )
    monkeypatch.setattr(relay, "command", lambda *_: "")
    with pytest.raises(relay.OAuthRefusal) as exc:
        await relay.check(None, {})
    assert exc.value.error["code"] == reason


@pytest.mark.asyncio
async def test_disabled_relay_stays_visible_only_for_disconnect(
    monkeypatch, active_connection
):
    from src.server.app import oauth

    monkeypatch.setattr(relay.settings, "chatgpt_relay_enabled", lambda: False)
    status = await oauth.oauth_status("codex", "user")
    assert status.computer_id and status.connected and status.state == "disconnected"
    assert status.relay_revision == "a" * 32


@pytest.mark.asyncio
async def test_returning_to_server_without_a_login_keeps_the_revision(monkeypatch):
    from src.server.app import oauth

    monkeypatch.setattr(
        oauth, "get_oauth_snapshot", AsyncMock(return_value=(None, "a" * 32))
    )
    status = await oauth.oauth_status("codex", "user")
    assert not status.connected and status.relay_revision == "a" * 32


@pytest.mark.asyncio
async def test_server_sign_in_is_independent_of_choosing_a_computer(active_connection):
    current, conn = active_connection
    current.return_value = {"account_id": "server"}
    assert await relay._require_revision("user", None, conn) == {"account_id": "server"}


@pytest.mark.asyncio
async def test_unreadable_session_can_be_repaired_by_signing_in(monkeypatch, tmp_path):
    from datetime import datetime, timedelta, timezone
    from src.server.services.chatgpt_relay import codex_runner
    from src.server.services.oauth_protocol import TokenSet

    session = tmp_path / "session.json"
    for module in (runner, codex_runner):
        monkeypatch.setattr(module, "HOME", tmp_path)
        monkeypatch.setattr(module, "SESSION", session)
    session.write_text("{")
    with pytest.raises(runner.LoginRequired):
        runner.run("check")
    with pytest.raises(codex_runner.LoginRequired):
        await codex_runner.current(None)
    approved = TokenSet(
        "new",
        "refresh",
        datetime.now(timezone.utc) + timedelta(hours=1),
        account_id="team",
        subject="member",
    )
    monkeypatch.setattr(codex_runner, "login", AsyncMock(return_value=approved))
    await codex_runner.run("login")
    assert await codex_runner.current(None) == approved


@pytest.mark.asyncio
async def test_computer_policy_is_distinct_from_offline(monkeypatch, selection):
    from src.server.services.policy import PolicyDenied

    def refuse(*args):
        raise PolicyDenied(status_code=403, detail={"message": "Disallowed"})

    monkeypatch.setattr(transport, "channel", refuse)
    response = await transport.RelayTransport("user", selection).handle_async_request(
        httpx2.Request("POST", "https://api.openai.com/v1/responses")
    )
    assert response.status_code == 403
    assert response.json()["error"]["code"] == "chatgpt_computer_policy"


@pytest.mark.parametrize("chain", [False, True])
def test_official_history_is_serialized_without_response_storage(chain):
    from langchain_core.messages import AIMessage, HumanMessage
    from src.llms.extension.codex import ChatGPTPlan

    model = ChatGPTPlan(
        api_key="local",
        model="gpt-6-luna",
        use_responses_api=True,
        use_previous_response_id=chain,
    )
    body = model._get_request_payload(
        [
            HumanMessage("remember kiwi"),
            AIMessage(
                content=[
                    {
                        "type": "reasoning",
                        "id": "rs_a",
                        "summary": [{"type": "summary_text", "text": "summary"}],
                    },
                    {"type": "text", "text": "ok", "id": "msg_a"},
                ],
                response_metadata={"id": "resp_a"},
            ),
            HumanMessage("what fruit?"),
        ],
        store=True,
    )
    assert body["store"] is False and "previous_response_id" not in body
    assert [item["role"] for item in body["input"]] == ["user", "assistant", "user"]
    assert "id" not in body["input"][1]


@pytest.mark.parametrize("path", ["/models", "/responses"])
@pytest.mark.parametrize("new_login", [False, True])
def test_official_refusal_expires_only_the_refused_token(
    monkeypatch, tmp_path, path, new_login
):
    from urllib.error import HTTPError

    monkeypatch.setattr(runner, "HOME", tmp_path)
    monkeypatch.setattr(runner, "SESSION", tmp_path / "session")
    saved = {
        "access_token": "new" if new_login else "old",
        "expires_at": time.time() + 3600,
    }
    runner.save(saved)
    error = HTTPError("url", 401, "Unauthorized", {}, BytesIO())
    monkeypatch.setattr(runner, "request", MagicMock(side_effect=error))
    with pytest.raises(HTTPError):
        runner.api_request(path, "old")
    current = json.loads(runner.SESSION.read_bytes())
    assert current == (saved if new_login else {**saved, "expires_at": 0})
