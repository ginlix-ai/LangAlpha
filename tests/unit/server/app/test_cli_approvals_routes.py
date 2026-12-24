"""The routes around the user's OK for what a computer's ``la`` asks.

The app's own routes (``app.cli_approvals``) list and answer requests, for a
person only. Every route a computer's token may act through only once the
user approves calls its surface in ``dependencies.cli_approval`` once, which
these pin on the real routers, with the surface replaced by one that stops
the request, so a route that drops its gate fails here. A delete route that
forgets it is refused by ``require_scopes`` itself (``gated``), and the set
of gated deletes is pinned below, so a new one needs a pin of its own.
"""

from __future__ import annotations

import inspect
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient

from src.server.app import cli_approvals as approvals_app
from src.server.dependencies import cli_approval
from src.server.dependencies.principal import Principal, get_principal
from src.server.services import cli_approvals as store
from src.server.services import vault_writes
from src.server.services.cli_tokens import SCOPES
from tests.conftest import create_test_app
from tests.unit.server.access_stub import owner_access
from tests.unit.server.dependencies.reach_world import (
    AUTOMATION,
    OTHER_COMPUTER,
    OTHER_THREAD,
    OTHER_WORKSPACE,
    USER,
    ReachWorld,
    act_as_computer,
)

APPROVAL = "f6600000-0000-4000-8000-000000000001"


def _approval(approval_id: str = APPROVAL) -> store.Approval:
    now = datetime(2026, 11, 14, 12, tzinfo=UTC)
    return store.Approval(
        approval_id=approval_id,
        action="thread_delete",
        status=store.PENDING,
        computer_id=OTHER_COMPUTER,
        digest="d",
        summary={
            "target": {"id": OTHER_THREAD, "name": "Old notes"},
            "details": {},
            "requester": {"kind": "command"},
        },
        created_at=now,
        expires_at=now + timedelta(minutes=30),
    )


async def _client(app) -> AsyncClient:
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


# -- the app's routes --------------------------------------------------------------


@pytest.fixture
def approvals_api():
    return create_test_app(approvals_app.router)


@pytest.mark.asyncio
async def test_the_app_lists_what_waits_as_the_wire_shape(approvals_api, monkeypatch):
    monkeypatch.setattr(store, "pending", AsyncMock(return_value=[_approval()]))

    async with await _client(approvals_api) as c:
        resp = await c.get("/api/v1/cli/approvals")

    assert resp.status_code == 200
    assert resp.json() == {
        "approvals": [
            {
                "approval_id": APPROVAL,
                "status": "pending",
                "action": "thread_delete",
                "target": {"id": OTHER_THREAD, "name": "Old notes"},
                "details": {},
                "requester": {"kind": "command"},
                "created_at": "2026-11-14T12:00:00+00:00",
                "expires_at": "2026-11-14T12:30:00+00:00",
            }
        ]
    }


@pytest.mark.asyncio
async def test_with_redis_down_the_app_reads_an_empty_list(approvals_api, monkeypatch):
    monkeypatch.setattr(store, "pending", AsyncMock(side_effect=store.Unavailable()))

    async with await _client(approvals_api) as c:
        resp = await c.get("/api/v1/cli/approvals")

    assert resp.status_code == 200
    assert resp.json() == {"approvals": []}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("raised", "status", "kind"),
    [
        (store.Unknown(), 404, None),
        (store.AlreadyDecided(), 409, "approval_decided"),
        (store.Unavailable(), 503, "approval_unavailable"),
    ],
)
async def test_an_answer_the_store_refuses_is_answered_as_such(
    approvals_api, monkeypatch, raised, status, kind
):
    monkeypatch.setattr(store, "get", AsyncMock(return_value=_approval()))
    monkeypatch.setattr(store, "decide", AsyncMock(side_effect=raised))

    async with await _client(approvals_api) as c:
        resp = await c.post(f"/api/v1/cli/approvals/{APPROVAL}/decision", json={"approve": True})

    assert resp.status_code == status
    if kind is not None:
        assert resp.json()["detail"]["type"] == kind


@pytest.mark.asyncio
async def test_a_session_answers_as_itself(approvals_api, monkeypatch):
    monkeypatch.setattr(store, "get", AsyncMock(return_value=_approval()))
    decide = AsyncMock(return_value={"approval_id": APPROVAL, "status": "approved"})
    monkeypatch.setattr(store, "decide", decide)

    async with await _client(approvals_api) as c:
        resp = await c.post(f"/api/v1/cli/approvals/{APPROVAL}/decision", json={"approve": True})

    assert resp.status_code == 200
    decide.assert_awaited_once_with("test-user-123", APPROVAL, approve=True)


@pytest.mark.asyncio
async def test_a_computer_token_neither_lists_nor_answers(approvals_api, monkeypatch):
    decide = AsyncMock()
    monkeypatch.setattr(store, "decide", decide)
    act_as_computer(approvals_api)

    async with await _client(approvals_api) as c:
        listed = await c.get("/api/v1/cli/approvals")
        decided = await c.post(
            f"/api/v1/cli/approvals/{APPROVAL}/decision", json={"approve": True}
        )

    assert (listed.status_code, decided.status_code) == (403, 403)
    decide.assert_not_awaited()


# -- the app's answer to a request for a secret --------------------------------------


def _secret_request(status: str = store.PENDING) -> store.Approval:
    return replace(
        _approval(),
        action="secret_request",
        status=status,
        summary={
            "target": {"name": "GITHUB_TOKEN", "exists": False},
            "details": {"description": "GitHub PAT", "reason": "To push the tag"},
            "requester": {"kind": "command"},
        },
    )


@pytest.fixture
def save(monkeypatch) -> AsyncMock:
    """The vault write and what follows it (``services.vault_writes``)."""
    save = AsyncMock(return_value={"created": ["GITHUB_TOKEN"], "replaced": []})
    monkeypatch.setattr(vault_writes, "save", save)
    return save


@pytest.mark.asyncio
async def test_a_secret_answer_saves_the_requests_name_then_approves(
    approvals_api, monkeypatch, save
):
    monkeypatch.setattr(store, "get", AsyncMock(return_value=_secret_request()))
    decide = AsyncMock(return_value={"approval_id": APPROVAL, "status": "approved"})
    monkeypatch.setattr(store, "decide", decide)

    async with await _client(approvals_api) as c:
        resp = await c.post(
            f"/api/v1/cli/approvals/{APPROVAL}/secret",
            # The name is the request's: one the client sends is ignored.
            json={"value": "ghp_typed-by-the-user", "name": "OTHER"},
        )

    assert resp.status_code == 200
    assert resp.json() == {"delivered": True}
    assert "ghp_typed-by-the-user" not in resp.text
    # The dialog said "add", so nothing saved under the name meanwhile is replaced.
    save.assert_awaited_once_with(
        "test-user-123",
        {"GITHUB_TOKEN": "ghp_typed-by-the-user"},
        description="GitHub PAT",
        may_replace=(),
    )
    decide.assert_awaited_once_with("test-user-123", APPROVAL, approve=True, with_value=True)


@pytest.mark.asyncio
async def test_a_secret_answer_shown_as_a_replacement_may_replace_the_name(
    approvals_api, monkeypatch, save
):
    monkeypatch.setattr(store, "get", AsyncMock(return_value=_secret_request()))
    monkeypatch.setattr(store, "decide", AsyncMock(return_value={}))

    async with await _client(approvals_api) as c:
        resp = await c.post(
            f"/api/v1/cli/approvals/{APPROVAL}/secret", json={"value": "v", "replacing": True}
        )

    assert resp.status_code == 200
    assert save.await_args.kwargs["may_replace"] == ("GITHUB_TOKEN",)


@pytest.mark.asyncio
async def test_a_secret_saved_elsewhere_since_the_dialog_said_add_approves_nothing(
    approvals_api, monkeypatch, save
):
    from src.server.database.user_vault_secrets import SecretTaken

    monkeypatch.setattr(store, "get", AsyncMock(return_value=_secret_request()))
    save.side_effect = SecretTaken(["GITHUB_TOKEN"])
    decide = AsyncMock()
    monkeypatch.setattr(store, "decide", decide)

    async with await _client(approvals_api) as c:
        resp = await c.post(
            f"/api/v1/cli/approvals/{APPROVAL}/secret", json={"value": "v", "replacing": False}
        )

    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert (detail["type"], detail["names"]) == ("secret_taken", ["GITHUB_TOKEN"])
    assert "message" in detail
    decide.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("approval", "status", "kind"),
    [
        (None, 404, None),
        (_approval(), 400, "not_a_secret_request"),
        (_secret_request(store.APPROVED), 409, "approval_decided"),
        (_secret_request(store.REJECTED), 409, "approval_decided"),
    ],
)
async def test_a_secret_answer_to_what_does_not_wait_for_one_saves_nothing(
    approvals_api, monkeypatch, save, approval, status, kind
):
    monkeypatch.setattr(store, "get", AsyncMock(return_value=approval))
    decide = AsyncMock()
    monkeypatch.setattr(store, "decide", decide)

    async with await _client(approvals_api) as c:
        resp = await c.post(f"/api/v1/cli/approvals/{APPROVAL}/secret", json={"value": "v"})

    assert resp.status_code == status
    if kind is not None:
        assert resp.json()["detail"]["type"] == kind
    save.assert_not_awaited()
    decide.assert_not_awaited()


@pytest.fixture
def service_api(approvals_api):
    """The routes as the server's own call reaches them: the service token."""
    approvals_api.dependency_overrides[get_principal] = lambda: Principal(
        user_id="test-user-123", auth="service"
    )
    return approvals_api


@pytest.mark.asyncio
async def test_the_service_token_answers_no_request_for_a_secret(
    service_api, monkeypatch, save, caplog
):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    monkeypatch.setattr(store, "get", AsyncMock(return_value=_secret_request()))
    decide = AsyncMock()
    monkeypatch.setattr(store, "decide", decide)

    with caplog.at_level("WARNING"):
        async with await _client(service_api) as c:
            resp = await c.post(
                f"/api/v1/cli/approvals/{APPROVAL}/secret", json={"value": "planted"}
            )

    assert resp.status_code == 403
    save.assert_not_awaited()
    decide.assert_not_awaited()
    lines = [
        r.getMessage()
        for r in caplog.records
        if r.getMessage().startswith("[guard:vault.service_token]")
    ]
    assert len(lines) == 1
    assert "/api/v1/cli/approvals/{approval_id}/secret" in lines[0]
    assert "planted" not in lines[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["secret_import", "secret_delete", "secret_request"])
async def test_the_service_token_approves_no_change_to_the_vault(
    service_api, monkeypatch, action, caplog
):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    monkeypatch.setattr(store, "get", AsyncMock(return_value=replace(_approval(), action=action)))
    decide = AsyncMock()
    monkeypatch.setattr(store, "decide", decide)

    with caplog.at_level("WARNING"):
        async with await _client(service_api) as c:
            resp = await c.post(
                f"/api/v1/cli/approvals/{APPROVAL}/decision", json={"approve": True}
            )

    assert resp.status_code == 403
    decide.assert_not_awaited()
    assert any(
        r.getMessage().startswith("[guard:vault.service_token]")
        and "/api/v1/cli/approvals/{approval_id}/decision" in r.getMessage()
        for r in caplog.records
    )


@pytest.mark.asyncio
async def test_the_service_token_still_answers_what_leaves_the_vault_alone(
    service_api, monkeypatch
):
    monkeypatch.setattr(store, "get", AsyncMock(return_value=_approval()))
    decide = AsyncMock(return_value={"approval_id": APPROVAL, "status": "approved"})
    monkeypatch.setattr(store, "decide", decide)

    async with await _client(service_api) as c:
        resp = await c.post(f"/api/v1/cli/approvals/{APPROVAL}/decision", json={"approve": True})

    assert resp.status_code == 200
    decide.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_secret_saved_as_its_request_lapsed_stays_saved(
    approvals_api, monkeypatch, save
):
    monkeypatch.setattr(store, "get", AsyncMock(return_value=_secret_request()))
    monkeypatch.setattr(store, "decide", AsyncMock(side_effect=store.AlreadyDecided()))

    async with await _client(approvals_api) as c:
        resp = await c.post(f"/api/v1/cli/approvals/{APPROVAL}/secret", json={"value": "v"})

    assert resp.status_code == 200
    assert resp.json() == {"delivered": False}
    save.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_secret_answer_into_a_full_vault_approves_nothing(
    approvals_api, monkeypatch, save
):
    from src.server.database.user_vault_secrets import SecretLimitReached

    monkeypatch.setattr(store, "get", AsyncMock(return_value=_secret_request()))
    save.side_effect = SecretLimitReached(50, 1)
    decide = AsyncMock()
    monkeypatch.setattr(store, "decide", decide)

    async with await _client(approvals_api) as c:
        resp = await c.post(f"/api/v1/cli/approvals/{APPROVAL}/secret", json={"value": "v"})

    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert detail["type"] == "secret_limit"
    assert detail["remaining_slots"] == 0
    decide.assert_not_awaited()


@pytest.mark.asyncio
async def test_only_a_session_answers_with_a_secret(approvals_api, monkeypatch, save):
    get = AsyncMock(return_value=_secret_request())
    monkeypatch.setattr(store, "get", get)
    act_as_computer(approvals_api)

    async with await _client(approvals_api) as c:
        resp = await c.post(f"/api/v1/cli/approvals/{APPROVAL}/secret", json={"value": "v"})

    assert resp.status_code == 403
    get.assert_not_awaited()
    save.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_bare_yes_cannot_approve_a_request_for_a_secret(approvals_api, monkeypatch):
    async def decide(user_id, approval_id, *, approve, with_value=False):
        if approve:
            raise store.WrongAnswer(_secret_request())
        return {"approval_id": APPROVAL, "status": "rejected"}

    monkeypatch.setattr(store, "decide", decide)

    async with await _client(approvals_api) as c:
        yes = await c.post(f"/api/v1/cli/approvals/{APPROVAL}/decision", json={"approve": True})
        no = await c.post(f"/api/v1/cli/approvals/{APPROVAL}/decision", json={"approve": False})

    assert yes.status_code == 400
    assert yes.json()["detail"]["type"] == "secret_required"
    assert no.status_code == 200


# -- la vault --------------------------------------------------------------------


@pytest.fixture
def vault_api():
    from src.server.app import cli_vault

    return create_test_app(cli_vault.router)


def _as(app, principal: Principal) -> None:
    async def caller() -> Principal:
        return principal

    app.dependency_overrides[get_principal] = caller


@pytest.mark.asyncio
async def test_la_vault_lists_names_and_never_a_value(vault_api, monkeypatch):
    from src.server.app import cli_vault

    meta = [{"name": "GITHUB_TOKEN", "description": "", "created_at": "t", "updated_at": "t"}]
    monkeypatch.setattr(cli_vault, "get_user_secret_meta", AsyncMock(return_value=meta))
    act_as_computer(vault_api)

    async with await _client(vault_api) as c:
        resp = await c.get("/api/v1/cli/vault/secrets")

    assert resp.status_code == 200
    assert resp.json() == {
        "secrets": meta,
        "remaining_slots": cli_vault.MAX_SECRETS_PER_USER - 1,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("auth", ["pat", "oauth"])
@pytest.mark.parametrize("scopes", [(), SCOPES])
async def test_any_other_token_is_refused_whatever_its_scopes(
    vault_api, monkeypatch, auth, scopes
):
    # Told so before its scopes are read: no scope would let it in.
    _as(vault_api, Principal(USER, auth, scopes=scopes))
    asked = AsyncMock()
    monkeypatch.setattr(cli_approval, "secret_request", asked)

    async with await _client(vault_api) as c:
        listed = await c.get("/api/v1/cli/vault/secrets")
        requested = await c.post("/api/v1/cli/vault/secrets/GITHUB_TOKEN/request", json={})
        deleted = await c.delete("/api/v1/cli/vault/secrets/GITHUB_TOKEN")

    for resp in (listed, requested, deleted):
        assert resp.status_code == 403
        assert resp.json()["detail"]["type"] == "forbidden_for_token"
        assert "la vault runs only on a computer; manage secrets in the app" in str(
            resp.json()["detail"]["message"]
        )
    asked.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_person_in_the_app_does_not_request_a_secret(vault_api, monkeypatch):
    asked = AsyncMock()
    monkeypatch.setattr(cli_approval, "secret_request", asked)

    async with await _client(vault_api) as c:
        resp = await c.post("/api/v1/cli/vault/secrets/GITHUB_TOKEN/request", json={})

    assert resp.status_code == 403
    assert resp.json()["detail"]["type"] == "forbidden_for_token"
    asked.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_name_the_vault_would_refuse_asks_nothing(vault_api, monkeypatch):
    asked = AsyncMock()
    monkeypatch.setattr(cli_approval, "secret_request", asked)
    act_as_computer(vault_api)

    async with await _client(vault_api) as c:
        resp = await c.post("/api/v1/cli/vault/secrets/9-lives/request", json={})

    assert resp.status_code == 422
    asked.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_saved_secret_is_pushed_from_the_worker_holding_the_request(
    vault_api, monkeypatch
):
    from src.server.app import cli_vault

    monkeypatch.setattr(cli_approval, "secret_request", AsyncMock())
    push = AsyncMock()
    monkeypatch.setattr(cli_vault, "push_secrets", push)
    act_as_computer(vault_api)

    async with await _client(vault_api) as c:
        resp = await c.post(
            "/api/v1/cli/vault/secrets/GITHUB_TOKEN/request",
            json={"description": "GitHub PAT", "reason": "To push the tag"},
        )

    assert resp.status_code == 200
    assert resp.json() == {"name": "GITHUB_TOKEN"}
    push.assert_awaited_once_with(USER)


@pytest.mark.asyncio
async def test_a_delete_of_a_secret_the_user_lacks_is_not_found(vault_api, monkeypatch):
    monkeypatch.setattr(
        cli_approval,
        "secret_delete",
        AsyncMock(side_effect=HTTPException(status_code=404, detail="Secret not found")),
    )
    delete = AsyncMock(return_value=False)
    monkeypatch.setattr(vault_writes, "delete", delete)
    act_as_computer(vault_api)

    async with await _client(vault_api) as c:
        resp = await c.delete("/api/v1/cli/vault/secrets/NOPE")

    assert resp.status_code == 404
    delete.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_secret_saved_again_after_the_ok_is_not_deleted(vault_api, monkeypatch):
    from src.server.app import cli_vault

    monkeypatch.setattr(cli_vault, "get_user_secret_names", AsyncMock(return_value={"OLD_KEY"}))
    monkeypatch.setattr(cli_approval, "secret_delete", AsyncMock(return_value="t0"))
    delete = AsyncMock(return_value=False)  # the row's write is no longer t0
    monkeypatch.setattr(vault_writes, "delete", delete)
    act_as_computer(vault_api)

    async with await _client(vault_api) as c:
        resp = await c.delete("/api/v1/cli/vault/secrets/OLD_KEY")

    assert resp.status_code == 409
    assert resp.json()["detail"]["type"] == "secret_changed"
    delete.assert_awaited_once_with(USER, "OLD_KEY", written="t0")


# -- every gated route calls its gate ----------------------------------------------


@pytest.fixture
def gates(monkeypatch) -> list[str]:
    """The surfaces the request reached, each stopping it there."""
    reached: list[str] = []

    def stop(name):
        async def surface(*args, **kwargs):
            reached.append(name)
            raise HTTPException(status_code=418, detail=name)

        return surface

    for name in (
        "thread_delete",
        "workspace_delete",
        "workspace_create",
        "automation_delete",
        "computer_remove",
        "admit_turn",
        "admit_retry",
        "automation_runs",
        "secret_request",
        "secret_delete",
        "secret_import",
    ):
        monkeypatch.setattr(cli_approval, name, stop(name))
    return reached


@pytest.fixture
def gated_app(monkeypatch):
    from src.server.app import automations, cli_vault, computers, workspaces
    from src.server.app.threads import router as threads_router

    app = create_test_app(
        threads_router, workspaces.router, automations.router, computers.router, cli_vault.router
    )
    # A command that names no call: its loop guards have nothing to check.
    act_as_computer(app, call_thread=None)
    monkeypatch.setattr(cli_vault, "get_user_secret_names", AsyncMock(return_value={"OLD_KEY"}))
    # None of what the routes name is a shared workspace's.
    ReachWorld(monkeypatch)
    monkeypatch.setattr("src.server.utils.api.require_thread_owner", AsyncMock())
    monkeypatch.setattr("src.server.app.threads.crud.thread_access", owner_access(USER))
    monkeypatch.setattr(
        "src.server.app.threads.crud.get_thread_auth_meta",
        AsyncMock(return_value={"user_id": USER, "workspace_id": OTHER_WORKSPACE}),
    )
    monkeypatch.setattr(
        "src.server.app.threads.crud.get_thread_by_id",
        AsyncMock(return_value={"workspace_id": OTHER_WORKSPACE, "title": "Old notes"}),
    )
    monkeypatch.setattr(
        workspaces,
        "db_get_workspace",
        AsyncMock(
            return_value={"workspace_id": OTHER_WORKSPACE, "user_id": USER, "status": "running"}
        ),
    )
    monkeypatch.setattr(
        computers,
        "owned_computer",
        AsyncMock(return_value={"computer_id": OTHER_COMPUTER, "user_id": USER}),
    )
    monkeypatch.setattr(
        computers,
        "_computer_manager",
        lambda: SimpleNamespace(removal_refusal=AsyncMock(return_value=None)),
    )
    return app


_SAY = {"messages": [{"role": "user", "content": "Hi"}], "workspace_id": OTHER_WORKSPACE}
_AUTOMATION = {
    "name": "Sweep",
    "instruction": "Check.",
    "trigger_type": "cron",
    "cron_expression": "0 9 * * *",
}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method", "path", "body", "surface"),
    [
        ("DELETE", f"/api/v1/threads/{OTHER_THREAD}", None, "thread_delete"),
        ("DELETE", f"/api/v1/workspaces/{OTHER_WORKSPACE}", None, "workspace_delete"),
        ("POST", "/api/v1/workspaces", {"name": "Notes"}, "workspace_create"),
        ("DELETE", f"/api/v1/automations/{AUTOMATION}", None, "automation_delete"),
        ("DELETE", f"/api/v1/computers/{OTHER_COMPUTER}", None, "computer_remove"),
        ("POST", "/api/v1/threads/messages", _SAY, "admit_turn"),
        ("POST", f"/api/v1/threads/{OTHER_THREAD}/messages", _SAY, "admit_turn"),
        (
            "POST",
            f"/api/v1/threads/{OTHER_THREAD}/retry",
            {"workspace_id": OTHER_WORKSPACE},
            "admit_retry",
        ),
        ("POST", "/api/v1/automations", _AUTOMATION, "automation_runs"),
        ("PATCH", f"/api/v1/automations/{AUTOMATION}", {"name": "New"}, "automation_runs"),
        ("POST", f"/api/v1/automations/{AUTOMATION}/trigger", None, "automation_runs"),
        ("POST", f"/api/v1/automations/{AUTOMATION}/resume", None, "automation_runs"),
        ("POST", "/api/v1/cli/vault/secrets/GITHUB_TOKEN/request", {}, "secret_request"),
        ("DELETE", "/api/v1/cli/vault/secrets/OLD_KEY", None, "secret_delete"),
        ("POST", "/api/v1/cli/vault/import", {"content": "A=1\n"}, "secret_import"),
    ],
)
async def test_each_gated_route_calls_its_gate_once(
    gated_app, gates, method, path, body, surface
):
    async with await _client(gated_app) as c:
        resp = await c.request(method, path, json=body)

    assert resp.status_code == 418, resp.text
    assert gates == [surface]


def _gated(dependant) -> bool:
    for dep in dependant.dependencies:
        call = dep.call
        if inspect.isfunction(call) and inspect.getclosurevars(call).nonlocals.get("gated"):
            return True
        if _gated(dep):
            return True
    return False


def test_the_gated_deletes_are_the_ones_pinned_above():
    from src.server.app.setup import app

    gated = {
        (method, route.path)
        for route in app.routes
        if hasattr(route, "dependant") and _gated(route.dependant)
        for method in route.methods
    }

    assert gated == {
        ("DELETE", "/api/v1/threads/{thread_id}"),
        ("DELETE", "/api/v1/workspaces/{workspace_id}"),
        ("DELETE", "/api/v1/automations/{automation_id}"),
        ("DELETE", "/api/v1/computers/{computer_id}"),
        ("DELETE", "/api/v1/cli/vault/secrets/{name}"),
        ("DELETE", "/api/v1/org-catalog/items/{item_id}/draft"),
        ("DELETE", "/api/v1/org-catalog/items/{item_id}/maintainers/{user_id}"),
        ("DELETE", "/api/v1/org-catalog/requests/{request_id}"),
    }


# -- la vault import ---------------------------------------------------------------


@pytest.fixture
def import_world(vault_api, monkeypatch) -> SimpleNamespace:
    from src.server.app import cli_vault

    world = SimpleNamespace(
        ask=AsyncMock(),
        save=AsyncMock(return_value={"created": ["A"]}),
        held=AsyncMock(return_value=set()),
    )
    monkeypatch.setattr(cli_approval, "secret_import", world.ask)
    monkeypatch.setattr(vault_writes, "save", world.save)
    monkeypatch.setattr(cli_vault, "get_user_secret_names", world.held)
    act_as_computer(vault_api)
    return world


@pytest.mark.asyncio
async def test_an_import_asks_the_user_then_saves_and_reports_what_was_skipped(
    vault_api, import_world
):
    body = {"content": "A=1\nEMPTY=\n", "source": "/p/.env", "reason": "deploy"}

    async with await _client(vault_api) as c:
        resp = await c.post("/api/v1/cli/vault/import", json=body)

    assert resp.status_code == 200
    assert resp.json() == {
        "created": ["A"],
        "skipped": [{"name": "EMPTY", "reason": "no_value"}],
    }
    import_world.ask.assert_awaited_once()
    assert import_world.ask.await_args.args[3].secrets == {"A": "1"}
    import_world.save.assert_awaited_once_with(USER, {"A": "1"}, replace=False)


@pytest.mark.asyncio
async def test_an_import_never_plans_a_secret_the_user_already_holds(vault_api, import_world):
    import_world.held.return_value = {"B"}

    async with await _client(vault_api) as c:
        resp = await c.post("/api/v1/cli/vault/import", json={"content": "A=1\nB=2\n"})

    assert resp.status_code == 200
    assert resp.json()["skipped"] == [{"name": "B", "reason": "already_saved"}]
    assert import_world.ask.await_args.args[3].secrets == {"A": "1"}
    import_world.save.assert_awaited_once_with(USER, {"A": "1"}, replace=False)


@pytest.mark.asyncio
async def test_a_name_saved_by_the_user_while_the_import_waited_is_reported_not_replaced(
    vault_api, import_world
):
    import_world.save.return_value = {"created": ["A"]}  # B was saved meanwhile

    async with await _client(vault_api) as c:
        resp = await c.post("/api/v1/cli/vault/import", json={"content": "A=1\nB=2\n"})

    assert resp.json() == {
        "created": ["A"],
        "skipped": [{"name": "B", "reason": "already_saved"}],
    }


@pytest.mark.asyncio
async def test_a_file_with_nothing_to_save_asks_nothing_and_says_why(vault_api, import_world):
    async with await _client(vault_api) as c:
        resp = await c.post("/api/v1/cli/vault/import", json={"content": "EMPTY=\n"})

    assert resp.status_code == 400
    detail = resp.json()["detail"]
    assert detail["type"] == "nothing_to_import"
    assert "EMPTY (no value)" in detail["message"]
    import_world.ask.assert_not_awaited()
    import_world.save.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_declined_import_saves_nothing(vault_api, import_world):
    import_world.ask.side_effect = HTTPException(
        403, detail={"type": "approval_rejected", "message": "no"}
    )

    async with await _client(vault_api) as c:
        resp = await c.post("/api/v1/cli/vault/import", json={"content": "A=1\n"})

    assert resp.status_code == 403
    import_world.save.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_vault_that_filled_while_waiting_answers_the_limit(vault_api, import_world):
    from src.server.database.user_vault_secrets import SecretLimitReached

    import_world.save.side_effect = SecretLimitReached(50, 1)

    async with await _client(vault_api) as c:
        resp = await c.post("/api/v1/cli/vault/import", json={"content": "A=1\n"})

    assert resp.status_code == 409
    assert resp.json()["detail"]["type"] == "secret_limit"


@pytest.mark.asyncio
async def test_a_person_in_the_app_cannot_import_through_the_cli_route(vault_api, monkeypatch):
    # Not a computer's token: refused before the import reads or saves.
    ask = AsyncMock()
    save = AsyncMock()
    monkeypatch.setattr(cli_approval, "secret_import", ask)
    monkeypatch.setattr(vault_writes, "save", save)
    _as(vault_api, Principal(USER, "pat", scopes=SCOPES))

    async with await _client(vault_api) as c:
        resp = await c.post("/api/v1/cli/vault/import", json={"content": "A=1\n"})

    assert resp.status_code == 403
    save.assert_not_awaited()
