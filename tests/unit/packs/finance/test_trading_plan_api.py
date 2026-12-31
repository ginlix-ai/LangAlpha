"""What the user can do to a plan outside its card, and what only the card does."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import uuid4

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from src.packs.finance import trading_plan_api as api
from src.packs.finance.trading_plans import PlanTerms, Used
from src.server.dependencies.principal import _CLI_CALL, CliCall, Principal, get_principal
from src.server.services import cli_tokens
from src.server.utils.api import get_current_user_id
from tests.unit.packs.finance.test_trading_plans import NO_LIMITS

TERMS = {**NO_LIMITS, "mode": "live", "sides": ["buy"], "symbols": ["AAPL"], "max_quantity": 100}
URL = "/api/v1/users/me/trading-plans"


@pytest.fixture
def row(monkeypatch) -> dict[str, Any]:
    """The one plan stored, and the storage's guarded writes to it."""
    terms = PlanTerms(**TERMS).model_dump(mode="json")
    plan = {
        "plan_id": str(uuid4()), "name": "Apple", "reason": "r", "status": "active",
        "terms": terms, "proposed_terms": terms, "workspace_id": str(uuid4()),
        "thread_id": None, "status_reason": None, "used": Used(Decimal(30), Decimal(11700)),
        "decided_at": None, "created_at": datetime.now(UTC), "level_takes_plans": True,
    }

    async def get_plan(user_id, plan_id):
        return dict(plan) if (user_id, plan_id) == ("u", plan["plan_id"]) else None

    async def list_plans(_user_id, statuses, *, workspace_id=None):
        here = workspace_id in (None, plan["workspace_id"])
        return [dict(plan)] if plan["status"] in statuses and here else []

    async def edit_plan(user_id, plan_id, new):
        if plan["status"] != "proposed":
            return None
        plan["terms"] = new.model_dump(mode="json")
        return await get_plan(user_id, plan_id)

    async def move_plan(user_id, plan_id, to, *, reason=None, message=None):
        if plan["status"] not in api.db._LEADS_FROM[to]:
            return None
        if to == "active" and not plan["level_takes_plans"]:
            return None
        plan.update(status=str(to), status_reason=reason)
        return await get_plan(user_id, plan_id)

    for name, fn in {
        "get_plan": get_plan, "list_plans": list_plans,
        "edit_plan": edit_plan, "move_plan": move_plan,
    }.items():
        monkeypatch.setattr(api.db, name, fn)
    return plan


@pytest.fixture
def client() -> TestClient:
    app = FastAPI()
    app.include_router(api.router)
    app.dependency_overrides[get_current_user_id] = lambda: "u"
    app.dependency_overrides[get_principal] = lambda: Principal("u", "session")
    return TestClient(app)


def _as(client: TestClient, principal: Principal, workspace: str | None = None) -> None:
    """Calls from here on are ``principal``'s, a computer's from ``workspace``."""

    def read(request: Request) -> Principal:
        if principal.computer_id is not None:
            request.scope.setdefault("state", {})[_CLI_CALL] = CliCall(
                principal, "call", "thread", workspace
            )
        return principal

    client.app.dependency_overrides[get_principal] = read


def test_a_listing_says_what_the_plan_has_used(client, row):
    [item] = client.get(URL).json()["items"]
    assert (item["used_quantity"], item["used_value"], item["expired"]) == ("30", "11700", False)
    row["status"] = "stopped"
    assert client.get(URL).json()["items"] == []
    assert len(client.get(URL, params={"show": "all"}).json()["items"]) == 1


def test_limits_change_only_while_the_plan_waits(client, row):
    url = f"{URL}/{row['plan_id']}/terms"
    assert client.put(url, json={**TERMS, "max_quantity": 5000}).status_code == 409
    row["status"] = "proposed"
    assert client.get(f"{URL}/{row['plan_id']}").json()["edited"] is False
    changed = client.put(url, json={**TERMS, "max_quantity": 40}).json()
    assert (changed["terms"]["max_quantity"], changed["edited"]) == ("40", True)
    past = {**TERMS, "expires_at": "2020-01-01T00:00:00Z"}
    assert client.put(url, json=past).status_code == 422
    assert client.put(url, json={**TERMS, "max_shares": 1}).status_code == 422


def test_a_waiting_plan_is_approved_on_its_card_only(client, row):
    row["status"] = "proposed"
    answer = client.patch(f"{URL}/{row['plan_id']}", json={"status": "active"})
    assert answer.status_code == 409 and "chat" in answer.json()["detail"]
    assert row["status"] == "proposed"


def test_pausing_resuming_and_stopping(client, row):
    url = f"{URL}/{row['plan_id']}"
    for to in ("paused", "active", "stopped"):
        assert client.patch(url, json={"status": to}).json()["status"] == to
    ended = client.patch(url, json={"status": "active"})
    assert (ended.status_code, ended.json()["detail"]) == (409, "This plan already ended")


def test_resuming_at_a_level_that_takes_no_plans_says_so(client, row):
    row.update(status="paused", level_takes_plans=False)
    answer = client.patch(f"{URL}/{row['plan_id']}", json={"status": "active"})
    assert answer.status_code == 409 and "Approve plans" in answer.json()["detail"]


@pytest.mark.parametrize("status", ["active", "paused"])
def test_a_change_already_made_elsewhere_is_done_rather_than_refused(client, row, status):
    row["status"] = status
    answer = client.patch(f"{URL}/{row['plan_id']}", json={"status": status})
    assert answer.status_code == 200 and answer.json()["status"] == status


def test_another_users_plan_is_not_there(client, row):
    assert client.get(f"{URL}/{uuid4()}").status_code == 404


def test_the_agents_command_lists_what_holds_where_it_runs(client, row):
    row["terms"] = {**row["terms"], "brokerage": "moomoo", "account": "20001234"}
    row |= {"name": "Apple in 20001234", "reason": "You asked for 20001234."}
    computer = Principal("u", "computer", scopes=cli_tokens.COMPUTER_SCOPES, computer_id="c")

    _as(client, computer, workspace=row["workspace_id"])
    [item] = client.get(URL).json()["items"]
    assert "account ending 1234" in item["summary"] and "20001234" not in item["summary"]
    assert item["terms"]["account"] == "ending 1234", "a command's output is in the chat"
    assert (item["name"], item["reason"]) == ("Apple in ending 1234", "You asked for ending 1234.")
    assert item["summary"].endswith("70 of 100 units left")
    _as(client, computer, workspace=str(uuid4()))
    assert client.get(URL).json()["items"] == []
    # One that does not say where it runs is still a computer's.
    _as(client, computer)
    assert "20001234" not in client.get(URL).text


@pytest.mark.parametrize("picked", [None, "20005678"])
def test_the_account_the_agent_asked_for_stays_masked_once_the_user_picks_another(client, row, picked):
    asked = {**row["terms"], "brokerage": "moomoo", "account": "20001234"}
    row |= {"proposed_terms": asked, "terms": {**asked, "account": picked}}
    row |= {"name": "Apple in 20001234", "reason": "You asked for 20001234."}

    _as(client, Principal("u", "computer", scopes=cli_tokens.COMPUTER_SCOPES, computer_id="c"))
    answer = client.get(URL)
    [item] = answer.json()["items"]
    assert (item["name"], item["reason"]) == ("Apple in ending 1234", "You asked for ending 1234.")
    assert "2000" not in answer.text


def test_a_token_that_is_not_a_computers_reads_no_plans(client, row):
    _as(client, Principal("u", "pat", scopes=("agent:read", "agent:run")))
    assert client.get(URL).status_code == 403
