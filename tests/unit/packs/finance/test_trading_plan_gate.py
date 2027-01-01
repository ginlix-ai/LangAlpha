"""Proposing a trading plan: put to the user once, and in force only on their yes.

The plan's storage is a fake with the guarded transitions the real one has;
what an approved plan lets out is the ledger's, tested against Postgres.
"""

from __future__ import annotations

from typing import Any

import pytest
from langchain.agents import create_agent
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage, ToolMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from harness.agent.parts import DirectToolBuild
from harness.agent.wire import USER_REPLIED
from src.packs.finance import trading_plan_gate as module
from src.packs.finance.agent import _direct_tool_guards
from src.packs.finance.trading_plan_gate import PLAN_KEY, TradingPlanGate
from src.packs.finance.trading_plans import PlanStatus, Used
from src.server.services.trading_permission import TradingLevels, TradingPermission
from tests.unit.packs.finance.test_order_governance import STAMP, _tool
from tests.unit.packs.finance.test_trading_plans import NO_LIMITS

pytestmark = pytest.mark.asyncio

APPLE = {
    **NO_LIMITS,
    "name": "Buy Apple below $400",
    "reason": "Room for three buys.",
    "mode": "live",
    "sides": ["buy"],
    "symbols": ["AAPL"],
    "max_buy_price": 400,
    "max_quantity": 100,
}


class _Plans:
    """``database.trading_plans`` and the level, as far as the gate asks."""

    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.levels = TradingLevels(live=TradingPermission.PLAN_FIRST)
        self.refused: list[tuple] = []

    async def current_levels(self, _user_id: str) -> TradingLevels:
        return self.levels

    async def find_plan(self, _user_id: str, message_id: str, call_id: str):
        return next(
            (dict(r) for r in self.rows.values() if r["key"] == (message_id, call_id)), None
        )

    async def propose_plan(self, *, message_id, tool_call_id, terms, name, reason, **_ids):
        plan_id = f"plan-{len(self.rows) + 1}"
        said = terms.model_dump(mode="json")
        self.rows[plan_id] = {
            "key": (message_id, tool_call_id), "plan_id": plan_id, "name": name,
            "reason": reason, "status": "proposed", "proposed_terms": said,
            "terms": {**said, "allow_short": False},
            "decision_message": None, "used": Used(),
        }
        return dict(self.rows[plan_id])

    async def move_plan(self, _user_id, plan_id, to, *, reason=None, message=None, approved=None):
        row = self.rows[plan_id]
        if row["status"] != "proposed":
            return None
        if to is PlanStatus.ACTIVE and not self.levels.of(row["terms"]["mode"]).takes_plans:
            return None
        row.update(status=str(to), status_reason=reason, decision_message=message)
        if approved is not None:
            row["terms"] = approved.to_json()
        return dict(row)

    async def get_plan(self, _user_id, plan_id):
        return dict(self.rows[plan_id])

    async def list_plans(self, _user_id, statuses, *, workspace_id=None):
        return [dict(r) for r in self.rows.values() if r["status"] in statuses]

    async def refuse_proposed_plans(self, where, params, reason, conn=None):
        self.refused.append((params, reason))


@pytest.fixture
def plans(monkeypatch) -> _Plans:
    fake = _Plans()
    for name in (
        "find_plan", "propose_plan", "move_plan", "get_plan", "list_plans", "refuse_proposed_plans",
    ):
        monkeypatch.setattr(f"src.packs.finance.database.trading_plans.{name}", getattr(fake, name))
    monkeypatch.setattr(
        "src.packs.finance.database.trading_permission.current_levels", fake.current_levels
    )
    return fake


@pytest.fixture
def gate() -> TradingPlanGate:
    tool = _tool(stamp={**STAMP, "preapproval": True})
    return TradingPlanGate([tool], user_id="u", workspace_id="w", thread_id="t", run_id="r")


def _state(*calls: tuple[str, dict], message_id: str | None = "msg-1") -> dict[str, Any]:
    return {"messages": [AIMessage(content="", id=message_id, tool_calls=[
        {"id": f"call-{i}", "name": name, "args": args, "type": "tool_call"}
        for i, (name, args) in enumerate(calls, 1)
    ])]}


def _user_says(monkeypatch, **by_plan: dict) -> list[dict]:
    asked: list[dict] = []

    def _interrupt(card):
        asked.append(card)
        return {"order_decisions": {k.replace("_", "-"): v for k, v in by_plan.items()}}

    monkeypatch.setattr(module, "interrupt", _interrupt)
    return asked


async def _answers(gate, state) -> list[ToolMessage]:
    return (await gate.aafter_model(state, None))["messages"][1:]


async def test_an_approved_plan_is_in_force_and_its_card_carries_its_limits(plans, gate, monkeypatch):
    asked = _user_says(monkeypatch, plan_1={"type": "approve"})

    [answer] = await _answers(gate, _state((module.PROPOSE, APPLE)))

    [request] = asked[0]["action_requests"]
    assert asked[0]["kind"] == "order_approval"
    assert request["attempt_id"] == "plan-1"
    assert request[PLAN_KEY]["terms"]["max_quantity"] == "100"
    assert "400" in request["description"], "a client that draws no plan still says the limit"
    assert plans.rows["plan-1"]["status"] == "active"
    assert answer.status == "success" and "approved" in answer.content
    assert answer.artifact[PLAN_KEY]["status"] == "active"
    assert answer.artifact[USER_REPLIED] is True


async def test_limits_the_user_changed_are_the_ones_the_agent_is_told(plans, gate, monkeypatch):
    def _interrupt(card):
        [request] = card["action_requests"]
        shown = {**request[PLAN_KEY]["terms"], "max_quantity": "40"}
        # Saved from another window after this card was drawn.
        plans.rows["plan-1"]["terms"] = {**shown, "max_quantity": "5000"}
        return {"order_decisions": {"plan-1": {"type": "approve", "overrides": {"terms": shown}}}}

    monkeypatch.setattr(module, "interrupt", _interrupt)

    [answer] = await _answers(gate, _state((module.PROPOSE, APPLE)))

    assert "changed your limits" in answer.content and "40 units" in answer.content
    assert plans.rows["plan-1"]["terms"]["max_quantity"] == "40"


@pytest.mark.parametrize("ticked", [True, False, None])
async def test_short_sales_are_allowed_by_the_user_and_not_by_the_agent(
    plans, gate, monkeypatch, ticked
):
    """``None`` is a yes from a client that shows no box to tick."""

    def _interrupt(card):
        [request] = card["action_requests"]
        assert request[PLAN_KEY]["asked_short"] is True
        assert request[PLAN_KEY]["terms"]["allow_short"] is False
        shown = {**request[PLAN_KEY]["terms"], "allow_short": ticked}
        yes = {"type": "approve"} | ({} if ticked is None else {"overrides": {"terms": shown}})
        return {"order_decisions": {"plan-1": yes}}

    monkeypatch.setattr(module, "interrupt", _interrupt)
    shorts = {**APPLE, "sides": ["buy", "sell"], "allow_short": True}

    [answer] = await _answers(gate, _state((module.PROPOSE, shorts)))

    assert plans.rows["plan-1"]["terms"]["allow_short"] is bool(ticked)
    assert f"short sales {'allowed' if ticked else 'not allowed'}" in answer.content
    assert "changed your limits" not in answer.content


@pytest.mark.parametrize(
    ("said", "status"),
    [
        ({"plan_1": {"type": "reject", "message": "too big"}}, "rejected"),
        ({}, "refused"),
        ({"plan_9": {"type": "approve"}}, "refused"),
        ({"plan_1": "approve"}, "refused"),
        ({"plan_1": {"type": "approve", "overrides": {"terms": {"mode": "live"}}}}, "refused"),
        ({"plan_1": {"type": "approve", "overrides": {"terms": {}}}}, "refused"),
    ],
)
async def test_anything_but_a_yes_to_this_plan_leaves_it_out_of_force(
    plans, gate, monkeypatch, said, status
):
    _user_says(monkeypatch, **said)

    [answer] = await _answers(gate, _state((module.PROPOSE, APPLE)))

    assert plans.rows["plan-1"]["status"] == status
    assert answer.status == "error"
    assert ("too big" in answer.content) is (status == "rejected")


async def test_a_yes_after_the_level_moved_does_not_put_the_plan_in_force(plans, gate, monkeypatch):
    def _interrupt(_card):
        plans.levels = TradingLevels()
        return {"order_decisions": {"plan-1": {"type": "approve"}}}

    monkeypatch.setattr(module, "interrupt", _interrupt)

    [answer] = await _answers(gate, _state((module.PROPOSE, APPLE)))

    assert plans.rows["plan-1"]["status"] == "refused"
    assert "not in force" in answer.content


async def test_a_yes_to_a_plan_that_ran_out_says_so(plans, gate, monkeypatch):
    def _interrupt(card):
        [request] = card["action_requests"]
        shown = {**request[PLAN_KEY]["terms"], "expires_at": "2020-01-01T00:00:00Z"}
        return {"order_decisions": {"plan-1": {"type": "approve", "overrides": {"terms": shown}}}}

    monkeypatch.setattr(module, "interrupt", _interrupt)

    [answer] = await _answers(gate, _state((module.PROPOSE, APPLE)))

    assert plans.rows["plan-1"]["status"] == "refused"
    assert "it ran out before the user approved it" in answer.content


async def test_a_pass_run_again_asks_nothing_twice(plans, gate, monkeypatch):
    asked = _user_says(monkeypatch, plan_1={"type": "approve"})
    state = _state((module.PROPOSE, APPLE))

    first = await _answers(gate, state)
    again = await _answers(gate, state)

    assert (len(asked), len(plans.rows)) == (1, 1)
    assert again[0].content == first[0].content


@pytest.mark.parametrize(
    ("over", "problem"),
    [
        ({"mode": "paper"}, "approve_each"),
        ({"brokerage": "robinhood"}, "brokerage: 'robinhood' takes no plan here; use moomoo, or null"),
        ({"expires_at": "2020-01-01T00:00:00Z"}, "expires_at: it is in the past"),
        ({"max_quantity": -1}, "max_quantity: "),
        ({"max_qty": 5}, "max_qty: "),
    ],
)
async def test_a_plan_that_cannot_hold_is_refused_before_the_user_sees_it(
    plans, gate, monkeypatch, over, problem
):
    asked = _user_says(monkeypatch)
    plans.levels = TradingLevels(
        live=TradingPermission.PLAN_FIRST, paper=TradingPermission.APPROVE_EACH
    )

    [answer] = await _answers(gate, _state((module.PROPOSE, {**APPLE, **over})))

    assert (asked, plans.rows) == ([], {})
    assert problem in answer.content and "not proposed" in answer.content
    assert answer.artifact == {PLAN_KEY: None}, "what it says stays the owner's"


async def test_a_forgotten_limit_is_asked_for_by_name(plans, gate, monkeypatch):
    asked = _user_says(monkeypatch)
    said = {k: v for k, v in APPLE.items() if k != "max_quantity"}

    [answer] = await _answers(gate, _state((module.PROPOSE, said)))

    assert (asked, plans.rows) == ([], {})
    assert "max_quantity: say the limit, or null for none" in answer.content


async def test_a_message_with_no_id_proposes_nothing(plans, gate, monkeypatch):
    asked = _user_says(monkeypatch)
    [answer] = await _answers(gate, _state((module.PROPOSE, APPLE), message_id=None))
    assert (asked, plans.rows, answer.status) == ([], {}, "error")


async def test_a_message_of_other_calls_is_left_alone(plans, gate):
    assert await gate.aafter_model(_state(("web_search", {})), None) is None


async def test_a_cut_off_proposal_is_ended_and_nothing_else_is(plans, gate):
    message = _state(("web_search", {}), (module.PROPOSE, APPLE))["messages"][0]
    await gate.abandon(message, message.tool_calls)
    assert plans.refused == [(("u", "msg-1", ["call-2"]), "never_decided")]


class _Model(GenericFakeChatModel):
    def bind_tools(self, tools, **_kwargs):
        self.metadata = {"bound": [tool.name for tool in tools]}
        return self


class _Ledger:
    ids = {"user_id": "u", "workspace_id": "w", "thread_id": "t", "run_id": "r"}


@pytest.mark.parametrize("answer", ["approve", "reject"])
@pytest.mark.parametrize("level", [t for t in TradingPermission if not t.takes_plans])
async def test_a_card_is_answered_after_the_level_it_was_asked_at_is_left(plans, level, answer):
    """The card waits in the gate's node, so a turn built at a level that takes
    no plans still has the node, and offers no new proposal."""
    saver, config = InMemorySaver(), {"configurable": {"thread_id": "t"}}

    def agent(reply: AIMessage, *, takes_plans: bool):
        tool = _tool(stamp={**STAMP, "preapproval": takes_plans})
        model = _Model(messages=iter([reply]))
        guards = _direct_tool_guards(DirectToolBuild(tools=(tool,), inputs=_Ledger()))
        return model, create_agent(model, tools=[tool], middleware=guards, checkpointer=saver)

    call = {"id": "call-1", "name": module.PROPOSE, "args": APPLE, "type": "tool_call"}
    asking, graph = agent(AIMessage(content="", id="msg-1", tool_calls=[call]), takes_plans=True)
    paused = await graph.ainvoke({"messages": [("user", "go")]}, config)
    assert paused["__interrupt__"] and module.PROPOSE in asking.metadata["bound"]

    plans.levels = TradingLevels(live=level)
    resumed, graph = agent(AIMessage(content="done"), takes_plans=False)
    out = await graph.ainvoke(
        Command(resume={"order_decisions": {"plan-1": {"type": answer}}}), config
    )

    told, last = out["messages"][-2:]
    assert last.content == "done" and module.PROPOSE not in resumed.metadata["bound"]
    assert plans.rows["plan-1"]["status"] == ("refused" if answer == "approve" else "rejected")
    assert ("takes no trading plans now" if answer == "approve" else "rejected") in told.content


@pytest.mark.parametrize("kept", [True, False])
async def test_files_are_offered_only_where_they_can_be_kept(monkeypatch, kept):
    monkeypatch.setattr("src.server.pack_api.files.keeps_files", lambda: kept)
    tool = _tool(stamp={**STAMP, "preapproval": True})
    [propose] = TradingPlanGate(
        [tool], user_id="u", workspace_id="w", thread_id="t", run_id="r"
    ).tools
    assert ("files" in propose.args) is kept
