"""The agent's side of trading plans: proposing one, and seeing what holds.

A proposal is put to the user the way an order is, by the same interrupt and
under the same rule that only the app answers it, so a plan's id stands where
an order's attempt id does. Nothing here lets an order out. That is the
ledger's, off the plan the user approved, and an answer here only decides
whether there is one.

The gate runs before the order gate in a message, so orders sent with the plan
they rely on are judged once it is answered.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ToolCallRequest
from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.tools import BaseTool, StructuredTool
from langgraph.types import Command, interrupt
from pydantic import Field, ValidationError

from harness.agent.wire import USER_REPLIED
from src.packs.finance.order_governance import (
    INTERRUPT_KIND,
    call_args,
    calls_to,
    preapproved_servers,
)
from src.packs.finance import order_rationale
from src.packs.finance.trading_plans import (
    PlanStatus,
    PlanTerms,
    asked_short,
    in_words,
    was_edited,
)

logger = logging.getLogger(__name__)

PROPOSE = "propose_trading_plan"

#: The artifact key the settled card is drawn from, None on a proposal refused
#: before it had one. Private to the owner (``ServerPart.private_artifact_keys``):
#: a plan names their account.
PLAN_KEY = "trading_plan"

PROPOSE_DOC = """Ask the user to approve a trading plan: limits inside which your orders are sent without asking them again. Use it when a request will take several orders, or orders at a time they may not be there to approve. For a single order, submit the order.

Keep the limits the user gave as they gave them. An order the plan does not cover whole still asks. A market order asks when the plan has a price limit or max_value, and so does a sell sized in shares when it has max_value.

Returns:
    Whether the user approved it, and the limits now in force, which they may have changed."""


class ProposedPlan(PlanTerms):
    """What the agent sends: the limits, and what the user reads beside them."""

    name: str = Field(
        min_length=1,
        max_length=80,
        description="A few words the user will know it by. Name the idea, not the limits: the user can change those.",
    )
    reason: str = Field(
        min_length=1,
        max_length=2000,
        description=(
            "Two or three sentences in the user's language: why these trades, and which "
            "limits you added to the user's own. Only this call's arguments are enforced. Say "
            "of any other rule you name, the user's standing ones too, that you follow it and "
            "the plan does not enforce it. Shown on the approval card."
        ),
    )


class ProposedPlanWithFiles(ProposedPlan):
    """The same, as offered where this server can keep files."""

    files: order_rationale.FilePaths = Field(
        default=[],
        description=(
            f"Paths of the files the plan rests on, at most {order_rationale.FILES_MAX}: workspace "
            "files, or Drive files under `.agents/drive/`. Each is copied as it is now, and "
            "orders sent under the plan show them too."
        ),
    )


#: The arguments that take null for "no limit" and have to say so.
_LIMITS = frozenset(
    name for name, field in PlanTerms.model_fields.items() if field.is_required()
) - {"mode", "sides"}

#: The arguments whose digits are text: an account id is not a number.
_TEXT_ARGS = frozenset({"name", "reason", "currency", "brokerage", "account"})


async def _runs_in_the_gate(**_kwargs: Any) -> str:
    raise NotImplementedError("the trading plan gate answers this call")


def plan_view(row: Mapping[str, Any]) -> dict[str, Any]:
    """A plan as the card and Settings draw it."""
    return {
        "plan_id": row["plan_id"],
        "name": row["name"],
        "reason": row["reason"],
        "status": row["status"],
        "terms": dict(row["terms"]),
        "asked_short": asked_short(row),
        "files": list(row.get("files") or ()),
    }


def problems(error: ValidationError) -> str:
    """A refused plan's problems, each under the argument it names."""
    said = []
    for err in error.errors(
        include_url=False, include_context=False, include_input=False
    ):
        text = (
            "say the limit, or null for none"
            if err["type"] == "missing" and err["loc"][-1] in _LIMITS
            else str(err["msg"]).removeprefix("Value error, ")
        )
        where = ".".join(str(part) for part in err["loc"])
        said.append(f"{where}: {text}" if where else text)
    return "; ".join(said)


class TradingPlanGate(AgentMiddleware):
    """Answers the calls of the proposal tool, which it binds on a turn that can
    place an order a plan could let out."""

    def __init__(
        self,
        tools: Sequence[BaseTool],
        *,
        user_id: str,
        workspace_id: str | None,
        thread_id: str | None,
        run_id: str | None,
        runs_in: str | None = None,
    ) -> None:
        from src.server.pack_api.files import keeps_files

        self._user_id = user_id
        self._workspace_id = workspace_id
        self._thread_id = thread_id
        self._run_id = run_id
        self._runs_in = runs_in
        self._brokerages = preapproved_servers(tools)
        # Offered only where a plan could let an order out.
        self.tools = [
            StructuredTool.from_function(
                coroutine=_runs_in_the_gate,
                name=PROPOSE,
                description=PROPOSE_DOC,
                args_schema=ProposedPlanWithFiles if keeps_files() else ProposedPlan,
            ),
        ] if self._brokerages else []

    @property
    def held_tools(self) -> frozenset[str]:
        """The calls answered here rather than run."""
        return frozenset({PROPOSE})

    # -- proposing ------------------------------------------------------------

    async def aafter_model(self, state: Any, runtime: Any) -> dict[str, Any] | None:
        last_ai, calls = calls_to(state, self.held_tools)
        if last_ai is None:
            return None
        answers: dict[str, ToolMessage] = {}
        waiting: list[tuple[dict[str, Any], dict[str, Any]]] = []
        for call in calls:
            plan = await self._propose(last_ai, call)
            if isinstance(plan, str):
                answers[call["id"]] = _answer(call, plan, failed=True)
            elif plan["status"] == PlanStatus.PROPOSED:
                waiting.append((call, plan))
            else:
                # Answered on an earlier pass that was lost before it was saved.
                answers[call["id"]] = _verdict(call, plan)
        if waiting:
            decisions = _decisions(interrupt(_card(waiting)))
            for call, plan in waiting:
                answers[call["id"]] = await self._decide(
                    call, plan, decisions.get(plan["plan_id"])
                )
        return {"messages": [last_ai, *(answers[call["id"]] for call in calls)]}

    async def _propose(
        self, message: AIMessage, call: Mapping[str, Any]
    ) -> dict[str, Any] | str:
        """The plan's row, or why it cannot be put to the user."""
        from src.packs.finance.database import trading_plans as db

        if not message.id:
            return (
                "Error: this call could not be recorded, so the plan was not proposed."
            )
        try:
            sent = ProposedPlanWithFiles.model_validate(call_args(call, _TEXT_ARGS))
        except ValidationError as error:
            return f"Error: {problems(error)}. The plan was not proposed."
        terms = PlanTerms.model_validate(sent.model_dump(exclude={"name", "reason", "files"}))
        found = await db.find_plan(self._user_id, message.id, call["id"])
        if found is None and (problem := await self._problem(terms)):
            return f"Error: {problem} The plan was not proposed."
        if found is not None:
            return found
        try:
            files = await order_rationale.keep_files(
                self._user_id, self._workspace_id, sent.files, runs_in=self._runs_in
            )
        except order_rationale.Refused as refused:
            return f"Error: files: {refused}. The plan was not proposed."
        return await db.propose_plan(
            user_id=self._user_id,
            message_id=message.id,
            tool_call_id=call["id"],
            name=sent.name,
            reason=sent.reason,
            terms=terms,
            workspace_id=self._workspace_id,
            thread_id=self._thread_id,
            run_id=self._run_id,
            files=files,
        )

    async def _problem(self, terms: PlanTerms) -> str | None:
        from src.packs.finance.database.trading_permission import current_levels

        if not self._brokerages:
            return "no order tool here takes a trading plan."
        if terms.brokerage is not None and terms.brokerage not in self._brokerages:
            return (
                f"brokerage: {terms.brokerage!r} takes no plan here; "
                f"use {', '.join(sorted(self._brokerages))}, or null for any."
            )
        if terms.expired(datetime.now(UTC)):
            return "expires_at: it is in the past."
        level = (await current_levels(self._user_id)).of(terms.mode)
        if not level.takes_plans:
            return (
                f"the user's trading permission for {terms.mode} orders is "
                f"{level.value}, which takes no trading plans."
            )
        return None

    async def _decide(
        self, call: Mapping[str, Any], plan: dict[str, Any], verdict: Any
    ) -> ToolMessage:
        from src.packs.finance.database import trading_plans as db

        verdict = verdict if isinstance(verdict, Mapping) else {}
        kind, said = verdict.get("type"), verdict.get("message")
        # Absence is refusal, as it is for an order.
        to = {"approve": PlanStatus.ACTIVE, "reject": PlanStatus.REJECTED}.get(
            str(kind), PlanStatus.REFUSED
        )
        approved, reason = None, None
        if to is PlanStatus.ACTIVE:
            approved = _approved(verdict, plan)
            if approved is None or approved.expired():
                to, reason = PlanStatus.REFUSED, "expired" if approved else None
                approved = None
        row = await db.move_plan(
            self._user_id,
            plan["plan_id"],
            to,
            message=said,
            reason=reason,
            approved=approved,
        )
        if row is None and to is PlanStatus.ACTIVE:
            # The level moved while the card waited, or the plan ran out of
            # answers another way: either way it is not in force.
            row = await db.move_plan(
                self._user_id, plan["plan_id"], PlanStatus.REFUSED, reason="level"
            )
        row = row or await db.get_plan(self._user_id, plan["plan_id"]) or plan
        return _verdict(call, row, answered=kind in ("approve", "reject"))

    async def abandon(
        self, message: AIMessage, calls: Sequence[Mapping[str, Any]]
    ) -> None:
        """End the proposals of ``message``'s ``calls``, which a later run cut
        off with their cards unanswered."""
        from src.packs.finance.database.trading_plans import refuse_proposed_plans

        ids = [call["id"] for call in calls if call.get("name") == PROPOSE]
        if message.id and ids:
            await refuse_proposed_plans(
                "p.user_id = %s AND p.message_id = %s AND p.tool_call_id = ANY(%s)",
                (self._user_id, message.id, ids),
                "never_decided",
            )

    # -- the calls themselves -------------------------------------------------

    async def awrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    ) -> ToolMessage | Command:
        """A call that reached the tools unanswered: a run that started past
        the gate, and a proposal needs a card."""
        name = request.tool_call.get("name")
        if name == PROPOSE:
            return _answer(
                request.tool_call,
                "The plan was not put to the user. Propose it again.",
                failed=True,
            )
        return await handler(request)


def _card(
    waiting: Sequence[tuple[Mapping[str, Any], Mapping[str, Any]]],
) -> dict[str, Any]:
    return {
        "kind": INTERRUPT_KIND,
        "action_requests": [
            {
                "name": call["name"],
                "args": call.get("args") or {},
                # For a client that draws no plan: the whole of what it approves.
                "description": (
                    f'Trading plan "{plan["name"]}": '
                    f"{in_words(PlanTerms.model_validate(plan['terms']))}\n\n{plan['reason']}"
                ),
                "tool_call_id": call["id"],
                "attempt_id": plan["plan_id"],
                PLAN_KEY: plan_view(plan),
            }
            for call, plan in waiting
        ],
        "review_configs": [
            {"action_name": call["name"], "allowed_decisions": ["approve", "reject"]}
            for call, _ in waiting
        ],
    }


def _decisions(answer: Any) -> Mapping[str, Any]:
    decided = answer.get("order_decisions") if isinstance(answer, Mapping) else None
    return decided if isinstance(decided, Mapping) else {}


#: What ended a proposal the user did not turn down, by its row's reason.
_WHY_NOT = {
    "expired": "it ran out before the user approved it",
    "level": "the user's trading permission takes no trading plans now",
    "user": "the user has paused or stopped it",
}


def _approved(verdict: Mapping[str, Any], plan: Mapping[str, Any]) -> PlanTerms | None:
    """The limits the user said yes to: the ones on the card they answered,
    which their client sends back, or the proposal's own from a client that
    cannot change any, short sales left off. None where what came back is no
    plan."""
    shown = (verdict.get("overrides") or {}).get("terms")
    if shown is None:
        shown = {**plan["proposed_terms"], "allow_short": False}
    try:
        return PlanTerms.model_validate(shown)
    except ValidationError:
        logger.warning(
            "[PLANS] %s: approved with terms that do not read", plan["plan_id"]
        )
        return None


def _verdict(
    call: Mapping[str, Any], row: Mapping[str, Any], *, answered: bool = False
) -> ToolMessage:
    """What became of a proposal, for the agent and for the card that asked."""
    name, status = row["name"], row["status"]
    said = (
        f" They said: {row['decision_message']}" if row.get("decision_message") else ""
    )
    if status == PlanStatus.ACTIVE:
        terms = PlanTerms.model_validate(row["terms"])
        edited = (
            " The user changed your limits before approving."
            if was_edited(row)
            else ""
        )
        text = (
            f'The user approved the trading plan "{name}" (plan_id {row["plan_id"]}).{edited}'
            f" In force: {in_words(terms)}.{said}"
        )
    elif status == PlanStatus.REJECTED:
        text = f'The user rejected the trading plan "{name}".{said}'
    else:
        why = _WHY_NOT.get(str(row.get("status_reason")), "it was not approved")
        text = f'The trading plan "{name}" is not in force: {why}.'
    artifact = {"type": PLAN_KEY, PLAN_KEY: plan_view(row)}
    if answered:
        artifact[USER_REPLIED] = True
    return _answer(call, text, failed=status != PlanStatus.ACTIVE, artifact=artifact)


def _answer(
    call: Mapping[str, Any],
    text: str,
    *,
    failed: bool = False,
    artifact: dict[str, Any] | None = None,
) -> ToolMessage:
    return ToolMessage(
        content=text,
        tool_call_id=call["id"],
        name=call.get("name"),
        status="error" if failed else "success",
        artifact=artifact or {PLAN_KEY: None},
    )
