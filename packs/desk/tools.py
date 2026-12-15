"""The agent's way onto the Desk: record a finished trade plan in structure."""

from __future__ import annotations

from datetime import date
from typing import Any

from langchain_core.tools import StructuredTool
from pydantic import ValidationError

from src.packs.desk import store
from src.packs.desk.plans import PlanIn
from src.server.pack_api.feed import publish_pack_event

TRACK = "TrackPlan"
PACK = "desk"
PLANS_CHANGED = "plans_changed"

_DESCRIPTION = """Put a finished trade plan on the user's Desk, where it is shown against the live price until it expires.

Call it once, after the plan is written and saved, with the same levels the plan prints. A newer plan on the same instrument replaces the open one. Levels are on the venue named; a long's stop sits below its entry and its targets above, a short's the other way, targets nearest first. Returns what was recorded, or which level was refused."""


def _refusal(e: ValidationError) -> str:
    problems = "; ".join(
        err["msg"].removeprefix("Value error, ") for err in e.errors()[:5]
    )
    return f"Not recorded, fix and call again: {problems}"


def make_track_plan(
    user_id: str | None, workspace_id: str | None, thread_id: str | None
) -> Any:
    async def track_plan(**fields: Any) -> str:
        if user_id is None:
            return "Not recorded: this conversation has no user."
        try:
            plan = PlanIn(**fields)
        except ValidationError as e:
            return _refusal(e)
        if plan.valid_until < date.today():
            return "Not recorded: valid_until is in the past."
        row, replaced = await store.record_plan(
            user_id, plan, workspace_id=workspace_id, thread_id=thread_id
        )
        await publish_pack_event(
            user_id, PACK, PLANS_CHANGED, change="recorded", plan_id=str(row["plan_id"])
        )
        rs = ", ".join(
            f"{s['label']} {'/'.join(f'{r}R' for r in s['r_multiples'])}"
            for s in row["setups"]
        )
        note = f" It replaces the open {plan.instrument} plan." if replaced else ""
        return f"On the Desk: {plan.instrument} plan, {len(plan.setups)} setups ({rs}), until {plan.valid_until}.{note}"

    return StructuredTool.from_function(
        coroutine=track_plan,
        name=TRACK,
        description=_DESCRIPTION,
        args_schema=PlanIn,
        # The schema is checked before the call; a refused plan goes back to
        # the agent as a sentence it can act on, not a traceback.
        handle_validation_error=_refusal,
    )
