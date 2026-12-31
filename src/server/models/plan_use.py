"""How much of a subscription plan is used, as the usage meter reads it: a
Claude plan behind a setup token, or a ChatGPT sign-in's."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel

from src.llms.claude_code import PlanWindow


class PlanUse(BaseModel):
    #: The share of the window used, as a fraction.
    used: float
    resets_at: datetime


class PlanHeld(BaseModel):
    #: None where the maker named no window, which holds every model.
    window: PlanWindow | None
    until: datetime
    #: The model family the limit holds (``PLAN_LIMITS``), None for every model.
    family: Literal["opus", "sonnet", "fable"] | None = None
    #: False where the maker said no reset: ``until`` only bounds the hold, and is never shown.
    reset_known: bool = True


class PlanReading(BaseModel):
    """A plan's use as of ``observed_at``: a window the plan does not have, or
    whose reset passed, is none. ``limits``: every limit used up whose reset
    is still ahead."""

    five_hour: PlanUse | None = None
    seven_day: PlanUse | None = None
    limits: list[PlanHeld] = []
    observed_at: datetime


class SubscriptionUsage(PlanReading):
    """A connected subscription's reading, with the account it was read for:
    a client may still hold the status of the one connected before."""

    account_id: str
