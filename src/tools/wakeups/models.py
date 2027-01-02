"""The argument schema `schedule_wakeup` shows the model.

The model sees the strict schema (``extra="forbid"``, no per-argument
descriptions on the top-level arguments), but the tool validates the raw call
itself so a bad entry is refused in the drafted wording rather than by a
generic pydantic error. These models therefore exist to be rendered, and
``check_trigger`` in ``schedule`` is what decides.
"""

from __future__ import annotations

import re
from functools import cache
from typing import Any, Dict, List, Literal, NotRequired, Optional, Union

from pydantic import BaseModel, ConfigDict, Field, create_model, field_validator

from harness.agent.middleware.wakeups import QuietMark
from src.server.services.checks import STEPS_MAX
from src.tools.wakeups.wording import (
    ALL_KINDS,
    CHECK_DOC,
    CHECK_FIELDS,
    ORDER_TARGET_FIELDS,
    PRICE_PCT_FROM,
    TRIGGER_FIELDS,
    trigger_fields,
    trigger_model_doc,
)


class PriceTarget(BaseModel):
    """Set exactly one of above, below, pct_up, pct_down."""

    model_config = ConfigDict(extra="forbid")

    symbol: str = Field(description="Ticker, spelled as you would watch it.")
    above: Optional[float] = Field(
        default=None, description="Alert when the price rises to this level."
    )
    below: Optional[float] = Field(
        default=None, description="Alert when the price falls to this level."
    )
    pct_up: Optional[float] = Field(
        default=None, description="Alert on a rise of this many percent (3 means 3%)."
    )
    pct_down: Optional[float] = Field(
        default=None, description="Alert on a fall of this many percent (3 means 3%)."
    )
    pct_from: Optional[Literal["previous_close", "now"]] = Field(
        default=None, description=PRICE_PCT_FROM
    )


class OrderTarget(BaseModel):
    """An order placed outside this conversation, such as in the user's own account."""

    model_config = ConfigDict(extra="forbid")

    id: str = Field(description=ORDER_TARGET_FIELDS["id"])
    brokerage: str = Field(description=ORDER_TARGET_FIELDS["brokerage"])
    account: str = Field(description=ORDER_TARGET_FIELDS["account"])


class WakeupCheck(BaseModel):
    __doc__ = CHECK_DOC

    model_config = ConfigDict(extra="forbid")

    ask: Optional[str] = Field(default=None, min_length=1, max_length=1000, description=CHECK_FIELDS["ask"])
    script: Optional[str] = Field(default=None, min_length=1, max_length=300, description=CHECK_FIELDS["script"])
    agent: Optional[str] = Field(default=None, min_length=1, max_length=4000, description=CHECK_FIELDS["agent"])
    data: Optional[List[str]] = Field(default=None, min_length=1, max_length=10, description=CHECK_FIELDS["data"])
    steps: Optional[int] = Field(default=None, ge=1, le=STEPS_MAX, description=CHECK_FIELDS["steps"])
    model: Optional[str] = Field(default=None, min_length=1, max_length=120, description=CHECK_FIELDS["model"])

    @field_validator("script")
    @classmethod
    def _path_alone(cls, script: Optional[str]) -> Optional[str]:
        """The path, where the command that runs it was written."""
        return script and re.sub(r"^\s*python3?\s+(?=\S)", "", script)


_FIELD_TYPES = {
    "label": Optional[str],
    "at": Optional[str],
    "cron": Optional[str],
    "until": Optional[str],
    "timezone": Optional[str],
    "check": Optional[WakeupCheck],
    "price": Optional[PriceTarget],
    "order": Optional[Union[str, OrderTarget]],
}
# A new wording key must come with a type, or the schema silently drops it.
assert list(TRIGGER_FIELDS) == list(_FIELD_TYPES), list(TRIGGER_FIELDS)

LABEL_MAX = 40


@cache
def trigger_model(kinds: tuple[str, ...]) -> type[BaseModel]:
    """One trigger entry where ``kinds`` are offered. A kind the deployment
    does not have is no field at all, so the model is never shown it and an
    entry naming it is refused as an unknown field."""
    return create_model(
        "WakeupTrigger",
        __config__=ConfigDict(extra="forbid"),
        __doc__=trigger_model_doc(kinds),
        **{
            key: (
                _FIELD_TYPES[key],
                Field(
                    default=None,
                    description=TRIGGER_FIELDS[key],
                    **({"max_length": LABEL_MAX} if key == "label" else {}),
                ),
            )
            for key in trigger_fields(kinds)
        },
    )


@cache
def args_model(kinds: tuple[str, ...]) -> type[BaseModel]:
    """The arguments of `schedule_wakeup` where ``kinds`` are offered."""
    return create_model(
        "ScheduleWakeupArgs",
        __doc__="Arguments of `schedule_wakeup`; every one optional, none described.",
        triggers=(Optional[list[trigger_model(kinds)]], None),  # type: ignore[misc]
        cancel=(Optional[Union[list[str], str]], None),
        quiet=(Optional[str], None),
    )


# With every kind, as the deployment that runs them all builds them.
ScheduleWakeupArgs = args_model(ALL_KINDS)


class WakeupArtifact(QuietMark):
    """What a `schedule_wakeup` result carries beside its text: the quiet
    mark, then ``set`` and ``cancelled``, what this call did, in the
    listing's shape, so the transcript says what each call did and names a
    quiet turn's changes as the Status panel does. An accepted quiet also
    sets ``ends_turn`` (``harness.agent.wire.ENDS_TURN``), which ends the
    run once its step is done."""

    set: List[Dict[str, Any]]
    cancelled: List[Dict[str, Any]]
    ends_turn: NotRequired[bool]
