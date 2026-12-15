"""A trade plan as the Desk records it, and the checks a plan must pass.

The agent sends levels; this module refuses levels that contradict their own
side (a long whose stop sits above its entry) and computes each target's R
from the middle of the entry zone, so the board never shows an R someone typed.
"""

from __future__ import annotations

from datetime import date
from typing import Literal

from pydantic import BaseModel, Field, field_validator, model_validator


class Setup(BaseModel):
    label: str = Field(
        ...,
        min_length=1,
        max_length=80,
        description="Short name, e.g. 'Sell the range top'.",
    )
    side: Literal["long", "short"]
    entry_low: float = Field(
        ..., gt=0, description="Bottom of the entry zone, or the entry level."
    )
    entry_high: float | None = Field(
        None, gt=0, description="Top of the entry zone; omit for a single level."
    )
    trigger: str | None = Field(
        None,
        max_length=160,
        description="An entry that waits on an event, e.g. 'daily close above 3,780'.",
    )
    stop: float = Field(..., gt=0)
    targets: list[float] = Field(
        ..., min_length=1, max_length=3, description="TP1, TP2 (and TP3), in order."
    )
    window: str | None = Field(
        None, max_length=80, description="When the setup is valid, e.g. 'Mon-Wed'."
    )
    kill_if: str | None = Field(
        None, max_length=200, description="What voids the setup before its stop."
    )
    counter_trend: bool = False

    @model_validator(mode="after")
    def _levels_agree_with_side(self) -> Setup:
        low = self.entry_low
        high = self.entry_high if self.entry_high is not None else self.entry_low
        if high < low:
            raise ValueError(f"{self.label}: entry_high is below entry_low")
        if self.side == "long":
            if self.stop >= low:
                raise ValueError(
                    f"{self.label}: a long's stop must sit below its entry"
                )
            if any(t <= high for t in self.targets):
                raise ValueError(
                    f"{self.label}: a long's targets must sit above its entry"
                )
            ordered = sorted(self.targets)
        else:
            if self.stop <= high:
                raise ValueError(
                    f"{self.label}: a short's stop must sit above its entry"
                )
            if any(t >= low for t in self.targets):
                raise ValueError(
                    f"{self.label}: a short's targets must sit below its entry"
                )
            ordered = sorted(self.targets, reverse=True)
        if self.targets != ordered:
            raise ValueError(f"{self.label}: targets go nearest first")
        return self

    @property
    def entry_mid(self) -> float:
        return (self.entry_low + (self.entry_high or self.entry_low)) / 2

    def r_multiples(self) -> list[float]:
        risk = abs(self.entry_mid - self.stop)
        return [round(abs(t - self.entry_mid) / risk, 2) for t in self.targets]


class Event(BaseModel):
    when: str = Field(
        ...,
        min_length=1,
        max_length=60,
        description="Day and time with zone, e.g. 'Tue 15 Dec 20:30 ICT'.",
    )
    title: str = Field(..., min_length=1, max_length=120)
    action: str | None = Field(
        None, max_length=200, description="What the plan does around it."
    )


class PlanIn(BaseModel):
    instrument: str = Field(
        ...,
        min_length=1,
        max_length=32,
        description=(
            "The market as a trader names it, e.g. 'XAUUSD', 'NVDA', 'EURUSD'; never a feed symbol "
            "such as 'GC=F', which goes in quote_symbol."
        ),
    )
    quote_symbol: str | None = Field(
        None,
        max_length=32,
        description=(
            "Symbol whose live price is on the same venue as the levels: 'GC=F' for gold-futures levels, "
            "'EURUSD' for the pair, a stock's ticker. Leave it out when no symbol quotes that venue "
            "(spot gold): the Desk then shows no price rather than another market's."
        ),
    )
    venue: str = Field(
        ...,
        min_length=1,
        max_length=40,
        description="Where the levels are quoted: 'spot', 'GC futures'.",
    )
    reference_price: float | None = Field(
        None,
        gt=0,
        description=(
            "The price on the plan's venue as you wrote it. It tells an entry the price has yet to reach "
            "from one it has passed, so give it whenever you have it."
        ),
    )
    headline: str = Field(
        ..., min_length=1, max_length=200, description="The plan in one line."
    )
    bias: str = Field(..., min_length=1, max_length=300)
    valid_until: date = Field(..., description="Last day the plan holds.")
    setups: list[Setup] = Field(..., min_length=1, max_length=6)
    rules: list[str] = Field(default_factory=list, max_length=8)
    events: list[Event] = Field(default_factory=list, max_length=10)
    file_path: str | None = Field(
        None, max_length=300, description="The plan's file in the workspace."
    )

    @field_validator("rules")
    @classmethod
    def _short_rules(cls, rules: list[str]) -> list[str]:
        cleaned = [r.strip() for r in rules if r and r.strip()]
        if any(len(r) > 200 for r in cleaned):
            raise ValueError("each rule is at most 200 characters")
        return cleaned

    @field_validator("instrument", "quote_symbol")
    @classmethod
    def _upper(cls, v: str | None) -> str | None:
        return v.strip().upper() if v else v

    def setups_for_storage(self) -> list[dict]:
        return [{**s.model_dump(), "r_multiples": s.r_multiples()} for s in self.setups]
