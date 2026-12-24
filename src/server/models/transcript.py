"""Saved conversation ranges and side chat responses."""

from typing import Literal
from uuid import UUID

from pydantic import BaseModel


class SideChatCreated(BaseModel):
    thread_id: UUID


class SideChatSummary(SideChatCreated):
    title: str | None


class TranscriptOutput(BaseModel):
    thread_id: str
    from_turn: int
    to_turn: int
    text: str


class NotShared(BaseModel):
    kind: Literal["not_shared"] = "not_shared"
    missing: list[str]


class NoNewTurns(BaseModel):
    kind: Literal["no_new_turns"] = "no_new_turns"


class SharedRange(BaseModel):
    from_turn: int
    to_turn: int
    bookmark: str
    more: bool
    reset_prefixes: list[str] | None = None


class Reference(SharedRange):
    kind: Literal["reference"] = "reference"


class Quote(SharedRange):
    kind: Literal["quote"] = "quote"
    text: str
