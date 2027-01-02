"""Connection changes requested from ChatGPT settings."""

from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field

Method = Literal["official", "codex"]


class Target(BaseModel):
    computer_id: UUID
    method: Method = "official"


class Change(Target):
    action: Literal["prepare", "select", "logout", "remove"]
    expected_account: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    expected_revision: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")
