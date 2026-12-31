"""Requests for moving a whole computer to another one.

A move is accepted with a 202 and runs after the response: first a backup,
whose report waits in ``ready`` for the owner to go on, then the move itself.
Every state is read back from ``GET /computers/{id}/move``.
"""

from typing import Optional

from pydantic import BaseModel, Field, model_validator

from src.server.models.computer import ComputerSize


class NewComputerTarget(BaseModel):
    """A cloud computer to build for the move."""

    kind: str
    resource_tier: str = "standard"
    spec: Optional[ComputerSize] = None
    name: Optional[str] = Field(None, max_length=255)


class ComputerMoveRequest(BaseModel):
    """Where the computer goes: one that is there, a new one, or back to the
    one its last move left."""

    computer_id: Optional[str] = None
    new: Optional[NewComputerTarget] = None
    back: bool = False
    from_backup: bool = Field(
        False,
        description=(
            "Use the last backup without reaching the computer, for one that "
            "does not answer"
        ),
    )
    stop_running: bool = Field(
        False, description="Stop the chats, subagents and commands running on it first"
    )

    @model_validator(mode="after")
    def _one_target(self) -> "ComputerMoveRequest":
        if sum((self.computer_id is not None, self.new is not None, self.back)) != 1:
            raise ValueError("Name one of computer_id, new or back")
        return self


class ComputerMoveConfirm(BaseModel):
    move_id: str = Field(description="The move whose report the owner read")
    without: int = Field(
        0,
        description=(
            "How many files the report the owner read could not save, which "
            "they agree to leave; a report that changed since is refused"
        ),
    )
    stop_running: bool = False
