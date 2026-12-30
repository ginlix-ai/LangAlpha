"""The body that chooses the workspaces a connector or a skill is on in."""

from __future__ import annotations

from uuid import UUID

from pydantic import BaseModel, Field, StrictBool, model_validator


class WorkspaceSelectionInput(BaseModel):
    """Only what the user changed: a workspace left out keeps its own switch,
    so two people's edits, or a list read a minute ago, undo nothing."""

    workspaces: dict[UUID, StrictBool] = Field(default_factory=dict, max_length=2000)
    #: Whether workspaces created from now on start with it on.
    new_workspaces: StrictBool | None = None

    model_config = {"extra": "forbid"}

    @model_validator(mode="after")
    def _says_something(self) -> "WorkspaceSelectionInput":
        if not self.workspaces and self.new_workspaces is None:
            raise ValueError("Nothing to update")
        return self

    @property
    def by_id(self) -> dict[str, bool]:
        return {str(ws): on for ws, on in self.workspaces.items()}

    @property
    def switches_on(self) -> bool:
        return any(self.workspaces.values())
