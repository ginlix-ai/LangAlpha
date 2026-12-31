"""Where a computer's move stands, as a client reads it.

Apart from the requests (``computer_move``), since a computer's own response
carries it.
"""

from datetime import datetime
from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, Field

ComputerMovePhase = Literal[
    "backing_up", "ready", "moving", "starting", "done", "failed", "cancelled"
]


class ComputerMoveFile(BaseModel):
    workspace_id: str
    workspace: str
    path: str
    reason: str = Field(description="As an ``UnsavedFileOut`` gives it")
    size: Optional[int] = None


class ComputerMoveReport(BaseModel):
    unsaved: List[ComputerMoveFile] = Field(default_factory=list)
    unsaved_count: int = 0
    packages: List[str] = Field(
        default_factory=list, description="Installed on the computer, by name"
    )
    outside: List[str] = Field(
        default_factory=list, description="Files and folders outside its workspaces"
    )
    left_out: List[str] = Field(
        default_factory=list, description="Folders a backup leaves out, such as node_modules"
    )
    needs_bytes: Optional[int] = None
    has_bytes: Optional[int] = Field(None, description="Null while it is not known")
    backup_at: Optional[datetime] = Field(
        None, description="When the backup it moves from was made, for a move from_backup"
    )


class ComputerMoveError(BaseModel):
    code: str
    message: str = Field(description="A sentence the user can be shown as is")
    workspace_name: Optional[str] = None


class ComputerMoveNeeds(BaseModel):
    """The disk a move needs where it goes, by what was last backed up."""

    new_bytes: int = Field(description="The disk of a computer made for it")
    beside_bytes: int = Field(description="Free disk on a computer that is there")


class ComputerMoveOut(BaseModel):
    move_id: str
    source_computer_id: str
    target_computer_id: Optional[str] = None
    target_kind: Optional[str] = Field(
        None, description="The provider it goes to, where the computer itself is switched"
    )
    target_name: Optional[str] = None
    target_tier: Optional[str] = Field(None, description="The size of a new computer")
    back: bool = False
    from_backup: bool = False
    phase: ComputerMovePhase
    done_count: int = 0
    total_count: int = 0
    report: Optional[ComputerMoveReport] = None
    error: Optional[ComputerMoveError] = None
    backup_at: Optional[datetime] = Field(
        None,
        description="After source_unavailable: the backup a move could still be made from",
    )
    created_at: datetime
    finished_at: Optional[datetime] = None


class KeptComputer(BaseModel):
    """The cloud computer a move left, kept to move back to."""

    kind: str
    until: datetime

    @classmethod
    def of(cls, config: Optional[Dict[str, Any]], key: str) -> Optional["KeptComputer"]:
        left = (config or {}).get(key) or {}
        if left.get("gone") or not left.get("until"):
            return None
        return cls(kind=left["kind"], until=left["until"])
