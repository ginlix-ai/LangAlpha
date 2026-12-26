"""A thread's background commands as the web reads them: tool cards and the
tray chip, and the live progress of its running jobs.

A tool card finds its command by ``tool_call_id``, the call that started it.
Copy names a command by its ``description``, never its id.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import Any, List, Literal, Optional

from pydantic import BaseModel, Field, field_validator, model_validator

from harness.core.sandbox.jobs.protocol import ProgressRecord

CommandStatus = Literal["running", "completed", "failed", "stopped"]

#: Why a failed command failed: a non-zero exit, its computer stopped under
#: it, it ended with no exit recorded while its computer ran (killed from
#: outside), or it was stopped an hour after its turn ended.
FailureReason = Literal["exit", "lost", "vanished", "after_turn_limit"]

#: Who asked a running command to stop, as ``stopped_by`` records it: the
#: agent, the user, its thread archived or deleted, its workspace deleted, the
#: after-turn hour, the account suspended, or the person who ran it no longer
#: a member of the shared workspace. A stopped command keeps the mark; one the
#: hour stopped ends ``failed`` and loses it.
StopMark = Literal[
    "agent", "user", "archive", "delete", "workspace", "after_turn_limit", "suspended",
    "removed",
]


class ProgressRecordOut(ProgressRecord):
    """A slot's latest record: ``at`` when the server read the change it
    holds (epoch seconds) and ``age_s`` how long before this answer, both by
    server time, so a client tells a quiet slot by neither clock of its
    own. A field the line did not give is left out of the answer
    (``response_model_exclude_none``), never sent as null."""

    at: float
    age_s: float


class CommandOut(BaseModel):
    command_id: str
    tool: Literal["Bash", "ExecuteCode"]
    description: Optional[str] = None
    status: CommandStatus
    exit_code: Optional[int] = None
    failure_reason: Optional[FailureReason] = None
    tool_call_id: Optional[str] = None
    log_path: str
    started_at: datetime
    handed_off_at: datetime
    ended_at: Optional[datetime] = None
    # A stop is under way that the server finishes on its own, as when it
    # could not reach the computer yet: the row is marked and still running.
    stopping: bool = False

    @field_validator("description", mode="before")
    @classmethod
    def _no_blank_description(cls, value: Optional[str]) -> Optional[str]:
        # The row stores no description as "": copy reads a missing one.
        return value or None

    @model_validator(mode="before")
    @classmethod
    def _stopping_from_mark(cls, row: Any) -> Any:
        # A running row's ``stopped_by`` is that stop's mark; the mark itself
        # stays on the server.
        if isinstance(row, Mapping) and "stopping" not in row:
            marked = row.get("status") == "running" and row.get("stopped_by") is not None
            return {**row, "stopping": marked}
        return row


class CommandsResponse(BaseModel):
    thread_id: str
    commands: List[CommandOut] = Field(default_factory=list)


class CommandStopResponse(BaseModel):
    # Whether this stop ended it. False for one that had already ended or
    # been stopped, or whose computer the stop could not reach in time, which
    # the server then finishes on its own.
    stopped: bool
    # The row after the stop.
    command: Optional[CommandOut] = None


class CommandOutputOut(BaseModel):
    """What a command has printed so far: the newest of its log, from the start
    of a line to what it last wrote, with secrets redacted as in the call's
    result."""

    running: bool
    output: str = ""
    # The log holds more, before what is here.
    truncated: bool = False
    # How long it has run, by server time; only for a call still waiting on
    # its command (a background command's row says when it started).
    elapsed_s: Optional[float] = None


class JobProgressOut(BaseModel):
    """A followed job's live progress, before its call hands it off and
    after: each slot's latest record, in the order the slots first appeared;
    none until a first slot is read."""

    command_id: str
    tool_call_id: Optional[str] = None
    #: The lane its call ran on: ``main``, or ``task:<id>`` for a subagent's,
    #: since a call id is unique only within its thread and lane.
    agent: str = "main"
    records: List[ProgressRecordOut] = Field(default_factory=list)


class ThreadProgressResponse(BaseModel):
    jobs: List[JobProgressOut] = Field(default_factory=list)
