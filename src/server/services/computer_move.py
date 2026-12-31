"""The one mapping from a computer's move, and its refusals, to what the client is told.

Apart from the computer manager, as a workspace move's mapping is
(``workspace_move``), so a router reading a move on every poll needs none of
the runner.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Any, Dict, Optional

from harness.core.sandbox import unanswered_code
from src.server.contracts.computer_errors import ComputerBusyError, KindMoveRefused
from src.server.database.computer_move import moving_with_computer
from src.server.database.workspace_move import MoveRefused
from src.server.models.computer_move_state import (
    ComputerMoveError,
    ComputerMoveFile,
    ComputerMoveOut,
    ComputerMoveReport,
)
from src.server.services.persistence.sync_result import BackupIncomplete
from src.server.services.workspace_move import MOVE_MESSAGES, MoveNoRoom, MoveSourceUnavailable

COMPUTER_MOVE_MESSAGES: Dict[str, str] = {
    **MOVE_MESSAGES,
    "not_found": "Computer not found.",
    "same_computer": "Pick another computer to move to.",
    "same_provider": "This computer is already there. Change its size instead.",
    "never_started": "This computer has never started, so it has nothing to move.",
    "needs_computer": "A computer of your own moves to one that is there or to a new one.",
    "not_ready": "This move changed since you read it. Look at it again.",
    "nothing_kept": "The old computer is no longer kept, so there is nothing to move back to.",
    "no_backup": "One of its workspaces has no backup to move from.",
    "target_full": "That computer doesn't have enough free disk. Pick a larger one.",
    "turn_active": "Work is running on this computer. Stop it or wait for it to finish.",
    "command_running": "A command is running on this computer. Stop it or wait for it to end.",
    "move_in_progress": "Another move is running. Wait for it to finish, then try again.",
    "source_unavailable": "This computer didn't start, so its files couldn't be copied.",
    "backup_incomplete": "This computer's files couldn't be backed up. Try again in a moment.",
    "start_failed": "The new computer didn't start. Nothing was changed.",
    "stayed_stopped": "The computer moved, but it didn't start. Try starting it.",
    "interrupted": "The move was interrupted. Try again.",
    "unknown": "The move failed. Try again.",
}

#: How long a message waits for a move to be done with the files it reads.
#: Past it the message is refused, as one is on a workspace moving alone.
_MESSAGE_WAITS_S = 300.0
_MESSAGE_LOOKS_EVERY_S = 1.0

#: How many of a report's files a client is sent; the count is of them all.
_FILES_SHOWN = 200


def computer_move_error(exc: BaseException) -> Dict[str, Any]:
    """The code a failed move records; what went wrong in detail stays in the log."""
    code = "unknown"
    name = getattr(exc, "workspace_name", None)
    if isinstance(exc, asyncio.CancelledError):
        code = "interrupted"
    elif isinstance(exc, MoveSourceUnavailable) or unanswered_code(exc):
        code = "source_unavailable"
    elif isinstance(exc, MoveNoRoom):
        code = "no_room"
    elif isinstance(exc, BackupIncomplete):
        code = "backup_incomplete"
    elif isinstance(exc, ComputerBusyError):
        code = "busy"
    elif isinstance(exc, MoveRefused) and exc.code in COMPUTER_MOVE_MESSAGES:
        code = exc.code
    elif isinstance(exc, KindMoveRefused):
        code = "target_unavailable"
    return {"code": code, **({"workspace_name": name} if name else {})}


def computer_move_refusal(e: MoveRefused) -> Dict[str, Any]:
    """The ``{code, message}`` a refusal answers with."""
    message = COMPUTER_MOVE_MESSAGES.get(e.code, COMPUTER_MOVE_MESSAGES["unknown"])
    if e.code == "no_backup" and e.workspace_name:
        message = f'"{e.workspace_name}" has no backup to move from.'
    return ComputerMoveError(
        code=e.code,
        message=message,
        workspace_name=e.workspace_name,
    ).model_dump(mode="json")


def _report_out(report: Optional[Mapping[str, Any]]) -> Optional[ComputerMoveReport]:
    if not report:
        return None
    unsaved = report.get("unsaved") or []
    return ComputerMoveReport(
        **{k: v for k, v in report.items() if k != "unsaved"},
        unsaved=[ComputerMoveFile(**f) for f in unsaved[:_FILES_SHOWN]],
        unsaved_count=len(unsaved),
    )


def computer_move_from_row(
    row: Optional[Mapping[str, Any]], *, report: bool = False
) -> Optional[ComputerMoveOut]:
    """The move as a client reads it, one whose runner was lost while it could
    not have changed anything read as failed. ``report`` includes the lists,
    which only the move's own route answers with."""
    if row is None:
        return None
    phase, error = row["phase"], row.get("error")
    if row.get("stale") and phase == "backing_up":
        phase, error = "failed", {"code": "interrupted"}
    if error is not None:
        code = error.get("code")
        code = code if code in COMPUTER_MOVE_MESSAGES else "unknown"
        error = ComputerMoveError(
            code=code,
            message=COMPUTER_MOVE_MESSAGES[code],
            workspace_name=error.get("workspace_name"),
        )
    target = row.get("target") or {}
    return ComputerMoveOut(
        move_id=str(row["move_id"]),
        source_computer_id=str(row["source_computer_id"]),
        target_computer_id=(
            str(row["target_computer_id"]) if row.get("target_computer_id") else None
        ),
        target_kind=target.get("kind"),
        target_name=target.get("name"),
        target_tier=target.get("resource_tier"),
        back=bool(target.get("back")),
        from_backup=bool(row.get("from_backup")),
        phase=phase,
        done_count=row.get("done_count") or 0,
        total_count=row.get("total_count") or 0,
        report=_report_out(row.get("report")) if report else None,
        error=error,
        created_at=row["created_at"],
        finished_at=row.get("finished_at"),
    )


async def wait_out_computer_move(workspace_id: str) -> None:
    """Hold a message until the move of its workspace's computer lets work on."""
    deadline = asyncio.get_running_loop().time() + _MESSAGE_WAITS_S
    while asyncio.get_running_loop().time() < deadline:
        await asyncio.sleep(_MESSAGE_LOOKS_EVERY_S)
        if not await moving_with_computer(workspace_id):
            return
