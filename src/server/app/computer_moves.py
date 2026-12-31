"""Moving a whole computer to another one.

Endpoints:
- POST   /api/v1/computers/{computer_id}/move - Back up and report, 202
- GET    /api/v1/computers/{computer_id}/move - Where it stands, with its report
- GET    /api/v1/computers/{computer_id}/move/needs - The disk it needs where it goes
- POST   /api/v1/computers/{computer_id}/move/go - Go on from the report, 202
- DELETE /api/v1/computers/{computer_id}/move - Cancel it

Signed-in sessions alone: a move stops work and changes where files live, so
no computer's token starts one.
"""

from __future__ import annotations

import contextlib
import logging
from typing import Optional

from fastapi import APIRouter, HTTPException, Query

from src.server.app import computers
from src.server.database.computer import get_computer
from src.server.database.computer_move import latest_computer_moves
from src.server.database.workspace_file import (
    get_live_project_sizes_for_computer,
    last_backup_at,
)
from src.server.database.workspace_move import MoveRefused
from src.server.models.computer_move import ComputerMoveConfirm, ComputerMoveRequest
from src.server.models.computer_move_state import ComputerMoveNeeds, ComputerMoveOut
from src.server.services import computer_move_requests as requests
from src.server.services.computer_move import computer_move_from_row, computer_move_refusal
from src.server.services.computer_room import disk_needed, disk_needed_beside
from src.server.services.runs.computer_stop import running_threads
from src.server.utils.api import CurrentUserId

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/computers", tags=["Computers"])

# What work on the computer can be the cause of.
_HELD_BY_WORK = frozenset({"turn_active", "command_running"})


@contextlib.asynccontextmanager
async def _refusals(computer_id: str, user_id: str):
    """A refusal as ``{code, message}``: one for work running there names its
    threads, and one for a computer out of reach says when it was backed up."""
    async with computers._computer_action_errors("move", computer_id):
        try:
            yield
        except MoveRefused as e:
            logger.warning("Refused to move computer %s: %s", computer_id, e.code)
            detail = computer_move_refusal(e)
            if e.code in _HELD_BY_WORK:
                detail["running"] = await running_threads(computer_id, user_id)
            if e.code == "source_unavailable":
                at = await last_backup_at(computer_id)
                detail["backup_at"] = at.isoformat() if at else None
            raise HTTPException(
                status_code=404 if e.code == "not_found" else 409, detail=detail
            ) from None


@router.post("/{computer_id}/move", response_model=ComputerMoveOut, status_code=202)
async def start_computer_move(
    computer_id: str, request: ComputerMoveRequest, x_user_id: CurrentUserId
):
    """Back the computer up for a move, and report what the backup misses.

    Nothing moves yet: the report waits in ``ready`` for ``move/go``. New
    messages on its workspaces are held while the backup runs. A 409 says why
    it can't start, with ``running`` naming the threads ``stop_running`` would
    stop, and ``backup_at`` the backup ``from_backup`` would move from.
    """
    async with _refusals(computer_id, x_user_id):
        computer = await computers.owned_computer(computer_id, x_user_id)
        move = await requests.ask_for_move(
            computers._computer_manager(), computer, request, x_user_id
        )
    logger.info(
        "Accepted move %s of computer %s for user %s", move["move_id"], computer_id, x_user_id
    )
    return computer_move_from_row(move)


@router.get("/{computer_id}/move", response_model=Optional[ComputerMoveOut])
async def get_computer_move(computer_id: str, x_user_id: CurrentUserId):
    """The computer's last move and how it stands or ended; null when none was asked."""
    computer = await get_computer(computer_id, include_deleted=True)
    computers.require_computer_owner(computer, user_id=x_user_id)
    computer_id = str(computer["computer_id"])
    row = (await latest_computer_moves([computer_id], report=True)).get(computer_id)
    move = computer_move_from_row(row, report=True)
    if move and move.error and move.error.code == "source_unavailable":
        move.backup_at = await last_backup_at(computer_id)
    return move


@router.get("/{computer_id}/move/needs", response_model=ComputerMoveNeeds)
async def get_computer_move_needs(computer_id: str, x_user_id: CurrentUserId):
    """What to offer to move to, before a backup says it exactly."""
    computer = await get_computer(computer_id)
    computers.require_computer_owner(computer, user_id=x_user_id)
    sizes = await get_live_project_sizes_for_computer(computer_id)
    return ComputerMoveNeeds(
        new_bytes=disk_needed(sizes), beside_bytes=disk_needed_beside(sizes)
    )


@router.post("/{computer_id}/move/go", response_model=ComputerMoveOut, status_code=202)
async def go_on_with_computer_move(
    computer_id: str, request: ComputerMoveConfirm, x_user_id: CurrentUserId
):
    """Move the computer whose report the owner read.

    What changed since the backup is copied first, with new messages held
    again. A file that can't be saved now and was not in the report sends the
    move back to ``ready`` with it named.
    """
    async with _refusals(computer_id, x_user_id):
        computer = await computers.owned_computer(computer_id, x_user_id)
        move = await requests.go_on_with_move(
            computers._computer_manager(), computer, request, x_user_id
        )
    return computer_move_from_row(move)


@router.delete("/{computer_id}/move", response_model=ComputerMoveOut)
async def cancel_move(
    computer_id: str,
    x_user_id: CurrentUserId,
    move_id: str = Query(description="The move, so another begun since is left alone"),
):
    """Cancel the move while nothing of the computer itself has changed. A
    workspace that had moved stays where it went."""
    async with _refusals(computer_id, x_user_id):
        await computers.owned_computer(computer_id, x_user_id)
        cancelled = await requests.cancel_move(computer_id, move_id, x_user_id)
    return computer_move_from_row(cancelled)
