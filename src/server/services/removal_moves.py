"""Removing a computer once what its owner keeps has moved off it.

A user has one move at a time, so the workspaces go one after another and
Home last, each move claimed as the one before it is settled. What is left to
do rides on the computer's row (``database.computer.REMOVAL_INTENT``), written
with each move's claim: a tab closed or a worker lost midway stops nothing.
"""

from __future__ import annotations

import contextlib
import logging
from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional

from pydantic import BaseModel, Field

from src.server.contracts.computer_errors import ComputerRemovalRefused, Retirement
from src.server.database.computer import (
    REMOVAL_INTENT,
    RemovalClaim,
    end_removal_intent,
    get_computer,
    list_removals_after_moves,
    renew_removal_intent,
    take_removal_intent,
)
from src.server.database.workspace import get_live_workspace_ids_for_computer
from src.server.database.workspace_move import MoveRefused, check_moves_off
from src.server.services.workspace_move import MOVE_MESSAGES

logger = logging.getLogger(__name__)

_MOVING_WORKSPACES = "moving_workspaces"
_WAITING_FOR_HOME = "waiting_for_home"
_CANCELLED = {
    _MOVING_WORKSPACES: "The move was cancelled, so this computer stays.",
    _WAITING_FOR_HOME: "Home's move was cancelled, so this computer stays.",
}


class RemovalPlan(BaseModel):
    """What the owner asked of a removal, as the intent on the computer keeps it."""

    move_to: Optional[str] = None
    #: Those still to go, the one moving first.
    move_workspaces: List[str] = Field(default_factory=list)
    to_move: int = 0
    moved: int = 0
    #: Where Home goes, for the primary.
    home_to: Optional[str] = None
    #: The owner was told the computer can't be reached and agreed to its last
    #: backups. Without it a machine lost midway stops the removal, since what
    #: changed there after the backup would be left behind unsaid.
    from_backup: bool = False
    delete_workspaces: List[str] = Field(default_factory=list)
    delete_files: bool = False
    remove_key: bool = True

    def so_far(self) -> Dict[str, int]:
        return {"moved": self.moved, "to_move": self.to_move} if self.to_move else {}


class _HoldLost(Exception):
    """Another worker, or its owner's new request, has the removal since."""


@dataclass
class _Hold:
    """This worker's hold on a removal it settles (``take_removal_intent``)."""

    computer_id: str
    taken_at: str

    async def renew(self) -> None:
        stamp = await renew_removal_intent(self.computer_id, self.taken_at)
        if stamp is None:
            raise _HoldLost(self.computer_id)
        self.taken_at = stamp


def _not_moved(step: Mapping[str, Any], code: str, message: Optional[str] = None) -> Dict[str, Any]:
    """How a removal ends at a ``step`` whose move could not start or failed."""
    plan = RemovalPlan.model_validate(step)
    error = {"code": code, "message": message or MOVE_MESSAGES.get(code, MOVE_MESSAGES["unknown"])}
    if step["state"] == _WAITING_FOR_HOME:
        return {"state": "home_did_not_move", **plan.so_far(), "error": error}
    return {
        "state": "workspaces_not_moved",
        **plan.so_far(),
        "workspace_id": step["workspace_id"],
        "workspace_name": step.get("workspace_name"),
        "error": error,
    }


@contextlib.contextmanager
def _named_by(step: Mapping[str, Any]):
    """A refusal of ``step``'s move says which workspace it was."""
    try:
        yield
    except MoveRefused as e:
        e.workspace_name = e.workspace_name or step.get("workspace_name")
        raise


class RemovalMovesMixin:
    """The moves ahead of a computer's removal, for ``WorkspaceManager``."""

    async def check_removal_moves(self, computer: Dict[str, Any], plan: RemovalPlan) -> None:
        """Refuse a plan whose moves could not start whatever stops running on
        ``computer``, for a caller about to stop it. Each claim decides again.

        Raises:
            MoveRefused: as the claim would refuse.
        """
        from src.server.services.ssh_tunnel_reach import computer_unreachable

        step = await self._next_step(computer, plan)
        if step is None:
            return
        with _named_by(step):
            from_backup = await computer_unreachable(computer)
            if from_backup and not plan.from_backup:
                raise MoveRefused("source_unavailable")
            for target in {plan.move_to, plan.home_to} - {None}:
                if await computer_unreachable(await get_computer(target)):
                    raise MoveRefused("target_unreachable")
            await check_moves_off(
                str(computer["user_id"]),
                str(computer["computer_id"]),
                step["move_workspaces"],
                move_to=plan.move_to,
                home_to=plan.home_to,
                from_backup=from_backup,
            )

    async def move_then_remove(
        self, computer: Dict[str, Any], plan: RemovalPlan
    ) -> Optional[Dict[str, Any]]:
        """Start the first move of ``plan``, the computer removed once all have
        ended (``remove_after_moves``), and return the move's row. None when
        nothing had to move, or Home had only to be rebound: the caller then
        removes the computer as any other.

        Raises:
            MoveRefused: the first one can't move; nothing was changed.
        """
        plan = plan.model_copy(update={"to_move": len(plan.move_workspaces)})
        step = await self._next_step(computer, plan)
        if step is None:
            return None
        with _named_by(step):
            return await self._start_step(computer, step)

    async def _next_step(
        self, computer: Dict[str, Any], plan: RemovalPlan
    ) -> Optional[Dict[str, Any]]:
        """The intent to record for the next move, a workspace before Home;
        None once nothing is left to go. A workspace its owner deleted or
        moved off meanwhile is passed over."""
        here = set(
            await get_live_workspace_ids_for_computer(
                str(computer["computer_id"]), exclude_stand_in=True
            )
        )
        left = [i for i in plan.move_workspaces if i in here]
        intent = {**plan.model_dump(), "move_workspaces": left}
        if left:
            row = await self.workspace_row(left[0]) or {}
            return {
                **intent,
                "state": _MOVING_WORKSPACES,
                "workspace_id": left[0],
                "workspace_name": row.get("name"),
            }
        if plan.home_to and computer.get("is_primary"):
            return {**intent, "state": _WAITING_FOR_HOME}
        return None

    async def _start_step(
        self, computer: Dict[str, Any], step: Dict[str, Any], taken_at: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """Claim ``step``'s move and run it in the background; None when Home
        had nothing to move and the primary changed now. ``taken_at`` is the
        stamp of the worker settling the move before it (``RemovalClaim``).

        Raises:
            MoveRefused: as the move would refuse.
        """
        from src.server.services.ssh_tunnel_reach import computer_unreachable

        computer_id = str(computer["computer_id"])
        user_id = str(computer["user_id"])
        from_backup = await computer_unreachable(computer)
        if from_backup and not step["from_backup"]:
            raise MoveRefused("source_unavailable")
        removal = RemovalClaim(computer_id, step, taken_at)

        async def then() -> None:
            await self.remove_after_moves(computer_id)

        if step["state"] == _WAITING_FOR_HOME:
            move = await self.make_primary(
                user_id,
                step["home_to"],
                from_backup=from_backup,
                then=then,
                removal=removal,
            )
        else:
            move = await self.move_for_removal(
                user_id,
                step["workspace_id"],
                step["move_to"],
                from_backup=from_backup,
                then=then,
                removal=removal,
            )
        if move is not None:
            logger.info(
                "Computer %s is removed once move %s (%s) and any after it commit",
                computer_id, move["move_id"], step["state"],
            )
        return move

    async def remove_after_moves(self, computer_id: Optional[str] = None) -> None:
        """Carry on every removal waiting on a move off its computer once
        that move has ended, or only ``computer_id``'s.

        Run when the move's runner ends and by every worker's sweep, so one
        whose runner died is settled after a restart; each removal is taken
        by one worker at a time (``take_removal_intent``). Moved: the next
        workspace goes, then Home, then the computer is removed as its owner
        asked, a busy one left for the next pass. Not moved: the computer
        stays, and ``removal`` says why.
        """
        try:
            rows = await list_removals_after_moves(computer_id)
        except Exception:
            logger.exception("Could not list the removals waiting on a move")
            return
        for row in rows:
            removing = str(row["computer_id"])
            intent = row["config"][REMOVAL_INTENT]
            taken_at = await take_removal_intent(removing, intent["move_id"])
            if taken_at is None:
                continue
            hold = _Hold(removing, taken_at)
            ended = None
            try:
                ended = await self._settle_removal(row, intent, hold)
            except _HoldLost:
                logger.warning("Left the removal of computer %s to who has it since", removing)
                continue
            except Exception:
                logger.exception(
                    "Could not carry on removing computer %s after move %s",
                    removing, intent["move_id"],
                )
            if ended is not None:
                logger.info(
                    "Removal of computer %s after move %s: %s",
                    removing, intent["move_id"], ended["state"],
                )
            # A move started for it since replaced what was taken here.
            await end_removal_intent(removing, hold.taken_at, ended)

    async def _settle_removal(
        self, row: Dict[str, Any], intent: Dict[str, Any], hold: _Hold
    ) -> Optional[Dict[str, Any]]:
        """How the removal ended now that the move it waited on has, or None
        while it goes on: another move started, or the computer is busy."""
        if row["move_phase"] == "cancelled":
            return _not_moved(intent, "cancelled", _CANCELLED[intent["state"]])
        if row["move_phase"] != "done":
            error = row.get("move_error") or {}
            return _not_moved(intent, error.get("code") or "unknown", error.get("message"))

        plan = RemovalPlan.model_validate(intent)
        if intent["state"] == _MOVING_WORKSPACES:
            plan.moved += 1
            plan.move_workspaces.remove(intent["workspace_id"])
        step = await self._next_step(row, plan)
        if step is not None:
            try:
                if await self._start_step(row, step, hold.taken_at) is not None:
                    return None
            except MoveRefused as e:
                return _not_moved(step, e.code)
        try:
            removed = await self.remove_computer_for_owner(
                row,
                plan.delete_workspaces,
                delete_files=plan.delete_files,
                remove_key=plan.remove_key,
                go_ahead=hold.renew,
            )
        except ValueError:
            # Removed meanwhile by its owner, which a read of it answers.
            return None
        except ComputerRemovalRefused as e:
            if e.code is Retirement.BUSY:
                return None
            return {
                "state": "not_removed",
                **plan.so_far(),
                "error": {"code": str(e.code), "message": str(e)},
            }
        # What a removal answering at once would have said, for its owner to
        # read off the row it leaves.
        return {
            "state": "removed",
            **plan.so_far(),
            "removed": removed.response().model_dump(mode="json"),
        }
