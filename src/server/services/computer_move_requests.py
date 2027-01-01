"""What a computer's owner asks of a move: to start one, to go on from its
report, to cancel it. Each checks what the move would be refused for later, so
that nothing is stopped, backed up or created for one that cannot go.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Dict, Optional

from harness.core.sandbox.providers import BROUGHT_KINDS, provider_class
from src.server.database.computer import computer_capacity_lock, get_computer
from src.server.database.computer_move import (
    begin_computer_move,
    cancel_computer_move,
    claim_computer_move,
    latest_computer_moves,
)
from src.server.database.computer_names import name_taken
from src.server.database.home_workspace import get_home_workspace_id
from src.server.database.workspace import get_live_workspace_ids_for_computer
from src.server.database.workspace_file import workspace_never_backed_up
from src.server.database.workspace_move import MoveRefused, check_moves_off
from src.server.database.workspace_names import HOME_FOLDER
from src.server.models.computer_move import ComputerMoveConfirm, ComputerMoveRequest
from src.server.services import computer_allowance
from src.server.services.background_starts import schedule_start
from src.server.services.computer_create import admit_new, choose_size, held_to_totals
from src.server.services.computer_manager._kind_move import moved_original
from src.server.services.platform_client import platform_gating_active
from src.server.services.runs.computer_stop import stop_work_on_computer
from src.server.services.spec_change import SIZED_BY_OWNER
from src.server.services.ssh_tunnel_reach import computer_unreachable


def _run(manager: Any, move: Dict[str, Any]) -> None:
    # By runner too: a move goes through here once for each of its two passes.
    schedule_start(
        f"computer-move:{move['move_id']}:{move['runner_id']}",
        lambda: manager.run_accepted_computer_move(move),
    )


async def ask_for_move(
    manager: Any, computer: Mapping[str, Any], request: ComputerMoveRequest, user_id: str
) -> Dict[str, Any]:
    """The accepted move, its first backup under way.

    Raises:
        MoveRefused: It cannot go, with the code the client words.
        HTTPException: The user's plan does not allow the new computer, or has
            no credits left to start this one.
    """
    computer_id = str(computer["computer_id"])
    if request.from_backup:
        # Home's stand-in stays where the computer does.
        across = request.new is None and not request.back
        if name := await workspace_never_backed_up(computer_id, exclude_stand_in=across):
            # It would arrive empty, with its files left where nobody looks.
            raise MoveRefused("no_backup", name)
    elif await computer_unreachable(computer):
        raise MoveRefused("source_unavailable")
    elif computer.get("status") == "stopped":
        # Its backup starts it. Refused there, it would read as out of reach.
        await computer_allowance.admit_start(computer)
    target: Optional[Dict[str, Any]] = None
    if request.back:
        target = _back_target(computer)
    elif request.new is not None:
        target = await _new_target(manager, computer, request, user_id)
    else:
        await _check_across(computer, str(request.computer_id), request.from_backup, user_id)
    if request.stop_running:
        await stop_work_on_computer(computer_id)
    move = await claim_computer_move(
        user_id=user_id,
        source_computer_id=computer_id,
        target_computer_id=request.computer_id,
        target=target,
        from_backup=request.from_backup,
    )
    _run(manager, move)
    return move


def _back_target(computer: Mapping[str, Any]) -> Dict[str, Any]:
    left = moved_original(computer)
    if not left or left.get("gone") or not left.get("until"):
        raise MoveRefused("nothing_kept")
    return {
        "back": True, "kind": left["kind"],
        "resource_tier": left["resource_tier"], "name": computer.get("name"),
    }


async def _new_target(
    manager: Any, computer: Mapping[str, Any], request: ComputerMoveRequest, user_id: str
) -> Dict[str, Any]:
    """The computer to build for the move, checked as a create checks it."""
    new = request.new
    assert new is not None
    tier = await choose_size(
        user_id, manager.config.sandbox, new.kind, tier=new.resource_tier, spec=new.spec
    )
    if not provider_class(new.kind).recreatable:
        raise MoveRefused("target_unavailable")
    if new.kind == computer["kind"]:
        raise MoveRefused("same_provider")
    name = (new.name or "").strip() or computer.get("name")
    if name != computer.get("name") and (taken := await name_taken(user_id, name)):
        raise taken
    if not provider_class(computer["kind"]).recreatable:
        by_totals = await held_to_totals(user_id, new.kind)
        async with computer_capacity_lock(user_id):
            await _admit(manager, user_id, new.kind, tier, by_totals)
    else:
        await _admit_in_place(manager, computer, new.kind, tier, user_id)
    return {"kind": new.kind, "resource_tier": tier, "name": name}


async def _admit_in_place(
    manager: Any, computer: Mapping[str, Any], kind: str, tier: str, user_id: str
) -> None:
    """The computer itself goes there, so its own share is the room it has."""
    if platform_gating_active():
        await computer_allowance.assert_size_allowed(
            user_id, manager.settings_of, tier, computer=computer, kind=kind
        )


async def _admit(manager: Any, user_id: str, kind: str, tier: str, by_totals: bool) -> None:
    await admit_new(
        user_id, manager, manager.config.sandbox.settings_for(kind), kind, tier,
        held_to_totals=by_totals,
    )


async def _check_target(computer: Mapping[str, Any], target_id: str, user_id: str) -> None:
    """Refuse a computer the files could not be laid on, or Home where it comes
    along. A machine its owner brings whose setup never finished may never
    finish it, and what moved there would be out of reach until it did."""
    target = await get_computer(target_id)
    if target is None or str(target["user_id"]) != str(user_id):
        raise MoveRefused("target_unavailable")
    if target["kind"] in BROUGHT_KINDS and target.get("provider_ref") is None:
        raise MoveRefused("target_unavailable")
    if await computer_unreachable(target):
        raise MoveRefused("target_unreachable")
    if computer.get("is_primary") and not target["files_backup"]:
        raise MoveRefused("not_backed_up", HOME_FOLDER)


async def _check_across(
    computer: Mapping[str, Any], target_id: str, from_backup: bool, user_id: str
) -> None:
    """Refuse now what each workspace's own move would refuse later."""
    await _check_target(computer, target_id, user_id)
    home = get_home_workspace_id(user_id)
    here = await get_live_workspace_ids_for_computer(
        str(computer["computer_id"]), exclude_stand_in=True
    )
    await check_moves_off(
        user_id,
        str(computer["computer_id"]),
        [i for i in here if i != home],
        move_to=target_id,
        home_to=target_id if computer.get("is_primary") else None,
        from_backup=from_backup,
    )


async def go_on_with_move(
    manager: Any, computer: Mapping[str, Any], request: ComputerMoveConfirm, user_id: str
) -> Dict[str, Any]:
    """The move whose report the owner read, under way.

    Raises:
        MoveRefused: ``not_ready`` where that is not the report that stands,
            or as the move itself would refuse.
        HTTPException: The user's plan does not allow the new computer, or has
            no credits left to start it.
    """
    computer_id = str(computer["computer_id"])
    row = (await latest_computer_moves([computer_id], report=True)).get(computer_id)
    report = (row or {}).get("report") or {}
    unsaved = report.get("unsaved") or []
    if (
        row is None
        or row["phase"] != "ready"
        or str(row["move_id"]) != request.move_id
        or len(unsaved) != request.without
    ):
        raise MoveRefused("not_ready")
    needs, has = report.get("needs_bytes"), report.get("has_bytes")
    if needs is not None and has is not None and needs > has:
        raise MoveRefused("target_full")
    if row["target_computer_id"] is not None:
        # It may have gone away, or its backup been turned off, while they read.
        await _check_target(computer, str(row["target_computer_id"]), user_id)
    created, target = None, row["target"]
    if row["target_computer_id"] is None:
        if not provider_class(computer["kind"]).recreatable:
            created = await _create_target(manager, target, user_id)
        else:
            # It stops here to start there. With that start refused, one that
            # ran would be left stopped, and could not be started again.
            await computer_allowance.admit_start(computer)
            if not target.get("back"):
                # Another computer may have taken the room while they read.
                await _admit_in_place(
                    manager, computer, target["kind"], target["resource_tier"], user_id
                )
    try:
        if request.stop_running:
            await stop_work_on_computer(computer_id)
        move = await begin_computer_move(
            request.move_id, user_id, skipped=unsaved, target_computer_id=created
        )
    except Exception:
        if created:
            await manager.retire_if_empty(created)
        raise
    _run(manager, move)
    return move


async def _create_target(manager: Any, target: Mapping[str, Any], user_id: str) -> str:
    """The cloud computer a machine's owner asked to move onto. Made only now,
    so a report they turn away from leaves nothing behind."""
    kind, tier = target["kind"], target["resource_tier"]
    by_totals = await held_to_totals(user_id, kind)
    async with computer_capacity_lock(user_id):
        await _admit(manager, user_id, kind, tier, by_totals)
        # A machine keeps its own name, so the new one is numbered past it.
        taken = await name_taken(user_id, target["name"])
        computer = await manager.create_computer_for_user(
            user_id, kind=kind, resource_tier=tier,
            name=None if taken else target["name"],
            default_name=target["name"],
            config={SIZED_BY_OWNER: True},
        )
    return str(computer["computer_id"])


async def cancel_move(computer_id: str, move_id: str, user_id: str) -> Dict[str, Any]:
    cancelled = await cancel_computer_move(computer_id, user_id, move_id)
    if cancelled is None:
        raise MoveRefused("not_cancellable")
    return cancelled
