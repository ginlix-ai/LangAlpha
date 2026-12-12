"""What cannot be undone, and a new workspace: the deletes, a computer's
removal, and a workspace created where work can then go."""

from __future__ import annotations

from typing import Any

from fastapi import HTTPException, Request

from harness.core.sandbox.providers import MACHINE_KINDS
from src.server.database.automation import get_automation
from src.server.database.computer import get_computer, get_primary_computer
from src.server.database.conversation.threads_read import (
    get_thread_auth_meta,
    get_thread_by_id,
)
from src.server.database.workspace import (
    free_workspace_name,
    get_live_workspace_ids_for_computer,
    get_workspace,
)
from src.server.dependencies.cli_approval import core
from src.server.dependencies.cli_approval.core import Ask, _ask
from src.server.dependencies.principal import (
    CliCall,
    Principal,
    forbidden,
    refuse_own,
    uuid_or_none,
)
from src.server.models.computer import ComputerRemoveRequest
from src.server.models.workspace import WorkspaceCreate
from src.tools.secretary.approvals import AUTO_APPROVE_WORKSPACE_CREATION, standing_approval


async def thread_delete(
    request: Request, principal: Principal, thread_id: str, thread: dict[str, Any] | None
) -> None:
    """Before a thread the user owns is deleted; ``thread`` is its row."""

    async def build(call: CliCall | None) -> Ask:
        target_id = uuid_or_none(thread_id)
        refuse_own(call, target_id, "A command cannot delete the conversation it runs in")
        # Read again each build: the one after the OK must still find the
        # user's thread at this id, which a deleted one's may no longer be.
        row = await get_thread_auth_meta(target_id) if target_id is not None else None
        if row is None or row["user_id"] != principal.user_id:
            raise HTTPException(status_code=404, detail="Thread not found")
        return _ask(
            "thread_delete",
            path={"thread_id": target_id},
            target={"id": target_id, "name": row.get("title")},
            details={},
            # A thread made again at this id is another thread.
            acts_on={"created_at": row.get("created_at")},
        )

    await core.gate(request, principal, build)


async def workspace_delete(
    request: Request, principal: Principal, workspace: dict[str, Any], *, delete_files: bool
) -> None:
    """Before a workspace the user owns, never Home, is deleted."""
    workspace_id = str(workspace["workspace_id"])

    async def build(call: CliCall | None) -> Ask:
        running = call.running_thread() if call is not None else None
        if running is not None:
            thread = await get_thread_by_id(running)
            if thread is not None and str(thread["workspace_id"]) == workspace_id:
                raise forbidden("A command cannot delete the workspace it runs in")
        return _ask(
            "workspace_delete",
            path={"workspace_id": workspace_id},
            query={"delete_files": delete_files},
            target={"id": workspace_id, "name": workspace.get("name")},
            details={"delete_files": delete_files},
        )

    await core.gate(request, principal, build)


async def workspace_create(
    request: Request, principal: Principal, body: WorkspaceCreate
) -> str | None:
    """Before a workspace is created, unless the user lets workspaces be
    created unasked. Returns the computer the user approved it on, which
    the route creates it on: one naming none shows the primary, which may
    change after the user's OK.

    Raises:
        WorkspaceNameInvalid, WorkspaceNameTaken: what the insert would
            refuse, which the route answers as it answers the insert's.
    """

    async def build(call: CliCall | None) -> Ask | None:
        if await standing_approval(principal.user_id, AUTO_APPROVE_WORKSPACE_CREATION):
            return None
        name = await free_workspace_name(principal.user_id, body.name)
        requested = str(body.computer_id) if body.computer_id else None
        if requested is None:
            computer = await get_primary_computer(principal.user_id)
        else:
            computer = await get_computer(requested)
            if computer is None or computer.get("user_id") != principal.user_id:
                return None  # The route's own 404.
        on = str(computer["computer_id"]) if computer else None
        # The first build's is the one the user is shown; the one after the
        # OK may find "Always allow" just turned on and ask nothing.
        if on is not None and not approved:
            approved.append(on)
        return _ask(
            "workspace_create",
            body=body,
            target={"id": None, "name": name},
            details={
                "description": body.description,
                "computer_id": requested,
                "computer_name": computer.get("name") if computer else None,
            },
            computer_id=on,
        )

    approved: list[str] = []
    await core.gate(request, principal, build)
    return approved[0] if approved else None


async def automation_delete(request: Request, principal: Principal, automation_id: str) -> None:
    async def build(call: CliCall | None) -> Ask | None:
        automation = await get_automation(automation_id, principal.user_id)
        if automation is None:
            return None  # The route's own 404.
        return _ask(
            "automation_delete",
            path={"automation_id": automation_id},
            target={"id": automation_id, "name": automation.get("name")},
            details={},
        )

    await core.gate(request, principal, build)


async def computer_remove(
    request: Request,
    principal: Principal,
    computer: dict[str, Any],
    *,
    remove_key: bool,
    delete_files: bool,
    delete_workspaces: list[str],
    body: ComputerRemoveRequest | None,
) -> None:
    """Before a computer the user owns is removed, once the route found
    nothing that would refuse it (``WorkspaceManager.removal_refusal``)."""
    computer_id = str(computer["computer_id"])

    async def build(call: CliCall | None) -> Ask:
        on_it = [
            str(w)
            for w in await get_live_workspace_ids_for_computer(computer_id, exclude_stand_in=True)
        ]
        names = [(await get_workspace(w) or {}).get("name") for w in on_it]
        # The folders go only from a whole machine, and the key line only from an
        # ssh one, so the user is told of each only where it acts.
        kind = computer.get("kind")
        machine = kind in MACHINE_KINDS
        ssh = kind == "ssh"
        return _ask(
            "computer_remove",
            path={"computer_id": computer_id},
            query={
                "remove_key": remove_key,
                "delete_files": delete_files,
                "delete_workspaces": delete_workspaces,
            },
            body=body,
            target={"id": computer_id, "name": computer.get("name")},
            details={
                "remove_key": remove_key and ssh,
                "delete_files": delete_files and machine,
                "delete_workspaces": on_it,
                "delete_workspace_names": names,
            },
        )

    await core.gate(request, principal, build)
