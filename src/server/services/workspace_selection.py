"""Saves where an account's connector or skill is on, and makes it take effect.

Shared by the three routes that choose workspaces (``mcp_catalog``,
``mcp_builtin``, ``skills``), each of which checks first what only it knows:
whether the name is one the account has, and whether it may be switched on.
"""

from __future__ import annotations

from fastapi import HTTPException

from src.server.database.workspace_selection import (
    SavedSelection,
    SelectionKind,
    SelectionRefused,
    save_workspace_selection,
)
from src.server.models.workspace_selection import WorkspaceSelectionInput

ACCOUNT_OFF = "This is off for your account; turn it on in Plugins first"


async def apply_workspace_selection(
    user_id: str,
    kind: SelectionKind,
    name: str,
    body: WorkspaceSelectionInput,
    *,
    missing: str,
    row_id: str | None = None,
) -> SavedSelection:
    """Save the choice, all of it or none; ``missing`` is what a 404 says.

    As the account's own switch does, this wakes no sandbox: the version bump
    has each workspace pick the change up on its next turn, and only a
    switch-off, which has to stop a turn already running, is applied now. Where
    that fails, the workspace is applied in the background, which can wake it.
    """
    try:
        saved = await save_workspace_selection(
            user_id, kind, name,
            workspaces=body.by_id, new_workspaces=body.new_workspaces, row_id=row_id,
        )
    except SelectionRefused as e:
        if e.reason == "account_off":
            raise HTTPException(status_code=409, detail=ACCOUNT_OFF)
        raise HTTPException(
            status_code=404,
            detail="Workspace not found" if e.reason == "workspace" else missing,
        )
    if kind == "skill":
        from src.server.services.workspace_manager import WorkspaceManager

        for workspace_id in (*saved.on, *saved.off):
            WorkspaceManager.schedule_skill_reconcile(
                workspace_id, user_id, source="selection"
            )
        return saved
    from src.server.services.egress.grant_resync import retire_switched_off

    # Every switch-off asked for, moved or not: saving again after a save that
    # was cut short retires what the first one left.
    await retire_switched_off(
        user_id, [ws for ws, on in body.by_id.items() if not on]
    )
    return saved
