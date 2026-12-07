"""A workspace's folder read under the folder hold, which a settle
(``_folders``) waits on before it moves a folder, so the folder named stays
the workspace's until the hold ends."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Optional

from harness.core.paths import SandboxLayout, WorkspaceLayout

from src.server.database.workspace import get_workspace_dir_name
from src.server.database.workspace_folders import (
    WorkspaceFolderMoving,
    is_top_level,
    workspace_folder_in_use,
)
from src.server.ports.workspace_layout import WorkspaceLayoutUnavailable


@asynccontextmanager
async def held_workspace_layout(
    workspace_id: str, root: str
) -> AsyncIterator[Optional[WorkspaceLayout]]:
    """The workspace's folder, read under the folder hold and kept in place until exit.

    A settle renames a folder whenever no hold covers it, so a folder read
    earlier (at turn start, when a job was queued) may name one a sibling now
    holds. Raises ``WorkspaceFolderMoving`` while a settle holds the folder or
    left it staged: a file written to the staged path makes a folder the next
    settle cannot tell from the one being moved. None when the row names no
    folder at all.
    """
    async with workspace_folder_in_use(workspace_id):
        try:
            dir_name = await get_workspace_dir_name(workspace_id)
        except Exception as e:
            raise WorkspaceLayoutUnavailable(
                f"Could not read the folder for workspace {workspace_id}: {e}"
            ) from e
        if dir_name and not is_top_level(dir_name):
            raise WorkspaceFolderMoving(workspace_id)
        yield SandboxLayout.for_root(root).for_workspace(dir_name) if dir_name else None
