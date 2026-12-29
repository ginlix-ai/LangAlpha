"""Which workspaces an account's connector or skill is on in, saved as one choice.

The per-workspace switches answer for one workspace, by name: there a skill's
name means the workspace's own copy first. This is the account's side of the
same markers. It names the account's connector or skill, writes the marker of
every workspace the choice changes and the default for new ones, and does all
of it or none.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal

from psycopg.rows import dict_row

from src.server.database.mcp_config_version import bump_workspaces_version
from src.server.database.mcp_servers import read_catalog_row, runs_on_account
from src.server.database.new_workspace_disables import write_new_workspace_disable
from src.server.database.pool import get_db_connection
from src.server.database.user_lock import lock_user_writes

logger = logging.getLogger(__name__)

SelectionKind = Literal["server", "builtin", "skill"]


class SelectionRefused(Exception):
    """Nothing was written. ``gone`` is the connector or skill itself."""

    def __init__(self, reason: Literal["gone", "account_off", "workspace"]) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class SavedSelection:
    """The workspaces whose switch moved, each way."""

    on: tuple[str, ...] = ()
    off: tuple[str, ...] = ()


async def save_workspace_selection(
    user_id: str,
    kind: SelectionKind,
    name: str,
    *,
    workspaces: Mapping[str, bool],
    new_workspaces: bool | None = None,
    row_id: str | None = None,
) -> SavedSelection:
    """Set the given workspaces' switches and the default for new ones.

    ``row_id`` is the ``user_mcp_servers`` or ``user_skills`` row the caller
    read, and is looked for again under the lock its delete takes: a choice
    written after the delete would land on the next one of that name. None for
    what has no row of the user's: a built-in, a platform or organization skill.
    """
    async with get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await lock_user_writes(cur, user_id)
                await _refuse_stale(cur, user_id, kind, name, workspaces, row_id)
                await _refuse_unowned(cur, user_id, list(workspaces))
                wanted_on = [ws for ws, on in workspaces.items() if on]
                wanted_off = [ws for ws, on in workspaces.items() if not on]
                # Before the workspaces' versions: the account's own writers take
                # the connector's row first, and the other order can deadlock.
                if new_workspaces is not None:
                    await _set_default(cur, user_id, kind, name, new_workspaces)
                if kind == "skill":
                    on = await _clear_skill_markers(cur, name, wanted_on)
                    off = await _mark_skill(cur, name, wanted_off)
                else:
                    source = "user" if kind == "server" else "builtin"
                    on = await _clear_server_markers(cur, name, source, wanted_on)
                    off = await _mark_server(cur, name, source, wanted_off)
                    if on or off:
                        await bump_workspaces_version(cur, user_id, [*on, *off])
    logger.info(
        f"[workspace_selection] user_id={user_id} kind={kind} name={name} "
        f"on={len(on)} off={len(off)} new_workspaces={new_workspaces}"
    )
    return SavedSelection(on=tuple(on), off=tuple(off))


async def _refuse_stale(
    cur, user_id: str, kind: SelectionKind, name: str,
    workspaces: Mapping[str, bool], row_id: str | None,
) -> None:
    if kind == "server":
        row = await read_catalog_row(cur, user_id, name)
        if row is None or str(row["user_mcp_server_id"]) != str(row_id):
            raise SelectionRefused("gone")
        if any(workspaces.values()) and not runs_on_account(row):
            raise SelectionRefused("account_off")
    elif row_id is not None:
        await cur.execute(
            "SELECT 1 FROM user_skills WHERE user_id = %s AND user_skill_id = %s::uuid "
            "AND workspace_id IS NULL",
            (user_id, row_id),
        )
        if await cur.fetchone() is None:
            raise SelectionRefused("gone")


async def _refuse_unowned(cur, user_id: str, workspace_ids: list[str]) -> None:
    if not workspace_ids:
        return
    await cur.execute(
        "SELECT count(*) AS n FROM workspaces WHERE user_id = %s "
        "AND workspace_id = ANY(%s::uuid[]) AND status <> 'deleted'",
        (user_id, workspace_ids),
    )
    if (await cur.fetchone())["n"] != len(workspace_ids):
        raise SelectionRefused("workspace")


async def _changed(cur) -> list[str]:
    return [str(r["workspace_id"]) for r in await cur.fetchall()]


async def _mark_skill(cur, name: str, workspace_ids: list[str]) -> list[str]:
    if not workspace_ids:
        return []
    await cur.execute(
        "INSERT INTO workspace_skill_disables (workspace_id, name) "
        "SELECT unnest(%s::uuid[]), %s ON CONFLICT DO NOTHING RETURNING workspace_id",
        (workspace_ids, name),
    )
    return await _changed(cur)


async def _clear_skill_markers(cur, name: str, workspace_ids: list[str]) -> list[str]:
    if not workspace_ids:
        return []
    await cur.execute(
        "DELETE FROM workspace_skill_disables "
        "WHERE workspace_id = ANY(%s::uuid[]) AND name = %s RETURNING workspace_id",
        (workspace_ids, name),
    )
    return await _changed(cur)


async def _mark_server(
    cur, name: str, source: str, workspace_ids: list[str]
) -> list[str]:
    if not workspace_ids:
        return []
    await cur.execute(
        """
        INSERT INTO workspace_mcp_servers AS m
            (workspace_id, name, source, enabled, config, created_at, updated_at)
        SELECT ws, %s, %s, FALSE, NULL, NOW(), NOW() FROM unnest(%s::uuid[]) AS ws
        ON CONFLICT (workspace_id, name) DO UPDATE
            SET source = EXCLUDED.source, enabled = FALSE, config = NULL,
                updated_at = NOW()
            WHERE m.enabled OR m.source <> EXCLUDED.source
        RETURNING workspace_id
        """,
        (name, source, workspace_ids),
    )
    return await _changed(cur)


async def _clear_server_markers(
    cur, name: str, source: str, workspace_ids: list[str]
) -> list[str]:
    if not workspace_ids:
        return []
    await cur.execute(
        "DELETE FROM workspace_mcp_servers WHERE workspace_id = ANY(%s::uuid[]) "
        "AND name = %s AND source = %s AND NOT enabled RETURNING workspace_id",
        (workspace_ids, name, source),
    )
    cleared = await _changed(cur)
    if cleared:
        await cur.execute(
            "DELETE FROM workspace_mcp_tool_schemas "
            "WHERE workspace_id = ANY(%s::uuid[]) AND server_name = %s",
            (cleared, name),
        )
    return cleared


async def _set_default(
    cur, user_id: str, kind: SelectionKind, name: str, on: bool
) -> None:
    if kind == "server":
        await cur.execute(
            "UPDATE user_mcp_servers SET enabled_in_new_workspaces = %s, "
            "updated_at = NOW() WHERE user_id = %s AND name = %s",
            (on, user_id, name),
        )
    else:
        await write_new_workspace_disable(
            cur, user_id, "skill" if kind == "skill" else "server", name, disabled=not on
        )
