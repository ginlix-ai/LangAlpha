"""Workspace persistence with migration 046 write-through computer shadows.

Rolling-deploy readers and platform capacity accounting still read sandbox_id,
resource_tier, is_always_on, platform_secret_version, and artifacts here.
Follow database/computer.py's atomic-write and lock-order rules; NULL computer_id
rows (an unbound Home and shared-sandbox backfill losers) retain single-table behavior.
"""

import logging
import uuid
from collections.abc import Iterable
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from psycopg.rows import dict_row

from harness.core.sandbox.runtime import SandboxTransientError
from src.server.contracts.computer_use import ComputerUse
from src.server.database.computer import (
    COMPUTER_STATUSES,
    get_computer,
    settle_ssh_runtime,
)
from src.server.database.home_fold import fold_former_homes
from src.server.database.livefs_links import drop_workspace_links
from src.server.database.mcp_servers import start_new_workspace_selection
from src.server.database.pool import get_db_connection
from src.server.database.home_stand_in import EXCLUDE_STAND_IN
from src.server.database.home_workspace import (
    HOME_STAND_IN_KEY,
    UNBOUND,
    get_home_workspace_id,
)
from src.server.database.runs.lifecycle import workspace_has_live_runs
from src.server.database.sql_fences import (
    EXCLUDE_HOME,
    FENCE_LIVE_WORKSPACE,
    FENCE_NOT_DELETED,
    FENCE_TAKES_WORKSPACES,
    StartClaim,
    activity_stamp,
    shadowed_write,
    start_claim_fence,
    workspace_move_fences,
)
from src.server.database.thread_fork import ATTACHED_PARENT_SQL, lock_side_chat_parent
from src.server.database.user_lock import lock_user_writes
from src.server.database.workspace_folders import (
    MOVING_DIR,
    WorkspaceFolderMoving,
    folder_allocation,
    moving_path,
    recorded_landings,
    release_former_folder,
    takes_name_folders,
)
from src.server.database.workspace_names import (
    HOME_FOLDER,
    WorkspaceNameInvalid,
    WorkspaceNameTaken,
    candidate_dir_name,
    candidate_dir_names,
    checked_workspace_name,
    workspace_folder_name,
    workspace_name_key,
)
from src.server.ports.workspace_status_pubsub import publish_status_change
from src.server.utils.pg_sanitize import normalize_uuid

logger = logging.getLogger(__name__)

# A shared literal column list keeps dict_row shapes consistent and interpolation safe.
_WS_COLUMNS: tuple[str, ...] = (
    "workspace_id",
    "user_id",
    "name",
    "description",
    "sandbox_id",
    "computer_id",
    "dir_name",
    "previous_dir_names",
    "previous_root_dirs",
    "layout_origin",
    "status",
    "created_at",
    "updated_at",
    "last_activity_at",
    "stopped_at",
    "config",
    "artifacts",
    "is_pinned",
    "sort_order",
    "resource_tier",
    "is_always_on",
    "platform_secret_version",
    "mcp_config_version",
    "files_restore_offered_at",
    "files_backed_up_at",
    "files_backup_failed_at",
    "files_backup_error",
)

# The restore flag is read as a boolean, never as its column: the timestamp is
# bookkeeping for the prune gate, and a reader only needs to know that files
# are missing.
_WS_RESTORE_FLAG = (
    "({prefix}files_restore_incomplete_at IS NOT NULL) AS files_restore_incomplete"
)


def _ws_cols(alias: str = "") -> str:
    """The workspace projection, qualified when the statement needs it.

    Six of these names also belong to the machine CTE the bind joins against,
    and an unqualified one in that RETURNING is ambiguous to Postgres rather
    than defaulting to the target table.
    """
    prefix = f"{alias}." if alias else ""
    return ", ".join(
        [f"{prefix}{column}" for column in _WS_COLUMNS]
        + [_WS_RESTORE_FLAG.format(prefix=prefix)]
    )


_WS_COLS = _ws_cols()

def _mirrors_to_computer(status: str) -> bool:
    """Deleting a project must not delete a shared machine; ComputerManager owns machine teardown."""
    return status in COMPUTER_STATUSES and status != "deleted"


@asynccontextmanager
async def _ws_cursor(conn=None):
    async with get_db_connection(conn) as owned:
        async with owned.cursor(row_factory=dict_row) as cur:
            yield cur


@asynccontextmanager
async def _ws_transaction(conn=None):
    """A cursor in a transaction of its own, or in a savepoint of the caller's.

    The pool's connections are autocommit, and a workspace INSERT has to
    commit with the MCP selection it starts with.
    """
    async with get_db_connection(conn) as owned, owned.transaction():
        async with owned.cursor(row_factory=dict_row) as cur:
            yield cur


class HomeWorkspaceTaken(RuntimeError):
    """The user's Home id names a row another account owns.

    An account merge moves an account's rows onto the account it joins, Home
    included, so a merged id that signs in again finds its Home id held by the
    account it joined.
    """

    def __init__(self, workspace_id: str, user_id: str) -> None:
        super().__init__(f"Home {workspace_id} for user {user_id} is owned by another user")


async def get_or_create_home_workspace(user_id: str, conn=None) -> Dict[str, Any]:
    """Deterministic identity and ON CONFLICT make concurrent creation idempotent.

    Every turn bound for Home without a read of the row lands here, and so
    does every app load, so a row that exists is touched in one
    statement with no lock. Only a miss opens a transaction and takes the
    lock, so the workspace commits with the MCP selection it starts with.
    Both statements match the owner as well as the id: the row is the one a
    turn runs in and Home binds, so another account's must never come back.
    An account merge can leave a former Home beside it, which every
    resolve tries to fold in; a row with a run in progress, or a fold that
    fails, waits for a later resolve.
    """
    workspace_id = get_home_workspace_id(user_id)

    try:
        async with _ws_cursor(conn) as cur:
            await cur.execute(
                f"""
                UPDATE workspaces SET updated_at = NOW(), is_pinned = TRUE
                WHERE workspace_id = %s AND user_id = %s
                RETURNING {_WS_COLS}
                """,
                (workspace_id, user_id),
            )
            result = await cur.fetchone()
        if result is None:
            async with _ws_transaction(conn) as cur:
                await lock_user_writes(cur, user_id)
                await cur.execute(
                    f"""
                    INSERT INTO workspaces (workspace_id, user_id, name, status, is_pinned)
                    VALUES (%s, %s, %s, %s, TRUE)
                    ON CONFLICT (workspace_id) DO UPDATE SET updated_at = NOW(), is_pinned = TRUE
                    WHERE workspaces.user_id = EXCLUDED.user_id
                    RETURNING {_WS_COLS}, (xmax = 0) AS inserted
                    """,
                    (workspace_id, user_id, HOME_FOLDER, UNBOUND),
                )
                row = await cur.fetchone()
                if row is None:
                    raise HomeWorkspaceTaken(workspace_id, user_id)
                result = dict(row)
                # False when a concurrent first turn inserted it while this
                # one waited on the lock; that one started the selection.
                if result.pop("inserted"):
                    await start_new_workspace_selection(cur, user_id, workspace_id, home=True)

        logger.info(f"Upserted Home: {workspace_id} for user: {user_id}")

    except Exception as e:
        logger.error(f"Error upserting Home for user {user_id}: {e}")
        raise

    try:
        await fold_former_homes(user_id, workspace_id, conn)
    except Exception:
        # Home itself resolved; the fold retries on the next resolve.
        logger.exception(f"[home_fold] fold into {workspace_id} failed")
    return dict(result)


async def create_workspace(
    user_id: str,
    name: str,
    description: Optional[str] = None,
    config: Optional[Dict[str, Any]] = None,
    conn=None,
    workspace_id: Optional[str] = None,
    status: str = "creating",
) -> Dict[str, Any]:
    from psycopg.types.json import Json

    # An unbound row sits outside the name index: it has no folder to collide.
    name_key = None
    if status != UNBOUND:
        name = checked_workspace_name(name)
        name_key = workspace_name_key(name)
    try:
        config_json = Json(config) if config else Json({})

        async with _ws_transaction(conn) as cur:
            await lock_user_writes(cur, user_id)
            if workspace_id:
                # A caller may pick the id.
                await cur.execute(
                    f"""
                    INSERT INTO workspaces (workspace_id, user_id, name, name_key, description, config, status)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    RETURNING {_WS_COLS}
                    """,
                    (workspace_id, user_id, name, name_key, description, config_json, status),
                )
            else:
                await cur.execute(
                    f"""
                    INSERT INTO workspaces (user_id, name, name_key, description, config, status)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    RETURNING {_WS_COLS}
                    """,
                    (user_id, name, name_key, description, config_json, status),
                )
            result = await cur.fetchone()
            await start_new_workspace_selection(
                cur, user_id, str(result["workspace_id"])
            )

        logger.info(f"Created workspace: {result['workspace_id']} for user: {user_id}")
        return dict(result)

    except Exception as e:
        logger.error(f"Error creating workspace for user {user_id}: {e}")
        raise


async def workspace_status(workspace_id: str) -> Optional[str]:
    """A workspace's status, ``deleted`` included, or None for no row."""
    workspace_id = normalize_uuid(workspace_id)
    if workspace_id is None:
        return None
    async with _ws_cursor() as cur:
        await cur.execute(
            "SELECT status FROM workspaces WHERE workspace_id = %s", (workspace_id,)
        )
        row = await cur.fetchone()
    return row["status"] if row else None


_WORKSPACE_READ = f"""
    SELECT {_ws_cols("w")}, c.root_dir AS computer_root_dir,
           c.name AS computer_name,
           c.files_backup AS computer_files_backup,
           c.kind AS computer_kind,
           c.provider_config AS computer_provider_config
    FROM workspaces w
    LEFT JOIN computers c ON c.computer_id = w.computer_id
"""


async def get_workspace(
    workspace_id: str,
    conn=None,
) -> Optional[Dict[str, Any]]:
    # Normalize urn:uuid forms PostgreSQL rejects with 22P02; non-UUID SPA keys
    # cannot match the primary key and should return not-found, not 500.
    workspace_id = normalize_uuid(workspace_id)
    if workspace_id is None:
        return None

    try:
        async with _ws_cursor(conn) as cur:
            await cur.execute(
                f"{_WORKSPACE_READ} WHERE w.workspace_id = %s AND w.status != 'deleted'",
                (workspace_id,),
            )
            result = await cur.fetchone()

        if result:
            return dict(result)
        return None

    except Exception as e:
        logger.error(f"Error getting workspace {workspace_id}: {e}")
        raise


async def get_workspaces(workspace_ids: list[str]) -> dict[str, Dict[str, Any]]:
    """Live workspaces by id, each as :func:`get_workspace` reads it."""
    if not workspace_ids:
        return {}
    async with _ws_cursor() as cur:
        await cur.execute(
            f"{_WORKSPACE_READ} WHERE w.workspace_id = ANY(%s::uuid[]) AND w.status != 'deleted'",
            (workspace_ids,),
        )
        return {str(row["workspace_id"]): dict(row) for row in await cur.fetchall()}


async def get_workspace_placement(workspace_id: str) -> Optional[Dict[str, Any]]:
    """A live workspace's owner, computer and folder: what the file mount
    checks on every request under a workspace, without the full row."""
    workspace_id = normalize_uuid(workspace_id)
    if workspace_id is None:
        return None

    async with _ws_cursor() as cur:
        await cur.execute(
            """
            SELECT workspace_id, user_id, computer_id, dir_name
            FROM workspaces
            WHERE workspace_id = %s AND status != 'deleted'
            """,
            (workspace_id,),
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def get_workspace_identity(workspace_id: str) -> Optional[Dict[str, Any]]:
    """Avoid large JSONB reads on every cached-session validation.

    Include tombstones so deleted differs from missing. Join computer identity to
    detect split bindings where only the computer half committed and the losing
    provisioner deleted the sandbox still named by the workspace, and the
    machine's root owner, which the layout migration needs on this same path.
    The computer's root and target fence a cached ssh session a repair on
    another worker left behind.
    """
    workspace_id = normalize_uuid(workspace_id)
    if workspace_id is None:
        return None

    try:
        async with _ws_cursor() as cur:
            await cur.execute(
                """
                SELECT w.status, w.sandbox_id, w.computer_id,
                       c.provider_ref, c.status AS computer_status,
                       c.origin_workspace_id, c.kind AS computer_kind,
                       c.root_dir AS computer_root_dir,
                       c.provider_config AS computer_provider_config
                FROM workspaces w
                LEFT JOIN computers c ON c.computer_id = w.computer_id
                WHERE w.workspace_id = %s
                """,
                (workspace_id,),
            )
            result = await cur.fetchone()
        return dict(result) if result else None

    except Exception as e:
        logger.error(f"Error reading identity for workspace {workspace_id}: {e}")
        raise


# Match migration 046's constraint_name to distinguish folder collisions.
_COMPUTER_DIR_INDEX = "idx_workspaces_computer_dir"
# Migration 054's per-user name index.
_USER_NAME_INDEX = "idx_workspaces_user_name_key"


def _violated_index(error: Exception) -> str | None:
    return getattr(getattr(error, "diag", None), "constraint_name", None)


async def find_workspace_by_name_key(user_id: str, key: str) -> Optional[Dict[str, Any]]:
    """The live workspace holding a name, read on a fresh connection.

    Callers reach this after a UniqueViolation, when their own transaction is
    already aborted.
    """
    async with _ws_cursor() as cur:
        await cur.execute(
            f"""
            SELECT workspace_id, name FROM workspaces
            WHERE user_id = %s AND name_key = %s
              AND {FENCE_LIVE_WORKSPACE}
            """,
            (user_id, key),
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def free_workspace_name(user_id: str, name: str) -> str:
    """``name`` as a new workspace stores it, once it is usable and no live
    workspace of the user's holds it: the insert's refusals, read before
    anyone is asked to approve a create that would meet them.

    Raises:
        WorkspaceNameInvalid: the name has no usable folder spelling.
        WorkspaceNameTaken: a live workspace already holds it.
    """
    name = checked_workspace_name(name)
    holder = await find_workspace_by_name_key(user_id, workspace_name_key(name))
    if holder is not None:
        raise WorkspaceNameTaken(holder["name"], str(holder["workspace_id"]))
    return name


async def _name_taken(user_id: str, name: str) -> WorkspaceNameTaken:
    holder = await find_workspace_by_name_key(user_id, workspace_name_key(name))
    if holder is None:
        return WorkspaceNameTaken(name)
    return WorkspaceNameTaken(holder["name"], str(holder["workspace_id"]))


async def get_workspace_name_keys(user_id: str) -> set[str]:
    """Every name key this user's live workspaces hold, for picking a free name."""
    async with _ws_cursor() as cur:
        await cur.execute(
            f"""
            SELECT name_key FROM workspaces
            WHERE user_id = %s AND name_key IS NOT NULL
              AND {FENCE_LIVE_WORKSPACE}
            """,
            (user_id,),
        )
        return {row["name_key"] for row in await cur.fetchall()}


class WorkspaceDirNameTaken(Exception):
    """Only the caller can choose a replacement dir_name because it knows why that name was picked."""

    def __init__(self, workspace_id: str, computer_id: str, dir_name: str | None):
        self.workspace_id = workspace_id
        self.computer_id = computer_id
        self.dir_name = dir_name
        super().__init__(
            f"Folder {dir_name!r} is already taken on computer {computer_id} "
            f"(rebinding workspace {workspace_id})"
        )


async def bind_workspace_to_computer(
    workspace_id: str,
    computer_id: str,
    *,
    expected_computer_id: str | None,
    dir_name: str | None = None,
    primary_only: bool = False,
    conn=None,
) -> Optional[Dict[str, Any]]:
    """Move a project onto a machine and take that machine's lifecycle with it.

    None is the expected_computer_id of a row migration 046 left unbound, which
    is what the edge resolve passes; the CAS is what stops two concurrent binds
    from each creating a machine for it. The shadow columns come from the
    machine, as create_workspace_on_computer's insert does: a row left naming
    the old machine's lifecycle is what wedges the idle reaper. An unbound
    Home passes the fence because this is how it joins a computer; the
    callers decide which rows may be bound. ``primary_only`` binds only to a
    computer still primary when its row lock is granted, so a flip of the
    primary that commits first sends the caller back to read the new one.
    """
    from psycopg.errors import UniqueViolation

    workspace_id = normalize_uuid(workspace_id)
    computer_id = normalize_uuid(computer_id)
    if workspace_id is None or computer_id is None:
        return None
    expected = None
    if expected_computer_id is not None:
        # Invalid expectations must not normalize to None and match never-bound rows.
        expected = normalize_uuid(expected_computer_id)
        if expected is None:
            return None

    try:
        # The pool autocommits, so without this the bind is visible while a
        # sibling still lists the folder as its former one.
        async with get_db_connection(conn) as owned, owned.transaction(), _ws_cursor(owned) as cur:
            await cur.execute(
                f"""
                WITH comp AS (
                    SELECT computer_id, status, resource_tier, is_always_on,
                           provider_ref, platform_secret_version
                    FROM computers
                    WHERE computer_id = %(computer_id)s AND {FENCE_NOT_DELETED}
                      AND {FENCE_TAKES_WORKSPACES}
                      AND (is_primary OR NOT %(primary_only)s)
                      AND user_id = (
                          SELECT user_id FROM workspaces
                          WHERE workspace_id = %(workspace_id)s
                      )
                    FOR SHARE
                )
                UPDATE workspaces w
                SET computer_id = comp.computer_id,
                    dir_name = COALESCE(%(dir_name)s, w.dir_name),
                    -- A folder given here ends any move a settle staged, and
                    -- a backoff is for the full disk of the computer left.
                    config = (CASE WHEN %(dir_name)s::text IS NULL THEN w.config
                        ELSE w.config #- '{{folder_landings}}' END)
                        #- (CASE WHEN w.computer_id IS DISTINCT FROM comp.computer_id
                            THEN '{{folder_move_blocked}}' ELSE '{{}}' END)::text[],
                    status = comp.status,
                    sandbox_id = comp.provider_ref,
                    resource_tier = comp.resource_tier,
                    is_always_on = comp.is_always_on,
                    platform_secret_version = comp.platform_secret_version,
                    updated_at = NOW()
                FROM comp
                WHERE w.workspace_id = %(workspace_id)s
                  AND w.computer_id IS NOT DISTINCT FROM %(expected)s
                  AND w.{FENCE_NOT_DELETED}
                RETURNING {_ws_cols("w")}
                """,
                {
                    "computer_id": computer_id,
                    "dir_name": dir_name,
                    "workspace_id": workspace_id,
                    "expected": expected,
                    "primary_only": primary_only,
                },
            )
            row = await cur.fetchone()
            if row is not None:
                # A move takes the mount's links on the computer left with
                # it: a folder made there again, should the workspace come
                # back, holds none until a link lays them, and every worker's
                # next turn there reads it so.
                await drop_workspace_links(
                    cur, workspace_id, keep_computer_id=computer_id
                )
            if row is not None and row.get("dir_name"):
                await release_former_folder(
                    cur, computer_id=computer_id, workspace_id=workspace_id, folder=row["dir_name"]
                )
    except UniqueViolation as e:
        constraint = getattr(getattr(e, "diag", None), "constraint_name", None)
        # An unnamed violation still qualifies: these columns have no other unique index.
        if constraint in (_COMPUTER_DIR_INDEX, None):
            raise WorkspaceDirNameTaken(workspace_id, computer_id, dir_name) from e
        raise

    if row is None:
        logger.info(
            f"Workspace {workspace_id} was not bindable to computer "
            f"{computer_id} (expected {expected}, deleted, or the target is gone)"
        )
        return None
    logger.info(
        f"Bound workspace {workspace_id} to computer {computer_id} as "
        f"{row.get('dir_name')} (status {row['status']}, was on {expected})"
    )
    return dict(row)


async def get_live_workspace_ids_for_computer(
    computer_id: str,
    *,
    exclude_stand_in: bool = False,
    conn=None,
) -> List[str]:
    """``exclude_stand_in`` leaves Home's stand-in out, for a caller asking
    what the user keeps on the computer: the stand-in is placed again on the
    next need, so it alone keeps no computer."""
    computer_id = normalize_uuid(computer_id)
    if computer_id is None:
        return []
    stand_in = f"AND {EXCLUDE_STAND_IN}" if exclude_stand_in else ""

    async with _ws_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT workspace_id
            FROM workspaces
            WHERE computer_id = %s AND status <> 'deleted' {stand_in}
            ORDER BY created_at
            """,
            (computer_id,),
        )
        return [str(r["workspace_id"]) for r in await cur.fetchall()]


# What a row's sandbox was last verified under, for the next start to compare.
SANDBOX_STAMP_KEYS = ("sandbox_config_hash", "sandbox_provider", "sandbox_working_dir")
# Written by the server alone: a forged stamp would skip the migration a start
# owes, folder landings and a move's backoff are the folder settle's record,
# and a delete's markers decide whether a folder on its owner's machine is
# removed. A client's config carries none of them in.
SERVER_OWNED_CONFIG_KEYS = (
    "folder_landings",
    "folder_move_blocked",
    "folder_cleanup_pending",
    "folder_kept",
    HOME_STAND_IN_KEY,
    *SANDBOX_STAMP_KEYS,
)


async def stamp_computer_sandbox_config(computer_id: str, stamp: Dict[str, Any]) -> None:
    """Record the settings the computer's sandbox was verified under on every live folder.

    The stamp describes the one sandbox the folders share, so a folder left on
    an older stamp would vouch for settings the machine no longer runs once a
    deployment returns to them. A folder already carrying it is left alone.
    """
    from psycopg.types.json import Json

    async with _ws_cursor() as cur:
        await cur.execute(
            """
            UPDATE workspaces
            SET config = COALESCE(config, '{}'::jsonb) || %s::jsonb
            WHERE computer_id = %s AND status <> 'deleted'
              AND config->>'sandbox_config_hash' IS DISTINCT FROM %s
            """,
            (Json(stamp), normalize_uuid(computer_id), stamp["sandbox_config_hash"]),
        )


async def computer_has_config_hash(computer_id: str, config_hash: str) -> bool:
    """Whether a live workspace on the computer was verified under these sandbox settings."""
    computer_id = normalize_uuid(computer_id)
    if computer_id is None:
        return False

    async with _ws_cursor() as cur:
        await cur.execute(
            """
            SELECT EXISTS (
                SELECT 1
                FROM workspaces
                WHERE computer_id = %s AND status <> 'deleted'
                  AND config->>'sandbox_config_hash' = %s
            ) AS verified
            """,
            (computer_id, config_hash),
        )
        row = await cur.fetchone()
        return bool(row and row["verified"])


async def get_restore_owed_workspaces_for_computer(
    computer_id: str,
    *,
    conn=None,
) -> Dict[str, Optional[str]]:
    """Live workspaces on a computer whose files a recreate has not restored
    yet, each with the ``files_epoch`` its files are owed at.

    Not one being moved off it: its folder there is set aside, and a restore
    would lay it again under a name the move is about to free.
    """
    computer_id = normalize_uuid(computer_id)
    if computer_id is None:
        return {}

    async with _ws_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT workspace_id, files_epoch
            FROM workspaces
            WHERE computer_id = %s AND status <> 'deleted'
              AND files_restore_incomplete_at IS NOT NULL
              AND NOT {workspace_move_fences("workspaces.workspace_id")}
            ORDER BY created_at
            """,
            (computer_id,),
        )
        return {
            str(r["workspace_id"]): str(r["files_epoch"]) if r["files_epoch"] else None
            for r in await cur.fetchall()
        }


async def get_live_workspace_folders_for_computer(
    computer_id: str,
) -> List[Dict[str, Any]]:
    """Each live project's name and folder, for attributing disk use to it."""
    computer_id = normalize_uuid(computer_id)
    if computer_id is None:
        return []

    async with _ws_cursor() as cur:
        await cur.execute(
            f"""
            SELECT workspace_id, user_id, name, dir_name
            FROM workspaces
            WHERE computer_id = %s AND {FENCE_LIVE_WORKSPACE}
            ORDER BY created_at
            """,
            (computer_id,),
        )
        return [dict(r) for r in await cur.fetchall()]


async def get_workspace_dir_names_for_computer(
    computer_id: str, *, conn=None, left_by_moves: bool = True
) -> tuple[str, ...]:
    """Every folder a row on this computer holds, tombstones included.

    A stopped machine may still hold a deleted workspace's folder. A row staged
    mid-move also holds the folder it left, the one its name lands on and every
    one a pass planned for it: until the move is recorded its content may be in
    any, and a deleted one's clearing takes whatever it finds there. So does a
    move from the backup that left its folder in place, until the sweep sets it
    aside: its sync marker would vouch for a stale copy to whatever took it.
    ``left_by_moves=False`` leaves those out, for the sweep asking whether a
    workspace holds the name now.
    """
    left = (
        """
            UNION ALL
            SELECT source_folder, NULL, NULL FROM workspace_moves
            WHERE source_computer_id = %(computer)s
              AND from_backup AND leftovers_removed_at IS NULL
              AND phase IN ('committed', 'done')
        """
        if left_by_moves
        else ""
    )
    async with _ws_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT dir_name AS folder, NULL AS landing, NULL::jsonb AS landings
            FROM workspaces
            WHERE computer_id = %(computer)s AND dir_name IS NOT NULL
            UNION ALL
            SELECT previous_dir_names[1], name, config->'folder_landings' FROM workspaces
            WHERE computer_id = %(computer)s
              AND dir_name = %(moving)s || workspace_id::text
            {left}
            """,
            {"computer": computer_id, "moving": f"{MOVING_DIR}/"},
        )
        rows = await cur.fetchall()
    held = [row["folder"] for row in rows if row["folder"]]
    for row in rows:
        held.extend(recorded_landings(row.get("landings")))
        if row["landing"] is not None:
            try:
                held.append(workspace_folder_name(row["landing"]))
            except WorkspaceNameInvalid:
                pass
    return tuple(held)


async def count_live_workspaces_by_computer(
    computer_ids: List[str],
    *,
    conn=None,
) -> Dict[str, int]:
    """How many live projects sit on each of these machines, in one query.

    A machine with none is absent from the result, so callers default to zero.
    Home's stand-in is not one of the user's workspaces, so it is not counted.
    """
    ids = [i for i in (normalize_uuid(c) for c in computer_ids) if i is not None]
    if not ids:
        return {}

    async with _ws_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT computer_id, count(*) AS live
            FROM workspaces
            WHERE computer_id = ANY(%s::uuid[]) AND status <> 'deleted'
              AND {EXCLUDE_STAND_IN}
            GROUP BY computer_id
            """,
            (ids,),
        )
        return {str(r["computer_id"]): int(r["live"]) for r in await cur.fetchall()}


async def get_workspace_dir_name(workspace_id: str, *, conn=None) -> Optional[str]:
    """Avoid fetching large JSONB columns for a folder lookup on every acquisition."""
    workspace_id = normalize_uuid(workspace_id)
    if workspace_id is None:
        return None

    async with _ws_cursor(conn) as cur:
        await cur.execute(
            "SELECT dir_name FROM workspaces WHERE workspace_id = %s",
            (workspace_id,),
        )
        row = await cur.fetchone()
    return row["dir_name"] if row else None


async def create_workspace_on_computer(
    user_id: str,
    name: str,
    computer_id: str,
    *,
    description: Optional[str] = None,
    config: Optional[Dict[str, Any]] = None,
    workspace_id: Optional[str] = None,
    selection_from: Optional[str] = None,
    conn=None,
) -> Optional[Dict[str, Any]]:
    """Create a complete shadow atomically so failed binding cannot leave an unbound project.

    FOR SHARE holds status changes until the new row can receive their shadow UPDATE;
    otherwise it may retain a stale status that later transitions skip. Include
    sandbox_id or attachment sees a split binding and rebuilds every sibling's machine.
    None means the computer is gone or being retired: resolve another instead of
    retrying this one.

    The folder is the name. A row still holding it on this computer under any
    case (a deleted workspace awaiting cleanup, or a sibling renamed away that
    has not moved yet) gets this one a placeholder, which the next folder
    settle replaces.
    The row commits with the MCP selection it starts with; ``selection_from``
    is a duplicate's source, whose switched-off servers the copy keeps.
    """
    from psycopg.errors import UniqueViolation
    from psycopg.types.json import Json

    computer_id = normalize_uuid(computer_id)
    if computer_id is None:
        return None
    workspace_id = normalize_uuid(workspace_id) or str(uuid.uuid4())
    name = checked_workspace_name(name)
    name_key = workspace_name_key(name)

    try:
        # The pool autocommits, and the row must not be visible before its
        # folder's release and its MCP selection commit with it.
        async with folder_allocation(computer_id, conn=conn) as owned, _ws_cursor(owned) as cur:
            await lock_user_writes(cur, user_id)
            held = await get_workspace_dir_names_for_computer(computer_id, conn=owned)
            computer = await get_computer(computer_id, conn=owned)
            own_folder = computer is None or takes_name_folders(computer)
            dir_name = candidate_dir_name(name, workspace_id, 0)
            for dir_name in candidate_dir_names(name, workspace_id, held, own_folder=own_folder):
                try:
                    # A savepoint, which a failed insert rolls back so the next
                    # attempt can run.
                    async with owned.transaction():
                        await cur.execute(
                            f"""
                            WITH comp AS (
                                SELECT computer_id, status, resource_tier, is_always_on,
                                       provider_ref, platform_secret_version
                                FROM computers
                                WHERE computer_id = %(computer_id)s AND {FENCE_NOT_DELETED}
                                  AND {FENCE_TAKES_WORKSPACES}
                                  AND user_id = %(user_id)s
                                FOR SHARE
                            )
                            INSERT INTO workspaces (
                                workspace_id, user_id, name, name_key, description, config,
                                computer_id, dir_name, status, resource_tier,
                                is_always_on, sandbox_id, platform_secret_version
                            )
                            SELECT %(workspace_id)s::uuid, %(user_id)s, %(name)s,
                                   %(name_key)s, %(description)s, %(config)s,
                                   comp.computer_id, %(dir_name)s,
                                   comp.status, comp.resource_tier, comp.is_always_on,
                                   comp.provider_ref, comp.platform_secret_version
                            FROM comp
                            RETURNING {_WS_COLS}
                            """,
                            {
                                "computer_id": computer_id,
                                "workspace_id": workspace_id,
                                "user_id": user_id,
                                "name": name,
                                "name_key": name_key,
                                "description": description,
                                "config": Json(config or {}),
                                "dir_name": dir_name,
                            },
                        )
                        row = await cur.fetchone()
                        if row is not None:
                            await release_former_folder(
                                cur, computer_id=computer_id, workspace_id=workspace_id, folder=dir_name
                            )
                            await start_new_workspace_selection(
                                cur, user_id, workspace_id, like_workspace_id=selection_from
                            )
                    break
                except UniqueViolation as e:
                    if _violated_index(e) not in (_COMPUTER_DIR_INDEX, None):
                        raise
                    logger.info(
                        f"Folder {dir_name!r} held on computer {computer_id}; "
                        f"placing workspace {workspace_id} until it frees"
                    )
            else:
                raise WorkspaceDirNameTaken(workspace_id, computer_id, dir_name)
    except UniqueViolation as e:
        if _violated_index(e) == _USER_NAME_INDEX:
            raise await _name_taken(user_id, name) from e
        raise

    if row is None:
        logger.warning(
            f"Computer {computer_id} is gone or deleted; workspace {name!r} "
            f"for user {user_id} was not created on it"
        )
        return None
    logger.info(
        f"Created workspace {row['workspace_id']} for user {user_id} on computer "
        f"{computer_id} as {row['dir_name']} (status {row['status']})"
    )
    return dict(row)


async def duplicate_workspace_on_computer(
    source_id: str,
    user_id: str,
    name: str,
    computer_id: str,
    *,
    description: Optional[str] = None,
    config: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    """Publish the project and its file manifest in the same transaction.

    A visible empty project can attach before the copy and record an empty
    restore as complete, permanently skipping the files that arrive later.
    The copy's restore is owed from the start: on a machine its owner
    brought, a folder missing its files is otherwise theirs to decline.
    """
    from src.server.database.workspace_file import copy_workspace_files

    async with get_db_connection() as conn:
        async with conn.transaction():
            workspace = await create_workspace_on_computer(
                user_id, name, computer_id,
                description=description, config=config,
                selection_from=source_id, conn=conn,
            )
            if workspace is not None:
                await copy_workspace_files(
                    source_id, str(workspace["workspace_id"]), conn=conn,
                )
                await set_files_restore_incomplete(
                    str(workspace["workspace_id"]), True, conn=conn
                )
            return workspace


async def adopt_computer_sandbox_into_workspaces(
    computer_id: str,
) -> list[str]:
    """Repair shadows that the bind's previous-ref fence cannot reach.

    Two arms, both keyed on identity rather than on a guess: a NULL sandbox_id
    has nothing to contradict, and a row already naming this machine's
    provider_ref is the same machine, so its lifecycle columns may be realigned.
    A different non-NULL sandbox_id is a split binding and is left alone.
    """
    computer_id = normalize_uuid(computer_id)
    if computer_id is None:
        return []
    async with _ws_cursor() as cur:
        await cur.execute(
            f"""
            WITH comp AS (
                SELECT computer_id, provider_ref, status, platform_secret_version
                FROM computers
                WHERE computer_id = %(computer_id)s
                  AND provider_ref IS NOT NULL
                  AND status = 'running'
                FOR SHARE
            )
            UPDATE workspaces w
            SET sandbox_id = comp.provider_ref,
                status = comp.status,
                platform_secret_version = comp.platform_secret_version
            FROM comp
            WHERE w.computer_id = comp.computer_id
              AND w.{FENCE_LIVE_WORKSPACE}
              AND (w.sandbox_id IS NULL OR w.sandbox_id = comp.provider_ref)
              AND (
                  w.sandbox_id IS DISTINCT FROM comp.provider_ref
                  OR w.status <> comp.status
                  OR w.platform_secret_version
                      IS DISTINCT FROM comp.platform_secret_version
              )
            RETURNING w.workspace_id
            """,
            {"computer_id": computer_id},
        )
        repaired = [str(r["workspace_id"]) for r in await cur.fetchall()]
    if repaired:
        logger.info(
            f"Realigned {len(repaired)} workspace shadow(s) with computer "
            f"{computer_id}: {', '.join(repaired)}"
        )
    return repaired


async def get_workspace_name_and_description(
    workspace_id: str,
) -> Optional[Dict[str, Any]]:
    """Avoid fetching config/artifacts JSONB for two prompt strings on every agent turn."""
    workspace_id = normalize_uuid(workspace_id)
    if workspace_id is None:
        return None

    try:
        async with _ws_cursor() as cur:
            await cur.execute(
                """
                SELECT name, description
                FROM workspaces
                WHERE workspace_id = %s AND status != 'deleted'
                """,
                (workspace_id,),
            )
            result = await cur.fetchone()
        return dict(result) if result else None

    except Exception as e:
        logger.error(f"Error reading the name of workspace {workspace_id}: {e}")
        raise


async def get_workspace_naming(workspace_id: str) -> Optional[Dict[str, Any]]:
    """The `<workspace>` block's facts in one narrow read per agent turn.

    The live computer the workspace is on comes with the count of its user's
    live computers, which decides whether that computer is named at all, so
    both answer from the snapshot the name does. Its kind and provider config
    say whether it is a machine of the user's own, named or not, its folder
    where LangAlpha's part of that machine is, and its tier how large it is.
    """
    workspace_id = normalize_uuid(workspace_id)
    if workspace_id is None:
        return None

    async with _ws_cursor() as cur:
        await cur.execute(
            f"""
            SELECT w.name, w.description, c.name AS computer_name,
                   c.kind AS computer_kind, c.provider_config, c.root_dir,
                   c.resource_tier,
                   (SELECT count(*) FROM computers o
                    WHERE o.user_id = w.user_id AND o.{FENCE_NOT_DELETED}) AS computers
            FROM workspaces w
            LEFT JOIN computers c
              ON c.computer_id = w.computer_id AND c.{FENCE_NOT_DELETED}
            WHERE w.workspace_id = %s AND w.{FENCE_NOT_DELETED}
            """,
            (workspace_id,),
        )
        result = await cur.fetchone()
    return dict(result) if result else None


async def get_workspace_names(
    user_id: str, workspace_ids: Iterable[str] | None = None
) -> Dict[str, str]:
    """Name by canonical id of the user's live workspaces, Home aside, in
    name order: all of them, or those of ``workspace_ids``."""
    params: dict[str, Any] = {"user_id": user_id, "home_id": get_home_workspace_id(user_id)}
    only = ""
    if workspace_ids is not None:
        ids = sorted({n for w in workspace_ids if (n := normalize_uuid(w))})
        if not ids:
            return {}
        params["ids"] = ids
        only = "AND workspace_id = ANY(%(ids)s::uuid[])"
    async with _ws_cursor() as cur:
        await cur.execute(
            f"""
            SELECT workspace_id, name
            FROM workspaces
            WHERE user_id = %(user_id)s {only}
              AND {FENCE_NOT_DELETED} AND {EXCLUDE_HOME} AND {EXCLUDE_STAND_IN}
            ORDER BY name, workspace_id
            """,
            params,
        )
        rows = await cur.fetchall()
    return {str(row["workspace_id"]): row["name"] for row in rows}


async def get_workspaces_for_user(
    user_id: str,
    limit: int | None = 20,
    offset: int = 0,
    include_deleted: bool = False,
    sort_by: str = "custom",
    include_home: bool = False,
    conn=None,
) -> Tuple[List[Dict[str, Any]], int]:
    try:
        status_filter = "" if include_deleted else "AND status != 'deleted'"
        # Home's stand-in is never one of the user's workspaces, Home
        # included or not.
        home_filter = f"AND {EXCLUDE_STAND_IN}"
        if not include_home:
            home_filter += f" AND {EXCLUDE_HOME}"
        params = {
            "user_id": user_id,
            "home_id": get_home_workspace_id(user_id),
        }

        # Every order ends on workspace_id, appended below: rows that tie would
        # otherwise come back in any order, which shifts an offset page and
        # rewrites the Chief of Staff's activity block with nothing changed.
        if sort_by == "activity":
            order_clause = "is_pinned DESC, COALESCE(last_activity_at, updated_at) DESC"
        elif sort_by == "recent":
            order_clause = "COALESCE(last_activity_at, updated_at) DESC"
        elif sort_by == "name":
            order_clause = "is_pinned DESC, name ASC"
        else:
            order_clause = "is_pinned DESC, sort_order ASC, updated_at DESC"

        async with _ws_cursor(conn) as cur:
            await cur.execute(
                f"""
                SELECT COUNT(*) as total
                FROM workspaces
                WHERE user_id = %(user_id)s {status_filter} {home_filter}
                """,
                params,
            )
            count_result = await cur.fetchone()
            total = count_result["total"] if count_result else 0

            # The root rides on each row as on the detail read, so a page that
            # seeds a workspace from its list reads its paths without waiting on
            # the computers, and the computer's name, which `la` and the
            # agent's tools call it by. A lateral of aliased columns only, since
            # a plain join would make the bare columns the ordering names
            # ambiguous.
            await cur.execute(
                f"""
                SELECT {_WS_COLS}, c.computer_root_dir, c.computer_name,
                       c.computer_files_backup
                FROM workspaces
                LEFT JOIN LATERAL (
                    SELECT root_dir AS computer_root_dir, name AS computer_name,
                           files_backup AS computer_files_backup
                    FROM computers
                    WHERE computers.computer_id = workspaces.computer_id
                ) c ON TRUE
                WHERE user_id = %(user_id)s {status_filter} {home_filter}
                ORDER BY {order_clause}, workspace_id DESC
                LIMIT %(limit)s OFFSET %(offset)s
                """,
                # LIMIT NULL is no limit, so None returns every row.
                {**params, "limit": limit, "offset": offset},
            )
            results = await cur.fetchall()
        return [dict(r) for r in results], total

    except Exception as e:
        logger.error(f"Error getting workspaces for user {user_id}: {e}")
        raise


async def update_workspace(
    workspace_id: str,
    name: Optional[str] = None,
    description: Optional[str] = None,
    config: Optional[Dict[str, Any]] = None,
    is_pinned: Optional[bool] = None,
    conn=None,
) -> Optional[Dict[str, Any]]:
    from psycopg.errors import UniqueViolation
    from psycopg.types.json import Json

    try:
        updates = []
        params = []

        if name is not None:
            # The folder follows on the next settle; dir_name stays where it is.
            name = checked_workspace_name(name)
            updates.extend(("name = %s", "name_key = %s"))
            params.extend((name, workspace_name_key(name)))

        if description is not None:
            updates.append("description = %s")
            params.append(description)

        config_sql, config_params = "config", []
        if config is not None:
            # A replaced config keeps the row's server-owned keys and never
            # takes the caller's.
            config_sql = (
                "(%s::jsonb - %s::text[]) || COALESCE("
                "(SELECT jsonb_object_agg(key, value) FROM jsonb_each(config)"
                " WHERE key = ANY(%s::text[])), '{}'::jsonb)"
            )
            owned = list(SERVER_OWNED_CONFIG_KEYS)
            config_params = [Json(config), owned, owned]
        if name is not None:
            # A new name ends a backoff a settle left for want of room, as the
            # folder is asked for again, even under the name it had no room for.
            config_sql = (
                f"({config_sql}) #- (CASE WHEN name IS DISTINCT FROM %s"
                " THEN '{folder_move_blocked}' ELSE '{}' END)::text[]"
            )
            config_params.append(name)
        if config_params:
            updates.append(f"config = {config_sql}")
            params.extend(config_params)

        if is_pinned is not None:
            updates.append("is_pinned = %s")
            params.append(is_pinned)

        if not updates:
            return await get_workspace(workspace_id, conn=conn)

        updates.append("updated_at = %s")
        params.append(datetime.now(timezone.utc))
        params.append(workspace_id)
        where = ""
        if name is not None:
            # A row staged mid-move keeps its name until the move is recorded:
            # its last landing went to that name's folder, and only the name
            # keeps another workspace from being given that folder meanwhile.
            where = " AND (name = %s OR dir_name IS DISTINCT FROM %s)"
            params.extend((name, moving_path(workspace_id)))

        update_clause = ", ".join(updates)

        try:
            async with _ws_cursor(conn) as cur:
                await cur.execute(
                    f"""
                    UPDATE workspaces
                    SET {update_clause}
                    WHERE workspace_id = %s AND status != 'deleted'{where}
                    RETURNING {_WS_COLS}
                    """,
                    params,
                )
                result = await cur.fetchone()
        except UniqueViolation as e:
            if name is None or _violated_index(e) != _USER_NAME_INDEX:
                raise
            async with _ws_cursor() as owner_cur:
                await owner_cur.execute(
                    "SELECT user_id FROM workspaces WHERE workspace_id = %s",
                    (workspace_id,),
                )
                owner = await owner_cur.fetchone()
            if owner is None:
                # The row went while the rename failed: not found, like any missing row.
                return None
            raise await _name_taken(owner["user_id"], name) from e

        if result:
            logger.debug(f"Updated workspace: {workspace_id}")
            return dict(result)
        if name is not None:
            current = await get_workspace(workspace_id, conn=conn)
            if current and current.get("dir_name") == moving_path(workspace_id):
                raise WorkspaceFolderMoving(workspace_id)
        return None

    except (WorkspaceNameInvalid, WorkspaceNameTaken, WorkspaceFolderMoving):
        raise
    except Exception as e:
        logger.error(f"Error updating workspace {workspace_id}: {e}")
        raise


async def update_workspace_status(
    workspace_id: str,
    status: str,
    *,
    expected_computer_always_on: Optional[bool] = None,
    start_claim: Optional[StartClaim] = None,
    conn=None,
) -> Optional[Dict[str, Any]]:
    """Only the provider-ref CAS may change the durable sandbox binding.

    Deleted rows retain sandbox_id; the tombstone guard prevents a racing reaper
    from reviving and handing out that sandbox. A start promoting its machine
    passes its ``start_claim``, as ``update_computer_status`` takes it, and the
    workspace is then written only with its computer.
    """
    try:
        now = datetime.now(timezone.utc)

        stopped_at_clause = ", stopped_at = %(now)s" if status == "stopped" else ""
        if _mirrors_to_computer(status):
            # As in update_computer_status: running ends any host outage and
            # the last start's failure, and either outcome a runtime switch.
            running_clause = (
                ", host_unavailable_since = NULL, start_failure = NULL"
                if status == "running"
                else ""
            )
            claim_clause = "" if status == "starting" else ", start_claim_id = NULL"
            computer_guard = (
                "\n                  AND c.is_always_on = %(expected_always_on)s"
                if expected_computer_always_on is not None
                else ""
            )
            if start_claim is not None:
                computer_guard += f"\n                  AND {start_claim_fence('c')}"
            # A guarded machine write that missed leaves its projects alone.
            shadow_guard = (
                "\n                  AND (SELECT count(*) FROM comp) > 0"
                if computer_guard
                else ""
            )
            query = shadowed_write(
                authority="workspace",
                computer_set=(
                    f"status = %(status)s{stopped_at_clause}{running_clause}"
                    f"{claim_clause}{settle_ssh_runtime(status)}"
                ),
                workspace_set=f"status = %(status)s{stopped_at_clause}",
                workspace_fence=FENCE_NOT_DELETED,
                computer_guard=computer_guard,
                workspace_guard=shadow_guard,
                computer_returning="c.computer_id AS mirrored_computer_id",
                workspace_returning=_WS_COLS,
                select="SELECT * FROM shadow WHERE workspace_id = %(workspace_id)s",
                fan_out=True,
                now="%(now)s",
            )
        else:
            query = f"""
                UPDATE workspaces
                SET status = %(status)s, updated_at = %(now)s{stopped_at_clause}
                WHERE workspace_id = %(workspace_id)s AND status != 'deleted'
                RETURNING {_WS_COLS}
            """
        params = {
            "status": status,
            "now": now,
            "workspace_id": workspace_id,
            "expected_always_on": expected_computer_always_on,
            "start_claim": start_claim,
        }

        async with _ws_cursor(conn) as cur:
            await cur.execute(query, params)
            result = await cur.fetchone()

        if result:
            logger.debug(f"Updated workspace {workspace_id} status to: {status}")
            # TODO(layering): database calls service pub/sub to wake cross-worker start
            # waiters and /events subscribers; failure falls back to polling.
            await publish_status_change(
                workspace_id, status, computer_id=result.get("computer_id")
            )
            if _mirrors_to_computer(status) and result.get("computer_id"):
                from src.server.services.computer_usage.transitions import (
                    note_mirrored_status,
                )

                # The ledger guards on the computer's own status, so a mirror
                # that never reached the machine changes no run.
                await note_mirrored_status(
                    str(result["computer_id"]), status, conn=conn
                )
            return dict(result)
        return None

    except Exception as e:
        logger.error(f"Error updating workspace {workspace_id} status: {e}")
        raise


class SandboxIdentityLostError(SandboxTransientError):
    """The losing provisioner must delete its sandbox and attach to the winner, never retry the write.

    Inherit SandboxTransientError so the chat funnel treats the race as recoverable;
    a bare RuntimeError becomes an unrecognized 500.
    """

    def __init__(self, workspace_id: str, sandbox_id: str):
        self.workspace_id = workspace_id
        self.sandbox_id = sandbox_id
        super().__init__(
            f"Workspace {workspace_id} was bound to a different sandbox while "
            f"{sandbox_id} was being provisioned"
        )


ANY_SANDBOX: Any = object()
"""Skip the identity guard on the completeness flag, for a runtime with no id."""


async def set_files_restore_incomplete(
    workspace_id: str,
    incomplete: bool,
    *,
    conn=None,
    sandbox_id: Any = ANY_SANDBOX,
) -> bool:
    """Fence restore bookkeeping by sandbox identity, including None, across provisional binds.

    A raise names the CAS replacement target; a clear names the certified sandbox,
    so neither changes a row another provisioner bound. It leaves updated_at
    alone: a bump would reshuffle the gallery after a failed restore.
    """
    guarded = sandbox_id is not ANY_SANDBOX
    guard = "AND sandbox_id IS NOT DISTINCT FROM %s" if guarded else ""
    params: tuple = (datetime.now(timezone.utc) if incomplete else None, workspace_id)
    if guarded:
        params += (sandbox_id,)
    async with _ws_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE workspaces
            SET files_restore_incomplete_at = %s
            WHERE workspace_id = %s {guard}
            """,
            params,
        )
        return cur.rowcount > 0


async def flag_sibling_restores_pending(
    computer_id: str,
    *,
    except_workspace_id: str,
    expected_provider_ref: Optional[str],
    start_claim: Optional[StartClaim] = None,
) -> int:
    """Raise the completeness flag on every other project of a machine being recreated.

    A recreate restores only the project that asked for it; the rest rejoin
    lazily, and until then an empty or stray folder of theirs on the new
    sandbox reads to a sync as the user having deleted everything. Fenced as
    the recreate's bind is: on the machine's ref, the identity the recreate
    replaces, and on the start's claim, so a provisioner that already lost the
    race, or a start the reaper took over, flags nothing. A rebuild that holds
    no claim fences on the ref alone: its bind takes any running row with that
    ref, and a start that defers hands the row back running on it.
    """
    claim_guard = start_claim_fence("c") if start_claim is not None else "TRUE"
    async with _ws_cursor() as cur:
        await cur.execute(
            f"""
            UPDATE workspaces w
            SET files_restore_incomplete_at = %(now)s
            WHERE w.computer_id = %(computer_id)s
              AND w.workspace_id <> %(except_workspace_id)s
              AND w.status <> 'deleted'
              AND w.files_restore_incomplete_at IS NULL
              AND EXISTS (
                  SELECT 1 FROM computers c
                  WHERE c.computer_id = w.computer_id
                    AND c.provider_ref IS NOT DISTINCT FROM %(expected_provider_ref)s
                    AND {claim_guard}
              )
            """,
            {
                "now": datetime.now(timezone.utc),
                "computer_id": normalize_uuid(computer_id),
                "except_workspace_id": normalize_uuid(except_workspace_id),
                "expected_provider_ref": expected_provider_ref,
                "start_claim": start_claim,
            },
        )
        return cur.rowcount


async def files_restore_incomplete(workspace_id: str, *, conn=None) -> bool:
    """Propagate read failures: defaulting to complete could authorize destructive work."""
    async with _ws_cursor(conn) as cur:
        await cur.execute(
            "SELECT files_restore_incomplete_at FROM workspaces "
            "WHERE workspace_id = %s",
            (workspace_id,),
        )
        row = await cur.fetchone()
    return bool(row and row["files_restore_incomplete_at"] is not None)


async def computer_backs_up_files(workspace_id: str, *, conn=None) -> bool:
    """Whether the switch of the computer holding the workspace leaves routine backups on.

    Read by each routine backup under the workspace's sync lock, so turning
    backups off stops every one that had not started when the switch landed,
    not only the passes planned after it."""
    async with _ws_cursor(conn) as cur:
        await cur.execute(
            "SELECT c.files_backup FROM workspaces w "
            "JOIN computers c ON c.computer_id = w.computer_id "
            "WHERE w.workspace_id = %s",
            (workspace_id,),
        )
        row = await cur.fetchone()
    return row is None or row["files_backup"] is not False


async def offer_files_restore(workspace_id: str, *, conn=None) -> bool:
    """Record that the folder is gone and restoring it waits on the owner.

    False when a restore is owed instead: one a move, a rollback or the owner
    already asked for is not theirs to decline, so an offer never stands
    beside the flag."""
    async with _ws_cursor(conn) as cur:
        await cur.execute(
            """
            UPDATE workspaces
            SET files_restore_offered_at = COALESCE(files_restore_offered_at, NOW())
            WHERE workspace_id = %s AND status <> 'deleted'
              AND files_restore_incomplete_at IS NULL
            """,
            (workspace_id,),
        )
        return cur.rowcount > 0


async def files_restore_offered(workspace_id: str, *, conn=None) -> bool:
    """Propagate read failures, as the flag's reader does: a backup that read
    no offer would mirror the emptied folder over the files it stands for."""
    async with _ws_cursor(conn) as cur:
        await cur.execute(
            "SELECT files_restore_offered_at FROM workspaces WHERE workspace_id = %s",
            (workspace_id,),
        )
        row = await cur.fetchone()
    return bool(row and row["files_restore_offered_at"] is not None)


async def settle_files_restore_offer(
    workspace_id: str, *, restore: bool, conn=None
) -> bool:
    """End a standing offer, owing its restore or dropping it; False if none stood.

    Owing the restore takes the offer's place in one write, so the backup is
    held by one or the other throughout. Either way the files arrive anew, as
    a move's do: every worker that attached the folder while the offer stood
    attaches it again, which lays the restore owed wherever the next open
    lands, or queues the bring-up the offer held back."""
    owe = (
        ", files_restore_incomplete_at = COALESCE(files_restore_incomplete_at, NOW())"
        if restore
        else ""
    )
    async with _ws_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE workspaces
            SET files_restore_offered_at = NULL, files_epoch = gen_random_uuid(){owe}
            WHERE workspace_id = %s AND files_restore_offered_at IS NOT NULL
            """,
            (workspace_id,),
        )
        return cur.rowcount > 0


async def workspace_owner(workspace_id: str, conn=None) -> str:
    """A missing owner must raise or storage keys could place bytes in an unowned namespace."""
    async with _ws_cursor(conn) as cur:
        await cur.execute(
            "SELECT user_id FROM workspaces WHERE workspace_id = %s",
            (workspace_id,),
        )
        row = await cur.fetchone()
    if not row:
        raise LookupError(f"Workspace {workspace_id} does not exist")
    return row["user_id"]


async def update_workspace_activity(
    workspace_id: str,
    conn=None,
    *,
    use: ComputerUse = "person",
) -> bool:
    """Independent SQL cooldowns avoid per-message writes while remaining worker-safe.
    ``use``: who it leaves behind it (``services/idle_policy.py``).

    The computer needs its own 60-second predicate so another project can keep the
    machine alive during this workspace's cooldown.
    """
    try:
        now = datetime.now(timezone.utc)
        stamp, due = activity_stamp("c", now="%(now)s")

        async with _ws_cursor(conn) as cur:
            await cur.execute(
                shadowed_write(
                    authority="workspace",
                    computer_set=stamp,
                    workspace_set="last_activity_at = %(now)s, updated_at = %(now)s",
                    workspace_fence=FENCE_NOT_DELETED,
                    computer_guard=f"\n                  AND {due}",
                    workspace_guard=(
                        "\n                  AND (w.last_activity_at IS NULL"
                        "\n                       OR w.last_activity_at"
                        "\n                          < %(now)s - INTERVAL '60 seconds')"
                    ),
                    computer_returning="c.computer_id",
                    workspace_returning="w.workspace_id",
                    select="SELECT count(*) AS stamped FROM shadow",
                    now="%(now)s",
                ),
                {"now": now, "workspace_id": workspace_id, "use": use},
            )
            row = await cur.fetchone()
            return bool((row or {}).get("stamped"))

    except Exception as e:
        logger.error(f"Error updating workspace {workspace_id} activity: {e}")
        raise


class WorkspaceBusyError(RuntimeError):
    """Deletion must wait for the workspace's root and background runs."""


class WorkspaceHasBots(WorkspaceBusyError):
    """A shared workspace's delete, refused while bots live in it: they are
    moved or removed first, or an organization admin deletes them with it
    (``delete_workspace(force_bots=True)``). ``bot_ids`` and ``bot_names``
    name them, oldest first."""

    type = "workspace_has_bots"

    def __init__(self, bot_ids: list[str], bot_names: list[str]):
        super().__init__(
            "Bots live in this workspace. Move or remove them before deleting it."
        )
        self.bot_ids = bot_ids
        self.bot_names = bot_names


MOVING_DELETE_REFUSAL = (
    "This workspace is moving to another computer. Delete it once the move finishes."
)
ACTIVE_WORK_DELETE_REFUSAL = (
    "This workspace has active work. Stop it or wait for it to finish before deleting."
)


class WorkspaceMovingError(SandboxTransientError):
    """Nothing reaches a workspace's folder while it moves to another computer.

    A transient sandbox error to every route, which answers it with a retry,
    since the move ends on its own.
    """

    def __init__(self, workspace_id: str):
        super().__init__(f"Workspace {workspace_id} is moving to another computer")
        self.workspace_id = workspace_id


async def workspace_is_moving(workspace_id: str, *, conn=None) -> bool:
    """Whether it is held by its own move, or by one of the computer it is on."""
    async with _ws_cursor(conn) as cur:
        await cur.execute(
            f"SELECT {workspace_move_fences('%(id)s::uuid')} AS moving", {"id": workspace_id}
        )
        return bool((await cur.fetchone())["moving"])


async def workspace_has_active_work(workspace_id: str) -> bool:
    """Whether a run is in progress on any of the workspace's threads, which
    its delete would refuse; read unlocked, for a caller asking before it starts."""
    async with _ws_cursor() as cur:
        return await workspace_has_live_runs(cur, workspace_id)


async def lock_run_workspace(conn, thread_id: str) -> None:
    """Serialize admission with deletion and moves across workers until START
    commits. A group chat is refused here, whatever the route checked: no
    path may leave it a run, and a thread never becomes one once made."""
    from src.server.contracts.group_chat import turn_refusal
    from src.server.database.conversation._sql import group_chat

    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT w.workspace_id, w.status, {group_chat('t')} AS group_chat,
                   {ATTACHED_PARENT_SQL} AS side_parent
            FROM workspaces w
            JOIN conversation_threads t ON t.workspace_id = w.workspace_id
            WHERE t.conversation_thread_id = %s
            FOR SHARE OF w
            """,
            (thread_id,),
        )
        workspace = await cur.fetchone()
        if not workspace:
            return
        if workspace["status"] == "deleted":
            raise ValueError("Cannot start work in a deleted workspace")
        if workspace["group_chat"]:
            raise turn_refusal()
        if parent := workspace["side_parent"]:
            await lock_side_chat_parent(cur, thread_id, parent)
    # Its own statement: one that waited on a move's claim for the row lock
    # would still read the move table as it stood before the claim.
    if await workspace_is_moving(workspace["workspace_id"], conn=conn):
        raise WorkspaceMovingError(str(workspace["workspace_id"]))


async def refuse_moved_off(
    conn, thread_id: str, computer_id: str, *, runs_in: Optional[str] = None
) -> None:
    """Refuse a turn checked to run on ``computer_id`` once its workspace is
    on another. Read on START's connection after ``lock_run_workspace``, so a
    move cannot commit between the two: one committed before is seen here,
    and one claimed after finds this run. A workspace on no computer yet
    binds at its turn, so it is not held to one.

    ``runs_in`` is the workspace the turn runs in when it is not its
    thread's: Home's stand-in, where a Home turn runs while Home's computer
    can't be reached, so the turn is held to the stand-in's computer. Its row
    is held from here to the commit, read after the turn's mark took the lock
    a removal of that computer holds (``home_away.mark_away``)."""
    async with conn.cursor(row_factory=dict_row) as cur:
        if runs_in is not None:
            await cur.execute(
                "SELECT workspace_id, computer_id FROM workspaces"
                " WHERE workspace_id = %s FOR SHARE",
                (runs_in,),
            )
        else:
            await cur.execute(
                """
                SELECT w.workspace_id, w.computer_id FROM workspaces w
                JOIN conversation_threads t ON t.workspace_id = w.workspace_id
                WHERE t.conversation_thread_id = %s
                """,
                (thread_id,),
            )
        workspace = await cur.fetchone()
    if workspace and workspace["computer_id"] and str(workspace["computer_id"]) != computer_id:
        raise WorkspaceMovingError(str(workspace["workspace_id"]))


async def delete_workspace(
    workspace_id: str,
    conn=None,
    *,
    bound_to: Optional[str] = None,
    keep_folder: bool = False,
    retired_bots: Optional[List[Dict[str, Any]]] = None,
    force_bots: bool = False,
) -> bool:
    """Project deletion must leave the shared computer alone.

    Sandbox teardown owns update_computer_status(computer_id, 'deleted'); until
    then the binding remains, and FENCE_NOT_DELETED prevents reuse after tombstoning.
    The tombstone is the only deletion: a row removed outright takes the layout
    owner's identity with it, and ON DELETE SET NULL leaves the folder unowned.

    ``keep_folder`` leaves the folder where it is: the tombstone holds its name
    with ``folder_kept`` and nothing queues its removal. That choice depends on
    the computer, so ``bound_to`` names the one it was made for, and a row a
    move has bound elsewhere since is refused rather than decided wrongly.

    ``retired_bots``, when given, receives the bots the delete retired
    (``bots.retire_for_workspace``), so the caller can drop their photos once
    the delete has committed.

    A shared workspace that bots live in is refused with
    ``WorkspaceHasBots``, read under the row's lock, so a bot made or moved
    in meanwhile is seen (``bots.hold_live_workspace``); with
    ``force_bots`` they are deleted with it instead, in the same
    transaction.
    """
    from src.server.database.egress_grants import (
        lock_user_egress_state,
        retire_workspace_grants,
    )

    try:
        async with get_db_connection(conn) as owned, owned.transaction():
            async with owned.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    "SELECT user_id FROM workspaces WHERE workspace_id = %s",
                    (workspace_id,),
                )
                owner = await cur.fetchone()
                if owner is None:
                    return False
                # Same lock order as grant sync: owner first, workspace second.
                await lock_user_egress_state(cur, owner["user_id"])
                await cur.execute(
                    "SELECT workspace_id, computer_id FROM workspaces WHERE workspace_id = %s FOR UPDATE",
                    (workspace_id,),
                )
                locked = await cur.fetchone()
                if bound_to is not None and str((locked or {}).get("computer_id")) != str(bound_to):
                    raise WorkspaceBusyError(MOVING_DELETE_REFUSAL)
                if await workspace_has_live_runs(cur, workspace_id):
                    raise WorkspaceBusyError(ACTIVE_WORK_DELETE_REFUSAL)
                if not force_bots:
                    await _refuse_if_bots(cur, workspace_id, owner["user_id"])
                # A move puts the folder back if it fails, after the delete
                # would have cleared a folder it found missing.
                if await workspace_is_moving(workspace_id, conn=owned):
                    raise WorkspaceBusyError(MOVING_DELETE_REFUSAL)
                # Exactly one of the two markers, whatever the row carried in.
                await cur.execute(
                    """
                    UPDATE workspaces
                    SET status = 'deleted',
                        config = CASE
                            WHEN computer_id IS NULL OR dir_name IS NULL THEN config
                            WHEN %(keep)s
                            THEN jsonb_set(
                                COALESCE(config, '{}'::jsonb) #- '{folder_cleanup_pending}',
                                '{folder_kept}',
                                'true'::jsonb
                            )
                            ELSE jsonb_set(
                                COALESCE(config, '{}'::jsonb) #- '{folder_kept}',
                                '{folder_cleanup_pending}',
                                'true'::jsonb
                            )
                        END,
                        updated_at = %(now)s
                    WHERE workspace_id = %(id)s AND status <> 'deleted'
                    RETURNING workspace_id, computer_id
                    """,
                    {
                        "keep": keep_folder,
                        "now": datetime.now(timezone.utc),
                        "id": workspace_id,
                    },
                )
                result = await cur.fetchone()
                if result:
                    await retire_workspace_grants(
                        cur, workspace_id, result.get("computer_id")
                    )
                    # No worker may serve the folder as linked once the
                    # tombstone is visible: a settle clears it.
                    await drop_workspace_links(cur, workspace_id)
                    # Its threads' public links end with it. The share
                    # lookup also refuses a deleted workspace; this keeps
                    # no thread marked shared that nothing can open.
                    await cur.execute(
                        "UPDATE conversation_threads SET is_shared = FALSE"
                        " WHERE workspace_id = %s AND is_shared",
                        (workspace_id,),
                    )
                    # A shared workspace leaves nothing of it published:
                    # owed with the tombstone, under its row's lock.
                    from src.server.database.drive.publications import (
                        owe_takedown_of_workspace,
                    )

                    await owe_takedown_of_workspace(
                        owned, workspace_id, by=owner["user_id"], reason="workspace_deleted"
                    )
                    from src.server.database.bots import retire_for_workspace

                    retired = await retire_for_workspace(cur, workspace_id)
                    if retired_bots is not None:
                        retired_bots.extend(retired)

        if result:
            logger.info(f"Deleted workspace: {workspace_id}")
            # Invalidate sibling workers' cached handles and notify /events of deletion.
            await publish_status_change(
                workspace_id, "deleted", computer_id=result.get("computer_id")
            )
            return True
        return False

    except Exception as e:
        logger.error(f"Error deleting workspace {workspace_id}: {e}")
        raise


async def _refuse_if_bots(cur, workspace_id: str, owner_id: str) -> None:
    """Raise ``WorkspaceHasBots`` when the workspace is a holder's and bots
    live in it; a person's workspace deletes its bots with it. ``cur`` is a
    ``dict_row`` cursor."""
    from src.server.database.shared_workspaces import is_holder

    if not is_holder(owner_id):
        return
    await cur.execute(
        "SELECT bot_id::text AS bot_id, name FROM bots"
        " WHERE workspace_id = %s AND user_id = %s AND reach = 'workspace'"
        " ORDER BY created_at, bot_id",
        (workspace_id, owner_id),
    )
    bots = await cur.fetchall()
    if bots:
        raise WorkspaceHasBots([b["bot_id"] for b in bots], [b["name"] for b in bots])


async def refuse_if_bots(workspace_id: str) -> None:
    """``WorkspaceHasBots`` ahead of a delete, as its transaction will read
    it, so a refused delete stops none of the workspace's work first."""
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT user_id FROM workspaces WHERE workspace_id = %s", (workspace_id,)
        )
        owner = await cur.fetchone()
        if owner is not None:
            await _refuse_if_bots(cur, workspace_id, owner["user_id"])


async def get_pending_workspace_folder_cleanups(
    *,
    computer_id: str | None = None,
    limit: int = 1000,
    conn=None,
) -> List[Dict[str, Any]]:
    """Return deleted projects whose sandbox folder still needs removal."""
    computer_filter = "AND w.computer_id = %s" if computer_id is not None else ""
    params: list[Any] = []
    if computer_id is not None:
        params.append(computer_id)
    params.append(limit)
    async with _ws_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT {_ws_cols("w")}
            FROM workspaces w
            JOIN computers c ON c.computer_id = w.computer_id
            WHERE w.status = 'deleted'
              AND w.dir_name IS NOT NULL
              AND c.status = 'running'
              AND c.provider_ref IS NOT NULL
              AND COALESCE(w.config, '{{}}'::jsonb)
                    @> '{{"folder_cleanup_pending": true}}'::jsonb
              {computer_filter}
            ORDER BY w.updated_at ASC, w.workspace_id
            LIMIT %s
            """,
            params,
        )
        return [dict(row) for row in await cur.fetchall()]


async def get_folder_cleanups_owed_by(
    computer_id: str, *, conn=None
) -> List[Dict[str, Any]]:
    """The deleted projects whose folder one computer still owes, whatever its status.

    The reaper reads running computers only. A machine its owner brought
    outlives the computer, whose removal is the last time the server reaches it.
    """
    async with _ws_cursor(conn) as cur:
        await cur.execute(
            """
            SELECT workspace_id, dir_name
            FROM workspaces
            WHERE computer_id = %s
              AND status = 'deleted'
              AND dir_name IS NOT NULL
              AND COALESCE(config, '{}'::jsonb)
                    @> '{"folder_cleanup_pending": true}'::jsonb
            ORDER BY updated_at ASC, workspace_id
            """,
            (computer_id,),
        )
        return [dict(row) for row in await cur.fetchall()]


async def complete_workspace_folder_cleanup(
    workspace_id: str,
    *,
    computer_id: str,
    dir_name: str,
    conn=None,
) -> bool:
    """Clear a cleanup claim only for the deleted workspace it describes.

    Clearing ``dir_name`` hands the folder name back: until now the tombstone
    held it, because the folder was still on disk.
    """
    async with _ws_cursor(conn) as cur:
        await cur.execute(
            """
            UPDATE workspaces
            SET config = COALESCE(config, '{}'::jsonb)
                    #- '{folder_cleanup_pending}',
                dir_name = NULL,
                updated_at = NOW()
            WHERE workspace_id = %s
              AND status = 'deleted'
              AND computer_id = %s
              AND dir_name = %s
              AND COALESCE(config, '{}'::jsonb)
                    @> '{"folder_cleanup_pending": true}'::jsonb
            """,
            (workspace_id, computer_id, dir_name),
        )
        return cur.rowcount > 0


async def defer_workspace_folder_cleanup(
    workspace_id: str,
    *,
    computer_id: str,
    dir_name: str,
    conn=None,
) -> bool:
    """Move a failed cleanup behind newer work without losing its claim."""
    async with _ws_cursor(conn) as cur:
        await cur.execute(
            """
            UPDATE workspaces
            SET updated_at = NOW()
            WHERE workspace_id = %s
              AND status = 'deleted'
              AND computer_id = %s
              AND dir_name = %s
              AND COALESCE(config, '{}'::jsonb)
                    @> '{"folder_cleanup_pending": true}'::jsonb
            """,
            (workspace_id, computer_id, dir_name),
        )
        return cur.rowcount > 0


async def batch_update_sort_order(
    user_id: str,
    items: List[Tuple[str, int]],
    conn=None,
) -> None:
    if not items:
        return

    try:
        values_parts = []
        params: list = []
        for ws_id, order in items:
            values_parts.append("(%s, %s)")
            params.extend([ws_id, order])
        values_sql = ", ".join(values_parts)
        params.append(user_id)

        async with _ws_cursor(conn) as cur:
            await cur.execute(
                f"""
                UPDATE workspaces w
                SET sort_order = v.new_order, updated_at = NOW()
                FROM (VALUES {values_sql}) AS v(wid, new_order)
                WHERE w.workspace_id = v.wid::uuid AND w.user_id = %s
                """,
                params,
            )
            updated = cur.rowcount

        if updated == 0:
            logger.warning(
                f"batch_update_sort_order: 0/{len(items)} rows updated for user {user_id}"
            )
        else:
            logger.info(
                f"Batch-updated sort_order for {updated}/{len(items)} workspaces (user {user_id})"
            )

    except Exception as e:
        logger.error(f"Error batch-updating sort_order for user {user_id}: {e}")
        raise


async def get_running_workspace_ids_for_user(user_id: str) -> List[str]:
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT workspace_id FROM workspaces "
                "WHERE user_id = %s AND status = 'running'",
                (user_id,),
            )
            return [str(r[0]) for r in await cur.fetchall()]


async def get_workspaces_by_status(
    status: str,
    limit: int = 100,
    conn=None,
) -> List[Dict[str, Any]]:
    try:
        async with _ws_cursor(conn) as cur:
            await cur.execute(
                f"""
                SELECT {_WS_COLS}
                FROM workspaces
                WHERE status = %s
                ORDER BY last_activity_at ASC NULLS FIRST
                LIMIT %s
                """,
                (status, limit),
            )
            results = await cur.fetchall()
        return [dict(r) for r in results]

    except Exception as e:
        logger.error(f"Error getting workspaces by status {status}: {e}")
        raise


_PREVIEW_JSONB = """artifacts = jsonb_set(
                        COALESCE({alias}.artifacts, '{{}}'::jsonb),
                        '{{preview_servers}}',
                        COALESCE({alias}.artifacts->'preview_servers', '{{}}'::jsonb)
                            || jsonb_build_object(%(port)s::text, %(cmd)s::text),
                        true
                    )"""


async def save_preview_command(workspace_id: str, port: int, command: str) -> None:
    """Ports belong to the computer; retain workspace copies for old readers."""
    try:
        async with get_db_connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    shadowed_write(
                        authority="workspace",
                        computer_set=_PREVIEW_JSONB.format(alias="c"),
                        workspace_set=_PREVIEW_JSONB.format(alias="w"),
                        computer_fence="",
                        workspace_fence="",
                        computer_returning="c.computer_id",
                        workspace_returning="w.workspace_id",
                        select="SELECT count(*) AS stamped FROM shadow",
                    ),
                    {
                        "port": str(port),
                        "cmd": command,
                        "workspace_id": workspace_id,
                    },
                )
    except Exception:
        logger.debug("Failed to persist preview command", exc_info=True)


async def get_preview_command(workspace_id: str, port: int) -> Optional[str]:
    try:
        async with get_db_connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT artifacts->'preview_servers'->>%s FROM workspaces WHERE workspace_id = %s",
                    (str(port), workspace_id),
                )
                row = await cur.fetchone()
                return row[0] if row else None
    except Exception:
        logger.debug("Failed to read preview command", exc_info=True)
        return None
