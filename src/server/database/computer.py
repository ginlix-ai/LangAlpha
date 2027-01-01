"""Computer persistence with atomic workspace shadows for rolling deploys.

Old deployment readers and platform capacity accounting still need workspace
shadows; comp must lock first and shadow must depend on its output, using
(SELECT count(*) FROM comp) even when no rows are needed, to avoid deadlocks.
Enforce fences in UPDATE so PostgreSQL rechecks under lock: computer entry uses
provider_ref, workspace entry uses sandbox_id.
NULL computer_id rows, including an unbound Home and backfill tie-break
losers, retain the single-table path.
"""

import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from collections.abc import Mapping
from typing import Any, Dict, List, NamedTuple, Optional, Sequence

from psycopg import sql
from psycopg.errors import UniqueViolation
from psycopg.rows import dict_row
from psycopg.types.json import Json

from src.server.contracts.computer_use import ComputerUse
from src.server.database.computer_names import (
    COMPUTER_NAME_INDEX,
    ComputerNameTaken,
    name_taken,
)
from src.server.database.conversation.errors import _unique_violation_constraint
from src.server.database.home_workspace import get_home_workspace_id
from src.server.database.pool import get_db_connection
from src.server.database.sql_fences import (
    COMPUTER_COLS as _COMPUTER_COLS,
)
from src.server.database.sql_fences import (
    activity_stamp,
    readiness_col,
    computer_cols,
    FENCE_BINDABLE,
    advisory_key,
    FENCE_LIVE_WORKSPACE,
    FENCE_NOT_DELETED,
    SHADOWED_IDS,
    START_FAILURES_SQL,
    StartClaim,
    shadowed_write,
    start_claim_fence,
)
from src.server.utils.pg_sanitize import normalize_uuid

__all__ = [
    "FENCE_BINDABLE",
    "FENCE_LIVE_WORKSPACE",
    "FENCE_NOT_DELETED",
]

logger = logging.getLogger(__name__)

DEFAULT_ROOT_DIR = "/home/workspace"

# Match migration 046's CHECK; 'unbound' is a workspace's, never a computer's.
COMPUTER_STATUSES = (
    "creating",
    "starting",
    "running",
    "stopping",
    "stopped",
    "error",
    "deleted",
)

_SETTABLE_SCALAR_COLUMNS = frozenset({"resource_tier", "is_always_on"})

# layout_version 0 is "no sandbox has reported one", not layout v0: the column's
# only writer is stamp_computer_layout_version, and 046 backfills every machine
# at 0 because workspaces never recorded a layout at all.
LAYOUT_VERSION_UNOBSERVED = 0


def observed_layout_version(computer: Dict[str, Any]) -> Optional[int]:
    """None until a sync reports one, so no reader can compare against a v0."""
    version = computer.get("layout_version")
    if version is None or int(version) == LAYOUT_VERSION_UNOBSERVED:
        return None
    return int(version)


@asynccontextmanager
async def _computer_cursor(conn=None):
    async with get_db_connection(conn) as owned:
        async with owned.cursor(row_factory=dict_row) as cur:
            yield cur


@asynccontextmanager
async def computer_capacity_lock(user_id: str):
    """One at a time per user, from asking what their plan has room for to the
    committed create or size that takes it."""
    from src.server.database.session_lock import release_session_lock

    key = f"computer-capacity:{user_id}"
    async with get_db_connection() as conn:
        try:
            async with conn.transaction():
                await conn.execute("SET LOCAL lock_timeout = '30s'")
                await conn.execute(
                    "SELECT pg_advisory_lock(hashtextextended(%s, 0))", (key,)
                )
            yield conn
        finally:
            await release_session_lock(conn, key)


def computer_advisory_key(computer_id: str) -> int:
    """Use the C(computer) domain to avoid collisions with bare 32-bit workspace hashtext locks."""
    return advisory_key("C", computer_id)


async def get_live_computer_kinds(*, conn=None) -> Dict[str, int]:
    """Count the computers not deleted, per provider kind.

    A kind stays served for as long as computers of it exist, so a provider
    switch keeps the old kind's Secrets current with no config to remember.
    """
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            """
            SELECT kind, count(*) AS computers
            FROM computers
            WHERE status <> 'deleted'
            GROUP BY kind
            """
        )
        return {str(r["kind"]): int(r["computers"]) for r in await cur.fetchall()}


async def any_computer_exists(*, conn=None) -> bool:
    """Whether this deployment ever had a computer, deleted ones included."""
    async with _computer_cursor(conn) as cur:
        await cur.execute("SELECT EXISTS (SELECT 1 FROM computers) AS found")
        row = await cur.fetchone()
        return bool(row and row["found"])


def bind_provider_ref_statement(
    *,
    authority: str,
    returning: str,
    guard_always_on: bool = False,
    guard_host_outage: bool = False,
    guard_start_claim: bool = False,
    guard_running: bool = False,
    keeps_start: bool = False,
) -> str:
    """Share identity and lifecycle fences so computer and workspace binds cannot diverge.

    IS NOT DISTINCT FROM fences the previous ref; lifecycle fencing prevents a
    racing bind from reviving a stopped machine. A bind is a sandbox that
    started, so it ends any host outage the row was timing and clears the
    last start's failure, and the toolset stamp, which the sandbox before it
    earned. A rebuild a host outage authorized also fences on
    that outage still running: the old sandbox resuming meanwhile ends it,
    and then the old one is kept. Under a spec change in progress the
    computer bind also records the tier its sandbox was built at
    (``built_tier``, null for one it did not build), which is how the
    change's settle tells a rebuild at its target from any other bind.
    A start's bind lands only while the row is still its 'starting', so a
    start the reaper took over cannot bind into the one that claimed the row
    after it, nor into the running row that start left. A rebuild that holds
    no claim binds only over a running row, so not into another's start.
    ``keeps_start`` leaves the row in the caller's 'starting', for a sandbox
    not ready to use: the holder starts it, or hands the row back 'stopped'.
    """
    always_on_guard = (
        "\n                  AND c.is_always_on = %(expected_always_on)s"
        if guard_always_on
        else ""
    )
    outage_guard = (
        "\n                  AND c.host_unavailable_since"
        " = %(expected_host_unavailable_since)s"
        if guard_host_outage
        else ""
    )
    claim_guard = (
        f"\n                  AND {start_claim_fence('c')}" if guard_start_claim else ""
    )
    if guard_running:
        claim_guard += "\n                  AND c.status = 'running'"
    running = "status = 'running',\n                    "
    common = {
        "computer_set": (
            f"{'' if keeps_start else running}provider_ref = %(provider_ref)s,\n"
            "                    platform_secret_version = %(platform_secret_version)s,\n"
            "                    host_unavailable_since = NULL,\n"
            "                    start_failure = NULL,\n"
            "                    toolset_version = NULL"
            + (
                ""
                if keeps_start
                else ",\n                    start_claim_id = NULL"
                + settle_ssh_runtime("running")
            )
        ),
        "workspace_set": (
            f"{'' if keeps_start else running}sandbox_id = %(provider_ref)s,\n"
            "                    platform_secret_version = %(platform_secret_version)s"
        ),
        "computer_fence": FENCE_BINDABLE,
        # With the status left alone nothing is revived, and a workspace left
        # on the old id would have its next opening rebuild the computer.
        "workspace_fence": FENCE_NOT_DELETED if keeps_start else FENCE_BINDABLE,
        "computer_guard": (
            "\n                  AND c.provider_ref IS NOT DISTINCT FROM"
            " %(expected_previous)s"
            f"{always_on_guard}{outage_guard}{claim_guard}"
        ),
    }
    if authority == "computer":
        computer_set = (
            f"{common['computer_set']},\n"
            "                    spec_change = CASE"
            " WHEN c.spec_change->>'state' = 'in_progress'"
            " THEN c.spec_change"
            " || jsonb_build_object('bound_tier', %(built_tier)s::text)"
            " ELSE c.spec_change END"
        )
        return shadowed_write(
            authority="computer",
            computer_returning=_COMPUTER_COLS,
            workspace_returning="w.workspace_id",
            workspace_guard=(
                "\n                  AND w.sandbox_id IS NOT DISTINCT FROM"
                " %(expected_previous)s"
            ),
            select=f"SELECT {returning}, {SHADOWED_IDS} FROM comp",
            **{**common, "computer_set": computer_set},
        )
    if authority == "workspace":
        return shadowed_write(
            authority="workspace",
            computer_returning="c.computer_id",
            workspace_returning=f"{returning}, m.mirrored AS computers_bound",
            # An unbound Home and a backfill tie-break loser have no machine to
            # fence, so the mirror count only has to hold for a bound row.
            workspace_guard=(
                "\n                  AND w.sandbox_id IS NOT DISTINCT FROM"
                " %(expected_previous)s"
                "\n                  AND (w.computer_id IS NULL OR m.mirrored > 0)"
            ),
            select="SELECT * FROM shadow",
            **common,
        )
    raise ValueError(f"Unknown bind authority: {authority!r}")


async def get_computer_for_workspace(
    workspace_id: str,
    *,
    conn=None,
) -> Optional[Dict[str, Any]]:
    """Keep workspace-to-machine resolution centralized.

    The join already has the project's row, so ``dir_name`` rides along: the
    binding needs the folder as often as it needs the machine, and a second
    query for it is a second answer that can disagree with this one, and so
    does ``files_epoch``, which says which arrival of the files a worker's
    record of the folder is for, and ``previous_root_dirs`` and
    ``previous_dir_names``, which a fold of the workspace's older paths reads
    beside the machine's own root and folder, and ``workspace_name``, which
    names a shared workspace's computer where the computer's own name, set
    once from the workspace's, may be an older one. None is normal for an
    unbound Home and backfill shared-sandbox tie-break losers.
    """
    workspace_id = normalize_uuid(workspace_id)
    if workspace_id is None:
        return None

    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT {computer_cols("c")}, {readiness_col("c")}, w.dir_name, w.files_epoch,
                w.previous_root_dirs, w.previous_dir_names, w.name AS workspace_name
            FROM computers c
            JOIN workspaces w ON w.computer_id = c.computer_id
            WHERE w.workspace_id = %s AND c.{FENCE_NOT_DELETED}
            """,
            (workspace_id,),
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def get_computer_for_thread(thread_id: str, *, conn=None) -> Optional[Dict[str, Any]]:
    """The computer the thread's workspace is bound to; None for an unbound Home."""
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT {computer_cols("c")}
            FROM computers c
            JOIN workspaces w ON w.computer_id = c.computer_id
            JOIN conversation_threads t ON t.workspace_id = w.workspace_id
            WHERE t.conversation_thread_id = %s AND c.{FENCE_NOT_DELETED}
            """,
            (thread_id,),
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def get_computer(
    computer_id: str,
    *,
    include_deleted: bool = False,
    conn=None,
) -> Optional[Dict[str, Any]]:
    computer_id = normalize_uuid(computer_id)
    if computer_id is None:
        return None

    status_filter = "" if include_deleted else f"AND {FENCE_NOT_DELETED}"
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT {_COMPUTER_COLS}, {readiness_col()}
            FROM computers
            WHERE computer_id = %s {status_filter}
            """,
            (computer_id,),
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def get_computer_by_provider_ref(
    kind: str,
    provider_ref: str,
    *,
    conn=None,
) -> Optional[Dict[str, Any]]:
    """Two projects naming one sandbox are two projects on one machine.

    Reads the target of idx_computers_provider_ref, so the edge resolve can
    adopt the existing machine instead of inserting a second row for the
    sandbox and tripping that index.
    """
    if not provider_ref:
        return None
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT {_COMPUTER_COLS}
            FROM computers
            WHERE kind = %s AND provider_ref = %s AND {FENCE_NOT_DELETED}
            """,
            (kind, provider_ref),
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def get_computers_for_user(
    user_id: str,
    *,
    include_deleted: bool = False,
    conn=None,
) -> List[Dict[str, Any]]:
    status_filter = "" if include_deleted else f"AND {FENCE_NOT_DELETED}"
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT {_COMPUTER_COLS}
            FROM computers
            WHERE user_id = %s {status_filter}
            ORDER BY is_primary DESC,
                     COALESCE(last_activity_at, updated_at) DESC,
                     computer_id
            """,
            (user_id,),
        )
        return [dict(r) for r in await cur.fetchall()]


async def count_live_computers_of_kind(
    user_id: str, kind: str, *, conn=None
) -> int:
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT count(*) AS computers
            FROM computers
            WHERE user_id = %s AND kind = %s AND {FENCE_NOT_DELETED}
            """,
            (user_id, kind),
        )
        row = await cur.fetchone()
        return int(row["computers"]) if row else 0


async def get_computer_roster(
    user_id: str,
    *,
    conn=None,
) -> List[Dict[str, Any]]:
    """The user's live computers by id and name, with the kind and provider
    config (whether it is a machine of the user's own), its settings
    (``config``: how many Claude Code CLIs it runs at once), root (where its
    workspace folders sit) and status, and ``is_home`` on the one the user's
    Home is on, read in the same snapshot as the names.

    Primary first, then oldest, so a listing of them reads the same on every
    turn.
    """
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT c.computer_id, c.name, c.kind, c.provider_config, c.config, c.root_dir, c.status,
                   c.computer_id IS NOT DISTINCT FROM (
                       SELECT h.computer_id FROM workspaces h
                       WHERE h.workspace_id = %(home_id)s AND h.{FENCE_NOT_DELETED}
                   ) AS is_home
            FROM computers c
            WHERE c.user_id = %(user_id)s AND c.{FENCE_NOT_DELETED}
            ORDER BY c.is_primary DESC, c.created_at, c.computer_id
            """,
            {"user_id": user_id, "home_id": get_home_workspace_id(user_id)},
        )
        return [dict(r) for r in await cur.fetchall()]


async def get_primary_computer(
    user_id: str,
    *,
    conn=None,
) -> Optional[Dict[str, Any]]:
    """Migration 046's partial unique (user_id) WHERE is_primary index guarantees one row."""
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT {_COMPUTER_COLS}
            FROM computers
            WHERE user_id = %s AND is_primary AND {FENCE_NOT_DELETED}
            """,
            (user_id,),
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def get_home_computer(user_id: str, *, conn=None) -> Optional[Dict[str, Any]]:
    """The computer a turn in the user's Home runs on: the one Home is bound
    to, else the primary, which Home binds to on its first start or turn
    (``turn_runtime.TurnRoute.bind``). None for a user with no computer."""
    return await get_computer_for_workspace(
        get_home_workspace_id(user_id), conn=conn
    ) or await get_primary_computer(user_id, conn=conn)


async def get_computers_by_status(
    status: str,
    limit: int = 100,
    *,
    offset: int = 0,
    conn=None,
) -> List[Dict[str, Any]]:
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT {_COMPUTER_COLS}, {readiness_col()}
            FROM computers
            WHERE status = %s
            ORDER BY last_activity_at ASC NULLS FIRST, computer_id
            LIMIT %s OFFSET %s
            """,
            (status, limit, offset),
        )
        return [dict(r) for r in await cur.fetchall()]


# Mark a pending retirement as its owner's remove of the computer, and that
# remove as one that has already torn the machine down.
RETIRE_BY_OWNER = "retire_by_owner"
RETIRE_TORN_DOWN = "retire_torn_down"


async def get_retirement_pending_computers(
    limit: int = 100,
    *,
    conn=None,
) -> List[Dict[str, Any]]:
    """Find every machine whose delete-time retirement decision is unsettled."""
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT {_COMPUTER_COLS}
            FROM computers c
            WHERE c.status <> 'deleted'
              AND COALESCE(c.config, '{{}}'::jsonb)
                    @> '{{"retire_when_empty": true}}'::jsonb
            ORDER BY c.updated_at ASC
            LIMIT %s
            """,
            (limit,),
        )
        return [dict(r) for r in await cur.fetchall()]


async def mark_computer_retirement_pending(
    computer_id: str,
    *,
    by_owner: bool = False,
    torn_down: bool = False,
    conn=None,
) -> bool:
    """Durably ask cleanup to finish retiring this machine once it is empty.

    True only when this call set the marker, so a request that takes back its
    own marker can tell it from one another delete left owed. ``by_owner``
    also records that the retirement is its owner's remove
    (``RETIRE_BY_OWNER``), on a marker already set too, so a sweep that
    finishes it retires it as the owner's; True then when it wrote either.
    ``torn_down`` adds ``RETIRE_TORN_DOWN`` beside it.
    """
    owner = {RETIRE_BY_OWNER: True} if by_owner else {}
    if torn_down:
        owner[RETIRE_TORN_DOWN] = True
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET config = jsonb_set(
                    COALESCE(config, '{{}}'::jsonb),
                    '{{retire_when_empty}}',
                    'true'::jsonb
                ) || %s::jsonb,
                updated_at = NOW()
            WHERE computer_id = %s
              AND {FENCE_NOT_DELETED}
              AND NOT COALESCE(config, '{{}}'::jsonb) @> %s::jsonb
            """,
            (Json(owner), computer_id, Json({"retire_when_empty": True, **owner})),
        )
        return cur.rowcount > 0


async def defer_computer_retirement(
    computer_id: str,
    *,
    conn=None,
) -> bool:
    """Move a pending retirement behind newer ones in the sweep's order.

    Only while it is still pending: a marker taken off since the sweep read it
    was settled by whoever took it off, and putting it back would retire a
    computer its owner was told stays.
    """
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET updated_at = NOW()
            WHERE computer_id = %s
              AND {FENCE_NOT_DELETED}
              AND COALESCE(config, '{{}}'::jsonb)
                    @> '{{"retire_when_empty": true}}'::jsonb
            """,
            (computer_id,),
        )
        return cur.rowcount > 0


async def clear_computer_retirement_pending(
    computer_id: str,
    *,
    conn=None,
) -> bool:
    """Cancel a retirement request after the locked emptiness check keeps the row."""
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET config = COALESCE(config, '{{}}'::jsonb)
                    #- '{{retire_when_empty}}' #- '{{{RETIRE_BY_OWNER}}}'
                    #- '{{{RETIRE_TORN_DOWN}}}',
                updated_at = NOW()
            WHERE computer_id = %s
              AND {FENCE_NOT_DELETED}
              AND COALESCE(config, '{{}}'::jsonb)
                    @> '{{"retire_when_empty": true}}'::jsonb
            """,
            (computer_id,),
        )
        return cur.rowcount > 0


async def set_computer_setting(
    computer_id: str, user_id: str, key: str, value: Any, *, conn=None
) -> bool:
    """Set one of the user's computer's settings in its ``config``, or with
    ``value`` None remove it. False where the computer is gone or not theirs."""
    return await set_computer_settings(computer_id, user_id, {key: value}, conn=conn)


async def set_computer_settings(
    computer_id: str, user_id: str, settings: Mapping[str, Any], *, conn=None
) -> bool:
    """:func:`set_computer_setting` for several at once, in one write, so a
    reader never sees some of them changed and not the rest."""
    removed = [key for key, value in settings.items() if value is None]
    kept = {key: value for key, value in settings.items() if value is not None}
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET config = (COALESCE(config, '{{}}'::jsonb) - %s::text[]) || %s::jsonb,
                updated_at = NOW()
            WHERE computer_id = %s
              AND user_id = %s
              AND {FENCE_NOT_DELETED}
            """,
            (removed, Json(kept), computer_id, user_id),
        )
        return cur.rowcount > 0


# What a computer's owner chose for its browser (``services.browser_settings``):
# the live view's quality, whether it also shows as a window, and whether it
# keeps sign-ins between its starts.
BROWSER_QUALITY_KEY = "browser_quality"
BROWSER_WINDOW_KEY = "browser_window"
BROWSER_SIGNINS_KEY = "browser_signins"
# The revision of the last save of any of them, and of the last that included
# the sign-ins: 20 lowercase hex digits of nanoseconds, which the machine
# compares as text, dropping what is older than what it holds.
BROWSER_REVISION_KEY = "browser_rev"
BROWSER_SIGNINS_REVISION_KEY = "browser_signins_rev"


def _stored_revision(key: str) -> str:
    return f"""CASE WHEN config->>'{key}' ~ '^[0-9a-f]{{20}}$'
        THEN ('x' || right(config->>'{key}', 16))::bit(64)::bigint
        ELSE 0
    END"""


# The next revision, made under the row's lock so revisions follow commit
# order: now, or one past the stored ones when that is later. Made in Python
# before the write, two saves could commit in the opposite order to their
# revisions and leave the row behind what the machine took, for good. The
# sign-ins revision counts too, for a row saved before every save had one.
_NEXT_BROWSER_REVISION = f"""lpad(to_hex(GREATEST(
    (extract(epoch FROM clock_timestamp()) * 1000000000)::bigint,
    {_stored_revision(BROWSER_REVISION_KEY)} + 1,
    {_stored_revision(BROWSER_SIGNINS_REVISION_KEY)} + 1
)), 20, '0')"""


async def save_browser_choices(
    computer_id: str, user_id: str, choices: Mapping[str, Any], *, conn=None
) -> Optional[Dict[str, Any]]:
    """Save browser *choices* (config keys, None removing one) on the user's
    computer under one new revision, also the sign-ins revision when they are
    among them, and answer the row as saved. None where the computer is gone
    or not theirs.

    The revision is read once, in a subquery, so the two stay equal.
    """
    removed = [key for key, value in choices.items() if value is None]
    kept = {key: value for key, value in choices.items() if value is not None}
    stamped = [BROWSER_REVISION_KEY]
    if BROWSER_SIGNINS_KEY in choices:
        stamped.append(BROWSER_SIGNINS_REVISION_KEY)
    stamps = ", ".join(f"'{key}', saved.revision" for key in stamped)
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET config = (
                    SELECT saved.config || jsonb_build_object({stamps})
                    FROM (
                        SELECT (COALESCE(config, '{{}}'::jsonb) - %s::text[]) || %s::jsonb AS config,
                            {_NEXT_BROWSER_REVISION} AS revision
                    ) AS saved
                ),
                updated_at = NOW()
            WHERE computer_id = %s
              AND user_id = %s
              AND {FENCE_NOT_DELETED}
            RETURNING {_COMPUTER_COLS}
            """,
            (removed, Json(kept), computer_id, user_id),
        )
        row = await cur.fetchone()
    return dict(row) if row else None


# What a computer's owner asked of it that the server carries out later, in
# its config, so every worker reads the same and it outlives a restart.
# ``make_primary``: make it primary once its first start completes
# (``{"state": "pending"}``, with ``taken_at`` while a worker applies it and
# ``tried_at`` once one tried and must try again, or ``"dropped"`` with the
# refusal's ``error``).
# ``removal``: remove it once what leaves it first has: the workspaces its
# owner keeps, one move at a time (``{"state": "moving_workspaces",
# "move_id", ...}``, ``move_workspaces`` naming those still to go, the one
# moving first), then Home (``"waiting_for_home"``). It ends
# ``"workspaces_not_moved"``, ``"home_did_not_move"`` or ``"not_removed"``
# with an ``error``, or ``"removed"``.
MAKE_PRIMARY_INTENT = "make_primary"
REMOVAL_INTENT = "removal"

# How long a worker applying a make-primary holds it before another may: past
# the flip or the move's claim it applies, which are short database writes,
# so one held this long is a worker that went midway.
_MAKE_PRIMARY_LEASE = "make_interval(mins => 5)"
_MAKE_PRIMARY_FREE = (
    f"config->'{MAKE_PRIMARY_INTENT}'->>'state' = 'pending'"
    f" AND COALESCE((config->'{MAKE_PRIMARY_INTENT}'->>'taken_at')::timestamptz, '-infinity')"
    f" < NOW() - {_MAKE_PRIMARY_LEASE}"
)


async def take_make_primary_intent(computer_id: str) -> Optional[str]:
    """Claim a pending make-primary for this worker to apply, answering the
    claim's stamp for ``end_make_primary_intent``; None when none is pending
    or another worker holds it.

    The intent stays on the row while it is applied, so a worker that goes
    midway leaves it to the next start or sweep once its lease lapses.
    """
    async with _computer_cursor() as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET config = jsonb_set(
                config, '{{{MAKE_PRIMARY_INTENT},taken_at}}', to_jsonb(clock_timestamp()::text)
            )
            WHERE computer_id = %s AND {FENCE_NOT_DELETED} AND {_MAKE_PRIMARY_FREE}
            RETURNING config->'{MAKE_PRIMARY_INTENT}'->>'taken_at' AS taken_at
            """,
            (computer_id,),
        )
        row = await cur.fetchone()
        return row["taken_at"] if row else None


async def end_make_primary_intent(
    computer_id: str, taken_at: str, intent: Optional[Dict[str, Any]] = None
) -> bool:
    """End the make-primary this worker took at ``taken_at``: cleared once
    applied, or replaced by ``intent`` (pending again, or dropped with why).
    One pending again is stamped ``tried_at``, so the sweep reaches the
    untried first and one that keeps waiting never holds the others back.
    Never over one another worker has taken since."""
    async with _computer_cursor() as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET config = CASE WHEN %(intent)s::jsonb IS NULL
                THEN config - '{MAKE_PRIMARY_INTENT}'
                ELSE jsonb_set(
                    config,
                    '{{{MAKE_PRIMARY_INTENT}}}',
                    %(intent)s::jsonb || CASE
                        WHEN %(intent)s::jsonb->>'state' = 'pending'
                        THEN jsonb_build_object('tried_at', clock_timestamp())
                        ELSE '{{}}'::jsonb END)
            END
            WHERE computer_id = %(computer_id)s
              AND config->'{MAKE_PRIMARY_INTENT}'->>'taken_at' = %(taken_at)s
            """,
            {
                "intent": Json(intent) if intent is not None else None,
                "computer_id": computer_id,
                "taken_at": taken_at,
            },
        )
        return cur.rowcount > 0


async def list_pending_make_primary(limit: int = 50) -> List[Dict[str, Any]]:
    """Running computers whose make-primary is still pending and held by no
    worker: one whose start completed on a worker that went before applying
    it, or that went midway, or one that had to wait. Not one behind a tunnel
    that is down, which would only be refused again; the untried first, then
    the longest since tried."""
    from src.server.database.ssh_tunnels import computer_tunnel_down_sql

    async with _computer_cursor() as cur:
        await cur.execute(
            f"""
            SELECT {_COMPUTER_COLS} FROM computers
            WHERE status = 'running' AND {_MAKE_PRIMARY_FREE}
              AND NOT {computer_tunnel_down_sql("computers.computer_id::text")}
            ORDER BY (config->'{MAKE_PRIMARY_INTENT}'->>'tried_at')::timestamptz
                     NULLS FIRST, updated_at
            LIMIT %s
            """,
            (limit,),
        )
        return [dict(r) for r in await cur.fetchall()]


async def list_removals_after_moves(
    computer_id: Optional[str] = None, limit: int = 50
) -> List[Dict[str, Any]]:
    """Computers whose removal waits on a workspace's or Home's move off them
    that has ended, with its ``move_phase`` and ``move_error``; only
    ``computer_id`` when named."""
    async with _computer_cursor() as cur:
        await cur.execute(
            f"""
            SELECT {computer_cols("c")}, m.phase AS move_phase, m.error AS move_error
            FROM computers c
            JOIN workspace_moves m
              ON m.move_id = (c.config->'{REMOVAL_INTENT}'->>'move_id')::uuid
            WHERE c.{FENCE_NOT_DELETED}
              AND {_removal_waits("c.")}
              AND {_removal_free("c.")}
              AND m.phase IN ('done', 'failed', 'cancelled')
              AND (%(computer_id)s::uuid IS NULL OR c.computer_id = %(computer_id)s::uuid)
            ORDER BY m.finished_at
            LIMIT %(limit)s
            """,
            {"computer_id": normalize_uuid(computer_id) if computer_id else None, "limit": limit},
        )
        return [dict(r) for r in await cur.fetchall()]


# How long a worker settling a removal holds it before another may: past
# the workspaces it deletes, each backed up first, and the machine it dials,
# so one held this long is a worker that went midway.
REMOVAL_LEASE = timedelta(minutes=30)


#: The states of a removal whose move ``move_id`` is still to be settled.
_REMOVAL_WAITING = ("moving_workspaces", "waiting_for_home")


class RemovalClaim(NamedTuple):
    """The removal a move is claimed for: the computer it leaves, the
    ``REMOVAL_INTENT`` to record there with the claim, and, from the worker
    settling the move before it, the stamp ``take_removal_intent`` gave. One
    that outlasted its lease must not start a move over what another worker or
    a new request has made of the removal since; an owner's own request has no
    stamp, and replaces what is there unless a worker holds it."""

    computer_id: str
    intent: Dict[str, Any]
    taken_at: Optional[str] = None


def removal_waiting(intent: Mapping[str, Any]) -> bool:
    """Whether the removal still has a move to settle."""
    return intent.get("state") in _REMOVAL_WAITING


def removal_waits_on(computer: Mapping[str, Any], move_id: str) -> bool:
    """Whether the computer is removed once the move ``move_id`` off it, and
    any after it, commit."""
    intent = (computer.get("config") or {}).get(REMOVAL_INTENT) or {}
    return removal_waiting(intent) and intent.get("move_id") == move_id


def _removal_waits(prefix: str = "") -> str:
    states = ", ".join(f"'{state}'" for state in _REMOVAL_WAITING)
    return f"{prefix}config->'{REMOVAL_INTENT}'->>'state' IN ({states})"


def _removal_free(prefix: str = "") -> str:
    return (
        f"COALESCE(({prefix}config->'{REMOVAL_INTENT}'->>'taken_at')::timestamptz, '-infinity')"
        f" < NOW() - make_interval(secs => {REMOVAL_LEASE.total_seconds()})"
    )


def removal_held(intent: Dict[str, Any]) -> bool:
    """Whether a worker is settling this removal now. Its computer is marked
    deleted before the machine is left and what that left is recorded, so a
    removal still held there has not finished saying how it ended."""
    taken_at = intent.get("taken_at")
    if not taken_at:
        return False
    try:
        taken = datetime.fromisoformat(taken_at)
    except ValueError:
        return False
    return datetime.now(taken.tzinfo) - taken < REMOVAL_LEASE


async def take_removal_intent(computer_id: str, move_id: str) -> Optional[str]:
    """Claim the removal waiting on the move ``move_id`` for this worker to
    settle, answering the claim's stamp for ``end_removal_intent``; None when
    it no longer waits on that move or another worker holds it. The move's
    runner and every worker's sweep reach the same row."""
    async with _computer_cursor() as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET config = jsonb_set(
                config, '{{{REMOVAL_INTENT},taken_at}}', to_jsonb(clock_timestamp()::text)
            )
            WHERE computer_id = %s AND {FENCE_NOT_DELETED}
              AND {_removal_waits()}
              AND config->'{REMOVAL_INTENT}'->>'move_id' = %s
              AND {_removal_free()}
            RETURNING config->'{REMOVAL_INTENT}'->>'taken_at' AS taken_at
            """,
            (computer_id, move_id),
        )
        row = await cur.fetchone()
        return row["taken_at"] if row else None


async def renew_removal_intent(computer_id: str, taken_at: str) -> Optional[str]:
    """Hold the removal this worker took at ``taken_at`` a full lease longer,
    answering its new stamp; None when another has it since."""
    async with _computer_cursor() as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET config = jsonb_set(
                config, '{{{REMOVAL_INTENT},taken_at}}', to_jsonb(clock_timestamp()::text)
            )
            WHERE computer_id = %s
              AND config->'{REMOVAL_INTENT}'->>'taken_at' = %s
            RETURNING config->'{REMOVAL_INTENT}'->>'taken_at' AS taken_at
            """,
            (computer_id, taken_at),
        )
        row = await cur.fetchone()
        return row["taken_at"] if row else None


async def end_removal_intent(
    computer_id: str, taken_at: str, ended: Optional[Dict[str, Any]] = None
) -> bool:
    """Record how the removal this worker took at ``taken_at`` ended, or,
    with nothing ``ended``, let it go for a later pass; False when another
    worker has taken it since. A removed computer's row is kept, deleted, so
    its owner can still read what the removal left behind."""
    async with _computer_cursor() as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET config = CASE WHEN %(ended)s::jsonb IS NULL
                THEN config #- '{{{REMOVAL_INTENT},taken_at}}'
                ELSE jsonb_set(
                    config, '{{{REMOVAL_INTENT}}}',
                    %(ended)s::jsonb || jsonb_build_object(
                        'move_id', config->'{REMOVAL_INTENT}'->'move_id')
                )
            END
            WHERE computer_id = %(computer_id)s
              AND config->'{REMOVAL_INTENT}'->>'taken_at' = %(taken_at)s
            """,
            {
                "ended": Json(ended) if ended is not None else None,
                "computer_id": computer_id,
                "taken_at": taken_at,
            },
        )
        return cur.rowcount > 0


async def record_machine_facts(
    computer_id: str, shown: Dict[str, Any], *, conn=None
) -> bool:
    """Keep what a machine said of itself as it started, for its details.

    Display data only, written over the last reading: a system updates, and
    nothing else reads it, so it neither bumps ``updated_at`` nor fences on
    anything but the row still being there.
    """
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET config = COALESCE(config, '{{}}'::jsonb) || %s::jsonb
            WHERE computer_id = %s
              AND {FENCE_NOT_DELETED}
            """,
            (Json(shown), computer_id),
        )
        return cur.rowcount > 0


async def clear_computer_start_failure(computer_id: str, *, conn=None) -> bool:
    """Forget the last failed start, for a repair accepted to try again."""
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            "UPDATE computers SET start_failure = NULL"
            " WHERE computer_id = %s AND start_failure IS NOT NULL",
            (computer_id,),
        )
        return cur.rowcount > 0


async def _name_refusal(user_id: str, name: str) -> ComputerNameTaken:
    # None when the holder was removed or renamed since the index refused.
    return await name_taken(user_id, name) or ComputerNameTaken(name)


async def create_computer(
    user_id: str,
    *,
    kind: str = "daytona",
    name: str,
    is_primary: bool = False,
    status: str = "creating",
    resource_tier: str = "standard",
    root_dir: str = DEFAULT_ROOT_DIR,
    provider_config: Optional[Dict[str, Any]] = None,
    config: Optional[Dict[str, Any]] = None,
    computer_id: Optional[str] = None,
    provider_ref: Optional[str] = None,
    is_always_on: bool = False,
    platform_secret_version: int = 0,
    origin_workspace_id: Optional[str] = None,
    files_backup: bool = True,
    conn=None,
) -> Dict[str, Any]:
    """A lost primary-index race retries as non-primary because another primary now exists.

    provider_ref and origin_workspace_id are for adopting a sandbox that
    predates the computers table; a machine minted for a new project is born
    unprovisioned and gets its ref from try_bind_computer_provider_ref.

    Raises:
        ComputerNameTaken: another live computer of the user has ``name``.
            A caller that chose the name itself numbers past it and asks again.
    """

    async def _insert(want_primary: bool) -> Dict[str, Any]:
        try:
            return await _insert_row(want_primary)
        except UniqueViolation as e:
            if _unique_violation_constraint(e) == COMPUTER_NAME_INDEX:
                raise await _name_refusal(user_id, name) from e
            raise

    async def _insert_row(want_primary: bool) -> Dict[str, Any]:
        async with _computer_cursor(conn) as cur:
            await cur.execute(
                f"""
                INSERT INTO computers (
                    computer_id, user_id, kind, name, is_primary, status,
                    resource_tier, root_dir, provider_config, config,
                    provider_ref, is_always_on, platform_secret_version,
                    origin_workspace_id, files_backup
                )
                VALUES (
                    COALESCE(%s::uuid, gen_random_uuid()), %s, %s, %s,
                    %s AND NOT EXISTS (
                        SELECT 1 FROM computers
                        WHERE user_id = %s AND is_primary AND {FENCE_NOT_DELETED}
                    ),
                    %s, %s, %s, %s, %s,
                    %s, %s, %s, %s::uuid, %s
                )
                RETURNING {_COMPUTER_COLS}
                """,
                (
                    computer_id,
                    user_id,
                    kind,
                    name,
                    want_primary,
                    user_id,
                    status,
                    resource_tier,
                    root_dir,
                    Json(provider_config or {}),
                    Json(config or {}),
                    provider_ref,
                    is_always_on,
                    platform_secret_version,
                    origin_workspace_id,
                    files_backup,
                ),
            )
            return dict(await cur.fetchone())

    # Home lives on the primary and is restored from its backup, so a
    # computer whose files are not backed up is never made primary here.
    is_primary = is_primary and files_backup
    try:
        row = await _insert(is_primary)
    except UniqueViolation:
        if provider_ref is not None:
            # Two workspaces naming one sandbox adopt it concurrently; the
            # provider_ref index admits one row, so the loser joins it.
            existing = await get_computer_by_provider_ref(kind, provider_ref)
            if existing is not None and str(existing["user_id"]) == str(user_id):
                logger.info(
                    f"Sandbox {provider_ref} was adopted concurrently as computer "
                    f"{existing['computer_id']}; joining it"
                )
                return existing
        if not is_primary:
            raise
        logger.info(
            f"Lost the primary-computer race for user {user_id}; "
            "inserting as non-primary"
        )
        row = await _insert(False)

    logger.info(
        f"Created computer {row['computer_id']} (kind={kind}, "
        f"primary={row['is_primary']}) for user {user_id}"
    )
    if row.get("status") == "running":
        # Only an adopted sandbox is born running.
        await _note_usage(row, "running", conn=conn)
    return row


async def hold_stopped_computer_failure(
    computer_id: str,
    failure: Dict[str, Any],
    *,
    guard: sql.Composable | None = None,
    conn=None,
) -> bool:
    """Keep why a stopped computer may not be used, stamped on the database
    clock, for a writer that holds no start's claim and moves no status.

    Only on a stopped row: a starting one is its start's, which records its
    own failure in the write that hands the claim back, and a running one
    has none. ``guard`` is one more condition over the row (aliased ``c``),
    as for :func:`update_computer_status`, so a failure a start recorded
    after the writer's read is not written over. Leaves ``updated_at`` and
    ``stopped_at`` alone.
    """
    async with _computer_cursor(conn) as cur:
        guard_clause = ""
        if guard is not None:
            rendered = guard.as_string(cur).replace("%", "%%")
            guard_clause = f"\n              AND ({rendered})"
        await cur.execute(
            f"""
            UPDATE computers c
            SET start_failure = %s::jsonb || jsonb_build_object('at', NOW())
            WHERE c.computer_id = %s
              AND c.{FENCE_NOT_DELETED}
              AND c.status = 'stopped'{guard_clause}
            """,
            (Json(failure), computer_id),
        )
        return cur.rowcount > 0


# Both a failed claim and a switch refused before claiming restore the
# selection. Older backends only understand the plain Minimal marker.
SSH_RUNTIME_ROLLBACK = """CASE
    WHEN c.kind = 'ssh' AND jsonb_typeof(c.config->'ssh_runtime_before_upgrade') = 'object'
    THEN (c.provider_config - 'runtime_options') || (c.config->'ssh_runtime_before_upgrade')
    WHEN c.kind = 'ssh' AND c.config->>'ssh_runtime_before_upgrade' = 'minimal'
    THEN (c.provider_config - 'runtime_options') || '{"runtime_profile":"minimal"}'::jsonb
    ELSE c.provider_config END"""


def settle_ssh_runtime(status: str, config: str = "c.config") -> str:
    """The SET terms that end a switch of an ssh computer's runtime, for a
    write over the computer ``c`` that ends its start.

    Every such write carries them, so whichever start won the claim settles
    the switch: running keeps the new choice, stopped takes back the one
    before. A late worker cannot roll back a later choice. ``config`` is the
    value the write would otherwise store.
    """
    if status not in ("running", "stopped"):
        return ""
    settled = (
        f", config = CASE WHEN c.kind = 'ssh' THEN ({config}) - 'ssh_runtime_before_upgrade'"
        f" ELSE {config} END"
    )
    if status == "stopped":
        settled += f", provider_config = {SSH_RUNTIME_ROLLBACK}"
    return settled


async def update_computer_status(
    computer_id: str,
    status: str,
    *,
    expected: Optional[str | Sequence[str]] = None,
    expected_always_on: Optional[bool] = None,
    updated_before=None,
    expected_provider_ref: Optional[str] = None,
    require_provider_ref: bool = False,
    run_end_reason: Optional[str] = None,
    drop_config_key: str | None = None,
    unless_config_key: str | None = None,
    merge_config: dict[str, Any] | None = None,
    start_claim: Optional[StartClaim] = None,
    start_failure: dict[str, Any] | None = None,
    guard: sql.Composable | None = None,
    conn=None,
) -> Optional[Dict[str, Any]]:
    """Only try_bind_computer_provider_ref may change the durable machine binding.

    Skip deleted and unbound workspaces so a machine transition cannot revive a
    project or attach a machine-less workspace. A tombstone also surrenders the
    primary flag: every probe fences on the tombstone, so a deleted row holding
    it would wedge ensure_primary_computer against the partial unique index.
    run_end_reason is why the machine's usage run is ending, for a cause the
    status does not say (an idle stop). drop_config_key leaves the row's
    config without that key in the same write, so nothing written to it
    between a caller's read of the config and this write survives it, unless
    the row holds unless_config_key by then. merge_config lands with the
    status in the one write, so a transition that must carry why it was
    taken is never seen without it, and a write the guard refuses leaves
    nothing behind. A start writes on its own claim with start_claim in place
    of expected (``start_claim_fence``), and start_failure records why it
    failed in the same write, so a start the reaper took over can neither
    move the next start's row nor leave its failure on it; a stop that says
    why the machine could not be used lands its failure the same way. guard
    is one more condition over the row (aliased ``c``), rechecked inside the
    UPDATE, for a writer whose decision rests on more than the status it
    read; built with psycopg's ``sql`` module, so a value in it is quoted
    rather than spliced.
    """
    if status not in COMPUTER_STATUSES:
        raise ValueError(f"Not a computer status: {status!r}")
    if start_claim is not None and expected is not None:
        raise ValueError("A start's claim is its expectation; pass one or the other")
    if start_failure is not None and status == "running":
        raise ValueError("A running computer has no failed start to record")

    expected_clause = ""
    if expected is not None:
        expected_clause = "\n                  AND c.status = ANY(%(expected)s)"
    if start_claim is not None:
        expected_clause = f"\n                  AND {start_claim_fence('c')}"
    if updated_before is not None:
        expected_clause += "\n                  AND c.updated_at <= %(updated_before)s"
    if expected_always_on is not None:
        expected_clause += (
            "\n                  AND c.is_always_on = %(expected_always_on)s"
        )
    if require_provider_ref:
        expected_clause += (
            "\n                  AND c.provider_ref IS NOT DISTINCT FROM"
            " %(expected_ref)s"
        )
    stopped_clause = ", stopped_at = NOW()" if status == "stopped" else ""
    primary_clause = ", is_primary = FALSE" if status == "deleted" else ""
    config_value = "COALESCE(config, '{}'::jsonb)"
    if drop_config_key:
        config_value = (
            f"CASE WHEN {config_value} ? %(unless_key)s"
            f" THEN config ELSE {config_value} - %(drop_key)s::text END"
        )
    if merge_config:
        config_value = f"({config_value}) || %(merge)s::jsonb"
    config_clause = settle_ssh_runtime(status, config_value)
    if not config_clause and (drop_config_key or merge_config):
        config_clause = f", config = {config_value}"
    # Running is a start that succeeded, which ends any host outage and the
    # last start's failure; a revert to stopped after a refused start keeps
    # the clock going and the failure shown, or says why it stopped.
    running_clause = (
        ", host_unavailable_since = NULL, start_failure = NULL"
        if status == "running"
        else ""
    )
    # The claim names a start, and a row out of 'starting' is no start's.
    claim_clause = "" if status == "starting" else ", start_claim_id = NULL"
    # ``failures`` counts the failed starts since the last that succeeded,
    # which clears the failure and with it the count: what the tunnel
    # reconciler backs off by (``ssh_tunnels.tunnel_starts``).
    failure_clause = (
        ", start_failure = %(failure)s::jsonb || jsonb_build_object('at', NOW(),"
        f" 'failures', {START_FAILURES_SQL} + 1)"
        if start_failure is not None
        else ""
    )

    params: Dict[str, Any] = {
        "computer_id": computer_id,
        "status": status,
        "expected": [expected] if isinstance(expected, str) else list(expected or ()),
        "updated_before": updated_before,
        "expected_always_on": expected_always_on,
        "expected_ref": expected_provider_ref,
        "drop_key": drop_config_key,
        "unless_key": unless_config_key,
        "merge": Json(merge_config or {}),
        "start_claim": start_claim,
        "failure": Json(start_failure) if start_failure is not None else None,
    }
    async with _computer_cursor(conn) as cur:
        if guard is not None:
            # Into a statement that binds parameters, where a bare percent
            # sign would read as one.
            rendered = guard.as_string(cur).replace("%", "%%")
            expected_clause += f"\n                  AND ({rendered})"
        await cur.execute(
            shadowed_write(
                authority="computer",
                computer_set=(
                    f"status = %(status)s{stopped_clause}{primary_clause}"
                    f"{running_clause}{claim_clause}{failure_clause}{config_clause}"
                ),
                workspace_set=f"status = %(status)s{stopped_clause}",
                computer_guard=expected_clause,
                computer_returning=_COMPUTER_COLS,
                workspace_returning="w.workspace_id",
                select=f"SELECT {_COMPUTER_COLS}, {SHADOWED_IDS} FROM comp",
            ),
            params,
        )
        row = await cur.fetchone()

    if row is None:
        return None
    await _publish_shadowed(row, status)
    await _note_usage(row, status, conn=conn, reason=run_end_reason)
    return dict(row)


# On a 'starting' row whose claim is no start: its holder, replacing the sandbox
# of a stopped computer, hands it back stopped.
RETURNS_STOPPED_KEY = "returns_stopped"


def returns_stopped(computer: Mapping[str, Any]) -> bool:
    """Whether what holds the computer at 'starting' will leave it stopped, so
    that a start asked for meanwhile is still to be made."""
    return computer["status"] == "starting" and RETURNS_STOPPED_KEY in (
        computer.get("config") or {}
    )


async def try_claim_computer_for_start(
    computer_id: str,
    *,
    from_status: str = "stopped",
    is_start: bool = True,
    expected_provider_ref: Optional[str] = None,
    require_provider_ref: bool = False,
    guard: sql.Composable | None = None,
) -> Optional[Dict[str, Any]]:
    """Commit the claim before publishing so subscribers cannot read the pre-claim row.

    Only the UPDATE winner owns the transition; losers wait for running or error.
    require_provider_ref is separate because None is a valid expected identity for
    a never-provisioned computer. The row carries ``start_claim_id``, a fresh
    id the start's own writes fence on (``start_claim_fence``); no other read
    returns it, since only the start that took it may act on it. ``guard``
    is a predicate on the computer ``c`` the claim also requires, for a start
    that holds only while the row still calls for it. A claim that is no start
    marks the row (:func:`returns_stopped`), and every other clears the mark, so
    one its holder died with misleads nobody.
    """
    if from_status not in COMPUTER_STATUSES:
        raise ValueError(f"Not a computer status: {from_status!r}")

    ref_guard = ""
    if require_provider_ref:
        ref_guard = (
            "\n                  AND c.provider_ref IS NOT DISTINCT FROM"
            " %(expected_ref)s"
        )

    config = (
        f"config - '{RETURNS_STOPPED_KEY}'::text"
        if is_start
        else f"COALESCE(config, '{{}}'::jsonb) || jsonb_build_object('{RETURNS_STOPPED_KEY}', TRUE)"
    )
    params = {
        "computer_id": computer_id,
        "from_status": from_status,
        "expected_ref": expected_provider_ref,
    }
    async with _computer_cursor() as cur:
        if guard is not None:
            # As update_computer_status renders it: a bare percent sign would
            # read as a parameter.
            rendered = guard.as_string(cur).replace("%", "%%")
            ref_guard += f"\n                  AND ({rendered})"
        await cur.execute(
            shadowed_write(
                authority="computer",
                computer_set="status = 'starting', start_claim_id = gen_random_uuid(),"
                f" config = {config}",
                workspace_set="status = 'starting'",
                computer_fence="status = %(from_status)s",
                computer_guard=ref_guard,
                # Only the projects that were down move; a sibling left behind in
                # another state is not this claim's to reinterpret.
                workspace_fence="status = %(from_status)s",
                computer_returning=f"{_COMPUTER_COLS}, start_claim_id",
                workspace_returning="w.workspace_id",
                select=(
                    f"SELECT {_COMPUTER_COLS}, start_claim_id::text AS start_claim_id,"
                    f" {SHADOWED_IDS} FROM comp"
                ),
            ),
            params,
        )
        row = await cur.fetchone()

    if row is None:
        return None
    logger.debug(f"Claimed computer {computer_id} for start (was {from_status})")
    await _publish_shadowed(row, "starting")
    await _note_usage(row, "starting")
    return dict(row)


async def try_bind_computer_provider_ref(
    computer_id: str,
    *,
    provider_ref: str,
    expected_previous_provider_ref: Optional[str],
    platform_secret_version: int,
    expected_always_on: Optional[bool] = None,
    expected_host_unavailable_since: Optional[datetime] = None,
    built_tier: Optional[str] = None,
    start_claim: Optional[StartClaim] = None,
    expected_running: bool = False,
    keeps_start: bool = False,
    conn=None,
) -> Optional[Dict[str, Any]]:
    """The sole provider_ref writer uses CAS to prevent orphaned concurrent provisions.

    A losing caller must delete its own machine. Always replace platform_secret_version:
    0 means uncertified and possibly plaintext (021); inheriting the old generation
    would hide that machine from the fleet sweeper. A start passes its
    ``start_claim``, and loses to another start's claim the same way.
    """
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            bind_provider_ref_statement(
                authority="computer",
                returning=_COMPUTER_COLS,
                guard_always_on=expected_always_on is not None,
                guard_host_outage=expected_host_unavailable_since is not None,
                guard_start_claim=start_claim is not None,
                guard_running=expected_running,
                keeps_start=keeps_start,
            ),
            {
                "computer_id": computer_id,
                "provider_ref": provider_ref,
                "expected_previous": expected_previous_provider_ref,
                "platform_secret_version": platform_secret_version,
                "expected_always_on": expected_always_on,
                "expected_host_unavailable_since": expected_host_unavailable_since,
                "built_tier": built_tier,
                "start_claim": start_claim,
            },
        )
        row = await cur.fetchone()

    if row is None:
        return None
    if not keeps_start:
        await _publish_shadowed(row, "running")
        await _note_usage(row, "running")
    return dict(row)


async def stamp_computer_host_unavailable(
    computer_id: str, sandbox_id: str, stuck_in: Optional[str] = None
) -> Optional[tuple[datetime, timedelta]]:
    """Run the outage clock for the sandbox the row names, and read it.

    A refused start, or with *stuck_in* a sandbox left in that transition,
    keeps a clock started the same way and starts it afresh otherwise, so the
    answer is how long the host has failed the sandbox this way, whichever
    worker asked. None when the row names another sandbox, or none: a
    replacement has its own clock, and this failure says nothing about it.
    """
    async with _computer_cursor() as cur:
        await cur.execute(
            """
            UPDATE computers
            SET host_unavailable_since = CASE
                    WHEN host_unavailable_stuck_in IS NOT DISTINCT FROM %(stuck_in)s
                    THEN COALESCE(host_unavailable_since, NOW())
                    ELSE NOW()
                END,
                host_unavailable_stuck_in = %(stuck_in)s
            WHERE computer_id = %(computer_id)s
              AND provider_ref = %(sandbox_id)s
              AND status != 'deleted'
            RETURNING host_unavailable_since,
                      NOW() - host_unavailable_since AS unavailable_for
            """,
            {"computer_id": computer_id, "sandbox_id": sandbox_id, "stuck_in": stuck_in},
        )
        row = await cur.fetchone()
    if row is None:
        return None
    return row["host_unavailable_since"], row["unavailable_for"]


async def end_moved_host_outage(computer_id: str, sandbox_id: str, state: str) -> None:
    """End a stuck-transition clock once a read finds its sandbox in *state*.

    A sandbox found out of the transition it was stuck in moved on, so a later
    sighting is a new outage. A clock refused starts run is left alone: such a
    sandbox reads as stopped between tries. A no-op while no clock runs.
    """
    async with _computer_cursor() as cur:
        await cur.execute(
            """
            UPDATE computers
            SET host_unavailable_since = NULL
            WHERE computer_id = %(computer_id)s
              AND provider_ref = %(sandbox_id)s
              AND host_unavailable_since IS NOT NULL
              AND host_unavailable_stuck_in <> %(state)s
            """,
            {"computer_id": computer_id, "sandbox_id": sandbox_id, "state": state},
        )


async def clear_computer_host_unavailable(
    computer_id: str, sandbox_id: str
) -> Optional[str]:
    """End the outage clock: the sandbox the row names came up.

    The sandbox the row names now, *sandbox_id* when it is still this one. A
    rebuild the outage authorized binds only while the clock it started on is
    still running, so ending the clock here refuses that bind, and a bind that
    already landed shows here as another sandbox. The row is written even with
    no clock running, because only the row lock orders this against that bind.
    """
    params = {"computer_id": computer_id, "sandbox_id": sandbox_id}
    async with _computer_cursor() as cur:
        await cur.execute(
            """
            UPDATE computers
            SET host_unavailable_since = NULL
            WHERE computer_id = %(computer_id)s
              AND provider_ref = %(sandbox_id)s
            RETURNING provider_ref
            """,
            params,
        )
        if await cur.fetchone() is not None:
            return sandbox_id
        await cur.execute(
            "SELECT provider_ref FROM computers WHERE computer_id = %(computer_id)s",
            params,
        )
        row = await cur.fetchone()
    return row["provider_ref"] if row else None


async def set_computer_resource_tier(
    computer_id: str,
    tier: str,
    *,
    expected_status: str | None = None,
    expected_provider_ref: str | None = None,
    spec_claim_id: str | None = None,
    conn=None,
) -> Optional[Dict[str, Any]]:
    """``spec_claim_id`` makes this the spec change's own write: it lands only
    for that claim and records on it the sandbox the tier was set over, so a
    settle finding another one bound knows it was built at this tier."""
    if expected_status is not None:
        stamp = (
            ",\n                    spec_change = c.spec_change"
            " || jsonb_build_object('from_ref', c.provider_ref)"
            if spec_claim_id is not None
            else ""
        )
        claim_guard = (
            "\n                  AND c.spec_change->>'claim_id' = %(claim_id)s"
            if spec_claim_id is not None
            else ""
        )
        async with _computer_cursor(conn) as cur:
            await cur.execute(
                shadowed_write(
                    authority="computer",
                    computer_set=f"resource_tier = %(value)s{stamp}",
                    workspace_set="resource_tier = %(value)s",
                    computer_guard=(
                        "\n                  AND c.status = %(expected_status)s"
                        "\n                  AND c.provider_ref IS NOT DISTINCT FROM"
                        f" %(expected_ref)s{claim_guard}"
                    ),
                    computer_returning=_COMPUTER_COLS,
                    workspace_returning="w.workspace_id",
                    select=(
                        f"SELECT {_COMPUTER_COLS},"
                        " (SELECT count(*) FROM shadow) AS shadowed_workspaces"
                        " FROM comp"
                    ),
                ),
                {
                    "computer_id": computer_id,
                    "value": tier,
                    "expected_status": expected_status,
                    "expected_ref": expected_provider_ref,
                    "claim_id": spec_claim_id,
                },
            )
            row = await cur.fetchone()
        return dict(row) if row else None
    return await _set_computer_scalar(computer_id, "resource_tier", tier, conn=conn)


async def set_computer_always_on(
    computer_id: str,
    enabled: bool,
    *,
    conn=None,
) -> Optional[Dict[str, Any]]:
    return await _set_computer_scalar(computer_id, "is_always_on", enabled, conn=conn)


async def set_computer_files_backup(
    computer_id: str, enabled: bool, *, conn=None
) -> Optional[Dict[str, Any]]:
    """None when the computer is gone, or is the primary and ``enabled`` is
    off: Home lives there and is restored from its backup. Guarded in the
    write, so a flip of the primary (``workspace_move._flip_primary``) and
    this land in either order and never leave a primary unbacked.

    No workspace shadow, unlike the scalars below: no platform count reads it.
    """
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers SET files_backup = %(enabled)s, updated_at = NOW()
            WHERE computer_id = %(computer_id)s AND {FENCE_NOT_DELETED}
              AND (%(enabled)s OR NOT is_primary)
            RETURNING {_COMPUTER_COLS}
            """,
            {"enabled": enabled, "computer_id": normalize_uuid(computer_id)},
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def _set_computer_scalar(
    computer_id: str,
    column: str,
    value: Any,
    *,
    conn=None,
) -> Optional[Dict[str, Any]]:
    """Whitelist interpolated column names with _SETTABLE_SCALAR_COLUMNS.

    Workspace shadows remain required for platform entitlement counts.
    """
    if column not in _SETTABLE_SCALAR_COLUMNS:
        raise ValueError(f"Column not settable via _set_computer_scalar: {column!r}")

    async with _computer_cursor(conn) as cur:
        await cur.execute(
            shadowed_write(
                authority="computer",
                computer_set=f"{column} = %(value)s",
                workspace_set=f"{column} = %(value)s",
                computer_returning=_COMPUTER_COLS,
                workspace_returning="w.workspace_id",
                select=(
                    f"SELECT {_COMPUTER_COLS},"
                    " (SELECT count(*) FROM shadow) AS shadowed_workspaces"
                    " FROM comp"
                ),
            ),
            {"computer_id": computer_id, "value": value},
        )
        row = await cur.fetchone()

    if row is None:
        return None
    logger.info(f"Set computer {computer_id} {column} to: {value}")
    return dict(row)


async def stamp_computer_platform_secret_version(
    version: int,
    *,
    computer_id: Optional[str] = None,
    workspace_id: Optional[str] = None,
    expected_provider_ref: Optional[str],
    conn=None,
) -> int:
    """The named entry row owns the CAS; the other table is its shadow.

    A zero count is fatal to the sweeper but may be ignored by best-effort resync.
    """
    if (computer_id is None) == (workspace_id is None):
        raise ValueError("Pass exactly one of computer_id or workspace_id")

    guards = {
        "computer_guard": (
            "\n                  AND c.provider_ref IS NOT DISTINCT FROM"
            " %(expected_ref)s"
        ),
        "workspace_guard": (
            "\n                  AND w.sandbox_id IS NOT DISTINCT FROM %(expected_ref)s"
        ),
        "computer_set": "platform_secret_version = %(version)s",
        "workspace_set": "platform_secret_version = %(version)s",
        "workspace_fence": FENCE_NOT_DELETED,
    }
    if computer_id is not None:
        sql = shadowed_write(
            authority="computer",
            computer_returning="c.computer_id",
            workspace_returning="w.workspace_id",
            select="SELECT count(*) AS stamped FROM comp",
            **guards,
        )
    else:
        sql = shadowed_write(
            authority="workspace",
            computer_returning="c.computer_id",
            workspace_returning="w.workspace_id",
            # Count comp, not shadow: the machine owns the generation, so a
            # refused machine CAS is a failed stamp however the shadow landed.
            select="SELECT count(*) AS stamped FROM comp",
            **guards,
        )

    async with _computer_cursor(conn) as cur:
        await cur.execute(
            sql,
            {
                "version": version,
                "computer_id": computer_id,
                "workspace_id": workspace_id,
                "expected_ref": expected_provider_ref,
            },
        )
        row = await cur.fetchone()
    return int((row or {}).get("stamped") or 0)


async def update_computer_activity(
    computer_id: str,
    *,
    use: ComputerUse = "person",
    conn=None,
) -> bool:
    """SQL cooldowns hold across workers; only update_workspace_activity knows which project to stamp.
    ``use``: who it leaves behind it (``services/idle_policy.py``)."""
    stamp, due = activity_stamp()
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET {stamp}, updated_at = NOW()
            WHERE computer_id = %(computer_id)s
              AND {FENCE_NOT_DELETED}
              AND {due}
            """,
            {"computer_id": computer_id, "use": use},
        )
        return cur.rowcount > 0


async def stamp_running_computer(
    computer_id: str,
    *,
    use: ComputerUse = "person",
    cooldown: bool = False,
    conn=None,
) -> bool:
    """Stamp a machine's activity, answering whether it still reads running.

    The stamp and the guard are one write, so of a reconnect and a stop claimed
    on another worker exactly one wins: a stop first refuses the stamp, and a
    stamp first moves updated_at under a stop judged on an earlier read.
    ``cooldown``: skip the write, still answering True, while the machine's
    stamps are fresh, for a caller too frequent to write each time. A write that
    was due and missed waited on another worker's, which only a second read can
    see: a stop, or a use that left the stamps fresh."""
    stamp, due = activity_stamp()
    write_if = due if cooldown else "TRUE"
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            WITH stamped AS (
                UPDATE computers
                SET {stamp}, updated_at = NOW()
                WHERE computer_id = %(computer_id)s
                  AND {FENCE_NOT_DELETED}
                  AND status = 'running'
                  AND {write_if}
                RETURNING 1
            )
            SELECT EXISTS (SELECT 1 FROM stamped) OR EXISTS (
                SELECT 1 FROM computers
                WHERE computer_id = %(computer_id)s
                  AND {FENCE_NOT_DELETED}
                  AND status = 'running'
                  AND NOT ({write_if})
            ) AS running
            """,
            {"computer_id": computer_id, "use": use},
        )
        row = await cur.fetchone()
        if (row and row["running"]) or not cooldown:
            return bool(row and row["running"])
        await cur.execute(
            f"SELECT 1 FROM computers WHERE computer_id = %s"
            f" AND {FENCE_NOT_DELETED} AND status = 'running'",
            (computer_id,),
        )
        return await cur.fetchone() is not None


async def fence_running_computer(
    computer_id: str,
    *,
    conn=None,
) -> bool:
    """``stamp_running_computer``'s fence without its activity stamp, for an
    attach that must not keep the machine up: ``updated_at`` moves under a
    stop judged on an earlier read, and a stop first refuses it. A row with
    no ``last_activity_at``, whose idle clock falls back to ``updated_at``,
    keeps the old value there first."""
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET last_activity_at = COALESCE(last_activity_at, updated_at),
                updated_at = NOW()
            WHERE computer_id = %s
              AND {FENCE_NOT_DELETED}
              AND status = 'running'
            """,
            (computer_id,),
        )
        return cur.rowcount > 0


async def update_ssh_runtime(
    computer_id: str, *, user_id: str, expected: dict, choice: dict, decision_locked: bool = False
) -> Optional[Dict[str, Any]]:
    """Serialize with starts and reconnects. Keep any unrelated repair warning."""
    # A pre-options worker rejects even an empty runtime_options array.
    settings = {**expected, **choice}
    if settings.get("runtime_profile") == "full" or not settings.get("runtime_options"):
        settings.pop("runtime_options", None)
    upgrading = (
        decision_locked
        and expected.get("runtime_profile") == "minimal"
        and (choice.get("runtime_profile") == "full" or
             bool(set(choice.get("runtime_options", ())) - set(expected.get("runtime_options", ()))))
    )
    async with get_db_connection() as conn, conn.transaction():
        async with _computer_cursor(conn) as cur:
            if not decision_locked:
                await cur.execute(
                    "SELECT pg_try_advisory_xact_lock(%s) AS locked",
                    (computer_advisory_key(computer_id),),
                )
                if not (await cur.fetchone())["locked"]:
                    return None
            await cur.execute(
                f"""
                UPDATE computers
                SET provider_config = %s::jsonb,
                    config = CASE WHEN %s THEN jsonb_set(
                        CASE WHEN config #>> '{{runtime_upgrade,phase}}' = 'switching'
                             THEN jsonb_set(config, '{{runtime_upgrade,phase}}', '"restarting"')
                             ELSE COALESCE(config, '{{}}'::jsonb) END, '{{ssh_runtime_before_upgrade}}',
                        CASE WHEN provider_config ? 'runtime_options'
                             THEN jsonb_build_object('runtime_profile', provider_config->'runtime_profile',
                                                     'runtime_options', provider_config->'runtime_options')
                             ELSE provider_config->'runtime_profile' END)
                        WHEN config #>> '{{runtime_upgrade,phase}}' = 'failed'
                        THEN config - 'ssh_runtime_before_upgrade' - 'runtime_upgrade'
                        ELSE config - 'ssh_runtime_before_upgrade' END,
                    updated_at = NOW()
                WHERE computer_id = %s AND user_id = %s AND kind = 'ssh'
                  AND status = 'stopped' AND provider_config = %s::jsonb
                  AND (%s OR coalesce(config #>> '{{runtime_upgrade,phase}}','failed') = 'failed')
                  AND {FENCE_NOT_DELETED}
                RETURNING {_COMPUTER_COLS}
                """,
                (Json(settings), upgrading, computer_id, user_id, Json(expected), decision_locked),
            )
            return await cur.fetchone()


async def rename_computer(
    computer_id: str,
    name: str,
    *,
    user_id: str,
    conn=None,
) -> Optional[Dict[str, Any]]:
    """The name has no workspace shadow; nothing but the computer reads it.

    None unless ``user_id`` owns the computer. The computer's own name, in any
    case, is never taken from it: the index compares a row only with others.

    Raises:
        ComputerNameTaken: another live computer of the same user has ``name``.
    """
    try:
        async with _computer_cursor(conn) as cur:
            await cur.execute(
                f"""
                UPDATE computers
                SET name = %s, updated_at = NOW()
                WHERE computer_id = %s AND user_id = %s
                  AND {FENCE_NOT_DELETED}
                RETURNING {_COMPUTER_COLS}
                """,
                (name, computer_id, user_id),
            )
            row = await cur.fetchone()
    except UniqueViolation as e:
        if _unique_violation_constraint(e) != COMPUTER_NAME_INDEX:
            raise
        raise await _name_refusal(user_id, name) from e
    return dict(row) if row else None


async def record_computer_disk(
    computer_id: str,
    *,
    sandbox_id: str,
    observed_at: datetime,
    total_bytes: int,
    used_bytes: int,
    free_bytes: int,
    conn=None,
) -> Optional[Dict[str, Any]]:
    """Record a reading of ``sandbox_id`` taken at ``observed_at``; None when it lost.

    Readings race across workers and a breakdown's ``du`` can run long after
    its ``df``, so the newest observation wins, not the last write, and a
    reading of a sandbox the machine no longer has is dropped. Only a running
    or stopping machine takes one: a replacement keeps the ref on the old
    sandbox while it starts, and a reading landing then would undo the clear.
    Leaves updated_at alone: a reading is an observation, not an edit of the row.
    """
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET disk_total_bytes = %(total)s,
                disk_used_bytes = %(used)s,
                disk_free_bytes = %(free)s,
                disk_measured_at = %(observed_at)s,
                disk_sandbox_ref = %(sandbox_id)s
            WHERE computer_id = %(computer_id)s
              AND provider_ref = %(sandbox_id)s
              AND status IN ('running', 'stopping')
              AND (disk_measured_at IS NULL OR disk_measured_at < %(observed_at)s)
              AND {FENCE_NOT_DELETED}
            RETURNING {_COMPUTER_COLS}
            """,
            {
                "total": total_bytes,
                "used": used_bytes,
                "free": free_bytes,
                "observed_at": observed_at,
                "computer_id": computer_id,
                "sandbox_id": sandbox_id,
            },
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def clear_computer_disk(
    computer_id: str,
    *,
    sandbox_id: str,
    conn=None,
) -> bool:
    """Drop the reading taken on ``sandbox_id``, once that sandbox is destroyed.

    For a replacement that leaves ``provider_ref`` naming the destroyed
    sandbox until the next start: the ref fence alone would keep serving that
    sandbox's total and fullness as the machine's. Fenced on the reading's own
    sandbox, so a reading of any other one is never touched.
    """
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            """
            UPDATE computers
            SET disk_total_bytes = NULL,
                disk_used_bytes = NULL,
                disk_free_bytes = NULL,
                disk_measured_at = NULL,
                disk_sandbox_ref = NULL
            WHERE computer_id = %s
              AND disk_sandbox_ref = %s
            """,
            (computer_id, sandbox_id),
        )
        return cur.rowcount > 0


async def owns_start_claim(computer_id: str, start_claim: StartClaim) -> bool:
    """Check a failed release without renewing the abandoned claim."""
    async with _computer_cursor() as cur:
        await cur.execute(
            f"SELECT 1 FROM computers WHERE computer_id = %(computer_id)s AND {start_claim_fence()}",
            {"computer_id": computer_id, "start_claim": start_claim},
        )
        return await cur.fetchone() is not None


async def touch_computer_starting(
    computer_id: str,
    *,
    start_claim: StartClaim,
    conn=None,
) -> bool:
    """Renew the durable start claim while a slow provider restore is alive.

    Only the start's own claim: renewing another start's would keep it from
    the reaper on behalf of a start that is no longer there.
    """
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET updated_at = NOW()
            WHERE computer_id = %(computer_id)s
              AND {start_claim_fence()}
            """,
            {"computer_id": computer_id, "start_claim": start_claim},
        )
        return cur.rowcount > 0


async def set_claimed_computer_resource_tier(
    computer_id: str,
    tier: str,
    *,
    start_claim: StartClaim,
) -> bool:
    """Write the tier only while the start's claim is the row's, renewing it.

    One transaction: the renewal's row lock holds the claim until the tier
    lands, so a claim lost meanwhile writes neither."""
    async with get_db_connection() as conn:
        async with conn.transaction():
            if not await touch_computer_starting(
                computer_id, start_claim=start_claim, conn=conn
            ):
                return False
            await set_computer_resource_tier(computer_id, tier, conn=conn)
    return True


async def stamp_computer_layout_version(
    computer_id: str,
    version: int,
    *,
    conn=None,
) -> bool:
    """The sandbox manifest is authoritative; 0 means no sync has reported, not layout v0.

    Persist only observed versions so consolidation and reap can inspect stopped machines.
    """
    computer_id = normalize_uuid(computer_id)
    if computer_id is None:
        return False

    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET layout_version = %(version)s, updated_at = NOW()
            WHERE computer_id = %(computer_id)s
              AND {FENCE_NOT_DELETED}
              AND layout_version IS DISTINCT FROM %(version)s
            RETURNING computer_id
            """,
            {"computer_id": computer_id, "version": version},
        )
        row = await cur.fetchone()

    if row is not None:
        logger.info(f"Computer {computer_id} layout version stamped: {version}")
    return row is not None


async def stamp_computer_toolset_version(
    computer_id: str,
    sandbox_id: str,
    version: str,
    *,
    conn=None,
) -> bool:
    """Record that *sandbox_id* answered a converge at *version*; False when
    the row does not name that sandbox, so nothing was recorded.

    Fenced on the sandbox the converge ran against, so an answer from one the
    row has since moved off, or not yet been bound to, never marks the row
    current. Leaves ``updated_at`` alone: it is an observation of the machine,
    and a starting row's ``updated_at`` is its start claim's heartbeat.
    """
    computer_id = normalize_uuid(computer_id)
    if computer_id is None:
        return False

    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET toolset_version = %(version)s
            WHERE computer_id = %(computer_id)s
              AND provider_ref = %(sandbox_id)s
              AND {FENCE_NOT_DELETED}
            RETURNING computer_id
            """,
            {"computer_id": computer_id, "sandbox_id": sandbox_id, "version": version},
        )
        row = await cur.fetchone()

    if row is not None:
        logger.info(f"Computer {computer_id} toolset stamped: {version} on {sandbox_id}")
    return row is not None


async def list_kinds_behind_toolset(target: str, *, conn=None) -> List[str]:
    """The kinds of the running computers whose sandbox is not stamped at
    *target*, so a caller can keep to the kinds that serve the toolset without
    loading every provider's module to ask."""
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            """
            SELECT DISTINCT kind
            FROM computers
            WHERE status = 'running'
              AND provider_ref IS NOT NULL
              AND toolset_version IS DISTINCT FROM %(target)s
            """,
            {"target": target},
        )
        return [row["kind"] for row in await cur.fetchall()]


async def list_computers_behind_toolset(
    target: str,
    kinds: Sequence[str],
    *,
    limit: int,
    after: Optional[str] = None,
    conn=None,
) -> List[Dict[str, Any]]:
    """Running computers of *kinds* whose sandbox is not stamped at *target*,
    in id order past *after*, so machines that fail on every pass cannot fill
    each batch and keep the ones sorted after them waiting."""
    if not kinds:
        return []
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT {_COMPUTER_COLS}, {readiness_col()}
            FROM computers
            WHERE status = 'running'
              AND provider_ref IS NOT NULL
              AND kind = ANY(%(kinds)s::text[])
              AND toolset_version IS DISTINCT FROM %(target)s
              AND (%(after)s::uuid IS NULL OR computer_id > %(after)s::uuid)
            ORDER BY computer_id
            LIMIT %(limit)s
            """,
            {"target": target, "kinds": list(kinds), "after": after, "limit": limit},
        )
        return [dict(row) for row in await cur.fetchall()]


async def stamp_computer_mcp_config_version(
    computer_id: str,
    *,
    conn=None,
) -> Optional[int]:
    """An observation of the machine's wrapper union, stamped once an asset sync rebuilds it.

    Never a gate: the stamp rides the asset sync, so it lags every config write,
    and a compare-and-swap refusing on it withholds the sync that would advance
    it. A shared machine records 0 because per-workspace writers reach no single
    generation; a sole workspace lends its own until the resolve becomes
    machine-scoped. The supervisor and asset sync compare the machine-wide
    _internal/tools/.union.json generation at every workspace count.
    """
    computer_id = normalize_uuid(computer_id)
    if computer_id is None:
        return None

    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            WITH live AS (
                SELECT count(*) AS n, min(w.mcp_config_version) AS version
                FROM workspaces w
                WHERE w.computer_id = %(computer_id)s AND w.status <> 'deleted'
            )
            UPDATE computers c
            SET mcp_config_version = CASE
                    WHEN live.n = 1 THEN COALESCE(live.version, 0)
                    ELSE 0
                END,
                updated_at = NOW()
            FROM live
            WHERE c.computer_id = %(computer_id)s
              AND c.{FENCE_NOT_DELETED}
              AND c.mcp_config_version IS DISTINCT FROM CASE
                    WHEN live.n = 1 THEN COALESCE(live.version, 0)
                    ELSE 0
                END
            RETURNING c.mcp_config_version
            """,
            {"computer_id": computer_id},
        )
        row = await cur.fetchone()

    if row is None:
        # Avoid a round trip to distinguish unchanged from gone on the asset-sync path.
        return None
    stamped = int(row["mcp_config_version"] or 0)
    logger.info(f"Computer {computer_id} MCP config version stamped: {stamped}")
    return stamped


async def _note_usage(
    row: Dict[str, Any], status: str, *, conn=None, reason: Optional[str] = None
) -> None:
    """Open or close the machine's usage run for a status it was written to.

    After the publish: nothing a waiter does on waking reads the ledger, and
    a caller cancelled during the hook has still told the other workers.
    Never raises (``note_computer_status``).
    """
    from src.server.services.computer_usage.transitions import note_computer_status

    await note_computer_status(row, status, conn=conn, reason=reason)


async def _publish_shadowed(row: Dict[str, Any], status: str) -> None:
    """Keep workspace-channel fan-out for old deployment readers and rollback.

    The computer channel reaches all machine subscribers and the owner's feed;
    missed wakes fall back to polling.
    """
    from src.server.ports.workspace_status_pubsub import (
        publish_computer_status_change,
        publish_status_change,
    )

    computer_id = row.get("computer_id")
    if computer_id:
        await publish_computer_status_change(
            str(computer_id),
            status,
            owner=str(row.get("user_id") or "") or None,
            stopped_at=row.get("stopped_at"),
        )
    for workspace_id in row.get("shadowed_workspace_ids") or ():
        await publish_status_change(str(workspace_id), status)
