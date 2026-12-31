"""The record of a whole computer moving to another one.

One ``computer_moves`` row per move. ``backing_up`` is the first backup, whose
report the owner reads in ``ready``; ``moving`` copies again and puts the
computer, or its workspaces, where they go; ``starting`` is a computer already
switched to its new provider, coming up there. It ends done, failed or
cancelled.

Every write after the claim names the runner, as a workspace move's do
(``workspace_move``), so a runner whose move was cancelled or taken over
changes nothing more. Nor does one that went quiet past the stale window,
which cannot renew itself: work has been let on since, and what it read of the
files may no longer be the last of them.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from typing import Any, Dict, List, Optional

from psycopg import Rollback
from psycopg.errors import UniqueViolation
from psycopg.rows import dict_row
from psycopg.types.json import Json

from src.server.database import abandoned_sandboxes
from src.server.database.computer import REMOVAL_INTENT, removal_waiting
from src.server.database.computer_kind_move import (
    MOVED_FROM_KEY,
    OLD_SANDBOX_DROPPED,
    moved_from_dropped,
    sandboxes_left_behind,
)
from src.server.database.pool import get_db_connection
from src.server.database.sql_fences import (
    COMPUTER_MOVE_ACTIVE_PHASES,
    COMPUTER_MOVE_FENCING_PHASES,
    FENCE_NOT_DELETED,
    MOVE_ACTIVE_PHASES,
    MOVE_EARLY_PHASES,
    StartClaim,
    computer_move_fences,
    move_stale,
    shadowed_write,
    start_claim_fence,
    takes_a_workspace_sql,
)
from src.server.database.workspace_folders import (
    computer_command_running,
    computer_run_in_progress,
)
from src.server.database.workspace_move import MoveRefused
from src.server.utils.pg_sanitize import normalize_uuid

#: How long the sandbox a move leaves is kept, to go back to.
KEPT_DAYS = 7

_RUNNING = ("backing_up", "moving", "starting")
_CANCELLABLE = ("backing_up", "ready", "moving")
_ENDED = ("done", "failed", "cancelled")
_JSON = frozenset({"report", "error", "skipped"})
_FIELDS = _JSON | {"done_count", "total_count", "target_computer_id"}

_WITHOUT_LISTS = """move_id, user_id, source_computer_id, target_computer_id, target,
    from_backup, phase, error, done_count, total_count, created_at, finished_at"""
_STALE = f"(phase = ANY(%(running)s) AND {move_stale()}) AS stale"
_THIS_RUNNERS = f"move_id = %(move_id)s AND runner_id = %(runner_id)s AND NOT {move_stale()}"


async def claim_computer_move(
    *,
    user_id: str,
    source_computer_id: str,
    target_computer_id: Optional[str] = None,
    target: Optional[Dict[str, Any]] = None,
    from_backup: bool = False,
) -> Dict[str, Any]:
    """Record a move at its first backup, or raise ``MoveRefused`` with why not.

    A report its owner had not acted on gives way to the new move. The rows of
    the workspaces on the source are held FOR UPDATE, which a turn's admission
    holds FOR SHARE until its run commits, so a turn either started first and
    this sees it, or meets the row this inserts.
    """
    source = normalize_uuid(source_computer_id)
    destination = normalize_uuid(target_computer_id) if target_computer_id else None
    if source is None or (target_computer_id and destination is None):
        raise MoveRefused("not_found")
    if source == destination:
        raise MoveRefused("same_computer")
    params = {
        "move_id": str(uuid.uuid4()),
        "runner_id": str(uuid.uuid4()),
        "user_id": user_id,
        "source": source,
        "destination": destination,
        "target": Json(target) if target else None,
        "from_backup": from_backup,
        "running": list(_RUNNING),
    }
    try:
        async with get_db_connection() as conn, conn.transaction(), conn.cursor(
            row_factory=dict_row
        ) as cur:
            await cur.execute(
                f"""
                UPDATE computer_moves
                SET phase = CASE WHEN phase = 'ready' THEN 'cancelled' ELSE 'failed' END,
                    error = CASE WHEN phase = 'ready' THEN NULL ELSE %(interrupted)s END,
                    finished_at = NOW(), updated_at = NOW()
                WHERE user_id = %(user_id)s
                  AND (phase = 'ready' OR (phase = 'backing_up' AND {move_stale()}))
                """,
                {**params, "interrupted": Json({"code": "interrupted"})},
            )
            await _check_can_move(
                cur, user_id, source, destination, from_backup=from_backup
            )
            await cur.execute(
                f"""
                INSERT INTO computer_moves (
                    move_id, user_id, source_computer_id, target_computer_id,
                    target, from_backup, phase, runner_id
                ) VALUES (
                    %(move_id)s, %(user_id)s, %(source)s, %(destination)s,
                    %(target)s, %(from_backup)s, 'backing_up', %(runner_id)s
                )
                RETURNING *, {_STALE}
                """,
                params,
            )
            return dict(await cur.fetchone())
    except UniqueViolation:
        raise MoveRefused("move_in_progress") from None


async def begin_computer_move(
    move_id: str,
    user_id: str,
    *,
    skipped: Sequence[Dict[str, Any]],
    target_computer_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Start the move whose report its owner read, holding its workspaces again.

    ``skipped`` are the files of that report they agreed to leave behind.
    ``target_computer_id`` is the computer created for it since.
    """
    async with get_db_connection() as conn, conn.transaction(), conn.cursor(
        row_factory=dict_row
    ) as cur:
        await cur.execute(
            "SELECT * FROM computer_moves WHERE move_id = %s AND user_id = %s FOR UPDATE",
            (move_id, user_id),
        )
        move = await cur.fetchone()
        if move is None or move["phase"] != "ready":
            raise MoveRefused("not_ready")
        destination = target_computer_id or move["target_computer_id"]
        await _check_can_move(
            cur,
            user_id,
            str(move["source_computer_id"]),
            str(destination) if destination else None,
            from_backup=move["from_backup"],
        )
        await cur.execute(
            f"""
            UPDATE computer_moves
            SET phase = 'moving', runner_id = gen_random_uuid(), skipped = %(skipped)s,
                target_computer_id = %(destination)s, error = NULL,
                done_count = 0, heartbeat_at = NOW(), updated_at = NOW()
            WHERE move_id = %(move_id)s
            RETURNING *, {_STALE}
            """,
            {
                "move_id": move_id,
                "skipped": Json(list(skipped)),
                "destination": destination,
                "running": list(_RUNNING),
            },
        )
        return dict(await cur.fetchone())


async def _check_can_move(
    cur, user_id: str, source: str, destination: Optional[str], *, from_backup: bool
) -> None:
    await cur.execute(
        f"""
        SELECT computer_id::text AS computer_id, config->'{REMOVAL_INTENT}' AS removal,
               provider_ref, ({takes_a_workspace_sql()}) AS takes_a_workspace
        FROM computers
        WHERE user_id = %(user)s AND {FENCE_NOT_DELETED}
          AND computer_id = ANY(%(ids)s::uuid[])
        ORDER BY computer_id
        FOR UPDATE
        """,
        {"user": user_id, "ids": [i for i in (source, destination) if i]},
    )
    rows = {r["computer_id"]: r for r in await cur.fetchall()}
    if source not in rows:
        raise MoveRefused("not_found")
    if removal_waiting(rows[source]["removal"] or {}):
        raise MoveRefused("move_in_progress")
    if rows[source]["provider_ref"] is None:
        # Never started, so there is no disk to move.
        raise MoveRefused("never_started")
    if destination and not (
        destination in rows and rows[destination]["takes_a_workspace"]
    ):
        raise MoveRefused("target_unavailable")
    await cur.execute(
        "SELECT 1 FROM workspaces WHERE computer_id = %s"
        " ORDER BY created_at, workspace_id FOR UPDATE",
        (source,),
    )
    await cur.execute(
        f"""
        SELECT 1 FROM workspace_moves
        WHERE user_id = %(user)s AND phase = ANY(%(active)s)
          AND NOT (phase = ANY(%(early)s) AND {move_stale()})
        LIMIT 1
        """,
        {
            "user": user_id,
            "active": list(MOVE_ACTIVE_PHASES),
            "early": list(MOVE_EARLY_PHASES),
        },
    )
    if await cur.fetchone() is not None:
        raise MoveRefused("move_in_progress")
    if await computer_run_in_progress(cur, source):
        raise MoveRefused("turn_active")
    if not from_backup and await computer_command_running(cur, source):
        raise MoveRefused("command_running")


async def heartbeat_computer_move(move_id: str, runner_id: str) -> bool:
    """Whether the move still runs and is this runner's; renews it if so."""
    async with get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            f"""
            UPDATE computer_moves SET heartbeat_at = NOW()
            WHERE {_THIS_RUNNERS} AND phase = ANY(%(running)s)
            """,
            {"move_id": move_id, "runner_id": runner_id, "running": list(_RUNNING)},
        )
        return cur.rowcount > 0


async def update_computer_move(
    move_id: str,
    runner_id: str,
    phase: str,
    *,
    from_phases: Optional[Sequence[str]] = None,
    **fields: Any,
) -> Optional[Dict[str, Any]]:
    """Set the phase and ``fields``; None once the move is not this runner's,
    or is past ``from_phases``."""
    unknown = set(fields) - _FIELDS
    if unknown or phase not in (*COMPUTER_MOVE_ACTIVE_PHASES, *_ENDED):
        raise ValueError(f"Cannot set a computer move to {phase!r} with {sorted(unknown)}")
    sets = "".join(f", {name} = %({name})s" for name in fields)
    if phase in _ENDED:
        sets += ", finished_at = NOW()"
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            UPDATE computer_moves
            SET phase = %(phase)s, heartbeat_at = NOW(), updated_at = NOW(){sets}
            WHERE {_THIS_RUNNERS} AND phase = ANY(%(from_phases)s)
            RETURNING *, {_STALE}
            """,
            {
                "from_phases": list(from_phases or _RUNNING),
                **{k: Json(v) if k in _JSON and v is not None else v for k, v in fields.items()},
                "phase": phase,
                "move_id": move_id,
                "runner_id": runner_id,
                "running": list(_RUNNING),
            },
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def computer_move_ended(move_id: str) -> bool:
    async with get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            "SELECT 1 FROM computer_moves WHERE move_id = %s AND phase = ANY(%s)",
            (move_id, list(_ENDED)),
        )
        return await cur.fetchone() is not None


async def cancel_computer_move(
    source_computer_id: str, user_id: str, move_id: str
) -> Optional[Dict[str, Any]]:
    """Cancel a move that has not switched its computer; None when it is not
    there to cancel, as once another took its place. Its runner learns at its
    next step or heartbeat. A workspace that has moved by then stays where it
    went."""
    source, move = normalize_uuid(source_computer_id), normalize_uuid(move_id)
    if source is None or move is None:
        return None
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            UPDATE computer_moves
            SET phase = 'cancelled', finished_at = NOW(), updated_at = NOW()
            WHERE move_id = %(move)s AND source_computer_id = %(source)s
              AND user_id = %(user)s AND phase = ANY(%(cancellable)s)
            RETURNING *, {_STALE}
            """,
            {
                "move": move,
                "source": source,
                "user": user_id,
                "cancellable": list(_CANCELLABLE),
                "running": list(_RUNNING),
            },
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def latest_computer_moves(
    computer_ids: Sequence[str], *, report: bool = False
) -> Dict[str, Dict[str, Any]]:
    """Each computer's latest move off it, by its id. ``report`` reads what its
    owner is shown and agreed to with it, which can name thousands of files."""
    if not computer_ids:
        return {}
    columns = "*" if report else _WITHOUT_LISTS
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            SELECT DISTINCT ON (source_computer_id) {columns}, {_STALE}
            FROM computer_moves
            WHERE source_computer_id = ANY(%(ids)s::uuid[])
            ORDER BY source_computer_id, created_at DESC
            """,
            {"ids": [str(i) for i in computer_ids], "running": list(_RUNNING)},
        )
        return {str(r["source_computer_id"]): dict(r) for r in await cur.fetchall()}


async def files_left_by(move_id: str) -> List[Dict[str, Any]]:
    """The files the owner of this move agreed to leave behind."""
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("SELECT skipped FROM computer_moves WHERE move_id = %s", (move_id,))
        row = await cur.fetchone()
        return row["skipped"] if row else []


async def moving_with_computer(workspace_id: str) -> bool:
    """Whether the workspace's whole computer is being moved, its files being read."""
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"SELECT {computer_move_fences('%(id)s::uuid')} AS moving", {"id": workspace_id}
        )
        return bool((await cur.fetchone())["moving"])


async def computer_is_moving(computer_id: str) -> bool:
    """Whether the computer is being moved, its files being read."""
    async with get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            f"""
            SELECT 1 FROM computer_moves
            WHERE source_computer_id = %s AND phase = ANY(%s) AND NOT {move_stale()}
            """,
            (computer_id, list(COMPUTER_MOVE_FENCING_PHASES)),
        )
        return await cur.fetchone() is not None


async def take_over_stale_computer_moves(limit: int = 1) -> List[Dict[str, Any]]:
    """Claim the moves whose runner died, for this worker to end or carry on;
    one at a time, as its window starts here. The new runner id fences the old
    one, should it only have stalled."""
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            UPDATE computer_moves
            SET runner_id = gen_random_uuid(), heartbeat_at = NOW(), updated_at = NOW()
            WHERE move_id IN (
                SELECT move_id FROM computer_moves
                WHERE phase = ANY(%(running)s) AND {move_stale()}
                ORDER BY heartbeat_at LIMIT %(limit)s
                FOR UPDATE SKIP LOCKED
            )
            RETURNING *, {_STALE}
            """,
            {"running": list(_RUNNING), "limit": limit},
        )
        return [dict(r) for r in await cur.fetchall()]


async def switch_computer(
    move: Dict[str, Any],
    *,
    from_phase: str,
    to_phase: str,
    expected_ref: str,
    start_claim: StartClaim,
    computer: Dict[str, Any],
    moved_from: Optional[Dict[str, Any]],
    keep: bool = False,
    error: Optional[Dict[str, Any]] = None,
) -> bool:
    """Put the source on another provider's sandbox, with the move's phase, at once.

    ``computer`` is what the row takes: ``kind``, ``provider_ref``,
    ``resource_tier``, ``name``, ``platform_secret_version`` and
    ``sized_by_owner``. ``moved_from`` is the sandbox to go back to;
    ``keep`` dates it, so the sweep deletes it after ``KEPT_DAYS``. False once
    the move is not this runner's, or the row changed under its claim.
    """
    computer_id = str(move["source_computer_id"])
    note = (
        "'{}'::jsonb"
        if moved_from is None
        else f"jsonb_build_object('{MOVED_FROM_KEY}', %(moved_from)s::jsonb"
        + (
            " || jsonb_build_object('at', NOW(), 'until',"
            f" NOW() + make_interval(days => {KEPT_DAYS})))"
            if keep
            else ")"
        )
    )
    async with get_db_connection() as conn, conn.transaction() as tx, conn.cursor(
        row_factory=dict_row
    ) as cur:
        await cur.execute(
            shadowed_write(
                authority="computer",
                computer_set=f"""kind = %(kind)s, provider_ref = %(ref)s,
                    resource_tier = %(tier)s, name = %(name)s,
                    platform_secret_version = %(secrets)s,
                    config = {moved_from_dropped("c")} || %(sized)s::jsonb || {note},
                    {OLD_SANDBOX_DROPPED}""",
                workspace_set="sandbox_id = %(ref)s, resource_tier = %(tier)s",
                computer_guard=(
                    "\n                  AND c.provider_ref = %(expected_ref)s"
                    f"\n                  AND {start_claim_fence('c')}"
                ),
                computer_returning="c.computer_id",
                workspace_returning="w.workspace_id",
                select="SELECT computer_id FROM comp",
            ),
            {
                "computer_id": computer_id,
                "kind": computer["kind"],
                "ref": computer["provider_ref"],
                "tier": computer["resource_tier"],
                "name": computer["name"],
                "secrets": computer.get("platform_secret_version"),
                "sized": Json(computer.get("config") or {}),
                "moved_from": Json(moved_from) if moved_from else None,
                "expected_ref": expected_ref,
                "start_claim": start_claim,
            },
        )
        switched = await cur.fetchone() is not None
        if switched:
            await cur.execute(
                f"""
                UPDATE computer_moves
                SET phase = %(to)s, error = %(error)s, heartbeat_at = NOW(),
                    updated_at = NOW(),
                    finished_at = CASE WHEN %(ended)s THEN NOW() END
                WHERE {_THIS_RUNNERS} AND phase = %(from)s
                """,
                {
                    "to": to_phase,
                    "from": from_phase,
                    "error": Json(error) if error else None,
                    "ended": to_phase in _ENDED,
                    "move_id": move["move_id"],
                    "runner_id": move["runner_id"],
                },
            )
            switched = cur.rowcount == 1
        if not switched:
            raise Rollback(tx)
    return switched


async def let_go_of_kept_sandboxes(limit: int = 20) -> int:
    """Hand the sandboxes whose ``KEPT_DAYS`` are over to the sweep that
    deletes them; nothing goes back to them after. A move at work may be on
    its way back to one; a report nobody has acted on holds none."""
    async with get_db_connection() as conn, conn.transaction(), conn.cursor(
        row_factory=dict_row
    ) as cur:
        await cur.execute(
            f"""
            SELECT computer_id, kind, provider_ref, config
            FROM computers c
            WHERE (config->'{MOVED_FROM_KEY}'->>'until')::timestamptz < NOW()
              AND NOT EXISTS (
                  SELECT 1 FROM computer_moves m
                  WHERE m.source_computer_id = c.computer_id
                    AND m.phase = ANY(%(active)s))
            ORDER BY config->'{MOVED_FROM_KEY}'->>'until'
            LIMIT %(limit)s
            FOR UPDATE SKIP LOCKED
            """,
            {"active": list(_RUNNING), "limit": limit},
        )
        rows = await cur.fetchall()
        for row in rows:
            for kind, ref in sandboxes_left_behind(row):
                await abandoned_sandboxes.record(
                    kind, ref, "left by a computer that moved", conn=conn
                )
            await cur.execute(
                f"UPDATE computers SET config = config - '{MOVED_FROM_KEY}'"
                " WHERE computer_id = %s",
                (row["computer_id"],),
            )
        return len(rows)
