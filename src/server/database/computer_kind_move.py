"""The record of a computer's move to another provider kind, on its own row.

``config.kind_move`` asks for a move and carries how its tries went; a server
takes it up once the computer has rested (``ComputerKindMoveMixin``). The
switch itself is one UPDATE, which leaves ``config.moved_from`` naming the
sandbox the computer had. ``provider_ref`` keeps that name too: the new kind
does not know it, so the next start builds a sandbox there and restores the
backup into it, as it does for any sandbox that has gone.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from typing import Any

from psycopg.types.json import Json

from src.server.database.computer import _computer_cursor
from src.server.database.sql_fences import COMPUTER_COLS, StartClaim, start_claim_fence

KIND_MOVE_KEY = "kind_move"
MOVED_FROM_KEY = "moved_from"

# How long a computer has been stopped before it is moved, so one its owner
# is coming straight back to is not held behind its backup.
RESTED_MINUTES = 15
RETRY_MINUTES = 60
MAX_ATTEMPTS = 5


#: What the row says of the sandbox it had, which a switch to another kind drops.
OLD_SANDBOX_DROPPED = """host_unavailable_since = NULL, start_failure = NULL, toolset_version = NULL,
                disk_total_bytes = NULL, disk_used_bytes = NULL, disk_free_bytes = NULL,
                disk_measured_at = NULL, disk_sandbox_ref = NULL"""


def moved_from_dropped(alias: str = "") -> str:
    """The ``config`` of a computer that switches, without what its last move left on it."""
    config = f"{alias}.config" if alias else "config"
    return (
        f"(COALESCE({config}, '{{}}'::jsonb)"
        f" - '{KIND_MOVE_KEY}'::text - '{MOVED_FROM_KEY}'::text)"
    )


def sandboxes_left_behind(computer: Mapping[str, Any]) -> Iterator[tuple[str, str]]:
    """The sandboxes *computer*'s ``moved_from`` note keeps, by kind and name:
    the one it is of, and the one before that where a move never finished
    starting. Not the one the computer is on again, told by its kind too: a
    computer switched and not yet started still carries the name it left."""
    current = (computer["kind"], computer.get("provider_ref"))
    moved_from = (computer.get("config") or {}).get(MOVED_FROM_KEY)
    while moved_from:
        left = (moved_from["kind"], moved_from["provider_ref"])
        if not moved_from.get("gone") and left != current:
            yield left
        moved_from = moved_from.get("previous")


async def ask_kind_move(computer_ids: Sequence[str], kind: str, *, conn=None) -> list[str]:
    """Ask for each computer to be moved to *kind*, its earlier tries forgotten.

    Returns the ids asked for: one that is deleted, already of that kind or
    always on (which never rests) is left out."""
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET config = COALESCE(config, '{{}}'::jsonb) || jsonb_build_object(
                '{KIND_MOVE_KEY}',
                jsonb_build_object('kind', %(kind)s::text, 'asked_at', NOW(), 'attempts', 0))
            WHERE computer_id = ANY(%(ids)s::uuid[])
              AND status <> 'deleted' AND kind <> %(kind)s AND NOT is_always_on
            RETURNING computer_id::text
            """,
            {"kind": kind, "ids": list(computer_ids)},
        )
        return [r["computer_id"] for r in await cur.fetchall()]


async def withdraw_kind_move(computer_ids: Sequence[str], *, conn=None) -> list[str]:
    """Take back the ask of each computer not yet moved."""
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers SET config = config - '{KIND_MOVE_KEY}'
            WHERE computer_id = ANY(%s::uuid[]) AND config ? '{KIND_MOVE_KEY}'
            RETURNING computer_id::text
            """,
            (list(computer_ids),),
        )
        return [r["computer_id"] for r in await cur.fetchall()]


async def list_due_kind_moves(
    *, computer_id: str | None = None, limit: int = 20, conn=None
) -> list[dict[str, Any]]:
    """Rested computers asked to move, longest asked first; with *computer_id*,
    that one if it is due."""
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            SELECT {COMPUTER_COLS} FROM computers
            WHERE (%(id)s::uuid IS NULL OR computer_id = %(id)s::uuid)
              AND config ? '{KIND_MOVE_KEY}' AND status = 'stopped' AND NOT is_always_on
              AND NOT config ? 'retire_when_empty'
              AND COALESCE(stopped_at, '-infinity')
                    < NOW() - make_interval(mins => {RESTED_MINUTES})
              AND (config->'{KIND_MOVE_KEY}'->>'attempts')::int < {MAX_ATTEMPTS}
              AND COALESCE((config->'{KIND_MOVE_KEY}'->>'tried_at')::timestamptz, '-infinity')
                    < NOW() - make_interval(mins => {RETRY_MINUTES})
            ORDER BY config->'{KIND_MOVE_KEY}'->>'asked_at', computer_id
            LIMIT %(limit)s
            """,
            {"id": computer_id, "limit": limit},
        )
        return [dict(r) for r in await cur.fetchall()]


async def note_kind_move_failure(
    computer_id: str, asked_at: str, error: str, *, conn=None
) -> None:
    """Count a failed try against the ask it was made for, if that still stands."""
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET config = jsonb_set(config, '{{{KIND_MOVE_KEY}}}',
                config->'{KIND_MOVE_KEY}' || jsonb_build_object(
                    'attempts', (config->'{KIND_MOVE_KEY}'->>'attempts')::int + 1,
                    'tried_at', NOW(), 'error', %s::text))
            WHERE computer_id = %s AND config->'{KIND_MOVE_KEY}'->>'asked_at' = %s
            """,
            (error[:500], computer_id, asked_at),
        )


async def switch_computer_kind(
    computer_id: str,
    *,
    kind: str,
    asked_at: str,
    provider_ref: str | None,
    moved_from: dict[str, Any] | None,
    start_claim: StartClaim,
    conn=None,
) -> bool:
    """Put the computer on *kind*, dropping what the row says of its old sandbox.

    Fenced on the caller's start claim, the sandbox it backed up and the ask
    still standing. The ``moved_from`` note takes the time from the row's
    clock."""
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"""
            UPDATE computers
            SET kind = %(kind)s,
                config = {moved_from_dropped()}
                    || CASE WHEN %(moved_from)s::jsonb IS NULL THEN '{{}}'::jsonb
                       ELSE jsonb_build_object('{MOVED_FROM_KEY}',
                            %(moved_from)s::jsonb || jsonb_build_object('at', NOW())) END,
                {OLD_SANDBOX_DROPPED}
            WHERE computer_id = %(computer_id)s
              AND provider_ref IS NOT DISTINCT FROM %(provider_ref)s
              AND config->'{KIND_MOVE_KEY}'->>'asked_at' = %(asked_at)s
              AND {start_claim_fence()}
            """,
            {
                "computer_id": computer_id,
                "kind": kind,
                "asked_at": asked_at,
                "provider_ref": provider_ref,
                "moved_from": Json(moved_from) if moved_from else None,
                "start_claim": start_claim,
            },
        )
        return cur.rowcount == 1


async def forget_previous_sandbox(computer_id: str, ref: str, *, conn=None) -> None:
    """Drop what a move kept of ``ref``, the sandbox before the one it left,
    once the computer has started where it went."""
    async with _computer_cursor(conn) as cur:
        await cur.execute(
            f"UPDATE computers SET config = config #- '{{{MOVED_FROM_KEY},previous}}'"
            " WHERE computer_id = %s"
            f" AND config #>> '{{{MOVED_FROM_KEY},previous,provider_ref}}' = %s",
            (computer_id, ref),
        )
