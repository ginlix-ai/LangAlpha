"""One resumable runtime selection per computer. The intent contains no SSH credentials."""

import hashlib
import json
from uuid import uuid4

from psycopg import sql
from psycopg.types.json import Json

from .computer import FENCE_NOT_DELETED, SSH_RUNTIME_ROLLBACK, _computer_cursor


def source(row: dict) -> str:
    identity = [row.get("root_dir"), row["provider_config"]]
    return hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()


def pending(row: dict) -> dict | None:
    job = (row.get("config") or {}).get("runtime_upgrade")
    return job if job and job["phase"] != "failed" else None


def restart_guard(job: dict) -> sql.Composable:
    """A competing start may have already settled or reverted this switch."""
    return sql.SQL(
        "c.status = 'stopped' AND c.config ? 'ssh_runtime_before_upgrade' "
        "AND c.config->'runtime_upgrade' = {}::jsonb"
    ).format(sql.Literal(Json(job)))


async def enqueue(row: dict, options: tuple) -> bool:
    job = dict(
        id=uuid4().hex, phase="preparing", source=source(row), options=list(options)
    )
    async with _computer_cursor() as cur:
        await cur.execute(
            f"""UPDATE computers
                SET config = coalesce(config, '{{}}'::jsonb) || %s::jsonb
                WHERE computer_id = %s AND user_id = %s AND kind = 'ssh'
                  AND status = 'running' AND {FENCE_NOT_DELETED}
                  AND provider_config = %s::jsonb AND root_dir IS NOT DISTINCT FROM %s
                  AND coalesce(config #>> '{{runtime_upgrade,phase}}', 'failed') = 'failed'""",
            (
                Json({"runtime_upgrade": job}),
                row["computer_id"],
                row["user_id"],
                Json(row["provider_config"]),
                row.get("root_dir"),
            ),
        )
        return cur.rowcount == 1


async def fail(cid: str, job: dict) -> bool:
    """A start denied before claiming still owes the stopped computer a rollback."""
    if job["phase"] != "restarting":
        return await advance(cid, job, "failed")
    # If a claim won the race, its owner settles the selection. The next
    # scan observes the outcome, even if a normal start has since succeeded.
    async with _computer_cursor() as cur:
        await cur.execute(
            f"""UPDATE computers AS c SET
                  provider_config = {SSH_RUNTIME_ROLLBACK},
                  config = jsonb_set(config - 'ssh_runtime_before_upgrade',
                                     '{{runtime_upgrade,phase}}', '"failed"')
                WHERE computer_id = %s AND config->'runtime_upgrade' = %s::jsonb
                  AND status = 'stopped' AND config ? 'ssh_runtime_before_upgrade'""",
            (cid, Json(job)),
        )
        return cur.rowcount == 1


async def advance(cid: str, job: dict, phase: str | None, **changes: int) -> bool:
    """A worker losing its session must never overwrite its successor's progress."""
    async with _computer_cursor() as cur:
        await cur.execute(
            f"""UPDATE computers SET config = (config - 'runtime_upgrade') || %s::jsonb
                WHERE computer_id = %s AND config->'runtime_upgrade' = %s::jsonb
                  AND {FENCE_NOT_DELETED}""",
            (
                Json(
                    {"runtime_upgrade": dict(job, phase=phase, **changes)}
                    if phase
                    else {}
                ),
                cid,
                Json(job),
            ),
        )
        return cur.rowcount == 1


async def outstanding() -> list[str]:
    async with _computer_cursor() as cur:
        await cur.execute(
            f"""SELECT computer_id FROM computers WHERE kind = 'ssh'
                AND config #>> '{{runtime_upgrade,phase}}' IN ('preparing','waiting','switching','restarting')
                AND {FENCE_NOT_DELETED} ORDER BY random() LIMIT 16"""
        )
        return [str(row["computer_id"]) for row in await cur.fetchall()]
