"""Rewrite the agent's ``msg_type`` from 'ptc' to 'agent' in batches.

Rows written before migration 160 spell the agent 'ptc'. Its checks take both
spellings, and a later revision narrows them to 'agent', so every 'ptc' in
``conversation_threads.msg_type`` and ``conversation_usages.msg_type`` has to
be rewritten first. The run and query rows keep the value they were stamped
with in their ``metadata``: no constraint holds it and nothing compares it.

Each table is walked in primary-key order, one batch per transaction: the
batch takes its rows with ``FOR UPDATE SKIP LOCKED``, rewrites them and
commits, so it holds its own rows only for that one short transaction and
never waits on a row a live turn holds. A row it skips stays as it was, and so
does one an older build writes behind the walk while it drains, so the run
ends by counting what still holds the earlier value; run it again for those,
once that build is gone. A run that counts none is the check. Safe to stop at
any point: a stop logs the last key done, as a progress line does every 100
batches, and ``--after`` resumes there.
``updated_at`` is left as it was: no updated_at trigger is on these tables,
and lists order by it. ``--back`` writes 'agent' back as 'ptc', the first step
of a rollback below 160, with the 160 build stopped.

Usage (from the repo root, inside the backend container):
    uv run python scripts/ops/rewrite_msg_type.py --dry-run   # counts only
    uv run python scripts/ops/rewrite_msg_type.py
    uv run python scripts/ops/rewrite_msg_type.py --after conversation_usages=<key>
    uv run python scripts/ops/rewrite_msg_type.py --back      # before a downgrade

Connects with DB_*, the variables the server builds its pools from, or with
--dsn. Prints table names, keys and counts only.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

import psycopg
from psycopg import errors

# Run as a script, sys.path[0] is scripts/ops, not the repo root the sibling
# helper and the constants are imported from.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.ops._db import build_db_uri  # noqa: E402
from src.server.contracts.msg_types import (  # noqa: E402  imports nothing
    AGENT_MSG_TYPE,
    EARLIER_AGENT_MSG_TYPE,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("rewrite_msg_type")

#: Tries of one batch refused for a lock before the run stops.
_LOCK_TRIES = 5
#: Batches between progress lines.
_PROGRESS_EVERY = 100


@dataclass(frozen=True)
class Table:
    name: str
    key: str


#: Walked in this order; ``--after`` names one of them.
TABLES = (
    Table("conversation_threads", "conversation_thread_id"),
    Table("conversation_usages", "conversation_usage_id"),
)


def count_sql(t: Table) -> str:
    return f"SELECT count(*) FROM {t.name} WHERE msg_type = %(from)s"


def claim_sql(t: Table, *, first: bool) -> str:
    after = "" if first else f"{t.key} > %(after)s AND "
    return (
        f"SELECT {t.key} FROM {t.name} WHERE {after}msg_type = %(from)s "
        f"ORDER BY {t.key} LIMIT %(limit)s FOR UPDATE SKIP LOCKED"
    )


def update_sql(t: Table) -> str:
    return f"UPDATE {t.name} SET msg_type = %(to)s WHERE {t.key} = ANY(%(ids)s)"


class Stopped(Exception):
    """A batch that kept being refused for a lock."""


async def _batch(
    conn: psycopg.AsyncConnection, t: Table, after: Optional[uuid.UUID], params: dict
) -> list:
    """Claim and rewrite one batch in one transaction; the ids it rewrote."""
    for attempt in range(1, _LOCK_TRIES + 1):
        try:
            async with conn.transaction():
                cur = await conn.execute(
                    claim_sql(t, first=after is None), {**params, "after": after}
                )
                ids = [row[0] for row in await cur.fetchall()]
                if ids:
                    await conn.execute(update_sql(t), {**params, "ids": ids})
                return ids
        except (errors.LockNotAvailable, errors.DeadlockDetected) as exc:
            if attempt == _LOCK_TRIES:
                raise Stopped(type(exc).__name__) from exc
            logger.warning(
                "%s: a batch after %s was refused (%s), try %d of %d",
                t.name, after or "the start", type(exc).__name__, attempt, _LOCK_TRIES,
            )
            await asyncio.sleep(attempt)
    return []


async def _walk(
    conn: psycopg.AsyncConnection,
    t: Table,
    after: Optional[uuid.UUID],
    params: dict,
    pause: float,
) -> int:
    rewritten = batches = 0
    started = time.monotonic()
    try:
        while ids := await _batch(conn, t, after, params):
            rewritten += len(ids)
            batches += 1
            after = ids[-1]
            if batches % _PROGRESS_EVERY == 0:
                logger.info("%s: %d rewritten, through %s", t.name, rewritten, after)
            if pause:
                await asyncio.sleep(pause)
    except BaseException:
        if after is None:
            logger.error("%s: stopped before any batch; run again without --after", t.name)
        else:
            logger.error(
                "%s: stopped with %d rewritten; resume with --after %s=%s",
                t.name, rewritten, t.name, after,
            )
        raise
    logger.info(
        "%s: %d rewritten %r -> %r in %.1fs",
        t.name, rewritten, params["from"], params["to"], time.monotonic() - started,
    )
    return rewritten


def _start(after: Optional[str]) -> tuple[int, Optional[uuid.UUID]]:
    """The index of the table to start from and the key to start after."""
    if not after:
        return 0, None
    name, sep, key = after.partition("=")
    names = [t.name for t in TABLES]
    try:
        if not sep or name not in names:
            raise ValueError
        return names.index(name), uuid.UUID(key)
    except ValueError:
        raise SystemExit(
            f"--after takes TABLE=KEY, TABLE one of {', '.join(names)} and KEY a row's id"
        ) from None


async def run(args: argparse.Namespace) -> int:
    old, new = (
        (AGENT_MSG_TYPE, EARLIER_AGENT_MSG_TYPE)
        if args.back
        else (EARLIER_AGENT_MSG_TYPE, AGENT_MSG_TYPE)
    )
    params = {"from": old, "to": new, "limit": args.batch_size}
    first, after = _start(args.after)
    conninfo = args.dsn or build_db_uri()
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as conn:
        await conn.execute(
            "SELECT set_config('lock_timeout', %s, false)",
            (f"{int(args.lock_timeout * 1000)}ms",),
        )
        if not args.dry_run:
            for i, t in enumerate(TABLES[first:], start=first):
                await _walk(conn, t, after if i == first else None, params, args.pause)
        for t in TABLES:
            cur = await conn.execute(count_sql(t), params)
            row = await cur.fetchone()
            left = row[0] if row else 0
            logger.info(
                "%s: %d rows still hold %r%s", t.name, left, old,
                "; run again for them" if left and not args.dry_run else "",
            )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(__doc__ or "").split("\n")[0],
        epilog="Rows a live turn holds are skipped, not waited on; the run ends "
        "by counting what still holds the value it rewrites, and running it again "
        "picks those up.",
    )
    parser.add_argument("--dry-run", action="store_true", help="count the rows only")
    parser.add_argument(
        "--batch-size", type=int, default=1000, help="rows per batch (default: 1000)"
    )
    parser.add_argument(
        "--after",
        metavar="TABLE=KEY",
        help="resume after KEY in TABLE, as a stop logs it; tables before TABLE are skipped",
    )
    parser.add_argument(
        "--back",
        action="store_true",
        help="write 'agent' back as 'ptc', before a downgrade below 160",
    )
    parser.add_argument(
        "--pause", type=float, default=0.0, help="seconds to sleep between batches"
    )
    parser.add_argument(
        "--lock-timeout",
        type=float,
        default=5.0,
        help="seconds a batch waits on a table lock before it is tried again (default: 5)",
    )
    parser.add_argument("--dsn", help="database URI (default: from DB_*)")
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("--batch-size must be at least 1")
    try:
        return asyncio.run(run(args))
    except Stopped as exc:
        logger.error("stopped: a batch was refused %d times (%s)", _LOCK_TRIES, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
