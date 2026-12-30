"""Ask for computers to move to another provider, and see how the moves went.

Marks the rows and nothing else: a server moves each one once it has been
stopped for a quarter of an hour, backing its files up first
(``ComputerKindMoveMixin``). Its next start builds it on the new provider from
that backup. Workspaces, their files and every conversation come along; what
was installed outside a workspace, and the browser's sign-ins, do not. A
computer that is always on never rests, so it is not asked for.

Every server must already know the new kind, and hold its credentials, before
anything is asked to move: a release without it cannot read a moved row.

The old sandbox is kept, stopped, until its provider's own retention deletes
it (if it has one), or the computer is removed or moves again. ``--to`` the old
kind takes a computer back: at once where it has not started since, else by a
backup and a rebuild there.

Usage (from the repo root, inside the backend container):
    uv run python scripts/ops/move_computers.py                       # what is asked, moved, failed
    uv run python scripts/ops/move_computers.py --to daytona_v2 --from daytona --user <id>
    uv run python scripts/ops/move_computers.py --to daytona_v2 --from daytona --limit 50 --apply
    uv run python scripts/ops/move_computers.py --withdraw --computer <id> --apply

Choosing takes ``--computer``, ``--user`` or ``--limit`` (the longest stopped
first), and lists what it would ask for unless ``--apply``. Connects with
DB_*, the variables the server builds its pools from, or with --dsn.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from pathlib import Path

# Run as a script, sys.path[0] is scripts/ops, not the repo root the sibling
# helper and the app are imported from.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.ops._db import build_db_uri, point_app_pool_at  # noqa: E402

logger = logging.getLogger("move_computers")

CHOOSE_SQL = """
SELECT computer_id::text, user_id, kind, status, resource_tier, stopped_at
FROM computers
WHERE kind = %(from)s AND status <> 'deleted' AND NOT is_always_on
  AND NOT COALESCE(config, '{}') ? 'kind_move'
  AND (%(computers)s::uuid[] IS NULL OR computer_id = ANY(%(computers)s::uuid[]))
  AND (%(users)s::text[] IS NULL OR user_id = ANY(%(users)s::text[]))
ORDER BY (status = 'stopped') DESC, stopped_at NULLS LAST, computer_id
LIMIT %(limit)s
"""

ASKED_SQL = """
SELECT computer_id::text, kind, status, config->'kind_move' AS move
FROM computers WHERE config ? 'kind_move' AND status <> 'deleted'
ORDER BY config->'kind_move'->>'asked_at', computer_id
"""

MOVED_SQL = """
SELECT config->'moved_from'->>'kind' AS was, kind,
       (config->'moved_from'->>'provider_ref' = provider_ref) AS waiting, count(*)
FROM computers WHERE config ? 'moved_from' AND status <> 'deleted'
GROUP BY 1, 2, 3 ORDER BY 1, 2, 3
"""


async def _rows(conn, query: str, params: dict | None = None) -> list[dict]:
    from psycopg.rows import dict_row

    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(query, params)
        return await cur.fetchall()


async def _report(conn) -> None:
    asked = await _rows(conn, ASKED_SQL)
    logger.info("asked to move: %d", len(asked))
    for row in asked:
        move = row["move"]
        logger.info(
            "  %s %s -> %s, %s, %d tries%s",
            row["computer_id"], row["kind"], move["kind"], row["status"], move["attempts"],
            f": {move['error']}" if move.get("error") else "",
        )
    for row in await _rows(conn, MOVED_SQL):
        logger.info(
            "moved %s -> %s: %d %s", row["was"], row["kind"], row["count"],
            "not started since" if row["waiting"] else "started since",
        )


async def run(args: argparse.Namespace) -> int:
    # Imported only once ``point_app_pool_at`` has run (see ``_db``).
    from src.server.database import computer_kind_move as db
    from src.server.database import pool as db_pool

    app_pool = db_pool.get_or_create_pool()
    await app_pool.open()
    try:
        async with db_pool.get_db_connection() as conn:
            if args.withdraw:
                ids = args.computer or [r["computer_id"] for r in await _rows(conn, ASKED_SQL)]
                if args.apply:
                    ids = await db.withdraw_kind_move(ids, conn=conn)
                logger.info("%s %d", "withdrew" if args.apply else "would withdraw", len(ids))
            elif args.to:
                rows = await _rows(conn, CHOOSE_SQL, {
                    "from": args.source, "computers": args.computer,
                    "users": args.user, "limit": args.limit,
                })
                ids = [r["computer_id"] for r in rows]
                if args.apply:
                    ids = await db.ask_kind_move(ids, args.to, conn=conn)
                logger.info(
                    "%s %d to move to %s", "asked" if args.apply else "would ask", len(ids), args.to
                )
                for r in rows:
                    if r["computer_id"] in ids:
                        logger.info(
                            "  %s %s %s, stopped %s", r["computer_id"], r["resource_tier"],
                            r["status"], r["stopped_at"] or "never",
                        )
            else:
                await _report(conn)
    finally:
        await app_pool.close()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("--dsn", help="database URI, instead of DB_*")
    parser.add_argument("--to", help="the provider kind to move to")
    parser.add_argument("--from", dest="source", help="the provider kind to move from")
    parser.add_argument("--computer", action="append", help="a computer id, repeatable")
    parser.add_argument("--user", action="append", help="a user id, repeatable")
    parser.add_argument("--limit", type=int, help="at most this many")
    parser.add_argument("--withdraw", action="store_true", help="take back asks not yet acted on")
    parser.add_argument("--apply", action="store_true", help="write; otherwise only list")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    if args.withdraw and (args.to or args.source or args.user or args.limit is not None):
        parser.error("--withdraw takes back every ask, or those of --computer")
    # Before the import below, which loads a ``.env`` over what is unset.
    point_app_pool_at(args.dsn or build_db_uri())
    if args.to:
        from harness.core.sandbox.providers import provider_class

        if not args.source or not (args.computer or args.user or args.limit):
            parser.error("--to needs --from, and one of --computer, --user or --limit")
        for kind in (args.to, args.source):
            if not provider_class(kind).recreatable:
                parser.error(f"{kind} computers are never rebuilt")
    return asyncio.run(run(args))


if __name__ == "__main__":
    raise SystemExit(main())
