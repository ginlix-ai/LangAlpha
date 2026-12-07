"""Close the report-backs left pending for good, the drainer's stale-report
sweep run once by hand.

A report-back parks until a turn on its thread ends (``defer_claimed_job``).
Behind a turn waiting on the user that a report cannot pass (a credit pause
nobody tops up, an order card; a question or approval is set aside after ten
minutes), or after its thread refused its turn on a lasting limit,
no turn ends, so it stays pending, and every later notification on its chain
queues behind it, never claimed. The drainer closes such a report once it is
a week old, with what waits behind it as old
(``notification_parking.close_stale_parked_reports``); this runs the same
statement now, to list a backlog before a deploy or settle it without one.

Left alone: a row a live turn holds, one parked for its computer (the lost
computer sweep's), alerts, and everything younger than ``--ttl-days``. An
analyst's report releases its watch through a ``watch_clear`` keyed
``<id>:stale_clear``, as the sweep's does, so the two never both insert one.
A second run with nothing left closes nothing. Unlike the sweep, the type's
close followups (a cleared wake on the user's live card) are not run: nothing
watches a card that old, and the card reconciles on its own backstop.

Usage (from the repo root, inside the backend container):
    uv run python scripts/ops/close_stale_parked_reports.py --dry-run
    uv run python scripts/ops/close_stale_parked_reports.py

Connects with DB_*, the variables the server builds its pools from, or with
--dsn. Prints ids, types and counts by the month each row was written.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from collections import Counter
from pathlib import Path

# Run as a script, sys.path[0] is scripts/ops, not the repo root the sibling
# helper and the app are imported from.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.ops._db import build_db_uri, point_app_pool_at  # noqa: E402

logger = logging.getLogger("close_stale_parked_reports")

# What stays pending once the run is done, for the operator to read.
LEFT_SQL = """
SELECT hook_type, (next_retry_at = 'infinity'::timestamptz) AS parked, count(*)
FROM hook_outbox WHERE status = 'pending'
GROUP BY 1, 2 ORDER BY 1, 2
"""


def _summary(rows: list[dict]) -> str:
    by = Counter((r["hook_type"], r["created_at"].strftime("%Y-%m")) for r in rows)
    return ", ".join(f"{t} {m}: {n}" for (t, m), n in sorted(by.items())) or "none"


async def run(args: argparse.Namespace) -> int:
    # Imported only once ``point_app_pool_at`` has run (see ``_db``).
    from src.server.database import pool as db_pool
    from src.server.database.runs import notification_parking as parking

    app_pool = db_pool.get_or_create_pool()
    await app_pool.open()
    try:
        if args.dry_run:
            rows = await parking.stale_parked_reports(args.ttl_days)
        else:
            rows = await parking.close_stale_parked_reports(args.ttl_days)
        logger.info(
            "%s %d rows: %s", "would close" if args.dry_run else "closed", len(rows), _summary(rows)
        )
        for r in sorted(rows, key=lambda r: r["created_at"]):
            logger.info(
                "  %s %s %s", r["hook_outbox_id"], r["hook_type"], r["created_at"].isoformat()
            )
        async with db_pool.get_db_connection() as conn:
            cur = await conn.execute(LEFT_SQL)
            for hook_type, is_parked, n in await cur.fetchall():
                logger.info(
                    "still pending: %s %s %d",
                    hook_type, "parked" if is_parked else "due/queued", n,
                )
    finally:
        await app_pool.close()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    parser.add_argument("--dry-run", action="store_true", help="list the rows only")
    parser.add_argument(
        "--ttl-days",
        type=int,
        default=7,
        help=(
            "close only reports parked this many days ago, and rows queued behind"
            " one written as long ago (default: 7, the sweep's)"
        ),
    )
    parser.add_argument("--dsn", help="database URI (default: from DB_*)")
    args = parser.parse_args()
    if args.ttl_days < 1:
        parser.error("--ttl-days must be at least 1")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    point_app_pool_at(args.dsn or build_db_uri())
    return asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())
