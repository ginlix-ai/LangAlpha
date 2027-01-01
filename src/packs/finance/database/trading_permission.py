"""Storage for each user's trading permission and its append-only history."""

from __future__ import annotations

import logging
from typing import Any

from psycopg.rows import dict_row

from src.packs.finance.database.order_attempts import (
    refuse_disabled_attempts,
    refuse_unasked_attempts,
)
from src.packs.finance.database.trading_plans import lock_order_approval, pause_plans
from src.server.pack_api.db import get_db_connection, lock_user_writes
from src.server.pack_api.mcp_catalog import bump_user_versions
from src.server.services.brokerage_capabilities import OrderMode
from src.server.services.trading_permission import (
    REAL_MONEY_MODES,
    RationaleRule,
    TradingLevels,
    TradingPermission,
    agreement_stamp,
    level_of,
)

logger = logging.getLogger(__name__)

_COLUMNS = (
    "level, agreement_version, paper_level, rationale_rule, paper_rationale_rule, agreed_at, updated_at"
)
_STORED = f"SELECT {_COLUMNS} FROM trading_permissions WHERE user_id = %s"


async def get_trading_permission_row(
    user_id: str, *, conn=None
) -> dict[str, Any] | None:
    """The stored row as written, or None for a user who never chose."""
    async with get_db_connection(conn) as db:
        async with db.cursor(row_factory=dict_row) as cur:
            await cur.execute(_STORED, (user_id,))
            return await cur.fetchone()


async def catalog_fields(cur, user_id: str) -> dict[str, Any]:
    """The owner's trading permission as stored, on each of their MCP catalog
    rows (``ServerPart.mcp_row_fields``).

    Read with the catalog so every reader that judges an order off a row
    judges it under the level of that moment; the per-call gate re-reads the
    row for this. Passed through raw: ``inputs_from_row`` is the one place
    the agreement is judged. ``cur`` returns rows as dicts.
    """
    await cur.execute(_STORED, (user_id,))
    return _as_catalog(await cur.fetchone())


def _as_catalog(row: dict[str, Any] | None) -> dict[str, Any]:
    return {
        "trading_level": row["level"] if row else None,
        "trading_agreement_version": row["agreement_version"] if row else None,
        "trading_paper_level": row["paper_level"] if row else None,
        "trading_rationale_rule": row["rationale_rule"] if row else None,
        "trading_paper_rationale_rule": row["paper_rationale_rule"] if row else None,
    }


def levels_of_row(row: dict[str, Any] | None) -> TradingLevels:
    """The levels a stored row grants, judged where the catalog's are."""
    return level_of(_as_catalog(row))


async def read_levels(cur, user_id: str) -> TradingLevels:
    """The user's levels as they stand in this transaction."""
    await cur.execute(_STORED, (user_id,))
    return levels_of_row(await cur.fetchone())


async def current_levels(user_id: str) -> TradingLevels:
    return levels_of_row(await get_trading_permission_row(user_id))


async def set_trading_permission(
    user_id: str,
    *,
    live: TradingPermission | None = None,
    paper: TradingPermission | None = None,
    live_rationale: RationaleRule | None = None,
    paper_rationale: RationaleRule | None = None,
) -> tuple[dict[str, Any], TradingLevels]:
    """Store what is given, record a change of level, and re-resolve every
    workspace's tools. Returns the row and the levels it replaced.

    The version bump is what carries the change into a turn: each workspace's
    tool view is frozen at the version it was resolved under, and the approval
    each order tool is stamped with comes off that view. In the same
    transaction the change takes back what the old level let out and the new
    one would not: an order not yet sent, and at a level that takes no plans,
    the active plans. So no earlier answer outlives the one stored here. The
    current row names an agreement only while its level needs one, which the
    caller has checked was accepted; every acceptance stays on the history rows.
    """
    async with get_db_connection() as db, db.transaction():
        async with db.cursor(row_factory=dict_row) as cur:
            # The lock a workspace insert takes, held to commit: without it a
            # workspace committed after the bump's snapshot misses the bump and
            # can resolve the old level under a version nothing moves again.
            await lock_user_writes(cur, user_id)
            await cur.execute(_STORED, (user_id,))
            stored = await cur.fetchone()
            previous = levels_of_row(stored)
            # A paper level chosen first leaves the live one where it reads.
            level = live or (TradingPermission(stored["level"]) if stored else previous.live)
            if live is not None:
                accepted = agreement_stamp(live)
            else:
                accepted = stored["agreement_version"] if stored else None
            simulated = paper.value if paper else (stored["paper_level"] if stored else None)
            await cur.execute(
                f"""
                INSERT INTO trading_permissions
                    (user_id, level, agreement_version, paper_level, rationale_rule,
                     paper_rationale_rule, agreed_at, updated_at)
                VALUES (%(user_id)s, %(level)s, %(version)s, %(paper)s, %(rationale)s,
                        %(paper_rationale)s, CASE WHEN %(version)s::int IS NULL THEN NULL ELSE NOW() END,
                        NOW())
                ON CONFLICT (user_id) DO UPDATE SET
                    level = EXCLUDED.level,
                    agreement_version = EXCLUDED.agreement_version,
                    paper_level = EXCLUDED.paper_level,
                    rationale_rule = COALESCE(EXCLUDED.rationale_rule, trading_permissions.rationale_rule),
                    paper_rationale_rule = COALESCE(
                        EXCLUDED.paper_rationale_rule, trading_permissions.paper_rationale_rule),
                    agreed_at = CASE WHEN %(chose_live)s THEN EXCLUDED.agreed_at
                                     ELSE trading_permissions.agreed_at END,
                    updated_at = NOW()
                RETURNING {_COLUMNS}
                """,
                {
                    "user_id": user_id,
                    "level": level.value,
                    "version": accepted,
                    "paper": simulated,
                    "rationale": live_rationale.value if live_rationale else None,
                    "paper_rationale": paper_rationale.value if paper_rationale else None,
                    "chose_live": live is not None,
                },
            )
            row = await cur.fetchone()
            if live is not None or paper is not None:
                await cur.execute(
                    "INSERT INTO trading_permission_events "
                    "(user_id, level, agreement_version, paper_level) VALUES (%s, %s, %s, %s)",
                    (user_id, level.value, accepted, simulated),
                )
            # Before the bump: a connection's approval switch takes the
            # approval lock before its own bump, so with one order neither
            # write holds a workspace row while waiting on the other's lock.
            await lock_order_approval(cur, user_id)
            if live is not None:
                await _take_back(db, user_id, previous.live, live, "live", REAL_MONEY_MODES)
            if paper is not None:
                await _take_back(
                    db, user_id, previous.paper, paper, "paper", (OrderMode.PAPER.value,)
                )
            await bump_user_versions(cur, user_id)
    logger.info(
        "[TRADING] user %s trading permission -> %s, paper %s (agreement %s)",
        user_id,
        level.value,
        simulated,
        accepted,
    )
    return row, previous


async def _take_back(
    db,
    user_id: str,
    previous: TradingPermission,
    level: TradingPermission,
    mode: str,
    modes: tuple[str, ...],
) -> None:
    """End what ``level`` would not let out: under the approval lock."""
    if level.asks:
        await refuse_unasked_attempts(
            user_id, modes, planned=not level.takes_plans, conn=db
        )
    if level.blocks:
        await refuse_disabled_attempts(user_id, modes, conn=db)
    # Coming up from such a level too: a new agreement, or a build from before
    # plans, takes the user there with no write of ours to pause them.
    if min(previous.rank, level.rank) < TradingPermission.PLAN_FIRST.rank:
        await pause_plans(user_id, mode, conn=db)
