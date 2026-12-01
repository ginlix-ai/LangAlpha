"""Finance's files of the user's profile folder: the portfolio and the
watchlists, served beside the base's (``src.server.services.profile_files``).

``profile_io`` parses, diffs and writes their rows; this adds what a save
reads in its own transaction and the rows each plan would delete, named for a
refusal. The names are also in ``pack.py``, spelled out so the pack loads
without this module.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Any

from ptc_agent.agent.backends.db_json_route import DbJsonFile, Plan
from ptc_agent.core.sandbox.livefs_mount import CallContext
from src.packs.finance import profile_io as io
from src.server.services.profile_files import ProfileFile, Rows, fetch_rows, render_payload

PORTFOLIO_FILE = "portfolio.json"
WATCHLIST_FILE = "watchlist.json"

Watchlists = tuple[Rows, dict[str, Rows]]


class PortfolioFile(ProfileFile[Rows, Rows, io.PortfolioDiff]):
    async def fetch(self, user_id: str, conn: Any = None) -> Rows:
        if conn is None:
            return await io.fetch_portfolio_for_user(user_id)
        return await fetch_rows(
            conn,
            """
            SELECT
                user_portfolio_id, user_id, symbol, instrument_type, exchange,
                name, quantity, average_cost, currency, account_name,
                notes, metadata, first_purchased_at, created_at, updated_at
            FROM user_portfolios
            WHERE user_id = %s
            ORDER BY created_at DESC
            """,
            user_id,
        )

    def render(self, rows: Rows) -> tuple[str, str]:
        return render_payload(io.serialize_portfolio(rows))

    async def parse(self, user_id: str, call: CallContext, content: str, served: str | None) -> Rows:
        return io.parse_portfolio(content)

    def plan(self, call: CallContext, parsed: Rows, rows: Rows) -> Plan[io.PortfolioDiff]:
        diff = io.diff_portfolio(parsed, rows)
        gone = set(diff.deletes)
        return Plan(diff, [_holding(r) for r in rows if str(r["user_portfolio_id"]) in gone])

    async def commit(self, user_id: str, changes: io.PortfolioDiff, conn: Any) -> None:
        async with conn.cursor() as cur:
            await io.write_portfolio_diff(cur, changes, user_id)


class WatchlistFile(ProfileFile[Watchlists, Rows, io.WatchlistDiff]):
    async def fetch(self, user_id: str, conn: Any = None) -> Watchlists:
        """ORDER BY clauses match the reads outside a save
        (``watchlist_db.get_user_watchlists`` / ``get_all_user_watchlist_items``),
        so both hash the rows in the same order."""
        if conn is None:
            return await io.fetch_watchlist_for_user(user_id)
        watchlists = await fetch_rows(
            conn,
            """
            SELECT watchlist_id, user_id, name, description, is_default,
                   display_order, created_at, updated_at
            FROM watchlists
            WHERE user_id = %s
            ORDER BY is_default DESC, display_order ASC, created_at ASC
            """,
            user_id,
        )
        items_by_wl: dict[str, Rows] = {}
        for item in await fetch_rows(
            conn,
            """
            SELECT wi.watchlist_item_id, wi.watchlist_id, wi.user_id, wi.symbol,
                   wi.instrument_type, wi.exchange, wi.name, wi.notes,
                   wi.alert_settings, wi.metadata, wi.created_at, wi.updated_at
            FROM watchlist_items wi
            INNER JOIN watchlists w ON wi.watchlist_id = w.watchlist_id
            WHERE w.user_id = %s
            ORDER BY wi.created_at DESC
            """,
            user_id,
        ):
            items_by_wl.setdefault(str(item["watchlist_id"]), []).append(item)
        return watchlists, items_by_wl

    def render(self, rows: Watchlists) -> tuple[str, str]:
        return render_payload(io.serialize_watchlist(*rows))

    async def parse(self, user_id: str, call: CallContext, content: str, served: str | None) -> Rows:
        return io.parse_watchlist(content)

    def plan(self, call: CallContext, parsed: Rows, rows: Watchlists) -> Plan[io.WatchlistDiff]:
        watchlists, items_by_wl = rows
        diff = io.diff_watchlist(parsed, watchlists, items_by_wl)
        names = {str(w["watchlist_id"]): w["name"] for w in watchlists}
        gone = set(diff.item_deletes)
        deletes = [f'watchlist "{names[w]}"' for w in diff.wl_deletes]
        deletes += [
            f'"{item["symbol"]}" from "{names[wl_id]}"'
            for wl_id, items in items_by_wl.items()
            for item in items
            if str(item["watchlist_item_id"]) in gone
        ]
        return Plan(diff, deletes)

    async def commit(self, user_id: str, changes: io.WatchlistDiff, conn: Any) -> None:
        async with conn.cursor() as cur:
            await io.write_watchlist_diff(cur, changes, user_id)


def _holding(row: dict[str, Any]) -> str:
    account = row.get("account_name")
    return f'"{row["symbol"]}" ({row["instrument_type"]}{f", {account}" if account else ""})'


#: The files finance adds to the folder, by name.
FILES: Mapping[str, DbJsonFile[Any, Any, Any]] = MappingProxyType(
    {PORTFOLIO_FILE: PortfolioFile(), WATCHLIST_FILE: WatchlistFile()}
)
