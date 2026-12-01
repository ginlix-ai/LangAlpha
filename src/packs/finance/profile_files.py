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

_PORTFOLIO_README = """\
## portfolio.json

```json
{
  "holdings": [
    {
      "symbol": "AAPL",
      "instrument_type": "stock",
      "exchange": "NASDAQ",
      "name": "Apple Inc.",
      "quantity": "100",
      "average_cost": "150.25",
      "currency": "USD",
      "account_name": "Main",
      "notes": "Long-term hold",
      "first_purchased_at": "2024-01-15"
    }
  ]
}
```

Rows are matched by `(symbol, instrument_type, account_name)`. To update a
position, edit the row in place. To add one, append a new object. To remove,
delete the object from the array.

| Field | Required | Type | Max | Notes |
|-------|----------|------|-----|-------|
| symbol             | yes | string  | 50  | Ticker, no whitespace. |
| instrument_type    | yes | string  | 30  | e.g. `stock`, `etf`, `crypto`, `bond`. |
| quantity           | yes | decimal | —   | Non-negative. |
| average_cost       | no  | decimal | —   | Non-negative cost basis per unit. |
| exchange           | no  | string  | 50  | e.g. `NASDAQ`. |
| name               | no  | string  | 255 | Display name. |
| currency           | no  | string  | 10  | ISO code (`USD`, `CNY`). A new row defaults to its listing's; a held row keeps its own. |
| account_name       | no  | string \\| null | 100 | Lets the same symbol exist in multiple accounts. |
| notes              | no  | string  | —   | Free-form. |
| first_purchased_at | no  | date    | —   | `YYYY-MM-DD`. |

Decimal fields (`quantity`, `average_cost`) accept either a JSON number or a
JSON string. Strings are emitted on read and preferred on write for
high-precision values across `DECIMAL(18,8)` storage. The row also carries a
server-managed `metadata` object that is not exposed here; treat the JSON
you see as the agent-editable portion of the row.

"""

_WATCHLIST_README = """\
## watchlist.json

```json
{
  "watchlists": [
    {
      "name": "Tech",
      "description": "Large-cap tech",
      "is_default": true,
      "items": [
        {
          "symbol": "AAPL",
          "instrument_type": "stock",
          "exchange": "NASDAQ",
          "name": "Apple Inc.",
          "notes": "",
          "alert_settings": {}
        },
        {
          "symbol": "MSFT",
          "instrument_type": "stock",
          "exchange": "NASDAQ",
          "name": "Microsoft"
        }
      ]
    }
  ]
}
```

Watchlists are matched by `name`. Items inside each watchlist are matched by
`(symbol, instrument_type)`.

**Renaming a watchlist is a delete + insert.** If you change a watchlist's
`name`, the server treats it as deletion of the old list and creation of a new
one — keep the items array intact in the same write or you will lose them.

**At most one watchlist may have `is_default: true`.**

Watchlist fields:

| Field | Required | Type | Max | Notes |
|-------|----------|------|-----|-------|
| name        | yes | string  | 100 | Unique per user. |
| description | no  | string  | —   | Free-form. |
| is_default  | no  | boolean | —   | At most one true across all watchlists. |
| items       | yes | array   | —   | May be empty. |

Item fields (inside `items`):

| Field | Required | Type | Max | Notes |
|-------|----------|------|-----|-------|
| symbol          | yes | string | 50  | Ticker. |
| instrument_type | yes | string | 30  | e.g. `stock`, `etf`. |
| exchange        | no  | string | 50  | e.g. `NASDAQ`. |
| name            | no  | string | 255 | Display name. |
| notes           | no  | string | —   | Free-form. |
| alert_settings  | no  | object | —   | Reserved for alerts; empty object is fine. |

"""


class PortfolioFile(ProfileFile[Rows, Rows, io.PortfolioDiff]):
    readme = _PORTFOLIO_README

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
    readme = _WATCHLIST_README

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
