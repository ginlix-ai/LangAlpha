"""Finance's profile files as rows: fetch, serialize, parse, diff and write the
portfolio (``portfolio.json``) and the watchlists (``watchlist.json``).

Served by ``profile_files`` beside the base's preference and account files,
with the JSON decoding, version stamp and field checks those use
(``src.server.services.user_data_io``), so every file of the folder refuses
the same mistakes in the same words.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from uuid import uuid4

from psycopg.types.json import Json

from src.packs.finance.database import portfolio as portfolio_db
from src.packs.finance.database import watchlist as watchlist_db
from src.server.models.user import normalize_instrument_type, normalize_symbol
from src.server.pack_api.db import get_db_connection
from src.server.pack_api.user_data import (
    EMPTY_VERSION,
    UserDataValidationError,
    check_max_len,
    coerce_decimal,
    coerce_str,
    parse_json,
    reject_negative,
    reject_unknown_keys,
    require_nonempty_str,
    stamp_version,
)

logger = logging.getLogger(__name__)

# Allowed top-level keys per object. `id` is tolerated on input (silently
# dropped) — see test_agent_supplied_id_is_silently_ignored.
_PORTFOLIO_ROW_KEYS: frozenset[str] = frozenset({
    "symbol", "instrument_type", "exchange", "name",
    "quantity", "average_cost", "currency", "account_name",
    "notes", "first_purchased_at",
})

_WATCHLIST_ROW_KEYS: frozenset[str] = frozenset({
    "name", "description", "is_default", "items",
})

_WATCHLIST_ITEM_KEYS: frozenset[str] = frozenset({
    "symbol", "instrument_type", "exchange", "name",
    "notes", "alert_settings",
})

# Column length limits — kept in sync with migrations/versions/001_initial_schema.py.
_PORTFOLIO_MAX_LEN: dict[str, int] = {
    "symbol": 50, "instrument_type": 30, "exchange": 50,
    "name": 255, "currency": 10, "account_name": 100,
}
_WATCHLIST_MAX_LEN: dict[str, int] = {"name": 100}
_WATCHLIST_ITEM_MAX_LEN: dict[str, int] = {
    "symbol": 50, "instrument_type": 30, "exchange": 50, "name": 255,
}


# =============================================================================
# Portfolio
# =============================================================================


async def fetch_portfolio_for_user(user_id: str) -> list[dict[str, Any]]:
    """All `user_portfolios` rows for the user, sorted newest-first (matches existing API)."""
    return await portfolio_db.get_user_portfolio(user_id)


async def count_portfolio_for_user(user_id: str) -> int:
    """Lightweight count for the awareness block."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT COUNT(*) FROM user_portfolios WHERE user_id = %s",
                (user_id,),
            )
            (count,) = await cur.fetchone()
            return int(count)


def serialize_portfolio(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """DB rows → JSON-ready dict (numbers as strings to preserve Decimal precision)."""
    holdings: list[dict[str, Any]] = []
    for row in rows:
        first_purchased = row.get("first_purchased_at")
        # DB column is TIMESTAMPTZ; emit YYYY-MM-DD so the agent-visible form
        # matches the README and round-trips cleanly without phantom diffs from
        # Postgres canonicalizing a bare date back to a midnight datetime.
        if isinstance(first_purchased, datetime):
            first_purchased_iso = first_purchased.date().isoformat()
        elif isinstance(first_purchased, date):
            first_purchased_iso = first_purchased.isoformat()
        else:
            first_purchased_iso = None
        holdings.append(
            {
                "symbol": row["symbol"],
                "instrument_type": row["instrument_type"],
                "exchange": row.get("exchange"),
                "name": row.get("name"),
                "quantity": format(row["quantity"], "f") if row.get("quantity") is not None else None,
                "average_cost": format(row["average_cost"], "f") if row.get("average_cost") is not None else None,
                "currency": row.get("currency"),
                "account_name": row.get("account_name"),
                "notes": row.get("notes"),
                "first_purchased_at": first_purchased_iso,
            }
        )
    return stamp_version({
        "__version__": EMPTY_VERSION,
        "holdings": holdings,
    })


@dataclass
class PortfolioDiff:
    inserts: list[dict[str, Any]] = field(default_factory=list)
    updates: list[dict[str, Any]] = field(default_factory=list)
    deletes: list[str] = field(default_factory=list)  # user_portfolio_ids

    def __bool__(self) -> bool:
        return bool(self.inserts or self.updates or self.deletes)


def parse_portfolio(content: str) -> list[dict[str, Any]]:
    """The holdings ``content`` holds, validated and normalized. Nothing here
    depends on the rows, so a save refuses bad content before reading any."""
    file = "portfolio.json"
    data = parse_json(content, file)

    if not isinstance(data, dict):
        raise UserDataValidationError("schema_error", file, "", "root must be a JSON object")

    holdings = data.get("holdings")
    if not isinstance(holdings, list):
        raise UserDataValidationError("schema_error", file, "holdings", "must be an array")

    parsed: list[dict[str, Any]] = []
    seen_payload_keys: set[tuple[str, str, str | None]] = set()

    for idx, item in enumerate(holdings):
        if not isinstance(item, dict):
            raise UserDataValidationError(
                "schema_error", file, f"holdings[{idx}]", "must be a JSON object",
            )

        reject_unknown_keys(
            item, _PORTFOLIO_ROW_KEYS, file=file, path=f"holdings[{idx}]",
        )

        # Same normalization the dashboard's Pydantic models apply so the
        # agent and the UI agree on row identity (uppercase ticker, lowercase
        # instrument type). Without this, agent writes like "aapl"/"Stock"
        # bypass dedup against existing "AAPL"/"stock" rows.
        instrument_type = normalize_instrument_type(
            require_nonempty_str(
                item.get("instrument_type"), file=file, path=f"holdings[{idx}].instrument_type",
            )
        )
        symbol = normalize_symbol(
            require_nonempty_str(item.get("symbol"), file=file, path=f"holdings[{idx}].symbol"),
            instrument_type,
        )
        quantity = coerce_decimal(item.get("quantity"), file, f"holdings[{idx}].quantity")
        reject_negative(quantity, file=file, path=f"holdings[{idx}].quantity")
        account_name = coerce_str(item.get("account_name"), file, f"holdings[{idx}].account_name", required=False)
        avg_cost_raw = item.get("average_cost")
        average_cost = coerce_decimal(avg_cost_raw, file, f"holdings[{idx}].average_cost") if avg_cost_raw is not None else None
        reject_negative(average_cost, file=file, path=f"holdings[{idx}].average_cost")
        currency, average_cost = portfolio_db.canonical_holding_cost(
            coerce_str(item.get("currency"), file, f"holdings[{idx}].currency", required=False),
            average_cost,
        )

        # Reject duplicates within the payload — DB has UNIQUE (user, symbol,
        # instrument_type, account_name) and would error out asymmetrically
        # depending on insert order.
        dup_key = (symbol, instrument_type, account_name)
        if dup_key in seen_payload_keys:
            raise UserDataValidationError(
                "schema_error", file, f"holdings[{idx}]",
                f"duplicate holding {dup_key!r} — same (symbol, instrument_type, account_name) "
                "already appears earlier in the array. Each holding row must be unique.",
            )
        seen_payload_keys.add(dup_key)

        normalized = {
            "symbol": symbol,
            "instrument_type": instrument_type,
            "exchange": coerce_str(item.get("exchange"), file, f"holdings[{idx}].exchange", required=False),
            "name": coerce_str(item.get("name"), file, f"holdings[{idx}].name", required=False),
            "quantity": quantity,
            "average_cost": average_cost,
            "currency": currency,
            "account_name": account_name,
            "notes": coerce_str(item.get("notes"), file, f"holdings[{idx}].notes", required=False),
            "first_purchased_at": coerce_str(item.get("first_purchased_at"), file, f"holdings[{idx}].first_purchased_at", required=False),
        }

        for field_name, max_len in _PORTFOLIO_MAX_LEN.items():
            check_max_len(
                normalized.get(field_name), max_len,
                file=file, path=f"holdings[{idx}].{field_name}",
            )
        parsed.append(normalized)
    return parsed


def diff_portfolio(
    holdings: list[dict[str, Any]],
    current_rows: list[dict[str, Any]],
) -> PortfolioDiff:
    """What writing ``parse_portfolio``'s holdings over ``current_rows`` changes."""
    # Identity is the natural unique key; the agent never sees DB UUIDs.
    by_unique_key: dict[tuple[str, str, str | None], dict[str, Any]] = {
        (r["symbol"], r["instrument_type"], r.get("account_name")): r for r in current_rows
    }

    diff = PortfolioDiff()
    seen_ids: set[str] = set()
    for idx, normalized in enumerate(holdings):
        existing = by_unique_key.get(
            (normalized["symbol"], normalized["instrument_type"], normalized["account_name"])
        )

        # A row without a currency keeps the one it is held in, else takes its
        # listing's, as the holding upsert does. A new row with neither is
        # refused; a held one with neither stays as it is, so an old row never
        # blocks a save that changes another.
        if normalized["currency"] is None:
            held_in = existing.get("currency") if existing else None
            normalized = {**normalized, "currency": held_in or portfolio_db.default_holding_currency(
                normalized["symbol"], normalized["instrument_type"]
            )}
            if normalized["currency"] is None and existing is None:
                raise UserDataValidationError(
                    "constraint_error", "portfolio.json", f"holdings[{idx}].currency",
                    portfolio_db.unknown_currency_message(normalized["symbol"]),
                )
        if existing is None:
            diff.inserts.append(normalized)
            continue

        seen_ids.add(str(existing["user_portfolio_id"]))
        # Only emit update if any field actually changed.
        if _portfolio_row_differs(existing, normalized):
            diff.updates.append({**normalized, "id": str(existing["user_portfolio_id"])})

    diff.deletes = [
        str(r["user_portfolio_id"]) for r in current_rows
        if str(r["user_portfolio_id"]) not in seen_ids
    ]
    return diff


def _portfolio_row_differs(existing: dict[str, Any], proposed: dict[str, Any]) -> bool:
    """Return True if any column the agent can change differs from the DB row."""
    for field_name in ("symbol", "instrument_type", "exchange", "name", "currency", "account_name", "notes"):
        if (existing.get(field_name) or None) != (proposed.get(field_name) or None):
            return True
    if (existing.get("quantity") or Decimal(0)) != (proposed.get("quantity") or Decimal(0)):
        return True
    if (existing.get("average_cost")) != (proposed.get("average_cost")):
        return True
    # Compare on the date component only — serialize_portfolio emits YYYY-MM-DD,
    # so a TIMESTAMPTZ existing value at any wall-clock time on the same day is
    # not a diff from the agent's perspective.
    proposed_date = proposed.get("first_purchased_at")
    existing_date = existing.get("first_purchased_at")
    if isinstance(existing_date, datetime):
        existing_iso = existing_date.date().isoformat()
    elif isinstance(existing_date, date):
        existing_iso = existing_date.isoformat()
    else:
        existing_iso = existing_date
    if (existing_iso or None) != (proposed_date or None):
        return True
    return False


async def write_portfolio_diff(cur: Any, diff: PortfolioDiff, user_id: str) -> None:
    """Issue the diff's statements on ``cur``, whose transaction holds the
    profile lock and has checked the version, so the statements need no
    per-row CAS. Each kind of change goes as one batch, sent in one round
    trip."""
    if not diff:
        return

    if diff.inserts:
        await cur.executemany(
            """
            INSERT INTO user_portfolios (
                user_portfolio_id, user_id, symbol, instrument_type, exchange,
                name, quantity, average_cost, stated_cost, currency, account_name,
                notes, metadata, first_purchased_at, created_at, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW(), NOW())
            """,
            [
                (
                    row.get("id") or str(uuid4()),
                    user_id, row["symbol"], row["instrument_type"],
                    row.get("exchange"), row.get("name"), row["quantity"],
                    row.get("average_cost"), row.get("average_cost"), row["currency"],
                    row.get("account_name"), row.get("notes"),
                    Json({}), row.get("first_purchased_at"),
                )
                for row in diff.inserts
            ],
        )

    if diff.updates:
        await cur.executemany(
            """
            UPDATE user_portfolios SET
                symbol = %s, instrument_type = %s, exchange = %s, name = %s,
                quantity = %s, average_cost = %s, stated_cost = %s, currency = %s,
                account_name = %s, notes = %s, first_purchased_at = %s,
                updated_at = NOW()
            WHERE user_portfolio_id = %s AND user_id = %s
            """,
            [
                (
                    row["symbol"], row["instrument_type"], row.get("exchange"),
                    row.get("name"), row["quantity"], row.get("average_cost"),
                    row.get("average_cost"), row["currency"], row.get("account_name"),
                    row.get("notes"), row.get("first_purchased_at"),
                    row["id"], user_id,
                )
                for row in diff.updates
            ],
        )

    if diff.deletes:
        await cur.execute(
            "DELETE FROM user_portfolios WHERE user_id = %s "
            "AND user_portfolio_id = ANY(%s)",
            (user_id, diff.deletes),
        )

    logger.info(
        "[user_data_io] applied portfolio diff user_id=%s inserts=%d updates=%d deletes=%d",
        user_id, len(diff.inserts), len(diff.updates), len(diff.deletes),
    )


# =============================================================================
# Watchlist
# =============================================================================


async def fetch_watchlist_for_user(user_id: str) -> tuple[list[dict[str, Any]], dict[str, list[dict[str, Any]]]]:
    """(watchlists, items_grouped_by_watchlist_id). Two parallel queries."""
    watchlists, items = await asyncio.gather(
        watchlist_db.get_user_watchlists(user_id),
        watchlist_db.get_all_user_watchlist_items(user_id),
    )
    return watchlists, items


async def list_watchlist_symbols_for_user(user_id: str) -> list[str]:
    """Distinct watchlist symbols in first-added order, for the market vote."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT wi.symbol, MIN(wi.created_at) AS first_added
                FROM watchlist_items wi
                INNER JOIN watchlists w ON wi.watchlist_id = w.watchlist_id
                WHERE w.user_id = %s AND wi.symbol IS NOT NULL
                GROUP BY wi.symbol
                ORDER BY first_added, wi.symbol
                """,
                (user_id,),
            )
            return [str(symbol) for (symbol, _first) in await cur.fetchall()]


async def count_watchlist_for_user(user_id: str) -> tuple[int, int]:
    """(num_watchlists, total_items) for the awareness block."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute("SELECT COUNT(*) FROM watchlists WHERE user_id = %s", (user_id,))
            (wl_count,) = await cur.fetchone()
            await cur.execute(
                """
                SELECT COUNT(*) FROM watchlist_items wi
                INNER JOIN watchlists w ON wi.watchlist_id = w.watchlist_id
                WHERE w.user_id = %s
                """,
                (user_id,),
            )
            (item_count,) = await cur.fetchone()
            return int(wl_count), int(item_count)


def serialize_watchlist(
    watchlists: list[dict[str, Any]],
    items_by_wl: dict[str, list[dict[str, Any]]],
) -> dict[str, Any]:
    out_watchlists: list[dict[str, Any]] = []
    for wl in watchlists:
        wl_id = str(wl["watchlist_id"])
        items = []
        for item in items_by_wl.get(wl_id, []):
            items.append(
                {
                    "symbol": item["symbol"],
                    "instrument_type": item["instrument_type"],
                    "exchange": item.get("exchange"),
                    "name": item.get("name"),
                    "notes": item.get("notes"),
                    "alert_settings": item.get("alert_settings") or {},
                }
            )
        out_watchlists.append(
            {
                "name": wl["name"],
                "description": wl.get("description"),
                "is_default": bool(wl.get("is_default")),
                "items": items,
            }
        )

    return stamp_version({
        "__version__": EMPTY_VERSION,
        "watchlists": out_watchlists,
    })


@dataclass
class WatchlistDiff:
    wl_inserts: list[dict[str, Any]] = field(default_factory=list)
    wl_updates: list[dict[str, Any]] = field(default_factory=list)
    wl_deletes: list[str] = field(default_factory=list)
    item_inserts: list[dict[str, Any]] = field(default_factory=list)  # carries watchlist_id
    item_updates: list[dict[str, Any]] = field(default_factory=list)
    item_deletes: list[str] = field(default_factory=list)

    def __bool__(self) -> bool:
        return any([
            self.wl_inserts, self.wl_updates, self.wl_deletes,
            self.item_inserts, self.item_updates, self.item_deletes,
        ])


def parse_watchlist(content: str) -> list[dict[str, Any]]:
    """The watchlists ``content`` holds, each with its ``items``, validated
    and normalized. Nothing here depends on the rows, so a save refuses bad
    content before reading any."""
    file = "watchlist.json"
    data = parse_json(content, file)
    if not isinstance(data, dict):
        raise UserDataValidationError("schema_error", file, "", "root must be a JSON object")

    watchlists_payload = data.get("watchlists")
    if not isinstance(watchlists_payload, list):
        raise UserDataValidationError("schema_error", file, "watchlists", "must be an array")

    parsed: list[dict[str, Any]] = []
    seen_wl_names: set[str] = set()
    default_seen = False

    for wl_idx, wl in enumerate(watchlists_payload):
        if not isinstance(wl, dict):
            raise UserDataValidationError("schema_error", file, f"watchlists[{wl_idx}]", "must be an object")

        reject_unknown_keys(
            wl, _WATCHLIST_ROW_KEYS, file=file, path=f"watchlists[{wl_idx}]",
        )

        name = require_nonempty_str(wl.get("name"), file=file, path=f"watchlists[{wl_idx}].name")
        check_max_len(
            name, _WATCHLIST_MAX_LEN["name"],
            file=file, path=f"watchlists[{wl_idx}].name",
        )
        if name in seen_wl_names:
            raise UserDataValidationError(
                "schema_error", file, f"watchlists[{wl_idx}].name",
                f"duplicate watchlist name {name!r} — names must be unique across the array.",
            )
        seen_wl_names.add(name)

        description = coerce_str(wl.get("description"), file, f"watchlists[{wl_idx}].description", required=False)
        is_default = bool(wl.get("is_default", False))
        if is_default:
            if default_seen:
                raise UserDataValidationError(
                    "schema_error", file, f"watchlists[{wl_idx}].is_default",
                    "only one watchlist may be marked is_default=true",
                )
            default_seen = True

        # Items
        items_payload = wl.get("items", [])
        if not isinstance(items_payload, list):
            raise UserDataValidationError("schema_error", file, f"watchlists[{wl_idx}].items", "must be an array")

        items: list[dict[str, Any]] = []
        seen_item_keys: set[tuple[str, str]] = set()
        for it_idx, item in enumerate(items_payload):
            if not isinstance(item, dict):
                raise UserDataValidationError(
                    "schema_error", file, f"watchlists[{wl_idx}].items[{it_idx}]", "must be an object",
                )
            reject_unknown_keys(
                item, _WATCHLIST_ITEM_KEYS,
                file=file, path=f"watchlists[{wl_idx}].items[{it_idx}]",
            )

            instrument_type = normalize_instrument_type(
                require_nonempty_str(
                    item.get("instrument_type"), file=file,
                    path=f"watchlists[{wl_idx}].items[{it_idx}].instrument_type",
                )
            )
            symbol = normalize_symbol(
                require_nonempty_str(
                    item.get("symbol"), file=file,
                    path=f"watchlists[{wl_idx}].items[{it_idx}].symbol",
                ),
                instrument_type,
            )

            dup_key = (symbol, instrument_type)
            if dup_key in seen_item_keys:
                raise UserDataValidationError(
                    "schema_error", file, f"watchlists[{wl_idx}].items[{it_idx}]",
                    f"duplicate item {dup_key!r} — same (symbol, instrument_type) "
                    f"already appears in watchlist {name!r}. Each item must be unique within a watchlist.",
                )
            seen_item_keys.add(dup_key)

            normalized = {
                "symbol": symbol,
                "instrument_type": instrument_type,
                "exchange": coerce_str(item.get("exchange"), file, f"watchlists[{wl_idx}].items[{it_idx}].exchange", required=False),
                "name": coerce_str(item.get("name"), file, f"watchlists[{wl_idx}].items[{it_idx}].name", required=False),
                "notes": coerce_str(item.get("notes"), file, f"watchlists[{wl_idx}].items[{it_idx}].notes", required=False),
                "alert_settings": item.get("alert_settings") or {},
            }

            for field_name, max_len in _WATCHLIST_ITEM_MAX_LEN.items():
                check_max_len(
                    normalized.get(field_name), max_len,
                    file=file, path=f"watchlists[{wl_idx}].items[{it_idx}].{field_name}",
                )
            items.append(normalized)

        parsed.append({"name": name, "description": description, "is_default": is_default, "items": items})
    return parsed


def diff_watchlist(
    watchlists: list[dict[str, Any]],
    current_watchlists: list[dict[str, Any]],
    current_items_by_wl: dict[str, list[dict[str, Any]]],
) -> WatchlistDiff:
    """What writing ``parse_watchlist``'s watchlists over the current DB
    state changes."""
    # Identity is the natural unique key; the agent never sees DB UUIDs.
    # Watchlist rename = recreate (delete old, insert new with fresh items),
    # since `name` is the only stable identity the agent has.
    wl_by_name: dict[str, dict[str, Any]] = {w["name"]: w for w in current_watchlists}

    diff = WatchlistDiff()
    seen_wl_ids: set[str] = set()

    for wl in watchlists:
        name, description, is_default = wl["name"], wl["description"], wl["is_default"]
        existing_wl = wl_by_name.get(name)
        current_items: list[dict[str, Any]] = (
            current_items_by_wl.get(str(existing_wl["watchlist_id"]), [])
            if existing_wl is not None
            else []
        )

        if existing_wl is None:
            new_id = str(uuid4())
            diff.wl_inserts.append(
                {"id": new_id, "name": name, "description": description, "is_default": is_default}
            )
            target_wl_id = new_id
            existing_items_by_key: dict[Any, dict[str, Any]] = {}
        else:
            target_wl_id = str(existing_wl["watchlist_id"])
            seen_wl_ids.add(target_wl_id)
            if (
                (existing_wl.get("description") or None) != (description or None)
                or bool(existing_wl.get("is_default")) != is_default
            ):
                diff.wl_updates.append(
                    {"id": target_wl_id, "name": name, "description": description, "is_default": is_default}
                )
            existing_items_by_key = {
                (it["symbol"], it["instrument_type"]): it for it in current_items
            }

        seen_item_ids: set[str] = set()
        for item in wl["items"]:
            normalized = {"watchlist_id": target_wl_id, **item}
            existing_item = existing_items_by_key.get((item["symbol"], item["instrument_type"]))
            if existing_item is None:
                diff.item_inserts.append(normalized)
            else:
                seen_item_ids.add(str(existing_item["watchlist_item_id"]))
                if _watchlist_item_differs(existing_item, normalized):
                    normalized["id"] = str(existing_item["watchlist_item_id"])
                    diff.item_updates.append(normalized)

        if existing_wl is not None:
            diff.item_deletes.extend(
                str(it["watchlist_item_id"]) for it in current_items
                if str(it["watchlist_item_id"]) not in seen_item_ids
            )

    diff.wl_deletes = [
        str(w["watchlist_id"]) for w in current_watchlists
        if str(w["watchlist_id"]) not in seen_wl_ids
    ]
    return diff


def _watchlist_item_differs(existing: dict[str, Any], proposed: dict[str, Any]) -> bool:
    for field_name in ("symbol", "instrument_type", "exchange", "name", "notes"):
        if (existing.get(field_name) or None) != (proposed.get(field_name) or None):
            return True
    if (existing.get("alert_settings") or {}) != (proposed.get("alert_settings") or {}):
        return True
    return False


async def write_watchlist_diff(cur: Any, diff: WatchlistDiff, user_id: str) -> None:
    """Issue the diff's statements on ``cur``, under the same lock and
    version check as ``write_portfolio_diff``, one batch per kind of change.

    The parse lets at most one watchlist be the default, so clearing the
    others once, before the batch that sets it, is what clearing them before
    each such row did.
    """
    if not diff:
        return

    # Item deletes first: explicit order even though watchlist deletes would
    # cascade through item rows.
    if diff.item_deletes:
        await cur.execute(
            "DELETE FROM watchlist_items WHERE user_id = %s "
            "AND watchlist_item_id = ANY(%s)",
            (user_id, diff.item_deletes),
        )

    if diff.wl_inserts:
        if any(wl.get("is_default") for wl in diff.wl_inserts):
            await cur.execute(
                "UPDATE watchlists SET is_default = FALSE, updated_at = NOW() "
                "WHERE user_id = %s AND is_default = TRUE",
                (user_id,),
            )
        await cur.executemany(
            """
            INSERT INTO watchlists (
                watchlist_id, user_id, name, description, is_default,
                display_order, created_at, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, 0, NOW(), NOW())
            """,
            [
                (wl["id"], user_id, wl["name"], wl.get("description"), bool(wl.get("is_default")))
                for wl in diff.wl_inserts
            ],
        )

    if diff.wl_updates:
        default = next((wl for wl in diff.wl_updates if wl.get("is_default")), None)
        if default is not None:
            await cur.execute(
                "UPDATE watchlists SET is_default = FALSE, updated_at = NOW() "
                "WHERE user_id = %s AND is_default = TRUE AND watchlist_id != %s",
                (user_id, default["id"]),
            )
        await cur.executemany(
            """
            UPDATE watchlists
            SET name = %s, description = %s, is_default = %s, updated_at = NOW()
            WHERE watchlist_id = %s AND user_id = %s
            """,
            [
                (
                    wl["name"], wl.get("description"), bool(wl.get("is_default")),
                    wl["id"], user_id,
                )
                for wl in diff.wl_updates
            ],
        )

    # Item inserts (honor agent-provided id if any, else generate)
    if diff.item_inserts:
        await cur.executemany(
            """
            INSERT INTO watchlist_items (
                watchlist_item_id, watchlist_id, user_id, symbol, instrument_type,
                exchange, name, notes, alert_settings, metadata,
                created_at, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW(), NOW())
            """,
            [
                (
                    item.get("id") or str(uuid4()),
                    item["watchlist_id"], user_id, item["symbol"], item["instrument_type"],
                    item.get("exchange"), item.get("name"), item.get("notes"),
                    Json(item.get("alert_settings") or {}),
                    Json({}),
                )
                for item in diff.item_inserts
            ],
        )

    if diff.item_updates:
        await cur.executemany(
            """
            UPDATE watchlist_items SET
                symbol = %s, instrument_type = %s, exchange = %s, name = %s,
                notes = %s, alert_settings = %s, updated_at = NOW()
            WHERE watchlist_item_id = %s AND user_id = %s
            """,
            [
                (
                    item["symbol"], item["instrument_type"], item.get("exchange"),
                    item.get("name"), item.get("notes"),
                    Json(item.get("alert_settings") or {}),
                    item["id"], user_id,
                )
                for item in diff.item_updates
            ],
        )

    # Watchlist deletes last (cascade removes any remaining items)
    if diff.wl_deletes:
        await cur.execute(
            "DELETE FROM watchlists WHERE user_id = %s "
            "AND watchlist_id = ANY(%s)",
            (user_id, diff.wl_deletes),
        )

    logger.info(
        "[user_data_io] applied watchlist diff user_id=%s wl_ins=%d wl_upd=%d wl_del=%d it_ins=%d it_upd=%d it_del=%d",
        user_id,
        len(diff.wl_inserts), len(diff.wl_updates), len(diff.wl_deletes),
        len(diff.item_inserts), len(diff.item_updates), len(diff.item_deletes),
    )
