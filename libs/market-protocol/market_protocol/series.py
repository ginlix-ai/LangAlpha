"""Rows to :class:`Series`, the one header builder every publisher shares,
and a served price moved between raw and adjusted.

Lineage is an argument, not a lookup: the publisher is the only party that
knows what its feed carries, so it declares ``price_treatment`` and ``tier``
at the call.
"""

from __future__ import annotations

import math
import time
from collections.abc import Callable
from datetime import date
from typing import Any, assert_never

from .calendars import get_calendar
from .enums import PriceTreatment, Tier, TradeStatus
from .models import InstrumentRef, OhlcvBar, Series, SeriesHeader, _trade_date
from .symbology import MINOR_UNIT_PLACES, display_decimals_for, to_major_units


# The widest timestamp an int64 reader can hold.
_MAX_TS_MS = 2**63 - 1


def served_display_unit(display_unit: str | None) -> str | None:
    """Wire ``display_unit`` for SERVED values: a minor unit is converted to its major unit, so cleared."""
    return None if display_unit in MINOR_UNIT_PLACES else display_unit


def served_display_decimals(ref: InstrumentRef) -> int:
    """Wire ``display_decimals`` for SERVED values, for any header built outside :func:`build_series`.

    A pence price keeps its own decimals once served in pounds: 54.32p is 0.5432.
    """
    places = MINOR_UNIT_PLACES.get(ref.display_unit or "", 0)
    return display_decimals_for(ref.price_currency, ref.asset_class) + places


def _time(row: dict[str, Any]) -> Any:
    return row["time"]


def _finite(value: Any) -> float | None:
    # A bool is a number to Python but never a price or a count.
    if value is None or isinstance(value, bool):
        return None
    try:
        out = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return out if math.isfinite(out) else None


def _count(value: Any) -> int | None:
    out = _finite(value)
    return int(out) if out is not None and out >= 0 and out.is_integer() else None


def _trade_status(value: Any) -> TradeStatus | None:
    try:
        return TradeStatus(value)
    except (TypeError, ValueError):
        return None


def _positive(value: Any) -> float | None:
    out = _finite(value)
    return out if out is not None and out > 0 else None


def _non_negative(value: Any) -> float | None:
    out = _finite(value)
    return out if out is not None and out >= 0 else None


def _basis_ratio(bar: OhlcvBar, header: SeriesHeader) -> float | None:
    """The ratio :class:`SeriesHeader` defines for *bar*'s prices.

    1.0 for a raw series; None when the bar's factor or the header's
    ``basis_factor`` is missing.
    """
    match header.price_treatment:
        case PriceTreatment.RAW:
            return 1.0
        case PriceTreatment.SPLIT_ADJUSTED:
            factor = bar.split_factor
        case PriceTreatment.DIVIDEND_ADJUSTED:
            factor = bar.adj_factor
        case _:
            assert_never(header.price_treatment)
    if factor is None or header.basis_factor is None:
        return None
    return factor / header.basis_factor


def adjusted_price(raw: float, bar: OhlcvBar, header: SeriesHeader) -> float | None:
    """A raw price of *bar* in *header*'s treatment.

    The price lands on the header's basis, the date its ``basis_factor`` is
    taken at, and on no other. None when a factor is missing; a raw series
    returns *raw* as it is.
    """
    ratio = _basis_ratio(bar, header)
    return None if ratio is None else raw * ratio


def raw_price(price: float, bar: OhlcvBar, header: SeriesHeader) -> float | None:
    """A price of *bar* in *header*'s treatment and basis, back to raw.

    The inverse of :func:`adjusted_price`. None when a factor is missing; a
    raw series returns *price* as it is.
    """
    ratio = _basis_ratio(bar, header)
    return None if ratio is None else price / ratio


def build_series(
    rows: list[dict[str, Any]],
    *,
    ref: InstrumentRef,
    schema: str,
    publisher: str,
    price_treatment: PriceTreatment,
    tier: Tier,
    ts_of: Callable[[dict[str, Any]], int] = _time,
    price_basis_date: str | None = None,
    basis_factor: float | None = None,
    trade_status_from: str | date | None = None,
) -> Series:
    """Canonical ``{time, open, high, low, close, volume}`` rows, with any optional :class:`OhlcvBar` field, to a Series.

    Rows carry prices and ``amount`` in the venue's quote unit (pence on XLON,
    shifted to pounds here per ``ref.display_unit``, with ``display_decimals``
    widened by the same two places) and ``ts_of`` returns the window open in Unix
    milliseconds. A row whose timestamp is missing, unreadable or out of
    range, or without a finite open, high, low and close, is dropped rather
    than charted as a zero or failing the batch; a repeated timestamp keeps
    its last row, the later revision of that window. An optional field with
    an unusable value (a factor that is not finite and positive, an amount
    that is not finite and non-negative, an unknown ``trade_status``) is left
    off its bar, and the bar is kept. ``trade_status`` is kept only when every
    bar has one and no row was dropped, so the builder never breaks the
    promise :class:`Series` describes. With *trade_status_from* (a ``date``
    or YYYY-MM-DD, a trade date on ``ref.calendar_id``; anything else raises
    ValueError) that rule covers the bars from the start of that trade date
    on, its overnight session included. A status on an earlier bar is left
    off it and the bar kept, as with any other unusable optional field, and a
    row dropped before it clears nothing. When the rule clears the statuses, the header leaves
    ``trade_status_from`` off too, since it would promise them. The builder
    sees only the rows it is given: a session the caller's rows lack is the
    caller's to notice. *price_basis_date* and
    *basis_factor* pass to the header of an adjusted series; a raw series
    carries no basis.
    """
    # A decimal shift, since binary division by 100 still leaves noise
    # (122.1 / 100 is 1.2209999999999999).
    places = MINOR_UNIT_PLACES.get(ref.display_unit or "", 0)
    # Where the trade date starts: its overnight open on the evening before
    # where it has one, so an intraday bar of that session counts as the date's.
    status_from: str | None = None
    status_from_ms = 0
    if trade_status_from is not None:
        day = _trade_date(trade_status_from)
        status_from = day.isoformat()
        status_from_ms = get_calendar(ref.calendar_id).trade_date_start_ms(day)
    fields_by_ts: dict[int, dict[str, Any]] = {}
    dropped = False
    for row in rows:
        try:
            raw = ts_of(row)
            # A bool is an int to Python, so int(True) would chart at 1 ms.
            ts = None if isinstance(raw, bool) else int(raw)
        except (KeyError, TypeError, ValueError, OverflowError):
            ts = None
        o, h, lo, c = (_finite(row.get(k)) for k in ("open", "high", "low", "close"))
        bad_ts = ts is None or not 0 < ts <= _MAX_TS_MS
        if bad_ts or None in (o, h, lo, c):
            # A row without a usable time may have been anywhere.
            dropped = dropped or bad_ts or ts >= status_from_ms
            continue
        vwap = _finite(row.get("vwap"))
        amount = _non_negative(row.get("amount"))
        is_final = row.get("is_final")
        fields_by_ts[ts] = dict(
            ts_event=ts,
            open=to_major_units(o, places),
            high=to_major_units(h, places),
            low=to_major_units(lo, places),
            close=to_major_units(c, places),
            # Volume counts shares or contracts, so a negative one is a sentinel, not data.
            volume=_non_negative(row.get("volume")),
            amount=to_major_units(amount, places) if amount is not None else None,
            vwap=to_major_units(vwap, places) if vwap is not None else None,
            trades=_count(row.get("trades")),
            # Only a real bool says the window closed; anything else reads as forming.
            is_final=is_final if isinstance(is_final, bool) else False,
            # Ratios, so the pence-to-pounds shift leaves them as they are.
            adj_factor=_positive(row.get("adj_factor")),
            split_factor=_positive(row.get("split_factor")),
            trade_status=_trade_status(row.get("trade_status")) if ts >= status_from_ms else None,
        )
    flagged = [f for ts, f in fields_by_ts.items() if ts >= status_from_ms]
    if dropped or any(f["trade_status"] is None for f in flagged):
        for fields in flagged:
            fields["trade_status"] = None
        status_from = None
    records = [OhlcvBar(**fields_by_ts[ts]) for ts in sorted(fields_by_ts)]
    # The header describes the prices as served: GBX rows leave here in GBP,
    # and a USD-quoted listing on a GBP venue serves USD.
    currency = ref.price_currency
    now_ms = int(time.time() * 1000)
    adjusted = price_treatment != PriceTreatment.RAW
    header = SeriesHeader(
        instrument_key=ref.instrument_key,
        schema_id=schema,
        price_treatment=price_treatment,
        publisher=publisher,
        tier=tier,
        price_currency=currency,
        display_decimals=served_display_decimals(ref),
        display_unit=served_display_unit(ref.display_unit),
        asof=now_ms,
        fetched_at=now_ms,
        watermark=records[-1].ts_event if records else None,
        price_basis_date=price_basis_date if adjusted else None,
        basis_factor=basis_factor if adjusted else None,
        trade_status_from=status_from,
    )
    return Series(header=header, records=records)
