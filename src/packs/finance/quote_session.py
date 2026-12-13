"""How a quote row reads against its venue's session: the session it names,
and which close its print moves from before the open.

Some time after the close the vendor rolls a row to the next trade date,
listing by listing: its previous close becomes the session that just ended,
and it has no regular-session figures of its own yet. Its ``regular_close``
is then no close at all: producers fill it from the row's session price,
which on a row that has traded overnight is the night's own print. So the
roll is read from the fields a rolled row lacks, never from that one.
"""

from __future__ import annotations

import math
import numbers
from datetime import datetime
from typing import Any, NamedTuple, Optional

from market_protocol.enums import PRE_OPEN_PHASES, MarketPhase

from src.data_client.normalize import change_from
from .market_hours import ET, is_pre_market_print


def _number(value: Any) -> Optional[float]:
    if isinstance(value, bool) or not isinstance(value, numbers.Real):
        return None
    value = float(value)
    return value if math.isfinite(value) else None


def _positive(value: Any) -> Optional[float]:
    value = _number(value)
    return value if value is not None and value > 0 else None


class PreOpenBase(NamedTuple):
    """A row read before the open: whether it has rolled, and the last official close."""

    rolled: bool
    close: Optional[float]


def pre_open_base(snap: dict[str, Any], phase: Optional[MarketPhase]) -> Optional[PreOpenBase]:
    """The row's roll and last official close in a pre-open *phase*; None in any other.

    A row is unrolled when it quotes the regular session alone
    (``regular_only``), comes from Yahoo (which never rolls), or still carries the day's
    ``regular_trading_change``. A row that names no ``regular_close`` field
    comes from a provider that does not roll, so it is unrolled too. Any
    other row has rolled. The last official close is a rolled row's previous
    close; an unrolled row's regular close, else its previous close plus the
    day's change, else a regular-only row's own price. None where the row
    gives none of these.
    """
    if phase not in PRE_OPEN_PHASES:
        return None
    previous = _positive(snap.get("previous_close"))
    regular_only = snap.get("regular_only") is True
    change = _number(snap.get("regular_trading_change"))
    # Yahoo pairs the trade with an explicit regular close even when it
    # lacks the older close needed to compute the regular day's change.
    unrolled = regular_only or change is not None or snap.get("source") == "yfinance"
    if "regular_close" in snap and not unrolled:
        return PreOpenBase(True, previous)
    close = _positive(snap.get("regular_close"))
    if close is None and previous is not None and change is not None:
        close = _positive(previous + change)
    if close is None and regular_only:
        close = _positive(snap.get("price"))
    return PreOpenBase(False, close)


class PreMarketMove(NamedTuple):
    price: float
    close: float
    change: float
    percent: float
    rolled: bool


def pre_market_move(snap: dict[str, Any], now: datetime | None = None) -> PreMarketMove | None:
    """A trade this morning moves from the last official close even on a delayed feed."""
    if snap.get("market_status") != "early_trading":
        return None
    price = _positive(snap.get("last_trade_price"))
    stamp = _number(snap.get("last_trade_at"))
    if price is None or stamp is None or not is_pre_market_print(int(stamp), now or datetime.now(ET)):
        return None
    base = pre_open_base(snap, MarketPhase.PRE)
    if base is None or base.close is None:
        return None
    change, pct = change_from(price, base.close)
    if change is None or pct is None:
        return None
    return PreMarketMove(price, base.close, change, pct, base.rolled)


# The ``market_status`` of a row read while its venue trades overnight.
OVERNIGHT_STATUS = "overnight_trading"


def session_status(snap: dict[str, Any], phase: Optional[MarketPhase]) -> Optional[str]:
    """The row's ``market_status``, named overnight while its listing's *phase* is.

    A vendor may or may not name the overnight session, and a row cached
    before 21:00 New York still names the evening's, so the phase decides.
    *phase* is the listing's own clock's: an index's never reads overnight.
    A ``regular_only`` row quotes no overnight trade and keeps its own.
    """
    if phase is MarketPhase.OVERNIGHT and snap.get("regular_only") is not True:
        return OVERNIGHT_STATUS
    return snap.get("market_status")
