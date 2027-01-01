"""
Utility functions for market data tools.

Provides helper functions for formatting, market session detection, and FMP client access.
"""

from typing import Optional, Tuple
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import math
import logging

from market_protocol.calendars import get_calendar
from market_protocol.enums import MarketPhase

logger = logging.getLogger(__name__)

# The session names tool text and the runtime-context market clock share, over
# the protocol's phases; any other phase (a holiday, the dark hour) is CLOSED.
SESSION_NAMES = {
    MarketPhase.OVERNIGHT: "OVERNIGHT",
    MarketPhase.PRE: "PRE_MARKET",
    MarketPhase.REGULAR: "REGULAR_HOURS",
    MarketPhase.POST: "AFTER_HOURS",
}

_US_EASTERN = ZoneInfo("America/New_York")


def get_market_session(now: Optional[datetime] = None) -> Tuple[str, datetime]:
    """The US session at ``now`` (default: the current moment), off the XNYS calendar.

    Returns ``(session_name, et_time)``: one of ``SESSION_NAMES`` or ``"CLOSED"``,
    and ``now`` in Eastern Time.
    """
    now_et = (now or datetime.now(timezone.utc)).astimezone(_US_EASTERN)
    return SESSION_NAMES.get(get_calendar("XNYS").phase_at(now_et), "CLOSED"), now_et


def finite_or_none(value) -> Optional[float]:
    """Return value if it's a finite number, else None (NaN/Inf/non-numeric)."""
    return value if isinstance(value, (int, float)) and math.isfinite(value) else None


def format_percentage(value: Optional[float]) -> str:
    """
    Format a percentage with its sign.

    Args:
        value: Value in percent (e.g., 5.23 for 5.23%)

    Returns:
        Formatted percentage string (e.g., "+5.23%", "-2.15%")
    """
    if value is None:
        return "N/A"
    if isinstance(value, (int, float)):
        # Non-finite (NaN/Inf) renders as "+nan%" otherwise — treat as missing.
        return f"{value:+.2f}%" if math.isfinite(value) else "N/A"
    return str(value)
