"""Trading hours of the commodity codes FMP lists (``GCUSD``, ``ZCUSX``).

One Globex week does not fit them: corn stops at 14:20 New York and coffee
trades from 04:15 to 13:30, so on one calendar a shut market would read open
for hours. FMP dates and stamps all of them in New York, so these calendars run on
New York time; on Chicago's a daily bar stamped at New York midnight would file
under the day before. The seed registry names one of these ids per code.
"""

from __future__ import annotations

from datetime import date, timedelta
from types import MappingProxyType
from typing import Mapping, NamedTuple

FUTURES_TZ = "America/New_York"


class FuturesHours(NamedTuple):
    """One product's session, in minutes from New York midnight of its trade
    date; a negative one is on the evening before. ``days`` is the calendar
    whose sessions and early closes it keeps. ``sunday_open`` opens a Monday
    session, ``friday_close`` ends a Friday one, and ``holiday_open`` opens the
    day after a holiday whose evening the product sits out."""

    days: str
    open: int
    close: int
    break_start: int | None = None
    break_end: int | None = None
    sunday_open: int | None = None
    friday_close: int | None = None
    holiday_open: int | None = None

    def on(self, day: date, after_holiday: bool) -> FuturesHours:
        """These hours as *day* keeps them; *after_holiday* says the day before
        was a weekday with no session."""
        hours = self
        if self.sunday_open is not None and day.weekday() == 0:
            hours = hours._replace(open=self.sunday_open)
        if self.friday_close is not None and day.weekday() == 4:
            hours = hours._replace(close=self.friday_close)
        eve = day - timedelta(days=1)
        # A Monday holiday's evening trades as usual, unless it is one of these.
        skipped = eve.weekday() in (1, 2, 3) or (eve.month, eve.day) in ((12, 25), (1, 1))
        if self.holiday_open is not None and after_holiday and skipped:
            hours = hours._replace(open=self.holiday_open, break_start=None, break_end=None)
        return hours


def _at(hours: int, minutes: int = 0) -> int:
    return hours * 60 + minutes


# When each calendar's ordinary session ends; one that ends sooner is an early close.
FULL_CLOSE: Mapping[str, int] = MappingProxyType({"GLBX": _at(17), "XNYS": _at(16)})

# The exchanges' published hours, checked against FMP's five-minute bars for
# December 2026 and the holidays of the year before. Farm products and softs shut
# on the days New York does; metals, energy, rates and equity futures trade part
# of most of them. An early close follows ``days``, so on those few days energy,
# metals and softs may trade up to an hour and three quarters past the close here.
FUTURES_HOURS: Mapping[str, FuturesHours] = MappingProxyType({
    "FUT-GLOBEX": FuturesHours("GLBX", _at(-6), _at(17)),
    # ICE's Brent, which FMP carries through the hour Globex is shut.
    "FUT-BRENT": FuturesHours("GLBX", _at(-6), _at(18)),
    "FUT-DOLLAR": FuturesHours("GLBX", _at(-4), _at(17), sunday_open=_at(-6)),
    "FUT-MILK": FuturesHours("GLBX", _at(-6), _at(17), friday_close=_at(14, 55)),
    "FUT-GRAINS": FuturesHours("XNYS", _at(-4), _at(14, 20), _at(8, 45), _at(9, 30), holiday_open=_at(9, 30)),
    "FUT-RICE": FuturesHours("XNYS", _at(-4), _at(14, 20), _at(-2), _at(9, 30), holiday_open=_at(9, 30)),
    "FUT-LIVESTOCK": FuturesHours("XNYS", _at(9, 30), _at(14, 5)),
    "FUT-LUMBER": FuturesHours("XNYS", _at(10), _at(16)),
    "FUT-COFFEE": FuturesHours("XNYS", _at(4, 15), _at(13, 30)),
    "FUT-SUGAR": FuturesHours("XNYS", _at(3, 30), _at(13)),
    "FUT-COCOA": FuturesHours("XNYS", _at(4, 45), _at(13, 30)),
    "FUT-COTTON": FuturesHours("XNYS", _at(-3), _at(14, 20), holiday_open=_at(8)),
    "FUT-ORANGE": FuturesHours("XNYS", _at(8), _at(14)),
})
