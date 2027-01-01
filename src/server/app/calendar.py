"""Calendar endpoints — economic releases and earnings announcements."""

from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import Optional

from fastapi import APIRouter, HTTPException, Query

from src.data_client.fmp.fmp_client import FMPClient
from src.server.models.calendar import (
    EarningsCalendarResponse,
    EarningsEvent,
    EconomicCalendarResponse,
    EconomicEvent,
)
from src.server.services.cache.earnings_cache_service import EarningsCacheService
from src.server.dependencies.principal import DataReadUserId
from src.server.utils.api import upstream_failure
from src.utils.refusals import refused

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/calendar", tags=["Calendar"])

_earnings_cache = EarningsCacheService()

# The dashboard's calendar asks for at most a month; a quarter leaves room for
# an app's wider view while keeping each range one cache entry of bounded size.
_MAX_RANGE_DAYS = 92


def _default_dates(
    from_date: Optional[str],
    to_date: Optional[str],
    *,
    route: str = "/api/v1/calendar",
    user_id: Optional[str] = None,
) -> tuple[str, str]:
    """Fill in missing dates with today and the week after the start; a date given
    must be an ISO day, and the range must not end before it starts or span
    more than _MAX_RANGE_DAYS days."""
    try:
        first = date.fromisoformat(from_date) if from_date else date.today()
        last = date.fromisoformat(to_date) if to_date else first + timedelta(days=7)
    except (ValueError, OverflowError):
        raise HTTPException(status_code=422, detail="from and to must be YYYY-MM-DD") from None
    from_date, to_date = first.isoformat(), last.isoformat()
    if first > last:
        raise HTTPException(status_code=422, detail="from is after to")
    if (last - first).days + 1 > _MAX_RANGE_DAYS:
        refused(
            logger, "calendar.range_cap",
            "%s refused a %d-day range for user %s: the cap is %d days",
            route, (last - first).days + 1, user_id, _MAX_RANGE_DAYS, key=user_id,
        )
        raise HTTPException(
            status_code=422, detail=f"The range spans at most {_MAX_RANGE_DAYS} days"
        )
    return from_date, to_date


@router.get("/economic", response_model=EconomicCalendarResponse)
async def get_economic_calendar(
    user_id: DataReadUserId,
    from_date: Optional[str] = Query(
        None, alias="from", description="Start date (YYYY-MM-DD). Defaults to today."
    ),
    to_date: Optional[str] = Query(
        None, alias="to", description="End date (YYYY-MM-DD). Defaults to 7 days after from."
    ),
) -> EconomicCalendarResponse:
    """Get upcoming and past economic data releases (GDP, CPI, etc.)."""
    from_date, to_date = _default_dates(
        from_date, to_date, route="/api/v1/calendar/economic", user_id=user_id
    )

    try:
        fmp_client = FMPClient(shared_connections=True)
    except (ValueError, ImportError):
        # FMP unavailable — no fallback for economic calendar
        return EconomicCalendarResponse(data=[], count=0)

    try:
        try:
            raw = await fmp_client.get_economic_calendar(
                from_date=from_date, to_date=to_date
            )
            events = [EconomicEvent(**item) for item in (raw or [])]
            return EconomicCalendarResponse(data=events, count=len(events))
        finally:
            await fmp_client.close()

    except HTTPException:
        raise
    except Exception as e:
        logger.error("Error fetching economic calendar: %s", e)
        raise upstream_failure("the economic calendar")


@router.get("/earnings", response_model=EarningsCalendarResponse)
async def get_earnings_calendar(
    user_id: DataReadUserId,
    from_date: Optional[str] = Query(
        None, alias="from", description="Start date (YYYY-MM-DD). Defaults to today."
    ),
    to_date: Optional[str] = Query(
        None, alias="to", description="End date (YYYY-MM-DD). Defaults to 7 days after from."
    ),
) -> EarningsCalendarResponse:
    """Get upcoming and past earnings announcements with EPS and revenue data."""
    from_date, to_date = _default_dates(
        from_date, to_date, route="/api/v1/calendar/earnings", user_id=user_id
    )

    # Check cache
    cached = await _earnings_cache.get(from_date, to_date)
    if cached is not None:
        events = [EarningsEvent(**item) for item in cached]
        return EarningsCalendarResponse(data=events, count=len(events))

    try:
        fmp_client = FMPClient(shared_connections=True)
    except (ValueError, ImportError):
        # FMP unavailable — no fallback for earnings calendar
        return EarningsCalendarResponse(data=[], count=0)

    try:
        try:
            raw = await fmp_client.get_earnings_calendar_by_date(
                from_date=from_date, to_date=to_date
            )
            items = raw or []
            events = [EarningsEvent(**item) for item in items]

            # Populate cache; a cut read is served but not kept
            if not getattr(raw, "truncated", False):
                await _earnings_cache.set(items, from_date, to_date)

            return EarningsCalendarResponse(data=events, count=len(events))
        finally:
            await fmp_client.close()

    except HTTPException:
        raise
    except Exception as e:
        logger.error("Error fetching earnings calendar: %s", e)
        raise upstream_failure("the earnings calendar")
