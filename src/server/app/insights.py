"""API routes for AI market insights."""

import logging
from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, Query

from src.packs.finance.database import market_insight as market_insight_db
from src.packs.finance.insight_translation import in_language
from src.server.database.user import get_user
from src.server.dependencies.usage_limits import enforce_credit_limit
from src.server.models.market_insight import (
    MarketInsightDetailResponse,
    MarketInsightListResponse,
)
from src.server.services.insight_service import (
    DEFAULT_LOCALE,
    InsightAlreadyGeneratingError,
    InsightService,
)
from src.server.dependencies.principal import DataReadUserId
from src.server.utils.api import (
    CurrentUserId,
    handle_api_exceptions,
    raise_not_found,
)
from src.server.utils.locale import reader_locale

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1", tags=["Insights"])


# The language to answer in, from a client that knows what it is showing: an
# open page keeps its language after the account's changes on another device.
ShownLocale = Annotated[str | None, Query(alias="locale")]
AcceptLanguage = Annotated[str | None, Header()]


async def _reader_locale(
    shown: str | None, accept_language: str | None, user_id: str
) -> str | None:
    if locale := reader_locale(shown, None):
        return locale
    user = await get_user(user_id)
    return reader_locale((user or {}).get("locale"), accept_language)


async def _in_the_readers_language(
    rows: list[dict], shown: str | None, accept_language: str | None, user_id: str
) -> list[dict]:
    if not any(row.get("translations") for row in rows):
        return rows
    locale = await _reader_locale(shown, accept_language, user_id)
    return [in_language(row, locale) for row in rows]


@router.get("/insights/today", response_model=MarketInsightListResponse)
@handle_api_exceptions("get today's insights", logger)
async def get_todays_insights(
    user_id: DataReadUserId, shown: ShownLocale = None, accept_language: AcceptLanguage = None
):
    rows = await market_insight_db.get_todays_market_insights(user_id=user_id)
    rows = await _in_the_readers_language(rows, shown, accept_language, user_id)
    return {"insights": rows, "count": len(rows)}


@router.get(
    "/insights/{market_insight_id}",
    response_model=MarketInsightDetailResponse,
)
@handle_api_exceptions("get insight detail", logger)
async def get_insight_detail(
    market_insight_id: str,
    user_id: DataReadUserId,
    shown: ShownLocale = None,
    accept_language: AcceptLanguage = None,
):
    row = await market_insight_db.get_market_insight(market_insight_id)
    if not row:
        raise_not_found("Market Insight")

    # Ownership check: system insights (user_id IS NULL) are public,
    # per-user insights are private to the owner
    if row.get("user_id") is not None and str(row["user_id"]) != user_id:
        raise_not_found("Market Insight")

    return (await _in_the_readers_language([row], shown, accept_language, user_id))[0]


@router.post(
    "/insights/generate",
    response_model=MarketInsightDetailResponse,
    status_code=202,
)
@handle_api_exceptions("generate personalized insight", logger)
async def generate_personalized_insight(
    user_id: CurrentUserId, shown: ShownLocale = None, accept_language: AcceptLanguage = None
):
    """Request personalized insight generation, in the language the user reads
    the app in.

    Returns 202 immediately with the generating row.
    The actual agent work runs in the background.
    Poll GET /insights/{id} to check for completion.
    """
    await enforce_credit_limit(user_id)

    locale = await _reader_locale(shown, accept_language, user_id)
    service = InsightService.get_instance()

    try:
        result = await service.generate_for_user(user_id, locale or DEFAULT_LOCALE)
    except InsightAlreadyGeneratingError as e:
        if e.existing_insight.get("retry"):
            raise HTTPException(status_code=409, detail="Please try again")
        # Return the existing in-progress row so frontend can poll it
        return e.existing_insight

    if not result:
        raise HTTPException(
            status_code=500,
            detail="Insight generation failed",
        )

    return result
