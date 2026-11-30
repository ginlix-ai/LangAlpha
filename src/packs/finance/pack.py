"""What finance adds."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from src.packs import Pack, ServerPart

if TYPE_CHECKING:
    from fastapi import APIRouter

logger = logging.getLogger(__name__)


def _market_data_ws_router() -> APIRouter:
    """The real-time proxy where LangAlpha Data is set, else only its status.

    Without it the web app's check before it opens a socket still gets a
    clean 200 saying the feed is off, not a 404.
    """
    from src.config.settings import LANGALPHA_DATA_ENABLED

    if LANGALPHA_DATA_ENABLED:
        from src.server.app.market_data_ws import router

        logger.info("LangAlpha Data WS proxy enabled")
        return router

    from fastapi import APIRouter

    router = APIRouter()

    @router.get("/ws/v1/market-data/status")
    async def market_data_ws_status_disabled():
        return {"enabled": False}

    logger.info("LangAlpha Data WS proxy disabled (LANGALPHA_DATA_URL not set)")
    return router


def _server() -> ServerPart:
    from src.server.app.bars import router as bars_router
    from src.server.app.calendar import router as calendar_router
    from src.server.app.chart_annotations import router as chart_annotations_router
    from src.server.app.insights import router as insights_router
    from src.server.app.logos import LOGOS_PREFIX, router as logos_router
    from src.server.app.market_data import router as market_data_router
    from src.server.app.mcp_brokerages import router as mcp_brokerages_router
    from src.server.app.news import router as news_router
    from src.server.app.orders import router as orders_router
    from src.server.app.portfolio import router as portfolio_router
    from src.server.app.sec_proxy import router as sec_proxy_router
    from src.server.app.trading_permission import router as trading_permission_router
    from src.server.app.watchlist import router as watchlist_router

    return ServerPart(
        routers=(
            chart_annotations_router,  # /api/v1/workspaces/{id}/chart-annotations - Agent-drawn chart annotations
            market_data_router,  # /api/v1/market-data/* - Market data proxy
            logos_router,  # /api/v1/market-data/logos/{symbol} - Public logo relay
            bars_router,  # /api/v1/market-data/bars/* - Protocol-native progressive bars
            trading_permission_router,  # /api/v1/users/me/trading-permission - Order approval level
            watchlist_router,  # /api/v1/users/me/watchlist/* - Watchlist management
            portfolio_router,  # /api/v1/users/me/portfolio/* - Portfolio management
            news_router,  # /api/v1/news - News feed (general + ticker-filtered)
            calendar_router,  # /api/v1/calendar/* - Economic & earnings calendars
            sec_proxy_router,  # /api/v1/sec-proxy/* - SEC EDGAR document proxy
            insights_router,  # /api/v1/insights/* - AI market insights
            orders_router,  # /api/v1/orders/* - Order attempt ledger (read-only, user-scoped)
            mcp_brokerages_router,  # /api/v1/mcp/brokerages - Shipped brokerage connectors
            _market_data_ws_router(),  # /ws/v1/market-data/* - Real-time WS proxy, or its status alone
        ),
        # A ticker logo is an already compressed image whose ETag a browser
        # sends back to revalidate it, and a CDN that compresses it for the
        # browser weakens or drops that tag.
        gzip_exempt_prefixes=(f"{LOGOS_PREFIX}/",),
    )


PACK = Pack(name="finance", server=_server)
