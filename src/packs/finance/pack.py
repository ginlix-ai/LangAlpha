"""What finance adds."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

from chartkit.protocol import CHART_VIEWS_ENV, OUTBOX_KIND

from src.packs import HttpPart, Pack, ServerPart, TurnIds
from src.packs.finance.agent import AGENT

if TYPE_CHECKING:
    from fastapi import APIRouter

    from collections.abc import Mapping, Sequence

    from src.server.models.automation import PriceTriggerConfig
    from src.server.pack_api.alerts import OutboxAlert
    from src.server.pack_api.anchors import AnchorRenderer
    from src.server.pack_api.chat import ChatTurnContext
    from src.server.pack_api.commands import CommandOutboxTaker
    from src.server.pack_api.connectors import (
        ApprovalScheme,
        ConnectorFamily,
        Curation,
        GovernedFrame,
        Group,
        Level,
        Preset,
    )
    from src.server.pack_api.home_fold import PackFold
    from src.server.pack_api.mcp import ResolvedMCP
    from src.server.pack_api.user_data import UserData
    from src.server.pack_api.wakeup_kinds import WakeupKind
    from src.server.services.egress.order_ledger import OrderAttemptLedger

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


def _check_routing_ruleset() -> None:
    """A routing ruleset under a renamed provider stops the boot, rather than
    failing the first uncached market-data read."""
    from src.data_client.registry import read_routing_ruleset

    read_routing_ruleset()


def _register_outbox_executors() -> None:
    from src.server.services.market_targets import delivery

    delivery.register_outbox_executors()


@asynccontextmanager
async def _logo_client() -> AsyncIterator[None]:
    """Nothing to start: the client opens at the first logo. First in the
    list, so it closes once everything that could draw one has stopped."""
    try:
        yield
    finally:
        try:
            from src.data_client.langalpha_data.logos import close_logo_client

            await close_logo_client()
        except Exception as e:
            logger.warning(f"Error closing logo HTTP client: {e}")


@asynccontextmanager
async def _market_data_feeds() -> AsyncIterator[None]:
    """The shared upstream sockets to LangAlpha Data."""
    try:
        from src.server.services.market_data_feed import (
            DEFAULT_WS_FEEDS,
            MarketDataFeed,
        )

        for market, interval, tier in DEFAULT_WS_FEEDS:
            await MarketDataFeed.get_instance(market, interval, tier).start()
        logger.info("MarketDataFeed instances started")
    except Exception as e:
        logger.warning(f"Failed to start MarketDataFeed: {e}")
    try:
        yield
    finally:
        try:
            from src.server.services.market_data_feed import MarketDataFeed

            for feed in MarketDataFeed.all_instances():
                await feed.stop()
        except Exception as e:
            logger.warning(f"Error shutting down MarketDataFeed: {e}")


@asynccontextmanager
async def _price_monitor() -> AsyncIterator[None]:
    """Price conditions: the triggers of price automations and price wakeups."""
    try:
        from src.server.services.price_monitor import PriceMonitorService

        await PriceMonitorService.get_instance().start()
        logger.info("PriceMonitorService started")
    except Exception as e:
        logger.warning(f"Failed to start PriceMonitorService: {e}")
        logger.warning("Price-triggered automations will not run")
    try:
        yield
    finally:
        try:
            from src.server.services.price_monitor import PriceMonitorService

            await PriceMonitorService.get_instance().stop()
        except Exception as e:
            logger.warning(f"Error shutting down PriceMonitorService: {e}")


@asynccontextmanager
async def _market_insights() -> AsyncIterator[None]:
    """Market news gathered on a schedule."""
    try:
        from src.server.services.insight_service import InsightService

        await InsightService.get_instance().start()
    except Exception as e:
        logger.warning(f"Failed to start MarketInsightService: {e}")
    try:
        yield
    finally:
        try:
            from src.server.services.insight_service import InsightService

            await InsightService.get_instance().shutdown()
        except Exception as e:
            logger.warning(f"Error shutting down MarketInsightService: {e}")


@asynccontextmanager
async def _news_refresh() -> AsyncIterator[None]:
    """The global news feeds, polled so a reader finds them warm."""
    try:
        from src.server.services.news_refresh_service import NewsRefreshService

        await NewsRefreshService.get_instance().start()
    except Exception as e:
        logger.warning(f"Failed to start NewsRefreshService: {e}")
    try:
        yield
    finally:
        try:
            from src.server.services.news_refresh_service import NewsRefreshService

            await NewsRefreshService.get_instance().stop()
        except Exception as e:
            logger.warning(f"Error shutting down NewsRefreshService: {e}")


@asynccontextmanager
async def _order_reconciler() -> AsyncIterator[None]:
    """Asks each brokerage what became of an open order."""
    try:
        from src.server.services.orders import OrderReconciler

        OrderReconciler.get_instance().start()
    except Exception as e:
        logger.warning(f"Failed to start OrderReconciler: {e}")
    try:
        yield
    finally:
        try:
            from src.server.services.orders import OrderReconciler

            await OrderReconciler.get_instance().stop()
        except Exception as e:
            logger.warning(f"Error shutting down OrderReconciler: {e}")


@asynccontextmanager
async def _brokerage_marks() -> AsyncIterator[None]:
    """The shipped brokers' logos, fetched at startup rather than in front of
    the first person to open a page that draws one.

    In the background, since a vendor's site can take seconds and nothing at
    startup waits on a logo. Last in the list, so it is cancelled first, and
    awaited: a warm-up stopped midway releases its lock while Redis is still
    open, where a lock left to expire skips the warm-up of a quick restart.
    """
    from src.config.settings import is_brokerage_marks_warm_on_startup_enabled

    if not is_brokerage_marks_warm_on_startup_enabled():
        yield
        return

    from src.server.services.brand_icons import warm_marks
    from src.server.services.brokerages import BROKERAGES

    warmup = asyncio.create_task(
        warm_marks(b.mark_sources for b in BROKERAGES),
        name="warm-brokerage-marks",
    )
    try:
        yield
    finally:
        warmup.cancel()
        await asyncio.gather(warmup, return_exceptions=True)


def _http() -> HttpPart:
    from src.packs.finance.market_layouts import router as market_layouts_router
    from src.packs.finance.order_rationale_api import router as order_rationale_router
    from src.packs.finance.trading_plan_api import router as trading_plans_router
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
    from src.server.app.thread_market_watch import router as thread_market_watch_router
    from src.server.app.trading_permission import router as trading_permission_router
    from src.server.app.watchlist import router as watchlist_router

    return HttpPart(
        routers=(
            market_layouts_router,
            chart_annotations_router,  # /api/v1/workspaces/{id}/chart-annotations - Agent-drawn chart annotations
            market_data_router,  # /api/v1/market-data/* - Market data proxy
            logos_router,  # /api/v1/market-data/logos/{symbol} - Public logo relay
            bars_router,  # /api/v1/market-data/bars/* - Protocol-native progressive bars
            trading_permission_router,  # /api/v1/users/me/trading-permission - Order approval level
            trading_plans_router,  # /api/v1/users/me/trading-plans/* - Orders approved ahead
            order_rationale_router,  # files an order or a plan rested on, and /users/me/past-orders for the agent
            watchlist_router,  # /api/v1/users/me/watchlist/* - Watchlist management
            thread_market_watch_router,  # /api/v1/threads/{id}/market-watch* - A thread's market watch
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


def order_ledger_for_turn(
    *,
    user_id: str | None,
    workspace_id: str,
    thread_id: str,
    run_id: str,
    turn_index: int,
    runs_in: str | None = None,
) -> OrderAttemptLedger | None:
    """The ledger a turn's orders are written to, None without a user.

    It carries ids only, because every transition it makes is a guarded
    statement against the row: the worker that ends up holding the tool call
    is never assumed to be the one that proposed it.
    """
    from src.server.services.egress.order_ledger import OrderAttemptLedger

    if not user_id:
        return None
    return OrderAttemptLedger(
        user_id=user_id,
        workspace_id=workspace_id,
        thread_id=thread_id,
        run_id=run_id,
        turn_index=turn_index,
        runs_in=runs_in,
    )


def _turn_inputs(ids: TurnIds) -> Any:
    """The ledger the turn's orders are written to, None without a user."""
    return order_ledger_for_turn(
        user_id=ids.user_id,
        workspace_id=ids.workspace_id,
        thread_id=ids.thread_id,
        run_id=ids.run_id,
        turn_index=ids.turn_index,
        runs_in=ids.runs_in,
    )


class _OrderApprovals:
    """Whether an order stops for the user: their trading permission, and
    each connection's switch per order mode
    (``src.server.services.trading_permission``).

    Built with the registry, whatever runs, so each answer loads what it
    reads only when asked.
    """

    @property
    def modes(self) -> tuple[str, ...]:
        from src.server.services.trading_permission import ORDER_MODES

        return ORDER_MODES

    def level_of(self, row: Mapping[str, object] | None) -> Level:
        from src.server.services.trading_permission import level_of

        return level_of(row)

    def approval_map(self, stored: object, level: Level) -> dict[str, bool]:
        from src.server.services.trading_permission import order_approval_map

        return order_approval_map(stored, level)  # type: ignore[arg-type]

    def preapproval_modes(self, stored: object, level: Level) -> frozenset[str]:
        from src.server.services.trading_permission import plan_modes

        return plan_modes(stored, level)  # type: ignore[arg-type]

    def refusal(self, changes: Mapping[str, bool], level: Level) -> str | None:
        from src.server.services.trading_permission import order_approval_refusal

        return order_approval_refusal(changes, level)  # type: ignore[arg-type]

    def to_store(self, stored: object, changes: Mapping[str, bool]) -> dict[str, bool]:
        from src.server.services.trading_permission import order_approval_to_store

        return order_approval_to_store(stored, changes)


class _Brokerages:
    """Brokerages: connectors whose orders finance authorises, known by host."""

    name = "brokerage"
    # ``src.server.services.policy.TRADING``, spelled out: a server without
    # finance builds this family too, and reads nothing that governs it.
    policy_rule = "trading"

    def __init__(self) -> None:
        from src.server.services.brokerages import brokerage_for_url

        self._for_url = brokerage_for_url
        self.approvals: ApprovalScheme = _OrderApprovals()

    def member_for_url(self, url: str | None) -> str | None:
        brokerage = self._for_url(url)
        return brokerage.name if brokerage is not None else None

    def presets(self) -> Mapping[str, Preset]:
        from src.server.services.brokerages import BROKERAGES
        from src.server.pack_api.connectors import Preset

        return {
            b.name: Preset(
                name=b.name,
                label=b.label,
                url=b.url,
                description=b.description,
                exclusive_connection=b.exclusive_connection,
            )
            for b in BROKERAGES
        }

    # Read only while finance runs, so these may load the capability map.
    def groups(self) -> tuple[Group, ...]:
        from src.server.services.brokerage_capabilities import FAMILY_GROUPS

        return FAMILY_GROUPS

    def curation(self, member: str) -> Curation | None:
        from src.server.services.brokerage_capabilities import curation

        return curation(member)

    async def authorize_frame(
        self,
        member: str,
        *,
        tool: str,
        arguments: Mapping[str, Any],
        user_id: str,
        headers: Mapping[str, str] | None,
    ) -> GovernedFrame | None:
        from src.packs.finance.order_frames import authorize_order_frame

        return await authorize_order_frame(
            member, tool=tool, arguments=arguments, user_id=user_id, headers=headers
        )


def _wakeup_handlers() -> Mapping[str, WakeupKind]:
    # A server without finance calls this too, so its price and order rows
    # still list and cancel; the handlers load finance's code only when used.
    from src.packs.finance.wakeups.kinds import handlers

    return handlers()


def _outbox_alerts() -> Mapping[str, OutboxAlert]:
    # A server without finance calls this too, so the notices its price
    # targets left keep an alert's lifecycle; the offer and the stamp load
    # finance's code only when a turn takes one in.
    from src.packs.finance.alerts import alerts

    return alerts()


def _connector_families() -> tuple[ConnectorFamily, ...]:
    # A server without finance calls this too, to refuse a brokerage's host,
    # so it reads the hosts and nothing that governs them.
    return (_Brokerages(),)


async def _refuse_plans(where: str, params: tuple, reason: str, *, conn: Any = None) -> None:
    from src.packs.finance.database.trading_plans import refuse_proposed_plans

    await refuse_proposed_plans(where, params, reason, conn=conn)


class _OrdersInFlight:
    """Orders and trading plans still waiting on a verdict or a call, refused when what they
    hang off is taken away: nothing would settle them after. Each refusal
    runs on the connection it is handed, so the server's rollback undoes it."""

    async def thread_deleted(self, thread_id: str, *, conn: Any) -> None:
        from src.packs.finance.database.order_attempts import refuse_attempts_on_thread_delete

        await refuse_attempts_on_thread_delete(thread_id, conn=conn)
        await _refuse_plans("p.thread_id = %s", (thread_id,), "thread_deleted", conn=conn)

    async def turns_cut(self, thread_id: str, from_turn: int, *, conn: Any) -> None:
        from src.packs.finance.database.order_attempts import refuse_attempts_on_fork

        await refuse_attempts_on_fork(thread_id, from_turn, conn=conn)
        await _refuse_plans(
            "p.conversation_response_id IN ("
            "SELECT conversation_response_id FROM conversation_responses "
            "WHERE conversation_thread_id = %s AND turn_index >= %s)",
            (thread_id, from_turn),
            "turn_replaced",
            conn=conn,
        )

    async def connection_changed(self, user_id: str, server: str, *, conn: Any) -> None:
        # Another brokerage login may now be behind the same row.
        from src.packs.finance.database.order_attempts import (
            refuse_attempts_on_connection_change,
        )

        await refuse_attempts_on_connection_change(user_id, server, conn=conn)

    async def approval_turned_on(
        self, user_id: str, modes: Sequence[str], *, server: str | None, conn: Any
    ) -> None:
        from src.packs.finance.database.order_attempts import refuse_unasked_attempts

        await refuse_unasked_attempts(user_id, modes, server=server, conn=conn)

    async def call_cut_off(self, user_id: str, message_id: str, tool_call_id: str) -> None:
        from src.packs.finance.database.order_reconciliation import refuse_cut_off_proposal

        await refuse_cut_off_proposal(user_id, message_id, tool_call_id)
        await _refuse_plans(
            "p.user_id = %s AND p.message_id = %s AND p.tool_call_id = %s",
            (user_id, message_id, tool_call_id),
            "never_decided",
        )

    async def awaits_app_answer(self, thread_id: str) -> bool:
        # An answer to a pending order or trading plan decides it, so only a
        # session gives one.
        from src.packs.finance.database.order_attempts import thread_awaits_order
        from src.packs.finance.database.trading_plans import thread_awaits_plan

        return await thread_awaits_order(thread_id) or await thread_awaits_plan(thread_id)


def _turn_profile(resolved: ResolvedMCP) -> Mapping[str, Any]:
    """The trading rule, read off the binding plans that stamp each order
    tool's approval, so the two cannot disagree."""
    from src.server.services.trading_rule import profile_keys, trading_rule

    return profile_keys(trading_rule(resolved))


async def _settings_changed(changed: frozenset[str]) -> None:
    """Providers chosen and clients built before the data key changed hold
    the old one."""
    from src.server.services.setup_settings.catalog import FMP_KEY

    if FMP_KEY not in changed:
        return
    from src.data_client.fmp import replace_fmp_client
    from src.data_client.registry import reset_data_providers

    # The client first: a chain built between the two holds the old one, and
    # the reset drops that chain.
    await replace_fmp_client()
    await reset_data_providers()


def _automation_text(trigger_type: str, trigger_config: Any) -> str | None:
    """A price automation is named with the feed it is watched on, so a
    symbol read as a US stock doesn't pass for the crypto or foreign listing
    meant."""
    from pydantic import ValidationError

    from src.server.models.automation import PriceTriggerConfig

    if trigger_type != "price":
        return None
    try:
        config = PriceTriggerConfig(**(trigger_config or {}))
    except (ValidationError, TypeError):
        return ""
    return f"watching {config.symbol} as {_watched_as(config)}"


def _automation_saved(trigger_type: str, trigger_config: Any) -> Any:
    from src.packs.finance.automation_levels import saved

    return saved(trigger_config)


def _automation_shown(trigger_type: str, trigger_config: Any) -> Any:
    from src.packs.finance.automation_levels import shown

    return shown(trigger_config)


def _watched_as(config: PriceTriggerConfig) -> str:
    """``a CN stock``, ``an HK index``: the market is the monitor's own reading."""
    from src.server.models.automation import MarketType
    from src.server.services.price_monitor import watched_market

    kind = "index" if config.market == MarketType.INDEX else "stock"
    market = watched_market(config.symbol, config.market) or "other"
    if market == "futures":
        return "a commodity future"
    if market == "other":
        return f"{'an' if kind == 'index' else 'a'} {kind} on an unknown venue"
    label = market.upper()
    # The article follows the first letter's spoken name: an HK, a US.
    return f"{'an' if label[0] in 'AEFHILMNORSX' else 'a'} {label} {kind}"


def _thread_cache_keys(thread_id: str) -> tuple[str, ...]:
    """The thread's market-watch list."""
    from src.packs.finance.watch_list import watch_key

    return (watch_key(thread_id),)


def _command_outbox() -> Mapping[str, CommandOutboxTaker]:
    """The chart layers a handed-off command's code drew, stored with its end."""
    from src.packs.finance.command_outbox import ChartLayerOutbox

    return {OUTBOX_KIND: ChartLayerOutbox()}


def _comment_anchors() -> Mapping[str, AnchorRenderer]:
    """A comment on a chart, by the marks it picked."""
    from src.packs.finance.comment_anchors import RENDERERS

    return RENDERERS


def _chat_context(request: Any) -> ChatTurnContext | None:
    """The chart selections a message carries, and the charts on screen."""
    from src.packs.finance.chat_context import read

    return read(request)


def _user_data() -> UserData:
    """Watchlists and holdings."""
    from src.packs.finance.user_data import FinanceUserData

    return FinanceUserData()


async def _mcp_row_fields(cur: Any, user_id: str) -> Mapping[str, Any]:
    """The owner's trading permission, which an order off any of their
    connections is judged under."""
    from src.packs.finance.database.trading_permission import catalog_fields

    return await catalog_fields(cur, user_id)


def _home_fold() -> PackFold:
    """Chart layers follow a former Home into Home; order attempts stay."""
    from src.packs.finance.database.home_fold import FOLD

    return FOLD


async def _stop_price_monitor() -> None:
    from src.server.services.price_monitor import PriceMonitorService

    await PriceMonitorService.get_instance().stop()


PACK = Pack(
    name="finance",
    agent=AGENT,
    server=ServerPart(
        http=_http,
        boot_checks=(_check_routing_ruleset,),
        outbox_executors=(_register_outbox_executors,),
        services=(
            _logo_client,
            _market_data_feeds,
            _price_monitor,
            _market_insights,
            _news_refresh,
            _order_reconciler,
            _brokerage_marks,
        ),
        # Price conditions fire automations and wakeups.
        turn_starters=(("PriceMonitorService", _stop_price_monitor),),
        turn_inputs=_turn_inputs,
        # The price monitor fires price wakeups and price automations, the
        # order reconciler order wakeups.
        wakeup_kinds=("price", "order"),
        wakeup_handlers=_wakeup_handlers,
        automation_triggers=("price",),
        connector_families=_connector_families,
        outbox_alerts=_outbox_alerts,
        pending_work=_OrdersInFlight,
        turn_profile=_turn_profile,
        # ``order_governance.RECEIPT_KEY``, spelled out so the pack loads
        # without it: the order receipt names the owner's brokerage account, and
        # ``trading_plan_gate.PLAN_KEY``, a plan's limits and account.
        private_artifact_keys=("order_receipt", "trading_plan"),
        # ``trading_plan_gate.PROPOSE``: its arguments can name the account too.
        private_tools=("propose_trading_plan",),
        settings_changed=_settings_changed,
        automation_text=_automation_text,
        automation_saved=_automation_saved,
        automation_shown=_automation_shown,
        thread_cache_keys=_thread_cache_keys,
        command_outbox=_command_outbox,
        comment_anchors=_comment_anchors,
        chat_context=_chat_context,
        # The query row's ``chart_selections``, spelled out so the pack loads
        # without it.
        chat_context_keys=("chart_selections", CHART_VIEWS_ENV, "LANGALPHA_MARKET_LAYOUTS"),
        user_data=_user_data,
        # ``profile_files.PORTFOLIO_FILE`` and ``WATCHLIST_FILE``, spelled out
        # so the pack loads without them.
        profile_files=("portfolio.json", "watchlist.json"),
        mcp_row_fields=_mcp_row_fields,
        home_fold=_home_fold,
        # Created by its own chain, ``migrations/versions``.
        tables=(
            "finance_market_layouts",
            "order_attempts",
            "watchlists",
            "watchlist_items",
            "market_watch_targets",
            "user_portfolios",
            "market_insights",
            "chart_annotations",
            "trading_permissions",
            "trading_permission_events",
            "trading_plans",
        ),
    ),
)
