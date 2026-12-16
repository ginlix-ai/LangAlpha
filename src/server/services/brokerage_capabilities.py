"""The capability groups a brokerage connection can carry, and the tools in each.

A brokerage publishes one flat tool list, and connecting one hands the agent all
of it. These groups are the unit of consent instead: the user picks which ones a
connection carries, the choice is stored on the connection, and the egress relay
refuses a call to anything outside it.

The assignment is hand-made and has to stay that way, because a prefix rule gets
it wrong in both directions. moomoo's ``quote_modify_user_security`` writes the
watchlist despite reading like a quote, and IBKR's ``provide_customer_feedback``
sends a message to the broker despite reading like nothing at all.

The policy regulates what is curated and does not block what is not: a tool in
no capability group is permitted, so a vendor publishing one between our
releases reaches the agent rather than being refused until a deploy catches up.
That is a deliberate trade. It is also why ``UNCURATED`` is a list rather than
an omission -- the second tool above is one we read and chose to keep away, and
that decision has to be written down somewhere the denial can see it, or "we
never classified this" and "we classified this and said no" become the same
state and the second one wins the wrong way.

The rungs below ``trading`` are three different things, not one, which is why
they are three groups. moomoo's ``sim_trade_*`` is **paper trading**: a parallel
simulated account with its own cash, positions and order history, unable to
touch real money. Robinhood's ``review_*_order`` is an **order preview**: a
computation against the real account that returns pre-trade alerts and persists
nothing, which is why it has no list or delete counterpart. IBKR's
``*_order_instruction`` is a **staged order**: a full create/list/delete triple
that writes an object into the real account, one human click from being live --
IBKR's own description draws the line for us, saying an instruction "is not a
live order".

Folding them into one group would cost the display its vocabulary. The badge on
the row and the switch in the consent dialog read the same key, so a single
group would have to be labelled something true of all three and precise about
none of them.

Asset class is not one of these axes. A vendor's crypto order tools file under
the same rungs as its equity ones, because a group answers what an action
costs rather than what it trades, and ``trading`` has always carried equities,
options and option exercise together. Granting crypto separately would need a
second axis that neither the ladder nor the badges have.

A second map, ``_ORDER_TOOLS``, names the tools that create, change, cancel,
confirm, stage, unstage or exercise an order. It is per tool rather than per
group because ``paper_trading`` mixes three mutating tools with five reads, so
a group-level pin would drag a position list onto the direct path for nothing.
Every one of these binds ``direct`` and nothing on the row can move it: a JSON
tool call is one interceptable event per order, which is what a per-call stop
and an order surface need, while a sandbox wrapper can place any number inside
a single execution.

That map is also the single declaration of what each order tool *is*. The
vendor adapters read the same entries to dispatch a call, so what a tool does,
whose money it does it with and what it trades are stated once here rather than
restated per adapter, where a table that drifted would gate one tool and parse
another.

Keys are facts and the words for them belong to the client, the same contract
``brokerages.py`` keeps.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

from src.server.services.brokerage_tool_overlays import PARAM_OVERLAYS
from src.server.services.brokerages import brokerage_by_name, brokerage_for_url
from src.server.services.connector_families import (
    ALL_BINDINGS,
    Binding,
    Curated,
    Curation,
    GovernedAction,
    Group,
)

if TYPE_CHECKING:
    # Annotation only, and it has to stay that way: the adapters read the
    # declarations below, so a runtime import of their package here would close
    # the loop.
    from src.server.services.brokerage_orders.models import AssetClass


def vendor_for_url(server_url: str | None) -> str | None:
    """The brokerage whose rules a connection is bound by, from its address.

    Every function below takes a *vendor*, and this is the only sanctioned way
    to get one. Enforcement used to key on the catalog row's name, which is the
    user's to choose and to edit: a row named ``my_ibkr`` at IBKR's host got the
    IBKR consent dialog and then no policy at all, and a row named ``robinhood``
    repointed elsewhere got a denial computed against the wrong vendor's tool
    names. Both looked healthy and both passed live-order tools. The address is
    what the token was issued for and what the relay dials, so it is the only
    identity a policy may be derived from.
    """
    vendor = brokerage_for_url(server_url)
    return vendor.name if vendor else None


@dataclass(frozen=True)
class CapabilityGroup:
    """One consent toggle.

    ``tone`` tells the client how loudly to draw the row without deciding the
    words: ``neutral`` is public or personal data, ``caution`` is the user's own
    positions and money, ``danger`` places real orders.

    ``rung`` marks a group as one of the steps between reading and placing.
    Which of them a broker has is the first thing someone wants off a row --
    paper, preview, staged, live -- and it is a fact about the group rather than
    a reading of its key, so it travels rather than being inferred client-side.
    """

    key: str
    order: int
    tone: str
    rung: bool = False
    # Which path the group's tools take when nothing on the row says otherwise.
    # A JSON tool call is the shape a middleware can see, a UI can render, and
    # a schema can type, which is worth having for the one-call actions a user
    # watches. Reads stay in the sandbox, where the payoff is composing them.
    default_binding: Binding = "computer"
    # The paths a map or a preset may move a tool of this group onto. The
    # resolver clamps its answer to this set, so a group that names one path
    # holds every tool on it whatever the row asks. It is a field rather than
    # a reading of ``tone`` because ``tone`` is a display hint the client is
    # free to restyle, and deriving enforcement from something chosen for how
    # it looks is the mistake ``vendor_for_url`` records.
    allowed_bindings: frozenset[Binding] = ALL_BINDINGS
    # Other groups that must be granted for this one to be in force, read
    # through ``required_groups``. A group whose requirement was declined is
    # not in force, so its tools are refused like any other declined group's.
    requires: tuple[str, ...] = ()
    # How a refusal names the group to a person, which the page shows as
    # sent; empty, the key is respelled.
    words: str = ""

    def __post_init__(self) -> None:
        # The clamp falls back to the default, so a default outside the
        # allowed set would be a group nothing can resolve.
        if self.default_binding not in self.allowed_bindings:
            raise ValueError(
                f"{self.key!r}: default binding {self.default_binding!r} is not "
                f"among its allowed bindings {sorted(self.allowed_bindings)}"
            )


GROUPS: tuple[CapabilityGroup, ...] = (
    CapabilityGroup(key="market_data", order=10, tone="neutral"),
    CapabilityGroup(key="watchlists", order=20, tone="neutral"),
    CapabilityGroup(key="scanners", order=30, tone="neutral"),
    CapabilityGroup(key="alerts", order=40, tone="neutral"),
    # Saved chart setups: the layouts and the indicators applied to them,
    # read and changed. Display state the user arranged, with no money in it.
    CapabilityGroup(key="charts", order=45, tone="neutral"),
    CapabilityGroup(
        key="account", order=50, tone="caution", words="account and positions"
    ),
    CapabilityGroup(
        key="paper_trading", order=60, tone="neutral", rung=True, default_binding="direct"
    ),
    CapabilityGroup(key="order_preview", order=70, tone="neutral", rung=True),
    CapabilityGroup(key="staged_orders", order=80, tone="caution", rung=True),
    # Live orders take the JSON path and no other. A tool call is one
    # interceptable event per order, which is what a per-call stop and a UI
    # that shows the order need; a sandbox wrapper can place any number inside
    # a single execution and shows the model's code, not the order.
    #
    # They need account access beside them. A placed order is settled by the
    # vendor's order reads, which sit in ``account``, so a connection that could
    # place orders but not read them back would leave every attempt unsettled.
    CapabilityGroup(
        key="trading",
        order=90,
        tone="danger",
        rung=True,
        default_binding="direct",
        allowed_bindings=frozenset({"direct"}),
        requires=("account",),
        words="live orders",
    ),
)

_BY_KEY: dict[str, CapabilityGroup] = {g.key: g for g in GROUPS}

# What the ``trading`` policy rule withholds: the groups whose tools place,
# change or cancel a live order with no further step from a person. The other
# rungs stay: paper trading spends nothing, a preview persists nothing, and a
# staged order is not live until the user confirms it in the broker's own app.
LIVE_ORDER_GROUPS: frozenset[str] = frozenset({"trading"})

# Tool names exactly as the vendor publishes them, which is what the relay
# compares against. Counted against live discovery: moomoo 105, Robinhood 91,
# IBKR 45, Webull 103, Exness 22 (our own server, every tool curated), and
# ``UNCURATED`` names the ones deliberately left out.
_CURATION: dict[str, dict[str, tuple[str, ...]]] = {
    "moomoo": {
        "market_data": (
            "quote_capital_distribution",
            "quote_capital_flow",
            "quote_capital_flow_history",
            "quote_combo_option_quote",
            "quote_community_search",
            "quote_company_executive_background",
            "quote_company_executives",
            "quote_company_operational_efficiency",
            "quote_company_profile",
            "quote_corporate_actions_buybacks",
            "quote_corporate_actions_dividends",
            "quote_corporate_actions_rehab",
            "quote_corporate_actions_stock_splits",
            "quote_cur_kline",
            "quote_daily_short_volume",
            "quote_economic_calendar_hot",
            "quote_economic_calendar_search",
            "quote_financials_earnings_price_history",
            "quote_financials_earnings_price_move",
            "quote_financials_revenue_breakdown",
            "quote_financials_statements",
            "quote_future_info",
            "quote_history_kline",
            "quote_insider_holder_list",
            "quote_insider_trade_list",
            "quote_ipo_list_cn",
            "quote_ipo_list_hk",
            "quote_ipo_list_my",
            "quote_ipo_list_sg",
            "quote_ipo_list_us",
            "quote_market_snapshot",
            "quote_market_state",
            "quote_news_search",
            "quote_option_chain",
            "quote_option_exercise_probability",
            "quote_option_expiration_date",
            "quote_option_screen",
            "quote_option_strategy",
            "quote_option_strategy_spread",
            "quote_option_volatility",
            "quote_order_book",
            "quote_owner_plate",
            "quote_plate_list",
            "quote_plate_stock",
            "quote_referencefuture_list",
            "quote_research_analyst_consensus",
            "quote_research_morningstar_report",
            "quote_research_rating_summary",
            "quote_rt_data",
            "quote_rt_ticker",
            "quote_shareholders_holder_detail",
            "quote_shareholders_holding_changes",
            "quote_shareholders_institutional",
            "quote_shareholders_overview",
            "quote_short_interest",
            "quote_stock_basicinfo",
            "quote_stock_feed",
            "quote_stock_quote",
            "quote_stock_screen",
            "quote_top_ten_brokers",
            "quote_top_ten_brokers_history",
            "quote_trading_days",
            "quote_valuation_detail",
            "quote_valuation_index_component_stock_list",
            "quote_valuation_index_stock_plate_list",
            "quote_valuation_plate_stock_list",
            "quote_warrant_screen",
            # Per-symbol margin and short-selling terms at a moomoo firm, the
            # same for every account there: reference data, not the user's.
            "trading_margin_ratio",
        ),
        "watchlists": (
            "quote_modify_user_security",
            "quote_user_security",
            "quote_user_security_group",
        ),
        "account": (
            "account_authorized_trd_accs",
            "account_cash_logs",
            "account_fills_history",
            "account_funds",
            "account_order_fees",
            "account_order_fills_today",
            "account_orders_active",
            "account_orders_detail",
            "account_orders_history",
            "account_positions",
            "account_trading_info",
            "crypto_account_active_orders",
            "crypto_account_fills",
            "crypto_account_fills_history",
            "crypto_account_order_detail",
            "crypto_account_order_history",
            "crypto_account_purchasing_power",
            "crypto_account_total_balance",
        ),
        # A what-if for one option combo: the request is a whole order (legs,
        # side, size, price) and the answer is the buying power and margin it
        # would use, with nothing placed or saved. The single-leg counterpart,
        # ``account_trading_info``, asks how much the account could trade at
        # all, which is why that one is an account read and this is not.
        "order_preview": ("account_combo_trading_info",),
        "paper_trading": (
            "sim_trade_account_list",
            "sim_trade_cancel_order",
            "sim_trade_cash_info",
            "sim_trade_history_order_list",
            "sim_trade_input_order",
            "sim_trade_max_buy_sell",
            "sim_trade_modify_order",
            "sim_trade_position_list",
        ),
        "trading": (
            "crypto_account_cancel_order",
            "crypto_account_create_order",
            "crypto_account_modify_order",
            "trading_order_cancel",
            "trading_order_confirm",
            "trading_order_place",
            "trading_order_replace",
        ),
    },
    "robinhood": {
        "market_data": (
            "get_crypto_quotes",
            "get_currency_pairs",
            "get_earnings_calendar",
            "get_earnings_results",
            "get_equity_analyst_ratings",
            "get_equity_fundamentals",
            "get_equity_historicals",
            "get_equity_price_book",
            "get_equity_quotes",
            "get_equity_technical_indicators",
            "get_equity_tradability",
            "get_financials",
            "get_index_historicals",
            "get_index_quotes",
            "get_indexes",
            "get_option_chains",
            "get_option_historicals",
            "get_option_instruments",
            "get_option_quotes",
            "get_politician_trades",
            "get_sec_filing",
            "get_sec_filing_facts",
            "get_sec_filing_facts_catalog",
            "get_sec_filing_index",
            "search",
        ),
        "watchlists": (
            "add_option_to_watchlist",
            "add_to_watchlist",
            "create_watchlist",
            "follow_watchlist",
            "get_option_watchlist",
            "get_popular_watchlists",
            "get_watchlist_items",
            "get_watchlists",
            "remove_from_watchlist",
            "remove_option_from_watchlist",
            "unfollow_watchlist",
            "update_watchlist",
        ),
        # ``preview_scan`` runs a filter set without saving it, and the
        # datapoint catalog is what a scan's expressions are built from.
        "scanners": (
            "create_scan",
            "get_scanner_datapoints",
            "get_scanner_filter_specs",
            "get_scans",
            "preview_scan",
            "run_scan",
            "update_scan_config",
            "update_scan_filters",
        ),
        # Price and indicator alerts: set, changed, paused, deleted, and the
        # log of the ones that fired, marked read once relayed.
        "alerts": (
            "create_alert",
            "delete_alert",
            "get_alert_log",
            "get_alerts",
            "mark_alerts_read",
            "update_alert",
        ),
        # Robinhood Legend's saved charts: their layouts and display settings,
        # and the indicators applied to them, added, changed and removed.
        "charts": (
            "add_legend_indicator",
            "get_legend_charts",
            "get_legend_indicator_catalog",
            "get_legend_indicators",
            "get_legend_layouts",
            "remove_legend_indicator",
            "set_legend_chart_settings",
            "update_legend_indicator",
        ),
        "account": (
            "get_accounts",
            "get_advanced_orders",
            "get_crypto_account_onboarding_info",
            "get_crypto_orders",
            "get_crypto_positions",
            "get_equity_orders",
            "get_equity_positions",
            "get_equity_tax_lots",
            "get_limited_margin_upgrade_info",
            "get_option_level_upgrade_info",
            "get_option_orders",
            "get_option_positions",
            "get_pnl_trade_history",
            "get_portfolio",
            "get_realized_pnl",
            # The trade-approval setting and the requests waiting on the
            # user's decision in the Robinhood app, read only.
            "get_trade_approval_setting",
            "get_trade_approvals",
        ),
        "order_preview": (
            "preview_crypto_order",
            "review_advanced_order",
            "review_equity_order",
            "review_option_order",
        ),
        "trading": (
            "cancel_advanced_order",
            "cancel_crypto_order",
            "cancel_equity_order",
            "cancel_option_exercise",
            "cancel_option_order",
            # Takes back an order waiting on the customer's approval in the
            # Robinhood app, so it is a cancel of that order.
            "decline_trade_approval",
            "exercise_option",
            "place_advanced_order",
            "place_crypto_order",
            "place_equity_order",
            "place_option_order",
        ),
    },
    "ibkr": {
        "market_data": (
            "get_combo_identifier",
            "get_company_connections",
            "get_company_themes",
            "get_option_data",
            "get_option_parameters",
            "get_price_history",
            "get_price_snapshot",
            "get_theme_details",
            "search_contracts",
            "search_futures",
            "search_investment_topics",
            "whats_new",
        ),
        "watchlists": (
            "create_watchlist",
            "delete_watchlist",
            "edit_watchlist",
            "get_watchlist",
            "get_watchlists",
        ),
        # Screeners the user saved in IBKR's own client, listed, read and run.
        # Building or changing one is not published.
        "scanners": (
            "get_saved_screener",
            "list_saved_screeners",
            "run_saved_screener",
        ),
        "alerts": (
            "create_alert",
            "delete_alert",
            "get_alert",
            "get_alerts",
            "set_alert_status",
            "update_alert",
        ),
        "account": (
            "get_account_balances",
            "get_account_orders",
            "get_account_positions",
            "get_account_summary",
            "get_account_trades",
            # Whether this consent may place live orders at all, which IBKR
            # decides per account and reports here.
            "get_flow_type",
            # Both read the user's own orders: the rules can be asked for an
            # order being modified, and the status is how a live order settles.
            "get_order_rules",
            "get_order_status",
            "get_pa_allocation",
            "get_pa_performance_all_periods",
        ),
        # A what-if: cost, commission and margin impact against the real
        # account, persisting nothing. IBKR's own word is that a preview
        # "never places an order".
        "order_preview": ("preview_order",),
        "staged_orders": (
            "create_order_instruction",
            "delete_order_instruction",
            "get_order_instructions",
        ),
        # Stocks and single-leg options, under the session's AUTONOMOUS flow
        # type. A submit, a modify or a cancel can come back holding a broker
        # question, and none of the three reaches the market until the answer
        # releases it, so the answer is a live order tool like the other three.
        "trading": (
            "answer_order_question",
            "cancel_order",
            "modify_order",
            "submit_order",
        ),
    },
    # Staged and nothing above it. Every Webull order tool writes an instruction
    # that, in Webull's own words, "requires confirmation in Webull APP /
    # Desktop", so it is IBKR's rung rather than a live order: a person sends it
    # from Webull's client or it never trades. The order tools in ``account``
    # read orders that already exist.
    "webull": {
        "market_data": (
            "get_52_week_high_low",
            "get_analyst_rating",
            "get_analyst_target_price",
            "get_balance_sheet",
            "get_cash_flow",
            "get_community_hot_stocks",
            "get_community_post_detail",
            "get_community_posts",
            "get_company_profile",
            "get_crypto_bars",
            "get_crypto_instruments",
            "get_crypto_snapshot",
            "get_event_bars",
            "get_event_categories",
            "get_event_depth",
            "get_event_events",
            "get_event_instruments",
            "get_event_series",
            "get_event_snapshot",
            "get_event_tick",
            # Risk indicators published about a security, not an alert the user
            # owns, which is why this is data rather than the ``alerts`` group.
            "get_financial_alert",
            "get_financial_indicators",
            "get_fund_allocation",
            "get_fund_brief",
            "get_fund_dividends",
            "get_fund_files",
            "get_fund_holdings",
            "get_fund_net_value",
            "get_fund_performance",
            "get_fund_rating",
            "get_fund_splits",
            "get_futures_bars",
            "get_futures_depth",
            "get_futures_footprint",
            "get_futures_instruments",
            "get_futures_product_class",
            "get_futures_products",
            "get_futures_snapshot",
            "get_futures_tick",
            "get_gainers_losers",
            "get_high_dividend",
            "get_income_statement",
            "get_insider_holdings",
            "get_insider_transactions",
            "get_institution_holding_changes",
            "get_institution_holdings",
            "get_institution_identifier",
            "get_instruments",
            "get_macroeconomic_calendar",
            "get_market_sectors",
            "get_market_sectors_detail",
            "get_market_sentiment",
            "get_most_active",
            "get_news_detail",
            "get_option_bars",
            "get_option_contracts",
            "get_option_snapshot",
            "get_option_tick",
            "get_stock_bars",
            "get_stock_bars_single",
            "get_stock_capital_flow",
            "get_stock_dividend_calendar",
            "get_stock_earnings_calendar",
            "get_stock_filings",
            "get_stock_footprint",
            "get_stock_forecast_eps",
            "get_stock_industry_comparison",
            "get_stock_news",
            "get_stock_noii_bars",
            "get_stock_noii_snapshot",
            "get_stock_quotes",
            "get_stock_snapshot",
            "get_stock_tick",
            "get_stock_unusual_activities",
            "search_news",
        ),
        "watchlists": (
            "add_watchlist_instruments",
            "create_watchlist",
            "delete_watchlist",
            "get_watchlist_instruments",
            "get_watchlists",
            "remove_watchlist_instruments",
            "update_watchlist",
            "update_watchlist_instruments",
        ),
        "account": (
            "get_account_authorization",
            "get_account_balance",
            "get_account_list",
            "get_account_positions",
            # The user's own community posts, read back. Not market data: the
            # market data grant promises nothing about the user, and these are
            # theirs.
            "get_my_community_posts",
            "get_open_orders",
            "get_order_detail",
            "get_order_history",
        ),
        "staged_orders": (
            "get_pending_instruction",
            "get_processed_instruction",
            "place_crypto_instruction",
            "place_futures_instruction",
            "place_option_single_instruction",
            "place_option_strategy_instruction",
            "place_stock_instruction",
            "revoke_instruction",
        ),
    },
    # Our own server (brokers/exness_mcp), so these are the names it publishes.
    # One connection is one trading account, and the account's own ``is_demo``
    # decides which order set it lists: a demo account the ``demo_*`` tools,
    # filed as paper trading because no real money moves, and a real account
    # the live ones. The server refuses each set on the other kind of account,
    # so the mode a tool is filed under is the mode of the money it moves.
    "exness": {
        "market_data": (
            "get_candles",
            "get_instrument_conditions",
            "get_instruments",
        ),
        "account": (
            "get_account",
            "get_deal_history",
            "get_order_history",
            # How a live order settles: a resting order, a position, or an
            # operation Exness had not finished when the call answered.
            "get_order_status",
            "get_pending_orders",
            "get_positions",
        ),
        # The demo status read sits with the demo orders, because paper trading
        # requires no other group and a grant of it alone must still settle
        # what it placed.
        "paper_trading": (
            "demo_cancel_order",
            "demo_close_position",
            "demo_get_order_status",
            "demo_modify_order",
            "demo_open_position",
            "demo_place_pending_order",
            "demo_set_position_sltp",
        ),
        "trading": (
            "cancel_order",
            "close_position",
            "modify_order",
            "open_position",
            "place_pending_order",
            "set_position_sltp",
        ),
    },
}

# Named so a reader can see it was a decision, not an omission. ``denied_tools``
# refuses these whatever the user granted, which is the only place the policy is
# stricter than the groups -- everything else it blocks, a capability toggle can
# unblock.
#
# IBKR's submits a feature request in the user's name, and Webull's publish a
# post or a comment to its community in the user's name: none of that is a thing
# an analysis turn should be able to do on its own. Webull's event and algo
# instructions stage real orders the adapter cannot describe: an event order
# buys the yes or the no of a question, which no side or instrument in the
# order shape can say, and an algo order is a TWAP, VWAP or participation
# schedule rather than an order type. Recorded as something they are not, a
# person would approve the wrong order.
UNCURATED: dict[str, tuple[str, ...]] = {
    "ibkr": ("provide_customer_feedback",),
    "webull": (
        "create_community_comment",
        "create_community_post",
        "place_algo_instruction",
        "place_event_instruction",
    ),
}


class OrderAction(StrEnum):
    """What a tool does to an order, in the vocabulary the ledger and the UI read."""

    PLACE = "place"
    REPLACE = "replace"
    CANCEL = "cancel"
    CONFIRM = "confirm"
    STAGE = "stage"
    UNSTAGE = "unstage"
    EXERCISE = "exercise"
    CANCEL_EXERCISE = "cancel_exercise"
    #: Not a tool's: the ledger's record of an order placed elsewhere, such as
    #: in the user's own account, which the agent asked to hear about. Nothing
    #: is sent for it; the reconciler only reads it.
    WATCH = "watch"


class OrderMode(StrEnum):
    """Whose money is at stake: real, simulated, or written into the real
    account but not yet an order.

    Declared here rather than beside the order shapes because this module is
    the one the adapters may import: they read the declarations below, so the
    dependency runs one way only.
    """

    LIVE = "live"
    PAPER = "paper"
    STAGED = "staged"


@dataclass(frozen=True)
class OrderTool(GovernedAction):
    """One order-mutating tool, as the gate and the vendor adapter both read it.

    ``asset_class`` is what the tool's own name says it trades, for a vendor
    that splits its order tools by class and states it nowhere else in the
    call. It is ``other`` wherever the arguments are what say.

    A connector family's governed action, so the curation the generic code
    reads carries these entries themselves and the two cannot drift.
    """

    action: OrderAction
    mode: OrderMode
    asset_class: AssetClass = "other"


# Vendor names verbatim, the spelling the relay compares against. Every name
# here is also in ``_CURATION`` under a rung group, which is what keeps consent
# and the order pin talking about the same tool.
_ORDER_TOOLS: dict[str, dict[str, OrderTool]] = {
    "moomoo": {
        "trading_order_place": OrderTool(OrderAction.PLACE, OrderMode.LIVE),
        "trading_order_replace": OrderTool(OrderAction.REPLACE, OrderMode.LIVE),
        "trading_order_cancel": OrderTool(OrderAction.CANCEL, OrderMode.LIVE),
        # Not a second confirmation of ours: moomoo can answer a place with
        # ``need_order_confirm``, and the order is not live until this runs.
        "trading_order_confirm": OrderTool(OrderAction.CONFIRM, OrderMode.LIVE),
        # A family of their own, with a pair for an instrument and an envelope
        # of their own, which is the class the adapter dispatches on.
        "crypto_account_create_order": OrderTool(
            OrderAction.PLACE, OrderMode.LIVE, "crypto"
        ),
        "crypto_account_modify_order": OrderTool(
            OrderAction.REPLACE, OrderMode.LIVE, "crypto"
        ),
        "crypto_account_cancel_order": OrderTool(
            OrderAction.CANCEL, OrderMode.LIVE, "crypto"
        ),
        "sim_trade_input_order": OrderTool(OrderAction.PLACE, OrderMode.PAPER),
        "sim_trade_modify_order": OrderTool(OrderAction.REPLACE, OrderMode.PAPER),
        "sim_trade_cancel_order": OrderTool(OrderAction.CANCEL, OrderMode.PAPER),
    },
    "robinhood": {
        "place_equity_order": OrderTool(
            OrderAction.PLACE, OrderMode.LIVE, "equity"
        ),
        "place_option_order": OrderTool(
            OrderAction.PLACE, OrderMode.LIVE, "option"
        ),
        "place_crypto_order": OrderTool(
            OrderAction.PLACE, OrderMode.LIVE, "crypto"
        ),
        "cancel_equity_order": OrderTool(
            OrderAction.CANCEL, OrderMode.LIVE, "equity"
        ),
        "cancel_option_order": OrderTool(
            OrderAction.CANCEL, OrderMode.LIVE, "option"
        ),
        "cancel_crypto_order": OrderTool(
            OrderAction.CANCEL, OrderMode.LIVE, "crypto"
        ),
        # Its own action rather than an order: no side, no price, no TIF.
        "exercise_option": OrderTool(
            OrderAction.EXERCISE, OrderMode.LIVE, "option"
        ),
        "cancel_option_exercise": OrderTool(
            OrderAction.CANCEL_EXERCISE, OrderMode.LIVE, "option"
        ),
        # A one-cancels-the-other pair of equity orders, placed and cancelled
        # as one. Live like every other placement here: a trade approval the
        # account requires is the answer's to report, not the tool's to be.
        "place_advanced_order": OrderTool(
            OrderAction.PLACE, OrderMode.LIVE, "equity"
        ),
        "cancel_advanced_order": OrderTool(
            OrderAction.CANCEL, OrderMode.LIVE, "equity"
        ),
        # Names an approval rather than an order, of any class.
        "decline_trade_approval": OrderTool(OrderAction.CANCEL, OrderMode.LIVE),
    },
    "ibkr": {
        # IBKR calls an instruction "not a live order", and it is not: it is an
        # object written into the real account, one human click from being one.
        # One ``contract_id_ex`` addresses every class it stages or trades, so
        # the class is not something any of these tools' names says.
        "create_order_instruction": OrderTool(OrderAction.STAGE, OrderMode.STAGED),
        "delete_order_instruction": OrderTool(OrderAction.UNSTAGE, OrderMode.STAGED),
        "submit_order": OrderTool(OrderAction.PLACE, OrderMode.LIVE),
        "modify_order": OrderTool(OrderAction.REPLACE, OrderMode.LIVE),
        "cancel_order": OrderTool(OrderAction.CANCEL, OrderMode.LIVE),
        # IBKR's own confirmation, not a second one of ours: a submit, modify or
        # cancel answered with a pending question is not applied until this
        # answers it, and an answer can raise the next question.
        "answer_order_question": OrderTool(OrderAction.CONFIRM, OrderMode.LIVE),
    },
    "webull": {
        # Each one writes an instruction a person confirms in Webull's own
        # client, IBKR's rung, and unlike IBKR the tool's name says the class.
        "place_stock_instruction": OrderTool(
            OrderAction.STAGE, OrderMode.STAGED, "equity"
        ),
        "place_option_single_instruction": OrderTool(
            OrderAction.STAGE, OrderMode.STAGED, "option"
        ),
        "place_option_strategy_instruction": OrderTool(
            OrderAction.STAGE, OrderMode.STAGED, "option_combo"
        ),
        "place_crypto_instruction": OrderTool(
            OrderAction.STAGE, OrderMode.STAGED, "crypto"
        ),
        "place_futures_instruction": OrderTool(
            OrderAction.STAGE, OrderMode.STAGED, "future"
        ),
        "revoke_instruction": OrderTool(OrderAction.UNSTAGE, OrderMode.STAGED),
    },
    # A close is a market deal against a position, so it places. Setting SL/TP
    # changes what protects a position that already exists, so it replaces,
    # and never claims the SL/TP order's id as one it created. Forex and CFDs
    # have no asset class of their own here, so ``other``.
    "exness": {
        **{
            prefix + name: OrderTool(action, mode)
            for prefix, mode in (("", OrderMode.LIVE), ("demo_", OrderMode.PAPER))
            for name, action in (
                ("open_position", OrderAction.PLACE),
                ("place_pending_order", OrderAction.PLACE),
                ("close_position", OrderAction.PLACE),
                ("set_position_sltp", OrderAction.REPLACE),
                ("modify_order", OrderAction.REPLACE),
                ("cancel_order", OrderAction.CANCEL),
            )
        }
    },
}


#: The groups as the connector family serves them to generic code.
FAMILY_GROUPS: tuple[Group, ...] = tuple(
    Group(
        key=g.key,
        order=g.order,
        requires=g.requires,
        words=g.words,
        rule_gated=g.key in LIVE_ORDER_GROUPS,
        default_binding=g.default_binding,
        allowed_bindings=g.allowed_bindings,
    )
    for g in GROUPS
)
_FAMILY_GROUPS_BY_KEY: dict[str, Group] = {g.key: g for g in FAMILY_GROUPS}

# One per curated brokerage, built once so the folded lookups they cache are
# built once too.
_CURATIONS: dict[str, Curation] = {
    brokerage: Curation(
        tools=tools,
        always_denied=frozenset(UNCURATED.get(brokerage, ())),
        overlays=PARAM_OVERLAYS.get(brokerage, {}),
        actions=_ORDER_TOOLS.get(brokerage, {}),
    )
    for brokerage, tools in _CURATION.items()
}
# The order tools are read off the curation, so a brokerage with order tools
# and no curation would have them treated as ordinary tools.
if _ORDER_TOOLS.keys() - _CURATION.keys():
    raise RuntimeError(
        f"order tools for uncurated brokerages: {sorted(_ORDER_TOOLS.keys() - _CURATION.keys())}"
    )


def curation(brokerage: str | None) -> Curation | None:
    """The brokerage's curation, empty for a shipped one not curated yet, and
    None for a name that is no brokerage of ours."""
    if brokerage is None:
        return None
    found = _CURATIONS.get(brokerage)
    if found is not None:
        return found
    return Curation() if brokerage_by_name(brokerage) else None


def curated(brokerage: str | None) -> Curated:
    """The brokerage's curation read against the groups, whether or not
    finance runs: every function below answers through it."""
    return Curated(_FAMILY_GROUPS_BY_KEY, curation(brokerage))


def groups_for(brokerage: str | None) -> tuple[CapabilityGroup, ...]:
    """The consent toggles to offer for a brokerage, in display order.

    Only groups the vendor actually has tools for: a vendor none of whose order
    tools we carry is never asked about trading.
    """
    return tuple(_BY_KEY[g.key] for g in curated(brokerage).groups_for())


def group_keys_for(brokerage: str | None) -> tuple[str, ...]:
    """Every group key a brokerage offers, in display order."""
    return curated(brokerage).group_keys()


def required_groups(brokerage: str | None, key: str) -> tuple[str, ...]:
    """The groups this brokerage must also grant for ``key`` to be in force."""
    return curated(brokerage).required_groups(key)


def effective_capabilities(
    brokerage: str | None, granted: Iterable[str]
) -> tuple[str, ...]:
    """The granted groups in force: each one whose requirements are granted too.

    A stored grant of live orders without account access, written before the
    two were linked, reads as no live orders rather than as account access
    nobody chose; the user reconnects to change it.
    """
    return curated(brokerage).effective_capabilities(granted)


def tools_for(brokerage: str | None, granted: Iterable[str]) -> frozenset[str] | None:
    """The tools a grant of these groups permits, or None if we curate no policy.

    **Not the gate**, which reads ``denied_tools``: reaching for this at a
    gate would refuse every tool a vendor publishes between our releases.
    """
    return curated(brokerage).tools_for(granted)


def denied_tools(brokerage: str | None, granted: Iterable[str]) -> frozenset[str] | None:
    """The curated tools this grant refuses. What enforcement actually reads.

    Every other harness a user could connect these brokers to grants the
    whole tool list, and a connector that silently stops working when the
    vendor ships an update is a worse failure than one carrying a tool we have
    not classified yet, so a tool in no group passes. ``UNCURATED`` is the
    other kind of absence, read and refused at every grant.
    """
    return curated(brokerage).denied_tools(granted)


def group_of_tool(brokerage: str | None, tool: str) -> str | None:
    """The group a tool belongs to, or None if no group names it.

    None does not say whether the tool is reachable: an ``UNCURATED`` tool is
    refused at every grant, one we never classified passes at every grant, and
    the detail view once labelled both unreachable. Ask
    :func:`is_always_denied`.
    """
    return curated(brokerage).group_of_tool(tool)


def group_for_tool(brokerage: str | None, tool: str) -> CapabilityGroup | None:
    """The group itself, for a caller that reads what it says rather than its name.

    Same lookup and same folding as :func:`group_of_tool`; the split is only that
    a key is what a JSON payload carries and the group is what a policy reads.
    """
    key = group_of_tool(brokerage, tool)
    return _BY_KEY.get(key) if key is not None else None


def trading_rule_withholds(brokerage: str | None, tool: str) -> bool:
    """Whether the ``trading`` policy rule withholds this tool.

    Every tool of a known brokerage (a server whose address
    :func:`vendor_for_url` matches to a shipped one) except those classified
    into a group that places no live order. Unlike :func:`denied_tools`, a
    tool nobody classified is withheld here: one a vendor adds between
    releases may well place orders, and a restriction is not lifted by our
    not knowing.
    """
    return curated(brokerage).rule_withholds(tool)


def order_tool(brokerage: str | None, tool: str) -> OrderTool | None:
    """The order this tool mutates, or None if it mutates none.

    The predicate the binder, the gate and the stamp all read, so "is this an
    order" is answered once. Folded for the reason :func:`group_of_tool` gives.
    """
    return curated(brokerage).governed_action(tool)  # type: ignore[return-value]


def order_modes(brokerage: str | None) -> tuple[OrderMode, ...]:
    """The order modes this brokerage actually has, in declaration order.

    What the connection's approval switches are offered for: moomoo has live
    and paper, robinhood live, IBKR live and staged, Webull staged, and Exness
    live and paper.
    """
    tools = _ORDER_TOOLS.get(brokerage or "")
    if not tools:
        return ()
    modes = {t.mode for t in tools.values()}
    return tuple(m for m in OrderMode if m in modes)


def curates(brokerage: str | None) -> bool:
    """Whether we hold a capability map for this brokerage at all.

    The difference between a tool nobody classified at a vendor we curate,
    which stays in the sandbox, and one on a server we have no map for, which
    the row is free to bind however it likes.
    """
    return curated(brokerage).curates()


def is_always_denied(brokerage: str | None, tool: str) -> bool:
    """Whether a tool is refused whatever the user granted.

    True only for ``UNCURATED``: a tool we read and deliberately put in no
    group. A tool we simply have not classified is not one of these, and saying
    so is the difference between describing the policy and inverting it.
    """
    return curated(brokerage).is_always_denied(tool)
