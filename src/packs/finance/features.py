"""The feature flags finance adds to the catalog (``src.config.features``).

Plain data: the catalog reads them in every process, also one that does not
run finance, to tell a flag finance would add from one nothing declares.
"""

from __future__ import annotations

from src.config.features import (
    FeatureCategory,
    FeatureGate,
    FeatureGuide,
    FeatureSpec,
    PlacedFeature,
)

_MARKET_WATCH = FeatureSpec(
    key="market_watch",
    label="Market watch",
    description=(
        "Adds a Market watch toggle to chat: keep a list of symbols for a "
        "thread, and their live quotes stream into the conversation while "
        "you work."
    ),
    enabled=True,
    gate=FeatureGate.OPT_IN,
    category=FeatureCategory.CHAT,
    guide=FeatureGuide(
        on_if=(
            "you trade intraday and want the agent working from the current "
            "price, not one it looked up earlier."
        ),
        off_if=(
            "your research runs on filings and fundamentals, where live quotes "
            "only add noise."
        ),
        cost="Slower, costlier turns while a watch list is on",
        good_to_know=(
            "Each quote update is added to what the model reads. That can pull "
            "the agent off its main task, and the model re-reads more of the "
            "thread on every turn, which is where the time and cost go."
        ),
    ),
)

_ORDER_WAKEUPS = FeatureSpec(
    key="order_wakeups",
    label="Order wakeups",
    description=(
        "When the agent places an order that does not fill at once, it sets "
        "a wakeup that brings it back to the thread when the order fills, "
        "partly fills or ends unfilled."
    ),
    enabled=True,
    gate=FeatureGate.OPT_OUT,
    category=FeatureCategory.AUTONOMY,
    guide=FeatureGuide(
        on_if=(
            "you let the agent place orders and want it to follow through, "
            "like setting the exit once the entry fills."
        ),
        off_if=(
            "you watch your orders yourself and would rather not pay for a "
            "turn on each fill."
        ),
        cost="Each fill can start a turn",
        good_to_know=(
            "Turned off, the agent hears how an order ends only if it sets a "
            "wakeup itself or you ask."
        ),
    ),
    requires=("wakeups",),
)

_A_SHARE_PACK = FeatureSpec(
    key="a_share_pack",
    label="A-share market pack",
    description=(
        "Switches the dashboard news widget to the Chinese-language CN "
        "market feed (Chinese locales only)."
    ),
    enabled=True,
    gate=FeatureGate.OPT_IN,
    category=FeatureCategory.DASHBOARD,
)

# The agent's drawings, chart comments and layouts are on our own chart alone,
# so TradingView's is an alternative to ask for, not a step up from it.
_TRADINGVIEW_CHART = FeatureSpec(
    key="tradingview_chart",
    label="TradingView chart",
    description=(
        "Adds a switch to Market View's chart toolbar that swaps the "
        "built-in chart for TradingView's embedded one."
    ),
    enabled=True,
    gate=FeatureGate.OPT_IN,
    category=FeatureCategory.DASHBOARD,
    guide=FeatureGuide(
        on_if="you want TradingView's own drawing tools and indicator library.",
        off_if=(
            "you want the agent to draw on your chart and see what you are "
            "looking at."
        ),
        cost="No extra cost",
        good_to_know=(
            "The agent's drawings and chart comments do not show on the "
            "TradingView chart, and its prices come from TradingView, so they "
            "can differ from the rest of the app. It is not offered on phones."
        ),
    ),
)


def features() -> tuple[PlacedFeature, ...]:
    # Placed where the base catalog listed them, which is the order settings
    # shows and ``requires`` is checked in.
    return (
        PlacedFeature(_MARKET_WATCH, after="agent_plan"),
        PlacedFeature(_ORDER_WAKEUPS, after="wakeups"),
        PlacedFeature(_A_SHARE_PACK, after="idle_compaction"),
        PlacedFeature(_TRADINGVIEW_CHART, after="a_share_pack"),
    )
