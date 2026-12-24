"""These are closed wire vocabularies, so renaming or adding a value is a breaking change every reader's pin must move for."""

import pytest

from market_protocol import (
    EXTENDED_PHASES,
    PRE_OPEN_PHASES,
    TRADING_PHASES,
    AssetClass,
    DividendType,
    FeedScope,
    MarketPhase,
    PriceTreatment,
    Tier,
    TradeStatus,
)
from market_protocol.routing import PROBED_SURFACES, Surface

VOCABULARIES = {
    AssetClass: ["equity", "index", "fund", "crypto", "fx"],
    MarketPhase: ["pre", "regular", "lunch", "post", "closed", "halted", "overnight"],
    PriceTreatment: ["raw", "split_adjusted", "dividend_adjusted"],
    Tier: ["realtime", "delayed_15m", "eod"],
    FeedScope: ["composite", "venue"],
    TradeStatus: ["trading", "halted", "suspended"],
    DividendType: ["regular", "special"],
    Surface: ["intraday", "daily", "snapshot", "fundamentals", "directory", "status", "news"],
}


@pytest.mark.parametrize(
    ("enum", "values"), VOCABULARIES.items(), ids=[e.__name__ for e in VOCABULARIES]
)
def test_values(enum, values):
    assert [m.value for m in enum] == values


def test_probed_surfaces():
    assert [s.value for s in PROBED_SURFACES] == ["intraday", "daily", "snapshot"]


def test_phase_groups():
    P = MarketPhase
    assert PRE_OPEN_PHASES == {P.OVERNIGHT, P.PRE}
    assert EXTENDED_PHASES == {P.OVERNIGHT, P.PRE, P.POST}
    assert TRADING_PHASES == {P.OVERNIGHT, P.PRE, P.REGULAR, P.POST}
    # Lunch, a halt and a closed venue print nothing.
    assert not TRADING_PHASES & {P.LUNCH, P.HALTED, P.CLOSED}
