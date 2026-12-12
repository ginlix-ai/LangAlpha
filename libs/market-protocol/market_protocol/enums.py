"""Protocol enums and schema identifiers.

All enums are ``StrEnum`` so they serialize as their wire string on
``model_dump(mode="json")`` without custom encoders.
"""

from __future__ import annotations

from enum import StrEnum


class AssetClass(StrEnum):
    EQUITY = "equity"
    INDEX = "index"
    # Exchange-listed fund (ETF/LOF). Distinct from EQUITY because providers
    # often serve funds from a separate endpoint without adjustment factors,
    # so the class decides both the fetch and the price treatment.
    FUND = "fund"
    CRYPTO = "crypto"
    FX = "fx"


class MarketPhase(StrEnum):
    """Session phase. Superset of the legacy pre/open/post/closed."""

    PRE = "pre"
    REGULAR = "regular"
    LUNCH = "lunch"
    POST = "post"
    CLOSED = "closed"
    HALTED = "halted"
    # The session between one day's after-hours and the next day's pre-market
    # (US equities, 21:00 to 04:00 New York), part of the trade date it ends
    # on. Thin: many listings print nothing in it and an index is not
    # calculated, so the phase says a listing may trade, never that a print
    # is due.
    OVERNIGHT = "overnight"


# The new trade date has begun and its regular session has not.
PRE_OPEN_PHASES = frozenset({MarketPhase.OVERNIGHT, MarketPhase.PRE})
# Outside the regular session but still trading: the venue's extended hours.
EXTENDED_PHASES = frozenset({MarketPhase.OVERNIGHT, MarketPhase.PRE, MarketPhase.POST})
# Every phase a listing may print in.
TRADING_PHASES = EXTENDED_PHASES | {MarketPhase.REGULAR}


class TradeStatus(StrEnum):
    """Whether one instrument could trade in a session, whatever the market's
    :class:`MarketPhase`. On an intraday bar it says the same of the bar's
    window.
    """

    # Open to trade for the session; one with no trades is still trading, at zero volume.
    TRADING = "trading"
    # Trading in the instrument was stopped for part of the session.
    HALTED = "halted"
    # Trading in the instrument was stopped for the whole session.
    SUSPENDED = "suspended"


class CorporateActionKind(StrEnum):
    """What a :class:`~market_protocol.dated.CorporateAction` records.

    Open on read: new kinds may be added without moving a reader's pin. A
    reader skips a record or a coverage entry whose kind it does not know
    rather than refusing the whole answer, so to it that kind reads as not
    supplied (the rule and where it applies are in
    :mod:`market_protocol.dated`). A producer that adds a kind never moves events out of an
    existing kind into it: a reader that skips the new kind would take the
    old one as complete without them.
    """

    CASH_DIV = "cash_div"
    # Every share-count event: splits, consolidations, bonus issues and stock dividends.
    SPLIT = "split"
    RIGHTS = "rights"


class DividendType(StrEnum):
    """Whether a cash dividend is part of the issuer's regular payout.

    Closed at two values because every dividend is one or the other, and that
    is the distinction an adjustment or a yield needs. A source's finer label
    (interim, final, quarterly) maps to ``regular``.
    """

    REGULAR = "regular"
    SPECIAL = "special"


class UnkeyedReason(StrEnum):
    """Why an index member is listed in an :class:`~market_protocol.dated.IndexMembership` under the publisher's own
    code rather than an instrument key.

    Open on read, under a policy of its own: a reader that meets a reason this pin lacks keeps the entry and reads
    the reason as null, since dropping it would hide a member (the rule and where it applies are in
    :mod:`market_protocol.dated`).
    """

    # The publisher knows no listing under the code that is this member: none at all, or only another security.
    NO_LISTING = "no_listing"
    # The code named several listings over time, and which one was the member cannot be told.
    AMBIGUOUS = "ambiguous"
    # The publisher's code has no instrument key spelling.
    NO_SPELLING = "no_spelling"


class PriceTreatment(StrEnum):
    """Adjustment convention of a price series: declared, never mixed."""

    RAW = "raw"
    SPLIT_ADJUSTED = "split_adjusted"
    DIVIDEND_ADJUSTED = "dividend_adjusted"


class Tier(StrEnum):
    """Data freshness tier of a publisher feed."""

    REALTIME = "realtime"
    DELAYED_15M = "delayed_15m"
    EOD = "eod"


class FeedScope(StrEnum):
    """Whether a series reflects consolidated tape or a single venue's book.

    Consolidated feeds are the common case, so ``composite`` is the default;
    the instrument's MIC is listing identity, not feed precision.
    """

    COMPOSITE = "composite"
    VENUE = "venue"


# Live record schema identifiers. A bar is anchored at the OPEN of its
# aggregate window (ts_event = window start, Unix ms UTC).
OHLCV_SCHEMAS: tuple[str, ...] = (
    "ohlcv-1s",
    "ohlcv-1m",
    "ohlcv-5m",
    "ohlcv-15m",
    "ohlcv-30m",
    "ohlcv-1h",
    "ohlcv-4h",
    "ohlcv-1d",
)
