"""Protocol record and container models (Pydantic v2).

Wire rules: prices are finite float64 in major currency units; ``ts_event``,
``Quote.as_of`` and the header's ``asof``/``fetched_at``/``watermark`` are Unix
milliseconds UTC; a bar is anchored at the OPEN of its aggregate window, so a
daily bar is stamped 00:00 of its trade date in ``InstrumentRef.tz`` (UTC for
crypto and FX), not at the session's open. Evolution is additive (``schema_version``): a reader ignores a field it does
not know, but enums are closed, so a reader's pin must move before a producer
emits a new enum value (on read, ``CorporateActionKind`` and ``UnkeyedReason``
excepted, each under its own policy: see ``dated``).
The wire form is ``Series.to_wire()``, or
``model_dump(by_alias=True, mode="json")`` for a model without one; a bare
``model_dump_json()`` writes the header's ``schema`` as ``schema_id``.
"""

from __future__ import annotations

from datetime import date, datetime
from functools import partial
from operator import is_
from typing import Annotated, Any

from pydantic import (
    AfterValidator,
    AliasChoices,
    BaseModel,
    ConfigDict,
    Field,
    computed_field,
    field_validator,
)

from .enums import AssetClass, FeedScope, PriceTreatment, Tier, TradeStatus
from .intervals import to_schema

SCHEMA_VERSION = 1

# Called for every optional field of every bar a dump writes, so it is built
# from C callables and runs no Python frame.
_is_none = partial(is_, None)


def _added_field(**constraints: Any) -> Any:
    # A field added after the first version of the wire is optional and left
    # off every dump while null, so a series that fills none of them writes
    # the bytes it did before they existed, and a reader takes a missing one
    # as null.
    return Field(default=None, exclude_if=_is_none, **constraints)


def _iso_date(value: str) -> str:
    # fromisoformat alone also reads 20240105 and 2024-W01-5; the round
    # trip keeps the one spelling a reader can compare as a string.
    try:
        ok = date.fromisoformat(value).isoformat() == value
    except ValueError:
        ok = False
    if not ok:
        raise ValueError(f"{value!r} is not YYYY-MM-DD")
    return value


def _trade_date(value: str | date) -> date:
    """A ``date``, or its YYYY-MM-DD spelling, as a ``date``; anything else
    (a ``datetime`` included) raises ``ValueError``."""
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, str):
        return date.fromisoformat(_iso_date(value))
    raise ValueError(f"{value!r} is not a date or YYYY-MM-DD")


# A calendar date on the wire. Dates are compared and ordered as strings,
# which only this one spelling makes safe.
IsoDate = Annotated[str, AfterValidator(_iso_date)]


def _factor() -> Any:
    # A factor multiplies a price, so zero, a negative or a non-finite one is never data.
    return _added_field(gt=0, allow_inf_nan=False)


class Gap(BaseModel):
    """A missing sub-range inside a series' returned coverage (ms, [start, end))."""

    start: int
    end: int


class Coverage(BaseModel):
    """What was asked for vs what came back.

    ``gaps`` names the holes inside the returned range, so a consumer that
    stores a range as final can tell one fetched through a provider outage
    from a complete one.
    """

    requested_start: int | None = None
    requested_end: int | None = None
    returned_start: int | None = None
    returned_end: int | None = None
    truncated: bool = False
    is_complete: bool = False
    gaps: list[Gap] = Field(default_factory=list)


class OhlcvBar(BaseModel):
    """One aggregate window. ``ts_event`` = window OPEN, Unix ms UTC.

    ``volume`` is required-but-nullable: null means "not applicable"
    (index bars), never "unknown". The ``time`` computed field mirrors
    ``ts_event`` for readers of the legacy bar shape and is always emitted.
    """

    # A field set after construction meets the same finite rule, so a NaN
    # cannot reach the wire through an assignment.
    model_config = ConfigDict(
        populate_by_name=True, allow_inf_nan=False, validate_assignment=True
    )

    ts_event: int = Field(validation_alias=AliasChoices("ts_event", "time"))
    open: float
    high: float
    low: float
    close: float
    volume: float | None
    # The value traded in the window, in the header's price_currency: about
    # vwap * volume, but as the source reports it, never computed from them.
    # Null means not supplied; zero means the source reported nothing traded.
    amount: float | None = _added_field(ge=0)
    vwap: float | None = None
    trades: int | None = None
    is_final: bool = False
    # Cumulative multiplicative factors on the RAW price of the bar's date:
    # raw * factor is the price on the share basis of a base date the
    # publisher keeps fixed, so a new ex-date changes factors only from that
    # date on and factors already published never move. adj_factor covers
    # every corporate action that moves the price (splits, stock and cash
    # distributions, rights); split_factor only share-count events (splits,
    # consolidations, bonus shares). Only the ratio of two dates' factors
    # means anything: the absolute level is the publisher's choice, so factors
    # from two series are never compared. Null means not supplied, never 1.0.
    # The factors describe raw prices whatever the header's price_treatment.
    adj_factor: float | None = _factor()
    split_factor: float | None = _factor()
    # Whether this instrument could trade in the bar's session (TradeStatus).
    # Null means not supplied; Series states what a series that carries it
    # promises.
    trade_status: TradeStatus | None = _added_field()

    @computed_field  # type: ignore[prop-decorator]
    @property
    def time(self) -> int:
        return self.ts_event


class SeriesHeader(BaseModel):
    """Declared lineage and semantics of a record series, never inferred."""

    # Assignment meets the same rules as construction, so a zero basis_factor
    # or a malformed price_basis_date cannot reach the wire or a price helper.
    model_config = ConfigDict(populate_by_name=True, validate_assignment=True)

    instrument_key: str
    schema_id: str = Field(
        validation_alias=AliasChoices("schema", "schema_id"),
        serialization_alias="schema",
    )
    price_treatment: PriceTreatment
    # publisher/asof/fetched_at are null only for empty/legacy envelopes that
    # carry no lineage; a filled series always declares all three.
    publisher: str | None = None
    tier: Tier
    feed_scope: FeedScope = FeedScope.COMPOSITE
    # Null for a listing on a venue the registry does not know, whose
    # currency is unknown rather than the default home's.
    price_currency: str | None
    display_decimals: int
    display_unit: str | None = None
    ts_unit: str = "ms"
    latest_trading_date: str | None = None
    revision: int = 0
    asof: int | None = None
    coverage: Coverage = Field(default_factory=Coverage)
    fetched_at: int | None = None
    watermark: int | None = None
    schema_version: int = SCHEMA_VERSION
    # The basis of the adjusted prices a series serves; both are null on a raw
    # series, whose reader derives an adjusted price from the ratio of two
    # bars' own factors. price_basis_date (YYYY-MM-DD) is the trade date whose
    # share basis the prices are on: price(t) = raw(t) * F(t) / F(basis),
    # where F is the bars' split_factor for split_adjusted and adj_factor for
    # dividend_adjusted. basis_factor is F at that date, so a window that ends
    # before the basis date can still be converted to raw. A null
    # price_basis_date means the basis current at asof. Two histories of one
    # instrument with different basis dates are on different scales, and so
    # may two that both carry a null one and were fetched on different days:
    # a reader that stored the older one rescales or reloads it instead of
    # merging, and a null basis never shows that two histories can be merged.
    price_basis_date: IsoDate | None = _added_field()
    basis_factor: float | None = _factor()
    # The key's first trade date whose bars carry trade_status as the venue's
    # own flag: from it on, Series' promise about trade_status holds, and bars
    # before it carry none. A reader places a bar by its trade date on the
    # instrument's calendar (calendars' trade_date_of), not its local date: an
    # overnight session's bars belong to the next trade date. The date is
    # about the key's whole history, not the dates served, yet the promise is
    # per answer: a producer that cannot keep it in one answer leaves both the
    # statuses and the date off that answer. So a reader merging answers of
    # one key takes the date from an answer that carries it, and the bars of
    # an answer without it as carrying no status, never as promised by
    # another answer's date. Null otherwise: the bars carry trade_status on
    # every bar or on none.
    trade_status_from: IsoDate | None = _added_field()

    @field_validator("schema_id", mode="before")
    @classmethod
    def _canonical_schema(cls, value: object) -> object:
        # Here rather than in a builder, so a header from any producer or off
        # the wire carries the canonical id (1min is ohlcv-1m) or fails.
        return to_schema(value) if isinstance(value, str) else value


class Series(BaseModel):
    """The one container for record streams.

    A series whose bars carry ``trade_status`` carries it on every bar and,
    when daily, has a bar for every session the instrument's exchange held,
    including sessions in which the instrument was suspended. The promise
    runs from the first bar served, or from ``header.trade_status_from``
    where that is set and later (no bar before it carries a status), through
    the last bar served; a session inside a gap ``header.coverage.gaps`` lists is
    stated missing, not promised. A suspended session's bar carries the last
    traded price in open, high, low and close, zero volume and a null vwap. A
    series without ``trade_status`` makes no statement about a session
    without a bar: the instrument may have been suspended, or the source may
    omit sessions without trades.

    The complete history is the producer's promise. Nothing here checks a
    series against a calendar: a calendar's table can count a day the exchange
    closed without notice as a session, and that would take the status off a
    series that is whole.
    """

    header: SeriesHeader
    records: list[OhlcvBar]

    def to_wire(self) -> dict:
        """The wire form, keeping the header's ``schema`` alias that ``model_dump_json()`` drops."""
        return self.model_dump(by_alias=True, mode="json")


class InstrumentRef(BaseModel):
    """Registry identity for one instrument (YAML-seeded, heuristic-backed).

    ``mic`` is primary/listing identity (synthetic ``INDEX``/``CRYPTO``/``FX``
    segments for non-listed instruments). ``currency`` is the listing's and
    ``price_currency`` the one its prices are in, which differ for a USD-quoted
    fund on a GBP venue. ``display_unit`` is the unit the venue quotes in where
    that is not ``price_currency``'s major unit (GBX on XLON): rows reach
    :func:`~market_protocol.series.build_series` in it, and the builder scales
    them by it.
    """

    instrument_key: str
    symbol: str
    mic: str
    asset_class: AssetClass
    name: str | None = None
    currency: str
    price_currency: str
    display_unit: str | None = None
    calendar_id: str
    tz: str
    index_family: str | None = None


class Quote(BaseModel):
    """A point-in-time price for one instrument, with its provenance.

    ``as_of`` is when the price is known to hold, in ms UTC: the print time
    when the feed publishes one, else when the row was received. ``tier`` is
    the feed's freshness, declared by the publisher, never inferred from the
    transport. ``name_local`` is the listing-market name (e.g. 贵州茅台) where
    it differs from ``name``. ``amount`` is the value traded, as on
    :class:`OhlcvBar`, over the same span as ``volume``.
    """

    model_config = ConfigDict(allow_inf_nan=False, validate_assignment=True)

    instrument_key: str
    symbol: str
    name: str | None = None
    name_local: str | None = None
    price: float
    change: float | None = None
    change_percent: float | None = None
    previous_close: float | None = None
    open: float | None = None
    high: float | None = None
    low: float | None = None
    volume: float | None = None
    amount: float | None = None
    currency: str
    tier: Tier
    publisher: str
    as_of: int | None = None
