"""Trading plans: what the user approved ahead, and whether an order fits it.

A plan is a set of limits on one kind of money, real or simulated. An order
that one approved plan covers whole goes out without a card of its own; any
other asks as it would with no plan. Everything here is judged from the order
as its brokerage's adapter read it, never from what the agent says it is, and
an order a limit cannot be checked against does not fit: the cost of that
reading is a question.

No database and no graph: ``database.trading_plans`` holds the rows and takes
the answers in one transaction with the order they let out.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Any, Literal, Self

from market_protocol.models import AssetClass as ListedClass
from market_protocol.symbology import market_of, to_canonical, to_display, venue_markets
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    PlainSerializer,
    WithJsonSchema,
    field_validator,
    model_validator,
)
from pydantic_core import PydanticCustomError

from src.server.services.brokerage_capabilities import OrderAction, OrderMode
from src.server.services.brokerage_orders import AttemptStatus, BrokerOrder
from src.server.services.brokerage_orders.models import (
    CryptoRef,
    EquityRef,
    FutureRef,
    OptionRef,
)

PlanMode = Literal["live", "paper"]
PlanAssetClass = Literal["equity", "option", "future", "crypto", "warrant"]
PlanSide = Literal["buy", "sell"]

#: An order that takes shares on, whose price a ceiling bounds; the others
#: give them up, and a floor does.
_BUYS = ("buy", "buy_to_cover")

#: The types whose limit is the worst price they can trade at. Any other
#: fills at whatever the market gives, so no price or money limit holds it.
_LIMIT_BOUND = ("limit", "stop_limit", "limit_if_touched", "auction_limit")

#: The calls that only take an order back. ``no_trading`` lets them through
#: once approved.
WITHDRAWING = (OrderAction.CANCEL, OrderAction.UNSTAGE, OrderAction.CANCEL_EXERCISE)

#: The calls a plan can answer for with its limits.
SIZED = (OrderAction.PLACE, OrderAction.STAGE, OrderAction.REPLACE)

#: The venue half of a brokerage's own code, as the suffix a listing is
#: spelled with everywhere else. A venue left out names no market, so its
#: orders match only a plan that names none.
_VENUE_SUFFIX = {
    "US": "",
    "NASDAQ": "",
    "NYSE": "",
    "AMEX": "",
    "ARCA": "",
    "CBOE": "",
    "HK": ".HK",
    "SEHK": ".HK",
    "SSE": ".SH",
    "SH": ".SH",
    "SZSE": ".SZ",
    "SZ": ".SZ",
    "SG": ".SI",
    "SGX": ".SI",
    "CA": ".TO",
    "JP": ".T",
    "KR": ".KS",
}


class PlanStatus(StrEnum):
    PROPOSED = "proposed"
    ACTIVE = "active"
    PAUSED = "paused"
    STOPPED = "stopped"
    REJECTED = "rejected"
    #: Ended before the user answered it.
    REFUSED = "refused"


def plain(value: Decimal) -> str:
    """Plain digits with no trailing zeros: ``400``, ``0.5``, never ``4E+2``."""
    text = format(value, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


#: One of the venues' markets, spelled as the listings' are.
PlanMarket = Annotated[
    str, WithJsonSchema({"type": "string", "enum": sorted(venue_markets())})
]

Amount = Annotated[
    Decimal,
    Field(gt=0, max_digits=24, decimal_places=10),
    PlainSerializer(plain, return_type=str, when_used="json"),
    # Read from a number or its text; asked for as a number.
    WithJsonSchema({"type": "number", "exclusiveMinimum": 0}, mode="validation"),
]


class PlanTerms(BaseModel):
    """What a plan allows; a null limit does not apply.

    A limit whose absence would widen the plan has no default, so one forgotten
    is refused rather than read as any.
    """

    model_config = ConfigDict(extra="forbid")

    mode: PlanMode = Field(
        description="live for real money, paper for a brokerage's simulated account."
    )
    sides: list[PlanSide] = Field(
        min_length=1,
        max_length=2,
        description="What the orders may do. buy also covers buying back a short.",
    )
    allow_short: bool = Field(
        default=False,
        description=(
            "true asks the user to also allow short sales, a choice they make on "
            "the card. Without it, an order that could sell more than the account "
            "holds still asks. Needs sell in sides."
        ),
    )
    asset_classes: list[PlanAssetClass] | None = Field(
        default=["equity"],
        min_length=1,
        description="equity covers stocks and ETFs. null allows any kind.",
    )
    symbols: list[str] | None = Field(
        min_length=1,
        max_length=50,
        description=(
            "Tickers, such as AAPL, 0700.HK or BTC-USD; an option goes by its "
            "underlying. null allows any."
        ),
    )
    markets: list[PlanMarket] | None = Field(
        min_length=1,
        description="Where the listings trade, when symbols is null. null allows any.",
    )
    max_buy_price: Amount | None = Field(
        description=(
            "The highest price a buy may pay per unit. Needs a single kind in "
            "asset_classes. null for any price."
        )
    )
    min_sell_price: Amount | None = Field(
        description=(
            "The lowest price a sell may take per unit. Needs a single kind in "
            "asset_classes. null for any price."
        )
    )
    max_quantity: Amount | None = Field(
        description=(
            "Shares, contracts or coins across all of the plan's orders, buys and "
            "sells added together. null for no limit."
        ),
    )
    max_value: Amount | None = Field(
        description=(
            "Money across all of the plan's orders. A sell sized in shares can "
            "bring in more than its limit price, so each one asks under this "
            "limit; use max_quantity to hold sells. null for no limit."
        )
    )
    currency: str | None = Field(
        default=None,
        pattern=r"^[A-Z]{3,5}$",
        description=(
            "What the prices and max_value are in, such as USD. Needed with any of "
            "them unless the symbols all trade in one currency."
        ),
    )
    brokerage: str | None = Field(
        max_length=100,
        description=(
            "The brokerage connection, as its tools are named (robinhood for "
            "mcp__robinhood__place_equity_order). null allows any."
        ),
    )
    account: str | None = Field(
        max_length=100,
        description="The account number there. Needs brokerage. null allows any.",
    )
    this_workspace_only: bool = Field(
        default=True,
        description="false lets the user's other workspaces trade under it too.",
    )
    expires_at: AwareDatetime | None = Field(
        description=(
            'ISO 8601 with an offset ("2027-01-29T16:00:00-05:00"). null lasts until '
            "the user stops it."
        ),
    )

    @field_validator("sides", "asset_classes", "markets")
    @classmethod
    def _distinct(cls, value: list[str] | None) -> list[str] | None:
        return None if value is None else list(dict.fromkeys(value))

    @field_validator("markets", mode="before")
    @classmethod
    def _known_markets(cls, value: Any) -> Any:
        if not isinstance(value, list):
            return value
        named = [str(v).strip().lower() for v in value]
        known = venue_markets()
        if unknown := [m for m in named if m not in known]:
            raise ValueError(
                f"unknown market {', '.join(unknown)}; use {', '.join(sorted(known))}"
            )
        return named

    @model_validator(mode="after")
    def _fits_together(self) -> Self:
        classes = self.asset_classes
        priced = self.max_buy_price is not None or self.min_sell_price is not None
        if self.symbols is not None:
            # A symbol says its own market.
            self.markets = None
            self.symbols = list(
                dict.fromkeys(plan_symbol(s, classes) for s in self.symbols)
            )
            _tradable_as(self.symbols, classes)
        if self.max_buy_price is not None and "buy" not in self.sides:
            raise ValueError("max_buy_price needs a side that buys")
        if self.min_sell_price is not None and "sell" not in self.sides:
            raise ValueError("min_sell_price needs a side that sells")
        if self.allow_short and "sell" not in self.sides:
            raise ValueError("allow_short needs a side that sells")
        if priced and (classes is None or len(classes) != 1):
            # A share's price and its option's premium are different numbers.
            raise ValueError("a price limit needs exactly one asset class")
        if self.account is not None and self.brokerage is None:
            raise ValueError("an account needs its brokerage named")
        if priced or self.max_value is not None:
            self._settle_currency()
        else:
            self.currency = None
        return self

    def _settle_currency(self) -> None:
        """The named symbols' own currency, which a named one has to be."""
        trades_in = {c for s in self.symbols or () if (c := _currency_of(s))}
        if self.currency is None and len(trades_in) == 1:
            self.currency = trades_in.pop()
        elif len(trades_in) > 1 or (trades_in and trades_in != {self.currency}):
            # Coded: the two a person editing the limits can meet, worded for
            # them by the app.
            named = ", ".join(sorted(trades_in))
            raise PydanticCustomError(
                "plan_currency_mixed",
                "the symbols trade in {currencies}; a plan's price and money "
                "limits are in one currency",
                {"currencies": named},
            )
        elif self.currency is None:
            raise PydanticCustomError(
                "plan_currency_missing",
                "name the currency the price and money limits are in",
            )

    def to_json(self) -> dict[str, Any]:
        return self.model_dump(mode="json")

    def expired(self, now: datetime | None = None) -> bool:
        return self.expires_at is not None and self.expires_at <= (
            now or datetime.now(UTC)
        )


def plan_symbol(spelling: str, classes: Sequence[str] | None) -> str:
    """One spelling per instrument, the one an order's is compared in; refused
    for what no order can be for, such as an index."""
    text = str(spelling).strip().upper()
    if classes is not None and list(classes) == ["future"]:
        return text
    try:
        ref = to_canonical(text, asset_class=ListedClass.EQUITY)
    except ValueError:
        ref = None
    if ref is None or ref.asset_class in (ListedClass.INDEX, ListedClass.FX):
        raise PydanticCustomError(
            "plan_symbol",
            "{symbol} is not something an order can trade",
            {"symbol": str(spelling)},
        )
    return to_display(ref)


def _tradable_as(symbols: Sequence[str], classes: Sequence[str] | None) -> None:
    """Refuse a symbol none of ``classes`` can trade: every order for it would
    still ask, under a plan that reads as if it covered them."""
    # A future goes by its own code, which can look like anything's.
    if classes is None or "future" in classes:
        return
    for symbol in symbols:
        if list(classes) == ["crypto"]:
            if not _is_pair(symbol):
                raise PydanticCustomError(
                    "plan_symbol_not_crypto",
                    "{symbol} is not crypto; write a coin as a pair, such as BTC-USD",
                    {"symbol": symbol},
                )
        elif "crypto" not in classes and (
            to_canonical(symbol, asset_class=ListedClass.EQUITY).asset_class
            == ListedClass.CRYPTO
        ):
            raise PydanticCustomError(
                "plan_symbol_crypto",
                "{symbol} is crypto, which asset_classes leaves out",
                {"symbol": symbol},
            )


def _is_pair(symbol: str) -> bool:
    """A coin and what it is priced in, told from a share class (``BRK-B``) by
    the length of the second. ``S-USD`` is a coin, though it reads as a share."""
    try:
        pair = to_display(to_canonical(symbol, asset_class=ListedClass.CRYPTO))
    except ValueError:
        return False
    return len(pair.partition("-")[2]) >= 3


def _currency_of(symbol: str) -> str | None:
    try:
        return to_canonical(symbol, asset_class=ListedClass.EQUITY).price_currency
    except ValueError:
        return None


@dataclass(frozen=True)
class Traded:
    """What an order is for, in a plan's words; None where its brokerage
    does not say."""

    symbol: str | None = None
    market: str | None = None
    currency: str | None = None


def traded(order: BrokerOrder) -> Traded:
    """The instrument an order names, spelled as a plan spells one.

    A brokerage that names no venue trades US listings where it prices in
    dollars; any other order without a venue names no market.
    """
    ref, currency = order.instrument, order.currency
    try:
        if isinstance(ref, CryptoRef) and ref.pair:
            pair = to_canonical(ref.pair, asset_class=ListedClass.CRYPTO)
            return Traded(to_display(pair), "crypto", currency or pair.price_currency)
        if isinstance(ref, FutureRef) and ref.symbol:
            return Traded(ref.symbol.upper(), None, currency)
        if isinstance(ref, EquityRef) and ref.symbol:
            suffix = _VENUE_SUFFIX.get((ref.venue or "").upper())
            if suffix is None and not ref.venue and currency == "USD":
                suffix = ""
            if suffix is None:
                return Traded(None, None, currency)
            listed = to_canonical(
                f"{ref.symbol.upper()}{suffix}", asset_class=ListedClass.EQUITY
            )
            return Traded(
                to_display(listed), market_of(listed), currency or listed.price_currency
            )
        if isinstance(ref, OptionRef) and ref.underlying and currency == "USD":
            listed = to_canonical(
                ref.underlying.upper(), asset_class=ListedClass.EQUITY
            )
            return Traded(to_display(listed), market_of(listed), currency)
    except ValueError:
        pass
    return Traded(None, None, currency)


def _multiplier(order: BrokerOrder) -> int | None:
    """What one unit costs in units of its price, None where that is not
    known: a future is in points and a spread is net of its legs."""
    if order.asset_class in ("equity", "crypto", "warrant"):
        return 1
    if isinstance(order.instrument, OptionRef):
        return order.instrument.multiplier
    return None


def _sized_one_way(order: BrokerOrder) -> bool:
    """Whether it states a count or a sum of money, and not both: which of two
    a brokerage goes by is its own to say, so neither can be held to a limit.
    A count of nothing is one too, whatever sum stands beside it."""
    if order.qty is not None and order.qty <= 0:
        return False
    by_count = order.qty is not None and order.qty > 0
    by_money = order.notional is not None and order.notional.amount > 0
    return by_count != by_money


def _times(amount: Decimal | None, by: Decimal | int | None) -> Decimal | None:
    return amount * by if amount and by else None


def _unit_value(order: BrokerOrder) -> Decimal | None:
    """The most one unit can cost, None where no limit price bounds it: a
    sell's is the least it can bring."""
    if order.order_type not in _LIMIT_BOUND or order.side not in _BUYS:
        return None
    return _times(order.limit_price, _multiplier(order))


def worst_value(order: BrokerOrder) -> Decimal | None:
    """The most an order can come to, None where that is not known."""
    if order.notional is not None and order.notional.amount > 0:
        bound = order.order_type in _LIMIT_BOUND and order.limit_price
        return order.notional.amount if bound else None
    return _times(order.qty, _unit_value(order))


# -- what a plan has already let out -----------------------------------------

#: The states of a call that put nothing in the market.
NEVER_OUT = (
    AttemptStatus.REJECTED_BY_USER,
    AttemptStatus.REFUSED,
    AttemptStatus.REJECTED_BY_VENDOR,
    AttemptStatus.FAILED,
    # Not decided yet: it takes from the plan when it is.
    AttemptStatus.PROPOSED,
)

#: The states in which nothing more of an order can trade.
_ENDED = (AttemptStatus.FILLED, AttemptStatus.CANCELLED, AttemptStatus.EXPIRED)


#: The states in which nobody can say yet whether a change took.
_UNDECIDED = (
    AttemptStatus.APPROVED,
    AttemptStatus.SUBMITTING,
    AttemptStatus.PENDING_CONFIRM,
    AttemptStatus.UNKNOWN,
)


@dataclass(frozen=True)
class PlacedCall:
    """One ledger row a plan's totals read: an order, or a change to one."""

    attempt_id: str
    action: str
    status: str
    order: BrokerOrder
    parent_id: str | None = None
    vendor_order_id: str | None = None
    filled_qty: Decimal | None = None
    avg_price: Decimal | None = None
    #: Whether what ended the order said how much of it had filled.
    fill_final: bool = False
    plan_id: str | None = None

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> PlacedCall:
        return cls(
            attempt_id=str(row["attempt_id"]),
            action=str(row.get("action") or ""),
            status=str(row.get("status") or ""),
            order=BrokerOrder.from_json(row.get("order_json") or {}),
            parent_id=str(row["parent_attempt_id"])
            if row.get("parent_attempt_id")
            else None,
            vendor_order_id=row.get("vendor_order_id"),
            filled_qty=row.get("filled_qty"),
            avg_price=row.get("avg_fill_price"),
            fill_final=bool(row.get("fill_final")),
            plan_id=str(row["plan_id"]) if row.get("plan_id") else None,
        )

    @property
    def took(self) -> bool:
        """Whether the call could have put anything in the market. A change
        turned down leaves the order as it was, whatever fill its answer
        repeats; an order turned down may have filled in part first."""
        if self.status not in NEVER_OUT:
            return True
        return self.action != OrderAction.REPLACE and bool(self.filled_qty)

    @property
    def over(self) -> bool:
        """Whether what filled is known to be all that ever will. An order that
        ended with no word on its fills may have traded since it was last read;
        a staged instruction trades under an id of its own."""
        if self.status in NEVER_OUT:
            return True
        return self.status in _ENDED and (
            self.fill_final or self.action == OrderAction.STAGE
        )


def changed(order: BrokerOrder, change: BrokerOrder) -> BrokerOrder:
    """``order`` as it stands once ``change`` is taken. A change names only what
    it changes, or restates the whole order, so whatever it says wins."""
    said = {
        name: value
        for name in (
            "instrument",
            "side",
            "qty",
            "notional",
            "limit_price",
            "stop_price",
            "order_type",
        )
        if (value := getattr(change, name)) is not None
    }
    if change.asset_class != "other":
        said["asset_class"] = change.asset_class
    # Sized one way or the other, never by what the other said before.
    if "notional" in said:
        said.setdefault("qty", None)
    elif "qty" in said:
        said["notional"] = None
    return order.model_copy(update=said)


@dataclass(frozen=True)
class Used:
    """What a plan's orders have taken from it, each None where an order's
    size or value cannot be told."""

    quantity: Decimal | None = Decimal(0)
    value: Decimal | None = Decimal(0)

    def plus(self, other: Used) -> Used:
        def add(a: Decimal | None, b: Decimal | None) -> Decimal | None:
            return None if a is None or b is None else a + b

        return Used(add(self.quantity, other.quantity), add(self.value, other.value))


def _most(
    filled: Decimal, spent: Decimal, versions: Sequence[tuple[Decimal, Decimal]]
) -> Decimal:
    """The most an order can come to that has ``filled`` for ``spent``, given
    the size and unit price of each of its ``versions``, oldest first.

    Any of the rest may have met any version while it stood, in their order:
    50 bought at 10 and the last 50 at 5, never all 100 at whichever was
    dearer. The dearest way fills each version to its size or not at all.
    """
    reached = {filled: spent}
    for size, price in versions:
        if ways := [c + (size - f) * price for f, c in reached.items() if f < size]:
            reached[size] = max(*ways, reached.get(size, Decimal(0)))
    return max(reached.values())


@dataclass(frozen=True)
class OrderChain:
    """One order with every change made to it, oldest first.

    A change means nothing without the ones before it, so the chain is both
    what a plan counts and what a new change is judged against. A quantity in
    a change is the whole order's, what already filled included.
    """

    calls: tuple[PlacedCall, ...]

    @property
    def root_id(self) -> str:
        return self.calls[0].attempt_id

    @property
    def undecided(self) -> bool:
        """Whether a change is out that nobody can say took."""
        return any(call.status in _UNDECIDED for call in self.calls[1:])

    @property
    def _took(self) -> list[PlacedCall]:
        root, *changes = self.calls
        return [root, *(c for c in changes if c.took)]

    def _versions(self) -> list[BrokerOrder]:
        """Every way the order may have stood, oldest first. One change nobody
        can say took leaves both ways open to the next."""
        root, *changes = self._took
        versions = stands = [root.order]
        for change in changes:
            after = [changed(order, change.order) for order in stands]
            # Each way once, the latest last: a change sent again and again
            # with no word on it would double them every time.
            after = [o for i, o in enumerate(after) if o not in after[i + 1 :]]
            if change.status in _UNDECIDED:
                stands = [*(o for o in stands if o not in after), *after]
            else:
                stands = after
            versions = [*versions, *after]
        return versions

    @property
    def stands(self) -> BrokerOrder:
        """The order with every change so far taken."""
        return self._versions()[-1]

    @property
    def used(self) -> Used:
        """What the order holds of its plan: all it could still trade while it
        is open, and what filled once it is not."""
        rows, versions = self._took, self._versions()
        if len({row.vendor_order_id for row in rows if row.vendor_order_id}) > 1:
            # A brokerage that answers a change with another order: whether the
            # new one's size includes what the old one filled is not known.
            return Used(None, None)
        if not all(map(_sized_one_way, versions)):
            return Used(None, None)
        best = max(rows, key=lambda row: row.filled_qty or Decimal(0))
        filled, sizes = best.filled_qty or Decimal(0), [v.qty for v in versions]
        # What one unit comes to in each version. A fill with no price of its
        # own met one of them.
        each = [_unit_value(v) for v in versions]
        paid = _times(best.avg_price, _multiplier(versions[-1])) or (
            None if None in each else max(each)
        )
        spent = _times(filled, paid) if filled else Decimal(0)
        if any(row.over for row in rows):
            return Used(filled, spent)
        if None in sizes:
            # Sized by money, which a change to it is not known to keep.
            worst = worst_value(versions[0]) if len(versions) == 1 else None
            known = worst is not None and spent is not None
            return Used(None, max(worst, spent) if known else None)
        value = None
        if spent is not None and None not in each:
            rest = list(zip(sizes, each, strict=True))
            if best.avg_price:
                value = _most(filled, spent, rest)
            else:
                # A fill with no price of its own is one of the ways.
                value = max(spent, _most(Decimal(0), Decimal(0), rest))
        return Used(max(*sizes, filled), value)


def used_by(chains: Iterable[OrderChain]) -> Used:
    """What ``chains`` take from a plan together."""
    total = Used()
    for chain in chains:
        total = total.plus(chain.used)
    return total


# -- the check ---------------------------------------------------------------


#: The miss of a sell nobody can say is only of what the account holds.
MAY_SHORT = "may_short"


@dataclass(frozen=True)
class Miss:
    """Why one plan does not cover an order. ``code`` is what the card words,
    ``params`` what it fills in, and ``rank`` how far the order got, so the
    plan that came closest is the one named."""

    code: str
    rank: int
    params: dict[str, str] = field(default_factory=dict)


def why_not(
    terms: PlanTerms,
    order: BrokerOrder,
    *,
    brokerage: str | None,
    after: Used,
    closes: bool,
    now: datetime | None = None,
) -> Miss | None:
    """The first limit ``order`` breaks, or None when the plan covers it whole.

    ``after`` is what the plan's orders take together once this one is out,
    and ``closes`` whether a sell is known to give up only what the account
    holds: many brokerages take a short sale as a sell like any other.
    Identity comes before size, so the reason named is one the user can act on.
    """
    if terms.expired(now):
        return Miss("expired", 0)
    if order.mode == OrderMode.PAPER and terms.mode != "paper":
        return Miss("paper", 0)
    if order.mode != OrderMode.PAPER and terms.mode != "live":
        return Miss("live", 0)
    is_for = traded(order)
    if terms.symbols is not None or terms.markets is not None:
        if is_for.symbol is None:
            return Miss("unnamed", 1)
        if terms.symbols is not None and is_for.symbol not in terms.symbols:
            return Miss("symbol", 1, {"symbol": is_for.symbol})
        if terms.markets is not None and is_for.market not in terms.markets:
            return Miss("symbol", 1, {"symbol": is_for.symbol})
    if order.asset_class == "option_combo" or (
        order.instrument is not None and order.instrument.kind == "combo"
    ):
        return Miss("several_legs", 2)
    if terms.asset_classes is not None and order.asset_class not in terms.asset_classes:
        return Miss(
            "unnamed" if order.asset_class == "other" else "asset_class",
            2,
            {} if order.asset_class == "other" else {"asset_class": order.asset_class},
        )
    if terms.brokerage is not None and brokerage != terms.brokerage:
        return Miss("brokerage", 3)
    if terms.account is not None and order.account_ref.strip() != terms.account:
        return Miss("account", 3)
    if order.side is None or order.order_type is None or not _sized_one_way(order):
        return Miss("unread", 4)
    if ("buy" if order.side in _BUYS else "sell") not in terms.sides:
        return Miss("side", 4, {"side": order.side})
    if order.side == "sell_short" and not terms.allow_short:
        return Miss("short", 4)
    if miss := _over(terms, order, is_for, after):
        return miss
    # Last, so what is held is read only for an order it alone could stop.
    if order.side == "sell" and not (terms.allow_short or closes):
        return Miss(MAY_SHORT, 9)
    return None


def _over(
    terms: PlanTerms, order: BrokerOrder, is_for: Traded, after: Used
) -> Miss | None:
    """The price, size or money limit ``order`` breaks."""
    ceiling = terms.max_buy_price if order.side in _BUYS else None
    floor = terms.min_sell_price if order.side not in _BUYS else None
    if ceiling is not None or floor is not None or terms.max_value is not None:
        currency = is_for.currency or (
            order.notional.currency if order.notional else None
        )
        if currency != terms.currency:
            return Miss("currency", 5, {"currency": terms.currency or ""})
    price = order.limit_price if order.order_type in _LIMIT_BOUND else None
    if (ceiling is not None or floor is not None) and not price:
        return Miss("no_limit_price", 6)
    if ceiling is not None and price > ceiling:
        return Miss("buy_price", 7, _numbers(price, ceiling, terms))
    if floor is not None and price < floor:
        return Miss("sell_price", 7, _numbers(price, floor, terms))
    if terms.max_quantity is not None:
        if order.qty is None:
            return Miss("no_quantity", 6)
        if after.quantity is None:
            return Miss("uncounted", 6)
        if after.quantity > terms.max_quantity:
            return Miss(
                "quantity",
                8,
                {
                    "limit": plain(terms.max_quantity),
                    "left": plain(
                        max(
                            terms.max_quantity - (after.quantity - order.qty),
                            Decimal(0),
                        )
                    ),
                },
            )
    if terms.max_value is not None:
        if not price:
            return Miss("no_limit_price", 6)
        if order.side not in _BUYS and order.qty is not None:
            return Miss("sell_value", 6)
        if worst_value(order) is None:
            return Miss("no_value", 6)
        if after.value is None:
            return Miss("uncounted", 6)
        if after.value > terms.max_value:
            return Miss("value", 8, _numbers(after.value, terms.max_value, terms))
    return None


def _numbers(asked: Decimal, limit: Decimal, terms: PlanTerms) -> dict[str, str]:
    return {
        "asked": plain(asked),
        "limit": plain(limit),
        "currency": terms.currency or "",
    }


# -- in words, for the agent -------------------------------------------------

#: Why an order asked while a plan was in force, for the agent; the card has
#: its own wording of the same codes.
MISS_WORDS = {
    "symbol": "the plan does not cover {symbol}",
    "unnamed": "its brokerage does not name the instrument in a way a plan can match",
    "several_legs": "a plan covers no order with several legs",
    "asset_class": "the plan does not cover this kind of instrument",
    "brokerage": "the plan is for another brokerage",
    "account": "the plan is for another account",
    "unread": "the order could not be read whole",
    "side": "the plan does not cover this side",
    "short": "the plan allows no short sales",
    "may_short": "it could sell more than the account holds, and the plan allows no short sales",
    "currency": "the plan's limits are in {currency}",
    "no_limit_price": "it has no limit price to hold to the plan's",
    "no_quantity": "it has no quantity to hold to the plan's",
    "no_value": "what it comes to cannot be worked out",
    "sell_value": "a sell can bring in more than its limit price, so max_value cannot hold it",
    "uncounted": "an order already under the plan cannot be counted, so what is left is not known",
    "buy_price": "{asked} is above the plan's {limit} {currency}",
    "sell_price": "{asked} is below the plan's {limit} {currency}",
    "quantity": "only {left} of the plan's {limit} is left",
    "value": "it would bring the plan to {asked}, above its {limit} {currency}",
}


def miss_words(miss: Mapping[str, Any]) -> str:
    template = MISS_WORDS.get(str(miss.get("code")), "the plan does not cover it")
    try:
        return template.format(**(miss.get("params") or {}))
    except (KeyError, IndexError):
        return "the plan does not cover it"


def in_words(terms: PlanTerms) -> str:
    """The plan on one line, each limit that applies and none that does not."""
    money = terms.currency or ""
    what = (
        ", ".join(terms.symbols)
        if terms.symbols
        else f"any {'/'.join(m.upper() for m in terms.markets)} listing"
        if terms.markets
        else "anything"
    )
    kinds = "any kind" if terms.asset_classes is None else "/".join(terms.asset_classes)
    # A limit on one way alone leaves the other open, which is said.
    priced = terms.max_buy_price or terms.min_sell_price
    parts = [
        f"{terms.mode} {', '.join(terms.sides)} {what} ({kinds})",
        *(
            [f"short sales {'allowed' if terms.allow_short else 'not allowed'}"]
            if "sell" in terms.sides
            else []
        ),
        *(
            [f"buys at {plain(terms.max_buy_price)} {money} or less"]
            if terms.max_buy_price
            else ["buys at any price"]
            if priced and "buy" in terms.sides
            else []
        ),
        *(
            [f"sells at {plain(terms.min_sell_price)} {money} or more"]
            if terms.min_sell_price
            else ["sells at any price"]
            if priced and "sell" in terms.sides
            else []
        ),
        *(
            [f"{plain(terms.max_quantity)} units in total"]
            if terms.max_quantity
            else []
        ),
        *([f"{plain(terms.max_value)} {money} in total"] if terms.max_value else []),
        *([f"at {terms.brokerage}"] if terms.brokerage else []),
        *([f"account {terms.account}"] if terms.account else []),
        *(["in every workspace"] if not terms.this_workspace_only else []),
        f"until {terms.expires_at.isoformat()}"
        if terms.expires_at
        else "until the user stops it",
    ]
    return "; ".join(parts)


def left_words(terms: PlanTerms, used: Used) -> str | None:
    """What is left of the plan's totals, None for one with neither."""
    parts = []
    if terms.max_quantity is not None and used.quantity is not None:
        left = max(terms.max_quantity - used.quantity, Decimal(0))
        parts.append(f"{plain(left)} of {plain(terms.max_quantity)} units left")
    if terms.max_value is not None and used.value is not None:
        left = max(terms.max_value - used.value, Decimal(0))
        parts.append(f"{plain(left)} of {plain(terms.max_value)} {terms.currency} left")
    return ", ".join(parts) or None


def asked_short(row: Mapping[str, Any]) -> bool:
    """Whether the agent asked for short sales, which the user alone turns on."""
    return bool(row["proposed_terms"].get("allow_short"))


def was_edited(row: Mapping[str, Any]) -> bool:
    """Whether the user changed the limits, which leaves ``reason`` telling of
    others. Leaving short sales off is an answer, not a change."""
    asked, holds = row["proposed_terms"], row["terms"]
    if asked_short(row):
        asked, holds = ({**t, "allow_short": None} for t in (asked, holds))
    return asked != holds


def ending(account: str) -> str:
    """An account as words that are not the user's own screen name it."""
    return f"ending {account[-4:]}"


def plan_words(row: Mapping[str, Any]) -> dict[str, str]:
    """A plan's name and reason with its account masked. They are the agent's
    words, which can name it, and still name the one it asked for once the
    user picks another."""
    words = {"name": row["name"], "reason": row["reason"]}
    for terms in (row["terms"], row["proposed_terms"]):
        if account := terms.get("account"):
            words = {k: v.replace(account, ending(account)) for k, v in words.items()}
    return words
