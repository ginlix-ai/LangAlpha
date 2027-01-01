"""The adapter contract, the vendor lookup, and the parts of a result no vendor owns.

A refusal and a transport error look the same at every vendor because neither
came from one: the relay wrote the first and the tool runtime the second. Both
are settled here so an adapter only ever reads its own envelope.
"""

from __future__ import annotations

import json
import math
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Any, ClassVar

from src.server.services.brokerage_orders._coerce import norm_number
from src.server.services.brokerage_orders.models import (
    AttemptStatus,
    BrokerOrder,
    Failure,
    InstrumentRef,
    OrderMode,
    OrderOutcome,
)

# What the consent gate and the order gate put in a ToolMessage when a call
# is not permitted.
REFUSAL_PREFIX = "Refused:"

#: Every shape a tool result reaches us in: the mapping, the JSON text of one,
#: or the list of content blocks LangChain wraps it in -- and that list both as
#: a real list and as its JSON text. :func:`body_parts` is what reads all four.
ResultBody = str | Mapping[str, Any] | Sequence[Any] | None


class StatusReadError(Exception):
    """A status read the vendor did not answer, or answered unreadably.

    Distinct from an empty list on purpose: "the vendor has never heard of this
    order" is a fact reconciliation acts on, and a read that failed is not that
    fact. Conflating them would settle a live order as lost because a token
    expired, or because an envelope changed shape.
    """


class ListingIncomplete(Exception):
    """A vendor that claims more orders but names no next page to read.

    Raised from :meth:`OrderAdapter.next_page`. The pages already read still
    count, so an order found in them settles its attempt; what is lost is the
    right to read absence as evidence. That is why this is not a
    :class:`StatusReadError`, which discards the read whole.
    """


@dataclass(frozen=True)
class StatusQuery:
    """One read call that reports what the vendor has done with an order.

    ``carry`` is never sent. It holds what :meth:`OrderAdapter.next_page` needs
    when the read that names the order can only be built from an earlier
    answer, such as an account the vendor spells two ways. It is part of the
    key, so two such reads that share their first call stay two reads.
    """

    tool: str
    args: dict[str, Any] = field(default_factory=dict)
    carry: dict[str, Any] = field(default_factory=dict)

    def key(self) -> tuple:
        """Identity for de-duplication, so one read serves every attempt it covers."""
        return (
            self.tool,
            tuple(sorted((k, str(v)) for k, v in self.args.items())),
            tuple(sorted((k, str(v)) for k, v in self.carry.items())),
        )


@dataclass(frozen=True)
class MatchKey:
    """One order's identity as named fields, for pairing a call with a listing.

    Compared field by field rather than as one joined string, because the two
    sides do not always know the same fields. A vendor defaults a field the
    request left out and then lists its own value for it, and a book nulls a
    field the request did set; both are the same thing, one side knowing
    something the other never said. So a field absent on either side takes no
    part in the comparison, while a field both sides carry still tells two
    orders apart.

    An adapter builds a key only once it holds the fields that make two rows
    different orders rather than one, and answers None otherwise. A key
    therefore always carries those, and the comparison never rests on the
    optional few alone.
    """

    fields: tuple[tuple[str, str], ...]

    @classmethod
    def of(cls, **fields: str | None) -> MatchKey:
        """A key over the fields whose values are known, dropping the rest.

        An empty value is an absent one: a normalizer already spells "the
        vendor computes this one" and "the request never said it" the same
        blank way.
        """
        return cls(tuple(sorted((name, v) for name, v in fields.items() if v)))

    def matches(self, other: MatchKey | None) -> bool:
        """Whether the two agree on every field both of them name."""
        if other is None:
            return False
        mine, theirs = dict(self.fields), dict(other.fields)
        shared = mine.keys() & theirs.keys()
        return bool(shared) and all(mine[name] == theirs[name] for name in shared)


def order_size(order: BrokerOrder) -> str | None:
    """How big the order is, in the unit the caller chose, for a match key.

    One field, not two: an order states an amount or a count, and apart, a
    one-dollar order and a one-share order of the same stock would pass for
    each other, neither of them naming the field the other filled.
    """
    amount = norm_number(order.notional.amount if order.notional else None)
    if amount:
        return f"usd {amount}"
    shares = norm_number(order.qty)
    return f"qty {shares}" if shares else None


@dataclass(frozen=True)
class SubmissionStatus:
    """An exact account-scoped submission lookup, possibly before order creation."""

    account: str
    submission_id: str
    outcome: OrderOutcome


@dataclass(frozen=True)
class VendorOrder:
    """One order as the vendor's own list reports it.

    ``match_key`` is what pairs this row with an attempt the host never got an
    id for: the same field map an adapter derives from the request it sent, so
    the two are comparable without either side inventing a shared field.

    ``instrument`` is what the listing says the order is *for*, which is not
    always what the request could say: a brokerage that takes an opaque
    contract id and nothing else first names the symbol here. None whenever the
    listing adds nothing, which is the common case.
    """

    vendor_order_id: str
    outcome: OrderOutcome
    match_key: MatchKey | None = None
    placed_at: datetime | None = None
    instrument: InstrumentRef | None = None
    #: Its whole size as it stands, what already filled included: an edit made
    #: at the brokerage shows here alone. None where the listing gives none.
    qty: Decimal | None = None
    #: The order itself as the listing describes it, for an order no attempt
    #: of ours sent: what a watch records, so the ledger and its wakeup can
    #: name it, and the instrument it records is this order's own, so an
    #: adapter that fills this puts what the listing names there. None where
    #: the adapter cannot read a listed row as an order.
    order: BrokerOrder | None = None


class OrderAdapter(ABC):
    """One vendor's translation between its order tools and the neutral shapes."""

    vendor: ClassVar[str]
    #: An edit made at the brokerage places a new order and cancels the old
    #: one, under a new id and with nothing linking the two, so a cancel read
    #: back may be an edit rather than an end.
    edits_by_replace: ClassVar[bool] = False
    #: Keys :meth:`parse_request` reads as one field, the first one present
    #: winning, in any object of a request (the call's own and each leg's).
    request_aliases: ClassVar[tuple[tuple[str, ...], ...]] = ()

    async def enrich_submission(
        self, query: StatusQuery, submission: SubmissionStatus,
        read: Callable[[StatusQuery], Awaitable[ResultBody]],
    ) -> OrderOutcome:
        """Optional execution details from this same account and order."""
        return submission.outcome

    async def resolve_account(
        self, account: str, read: Callable[[StatusQuery], Awaitable[ResultBody]]
    ) -> tuple[OrderMode, str | None]:
        """Verify the execution mode and optional broker behind the connection."""
        return await self.account_mode(account, read), None

    async def account_mode(
        self, account: str, read: Callable[[StatusQuery], Awaitable[ResultBody]]
    ) -> OrderMode:
        raise StatusReadError("This brokerage cannot verify the account mode")

    def parse_result(
        self,
        tool: str,
        body: ResultBody,
        *,
        tool_status: str,
        request: BrokerOrder | None = None,
    ) -> OrderOutcome:
        """The vendor's answer, mapped onto the attempt lifecycle.

        The body is decoded once and everything no vendor owns is settled here,
        so :meth:`vendor_outcome` is only ever handed a call the vendor itself
        answered. ``tool_status`` is the ToolMessage status, "success" or
        "error".
        """
        envelope, text = body_parts(body)
        settled = _before_vendor(envelope, text, tool_status=tool_status, adapter=self)
        if settled is not None:
            return settled
        return self.vendor_outcome(tool, envelope, text, request)

    @abstractmethod
    def parse_request(self, tool: str, args: Mapping[str, Any]) -> BrokerOrder | None:
        """The order this call places, changes or cancels, or None if it is not one."""

    @abstractmethod
    def vendor_outcome(
        self,
        tool: str,
        envelope: dict[str, Any] | None,
        text: str,
        request: BrokerOrder | None,
    ) -> OrderOutcome:
        """This vendor's own answer, from the decoded body.

        ``envelope`` is None when the body was not JSON, which several vendors
        answer with. ``request`` is the parsed call, which is how route tokens
        the vendor never echoes reach the outcome.
        """

    @abstractmethod
    def status_query(
        self,
        order: BrokerOrder | None,
        *,
        vendor_order_id: str | None = None,
        route: Mapping[str, str] | None = None,
    ) -> StatusQuery | None:
        """The read call that reports this order's state, or None if there is none.

        Never an order tool: reconciliation reads, and a vendor with no read
        for this order's book answers None rather than a call that mutates one.
        """

    @abstractmethod
    def parse_status(
        self, query: StatusQuery, body: ResultBody
    ) -> list[VendorOrder] | SubmissionStatus:
        """The orders one status read returned, empty when it returned none.

        Takes the query as well as the answer because a vendor answers with
        less than it was asked: moomoo's paper list stamps a different market
        integer than the one a cancel has to send back.

        Raises :class:`StatusReadError` when the vendor did not answer, and also
        when it answered in a shape this adapter cannot read: absence from a list
        settles an order, so a list that was never parsed must not look empty.
        """

    def next_page(self, query: StatusQuery, body: ResultBody) -> StatusQuery | None:
        """The read that continues this one, or None when the vendor listed all it has.

        Absence is only evidence once the whole list has been read, so a vendor
        that pages has to say so here; the default is a vendor that answers in
        one page. Raises :class:`ListingIncomplete` when the vendor says it has
        more and names no page to ask for, which is neither the end of the list
        nor a read that can go on.
        """
        return None

    def watch_queries(self, account: str, vendor_order_id: str) -> list[StatusQuery]:
        """The reads that could find an order placed elsewhere, by its id alone.

        A watch knows the account and the id, not what kind of order it is, so
        this is every read the id could be listed under; the one that lists it
        decides the rest. Empty for a vendor whose orders a watch cannot find,
        which refuses the watch.
        """
        return []

    def sells_only_what_is_held(self, order: BrokerOrder) -> bool:
        """Whether this vendor never fills ``order``, a plain sell, past what
        the account holds, which would leave it short.

        Most fill it: a short sale there is a sell like any other. True only
        where the vendor keeps one apart from it, or for crypto, which every
        vendor here sells only out of what is held.
        """
        return order.asset_class == "crypto"

    def holdings_query(self, order: BrokerOrder) -> StatusQuery | None:
        """The read that says how much of what ``order`` sells is held, or
        None for a vendor whose answer this adapter cannot read."""
        return None

    def free_to_sell(self, order: BrokerOrder, body: ResultBody) -> Decimal | None:
        """How much of what ``order`` sells is held with no open order over it,
        out of :meth:`holdings_query`'s answer: zero where the account holds
        none, None where the answer does not say."""
        return None

    def absent_status(self, action: str | None) -> AttemptStatus | None:
        """The state an open attempt reaches by leaving a complete listing, or None.

        None keeps it open, which is right wherever a list keeps an order after
        it ends: one missing from it is unexplained, and settling it would state
        an outcome nobody reported. A vendor whose list carries only what is
        still pending drops an attempt when it ends there, sent on, deleted or
        expired, without saying which, and names here the state that records
        that much. ``action`` is the attempt's own, since a vendor can list one
        action's orders this way and not another's.
        """
        return None

    @abstractmethod
    def match_key(self, order: BrokerOrder | None) -> MatchKey | None:
        """The field map of an order we sent, comparable with a listed one.

        None when the request carries too little to identify itself, which is
        the honest answer: an attempt with no id and no key stays unresolved
        rather than being paired with a guess.
        """

    @abstractmethod
    def vendor_error(
        self, envelope: Mapping[str, Any] | None, text: str
    ) -> Failure | None:
        """The vendor's own refusal, when it sent one on the tool-error channel.

        A tool error is the transport's word at most brokerages, and that is
        what it stays here unless the adapter recognizes its vendor speaking:
        IBKR refuses an instruction with an error object and Robinhood with
        prose, and neither means the order never reached the venue.
        """


def argument_problem(
    args: Mapping[str, Any],
    *,
    parameters: Sequence[str] | None,
    aliases: Sequence[Sequence[str]] = (),
) -> str | None:
    """Why an order call cannot be shown to the user as the order the vendor
    would run, or None when it can.

    The approval card shows an adapter's reading of the call and the vendor
    runs its own, so every argument has to mean one thing to both. Refused:
    a key the tool's input schema does not declare (``parameters``, its
    top-level property names; None when they are unknown, which refuses),
    two keys of one object that a lenient parser reads as one
    (``colliding_keys``), two keys an adapter reads as one field
    (``aliases``, in any object of the call), and a number JSON cannot carry.
    """
    from src.server.services.egress.jsonrpc import colliding_keys

    if parameters is None:
        return "the tool's parameters are not known, so the order cannot be shown"
    declared = set(parameters)
    if extra := sorted(str(k) for k in args if k not in declared):
        return f"{extra[0]!r} is not a parameter of this tool"
    if (pair := colliding_keys(dict(args))) is not None:
        return f"{pair[0]!r} and {pair[1]!r} name the same field; send one"
    for node in _walk(args):
        if isinstance(node, float) and not math.isfinite(node):
            return "a number in the order is not finite"
        if not isinstance(node, Mapping):
            continue
        for group in aliases:
            present = [key for key in group if key in node]
            if len(present) > 1:
                return f"{present[0]!r} and {present[1]!r} are the same field; send one"
    return None


def _walk(value: Any) -> list[Any]:
    """Every value in a call's arguments, the arguments themselves first."""
    found: list[Any] = []
    stack = [value]
    while stack:
        node = stack.pop()
        found.append(node)
        if isinstance(node, Mapping):
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)
    return found


def adapter_for(vendor: str) -> OrderAdapter | None:
    """The adapter for a vendor key, or None where orders are not modeled yet."""
    # Imported here rather than at module scope: the vendor modules import this
    # one for the contract, so the registry has to resolve after they load.
    from src.server.services.brokerage_orders.ibkr import IbkrOrderAdapter
    from src.server.services.brokerage_orders.moomoo import MoomooOrderAdapter
    from src.server.services.brokerage_orders.robinhood import RobinhoodOrderAdapter
    from src.server.services.brokerage_orders.webull import WebullOrderAdapter

    match (vendor or "").strip().casefold():
        case "moomoo":
            return MoomooOrderAdapter()
        case "robinhood":
            return RobinhoodOrderAdapter()
        case "ibkr":
            return IbkrOrderAdapter()
        case "webull":
            return WebullOrderAdapter()
        case _:
            return None


def _block_text(block: Any) -> str:
    if isinstance(block, str):
        return block
    if isinstance(block, Mapping) and block.get("type") == "text":
        return str(block.get("text") or "")
    return ""


def _content_blocks(
    blocks: Sequence[Any], fallback: str = ""
) -> tuple[dict[str, Any] | None, str]:
    """The envelope inside a list of LangChain content blocks, plus its text."""
    inner = "".join(_block_text(block) for block in blocks).strip()
    if not inner:
        return None, fallback
    try:
        nested = json.loads(inner)
    except (ValueError, TypeError):
        return None, inner
    return (dict(nested) if isinstance(nested, Mapping) else None), inner


def body_parts(body: ResultBody) -> tuple[dict[str, Any] | None, str]:
    """A tool result split into the JSON envelope it carries and its plain text.

    A result reaches us as a mapping, as the JSON text of one, or as the list of
    content blocks LangChain wraps it in -- and that list arrives both as a real
    list and as its JSON text, depending on whether the caller read
    ``ToolMessage.content`` or something that had already serialized it. A
    refusal reaches us as prose, and has no envelope.
    """
    if body is None:
        return None, ""
    if isinstance(body, Mapping):
        return dict(body), ""
    if isinstance(body, Sequence) and not isinstance(body, (str, bytes)):
        return _content_blocks(body)
    text = str(body).strip()
    try:
        decoded = json.loads(text)
    except (ValueError, TypeError):
        return None, text
    if isinstance(decoded, Mapping):
        return dict(decoded), text
    if isinstance(decoded, list):
        return _content_blocks(decoded, fallback=text)
    return None, text


def pre_vendor_outcome(
    body: ResultBody,
    *,
    tool_status: str,
    adapter: OrderAdapter | None = None,
) -> OrderOutcome | None:
    """The outcome for a call no vendor answered on its own terms, or None.

    For a caller holding an undecoded body and no adapter to hand it to. An
    adapter's own :meth:`OrderAdapter.parse_result` decodes once and reaches
    the same rules directly.
    """
    return _before_vendor(*body_parts(body), tool_status=tool_status, adapter=adapter)


def _before_vendor(
    envelope: dict[str, Any] | None,
    text: str,
    *,
    tool_status: str,
    adapter: OrderAdapter | None,
) -> OrderOutcome | None:
    """A policy refusal is terminal and names no vendor code. A tool error is a
    transport failure, and a retry after one is a new attempt, never this one --
    unless the adapter recognizes its own vendor in the error, which is the one
    thing that can tell a call that never left from an order turned down."""
    if text.startswith(REFUSAL_PREFIX):
        return OrderOutcome(
            status=AttemptStatus.REFUSED,
            failure=Failure(kind="policy", message=text),
            raw=envelope or {},
        )
    if (tool_status or "").strip().casefold() != "error":
        return None
    refusal = adapter.vendor_error(envelope, text) if adapter is not None else None
    if refusal is not None:
        return OrderOutcome(
            status=AttemptStatus.REJECTED_BY_VENDOR,
            # A vendor that sent an object has it whole in ``raw``; one that
            # sent prose has nothing else to say what state it named.
            raw_status=None if envelope else (text or None),
            failure=refusal,
            raw=envelope or {},
        )
    return OrderOutcome(
        status=AttemptStatus.FAILED,
        failure=Failure(kind="transport", message=text or None),
        raw=envelope or {},
    )
