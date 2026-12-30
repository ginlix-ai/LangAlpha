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

from src.packs.finance.brokerage_curation import CURATION, UNCURATED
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

    ``default_on`` is whether the consent dialog opens with the group ticked.

    ``rung`` marks a group as one of the steps between reading and placing.
    Which of them a broker has is the first thing someone wants off a row --
    paper, preview, staged, live -- and it is a fact about the group rather than
    a reading of its key, so it travels rather than being inferred client-side.
    """

    key: str
    order: int
    tone: str
    rung: bool = False
    default_on: bool = True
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
    # Saved chart setups: the layouts and the indicators and drawings on them,
    # read and changed. Display state the user arranged, with no money in it.
    CapabilityGroup(key="charts", order=45, tone="neutral"),
    CapabilityGroup(
        key="account", order=50, tone="caution", words="account and positions"
    ),
    # Everyday money, which a broker that is also a bank serves beside the
    # investments. Its own switch, and off until chosen: someone sharing a
    # portfolio has not said to share what they spend.
    CapabilityGroup(
        key="banking",
        order=55,
        tone="caution",
        default_on=False,
        words="bank accounts and cards",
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
        default_on=False,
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

    action: OrderAction | None
    mode: OrderMode
    asset_class: AssetClass = "other"


# Vendor names verbatim, the spelling the relay compares against. Every name
# here is also in ``CURATION`` under a rung group, which is what keeps consent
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
    for brokerage, tools in CURATION.items()
}
# The order tools are read off the curation, so a brokerage with order tools
# and no curation would have them treated as ordinary tools.
if _ORDER_TOOLS.keys() - CURATION.keys():
    raise RuntimeError(
        f"order tools for uncurated brokerages: {sorted(_ORDER_TOOLS.keys() - CURATION.keys())}"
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
    and paper, robinhood live, IBKR live and staged, and Webull staged.
    """
    policy = curation(brokerage)
    if not policy:
        return ()
    modes = {t.mode for t in policy.actions.values()}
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
