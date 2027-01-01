"""The user's trading permission: what the agent may do with orders unasked.

Two levels per user, one for real money and one for simulated accounts, above
every brokerage connection's own approval switches. Live orders and staged
instructions follow the first; an order goes by the second only where the
brokerage's own tool says it is simulated.

The server enforces the levels. ``no_trading`` lets nothing new out, a
cancellation apart; ``approve_each`` puts every order to the user;
``plan_first`` lets out an order that fits a trading plan the user approved
(``src.packs.finance.trading_plans``) and asks about the rest; ``autonomous``
asks about nothing. How the agent should behave at a level reaches it as prompt
context, where the user's own words in a conversation can narrow it. Nothing
said in a conversation widens it, because the agent reads text it did not get
from the user.

The two live levels that let an order out unasked hold only while the agreement
the user accepted is the current one. A stale acceptance reads as the default,
so raising ``TRADING_AGREEMENT_VERSION`` puts every such user back to approving
each order until they agree again. Simulated money needs no agreement, and a
user who never chose a paper level is at ``autonomous``.

The levels and each connection's per-mode switches together are finance's
approval scheme (``src.server.services.connector_families.ApprovalScheme``),
which the binder asks whether an order tool's calls stop for the user. One
rule answers it (``order_approval_map``): the level decides, and the row's
switch can only add a question.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum

from src.server.services.brokerage_capabilities import OrderMode


class TradingPermission(str, Enum):
    NO_TRADING = "no_trading"
    APPROVE_EACH = "approve_each"
    PLAN_FIRST = "plan_first"
    AUTONOMOUS = "autonomous"

    @property
    def asks(self) -> bool:
        """An order stops for the user at this level, unless an approved
        plan covers it where the level takes plans."""
        return self is not TradingPermission.AUTONOMOUS

    @property
    def holds(self) -> bool:
        """Every order stops at this level, so a connection's own switch has
        nothing left to answer."""
        return self.asks and not self.takes_plans

    @property
    def blocks(self) -> bool:
        """Nothing but a cancellation goes out, asked for or not."""
        return self is TradingPermission.NO_TRADING

    @property
    def takes_plans(self) -> bool:
        """A trading plan the user approved lets out the orders it covers."""
        return self is TradingPermission.PLAN_FIRST

    @property
    def needs_agreement(self) -> bool:
        """The live level lets an order out with no approval of its own."""
        return self in (TradingPermission.PLAN_FIRST, TradingPermission.AUTONOMOUS)

    @property
    def rank(self) -> int:
        """Least to most the agent may do with orders on its own."""
        return _RANK[self]


_RANK = {level: at for at, level in enumerate(TradingPermission)}

DEFAULT_TRADING_PERMISSION = TradingPermission.APPROVE_EACH
#: What a user who never chose a paper level has.
DEFAULT_PAPER_PERMISSION = TradingPermission.AUTONOMOUS
TRADING_AGREEMENT_VERSION = 1


def agreement_stamp(level: TradingPermission) -> int | None:
    """How the acceptance behind ``level`` is stored, None where it needs none.

    ``plan_first`` once let every order out, and a server from before plans
    still reads it so. Its acceptance is stored as one that server does not
    know, so there, beside this one or after a rollback, each order asks.
    """
    if not level.needs_agreement:
        return None
    stamp = TRADING_AGREEMENT_VERSION
    return -stamp if level is TradingPermission.PLAN_FIRST else stamp


def effective_permission(
    level: object, agreement_version: object
) -> TradingPermission:
    """The live level a stored row grants today.

    Anything unreadable, and a level whose agreement is not the current one,
    answers the default: the failure mode of this reading is an order that asks.
    """
    try:
        parsed = TradingPermission(level)
    except ValueError:
        return DEFAULT_TRADING_PERMISSION
    if parsed.needs_agreement and agreement_version not in (
        TRADING_AGREEMENT_VERSION,
        agreement_stamp(parsed),
    ):
        return DEFAULT_TRADING_PERMISSION
    return parsed


def effective_paper_permission(level: object) -> TradingPermission:
    """The paper level a stored row grants: the default until one is chosen,
    and asking for a word this build cannot read."""
    if level is None:
        return DEFAULT_PAPER_PERMISSION
    try:
        return TradingPermission(level)
    except ValueError:
        return TradingPermission.APPROVE_EACH


class RationaleRule(str, Enum):
    """Whether an order says what it rests on."""

    #: The agent is told to leave it out, and one it sends is dropped.
    OFF = "off"
    OPTIONAL = "optional"
    #: A new order without a written reason is not sent.
    REQUIRED = "required"


def rationale_rule(stored: object) -> RationaleRule:
    """The rule a stored row holds: optional until one is chosen, and for a
    word this build cannot read."""
    try:
        return RationaleRule(stored)
    except ValueError:
        return RationaleRule.OPTIONAL


@dataclass(frozen=True)
class TradingLevels:
    """A user's standing under the scheme: a level for real money and one for
    simulated accounts, and what each asks an order to be written up with."""

    live: TradingPermission = DEFAULT_TRADING_PERMISSION
    paper: TradingPermission = DEFAULT_PAPER_PERMISSION
    live_rationale: RationaleRule = RationaleRule.OPTIONAL
    paper_rationale: RationaleRule = RationaleRule.OPTIONAL

    @property
    def value(self) -> str:
        """The live level's word, which the catalog has always sent."""
        return self.live.value

    def of(self, mode: object) -> TradingPermission:
        """The level that speaks for ``mode``: only an order known to be
        simulated goes by the paper one."""
        return self.paper if mode == OrderMode.PAPER else self.live

    def rationale_of(self, mode: object) -> RationaleRule:
        """The rationale rule for ``mode``, split as ``of`` splits the levels."""
        return self.paper_rationale if mode == OrderMode.PAPER else self.live_rationale


#: Every order mode, in the order a connection's switches are offered.
ORDER_MODES = tuple(m.value for m in OrderMode)

#: The modes the live level speaks for.
REAL_MONEY_MODES = tuple(m.value for m in OrderMode if m is not OrderMode.PAPER)


def level_of(row: Mapping[str, object] | None) -> TradingLevels:
    """The levels a catalog read added to ``row``.

    The one place they are judged, so every reader of them, the catalog echo
    included, reads the answer the switches were resolved under. A row read
    without them carries no column, and reads as a user who never chose.
    """
    if not row:
        return TradingLevels()
    return TradingLevels(
        live=effective_permission(
            row.get("trading_level"), row.get("trading_agreement_version")
        ),
        paper=effective_paper_permission(row.get("trading_paper_level")),
        live_rationale=rationale_rule(row.get("trading_rationale_rule")),
        paper_rationale=rationale_rule(row.get("trading_paper_rationale_rule")),
    )


def order_approval_map(stored: object, levels: TradingLevels) -> dict[str, bool]:
    """A row's per-mode approval switches as they hold under the user's levels.

    The level answers first. One that asks holds its modes on whatever the row
    stored, and one that does not leaves them off unless the row asks for this
    connection. So a connection's switch can add a question but never take one
    away: only the level does that, and a ``false`` stored before the levels
    existed no longer lets an order through unasked.
    """
    overrides = order_approval_overrides(stored)
    return {
        mode: levels.of(mode).asks or overrides.get(mode, False)
        for mode in ORDER_MODES
    }


def plan_modes(stored: object, levels: TradingLevels) -> frozenset[str]:
    """The modes in which an approved trading plan can answer for an order.

    A connection whose own switch asks keeps asking: the user turned that on
    for this brokerage, and a plan is a wider answer than it.
    """
    overrides = order_approval_overrides(stored)
    return frozenset(
        mode
        for mode in ORDER_MODES
        if levels.of(mode).takes_plans and not overrides.get(mode, False)
    )


def order_approval_refusal(
    changes: Mapping[str, bool], levels: TradingLevels
) -> str | None:
    """Why a change to a row's approval switches cannot be stored, or None.

    Turning a switch on is always allowed, since it can only add a question.
    Turning one off is refused while its level puts every order to the user:
    taking that question away is the trading permission's to do, behind its
    agreement where money is real. Where the level takes plans, off hands the
    connection back to them.
    """
    unasked = sorted(
        mode for mode, asks in changes.items() if not asks and levels.of(mode).holds
    )
    if not unasked:
        return None
    return (
        f"{', '.join(unasked)} orders ask under your trading permission; "
        "change it in Settings to let them run without asking"
    )


def order_approval_overrides(stored: object) -> dict[str, bool]:
    """The modes a row answers for itself, and nothing the rule fills in.

    ``stored`` is whatever the column holds: the map, nothing at all, or the
    single boolean rows carried before the modes were split apart, which reads
    as the answer for live orders alone. This is what a write merges onto, so a
    mode the row never set keeps following the level rather than a value
    nobody chose.
    """
    if isinstance(stored, bool):
        return {"live": stored}
    if not isinstance(stored, Mapping):
        return {}
    return {
        mode.value: bool(stored[mode.value])
        for mode in OrderMode
        if stored.get(mode.value) is not None
    }


def order_approval_to_store(
    stored: object, changes: Mapping[str, bool]
) -> dict[str, bool]:
    """The map a write stores once ``changes`` land on ``stored``.

    A live or staged switch is kept only while it asks. Off is what the level
    answers anyway, and a build from before the level reads a stored ``false``
    as never asking, so a rollback, or the old build finishing its turns during
    a deploy, would send those orders unasked.
    """
    merged = {
        **order_approval_overrides(stored),
        **{k: bool(v) for k, v in changes.items()},
    }
    return {
        mode: asks
        for mode, asks in merged.items()
        if asks or mode not in REAL_MONEY_MODES
    }
