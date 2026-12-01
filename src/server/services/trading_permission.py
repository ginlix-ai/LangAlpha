"""The user's trading permission: whether their real-money orders stop for approval.

One level per user, above every brokerage connection's own approval switches.
The server enforces exactly one thing off it, whether a live order or a staged
instruction stops for the user's approval; how the agent should behave at the
level reaches it as prompt context, where the user's own words in a conversation
can override it. Nothing said in a conversation lifts the approval step, because
the agent reads text it did not get from the user. Paper orders spend nothing
and keep their own per-connection switch whatever the level.

The two levels that skip approval hold only while the agreement the user
accepted is the current one. A stale acceptance reads as the default, so
raising ``TRADING_AGREEMENT_VERSION`` puts every such user back to approving
each order until they agree again.

The level and each connection's per-mode switches together are finance's
approval scheme (``src.server.services.connector_families.ApprovalScheme``),
which the binder asks whether an order tool's calls stop for the user. One
rule answers it (``order_approval_map``): for live orders and staged
instructions the level decides and the row's switch can only add a question,
while a simulated account asks only when its own switch does.
"""

from __future__ import annotations

from collections.abc import Mapping
from enum import Enum

from src.server.services.brokerage_capabilities import OrderMode


class TradingPermission(str, Enum):
    NO_TRADING = "no_trading"
    APPROVE_EACH = "approve_each"
    PLAN_FIRST = "plan_first"
    AUTONOMOUS = "autonomous"

    @property
    def asks(self) -> bool:
        """Live orders and staged instructions stop for the user at this level."""
        return self in (TradingPermission.NO_TRADING, TradingPermission.APPROVE_EACH)

    @property
    def needs_agreement(self) -> bool:
        return not self.asks


DEFAULT_TRADING_PERMISSION = TradingPermission.APPROVE_EACH
TRADING_AGREEMENT_VERSION = 1


def effective_permission(
    level: object, agreement_version: object
) -> TradingPermission:
    """The level a stored row grants today.

    Anything unreadable, and a level whose agreement is not the current one,
    answers the default: the failure mode of this reading is an order that asks.
    """
    try:
        parsed = TradingPermission(level)
    except ValueError:
        return DEFAULT_TRADING_PERMISSION
    if parsed.needs_agreement and agreement_version != TRADING_AGREEMENT_VERSION:
        return DEFAULT_TRADING_PERMISSION
    return parsed


#: Every order mode, in the order a connection's switches are offered.
ORDER_MODES = tuple(m.value for m in OrderMode)

#: The modes the user's trading permission speaks for. Paper spends nothing,
#: so its switch is the connection's alone at every level.
REAL_MONEY_MODES = tuple(m.value for m in OrderMode if m is not OrderMode.PAPER)


def level_of(row: Mapping[str, object] | None) -> TradingPermission:
    """The level a catalog read joined onto ``row``.

    The one place the joined level is judged, so every reader of it, the
    catalog echo included, reads the answer the switches were resolved under.
    A row read without the join carries neither column, and asks.
    """
    if not row:
        return DEFAULT_TRADING_PERMISSION
    return effective_permission(
        row.get("trading_level"), row.get("trading_agreement_version")
    )


def order_approval_map(stored: object, trading: TradingPermission) -> dict[str, bool]:
    """A row's per-mode approval switches as they hold under the user's level.

    For live orders and staged instructions the level answers first. One that
    asks holds both on whatever the row stored, and one that skips approval
    leaves them off unless the row asks for this connection. So a connection's
    switch can add a question but never take one away: only the agreement
    behind the level does that, and a ``false`` stored before the level
    existed no longer lets an order through unasked. Paper asks only when its
    own switch does.
    """
    overrides = order_approval_overrides(stored)
    return {
        mode: (trading.asks and mode in REAL_MONEY_MODES)
        or overrides.get(mode, False)
        for mode in (m.value for m in OrderMode)
    }


def order_approval_refusal(
    changes: Mapping[str, bool], trading: TradingPermission
) -> str | None:
    """Why a change to a row's approval switches cannot be stored, or None.

    Turning a switch on is always allowed, since it can only add a question.
    Turning live or staged off is refused while the level asks: taking a
    question away from real money is the trading permission's to do, behind
    its agreement.
    """
    if not trading.asks:
        return None
    unasked = sorted(
        mode for mode, asks in changes.items() if mode in REAL_MONEY_MODES and not asks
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
