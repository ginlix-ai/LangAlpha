"""What the agent is told about trading, derived from the user's settings.

Read off the binding plans the resolve makes for the servers the workspace is
configured with, never off the tools a turn managed to bind: a lapsed grant, a
connection waiting on re-auth or order tools the turn budget dropped change no
setting, and a rule that followed them would tell the model mid-thread that it
changed. The same plans stamp each order tool's approval, so the rule and the
interrupt read one resolution.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from src.config.env import EGRESS_RELAY_SECRET, PUBLIC_APP_URL
from src.server.services.brokerage_capabilities import OrderMode
from src.server.services.trading_permission import (
    REAL_MONEY_MODES,
    RationaleRule,
    TradingLevels,
    TradingPermission,
)

if TYPE_CHECKING:
    from src.server.services.mcp_config import ResolvedMCP


#: Where the user changes the level, for the agent to send them; the web app's
#: ``TRADING_PERMISSION_HREF`` names the same page. Absolute, since the reply
#: may be read in a channel rather than in the app.
TRADING_SETTINGS_URL = f"{PUBLIC_APP_URL}/settings?tab=trading#trading-permission"


@dataclass(frozen=True)
class TradingRule:
    level: TradingPermission
    #: Servers whose live or staged order tool asks where the level would let
    #: the order out. Named by server, the name in the model's own tool names.
    asks_on: tuple[str, ...] = ()
    #: The level for simulated accounts, None where it says nothing the agent
    #: needs: no paper order tool, or paper orders going out unasked.
    paper: TradingPermission | None = None
    #: Whether orders say what they rest on, None for a mode no order tool
    #: here has.
    rationale: RationaleRule | None = None
    paper_rationale: RationaleRule | None = None


def trading_rule(resolved: ResolvedMCP | None) -> TradingRule | None:
    """The rule, or None when no configured server can place an order it has
    something to say about as a direct tool.

    Without the relay secret nothing on this deployment binds directly, so
    there is no order the rule could be about.
    """
    if resolved is None or not EGRESS_RELAY_SECRET:
        return None
    levels: TradingLevels | None = None
    modes: set[str] = set()
    asking: set[str] = set()
    for server, plan in resolved.binding_plans_by_name.items():
        for tool, answer in plan.by_tool.items():
            order = answer.order
            if order is None or tool not in plan.direct:
                continue
            # Every row comes from one catalog read, which adds the same
            # levels to each, so the plans cannot name two.
            levels = plan.trading
            modes.add(order.mode)
            if order.mode in REAL_MONEY_MODES and order.approval and not order.preapproval:
                asking.add(server)
    if levels is None:
        return None
    real = bool(modes.intersection(REAL_MONEY_MODES))
    simulated = OrderMode.PAPER in modes
    paper = levels.paper if simulated and levels.paper.asks else None
    if paper is None and not real and levels.paper_rationale is RationaleRule.OPTIONAL:
        return None
    # A level that asks about every order names no one brokerage.
    lets_out = levels.live.needs_agreement
    return TradingRule(
        levels.live,
        tuple(sorted(asking)) if lets_out else (),
        paper,
        rationale=levels.live_rationale if real else None,
        paper_rationale=levels.paper_rationale if simulated else None,
    )


def with_trading_rule(
    user_profile: dict[str, Any] | None, rule: TradingRule | None
) -> dict[str, Any] | None:
    """The profile the agent is built with, naming the rule when there is one;
    a copy, since the cached profile is shared.

    Named even when the profile read did not answer, since this turn's order
    tools are stamped from the same plans either way; a profile holding only
    the rule reads downstream as that unanswered read.
    """
    if rule is None:
        return user_profile
    return {**(user_profile or {}), **profile_keys(rule)}


def profile_keys(rule: TradingRule | None) -> dict[str, Any]:
    """The profile keys that name the rule, in the order the block reads
    them; none without a rule."""
    if rule is None:
        return {}
    keys: dict[str, Any] = {
        "trading_permission": rule.level.value,
        "trading_settings_url": TRADING_SETTINGS_URL,
    }
    if rule.paper is not None:
        keys["trading_paper_permission"] = rule.paper.value
    if rule.asks_on:
        keys["trading_asks_on"] = list(rule.asks_on)
    if rule.rationale is not None:
        keys["trading_rationale"] = rule.rationale.value
    if rule.paper_rationale is not None:
        keys["trading_paper_rationale"] = rule.paper_rationale.value
    return keys
