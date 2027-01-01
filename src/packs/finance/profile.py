"""What finance knows about the user: the investment profile, the trading
rule and the counts of their portfolio, watchlists and preferences."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any

from harness.agent.middleware.runtime_context.profile import line_text
from harness.agent.middleware.runtime_context.state import as_dict
from harness.agent.middleware.runtime_context.templates import render_template

if TYPE_CHECKING:
    from harness.agent.middleware.runtime_context.profile import ProfileSnapshot

_PROFILE_LABELS = {
    "portfolio_count": "Portfolio holdings",
    "prefs_set": "Preferences set",
}

#: The investment profile's structured keys, in the order the block lists them,
#: each under the label its line and its row share.
INVESTMENT_PROFILE_LABELS = {
    "investor_type": "Investor type",
    "experience": "Experience",
    "help_with": "Wants help with",
    "familiar_instruments": "Has traded",
    "risk_level": "Risk level",
    "horizon": "Holding horizon",
    "markets": "Markets",
    "asset_classes": "Wants to trade",
    "approaches": "Analysis approaches",
    "styles": "Investing styles",
    "sectors": "Sectors",
    "brokerages": "Brokerages",
}

#: The keys the turn runner adds from the binding plans that stamp this turn's
#: order tools, not from the platform reads, so they answer when those do not.
TRADING_KEYS = (
    "trading_permission",
    "trading_paper_permission",
    "trading_asks_on",
    "trading_rationale",
    "trading_paper_rationale",
    "trading_settings_url",
    "trading_order_skill",
)


def investment_lines(investment: Any) -> list[tuple[str, str]]:
    """(label, text) for each investment-profile key that holds a value, in
    the order the block lists them: the block's lines, and the fields its
    change rows are named by."""
    values = as_dict(investment)
    return [
        (label, text)
        for key, label in INVESTMENT_PROFILE_LABELS.items()
        if (text := line_text(values.get(key))) is not None
    ]


class _FinanceProfile:
    """Finance's lines of the profile block and the rule its turn adds."""

    # A subagent is bound no order tools, so the main agent's trading
    # permission would describe calls it cannot make.
    turn_keys = TRADING_KEYS

    def fields(self, snapshot: ProfileSnapshot) -> Mapping[str, str]:
        """Watchlist counts are split so a row can say what moved in words,
        and each investment-profile key is its own field so one changed key
        names only itself."""
        rendered: dict[str, str] = {}
        profile = snapshot.user_profile
        counts = snapshot.user_data_counts
        if snapshot.preferred_market:
            rendered["Preferred market"] = snapshot.preferred_market
        rendered.update(investment_lines(profile.get("investment_profile")))
        if profile.get("trading_permission"):
            # The whole rule rather than the level's name: a row is all the
            # model gets until the block is rebuilt, and a name alone would
            # move it to a level without the limits that come with it.
            rendered["Trading permission"] = " ".join(
                render_template(
                    "components/trading_permission.md.j2",
                    level=profile["trading_permission"],
                    paper_level=profile.get("trading_paper_permission"),
                    asks_on=profile.get("trading_asks_on"),
                    rationale=profile.get("trading_rationale"),
                    paper_rationale=profile.get("trading_paper_rationale"),
                    trading_settings_url=profile.get("trading_settings_url"),
                    order_skill=bool(profile.get("trading_order_skill")),
                ).split()
            )
        if counts.get("portfolio_count"):
            rendered[_PROFILE_LABELS["portfolio_count"]] = str(
                counts["portfolio_count"]
            )
        summary = str(counts.get("watchlist_summary") or "")
        if ":" in summary and summary != "0:0":
            lists, symbols = summary.split(":", 1)
            rendered["Watchlists"] = f"{lists} list(s) with {symbols} symbol(s)"
        if counts.get("prefs_set"):
            rendered[_PROFILE_LABELS["prefs_set"]] = "yes"
        return rendered

    def template_vars(
        self,
        user_profile: Mapping[str, Any],
        user_data_counts: Mapping[str, Any] | None,
    ) -> Mapping[str, Any]:
        return {
            "investment_lines": investment_lines(user_profile.get("investment_profile"))
        }

    def at_build(
        self, user_profile: Mapping[str, Any], skills: Iterable[str]
    ) -> Mapping[str, Any]:
        if not user_profile.get("trading_permission"):
            return {}
        # The trading block names the skill once for every order tool, and
        # moves with the user's switch, not with which tools this turn bound,
        # so it is read before the parts withhold any skill.
        return {"trading_order_skill": "order-execution" in skills}


PROFILE = _FinanceProfile()


async def read_user_data_counts(user_id: str) -> Mapping[str, Any]:
    """The counts for the block, plus the watchlist symbols the
    preferred-market vote reads.

    Four indexed queries in parallel, read per turn rather than through the
    cached profile: a watchlist edit invalidates no cache, and the market it
    implies has to follow the edit.
    """
    from src.packs.finance import profile_io
    from src.server.services import user_data_io

    portfolio_count, watchlist_counts, prefs_set, symbols = await asyncio.gather(
        profile_io.count_portfolio_for_user(user_id),
        profile_io.count_watchlist_for_user(user_id),
        user_data_io.exists_preferences_for_user(user_id),
        profile_io.list_watchlist_symbols_for_user(user_id),
    )
    wl_count, item_count = watchlist_counts
    return {
        "portfolio_count": int(portfolio_count),
        "watchlist_summary": f"{wl_count}:{item_count}",
        "prefs_set": bool(prefs_set),
        "watchlist_symbols": list(symbols),
    }
