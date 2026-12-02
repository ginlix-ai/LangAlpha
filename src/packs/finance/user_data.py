"""What finance keeps of a user: their watchlists and holdings."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from src.packs.finance.database import portfolio as portfolio_db
from src.packs.finance.database import watchlist as watchlist_db

if TYPE_CHECKING:
    from src.server.agent_files.db_json_route import DbJsonFile


class FinanceUserData:
    async def holds_any(self, user_id: str) -> bool:
        """A stock watched or held. Every watchlist is read, then the
        portfolio, whatever the first answers."""
        watchlists = await watchlist_db.get_user_watchlists(user_id)
        total_items = 0
        for wl in watchlists or []:
            items = await watchlist_db.get_watchlist_items(wl["watchlist_id"], user_id)
            total_items += len(items or [])
        has_watchlist_stock = total_items > 0

        holdings = await portfolio_db.get_user_portfolio(user_id)
        has_portfolio_stock = len(holdings or []) > 0
        return has_watchlist_stock or has_portfolio_stock

    async def activity(self, user_id: str) -> str:
        # Here, so onboarding's check never loads the block's rendering.
        from src.packs.finance.activity import holdings_section

        return await holdings_section(user_id)

    def profile_files(self) -> Mapping[str, DbJsonFile[Any, Any, Any]]:
        # Here, so onboarding's check never loads the files' parsing.
        from src.packs.finance.profile_files import FILES

        return FILES
