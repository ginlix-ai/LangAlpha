"""What finance keeps of a user: their watchlists and holdings."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from src.packs.finance.database import portfolio as portfolio_db
from src.packs.finance.database import watchlist as watchlist_db

if TYPE_CHECKING:
    from src.server.pack_api.user_data import DbJsonFile


class FinanceUserData:
    async def holds_any(self, user_id: str) -> bool:
        """A stock watched or held. Every watchlist is read, then the
        portfolio, whatever the first answers."""
        watchlists = await watchlist_db.get_user_watchlists(user_id)
        watched = False
        for wl in watchlists:
            if await watchlist_db.get_watchlist_items(wl["watchlist_id"], user_id):
                watched = True
        holdings = await portfolio_db.get_user_portfolio(user_id)
        return watched or bool(holdings)

    async def activity(self, user_id: str) -> str:
        # Here, so onboarding's check never loads the block's rendering.
        from src.packs.finance.activity import holdings_section

        return await holdings_section(user_id)

    def profile_files(self) -> Mapping[str, DbJsonFile[Any, Any, Any]]:
        # Here, so onboarding's check never loads the files' parsing.
        from src.packs.finance.profile_files import FILES

        return FILES
