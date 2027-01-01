"""Background refresh sweep for MCP OAuth connections.

Proactively refreshes connections approaching expiry so relay requests almost
never pay the refresh on the hot path. Cross-worker dedup rides the same
per-connection advisory try-lock ``ensure_fresh_access_token`` takes — this
loop is just a pacemaker. Schema snapshots are refreshed only on connect and
via the Plugins refresh action, never here. Expired pending sign-ins are
dropped within one interval of expiry because their payload may hold secrets.
"""

from __future__ import annotations

import logging

from src.server.services.sweep_loop import JitteredSweeper

logger = logging.getLogger(__name__)

SWEEP_BATCH_LIMIT = 20
# Refresh anything expiring inside this window (comfortably wider than the
# hot path's margin, at most 10 minutes, so the sweeper usually gets there first).
DUE_MARGIN_SECONDS = 900


class McpOAuthRefreshSweeper(JitteredSweeper):
    name = "McpOAuthRefreshSweeper"
    interval = 300.0

    async def sweep_once(self) -> int:
        """One bounded pass; returns how many connections were refreshed."""
        from src.server.services.mcp_oauth.lifecycle import (
            TokenUnavailable,
            ensure_fresh_access_token,
        )

        try:
            from src.server.database.mcp_oauth_pending import (
                delete_expired_pending,
            )

            dropped = await delete_expired_pending()
            if dropped:
                logger.info(
                    "[McpOAuthRefreshSweeper] dropped %d expired sign-in(s)",
                    dropped,
                )
        except Exception:
            logger.warning(
                "[McpOAuthRefreshSweeper] expired sign-in delete failed",
                exc_info=True,
            )

        rows = await self._due()
        refreshed = 0
        for row in rows:
            if self._stop_event.is_set():
                break
            connection_id = str(row["connection_id"])
            try:
                await ensure_fresh_access_token(connection_id)
                refreshed += 1
            except TokenUnavailable as e:
                # Terminal states are the lifecycle's outcome, not an error.
                logger.info(
                    "[McpOAuthRefreshSweeper] connection %s not refreshable: %s",
                    connection_id, e.reason,
                )
            except Exception:
                logger.warning(
                    "[McpOAuthRefreshSweeper] refresh errored for %s",
                    connection_id, exc_info=True,
                )
        if len(rows) == SWEEP_BATCH_LIMIT:
            logger.info(
                "[McpOAuthRefreshSweeper] batch limit reached; more due "
                "connections pending next pass"
            )
        return refreshed

    async def _due(self) -> list[dict]:
        """The due connections this deployment may refresh.

        One at a host a pack that does not run claims is left as it is, as
        every other door refuses it: nothing here keeps that pack's rules for
        its token. It stays due, so it is passed over by id, and a batch full
        of them never keeps the rest from their refresh.
        """
        from src.server.database.mcp_oauth import connection_urls, list_due_refresh
        from src.server.services import connector_families

        passing: list[str] = []
        while True:
            rows = await list_due_refresh(
                margin_seconds=DUE_MARGIN_SECONDS, limit=SWEEP_BATCH_LIMIT, passing=passing
            )
            if not rows or not connector_families.registry().absent:
                return rows
            urls = await connection_urls([row["connection_id"] for row in rows])
            unserved = [
                connection_id
                for connection_id, url in urls.items()
                if connector_families.unserved(url) is not None
            ]
            if not unserved:
                return rows
            passing += unserved
