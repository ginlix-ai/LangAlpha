"""Background sweep keeping running sandboxes' CLI tokens fresh.

The acquire that runs a turn writes the token, but a command can outlive the
turn: a background job, a long turn, an always-on computer. Each pass writes
a fresh one into every running computer whose token runs low and that the
idle reaper would keep running, by the market-data sweep's rule, since a
write counts as activity at the provider and would hold off its stop. A
machine of the user's own it cannot reach is passed over by that sweep's
rules too. Unlike that sweep it runs on every deployment, the token needing
no platform. Every worker sweeps; a claim on each row in Postgres, and the
mint's compare on it, have one of them write each.
"""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import Any

from src.server.services.sweep_loop import JitteredSweeper

logger = logging.getLogger(__name__)

# Comfortably inside ``cli_tokens.REFRESH_BELOW``, jitter and a failed pass
# included.
SWEEP_INTERVAL_S = 300.0
SWEEP_BATCH_LIMIT = 25
SWEEP_MAX_PAGES = 10
RETRY_AFTER = timedelta(seconds=SWEEP_INTERVAL_S)
# Outlasts a turn's mint and write into a slow sandbox.
MINT_SETTLES = timedelta(minutes=2)
CALLS_KEPT = timedelta(days=90)
PRUNE_BATCH_LIMIT = 5000


class CliTokenSweeper(JitteredSweeper):
    name = "CliTokenSweeper"
    interval = SWEEP_INTERVAL_S
    run_first = True

    async def sweep_once(self) -> int:
        """One bounded pass; returns how many sandboxes took a fresh token."""
        from src.server.database import computer_cli_tokens as db
        from src.server.services import cli_tokens
        from src.server.services.data_token_sweep import report_sweep_failure

        await self._prune_calls()
        written = 0
        for _ in range(SWEEP_MAX_PAGES):
            # A claimed row waits out its retry, so a stopping pass takes none.
            if self._stop_event.is_set():
                break
            rows = await db.claim_due(
                refresh_below=cli_tokens.REFRESH_BELOW,
                retry_after=RETRY_AFTER,
                settling=MINT_SETTLES,
                limit=SWEEP_BATCH_LIMIT,
            )
            for row in rows:
                if self._stop_event.is_set():
                    return written
                try:
                    if await self._sweep_one(row):
                        written += 1
                except Exception as e:
                    await report_sweep_failure(
                        "CliTokenSweeper", row, e,
                        hold_off=db.hold_off, retry_after=RETRY_AFTER,
                    )
            if len(rows) < SWEEP_BATCH_LIMIT:
                break
        return written

    async def _prune_calls(self) -> None:
        """The record of what computers' agents did through ``la`` is kept
        ``CALLS_KEPT``; past that it goes, a bounded batch a pass."""
        from datetime import datetime, timezone

        from src.server.database import computer_cli_calls

        try:
            await computer_cli_calls.prune(
                datetime.now(timezone.utc) - CALLS_KEPT, PRUNE_BATCH_LIMIT
            )
        except Exception:
            logger.warning("[CliTokenSweeper] CLI call record not pruned", exc_info=True)

    async def _sweep_one(self, row: dict[str, Any]) -> bool:
        from harness.core.paths import SandboxLayout
        from src.server.services import cli_tokens
        from src.server.services.data_token_sweep import (
            keeps_running,
            running_sandbox,
            token_writer,
        )

        if not await keeps_running(row):
            return False
        async with running_sandbox(row) as runtime:
            if runtime is None:
                return False
            path = SandboxLayout(await runtime.fetch_working_dir()).cli_token
            return await cli_tokens.keep(
                row["computer_id"],
                str(row["user_id"]),
                str(row["provider_ref"]),
                # The sandbox's provider, which an acquire reads off the sandbox.
                str(row["kind"]),
                token_writer(runtime, path),
            )
