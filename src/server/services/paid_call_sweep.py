"""Background sweep charging paid calls no settle charged.

A paid call is charged as it settles, but two kinds are left owed: a hold
whose worker died mid-call (``metering.STALE_HOLD_S``), and a call that ran
with no thread known. A turn's start charges what its user owes
(``metered_charges.charge_owed``), so a user who never starts another turn
would leave both owed for good, and the balance the platform reports would
keep counting them as held. This sweep charges them without waiting for a
turn: every few minutes it finds the users owing something older than
``STALE_HOLD_S`` and charges each, a call with no thread of its own landing
on its workspace's most recently active thread, else on the user's. A user
with no thread at all is left for their first turn.

Every worker runs it. The take locks its rows and skips any another
transaction holds (a settle, a turn's own take, another worker's pass), so
two passes never charge one call and a pass never waits on live work; what
it skips is still owed for the next one. With nothing owed a pass is one
probe of an index that holds only uncharged rows.
"""

from __future__ import annotations

import logging

from src.server.services.sweep_loop import JitteredSweeper

logger = logging.getLogger(__name__)

SWEEP_INTERVAL_S = 180.0
#: Users charged per page; a pass pages on until none are left, up to
#: ``SWEEP_MAX_PAGES``, so a backlog drains in a pass and a pass still ends.
#: The next pass resumes where a capped one stopped, so users whose calls stay
#: owed (no meter or no price for them) never keep the sweep from the rest.
SWEEP_BATCH_LIMIT = 50
SWEEP_MAX_PAGES = 20


class PaidCallSweeper(JitteredSweeper):
    name = "PaidCallSweeper"
    interval = SWEEP_INTERVAL_S
    # The last user a capped pass reached; None starts from the first.
    _after: str | None = None

    async def sweep_once(self) -> int:
        """Charge every user owing a call older than ``STALE_HOLD_S``;
        returns how many calls it charged."""
        from src.server.database.metered_vendor_calls import owed_users
        from src.server.services.egress.metering import STALE_HOLD_S
        from src.server.services.metered_charges import charge_owed

        charged = 0
        for _ in range(SWEEP_MAX_PAGES):
            users = await owed_users(
                older_than_s=STALE_HOLD_S, limit=SWEEP_BATCH_LIMIT, after=self._after
            )
            for user in users:
                charged += await charge_owed(
                    user["user_id"], user["thread_id"], user["workspace_id"], skip_locked=True
                )
            # Past the last owed user the next page starts over; a pass that
            # stops at the page cap leaves the next one its place.
            self._after = users[-1]["user_id"] if len(users) == SWEEP_BATCH_LIMIT else None
            if self._after is None:
                break
        if charged:
            logger.info(f"[{self.name}] charged {charged} owed paid call(s)")
        return charged
