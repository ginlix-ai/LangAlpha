"""Setting a price or an order wakeup: what each kind's ``resolve`` looks up
for a call's entries of it before the tool arms them.

Collaborators are called through their modules (``price_reading``,
``order_wakeups``, ``wakeup_setting``) so a test that stubs a name on one
reaches this path. ``wakeup_setting`` binds the base's ``list_pending`` when it
imports, so a stub of the base's database module alone does not reach the
count of pending wakeups here.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Optional

from src.server.pack_api import wakeup_setting
from src.server.pack_api.wakeup_kinds import SetCall, SetEntry
from src.server.pack_api.wakeup_setting import MAX_PENDING, Refused, WakeupSpec
from src.server.services.wakeups import price_reading
from src.tools.wakeups import orders as order_wakeups
from src.tools.wakeups import price as price_wakeups
from src.tools.wakeups.wording import BUILD_TOOL_RESULTS


async def resolve_prices(entries: Sequence[SetEntry], call: SetCall) -> None:
    """Plan each entry, then read every listing's price in one fetch."""
    planned = []
    for e in entries:
        try:
            e.state = price_wakeups.plan_price(e.ask)
        except Refused as r:
            e.problems = r.lines
        else:
            planned.append(e)
    if not planned:
        return
    snaps = await price_reading.snapshots(
        [(e.state.listing.key, e.state.listing.market) for e in planned], call.user_id
    )
    for e in planned:
        listing = (e.state.listing.key, e.state.listing.market)
        try:
            e.spec, last, level = price_wakeups.price_spec(
                e.state, e.label, snaps.get(listing) or {}, call.now
            )
        except Refused as r:
            e.problems = r.lines
        else:
            e.reading = price_reading.PriceReading(last, level)


async def resolve_orders(entries: Sequence[SetEntry], call: SetCall) -> None:
    """Look up each order this thread placed, then read the watches of
    orders placed elsewhere, which may read the brokerage."""
    watches = []
    for e in entries:
        try:
            if isinstance(e.ask, order_wakeups.OrderAsk):
                attempt, e.spec = await order_wakeups.order_spec(call.thread_id, e.ask, call.now)
                e.fields = {"attempt": attempt}
            elif not call.own_data:
                # Watching an order placed elsewhere reads the sender's own
                # brokerage, which this turn never reaches.
                raise Refused(
                    BUILD_TOOL_RESULTS["watch_no_grant"].format(
                        id=e.ask.order_id, brokerage=e.ask.brokerage
                    )
                )
            else:
                watches.append(e)
        except Refused as r:
            e.label = e.label or r.label
            e.problems = r.lines
    if watches:
        await _read_watches(watches, call)


class _WatchRoom:
    """The slots this call's watches may still take, counted once, before the
    first brokerage read: a watch the cap would refuse is a read for nothing."""

    def __init__(self, thread_id: str) -> None:
        self._thread_id = thread_id
        self._left: Optional[int] = None
        self._followed: set[str] = set()

    async def _count(self) -> None:
        if self._left is None:
            pending = await wakeup_setting.list_pending(self._thread_id)
            self._left = MAX_PENDING - len(pending)
            self._followed = {str(w["attempt_id"]) for w in pending if w.get("attempt_id")}

    async def follows(self, attempt_id: str) -> bool:
        await self._count()
        return attempt_id in self._followed

    async def take(self) -> bool:
        await self._count()
        if self._left <= 0:
            return False
        self._left -= 1
        return True

    def give(self) -> None:
        if self._left is not None:
            self._left += 1

    async def spend(self, spec: WakeupSpec) -> None:
        """An entry ahead of the watches that the arm will give a slot, unless
        it follows an order a wakeup already follows, which it reuses."""
        await self._count()
        if spec.kind == "order" and spec.attempt_id:
            if spec.attempt_id in self._followed:
                return
            self._followed.add(spec.attempt_id)
        self._left -= 1

    def hold(self, attempt_id: str) -> None:
        self._followed.add(attempt_id)


async def _read_watches(watches: Sequence[SetEntry], call: SetCall) -> None:
    """Read each watched order in the call's entry order, the order the arm
    fills slots in, so a watch the entries before it leave no room for reads
    nothing."""
    room = _WatchRoom(call.thread_id)
    for e in call.entries:
        if any(e is w for w in watches):
            try:
                attempt, e.spec = await order_wakeups.watch_spec(
                    call.thread_id, call.user_id, e.ask, call.now, room=room
                )
                e.fields = {"attempt": attempt}
            except Refused as r:
                e.label = e.label or r.label
                e.problems = r.lines
        elif e.spec is not None and not e.problems:
            await room.spend(e.spec)
