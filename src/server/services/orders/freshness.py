"""Why an open order's status may no longer be what the brokerage would say.

The sweep reads every open order about once a minute and dates each answer in
``updated_at``. When it cannot read one, the row keeps its last status, and
nothing on it says that the status is old. This works that out when a person
looks, from the row and the user's connections, and tells apart the one case
they can put right: signing in to the brokerage again.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from typing import Any

from src.config.settings import get_order_reconcile_config
from src.server.database.mcp_oauth import SERVABLE, list_connections
from src.server.models.orders import StaleReason
from src.server.services.brokerage_capabilities import vendor_for_url
from src.server.services.brokerage_orders import OPEN_STATUSES, AttemptStatus
from src.server.services.brokerage_orders.models import UNLISTED_ACTIONS

__all__ = ["stale_reasons"]

# Reads in a row that must come back with nothing before the silence is worth
# saying: a slow answer, a restart or a full batch each cost a pass or two.
_MISSED_READS = 5
_SHORTEST_SILENCE = timedelta(minutes=10)


def _silence() -> timedelta:
    config = get_order_reconcile_config()
    return max(
        _SHORTEST_SILENCE,
        _MISSED_READS * timedelta(seconds=config.open_after_seconds + config.interval_seconds),
    )


def _moves_unseen(row: dict[str, Any]) -> bool:
    """Whether the brokerage can move this order on without the row saying so.

    One that waits on the user, or has not been sent, stands until they act, and
    no brokerage lists an exercise. An order it named no number for counts: it is
    on the book, and nothing can read it.
    """
    if not row.get("is_open") or row.get("action") in UNLISTED_ACTIONS:
        return False
    status = row.get("status")
    if status == AttemptStatus.SUBMITTING:
        return row.get("dispatched_at") is not None
    if status == AttemptStatus.PENDING_CONFIRM:
        return bool(
            row.get("vendor_order_id") or (row.get("order_json") or {}).get("submission_id")
        )
    return status in OPEN_STATUSES


async def stale_reasons(
    user_id: str, rows: Sequence[dict[str, Any]]
) -> dict[str, StaleReason]:
    """Why each of these orders' statuses is old, by attempt id.

    An order being read as usual is left out. A lost connection is told at once,
    since nothing is read through it; silence on a working one only after
    several reads have come to nothing.
    """
    unseen = [row for row in rows if _moves_unseen(row)]
    if not unseen:
        return {}
    connections = {c["server_name"]: c for c in await list_connections(user_id)}
    working = {
        vendor_for_url(c["server_url"]) for c in connections.values() if c["status"] in SERVABLE
    }
    silent_since = datetime.now(timezone.utc) - _silence()

    reasons: dict[str, StaleReason] = {}
    for row in unseen:
        connection = connections.get(row.get("read_server") or "")
        if connection is None and row.get("vendor") in working:
            # Connected again under another name, which the sweep does not read
            # this order through. Signing in once more would not change that.
            reasons[row["attempt_id"]] = "unanswered"
        elif connection is None or connection["status"] not in SERVABLE:
            reasons[row["attempt_id"]] = "disconnected"
        elif row["updated_at"] < silent_since:
            reasons[row["attempt_id"]] = "unanswered"
    return reasons
