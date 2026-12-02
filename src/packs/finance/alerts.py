"""A price target's notice as an outbox alert: a live turn takes it in as a
report, the reader is shown it as its own row (``market_targets/inline.py``),
and a wake turn delivers it otherwise."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from src.packs.finance.database.market_targets import HOOK_TYPE, MARKET_TARGET_OWED_SQL, ordering_key
from src.server.database.runs.alerts import OutboxAlert


# Called through the module, so a patched function is the one called; and
# only when a turn takes the notice in, so the table imports no service.
async def _offer(job: dict) -> Any:
    from src.server.services.market_targets import inline

    return await inline.market_alert_offer(job)


async def _stamp(jobs: list[dict], run_id: str) -> Any:
    from src.server.services.market_targets import inline

    return await inline.stamp_held_alerts(jobs, run_id)


def alerts() -> Mapping[str, OutboxAlert]:
    return {
        HOOK_TYPE: OutboxAlert(
            MARKET_TARGET_OWED_SQL, ordering_key, offer=_offer, stamp=_stamp
        )
    }
