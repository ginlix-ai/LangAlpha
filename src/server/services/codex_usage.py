"""How much of a ChatGPT plan is used, read from the endpoint the Codex CLI's
own ``/status`` reads (codex-rs/backend-client, ``rate_limit_status_url``).

It runs no model and spends none of the plan.
"""

import math
from datetime import datetime, timezone
from typing import Any, Mapping

import httpx

from src.llms.extension.codex import codex_identity_headers
from src.llms.provider_errors import CODEX_WINDOWS
from src.server.models.plan_use import PlanHeld, PlanReading, PlanUse
from src.server.services.codex_oauth import request_headers
from src.server.services.oauth_protocol import TokenSet

CODEX_USAGE_URL = "https://chatgpt.com/backend-api/wham/usage"


async def read_usage(tokens: TokenSet) -> PlanReading:
    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.get(
            CODEX_USAGE_URL,
            headers={
                **codex_identity_headers(), **request_headers(tokens),
                "Authorization": f"Bearer {tokens.access_token}",
            },
        )
    resp.raise_for_status()
    return plan_reading(resp.json(), datetime.now(timezone.utc))


def plan_reading(payload: Mapping[str, Any], now: datetime) -> PlanReading:
    """The endpoint's answer as the meter reads it. A window of another length
    is left out rather than drawn under a wrong name. A window at 100% is a
    limit only where the backend says it refuses the account
    (``allowed: false``), since credits can carry one past it."""
    rate_limit = payload.get("rate_limit") or {}
    windows: dict[str, PlanUse] = {}
    for slot in ("primary_window", "secondary_window"):
        window = rate_limit.get(slot) or {}
        name = CODEX_WINDOWS.get(window.get("limit_window_seconds"))
        used, reset = window.get("used_percent"), window.get("reset_at")
        if not (name and _is_number(used) and _is_number(reset)):
            continue
        if (resets_at := datetime.fromtimestamp(reset, tz=timezone.utc)) > now:
            windows[name] = PlanUse(used=used / 100, resets_at=resets_at)
    held = [
        PlanHeld(window=name, until=use.resets_at)
        for name, use in windows.items()
        if rate_limit.get("allowed") is False and use.used >= 1
    ]
    return PlanReading(**windows, limits=held, observed_at=now)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
