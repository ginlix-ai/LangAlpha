"""How a turn asked to run Fast or Flex is run so, and whose plan pays for it.

A model says in models.json how it is asked for each speed (``speed_of``).
Callers name only the speed.
"""

from __future__ import annotations

from src.llms.model_spec import speed_of

from .capabilities import PlanTier

#: Providers whose every model takes OpenAI's Fast tier, a custom model's row
#: included, which declares no speeds of its own.
_FAST_TIER_PROVIDERS = frozenset({"codex-oauth"})


def speed_kwargs(speed: str, provider: str | None, entry: dict | None = None) -> dict:
    """What a client is built with to run at ``speed``, nothing for a model
    without it. ``entry`` is the manifest's row where the client is built from
    it: a custom model has no row, so only its provider can offer one."""
    if speed == "standard":
        return {}
    if speed_of(entry, speed):
        return {"speed": speed}
    if speed == "fast" and entry is None and provider in _FAST_TIER_PROVIDERS:
        return {"service_tier": "priority"}
    return {}


def helper_speed(speed: str) -> str:
    """The speed a run's helpers go at: Flex with a Flex run, never Fast, whose
    price is the run's own calls' to pay."""
    return "flex" if speed == "flex" else "standard"


async def plan_speed(user_id: str, entry: dict, speed: str) -> str:
    """``speed`` where the user's plan pays for it on this model, else
    Standard. One without a tier of its own comes with the model."""
    tier = (speed_of(entry, speed) or {}).get("tier")
    return speed if not isinstance(tier, int) or await PlanTier(user_id)(tier) else "standard"
