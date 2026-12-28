"""How a turn asked to run fast is run fast, and whose plan pays for it.

A provider sells speed one of two ways: as a request-time service tier
(ChatGPT's priority tier), or by serving the same model under a second id
(``fast`` in models.json). Callers say only that the turn is fast.
"""

from __future__ import annotations

from .capabilities import PlanTier

#: Providers that accept a request-time service tier. Nothing in the manifest
#: declares tier support, so a provider is assumed not to accept one until it
#: is added here. Every route asks through ``speed_kwargs``, so widening is a
#: one-line change.
_SERVICE_TIER_PROVIDERS = frozenset({"codex-oauth"})


def speed_kwargs(fast: bool, provider: str | None, entry: dict | None = None) -> dict:
    """What a client is built with to run ``fast``, nothing for a model with
    one speed. ``entry`` is the manifest's row where the client is built from
    it: a custom model names its own id, so it has no fast one."""
    if not fast:
        return {}
    if entry and entry.get("fast"):
        return {"fast": True}
    return {"service_tier": "priority"} if provider in _SERVICE_TIER_PROVIDERS else {}


async def plan_runs_fast(user_id: str, entry: dict) -> bool:
    """Whether the user's plan pays for the model's fast id. One without a
    tier of its own comes with the model."""
    tier = (entry.get("fast") or {}).get("tier")
    return not isinstance(tier, int) or await PlanTier(user_id)(tier)
