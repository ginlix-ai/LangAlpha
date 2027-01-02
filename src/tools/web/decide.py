"""A yes or no question judged against the live web by a provider, in one call.

No agent tool binds it: a wakeup's check asks it (``services/checks/look.py``).
Raises ``WebToolError`` when no provider with a key offers it or the call
fails, and the caller judges a search instead.
"""

from __future__ import annotations

import logging

from src.tools.web.manifest import CAPABILITY_DECIDE, get_capability, providers_with_capability
from src.tools.web.providers._shared import has_provider_key
from src.tools.web.providers.parallel import ParallelDecideAdapter
from src.tools.web.types import Decision, WebError, WebErrorType, WebToolError
from src.utils.tracking.tool_usage import get_tool_tracker

logger = logging.getLogger(__name__)

_ADAPTERS = {adapter.name: adapter for adapter in (ParallelDecideAdapter(),)}


async def run_decide(question: str, *, context: str) -> Decision:
    """``question`` judged by the first provider that offers it. ``context``
    is what the judge should know beside it, such as the time now."""
    for name in providers_with_capability(CAPABILITY_DECIDE):
        adapter = _ADAPTERS.get(name)
        if adapter is None or not has_provider_key(name):
            continue
        decision = await adapter.decide(question, context=context)
        cap = get_capability(name, CAPABILITY_DECIDE)
        if (tracker := get_tool_tracker()) and cap is not None:
            tracker.record_usage(cap.tracking_key(cap.default_level_spec))
        return decision
    raise WebToolError(
        WebError(type=WebErrorType.PROVIDER_ERROR, message="no web decision provider has a key", retryable=False)
    )
