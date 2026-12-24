"""Whether a call right after a turn reads the turn's prompt cache.

A provider says what a call read only once it has answered, by when a miss is
paid for. So the turn's last answer leaves what it knew (:func:`sent`), and a
:class:`~.between_turns.Reply` goes out only where that shows the entry is
there and the call would be the one that reads it (:func:`unless_warm`).
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from typing import Any

from langchain.agents.middleware.types import ModelRequest
from langchain_core.messages import AIMessage, AnyMessage

from harness.agent.middleware.compaction.between_turns import CacheCold
from harness.agent.middleware.compaction.idle import request_digest, request_started_at
from harness.agent.middleware.compaction.measure import measured_tokens
from harness.agent.middleware.compaction.rebuild import LAST_ANSWER_KEY
from harness.agent.middleware.model_resilience import FALLBACK_KEY
from harness.agent.middleware.runtime_context.state import as_dict, state_get
from src.llms.cache_markers import route_ttl_seconds, written_ttl_seconds
from src.llms.token_counter import extract_token_usage

#: How long before the entry expires a reply is given up rather than sent.
EXPIRY_MARGIN_S = 60
#: The least share of the last request the provider must have read from its
#: cache or written to it.
MIN_CACHED_SHARE = 0.8
#: Where a client keeps the address it calls, by the names they use.
_ADDRESS_FIELDS = ("anthropic_api_url", "openai_api_base", "base_url")


def _digest(request: ModelRequest) -> str:
    """What the thread's next request must match to open on the same entry:
    ``request_digest``, the static prompt, and the account it is sent on, as
    far as its client says."""
    model = getattr(request.model, "bound", request.model)
    system = request.system_message
    account = [
        type(model).__name__,
        *(str(getattr(model, name, None)) for name in _ADDRESS_FIELDS),
        str((getattr(model, "metadata", None) or {}).get("billing_type")),
    ]
    keyed = [request_digest(request), str(system.content) if system is not None else "", *account]
    return hashlib.sha256("\0".join(keyed).encode()).hexdigest()


def expired(requested_at: float | None, ttl: int, now: float) -> bool:
    """Whether an entry of ``ttl`` seconds may be gone by the time a reply
    reaches it. It lives from the start of the request that last used it, not
    from the answer's end, which a long answer puts minutes later."""
    return requested_at is None or now - requested_at > ttl - EXPIRY_MARGIN_S


def mostly_cached(cached: int, tokens: int) -> bool:
    """Whether a request of ``tokens``, ``cached`` of them read from the cache
    or written to it, left an entry worth reading. One that counted nothing
    shows none."""
    return cached > 0 and cached >= MIN_CACHED_SHARE * tokens


def reports_cache(answer: AIMessage) -> bool:
    details = (answer.usage_metadata or {}).get("input_token_details")
    return isinstance(details, Mapping) and any("cache" in key or "ephemeral" in key for key in details)


def cached_and_written(answer: AIMessage) -> tuple[int, int, int]:
    """The answer's (input, read from the cache, written to it) tokens."""
    usage = extract_token_usage(answer)
    written = (usage.get("cache_5m_tokens") or 0) + (usage.get("cache_1h_tokens") or 0)
    return usage.get("input_tokens") or 0, usage.get("cached_tokens") or 0, written


def sent(request: ModelRequest, answer: AIMessage) -> dict[str, Any] | None:
    """What a turn's final answer leaves of the request it answered, kept on
    the thread's ``LAST_ANSWER_KEY`` reading; None for one that calls a tool,
    whose turn goes on, or that a fallback model gave."""
    if answer.tool_calls or FALLBACK_KEY in (answer.response_metadata or {}):
        return None
    tokens, read, written = cached_and_written(answer)
    return {
        "digest": _digest(request),
        "requested_at": request_started_at(answer),
        # Its own life, not an earlier answer's, which another model may have given.
        "ttl": written_ttl_seconds(answer.usage_metadata) or route_ttl_seconds(request.model),
        "tokens": tokens,
        "cached": read + written,
        "reported": reports_cache(answer),
    }


def unless_warm(request: ModelRequest, view: Sequence[AnyMessage], now: float, *, due: bool) -> None:
    """Raise :class:`CacheCold` unless ``request``, sent with ``view`` and a
    message more, would open on what the turn's last answer left cached.
    ``due`` says the thread's kept prompt is one this build would not send. A
    summary or an offload since that answer, which cut the messages it was sent,
    zeroed its measurement."""
    last = as_dict(as_dict(state_get(request.state, LAST_ANSWER_KEY)).get("sent"))
    if not last or not view or not isinstance(view[-1], AIMessage):
        raise CacheCold("no_answer")
    if not last["reported"]:
        raise CacheCold("unreported")
    if expired(last["requested_at"], last["ttl"], now):
        raise CacheCold("expired")
    if not mostly_cached(last["cached"], last["tokens"]):
        raise CacheCold("not_cached")
    if due or measured_tokens(as_dict(request.state)) is None or last["digest"] != _digest(request):
        raise CacheCold("request_changed")
