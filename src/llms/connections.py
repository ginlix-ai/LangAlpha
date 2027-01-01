"""The connections model clients on the OpenAI and Anthropic SDKs send on.

LangChain gives every chat model an async HTTP client of its own, and the
factory builds a model for each turn, subagent, title and summary, so each
opened a new connection: three round trips (TCP, TLS, then the request) before
the provider could start. Here they send through one pool, and a connection
waits through the tools a turn runs between two model calls.
"""

from __future__ import annotations

import importlib
import os

from src.utils.shared_pool import SharedTransport2, proxied

_ENDPOINT_KEYS = ("base_url", "openai_api_base", "api_base")

_shared = SharedTransport2(max_idle=100, dead_after=30)


def _connects_its_own_way() -> bool:
    """Whether the environment says how model calls connect: a proxy, a gateway
    or LangChain's socket settings, which the SDKs and LangChain apply only to
    a client of their own."""
    return bool(
        os.environ.get("OPENAI_PROXY")
        or os.environ.get("ANTHROPIC_PROXY")
        or os.environ.get("LANGSMITH_GATEWAY")
        or any(name.startswith("LANGCHAIN_OPENAI_TCP_") for name in os.environ)
        or proxied()
    )


def share_connections(params: dict, family: str) -> None:
    """Have the client ``params`` builds send on the shared pool, unless its
    parameters or the environment already say how it connects."""
    from .llm import CONNECTION_PARAM_KEYS, param_levels  # llm imports this module at load

    if family not in ("openai", "anthropic") or _connects_its_own_way():
        return
    levels = [level for _, level in param_levels(params)]
    own = {*CONNECTION_PARAM_KEYS, "http_socket_options", "require_finish_signal"}
    if any(not own.isdisjoint(level) for level in levels):
        return
    # None leaves these to LangChain, which settles them by whether the client is its own.
    if any(level.get(key, "") is None for level in levels for key in (*_ENDPOINT_KEYS, "stream_usage")):
        return
    params["http_async_client"] = importlib.import_module(family).DefaultAsyncHttpxClient(
        transport=_shared
    )
    if family == "openai" and not (
        os.environ.get("OPENAI_BASE_URL")
        or os.environ.get("OPENAI_API_BASE")
        or any(level.get(key) for level in levels for key in _ENDPOINT_KEYS)
    ):
        # ChatOpenAI takes a client of ours to mean some other endpoint, and
        # then lets a stream that broke off pass for a finished one.
        params["require_finish_signal"] = True
