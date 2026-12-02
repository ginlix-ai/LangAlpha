"""The server's own agent part: what every agent it builds gets from the
server rather than from a pack.

Each function imports what it adds when called, never when this module
loads, so loading the part imports none of it.
"""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from typing import Any

from ptc_agent.agent.parts import AgentPart, WebTools


def _search(*, provider: str | None, depth: str | None) -> Any:
    from src.tools.web.search import get_web_search_tool

    return get_web_search_tool(
        max_search_results=10,
        time_range=None,
        verbose=False,
        provider=provider,
        depth=depth,
    )


def _fetch() -> Any:
    from src.tools.web.fetch import web_fetch_tool

    return web_fetch_tool


def _crawl(filesystem_backend: Any) -> Sequence[Any]:
    from src.tools.web.crawl import create_crawl_tools

    return create_crawl_tools(filesystem_backend)


def default_engine(config_data: Mapping[str, Any], *, autodetect: bool = True) -> str:
    """The configured search engine, or with ``autodetect`` the first one with a
    key when it has none, so a key saved in a self-hosted server's setup step is
    the search that runs."""
    from src.tools.web.manifest import CAPABILITY_SEARCH, providers_with_capability

    named = str(config_data.get("search_api") or "tavily")
    if not autodetect:
        return named
    engines = providers_with_capability(CAPABILITY_SEARCH)
    if named not in engines or os.environ.get(engines[named].env_key or ""):
        return named
    return next(
        (name for name, spec in engines.items() if os.environ.get(spec.env_key or "")),
        named,
    )


RUNTIME = AgentPart(
    name="runtime",
    web=WebTools(
        search=_search,
        fetch=_fetch,
        crawl=_crawl,
        default_engine=default_engine,
    ),
)
