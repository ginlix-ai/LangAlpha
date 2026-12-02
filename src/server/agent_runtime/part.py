"""The server's own agent part: what every agent it builds gets from the
server rather than from a pack.

Each function imports what it adds when called, never when this module
loads, so loading the part imports none of it.
"""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from typing import Any

from ptc_agent.agent.parts import (
    AFTER_PLAN,
    BEFORE_PLAN,
    AgentPart,
    ToolBuild,
    ToolSet,
    WebTools,
)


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


def _tool_sets(build: ToolBuild) -> tuple[ToolSet, ...]:
    """The main agent's own reach to the user and its thread. Each is the
    main agent's alone: a subagent reports to its parent, never to a person,
    and has no thread of its own to come back to or report to."""
    from src.tools.messaging import build_messaging_tools
    from src.tools.thread_status.tool import build_thread_status_tool
    from src.tools.wakeups.tool import build_schedule_wakeup_tool

    sets: list[ToolSet] = []
    # Messaging the user (send_message, list_message_targets), present only
    # when a channel gateway is configured. Never without the sender's own
    # data: the tools act as the sender on their own chats, and in a shared
    # workspace other members write what steers this agent.
    if build.own_data:
        messaging = build_messaging_tools(build.role, computers=build.computers)
        sets.append(
            ToolSet(
                name="messaging",
                tools=tuple(messaging),
                # Listing where a message can go asks only the gateway;
                # sending one attaches files from the computer.
                free_of_computer=tuple(
                    tool.name for tool in messaging if tool.name == "list_message_targets"
                ),
                main_only=True,
                place=BEFORE_PLAN,
            )
        )
    # The agent's own follow-ups on this thread: a wakeup comes back to it.
    if build.wakeups:
        wakeup = build_schedule_wakeup_tool(watch_elsewhere=build.own_data)
        sets.append(
            ToolSet(
                name="wakeups",
                tools=(wakeup,),
                free_of_computer=(wakeup.name,),
                main_only=True,
                place=BEFORE_PLAN,
            )
        )
    # What will report back to the thread. A subagent's own commands wait,
    # and its result covers them.
    if build.thread_id:
        status = build_thread_status_tool(
            thread_id=build.thread_id,
            user_id=build.user_id,
            analysts=build.role == "chief_of_staff",
            registry=build.tasks,
        )
        sets.append(
            ToolSet(
                name="thread_status",
                tools=(status,),
                free_of_computer=(status.name,),
                main_only=True,
                place=AFTER_PLAN,
            )
        )
    return tuple(sets)


RUNTIME = AgentPart(
    name="runtime",
    tool_sets=_tool_sets,
    web=WebTools(
        search=_search,
        fetch=_fetch,
        crawl=_crawl,
        default_engine=default_engine,
    ),
)
