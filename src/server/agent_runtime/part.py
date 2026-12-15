"""The server's own agent part: what every agent it builds gets from the
server rather than from a pack.

Each function imports what it adds when called, never when this module
loads, so loading the part imports none of it.
"""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from harness.agent.parts import (
    AFTER_PLAN,
    BEFORE_PLAN,
    LAST,
    LEAD,
    AgentPart,
    ProfilePart,
    RouteBuild,
    ToolBuild,
    ToolSet,
    WebTools,
)

if TYPE_CHECKING:
    from src.server.services.org_catalog.agent import CatalogReach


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


@dataclass(frozen=True)
class RuntimeInputs:
    """This part's entry of a build's ``part_inputs`` (``ToolBuild.inputs``).

    ``speaks_in_messages`` is whether the agent talks to the user in its
    thread by the messages it posts there rather than by its prose, so it is
    given the tool that posts them. ``catalog`` is which catalog tool groups
    the sender's rights reach, None for none; it is read with the build's
    other inputs (``AgentInputs.read``), so a turn and a call between turns
    bind the same tools.
    """

    speaks_in_messages: bool = False
    catalog: CatalogReach | None = None


def _tool_sets(build: ToolBuild) -> tuple[ToolSet, ...]:
    """What the user sees of the agent's work, and the main agent's own reach
    to the user, its thread and the user's other conversations. A preview and a widget are shown whoever
    makes them, so subagents share them; the rest is the main agent's alone:
    a subagent reports to its parent, never to a person, and has no thread
    of its own to come back to or report to."""
    from src.tools.comments.reply import create_reply_to_comment_tool
    from src.tools.messaging import build_conversation_tools, build_messaging_tools
    from src.tools.preview.tool import create_preview_url_tool
    from src.tools.thread_status.tool import build_thread_status_tool
    from src.tools.wakeups.tool import build_schedule_wakeup_tool
    from src.tools.widgets.show_widget import create_show_widget_tool

    sets: list[ToolSet] = [
        # A service the agent runs on the computer, and an HTML view inline
        # in the chat. Both read the computer, so neither skips the gate.
        ToolSet(
            name="preview_and_widget",
            tools=(
                create_preview_url_tool(
                    build.sandbox,
                    workspace_id=build.workspace_id,
                    on_signed_url=build.on_signed_url,
                ),
                create_show_widget_tool(build.sandbox),
            ),
            place=LEAD,
        ),
    ]
    # Messaging the user (send_message, list_message_targets), present only
    # when a channel gateway is configured. Never without the sender's own
    # data: the tools act as the sender on their own chats, and in a shared
    # workspace other members write what steers this agent. In a bot's own
    # conversation whose bot answers in messages, send_message posts there
    # whatever is configured, and reaches the chat apps on the same terms.
    # Listing where a message can go asks only the gateway; sending one
    # attaches files from the computer.
    messaging = None
    inputs = build.inputs if isinstance(build.inputs, RuntimeInputs) else RuntimeInputs()
    if inputs.speaks_in_messages:
        messaging, free = build_conversation_tools(
            build.role, computers=build.computers, apps=build.own_data
        )
    elif build.own_data:
        messaging = build_messaging_tools(build.role, computers=build.computers)
        free = tuple(tool.name for tool in messaging if tool.name == "list_message_targets")
    if messaging is not None:
        sets.append(
            ToolSet(
                name="messaging",
                tools=tuple(messaging),
                free_of_computer=free,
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
    if build.thread_id:
        # Answering the user's comments on files. Comments are sent to a
        # thread; on every turn, not only those carrying comments, so the
        # tool list holds still for the prompt cache.
        reply = create_reply_to_comment_tool()
        sets.append(
            ToolSet(
                name="comment_reply",
                tools=(reply,),
                free_of_computer=(reply.name,),
                main_only=True,
                place=AFTER_PLAN,
            )
        )
        # What will report back to the thread. A subagent's own commands
        # wait, and its result covers them.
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
        # Its own words to another of the user's conversations, whichever
        # role it plays, which picks the reach it is told of. Not in a shared
        # workspace, where other members write what steers this agent, and
        # whose threads no message reaches.
        from src.server.services.turn_origin import message_agent_bound

        if message_agent_bound(own_data=build.own_data):
            from src.tools.agent_messages.tool import build_message_agent_tool

            message = build_message_agent_tool(build.role)
            sets.append(
                ToolSet(
                    name="agent_messages",
                    tools=(message,),
                    free_of_computer=(message.name,),
                    main_only=True,
                    place=AFTER_PLAN,
                )
            )
    # Publishing and deploying the organization's skills, for a user whose
    # rights reach them this turn (None on a shared turn, which reads none).
    # Run by the server, so no credential on the computer can change the
    # catalog; each asks the user on the thread's approval card.
    if inputs.catalog is not None and build.user_id and build.thread_id:
        from src.tools.org_catalog import build_catalog_tools

        sets.append(
            build_catalog_tools(
                inputs.catalog,
                user_id=build.user_id,
                thread_id=build.thread_id,
                sandbox=build.sandbox,
            )
        )
    # The Chief of Staff's hand-off to a workspace's analyst: new analysis
    # goes to a workspace, never to a subagent of its own.
    if build.role == "chief_of_staff":
        from src.tools.secretary.chief_of_staff import CHIEF_OF_STAFF_TOOLS

        sets.append(
            ToolSet(
                name="chief_of_staff",
                tools=tuple(CHIEF_OF_STAFF_TOOLS),
                free_of_computer=tuple(tool.name for tool in CHIEF_OF_STAFF_TOOLS),
                main_only=True,
                place=LAST,
            )
        )
    return tuple(sets)


def _main_middleware(build: ToolBuild) -> tuple[Any, ...]:
    """The hand-offs the user approved in advance, read where the Chief of
    Staff proposes one."""
    if build.role != "chief_of_staff":
        return ()
    from src.tools.secretary.approvals import StandingApprovalMiddleware

    return (StandingApprovalMiddleware(build.user_id),)


def _file_routes(build: RouteBuild) -> tuple[Any, ...]:
    from src.server.agent_files.routes import file_routes

    return file_routes(build)


def _prompt_defaults() -> Mapping[str, Any]:
    return {
        # Tool-tier gate for tool_guide and the visualizations section. The
        # main agent binds ShowWidget, so the default matches it; the
        # subagent compiler passes the real per-agent value because a
        # subagent that cannot call a tool must not be taught to.
        "show_widget_enabled": True,
    }


_PROMPTS = Path(__file__).parent / "prompts"


def _prompt_sources() -> tuple[Path, ...]:
    return (*sorted(_PROMPTS.rglob("*.j2")), Path(__file__))


def _profile() -> ProfilePart:
    """Who the agent is in a bot's own conversation."""
    from src.server.services.bots.profile import PROFILE

    return PROFILE


RUNTIME = AgentPart(
    name="runtime",
    tool_sets=_tool_sets,
    main_middleware=_main_middleware,
    file_routes=_file_routes,
    prompt_defaults=_prompt_defaults,
    prompt_templates=lambda: _PROMPTS,
    prompt_sources=_prompt_sources,
    profile=_profile,
    web=WebTools(
        search=_search,
        fetch=_fetch,
        crawl=_crawl,
        default_engine=default_engine,
    ),
)
