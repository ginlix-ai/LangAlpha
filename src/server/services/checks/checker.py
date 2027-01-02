"""The user's ``checker`` subagent, run for one check.

Their settings are the limit and the check picks within them: a model, the
data servers it may call and how many steps it has. Where a check asks for
what they rule out it is refused, as it is set (``refusal``) and again as it
runs, since either may have changed meanwhile.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from fastapi import HTTPException

from harness.agent.parts import bot_memory, ceiling
from harness.agent.subagents.ceiling import registry_servers, sets_off, shell_reach, turn_reach
from harness.agent.subagents.checker import NAME, Answer, Check, run_checker
from src.server.services.checks.computer import CheckComputer, Where

if TYPE_CHECKING:
    from harness.agent.subagents.definition import SubagentDefinition

logger = logging.getLogger(__name__)

_OFF = "the checker subagent is switched off in the user's settings"
_CONNECTORS_OFF = "connectors are off for the checker in the user's settings"
_CLAUDE_CODE = "it runs in Claude Code, which a check can't use. Name a chat model"


def now_text() -> str:
    return datetime.now(timezone.utc).strftime("%A %Y-%m-%d %H:%M UTC")


def _refused(why: str) -> HTTPException:
    return HTTPException(status_code=409, detail=why)


async def _definition(user_id: str, *, shared: bool) -> SubagentDefinition:
    from src.server.services.llm.subagents import builtin_for

    definition = await builtin_for(user_id, NAME, shared=shared)
    if definition is None:
        raise _refused(_OFF)
    off = sets_off(ceiling())
    return replace(definition, tools=[t for t in definition.tools if t not in off])


async def _client(user_id: str, definition: SubagentDefinition, model: str | None) -> tuple[Any, Any]:
    from src.llms.claude_code import is_claude_code_model
    from src.llms.llm import MissingProviderKeyError
    from src.server import runtime

    async def on(name: str | None) -> tuple[Any, Any]:
        try:
            # Standard speed: these calls run in a loop under one limit.
            return await runtime.llm_service.client(
                user_id, request_model=name, reasoning_effort=definition.reasoning_effort, speed="standard"
            )
        except MissingProviderKeyError:
            raise _refused(f"no key is set up for {name or 'the Background model'}") from None

    if model:
        if is_claude_code_model(model):
            raise _refused(_CLAUDE_CODE)
        return await on(model)
    # A pin that can't run falls back as a turn's subagent does, to what an
    # unpinned checker runs on.
    if (pin := definition.model) and not is_claude_code_model(pin):
        try:
            return await on(pin)
        except HTTPException as e:
            logger.info(f"[Checks] the checker's own model {pin} can't run ({refusal_text(e)}); on the background model")
    return await on(None)


async def own_model(spec: Mapping[str, Any], user_id: str, *, shared: bool) -> bool | None:
    """Whether a key or sign-in of the user's own pays for the model the check
    ``spec`` may run, as their turn on it would say. None for one that runs no
    model, or none it may."""
    from src.server.services.llm.clients import is_own_key_turn

    if not (spec.get("agent") or spec.get("ask")):
        return None
    try:
        _, config = await _client(user_id, await _definition(user_id, shared=shared), spec.get("model"))
    except HTTPException as e:
        if e.status_code >= 500:
            raise
        return None
    return is_own_key_turn(config)


def _spelled(name: str) -> str:
    """A server's name as the agent may write it: as listed, or as imported."""
    return name.replace("-", "_").casefold()


def _ruled_out(definition: SubagentDefinition) -> str | None:
    """Why the checker may call no data server at all, or None."""
    if "execute_code" not in definition.tools:
        return "the code tool is off in the user's settings, so the checker can call no data server"
    if not definition.connectors and definition.brokerages == "off":
        return _CONNECTORS_OFF
    return None


def bot_refusal(spec: Mapping[str, Any]) -> str | None:
    """Why the bot whose check ``spec`` is may not have it look, or None: its
    own turns could not. What is off for a checker it has goes unused."""
    off = sets_off(ceiling())
    if spec.get("script") and {"execute_code", "bash"} <= off:
        return "code and shell are both off in this bot's settings, so no script can run"
    if spec.get("ask") and "web_search" in off:
        return "web is off in this bot's settings, and ask is judged from the web"
    return None


def script_reach(registry: Any) -> frozenset[str] | None:
    """The data servers a check's script may call, None for every one: what
    the thread's own agent reaches from its Bash."""
    most = ceiling()
    return shell_reach(turn_reach(registry_servers(registry), most), code="execute_code" not in sets_off(most))


async def refusal(spec: Mapping[str, Any], user_id: str, *, shared: bool) -> str | None:
    """Why the check ``spec`` could not run as asked, or None. Names of
    servers are checked against the user's own connectors; what one workspace
    or a bot's settings leave out is found by the first look, which says so."""
    if why := bot_refusal(spec):
        return why
    if not spec.get("agent"):
        return None
    try:
        definition = await _definition(user_id, shared=shared)
        await _client(user_id, definition, spec.get("model"))
    except HTTPException as e:
        return refusal_text(e)
    return await _data_refusal(definition, spec.get("data") or (), user_id, shared=shared)


async def _data_refusal(
    definition: SubagentDefinition, named: Sequence[str], user_id: str, *, shared: bool
) -> str | None:
    """Why the checker may not call the data servers ``named``, or None."""
    from src.server.services.subagents.context import list_connectors

    if not named:
        return None
    if why := _ruled_out(definition):
        return why
    if shared:
        return None
    known = {_spelled(c.name): c for c in await list_connectors(user_id)}
    for name in named:
        found = known.get(_spelled(name))
        if found is None or not found.enabled:
            return f"no data server the user has on is named {name}; name it as your code imports it"
        if found.kind == "brokerage":
            if definition.brokerages == "off":
                return f"{name} is a brokerage connection, which the user's settings keep from the checker"
        elif not definition.connectors:
            return _CONNECTORS_OFF
    return None


def refusal_text(e: HTTPException) -> str:
    detail = e.detail
    return str(detail.get("message") or detail) if isinstance(detail, dict) else str(detail)


async def ask_checker(
    brief: str,
    *,
    steps: int,
    where: Where,
    user_id: str,
    computer: CheckComputer,
    given: Sequence[tuple[str, str]] = (),
    data: Sequence[str] = (),
    model: str | None = None,
    web_only: bool = False,
) -> tuple[Answer, int]:
    """What the user's checker makes of ``brief``, and the steps it took.
    ``given`` is what the check already has for it. ``web_only`` takes its
    other tools away, for a question that is the web's alone."""
    from langsmith import tracing_context

    from src.server.services.llm.capabilities import PlanTier, gate_search
    from src.server.services.llm.config import apply_fetch_override

    definition = await _definition(user_id, shared=where.shared)
    if web_only:
        if "web_search" not in definition.tools:
            raise _refused("no decision provider answered, and web search is off for the checker in the user's settings")
        definition = replace(definition, tools=["web_search"], preload_skills=[], memory=False)
    if why := await _data_refusal(definition, data, user_id, shared=where.shared):
        raise _refused(why)
    client, config = await _client(user_id, definition, model)
    if where.shared:
        # Resolved for the sender, whose own skills its members are not shown.
        config.user_skills = []
    apply_fetch_override(config)
    if definition.search_provider or definition.search_depth:
        pair = await gate_search(
            definition.search_provider, definition.search_depth,
            effective_provider=config.search_api, effective_depth=config.search_depth, permits=PlanTier(user_id),
        )
        definition = replace(definition, search_provider=pair.provider, search_depth=pair.depth)

    place = None
    servers: frozenset[str] = frozenset()
    if data or computer.opened:
        place = await computer.open()
    if data:
        on = {_spelled(s): s for s in place.registry.get_all_tools()} if place.registry is not None else {}
        if gone := [name for name in data if _spelled(name) not in on]:
            raise _refused(f"this workspace has no data server named {' or '.join(gone)}")
        servers = frozenset(on[_spelled(name)] for name in data)
        most = turn_reach(registry_servers(place.registry), ceiling())
        if most is not None and (kept := sorted(servers - most)):
            raise _refused(f"this bot's settings keep {' and '.join(kept)} from it")
    if definition.memory and (known := await _memory(where, user_id)):
        brief = f"{brief}\n\nWhat the user wants agents to know, from memory:\n{known}"
    # Untraced, as every model call made between turns is.
    with tracing_context(enabled=False):
        return await run_checker(
            definition,
            Check(
                brief=brief, now=now_text(), steps=steps, servers=servers, given=tuple(given),
                workspace_id=where.workspace_id, thread_id=where.thread_id, user_id=user_id,
                own_data=not where.shared,
            ),
            client=client, config=config, open_place=computer.open, place=place,
        )


async def _memory(where: Where, user_id: str) -> str:
    """The index of each memory tier a turn there reads: the person's own,
    never in a shared workspace, the workspace's, which a bot that runs in
    Home is not shown, and the bot's, where one set the check."""
    from harness.agent.bot_memory import INDEX_KEY
    from harness.core.paths import MEMORY_INDEX_FILENAME
    from src.server import runtime
    from src.server.utils.store_files import aget, coerce_str, user_memory, workspace_memory

    if runtime.store is None:
        return ""
    bot = bot_memory()
    tiers = [] if where.shared else [(user_memory(user_id), MEMORY_INDEX_FILENAME)]
    if bot is None or not bot.in_home:
        tiers.append((workspace_memory(where.owner_id, where.workspace_id), MEMORY_INDEX_FILENAME))
    if bot is not None:
        tiers.append((bot.namespace, INDEX_KEY))
    items = [await aget(runtime.store, tier, key) for tier, key in tiers]
    return "\n\n".join(t for i in items if i is not None and (t := coerce_str(i.value.get("content")).strip()))
