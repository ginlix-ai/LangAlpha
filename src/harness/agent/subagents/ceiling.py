"""The most a turn's agents may use, and what a build binds under it.

A ceiling (``ToolCeiling``) is tool words and switches turned off, a bot's
tool settings for one. ``turn_reach`` is which servers a turn may call under
it and its parts scope (``harness.agent.parts.scope``), and ``CeilingPlan``
what a build binds under it, worked out once per build: the main agent's
sets, the tools of the sets above it, and the cap every subagent takes, so
no subagent goes above its main agent.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, fields, replace
from functools import lru_cache
from types import MappingProxyType
from typing import Any

from harness.agent.parts import (
    AgentPart,
    ToolSet,
    installed,
    left_out,
    merge_by_part,
    process_parts,
    web_tools,
)
from harness.agent.subagents.definition import SubagentDefinition
from harness.agent.subagents.tool_sets import own_tool_sets, tool_word_sets
from harness.config.plugins import bundle_servers, server_tool_words

logger = logging.getLogger(__name__)

#: The switch over the servers of no class: those the user and their
#: organization connect. A subagent definition's field of the name.
CONNECTORS = "connectors"

__all__ = [
    "CONNECTORS",
    "CeilingPlan",
    "ToolCeiling",
    "left_out_bundles",
    "registry_servers",
    "server_classes",
    "servers_allowed",
    "sets_off",
    "shell_reach",
    "tool_word_sets",
    "turn_reach",
]


@lru_cache(maxsize=8)
def _server_classes(
    parts: tuple[AgentPart, ...],
) -> Mapping[str, Callable[[str | None], bool]]:
    # Keyed on the parts, as the tool words are: every subagent compile reads it.
    named = [
        (part.name, part.server_classes())
        for part in parts
        if part.server_classes is not None
    ]
    # A subagent reads the switch of each class's name off its definition, and
    # a ceiling sets it there, so a name with no field would fail every build.
    switches = {f.name for f in fields(SubagentDefinition)}
    for part, classes in named:
        for name in classes:
            if name not in switches:
                raise ValueError(
                    f"the agent part {part!r} names the server class {name!r}, "
                    "but a subagent definition has no switch of that name"
                )
    return MappingProxyType(merge_by_part("server class", named, taken={CONNECTORS: "the agent"}))


def server_classes() -> Mapping[str, Callable[[str | None], bool]]:
    """Each class of server the installed parts tell apart by address, by
    the name of the switch that allows it: a subagent definition's field of
    that name, and a ceiling's switch beside ``CONNECTORS``."""
    return _server_classes(installed())


@dataclass(frozen=True)
class ToolCeiling:
    """The most a main agent and every subagent it starts may use.

    ``words_off`` are tool words (``tool_word_sets``) switched off: their sets
    are bound nowhere, and the bundled servers that name one
    (``harness.config.plugins.server_tool_words``) are out of reach.
    ``switches_off`` are ``CONNECTORS``, which takes away the servers the
    user and their organization connect, the deployment's own staying, and
    any class of ``server_classes``, which takes away that class's servers.
    A name the
    turn's parts do not give is ignored. Made by ``of``, which is None where
    nothing is off.

    ``saves_nothing`` is a turn that may leave nothing behind for others to
    read: it runs no code, reaches no server, starts no subagent, and binds
    only the tools on an allowlist (``CeilingPlan.allowed``), reads and what
    a part names (``ToolSet.saves_nothing``).
    """

    words_off: frozenset[str] = frozenset()
    switches_off: frozenset[str] = frozenset()
    saves_nothing: bool = False

    @classmethod
    def of(
        cls, words_off: Iterable[str] | None, switches_off: Iterable[str] | None
    ) -> ToolCeiling | None:
        words, switches = frozenset(words_off or ()), frozenset(switches_off or ())
        return cls(words, switches) if words or switches else None


def servers_allowed(
    servers: Mapping[str, Any],
    classes: Mapping[str, Callable[[str | None], bool]],
    *,
    classes_on: Collection[str],
    connectors: bool,
    keep_builtin: bool,
) -> frozenset[str]:
    """The names of ``servers`` (each with its config, or None) a set of
    switches allows: a server of one or more ``classes`` while every one of
    them is in ``classes_on``, any other while ``connectors`` is on.

    ``keep_builtin`` is what ``connectors`` off means. A turn's ceiling keeps
    the deployment's own servers (config source ``builtin``), since its
    switch takes away what the user and their organization connect; a
    subagent definition's ``connectors: False`` takes those too, leaving it
    only the classes it switches on.
    """
    on = set(classes_on)
    allowed: set[str] = set()
    for name, config in servers.items():
        url = getattr(config, "url", None)
        of = {cls for cls, belongs in classes.items() if belongs(url)}
        if of:
            if of <= on:
                allowed.add(name)
        elif connectors or (
            keep_builtin
            and config is not None
            and getattr(config, "source", "builtin") == "builtin"
        ):
            allowed.add(name)
    return frozenset(allowed)


def registry_servers(mcp_registry: Any) -> dict[str, Any] | None:
    """Each server ``mcp_registry`` holds, by name, with its enabled config
    (None for one without), or None for a registry with neither: what
    ``turn_reach`` reads, without serializing a tool (``read_registry_tools``
    does, for the summaries). A server bound only as direct tools has a
    config and no wrapper's tools, so a registry of only those still names
    them."""
    if not mcp_registry:
        return None
    try:
        tools = mcp_registry.get_all_tools() or {}
        configs: dict[str, Any] = {}
        if hasattr(mcp_registry, "config") and hasattr(mcp_registry.config, "mcp"):
            configs = {s.name: s for s in mcp_registry.config.mcp.servers if s.enabled}
        if not tools and not configs:
            return None
        names = {name for name in tools if name.casefold() != "__init__"}
        return {name: configs.get(name) for name in (*sorted(names), *configs)}
    except Exception:
        logger.warning("failed to read the MCP registry's servers", exc_info=True)
        return None


def left_out_bundles() -> tuple[str, ...]:
    """The plugin bundles of the parts a turn's scope leaves out, whose
    servers and skills the computer carries and the turn does not reach."""
    return tuple(
        name for part in left_out() if part.bundles is not None for name in part.bundles()
    )


def turn_reach(
    servers: Mapping[str, Any] | None, ceiling: ToolCeiling | None
) -> frozenset[str] | None:
    """The names of ``servers`` (``registry_servers``, or
    ``RegistryTools.servers``) a turn's main agent and its subagents may call,
    or None for every one.

    Left out: the servers the bundles of the parts the turn's scope leaves
    out declare, and those of a class only such a part tells apart, since
    that part's gates do not run (``harness.agent.parts.left_out``); the
    bundled servers that name a word the ``ceiling`` switches off; and the
    servers its switches take away (``ToolCeiling``). A turn that saves
    nothing calls none: what a server keeps is its own affair.
    """
    if ceiling is not None and ceiling.saves_nothing:
        return frozenset()
    classes = server_classes()
    words_off = ceiling.words_off if ceiling is not None else frozenset()
    switches_off = (
        ceiling.switches_off & {CONNECTORS, *classes} if ceiling is not None else frozenset()
    )
    bundles = left_out_bundles()
    # A server of the user's of the same name is not the bundle's.
    worded_off = {
        name
        for name, word in server_tool_words().items()
        if word in words_off
        and (
            servers is None
            or (name in servers and getattr(servers[name], "source", "builtin") == "builtin")
        )
    }
    if not bundles and not worded_off and not switches_off and not left_out():
        return None
    if servers is None:
        return frozenset()
    allowed = servers_allowed(
        servers,
        # Every installed part's classes: one only a left-out part tells
        # apart is never on.
        _server_classes(process_parts()[0]),
        classes_on=classes.keys() - switches_off,
        connectors=CONNECTORS not in switches_off,
        keep_builtin=True,
    )
    return allowed - worded_off - (bundle_servers(bundles) if bundles else frozenset())


#: The agent's own sets that run code on the computer.
_RUNS_CODE = frozenset({"execute_code", "bash"})


def sets_off(ceiling: ToolCeiling | None) -> frozenset[str]:
    """The switchable sets ``ceiling`` takes off, which no agent of its turn
    binds: those of the words it switches off that the turn's parts give, and
    the ones that run code on a turn that saves nothing."""
    if ceiling is None:
        return frozenset()
    words = tool_word_sets()
    off = frozenset(words[word] for word in ceiling.words_off if word in words)
    return off | _RUNS_CODE if ceiling.saves_nothing else off


def shell_reach(reach: frozenset[str] | None, *, code: bool) -> frozenset[str] | None:
    """The servers a script an agent's Bash runs may call, beside code that
    reaches ``reach`` where the agent binds ``execute_code``: what its code
    reaches, and none without code. Connectors are a Code capability, as a
    bot's and a subagent's settings show them, though a shell could start
    Python that imports the wrappers."""
    return reach if code else frozenset()


@dataclass(frozen=True)
class CeilingPlan:
    """What a build binds under its turn's ceiling, worked out once
    (``plan``).

    ``kept`` names every set the main agent binds, which its prompt and row
    writers read (``PromptBuild.tool_sets``, ``RowBuild.tool_sets``). ``off``
    names the switchable sets the ceiling takes off, which no agent of the
    turn binds, and ``above`` the tools of those the build had already made.
    ``classes_off`` names the server classes it switches off. ``allowed``
    names the parts' tools a turn that saves nothing binds, which the build
    adds its own reads to, and is None on every other turn.
    """

    kept: frozenset[str]
    off: frozenset[str] = frozenset()
    above: frozenset[str] = frozenset()
    classes_off: frozenset[str] = frozenset()
    allowed: frozenset[str] | None = None

    @property
    def code(self) -> bool:
        return "execute_code" in self.kept

    @property
    def bash(self) -> bool:
        return "bash" in self.kept

    @property
    def web(self) -> bool:
        return "web_search" in self.kept

    @classmethod
    def plan(
        cls,
        ceiling: ToolCeiling | None,
        *,
        own_tools: Mapping[str, Sequence[Any]],
        given: Iterable[ToolSet],
        skills: Collection[str],
    ) -> CeilingPlan:
        """The plan of a build whose own sets made ``own_tools`` (by set) and
        whose parts gave ``given``, with ``skills`` its registry once the
        parts withheld theirs: a set gated on a skill the registry lacks is
        not bound."""
        off = sets_off(ceiling)
        saves_nothing = ceiling is not None and ceiling.saves_nothing
        given = tuple(s for s in given if not saves_nothing or s.saves_nothing)
        bound = (
            *(name for name in own_tool_sets() if name != "web_search" or web_tools() is not None),
            *(s.name for s in given if s.skill is None or s.skill in skills),
        )
        made = {**own_tools, **{s.name: s.tools for s in given}}
        return cls(
            kept=frozenset(name for name in bound if name not in off),
            off=off,
            above=frozenset(
                tool.name for name, tools in made.items() if name in off for tool in tools
            ),
            classes_off=(
                ceiling.switches_off & server_classes().keys()
                if ceiling is not None
                else frozenset()
            ),
            allowed=(
                frozenset(name for s in given if s.name not in off for name in s.saves_nothing)
                if saves_nothing
                else None
            ),
        )

    def cap(self, definition: SubagentDefinition) -> SubagentDefinition:
        """``definition`` within the ceiling: the sets above it off its
        tools, and each class switched off on its field of that name.
        ``CONNECTORS`` is left to the turn's reach the compiler keeps it
        within, since the field's off takes the deployment's own servers too
        (``servers_allowed``)."""
        changes: dict[str, Any] = {}
        tools = [name for name in definition.tools if name not in self.off]
        if tools != definition.tools:
            changes.update(tools=tools, tools_narrowed=True)
        for name in self.classes_off:
            if getattr(definition, name) != "off":
                changes[name] = "off"
        return replace(definition, **changes) if changes else definition
