"""Declarative subagent system.

Public API:
    SubagentDefinition  — dataclass describing a subagent
    SubagentRegistry    — merges built-in + user-defined definitions
    SubagentCompiler    — compiles definitions into SubAgent TypedDicts
    builtin_subagents   — shipped defaults, the installed parts' among them
    create_subagents    — main entry point
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from harness.agent.roles import AgentRole

from .builtins import absent_subagents, builtin_subagents
from .compiler import SubagentCompiler
from .definition import SubagentDefinition
from .registry import SubagentRegistry

if TYPE_CHECKING:
    from .merge import ResolvedSubagents


def create_subagents(
    roster: ResolvedSubagents,
    compiler: SubagentCompiler,
    role: AgentRole,
) -> list[dict[str, Any]]:
    """Compile the roster's enabled subagents for ``role`` into SubAgent
    TypedDicts. A part's built-in that the turn's parts scope leaves out
    (``absent_subagents``) is left out of it: the roster was resolved for
    every installed part."""
    absent = absent_subagents()
    return [
        compiler.compile(defn)
        for defn in roster.for_role(role)
        if defn.source == "custom" or defn.name not in absent
    ]


__all__ = [
    "SubagentCompiler",
    "SubagentDefinition",
    "SubagentRegistry",
    "builtin_subagents",
    "create_subagents",
]
