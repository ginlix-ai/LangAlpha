"""What a product area adds to an agent.

The agent's assembly owns the order of everything it builds: which tools come
first, where each middleware sits, how the prompt is laid out. A part fills
named places in that order and chooses none of it, so adding a product area
cannot move what the model's cached prefix is made of.

The parts a process runs are installed once, where the process starts, from
code on disk: every worker installs the same ones and nothing installs any
while requests run. An agent built with none installed is the agent alone.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ptc_agent.config.agent import AgentConfig


@dataclass(frozen=True)
class ToolBuild:
    """What a part may read to decide the tools of one build."""

    config: AgentConfig
    filesystem_backend: Any


@dataclass(frozen=True)
class ToolSet:
    """Tools every agent of a build gets, the main agent and its subagents.

    ``name`` is the word a subagent's definition asks for the set by.
    ``free_of_computer`` names the tools that reach only the server, which do
    not wait for the computer's synced files; a name that is not bound in
    this build is harmless.
    """

    name: str
    tools: tuple[Any, ...]
    free_of_computer: tuple[str, ...] = ()


@dataclass(frozen=True)
class RowBuild:
    """What a part may read to decide the main agent's row writers."""

    config: AgentConfig
    guidance: str


@dataclass(frozen=True)
class AgentPart:
    """One product area's additions, named after the area.

    ``tool_sets`` is called once per build and its sets follow the agent's
    own shared tools, in the order returned.

    ``row_writers`` returns middleware that writes rows into the main
    agent's history before a model call. They sit after every row writer of
    the agent's own, so a row of theirs follows the turn's anchor, and
    before the carrier that composes the rows into the request.
    """

    name: str
    tool_sets: Callable[[ToolBuild], tuple[ToolSet, ...]] | None = None
    row_writers: Callable[[RowBuild], tuple[Any, ...]] | None = None


_installed: tuple[AgentPart, ...] = ()


def install(parts: Iterable[AgentPart]) -> None:
    """Set the parts of every agent this process builds, replacing any set
    before. Called where the process starts, before it builds an agent."""
    global _installed
    _installed = tuple(parts)


def installed() -> tuple[AgentPart, ...]:
    return _installed
