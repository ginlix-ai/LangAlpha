"""What the desk pack adds to an agent: TrackPlan and its routing line."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from harness.agent.parts import AgentPart, PromptBuild, ToolBuild, ToolSet

_PROMPTS = Path(__file__).parent / "prompts"


def _tool_sets(build: ToolBuild) -> tuple[ToolSet, ...]:
    # A plan is the sender's own: a shared workspace's turn records none.
    if build.user_id is None or not build.own_data:
        return ()
    from src.packs.desk.tools import TRACK, make_track_plan

    tool = make_track_plan(build.user_id, build.workspace_id or None, build.thread_id)
    return (ToolSet(name="desk", tools=(tool,), free_of_computer=(TRACK,)),)


def _prompt_defaults() -> Mapping[str, Any]:
    return {"desk_enabled": True}


def _prompt_vars(build: PromptBuild) -> Mapping[str, Any]:
    return {"desk_enabled": build.main_agent or "desk" in build.tool_sets}


def _prompt_templates() -> Path:
    return _PROMPTS


def _prompt_sources() -> Iterable[Path]:
    return (*_PROMPTS.rglob("*.j2"), Path(__file__))


AGENT = AgentPart(
    name="desk",
    tool_sets=_tool_sets,
    prompt_defaults=_prompt_defaults,
    prompt_vars=_prompt_vars,
    prompt_templates=_prompt_templates,
    prompt_sources=_prompt_sources,
)
