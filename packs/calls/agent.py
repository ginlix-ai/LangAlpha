"""What the calls pack adds to an agent: its two tools and a routing line."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from harness.agent.parts import AgentPart, PromptBuild, ToolBuild, ToolSet

_PROMPTS = Path(__file__).parent / "prompts"


def _tool_sets(build: ToolBuild) -> tuple[ToolSet, ...]:
    from src.packs.calls.tools import CALENDAR, NOTES, make_call_calendar, make_meeting_notes

    return (
        ToolSet(
            name="calls",
            tools=(make_call_calendar(build.user_id), make_meeting_notes(build.user_id)),
            free_of_computer=(CALENDAR, NOTES),
        ),
    )


def _prompt_defaults() -> Mapping[str, Any]:
    return {"calls_enabled": True}


def _prompt_vars(build: PromptBuild) -> Mapping[str, Any]:
    # The main agent binds the tools; a subagent only when it asks for the set.
    return {"calls_enabled": build.main_agent or "calls" in build.tool_sets}


def _prompt_templates() -> Path:
    return _PROMPTS


def _prompt_sources() -> Iterable[Path]:
    return (*_PROMPTS.rglob("*.j2"), Path(__file__))


AGENT = AgentPart(
    name="calls",
    tool_sets=_tool_sets,
    prompt_defaults=_prompt_defaults,
    prompt_vars=_prompt_vars,
    prompt_templates=_prompt_templates,
    prompt_sources=_prompt_sources,
)
