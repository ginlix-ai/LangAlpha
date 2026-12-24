"""What the sample adds to an agent: its tool and the word a bot's tool
settings switch it with, a routing line, a focus, a skill, the pages a job's
code found, and a Python package on the computer."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from harness.agent.parts import (
    AgentPart,
    JobOutbox,
    PromptBuild,
    SandboxWheel,
    ToolBuild,
    ToolSet,
    WheelRelease,
)

_PROMPTS = Path(__file__).parent / "prompts"


def _tool_sets(build: ToolBuild) -> tuple[ToolSet, ...]:
    from src.packs.example.reading_list import AddedIn
    from src.packs.example.tool import NAME, make_add_reading_item

    # The pack's turn inputs: the turn the build is for, None where the build
    # was handed none.
    added_in = build.inputs if isinstance(build.inputs, AddedIn) else None
    return (
        ToolSet(
            name="example",
            tools=(make_add_reading_item(build.user_id, added_in),),
            free_of_computer=(NAME,),
        ),
    )


def _tool_words() -> Mapping[str, str]:
    """``reading`` switches the set, for a bot's tools and a custom
    subagent's. A bundled server goes off with it by naming it in its
    ``plugin.json`` block (``"tool_word": "reading"``), as finance's market
    data servers name ``market_data``."""
    return {"reading": "example"}


def _prompt_defaults() -> Mapping[str, Any]:
    return {
        # After the product's sentence on the prompt's first line, so it
        # opens with its own space.
        "agent_focus": " You help the user keep a reading list.",
        # A build says whether its agent binds the tool (``_prompt_vars``);
        # a render with none behind it reads it bound.
        "reading_list_enabled": True,
    }


def _prompt_vars(build: PromptBuild) -> Mapping[str, Any]:
    # The sets the agent binds: a subagent's, or the main agent's under its
    # turn's ceiling, which takes the set off with the ``reading`` word.
    return {"reading_list_enabled": "example" in build.tool_sets}


def _prompt_templates() -> Path:
    return _PROMPTS


def _prompt_sources() -> Iterable[Path]:
    return (*_PROMPTS.rglob("*.j2"), Path(__file__))


def _bundles() -> tuple[str, ...]:
    """The reading-list skill."""
    return ("example-reading",)


def _job_outbox() -> Mapping[str, JobOutbox]:
    """The pages a job's code found, read back after the call's result."""
    from src.packs.example.found_pages import KIND, read_pages

    return {KIND: read_pages}


def _sandbox_wheels() -> tuple[SandboxWheel, ...]:
    """rfc3986, which the skill normalizes a page's address with. It is pure
    Python with no dependencies, so one wheel serves both platforms."""
    wheel = WheelRelease(
        url=(
            "https://files.pythonhosted.org/packages/ff/9a/"
            "9afaade874b2fa6c752c36f1548f718b5b83af81ed9b76628329dab81c1b/"
            "rfc3986-2.0.0-py2.py3-none-any.whl"
        ),
        sha256="50b1502b60e289cb37883f3dfd34532b8873c7de9f49bb546641ce9cbd256ebd",
        size=31326,
    )
    return (
        SandboxWheel(
            name="rfc3986",
            version="2.0.0",
            linux_x64=wheel,
            linux_arm64=wheel,
        ),
    )


AGENT = AgentPart(
    name="example",
    tool_sets=_tool_sets,
    tool_words=_tool_words,
    prompt_defaults=_prompt_defaults,
    prompt_vars=_prompt_vars,
    prompt_templates=_prompt_templates,
    prompt_sources=_prompt_sources,
    bundles=_bundles,
    job_outbox=_job_outbox,
    sandbox_wheels=_sandbox_wheels,
)
