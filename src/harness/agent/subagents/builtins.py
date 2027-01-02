"""Built-in subagent definitions.

These are the default subagents shipped with the agent and the installed
parts. A definition in ``agent_config.yaml`` with one's name changes only the
fields it sets.
"""

from __future__ import annotations

from collections.abc import Mapping
from functools import lru_cache
from types import MappingProxyType

from harness.agent.parts import AgentPart, absent, installed, merge_by_part
from harness.agent.subagents.definition import SubagentDefinition
from harness.agent.subagents.tool_sets import tool_set_order

_RESEARCH = SubagentDefinition(
    name="research",
    description=(
        "Delegate research to the sub-agent researcher. "
        "Give this researcher one specific topic or question at a time. "
        "The researcher will search the web and provide findings with citations."
    ),
    role_prompt_template="roles/researcher.md.j2",
    tools=["web_search", "filesystem"],
    sections={
        "workspace_paths": False,
        "tool_guide": False,
        "data_processing": False,
        "visualizations": False,
    },
)

_REPORT_BUILDER = SubagentDefinition(
    name="report-builder",
    description=(
        "Delegate document creation to the report builder sub-agent. "
        "This agent specializes in producing polished DOCX reports, XLSX "
        "models, PPTX presentations, and PDF files. Give it the analysis "
        "results and desired output format. Loads the relevant format "
        "skill (xlsx/docx/pptx/pdf) as its first action."
    ),
    role_prompt_template="roles/report_builder.md.j2",
    tools=["execute_code", "filesystem", "bash"],
    sections={
        "workspace_paths": True,
        "tool_guide": True,
        "data_processing": False,
        "visualizations": True,
    },
)


def _general_purpose(tools: tuple[str, ...]) -> SubagentDefinition:
    return SubagentDefinition(
        name="general-purpose",
        description=(
            "Delegate complex tasks to the general-purpose sub-agent. "
            "This agent has access to all filesystem tools "
            "(read, write, edit, glob, grep, bash) and can execute Python "
            "code with MCP tools. Use for multi-step operations, data "
            "processing, file manipulation, or any task requiring full tool access."
        ),
        role_prompt_template="roles/general.md.j2",
        # Every set there is, so it is whatever the parts make it.
        tools=list(tools),
        memory=True,
        sections={
            "workspace_paths": True,
            "tool_guide": True,
            "data_processing": True,
            "visualizations": True,
        },
    )


def _checker(tools: tuple[str, ...]) -> SubagentDefinition:
    return SubagentDefinition(
        name="checker",
        description=(
            "Takes one scheduled look for a wakeup's check and decides whether it should wake the agent. "
            "It answers in a few steps, from the web, data tools and code."
        ),
        custom_prompt_template="subagents/roles/checker.md.j2",
        # A check has no files to edit and no other agent's work to read.
        tools=[t for t in tools if t != "filesystem"],
        brokerages="off",
        # Run by a check (``checker.run_checker``), never by a Task.
        roles=frozenset(),
    )


@lru_cache(maxsize=8)
def _builtins(parts: tuple[AgentPart, ...]) -> Mapping[str, SubagentDefinition]:
    # Keyed on the parts, as the tool words are: every turn merges subagents.
    order = tool_set_order(parts)
    own = {
        defn.name: defn
        for defn in (_RESEARCH, _general_purpose(order), _REPORT_BUILDER, _checker(order))
    }
    added = merge_by_part(
        "subagent",
        (
            (part.name, {defn.name: defn})
            for part in parts
            if part.subagents is not None
            for defn in part.subagents()
        ),
        taken=dict.fromkeys(own, "the agent"),
    )
    return MappingProxyType(
        {
            "research": own["research"],
            "general-purpose": own["general-purpose"],
            **added,
            "report-builder": own["report-builder"],
            "checker": own["checker"],
        }
    )


def builtin_subagents() -> Mapping[str, SubagentDefinition]:
    """The built-in subagents by name, in the order the roster lists them."""
    return _builtins(installed())


@lru_cache(maxsize=8)
def _names_of(parts: tuple[AgentPart, ...]) -> frozenset[str]:
    return frozenset(
        defn.name for part in parts if part.subagents is not None for defn in part.subagents()
    )


def absent_subagents() -> frozenset[str]:
    """The names of the subagents the packs this process does not run would
    define, which a config may enable and this deployment leaves out."""
    return _names_of(absent())
