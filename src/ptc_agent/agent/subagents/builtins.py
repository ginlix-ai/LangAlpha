"""Built-in subagent definitions.

These are the default subagents shipped with the agent and the installed
parts. A definition in ``agent_config.yaml`` with one's name changes only the
fields it sets.
"""

from __future__ import annotations

from collections.abc import Mapping
from functools import lru_cache
from types import MappingProxyType

from ptc_agent.agent.parts import AgentPart, installed
from ptc_agent.agent.subagents.definition import SubagentDefinition
from ptc_agent.agent.subagents.tool_sets import tool_set_order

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


def _general_purpose() -> SubagentDefinition:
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
        # Every set there is, so it is whatever the installed parts make it.
        tools=list(tool_set_order()),
        memory=True,
        sections={
            "workspace_paths": True,
            "tool_guide": True,
            "data_processing": True,
            "visualizations": True,
        },
    )


@lru_cache(maxsize=8)
def _builtins(parts: tuple[AgentPart, ...]) -> Mapping[str, SubagentDefinition]:
    # Keyed on the parts, as the tool words are: every turn merges subagents.
    own = {defn.name: defn for defn in (_RESEARCH, _general_purpose(), _REPORT_BUILDER)}
    out = {name: own[name] for name in ("research", "general-purpose")}
    for part in parts:
        if part.subagents is None:
            continue
        for defn in part.subagents():
            if defn.name in own or defn.name in out:
                raise ValueError(
                    f"the {part.name!r} agent part defines the subagent "
                    f"{defn.name!r}, which is already built in"
                )
            out[defn.name] = defn
    out["report-builder"] = own["report-builder"]
    return MappingProxyType(out)


def builtin_subagents() -> Mapping[str, SubagentDefinition]:
    """The built-in subagents by name, in the order the roster lists them."""
    return _builtins(installed())
