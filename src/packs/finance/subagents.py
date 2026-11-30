"""Finance's built-in subagents.

Their role templates sit in the pack's prompt folder, which the prompt
loader searches after the agent's own, by the path each definition names.
"""

from __future__ import annotations

from ptc_agent.agent.subagents.definition import SubagentDefinition

SUBAGENTS = (
    SubagentDefinition(
        name="data-prep",
        description=(
            "Delegate data fetching and preparation to the data prep sub-agent. "
            "This agent pulls data from MCP financial data servers (price, "
            "fundamentals, macro, options), cleans and transforms it, and saves "
            "structured datasets to files. Use for bulk data collection, "
            "multi-ticker data gathering, or preparing datasets for analysis. "
            "Can run multiple instances in parallel for different data needs."
        ),
        role_prompt_template="roles/data_prep.md.j2",
        tools=["execute_code", "filesystem", "bash", "finance"],
        sections={
            "workspace_paths": True,
            "tool_guide": True,
            "data_processing": True,
            "visualizations": False,
        },
    ),
    SubagentDefinition(
        name="equity-analyst",
        description=(
            "Delegate financial analysis tasks to the equity analyst sub-agent. "
            "This agent can search the web, execute Python code with MCP financial "
            "data tools, and build models/charts. Use for company analysis, "
            "valuation, earnings analysis, sector research, or any task requiring "
            "both web research and financial data processing."
        ),
        role_prompt_template="roles/equity_analyst.md.j2",
        tools=["execute_code", "filesystem", "bash", "finance", "web_search"],
        # New analysis is the workspace's own: the Chief of Staff hands it to
        # that workspace's analyst, so the workspace keeps the work and its
        # history.
        roles=frozenset({"analyst"}),
        memory=True,
        sections={
            "workspace_paths": True,
            "tool_guide": True,
            "data_processing": True,
            "visualizations": True,
        },
    ),
)
