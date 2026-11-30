"""Prompt templates for agent operations.

This module provides a Jinja2-based template system for agent prompts.
Templates are stored as .md.j2 files and can be composed using includes.

Time awareness: The loader captures session start time once at initialization.
All prompts automatically receive `date` and `datetime` variables from the session,
ensuring consistent values across all prompts (preserves input cache).

Usage:
    from ptc_agent.agent.prompts import get_loader, init_loader, format_tool_summary

    # Initialize loader at session start (optional - captures time)
    loader = init_loader()

    # Get the main system prompt (date auto-injected from session)
    prompt = loader.get_system_prompt()

    # Get a sub-agent prompt
    prompt = loader.get_subagent_prompt("researcher")

    # Format the MCP roster: the subagent compiler renders it inline, and the
    # main agents hand it to the runtime-context baseline to freeze.
    summary = format_tool_summary(tools_by_server, mode="summary", server_configs=configs)
"""

from .formatter import (
    RegistryTools,
    build_tool_summary_from_registry,
    format_registry_tools,
    format_subagent_summary,
    format_tool_summary,
    read_registry_tools,
    workspace_path_vars,
)
from .guidance import (
    DEFAULT_GUIDANCE,
    PromptGuidance,
    guidance_template_vars,
    resolve_prompt_guidance,
)
from .loader import (
    PromptLoader,
    format_current_time,
    get_loader,
    init_loader,
    part_prompt_vars,
    reset_loader,
)

__all__ = [
    "DEFAULT_GUIDANCE",
    "PromptGuidance",
    "PromptLoader",
    "RegistryTools",
    "build_tool_summary_from_registry",
    "format_current_time",
    "format_registry_tools",
    "format_subagent_summary",
    "format_tool_summary",
    "get_loader",
    "guidance_template_vars",
    "init_loader",
    "part_prompt_vars",
    "read_registry_tools",
    "reset_loader",
    "resolve_prompt_guidance",
    "workspace_path_vars",
]
