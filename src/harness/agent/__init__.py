"""Agent package - AI agent implementations using deepagent.

This package provides the PTC (Programmatic Tool Calling) agent pattern:
- Uses deepagent for orchestration and sub-agent delegation
- Integrates sandbox via SandboxBackend
- MCP tools accessed through execute_code tool

Structure:
- agent.py: AgentBuilder, which builds the agent
- backends/: Custom backends (SandboxBackend)
- prompts/: Prompt templates (base, research)
- tools/: Custom tools (execute_code, research)
- langchain_tools/: LangChain @tool implementations (Bash, Read, Write, Edit, Glob, Grep)
- subagents/: Sub-agent definitions

Configuration:
- All config classes in harness.config package
- Programmatic (default): Create AgentConfig directly or use AgentConfig.create()
- File-based: Use load_from_files() from harness.config
"""

# Re-export from harness.config (lightweight — no heavy dependencies)
from harness.config import (
    # Config classes (pure data)
    AgentConfig,
    LLMConfig,
    LLMDefinition,
    # Utilities
    configure_logging,
    ensure_config_dir,
    find_config_file,
    find_project_root,
    # Template generation
    generate_config_template,
    get_config_search_paths,
    # Config path utilities
    get_default_config_dir,
    load_core_from_files,
    load_from_dict,
    # Config loading
    load_from_files,
)

# Heavy imports (AgentBuilder, graph, subagents) are deferred to avoid pulling in
# the middleware chain and src.* dependencies at package import time.
_LAZY_IMPORTS = {
    "AgentBuilder": ".agent",
    "DaytonaBackend": ".backends",
    "SandboxBackend": ".backends",
    "SessionProvider": ".graph",
    "build_agent_graph": ".graph",
    "SubagentCompiler": ".subagents",
    "SubagentDefinition": ".subagents",
    "SubagentRegistry": ".subagents",
}


def __getattr__(name: str):
    if name in _LAZY_IMPORTS:
        import importlib
        module = importlib.import_module(_LAZY_IMPORTS[name], __name__)
        value = getattr(module, name)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    # Config classes (pure data)
    "AgentConfig",
    "DaytonaBackend",
    "SandboxBackend",
    "LLMConfig",
    "LLMDefinition",
    # Agent
    "AgentBuilder",
    # Graph factory
    "SessionProvider",
    "build_agent_graph",
    # Utilities
    "configure_logging",
    "SubagentCompiler",
    "SubagentDefinition",
    "SubagentRegistry",
    "ensure_config_dir",
    "find_config_file",
    "find_project_root",
    # Template generation
    "generate_config_template",
    "get_config_search_paths",
    # Config path utilities
    "get_default_config_dir",
    "load_core_from_files",
    "load_from_dict",
    # Config loaders (optional file-based)
    "load_from_files",
]
