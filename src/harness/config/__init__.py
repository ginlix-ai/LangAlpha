"""Unified configuration package for the agent harness.

This package consolidates all configuration-related code:
- core.py: Core infrastructure configs (Daytona, E2B, MCP, Filesystem, Security, Logging)
- agent.py: Agent-specific configs (AgentConfig, LLMConfig, LLMDefinition)
- loaders.py: File-based configuration loading
- utils.py: Shared utilities for config parsing

Usage:
    # Programmatic configuration (recommended)
    from langchain_anthropic import ChatAnthropic
    from harness.config import AgentConfig

    llm = ChatAnthropic(model="claude-sonnet-4-20250514")
    config = AgentConfig.create(llm=llm)

    # File-based configuration (for CLI, etc.)
    from harness.config import load_from_files
    config = await load_from_files()

    # Core config only (for SessionManager)
    from harness.config import load_core_from_files
    core_config = await load_core_from_files()
"""

# Core data classes
# Agent data classes
from harness.config.agent import (
    AgentConfig,
    LLMConfig,
    LLMDefinition,
    CompactionConfig,
)
from harness.config.core import (
    ConfigRefused,
    CoreConfig,
    DaytonaConfig,
    DockerConfig,
    DaytonaV2Config,
    E2BConfig,
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    MCPServerConfig,
    SandboxConfig,
    SecurityConfig,
    SSHConfig,
)

# An operator-declared MCP server's headers, read from the environment
from harness.config.header_env import HeaderExpansionError, expand_headers

# File-based loading
from harness.config.loaders import (
    generate_config_template,
    load_core_from_files,
    load_from_dict,
    load_from_files,
)
from harness.config.file_utils import (
    ConfigContext,
    ensure_config_dir,
    find_config_file,
    find_project_root,
    get_config_search_paths,
    get_default_config_dir,
)

# Utilities
from harness.config.utils import configure_structlog

# Backward compat alias
configure_logging = configure_structlog

__all__ = [
    # Agent data classes
    "AgentConfig",
    # Context enum
    "ConfigContext",
    "ConfigRefused",
    # Core data classes
    "CoreConfig",
    "DaytonaConfig",
    "DockerConfig",
    "DaytonaV2Config",
    "E2BConfig",
    "FilesystemConfig",
    "HeaderExpansionError",
    "LLMConfig",
    "LLMDefinition",
    "LoggingConfig",
    "MCPConfig",
    "MCPServerConfig",
    "expand_headers",
    "SandboxConfig",
    "SSHConfig",
    "SecurityConfig",
    "CompactionConfig",
    # Utilities
    "configure_logging",  # backward compat alias
    "configure_structlog",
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
    # Config loading
    "load_from_files",
]
