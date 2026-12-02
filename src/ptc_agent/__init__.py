"""PTC Agent - Programmatic Tool Calling for AI agents with MCP.

This package provides:
- Core infrastructure (sandbox, MCP, sessions)
- Agent implementations (PTCAgent, tools, middleware)
- Configuration system
- Utility functions

Quick start:
    from ptc_agent import AgentConfig, PTCAgent
    from ptc_agent.core import SessionManager

    config = AgentConfig.create(llm=your_llm)
    session = SessionManager.get_session("my_session", config.to_core_config())
    await session.initialize()

    agent = PTCAgent(config)
    executor = agent.create_agent(session.sandbox, session.mcp_registry)
"""

__version__ = "0.1.0"

# Lightweight config imports — these are safe to load eagerly since
# ptc_agent.config has no dependencies on heavy modules (agent, middleware, src.*).
from ptc_agent.config import (
    AgentConfig,
    CoreConfig,
    LLMConfig,
    LLMDefinition,
    load_core_from_files,
    load_from_files,
)

#: The modules the layers above this package are meant to import: its
#: contracts and the vocabulary they are written in. Every other module is the
#: package's own, and ``tests/unit/test_layer_boundaries.py`` counts the server,
#: tools and packs imports into those, so they can only fall. Strings, so
#: reading the list imports nothing.
PUBLIC_MODULES: tuple[str, ...] = (
    "ptc_agent",  # PTCAgent, the config classes and their loaders
    "ptc_agent.agent.graph",  # building an agent over a session a caller provides
    "ptc_agent.agent.host",  # what the application an agent runs in keeps for it
    "ptc_agent.agent.parts",  # what a product area adds to an agent
    "ptc_agent.agent.roles",  # the roles a turn runs in
    "ptc_agent.agent.tools.turn_tool",  # how a part declares a tool built every turn
    "ptc_agent.agent.wire",  # spellings the agent and its application both read
    "ptc_agent.config",  # the config classes and loaders
    "ptc_agent.config.agent",  # AgentConfig and its sections
    "ptc_agent.config.core",  # CoreConfig and its sections
    "ptc_agent.config.file_utils",  # reading agent_config.yaml with its overlay
    "ptc_agent.config.loaders",  # building config from files
    "ptc_agent.config.plugins",  # the Agent Plugins bundles and their metadata
    "ptc_agent.config.utils",  # config sections built in code, the provider named
    "ptc_agent.core",  # the session, sandbox and MCP records together
    "ptc_agent.core.mcp_registry",  # the MCP servers a session connects
    "ptc_agent.core.paths",  # where things sit on a computer and in a workspace
    "ptc_agent.core.project_context",  # which workspace folder a turn belongs to
    "ptc_agent.core.sandbox",  # the sandbox a session holds
    "ptc_agent.core.sandbox.browser_runtime.protocol",  # names shared with a computer's browser
    "ptc_agent.core.sandbox.jobs.protocol",  # a detached job's wire, whose outbox a part fills
    "ptc_agent.core.sandbox.livefs_runtime.protocol",  # names shared with the file mount
    "ptc_agent.core.sandbox.providers",  # the sandbox provider factory
    "ptc_agent.core.sandbox.providers.ssh_errors",  # how an SSH machine failed to connect
    "ptc_agent.core.sandbox.runtime",  # the runtime and provider interfaces
    "ptc_agent.core.session",  # a conversation's session and its manager
)

# Heavy imports (PTCAgent, SessionManager, etc.) are deferred via __getattr__
# to avoid pulling in the agent/middleware/src.* chain at import time.
# This allows `from ptc_agent.config.file_utils import X` to work without
# triggering the entire dependency graph.

_LAZY_IMPORTS = {
    # ptc_agent.agent
    "DaytonaBackend": "ptc_agent.agent.backends",
    "SandboxBackend": "ptc_agent.agent.backends",
    "PTCAgent": "ptc_agent.agent.agent",
    # ptc_agent.core
    "MCPRegistry": "ptc_agent.core",
    "MCPToolInfo": "ptc_agent.core",
    "PTCSandbox": "ptc_agent.core",
    "Session": "ptc_agent.core",
    "SessionManager": "ptc_agent.core",
}


def __getattr__(name: str):
    if name in _LAZY_IMPORTS:
        import importlib
        module = importlib.import_module(_LAZY_IMPORTS[name])
        value = getattr(module, name)
        # Cache on the module to avoid repeated lookups
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    # Config (eagerly loaded)
    "AgentConfig",
    "CoreConfig",
    "LLMConfig",
    "LLMDefinition",
    "load_core_from_files",
    "load_from_files",
    # Agent (lazy)
    "DaytonaBackend",
    "SandboxBackend",
    "PTCAgent",
    # Core (lazy)
    "MCPRegistry",
    "MCPToolInfo",
    "PTCSandbox",
    "Session",
    "SessionManager",
    # Version
    "__version__",
]
