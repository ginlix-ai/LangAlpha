"""The agent harness: an agent that calls MCP tools by Programmatic Tool Calling.

This package provides:
- Core infrastructure (sandbox, MCP, sessions)
- Agent implementations (AgentBuilder, tools, middleware)
- Configuration system

Quick start:
    from harness import AgentBuilder, AgentConfig
    from harness.core import SessionManager

    config = AgentConfig.create(llm=your_llm)
    session = SessionManager.get_session("my_session", config.to_core_config())
    await session.initialize()

    builder = AgentBuilder(config)
    graph = builder.build(session.sandbox, session.mcp_registry)
"""

__version__ = "0.1.0"

# Lightweight config imports — these are safe to load eagerly since
# harness.config has no dependencies on heavy modules (agent, middleware, src.*).
from harness.config import (
    AgentConfig,
    CoreConfig,
    LLMConfig,
    load_core_from_files,
    load_from_files,
)

#: The modules the layers above this package are meant to import: its
#: contracts and the vocabulary they are written in. Every other module is the
#: package's own, and ``tests/unit/test_layer_boundaries.py`` counts the server,
#: tools and packs imports into those, so they can only fall. Strings, so
#: reading the list imports nothing.
PUBLIC_MODULES: tuple[str, ...] = (
    "harness",  # AgentBuilder, the config classes and their loaders
    "harness.agent.bot_memory",  # what a bot keeps for itself, and where
    "harness.agent.graph",  # building an agent over a session a caller provides
    "harness.agent.host",  # what the application an agent runs in keeps for it
    "harness.agent.parts",  # what a product area adds to an agent
    "harness.agent.steps",  # complete model steps a checkpoint may end on
    "harness.agent.roles",  # the roles a turn runs in
    "harness.agent.subagents.ceiling",  # the most a turn's agents may use
    "harness.agent.subagents.checker",  # the checker subagent run with no turn around it
    "harness.agent.subagents.definition",  # how a part defines a subagent
    "harness.agent.tools.turn_tool",  # how a part declares a tool built every turn
    "harness.agent.wire",  # spellings the agent and its application both read
    "harness.config",  # the config classes and loaders
    "harness.config.agent",  # AgentConfig and its sections
    "harness.config.core",  # CoreConfig and its sections
    "harness.config.file_utils",  # reading agent_config.yaml with its overlay
    "harness.config.loaders",  # building config from files
    "harness.config.plugins",  # the Agent Plugins bundles and their metadata
    "harness.config.utils",  # config sections built in code, the provider named
    "harness.core",  # the session, sandbox and MCP records together
    "harness.core.mcp_registry",  # the MCP servers a session connects
    "harness.core.paths",  # where things sit on a computer and in a workspace
    "harness.core.project_context",  # which workspace folder a turn belongs to
    "harness.core.sandbox",  # the sandbox a session holds
    "harness.core.sandbox.browser_runtime.protocol",  # names shared with a computer's browser
    "harness.core.sandbox.browser_runtime.proxy_wire",  # a forward proxy's wire, apart from its address rule
    "harness.core.sandbox.jobs.protocol",  # a detached job's wire, whose outbox a part fills
    "harness.core.sandbox.livefs_runtime.protocol",  # names shared with the file mount
    "harness.core.sandbox.providers",  # the sandbox provider factory
    "harness.core.sandbox.providers.ssh_errors",  # how an SSH machine failed to connect
    "harness.core.sandbox.runtime",  # the runtime and provider interfaces
    "harness.core.session",  # a conversation's session and its manager
)

# Heavy imports (AgentBuilder, SessionManager, etc.) are deferred via __getattr__
# to avoid pulling in the agent/middleware/src.* chain at import time.
# This allows `from harness.config.file_utils import X` to work without
# triggering the entire dependency graph.

_LAZY_IMPORTS = {
    # harness.agent
    "DaytonaBackend": "harness.agent.backends",
    "SandboxBackend": "harness.agent.backends",
    "AgentBuilder": "harness.agent.agent",
    # harness.core
    "MCPRegistry": "harness.core",
    "MCPToolInfo": "harness.core",
    "Sandbox": "harness.core",
    "Session": "harness.core",
    "SessionManager": "harness.core",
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
    "load_core_from_files",
    "load_from_files",
    # Agent (lazy)
    "DaytonaBackend",
    "SandboxBackend",
    "AgentBuilder",
    # Core (lazy)
    "MCPRegistry",
    "MCPToolInfo",
    "Sandbox",
    "Session",
    "SessionManager",
    # Version
    "__version__",
]
