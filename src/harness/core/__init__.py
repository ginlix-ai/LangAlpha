"""The agent harness's core infrastructure.

An open source implementation of Programmatic Tool Calling (PTC) with MCP,
where agents generate executable Python code to interact with MCP servers.

This package provides the core infrastructure:
- Sandbox: the computer an agent's code runs on
- MCPRegistry: MCP server connections and tool discovery
- ToolFunctionGenerator: Convert MCP schemas to Python functions
- Session/SessionManager: Session lifecycle management
- Config: Configuration loading

For agent implementations, see the agent package.
"""

__version__ = "0.1.0"

from harness.config.core import CoreConfig

from .mcp_registry import MCPRegistry, MCPToolInfo
from .sandbox import Sandbox
from .session import Session, SessionManager
from .tool_generator import ToolFunctionGenerator

__all__ = [
    "CoreConfig",
    "MCPRegistry",
    "MCPToolInfo",
    "Sandbox",
    "Session",
    "SessionManager",
    "ToolFunctionGenerator",
]
