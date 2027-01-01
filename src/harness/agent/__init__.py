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
