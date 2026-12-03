"""The handles one server process shares.

The lifespan in ``app/lifespan.py`` sets each at boot and everything else reads
them here, so a module that needs the loaded config or the checkpointer does
not import the application to get it. Each is ``None`` until then, and stays
``None`` in a process that runs no lifespan (a script, a test) unless that
process sets it.

They are this process's own connections and loaded configuration. None of
them says what is running: that is in Postgres.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from harness.config.agent import AgentConfig
    from src.server.services.llm.service import LLMService
    from src.server.services.plugins.bundled import ComponentOwners

# The agent's configuration (loaded from config files)
agent_config: AgentConfig | None = None
# Which bundle owns each shipped MCP server and skill, as of the read that
# composed `agent_config`. Enforcement reads this rather than re-reading
# plugins/, so it cannot disagree with the server set actually running; the
# Plugins page keeps the live read, where showing an edited manifest at once
# is the point. See services/plugins/bundled.enforcement_owners.
bundle_owners: ComponentOwners | None = None
# The agent's LangGraph checkpointer for state persistence
checkpointer: Any | None = None
# LangGraph Store for cross-turn metadata persistence
store: Any | None = None
# Generic one-shot LLM call wrapper (BYOK/OAuth-aware)
llm_service: LLMService | None = None
