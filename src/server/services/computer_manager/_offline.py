"""A session for a turn that runs while its computer is away.

The user chose an answer now over waiting for the machine
(``computer_wait``). The agent is built as ever, so its tools and prompt stay
those of the thread, and each call on the computer fails at once with the
machine's own reason. The session is the turn's alone: it is never cached, so
the next turn dials the machine again.
"""

from __future__ import annotations

import logging

from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from harness.core.session import Session
from src.server.database.workspace import get_workspace as db_get_workspace

logger = logging.getLogger(__name__)


class OfflineSessionMixin:
    async def offline_session(self, workspace_id: str, error: SSHConnectError) -> Session:
        """A session on ``workspace_id``'s computer, which ``error`` found
        away. Nothing is dialed, started or cached."""
        binding = await self.resolve_binding(workspace_id)
        session = Session(
            f"{binding.computer_id} (offline)",
            self._core_config_for(binding),
            computer_id=binding.computer_id,
            resource_tier=binding.resource_tier,
        )
        await session.open_unreachable(binding.provider_ref, error)
        workspace = await db_get_workspace(workspace_id)
        try:
            # The connectors that run from the server need no computer.
            await self._apply_session_mcp(
                binding,
                binding.user_id,
                session,
                ws_version=int((workspace or {}).get("mcp_config_version") or 0),
            )
        except Exception:
            logger.warning(
                "Connectors not resolved for a turn without computer %s",
                binding.computer_id,
                exc_info=True,
            )
        await self._load_history(binding.computer_id, session.sandbox)
        return session
