"""Hand-offs and new workspaces the user approved in advance.

The settings live in ``other_preference``, which the agent cannot write. New
workspaces are made with ``la``, whose approval reads its setting itself
(``cli_approval``). The hand-off's is read when the model proposes the call
and recorded against that call in the thread state, never when the tool runs
(``harness.agent.middleware.preapproval``), so a hand-off the user declined
while its card was pending does not run.
"""

import logging
from typing import Any

from langgraph.config import get_config

from harness.agent.middleware.preapproval import PreapprovalMiddleware
from harness.agent.pending_calls import runnable_calls
from src.server.contracts.group_chat import teammate_call
from src.tools.secretary._commands import HANDOFF_TOOL_NAME

logger = logging.getLogger(__name__)

AUTO_APPROVE_HANDOFFS = "auto_approve_handoffs"
#: Lets ``la workspaces create`` run without asking in the app; the web's
#: Settings and the create dialog's "always" save it.
AUTO_APPROVE_WORKSPACE_CREATION = "auto_approve_workspace_creation"


async def standing_approval(user_id: str, key: str) -> bool:
    """Whether the user turned on the ``other_preference`` setting ``key``."""
    from src.server.database.user import get_user_preferences

    try:
        # Uncached: a read racing the write that turned it off could cache
        # the old yes.
        prefs = await get_user_preferences(user_id, cached=False)
    except Exception:
        # Asking is the default, so a setting that cannot be read asks
        # instead of failing the call.
        logger.warning(
            f"Could not read approval settings for user {user_id}; asking",
            exc_info=True,
        )
        return False
    other = (prefs or {}).get("other_preference") or {}
    return other.get(key) is True


class StandingApprovalMiddleware(PreapprovalMiddleware):
    """Records which of a model call's hand-offs need no approval card."""

    held_tools = frozenset({HANDOFF_TOOL_NAME})

    def __init__(self, user_id: str | None) -> None:
        super().__init__()
        self._user_id = user_id

    async def aafter_model(self, state: Any, runtime: Any) -> dict[str, Any] | None:
        if not self._user_id:
            return None
        _, calls = runnable_calls(state.get("messages") or [])
        handoffs = [call["id"] for call in calls if call.get("name") in self.held_tools]
        if not handoffs:
            return None
        # A teammate's call to the user's bot runs as the user, but the user
        # approved in advance only their own agents' hand-offs.
        approved = not teammate_call(_run_config()) and await standing_approval(
            self._user_id, AUTO_APPROVE_HANDOFFS
        )
        return {"preapproved_calls": handoffs if approved else []}


def _run_config() -> dict[str, Any]:
    """The config of the run this is called in; empty outside one."""
    try:
        return get_config()
    except RuntimeError:
        return {}
