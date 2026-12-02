"""PTC Graph Factory: builds per-conversation agents with dependency-injected session management."""

import asyncio
import logging
from collections.abc import Mapping
from typing import Any, Protocol, runtime_checkable

from ptc_agent.agent.agent import PTCAgent
from ptc_agent.agent.middleware.runtime_context.epoch import Workspace
from ptc_agent.agent.parts import installed as installed_parts
from ptc_agent.agent.parts import merge_by_part
from ptc_agent.config import AgentConfig
from ptc_agent.core.session import Session

logger = logging.getLogger(__name__)


async def fetch_user_data_counts(user_id: str | None) -> dict[str, Any] | None:
    """The installed parts' counts for the static `<user_profile>` block,
    plus what the turn's calendar reads to resolve the user's key.

    Read per turn rather than through the cached profile: an edit they follow
    invalidates no cache, and what the turn derives from them has to follow
    the edit. Failure is non-fatal: returns None and the awareness block
    omits the counts line. With no part to read, a user's answer is an empty
    dict, which is a read that answered with nothing to count.
    """
    if not user_id:
        return None
    readers = [
        (part.name, part.user_data_counts)
        for part in installed_parts()
        if part.user_data_counts is not None
    ]
    try:
        answers = await asyncio.gather(*(read(user_id) for _, read in readers))
        for (name, _), answer in zip(readers, answers, strict=True):
            if not isinstance(answer, Mapping):
                raise TypeError(
                    f"the {name!r} agent part's counts read answered with "
                    f"{type(answer).__name__}, not a mapping"
                )
    except Exception:
        logger.warning("user-data counts fetch failed; awareness block will omit counts", exc_info=True)
        return None
    # Outside the failure handling: two parts counting one key is wiring,
    # not a read that did not answer.
    return merge_by_part(
        "count", ((name, answer) for (name, _), answer in zip(readers, answers, strict=True))
    )


@runtime_checkable
class SessionProvider(Protocol):
    """Dependency-injection boundary for session management (server, CLI, tests)."""

    async def get_or_create_session(
        self, conversation_id: str, sandbox_id: str | None = None
    ) -> Session:
        ...


async def build_ptc_graph(
    conversation_id: str,
    config: AgentConfig,
    session_provider: SessionProvider,
    sandbox_id: str | None = None,
    operation_callback: Any | None = None,
    checkpointer: Any | None = None,
    background_registry: Any | None = None,
    store: Any | None = None,
    on_signed_url: Any | None = None,
    user_id: str | None = None,
    workspace: Workspace | None = None,
) -> Any:
    """Build a BackgroundSubagentOrchestrator for ``conversation_id``, acquiring a session via ``session_provider``.

    ``workspace`` is the folder's name and computer for the `<workspace>`
    block, which the caller reads; None gives the block neither.
    """
    logger.debug(f"Building PTC graph for conversation: {conversation_id}")

    # Get session from provider
    session = await session_provider.get_or_create_session(
        conversation_id=conversation_id,
        sandbox_id=sandbox_id,
    )

    if not session.sandbox or not session.mcp_registry:
        raise RuntimeError(
            f"Failed to initialize session for conversation {conversation_id}"
        )

    ptc_agent, user_data_counts = await asyncio.gather(
        asyncio.to_thread(PTCAgent, config),
        fetch_user_data_counts(user_id),
    )

    inner_agent = ptc_agent.create_agent(
        sandbox=session.sandbox,
        mcp_registry=session.mcp_registry,
        operation_callback=operation_callback,
        checkpointer=checkpointer,
        background_registry=background_registry,
        # session gives workspace-tier memory a real namespace.
        session=session,
        workspace=workspace,
        store=store,
        on_signed_url=on_signed_url,
        # A build with one account: the sender's own workspace.
        user_id=user_id,
        owner_id=user_id,
        user_data_counts=user_data_counts,
        tool_summary=getattr(session, "mcp_tool_summary", None),
    )

    logger.debug(
        f"Created PTC agent for {conversation_id} "
        f"(checkpointer={'enabled' if checkpointer else 'disabled'})"
    )

    return inner_agent
