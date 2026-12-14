"""A fork's thread row names the agent as this build spells it, whatever its
source's row holds: a thread from before this release holds 'ptc', and a copy
would write it again behind the rewrite script."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.contracts.msg_types import AGENT_MSG_TYPE
from src.server.services.forks import service


@pytest.mark.asyncio
async def test_a_fork_of_an_earlier_thread_writes_the_agent():
    source = {"user_id": "u-1", "workspace_id": "ws-1", "msg_type": "ptc"}
    create = AsyncMock()
    with (
        patch.object(service, "create_thread", create),
        patch.object(service, "is_holder", return_value=False),
        patch.object(service.thread_fork, "write_tasks", AsyncMock()),
        patch.object(service.thread_fork, "finish_thread", AsyncMock()),
    ):
        await service._write_thread(
            MagicMock(), MagicMock(), MagicMock(), MagicMock(), source, None, "t-fork"
        )

    assert create.await_args.kwargs["msg_type"] == AGENT_MSG_TYPE


@pytest.mark.asyncio
async def test_a_fork_gets_a_placeholder_in_the_transaction_that_makes_it():
    """Its first message's title call replaces it; a fork renamed first, or
    never sent a message, still has a handle."""
    conn, lineage = MagicMock(), MagicMock(title="NVDA margins")
    source = {"user_id": "u-1", "workspace_id": "ws-1"}
    with (
        patch.object(service, "create_thread", AsyncMock()),
        patch.object(service, "is_holder", return_value=False),
        patch.object(service, "issue_new", AsyncMock()) as issue,
        patch.object(service.thread_fork, "write_tasks", AsyncMock()),
        patch.object(service.thread_fork, "finish_thread", AsyncMock()),
    ):
        await service._write_thread(conn, MagicMock(), lineage, MagicMock(), source, None, "t-fork")

    issue.assert_awaited_once_with("t-fork", "NVDA margins", fork_title="NVDA margins", conn=conn)
