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
