"""A fork reads the access it was granted as the frozen ``Access`` it is: an
ordinary thread forks, a workspace bot's conversation is refused."""

from unittest.mock import AsyncMock, patch

import pytest

from src.server.services.forks import service
from src.server.services.forks.model import ForkRefused, ForkRequest, LatestStep
from src.server.services.shared_workspaces.access import Access

HOLDER = "shared-ws-1"


class _Reached(Exception):
    """Raised by the snapshot stub: the fork got past its access checks."""


def _request() -> ForkRequest:
    return ForkRequest(
        source_thread_id="11111111-1111-1111-1111-111111111111",
        cut=LatestStep(),
        user_id="member-1",
    )


async def _fork(meta: dict, access: Access):
    with (
        patch.object(service.threads_read, "get_thread_auth_meta", AsyncMock(return_value=meta)),
        patch.object(service, "thread_access", AsyncMock(return_value=access)),
        patch.object(service, "take_snapshot", AsyncMock(side_effect=_Reached)),
    ):
        await service.fork_thread(_request())


@pytest.mark.asyncio
async def test_an_ordinary_shared_thread_passes_the_check():
    meta = {"user_id": HOLDER, "workspace_id": "ws-1", "bot_id": None, "bot_role": None}
    with pytest.raises(_Reached):
        await _fork(meta, Access(HOLDER))


@pytest.mark.asyncio
async def test_a_persons_own_bot_conversation_passes_the_check():
    meta = {"user_id": "member-1", "workspace_id": "ws-1", "bot_id": "b-1", "bot_role": "conversation"}
    with pytest.raises(_Reached):
        await _fork(meta, Access("member-1"))


@pytest.mark.asyncio
@pytest.mark.parametrize("bot_member_id", [None, "member-1"], ids=["group_chat", "private_chat"])
async def test_a_workspace_bots_conversation_is_refused(bot_member_id):
    meta = {
        "user_id": HOLDER,
        "workspace_id": "ws-1",
        "bot_id": "b-1",
        "bot_role": "conversation",
        "bot_member_id": bot_member_id,
    }
    with pytest.raises(ForkRefused) as refused:
        await _fork(meta, Access(HOLDER))
    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == "bot_conversation"
