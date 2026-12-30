"""A member's post calling another workspace's bot whose workspace's access
changed between the verdicts and the commit (``service._written``): judged
again once, outside the transaction, and refused on a second change, the
files the server stored for it discarded whenever no post takes them."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from src.server.database import thread_posts as posts_db
from src.server.services.thread_posts import service

POST = posts_db.NewPost(
    thread_id="t-1", workspace_id="w-chat", author=posts_db.Member("u-cy", revisions={"w-bot": 1}),
    reach=posts_db.Reach("shared-chat", "org-1"), text="hi",
    new_files=(posts_db.NewFile(file_id="f-1", name="a.txt", mime_type="text/plain", size=1),),
)
WRITTEN = posts_db.Written({"post_id": "p-1"}, created=True)
AGAIN = posts_db.NewPost(**{**POST.__dict__, "author": posts_db.Member("u-cy", revisions={"w-bot": 2})})


def _changed():
    return posts_db.PostRefused("access_changed")


@pytest.fixture
def discard():
    with patch.object(service.stored_files, "discard", AsyncMock()) as discarded:
        yield discarded


@pytest.mark.asyncio
async def test_a_change_is_judged_again_and_written_at_the_new_revisions(discard):
    write = AsyncMock(side_effect=[_changed(), WRITTEN])
    again = AsyncMock(return_value=AGAIN)
    with patch.object(posts_db, "write_post", write):
        assert await service._written(POST, again=again) == WRITTEN
    again.assert_awaited_once()
    assert write.await_args_list[1].args[0] is AGAIN
    discard.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_second_change_refuses_and_discards(discard):
    with patch.object(posts_db, "write_post", AsyncMock(side_effect=[_changed(), _changed()])):
        with pytest.raises(posts_db.PostRefused) as refused:
            await service._written(POST, again=AsyncMock(return_value=AGAIN))
    assert refused.value.reason == "access_changed"
    discard.assert_awaited_once_with(AGAIN.new_files)


@pytest.mark.asyncio
async def test_a_call_no_longer_allowed_when_judged_again_refuses_and_discards(discard):
    gone = HTTPException(status_code=403, detail={"type": "bot_unavailable"})
    with patch.object(posts_db, "write_post", AsyncMock(side_effect=[_changed()])):
        with pytest.raises(HTTPException):
            await service._written(POST, again=AsyncMock(side_effect=gone))
    discard.assert_awaited_once_with(POST.new_files)


@pytest.mark.asyncio
async def test_with_no_verdict_to_judge_again_a_change_refuses(discard):
    with patch.object(posts_db, "write_post", AsyncMock(side_effect=[_changed()])):
        with pytest.raises(posts_db.PostRefused):
            await service._written(POST)


def test_the_refusal_reads_as_a_changed_workspace():
    with pytest.raises(HTTPException) as refused:
        service._refuse_member("access_changed", None)
    assert (refused.value.status_code, refused.value.detail["type"]) == (409, "workspace_access_changed")
