"""A shared workspace's holder reads its organization's grants through one of
the workspace's people still active there (``features.shared_org_flags``):
past any number who left, and past its rows, to whoever started its threads."""

from __future__ import annotations

import contextlib
from unittest.mock import AsyncMock, patch

import pytest

from src.server.database.shared_workspaces import SharedRow
from src.server.services import features
from src.server.services.account_contract import Account, Org

SHARED = SharedRow(
    workspace_id="w", holder_id="shared-1", org_id="o1", everyone=True, created_by="maker",
    share_out="members",
)
ACTIVE = Account(org=Org("o1", "Acme"), features={"org_library": True})
LEFT = Account(org=None)


@contextlib.contextmanager
def _people(accounts, *, listed, starters=()):
    with (
        patch("src.server.services.membership.teams_door_open", lambda: True),
        patch.object(features, "org_flags", lambda a: dict(a.features)),
        patch(
            "src.server.database.shared_workspaces.list_members",
            AsyncMock(return_value=[{"user_id": u} for u in listed]),
        ),
        patch(
            "src.server.database.shared_workspaces.thread_starters",
            AsyncMock(return_value=list(starters)),
        ) as started,
        patch(
            "src.server.services.account.account_for",
            AsyncMock(side_effect=lambda user_id: accounts.get(user_id)),
        ) as read,
    ):
        yield read, started


@pytest.mark.asyncio
async def test_an_active_member_listed_past_those_who_left_speaks_for_it():
    listed = [f"gone-{i}" for i in range(7)] + ["here"]
    accounts = {"maker": LEFT, **{u: LEFT for u in listed[:-1]}, "here": ACTIVE}
    with _people(accounts, listed=listed) as (read, started):
        assert await features.shared_org_flags(SHARED) == {"org_library": True}
    # A few at a time, and no thread is read while a listed person speaks.
    assert read.await_count == 9
    started.assert_not_awaited()


@pytest.mark.asyncio
async def test_with_no_one_listed_active_whoever_started_its_threads_speaks_for_it():
    """Open to everyone, it reaches people no row lists."""
    accounts = {"maker": LEFT, "reader": ACTIVE}
    with _people(accounts, listed=["maker"], starters=["maker", "reader"]) as (read, _):
        assert await features.shared_org_flags(SHARED) == {"org_library": True}
    # Its maker is read once.
    assert [c.args for c in read.await_args_list] == [("maker",), ("reader",)]


@pytest.mark.asyncio
async def test_with_no_one_active_every_feature_is_off_and_unknown_is_none():
    with _people({"maker": LEFT, "x": LEFT}, listed=["maker"], starters=["x"]):
        assert await features.shared_org_flags(SHARED) == {}
    with _people({"maker": LEFT}, listed=["maker"], starters=["x"]):
        assert await features.shared_org_flags(SHARED) is None
