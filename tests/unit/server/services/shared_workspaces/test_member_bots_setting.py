"""A shared workspace's managers' switch for members' bots
(``SharedRow.member_bots``, migration 179).

It is a setting like ``member_context``: a manager's own act (a computer's
token never makes it), saved with the workspace's revision, recorded in its
activity and told to its members once. While it is off no seat there counts
(``services/bots/seats.py``); its rows stay.
"""

from __future__ import annotations

from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException
from pydantic import ValidationError

from src.server.database.shared_workspaces import SharedRow
from src.server.models.shared_workspace import SharingUpdate, WorkspaceEdits
from src.server.services.shared_workspaces.access import SharedAccess

HOLDER = "shared-00000000-0000-4000-8000-0000000000ab"
ORG = "org-n"
ANA = "a0000000-0000-4000-8000-000000000001"
ROW = SharedRow("ws-1", HOLDER, ORG, everyone=False, created_by=ANA, share_out="managers")


def _shared(on: bool = True) -> SharedAccess:
    return SharedAccess(replace(ROW, member_bots=on), ANA, "manager")


def test_a_shared_row_lets_members_bots_in_by_default():
    assert ROW.member_bots is True


@pytest.mark.asyncio
async def test_turning_it_off_is_a_settings_change_recorded_and_told_once():
    from src.server.services.shared_workspaces import service

    record, told = MagicMock(), AsyncMock()
    stored = AsyncMock(return_value=False)
    with (
        patch.object(service, "_commit", stored),
        patch("src.server.services.activity.record", record),
        patch.object(service, "publish_workspace_changed", told),
        patch.object(service, "publish_members_changed", AsyncMock()) as members,
    ):
        await service.update_sharing(_shared(), SharingUpdate(member_bots=False))
    stored.assert_awaited_once()
    edits, update_audience = stored.await_args.args[1], stored.await_args.args[4]
    # Written with the audience row (``set_audience``), under its revision.
    assert edits.member_bots is False and update_audience is True
    record.assert_called_once()
    assert record.call_args.args[1] == "shared_workspace.sharing_changed"
    assert record.call_args.kwargs["detail"] == {"member_bots": False, "was_member_bots": True}
    told.assert_awaited_once_with(ORG, "ws-1", "updated")
    members.assert_not_awaited()


@pytest.mark.asyncio
async def test_saving_it_as_it_is_writes_and_records_nothing():
    from src.server.services.shared_workspaces import service

    record, told = MagicMock(), AsyncMock()
    stored = AsyncMock()
    with (
        patch.object(service.db, "get_shared_workspace", AsyncMock(return_value=_shared(False).row)),
        patch.object(service, "_commit", stored),
        patch("src.server.services.activity.record", record),
        patch.object(service, "publish_workspace_changed", told),
    ):
        await service.update_sharing(_shared(False), SharingUpdate(member_bots=False))
    stored.assert_not_awaited()
    record.assert_not_called()
    told.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_computer_token_cannot_change_it():
    from src.server.app import shared_workspaces as routes

    with (
        patch.object(routes, "_shared", AsyncMock(return_value=_shared())),
        patch.object(routes.service, "update_sharing", AsyncMock()) as changed,
        pytest.raises(HTTPException) as refused,
    ):
        await routes.update_sharing(
            "ws-1",
            SharingUpdate(member_bots=False),
            SimpleNamespace(user_id=ANA, computer_id="computer-1"),
        )
    assert refused.value.status_code == 403
    changed.assert_not_awaited()


def test_it_alone_is_a_change_and_only_a_boolean():
    assert SharingUpdate(member_bots=False).changes_settings
    with pytest.raises(ValidationError):
        SharingUpdate(member_bots="false")


def test_the_full_edit_carries_it_and_leaves_it_alone_by_default():
    base = {"access_revision": 3, "everyone": False, "team_ids": []}
    assert WorkspaceEdits(**base).member_bots is None
    assert WorkspaceEdits(**base, member_bots=False).member_bots is False
    with pytest.raises(ValidationError):
        WorkspaceEdits(**base, member_bots="no")
