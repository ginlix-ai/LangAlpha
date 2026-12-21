"""A workspace delete drops the photos of the bots it retired last: after its
wakeups are cancelled, its existence cache is cleared and its previews are
revoked, and outside the computer's lock, so a slow or failed storage call
holds up and skips none of them."""

from __future__ import annotations

import uuid
from unittest.mock import AsyncMock, patch

import pytest

from src.server.services.persistence.sync_result import SyncResult
from src.server.services.workspace_manager import WorkspaceManager
from tests.computer_manager_patch import cm_patch
# The autouse fixtures that stand in for the database where the manager's
# own suite runs a delete.
from tests.unit.server.services.test_workspace_manager import (  # noqa: F401
    _no_stand_in,
    _start_claim_held,
    _stub_computer_minting,
    _stub_project_folder,
    _stub_sibling_restore_flags,
)
from tests.unit.server.services.test_workspace_manager import (
    _PROVISIONING,
    _RETIREMENT,
    _STUB_COMPUTER,
    _STUB_COMPUTER_ID,
    _decision_lock,
    _make_config,
    _make_mock_session,
    _make_workspace,
    _patch_live_ids,
)


@pytest.fixture(autouse=True)
def _retirement_marks():
    WorkspaceManager.reset_instance()
    with (
        patch(f"{_RETIREMENT}.mark_computer_retirement_pending", AsyncMock(return_value=True)),
        patch(f"{_RETIREMENT}.clear_computer_retirement_pending", AsyncMock(return_value=True)),
    ):
        yield
    WorkspaceManager.reset_instance()


@pytest.mark.asyncio
@patch("src.server.services.workspace_manager.db_delete_workspace", new_callable=AsyncMock)
@cm_patch("db_get_workspace", new_callable=AsyncMock)
@patch(f"{_PROVISIONING}.FilePersistenceService")
async def test_retired_bots_photos_go_after_the_deletes_other_effects(
    mock_file_svc, mock_db_get, mock_db_delete
):
    ws_id = str(uuid.uuid4())
    retired = [{"bot_id": "b-1", "avatar": {"kind": "photo", "url": "u"}}]
    mock_db_delete.side_effect = lambda *a, retired_bots, **k: retired_bots.extend(retired)
    mock_db_get.return_value = _make_workspace(
        workspace_id=ws_id, status="running", dir_name="test-ab12"
    )
    mock_file_svc.sync_to_db = AsyncMock(return_value=SyncResult(synced=1))

    wm = WorkspaceManager(_make_config())
    wm._machine(_STUB_COMPUTER_ID).session = _make_mock_session()
    wm._session_computer[ws_id] = _STUB_COMPUTER_ID
    wm._machine_decision_lock = _decision_lock(True)
    wm._remove_workspace_folder = AsyncMock()
    wm._teardown_machine = AsyncMock()

    order: list[str] = []

    def mark(name):
        return AsyncMock(side_effect=lambda *a, **k: order.append(name))

    async def photos(rows):
        assert not wm._machine_lock(_STUB_COMPUTER_ID).locked()
        order.append("photos")

    with (
        patch("src.server.services.workspace_manager.refuse_if_bots", AsyncMock(return_value=None)),
        patch(f"{_RETIREMENT}.get_computer", AsyncMock(return_value=_STUB_COMPUTER)),
        _patch_live_ids(),
        patch(
            "src.server.services.wakeups.cancel.cancel_on_workspace_delete",
            mark("wakeups"),
        ),
        patch("src.server.services.workspace_manager.forget_workspace_exists", mark("forget")),
        patch("src.server.services.preview_capabilities.revoke", mark("revoke")),
        patch("src.server.services.bots.avatar.drop_removed", AsyncMock(side_effect=photos)) as dropped,
    ):
        assert await wm.delete_workspace(ws_id) is True

    dropped.assert_awaited_once_with(retired)
    assert order == ["wakeups", "forget", "revoke", "photos"]
