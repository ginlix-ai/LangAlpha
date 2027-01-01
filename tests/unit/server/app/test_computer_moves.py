"""The routes that move a whole computer: what a refusal says, and what the
move answered with lets a client ask for again."""

import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient

from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from src.server.contracts.computer_errors import ComputerBusyError
from src.server.database.workspace_move import MoveRefused
from src.server.models.computer_move import ComputerMoveConfirm
from src.server.services.computer_manager._computer_move import ComputerMoveMixin
from src.server.services.computer_move import computer_move_error, computer_move_from_row
from src.server.services.computer_move_requests import _check_across, go_on_with_move
from tests.conftest import create_test_app

HERE, THERE = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"
MOVE = "33333333-3333-4333-8333-333333333333"
ROUTES = "src.server.app.computer_moves"
ASKS = "src.server.services.computer_move_requests"
RUNS = "src.server.services.computer_manager._computer_move"
AT = datetime.datetime(2026, 12, 30, 21, 41, tzinfo=datetime.timezone.utc)


@pytest_asyncio.fixture
async def client():
    from src.server.app.computer_moves import router

    owned = AsyncMock(return_value={"computer_id": HERE, "kind": "ssh", "is_primary": False})
    with (
        patch("src.server.app.computers.owned_computer", owned),
        patch("src.server.app.computers._computer_manager", MagicMock()),
        patch(f"{ASKS}.computer_unreachable", AsyncMock(return_value=False)),
        patch(f"{ASKS}._check_across", AsyncMock()),
        patch(f"{ROUTES}.last_backup_at", AsyncMock(return_value=AT)),
        patch(f"{ASKS}._run"),
    ):
        async with AsyncClient(
            transport=ASGITransport(app=create_test_app(router)), base_url="http://test"
        ) as c:
            yield c


@pytest.mark.asyncio
async def test_a_refusal_for_running_work_names_its_chats(client):
    with (
        patch(f"{ASKS}.claim_computer_move", AsyncMock(side_effect=MoveRefused("turn_active"))),
        patch(
            f"{ROUTES}.running_threads",
            AsyncMock(return_value=[{"thread_id": "t1", "title": "Earnings"}]),
        ),
    ):
        resp = await client.post(f"/api/v1/computers/{HERE}/move", json={"computer_id": THERE})
    assert resp.status_code == 409
    assert resp.json()["detail"]["code"] == "turn_active"
    assert resp.json()["detail"]["running"] == [{"thread_id": "t1", "title": "Earnings"}]


@pytest.mark.asyncio
async def test_a_computer_out_of_reach_offers_its_last_backup(client):
    claim = AsyncMock()
    with (
        patch(f"{ASKS}.computer_unreachable", AsyncMock(return_value=True)),
        patch(f"{ASKS}.claim_computer_move", claim),
    ):
        resp = await client.post(f"/api/v1/computers/{HERE}/move", json={"computer_id": THERE})
    assert resp.status_code == 409
    assert resp.json()["detail"]["backup_at"] == AT.isoformat()
    claim.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_computer_no_credits_can_start_says_so_before_the_move(client):
    """Its backup would start it, and that refused reads as out of reach."""
    stopped = {"computer_id": HERE, "kind": "e2b", "user_id": "u", "status": "stopped", "is_primary": False}
    no_credits = HTTPException(status_code=429, detail={"message": "No credits."})
    claim = AsyncMock()
    with (
        patch("src.server.app.computers.owned_computer", AsyncMock(return_value=stopped)),
        patch(f"{ASKS}.computer_allowance.admit_start", AsyncMock(side_effect=no_credits)),
        patch(f"{ASKS}.claim_computer_move", claim),
    ):
        resp = await client.post(f"/api/v1/computers/{HERE}/move", json={"computer_id": THERE})
    assert (resp.status_code, resp.json()["detail"]["message"]) == (429, "No credits.")
    claim.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("asked", [
    {"move_id": MOVE, "without": 1},
    # Another tab's, with as many files unsaved.
    {"move_id": THERE, "without": 2},
])
async def test_a_report_that_changed_since_it_was_read_is_refused(client, asked):
    row = {"move_id": MOVE, "phase": "ready", "report": {"unsaved": [{"path": "a"}, {"path": "b"}]}}
    begin = AsyncMock()
    with (
        patch(f"{ASKS}.latest_computer_moves", AsyncMock(return_value={HERE: row})),
        patch(f"{ASKS}.begin_computer_move", begin),
    ):
        resp = await client.post(f"/api/v1/computers/{HERE}/move/go", json=asked)
    assert (resp.status_code, resp.json()["detail"]["code"]) == (409, "not_ready")
    begin.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_target_too_small_is_refused_before_anything_is_made(client):
    row = {
        "move_id": MOVE, "phase": "ready",
        "target_computer_id": None, "target": {"kind": "e2b"},
        "report": {"unsaved": [], "needs_bytes": 11, "has_bytes": 10},
    }
    create = AsyncMock()
    with (
        patch(f"{ASKS}.latest_computer_moves", AsyncMock(return_value={HERE: row})),
        patch(f"{ASKS}._create_target", create),
    ):
        resp = await client.post(f"/api/v1/computers/{HERE}/move/go", json={"move_id": MOVE, "without": 0})
    assert (resp.status_code, resp.json()["detail"]["code"]) == (409, "target_full")
    create.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("back", [False, True])
async def test_room_on_the_plan_taken_while_they_read_stops_a_move_but_not_the_way_back(client, back):
    row = {
        "move_id": MOVE, "phase": "ready", "target_computer_id": None, "report": {"unsaved": []},
        "target": {"kind": "e2b", "resource_tier": "cpu2-mem4-disk50", "back": back},
    }
    cloud = {"computer_id": HERE, "kind": "daytona_v2", "user_id": "u", "is_primary": False}
    full = AsyncMock(side_effect=HTTPException(status_code=429, detail={"message": "No disk left"}))
    begin = AsyncMock(return_value={
        **row, "source_computer_id": HERE, "phase": "moving", "created_at": AT, "runner_id": THERE,
    })
    with (
        patch("src.server.app.computers.owned_computer", AsyncMock(return_value=cloud)),
        patch(f"{ASKS}.latest_computer_moves", AsyncMock(return_value={HERE: row})),
        patch(f"{ASKS}.platform_gating_active", return_value=True),
        patch(f"{ASKS}.computer_allowance.assert_size_allowed", full),
        patch(f"{ASKS}.begin_computer_move", begin),
    ):
        resp = await client.post(f"/api/v1/computers/{HERE}/move/go", json={"move_id": MOVE, "without": 0})
    if back:
        begin.assert_awaited_once()
        assert resp.status_code == 202
    else:
        begin.assert_not_awaited()
        assert (resp.status_code, resp.json()["detail"]["message"]) == (429, "No disk left")


@pytest.mark.asyncio
@pytest.mark.parametrize("back", [False, True])
async def test_a_running_computer_is_not_stopped_for_a_start_no_credits_allow(client, back):
    row = {
        "move_id": MOVE, "phase": "ready", "target_computer_id": None, "report": {"unsaved": []},
        "target": {"kind": "e2b", "resource_tier": "standard", "back": back},
    }
    running = {"computer_id": HERE, "kind": "daytona_v2", "status": "running", "is_primary": False}
    no_credits = HTTPException(status_code=429, detail={"message": "No credits."})
    begin, stop_work = AsyncMock(), AsyncMock()
    with (
        patch("src.server.app.computers.owned_computer", AsyncMock(return_value=running)),
        patch(f"{ASKS}.latest_computer_moves", AsyncMock(return_value={HERE: row})),
        patch(f"{ASKS}.computer_allowance.admit_start", AsyncMock(side_effect=no_credits)),
        patch(f"{ASKS}.stop_work_on_computer", stop_work),
        patch(f"{ASKS}.begin_computer_move", begin),
    ):
        resp = await client.post(
            f"/api/v1/computers/{HERE}/move/go", json={"move_id": MOVE, "without": 0, "stop_running": True}
        )
    assert (resp.status_code, resp.json()["detail"]["message"]) == (429, "No credits.")
    stop_work.assert_not_awaited()
    begin.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_report_names_once_what_the_target_could_never_be_given():
    move = {
        "source_computer_id": HERE, "target_computer_id": None, "target": {"kind": "docker"},
        "skipped": [{"workspace_id": "w1", "path": "agreed.bin"}],
    }
    over = AsyncMock(return_value=[("agreed.bin", 300), ("open.db", 300), ("big.bin", 300)])
    manager = ComputerMoveMixin()
    with (
        patch(f"{RUNS}.restore_cap_bytes", lambda kind: 256 if kind == "docker" else None),
        patch(f"{RUNS}.get_live_workspace_ids_for_computer", AsyncMock(return_value=["w1"])),
        patch(f"{RUNS}.list_files_over", over),
        patch.object(manager, "_workspace_name", AsyncMock(return_value="Earnings")),
    ):
        named = await manager._too_large_there(move, [{"workspace_id": "w1", "path": "open.db"}])
        assert await manager._too_large_there({**move, "target": {"kind": "e2b"}}, []) == []
    assert named == [{
        "workspace_id": "w1", "workspace": "Earnings", "path": "big.bin",
        "reason": "too_large", "size": 300,
    }]


@pytest.mark.asyncio
async def test_a_move_back_keeps_what_its_move_left_and_stops_where_a_file_was_not_laid():
    manager = ComputerMoveMixin()
    manager._project_layout = AsyncMock()
    original = {"kind": "docker", "folders": {"w1": "a"}, "at": AT.isoformat(), "move_id": MOVE}
    left = AsyncMock(return_value=[{"workspace_id": "w1", "path": "feed.db"}])
    clear = AsyncMock()
    with (
        patch(f"{RUNS}.folders_of", AsyncMock(return_value={"w1": "a"})),
        patch(f"{RUNS}.set_kept_folders", AsyncMock()),
        patch(f"{RUNS}.files_left_by", left),
        patch(f"{RUNS}.clear_old_files", clear),
        patch(f"{RUNS}.get_live_workspace_ids_for_computer", AsyncMock(return_value=["w1"])),
        patch(f"{RUNS}.restore_to_sandbox", AsyncMock(return_value={"errors": 1})),
        pytest.raises(RuntimeError, match="were not laid"),
    ):
        await manager._lay_backup(
            {"computer_id": HERE, "provider_ref": "sb"}, original, MagicMock(), "/root"
        )
    left.assert_awaited_once_with(MOVE)
    assert clear.await_args.args[-1] == {"feed.db"}


@pytest.mark.asyncio
async def test_a_workspace_no_backup_holds_is_not_left_behind_in_silence(client):
    claim = AsyncMock()
    with (
        patch(f"{ASKS}.workspace_never_backed_up", AsyncMock(return_value="Earnings")),
        patch(f"{ASKS}.claim_computer_move", claim),
    ):
        resp = await client.post(
            f"/api/v1/computers/{HERE}/move", json={"computer_id": THERE, "from_backup": True}
        )
    assert resp.status_code == 409
    assert resp.json()["detail"]["message"] == '"Earnings" has no backup to move from.'
    claim.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "target, away, code",
    [
        ({"kind": "ssh", "provider_ref": None}, False, "target_unavailable"),
        ({"kind": "ssh", "provider_ref": "x"}, True, "target_unreachable"),
        ({"kind": "ssh", "provider_ref": "x"}, False, None),
        # Home comes along from the primary, and lives only where it is backed up.
        ({"kind": "ssh", "provider_ref": "x", "files_backup": False, "primary": True}, False, "not_backed_up"),
        ({"kind": "ssh", "provider_ref": "x", "files_backup": False}, False, None),
        # A cloud computer that has not started yet is built when it is needed.
        ({"kind": "e2b", "provider_ref": None}, False, None),
    ],
)
async def test_files_go_only_where_they_can_be_laid(target, away, code):
    """Asked before the first backup, and again once the report was read."""
    row = {
        "move_id": MOVE, "phase": "ready", "target_computer_id": THERE, "target": {},
        "report": {"unsaved": []},
    }
    begin, home = AsyncMock(return_value=row), {"computer_id": HERE, "kind": "e2b", "is_primary": target.get("primary", False)}
    with (
        patch(f"{ASKS}.get_computer", AsyncMock(return_value={"user_id": "u", "files_backup": True, **target})),
        patch(f"{ASKS}.computer_unreachable", AsyncMock(return_value=away)),
        patch(f"{ASKS}.get_live_workspace_ids_for_computer", AsyncMock(return_value=[])),
        patch(f"{ASKS}.check_moves_off", AsyncMock()),
        patch(f"{ASKS}.latest_computer_moves", AsyncMock(return_value={HERE: row})),
        patch(f"{ASKS}.stop_work_on_computer", AsyncMock()) as stop,
        patch(f"{ASKS}.begin_computer_move", begin),
        patch(f"{ASKS}._run"),
    ):
        asks = (
            lambda: _check_across(home, THERE, False, "u"),
            lambda: go_on_with_move(
                MagicMock(), home,
                ComputerMoveConfirm(move_id=MOVE, without=0, stop_running=True), "u",
            ),
        )
        for ask in asks:
            if code is None:
                await ask()
                continue
            with pytest.raises(MoveRefused) as refused:
                await ask()
            assert refused.value.code == code
    assert begin.await_count == stop.await_count == (code is None)


def test_a_machine_lost_mid_backup_reads_as_out_of_reach():
    """The save it was in the middle of calls it busy, however it was lost."""
    lost = ComputerBusyError("still being saved")
    lost.__cause__ = SSHConnectError("unreachable", "no answer")
    assert computer_move_error(lost) == {"code": "source_unavailable"}
    assert computer_move_error(ComputerBusyError("held")) == {"code": "busy"}


def test_a_move_says_the_size_it_goes_to_so_it_can_be_asked_for_again():
    out = computer_move_from_row({
        "move_id": HERE, "source_computer_id": HERE, "phase": "failed", "created_at": AT,
        "target": {"kind": "e2b", "resource_tier": "cpu2-mem4-disk20", "name": "Box"},
        "error": {"code": "start_failed"},
    })
    assert (out.target_kind, out.target_tier, out.target_name) == ("e2b", "cpu2-mem4-disk20", "Box")
