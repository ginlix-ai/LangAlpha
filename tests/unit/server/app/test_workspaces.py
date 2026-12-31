"""
Tests for the Workspaces API router (src/server/app/workspaces.py).

Covers CRUD operations, start/stop/archive/delete lifecycle actions,
Home, reorder, and ownership guards.

The lifecycle routes are aliases over the project-addressed manager: each
resolves the workspace to its machine inside ``WorkspaceManager`` and runs one
transition there, so these tests lock that the route hands the manager the
workspace id, never the computer id, and answers from what it returns.
"""

import asyncio
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from tests.conftest import create_test_app

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

NOW = datetime.now(timezone.utc)
COMPUTER_ID = "11111111-1111-4111-8111-111111111111"


@pytest.fixture(autouse=True)
def workspace_quota_gate_off():
    with patch(
        "src.server.services.platform_client.platform_gating_active",
        return_value=False,
    ):
        yield


def _ws(
    workspace_id=None,
    user_id="test-user-123",
    name="Test Workspace",
    status="running",
    **overrides,
):
    """Build a workspace dict matching DB row shape."""
    data = {
        "workspace_id": workspace_id or str(uuid.uuid4()),
        "user_id": user_id,
        "name": name,
        "description": None,
        "sandbox_id": "sandbox-abc",
        # A project always runs on a machine; a route that addressed the
        # machine instead of the project would reach for this.
        "computer_id": COMPUTER_ID,
        "status": status,
        "mode": "ptc",
        "sort_order": 0,
        "is_pinned": False,
        "created_at": NOW,
        "updated_at": NOW,
        "last_activity_at": None,
        "stopped_at": None,
        "config": None,
    }
    data.update(overrides)
    return data


@pytest_asyncio.fixture
async def client():
    from src.server.app.workspaces import router

    app = create_test_app(router)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c


def test_home_is_told_by_is_home_and_reads_its_real_status():
    """Bound to a computer, Home's row carries the computer's status like any
    workspace on it, so clients tell Home by ``is_home``, never by status."""
    from src.server.app.workspaces import workspace_response
    from src.server.database.home_workspace import get_home_workspace_id

    home_id = get_home_workspace_id("test-user-123")
    bound = workspace_response(_ws(workspace_id=home_id, name="Home"))
    assert (bound.status, bound.is_home) == ("running", True)
    unbound = workspace_response(
        _ws(workspace_id=home_id, name="Home", status="unbound", computer_id=None)
    )
    assert (unbound.status, unbound.is_home) == ("unbound", True)
    assert workspace_response(_ws()).is_home is False


# ---------------------------------------------------------------------------
# POST /api/v1/workspaces — create workspace
# ---------------------------------------------------------------------------


def _route_dependency_names(app, path, method):
    for route in app.routes:
        if getattr(route, "path", None) == path and method in getattr(
            route, "methods", ()
        ):
            return {d.call.__name__ for d in route.dependant.dependencies}
    raise AssertionError(f"no {method} {path} route")


@pytest.mark.asyncio
async def test_create_workspace_success(client):
    ws = _ws()
    with patch(
        "src.server.app.workspaces.WorkspaceManager"
    ) as MockWM:
        mock_manager = AsyncMock()
        mock_manager.create_workspace = AsyncMock(return_value=ws)
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(
            "/api/v1/workspaces",
            json={"name": "Test Workspace"},
        )

    assert resp.status_code == 201
    body = resp.json()
    assert body["name"] == "Test Workspace"
    assert body["workspace_id"] == ws["workspace_id"]


@pytest.mark.asyncio
async def test_create_answers_with_the_machine_and_the_folder(client):
    """Both are what the caller needs next: the machine to watch for readiness,
    the folder to address files on it. Re-reading the row to learn them is the
    round trip this route exists to avoid."""
    computer_id = str(uuid.uuid4())
    ws = _ws(
        status="stopped",
        sandbox_id=None,
        computer_id=computer_id,
        dir_name="test-workspace-ab12",
    )
    with patch("src.server.app.workspaces.WorkspaceManager") as MockWM:
        mock_manager = AsyncMock()
        mock_manager.create_workspace = AsyncMock(return_value=ws)
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(
            "/api/v1/workspaces", json={"name": "Test Workspace"}
        )

    assert resp.status_code == 201
    body = resp.json()
    assert body["computer_id"] == computer_id
    assert body["dir_name"] == "test-workspace-ab12"
    # Nothing was provisioned, so the row is still the machine's stopped shadow.
    assert body["status"] == "stopped"
    assert body["sandbox_id"] is None


@pytest.mark.asyncio
async def test_create_waits_on_no_sandbox(client):
    """The one property that makes creation instant: the route returns on the
    insert, and every sandbox call sits behind the first turn instead."""
    with patch("src.server.app.workspaces.WorkspaceManager") as MockWM:
        mock_manager = AsyncMock()
        mock_manager.create_workspace = AsyncMock(
            return_value=_ws(status="stopped", sandbox_id=None)
        )
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post("/api/v1/workspaces", json={"name": "W"})

    assert resp.status_code == 201
    mock_manager.create_workspace.assert_awaited_once()
    for blocked in (
        "get_session_for_workspace",
        "start_workspace",
        "_recover_sandbox",
    ):
        assert not getattr(mock_manager, blocked).await_count


@pytest.mark.asyncio
async def test_creating_a_project_is_not_capacity_checked():
    """The plan meters computers; this route allocates none, so gating it here
    would cap projects on a machine the user has already paid for."""
    from src.server.app.workspaces import router

    app = create_test_app(router)
    for path in ("/api/v1/workspaces", "/api/v1/workspaces/{workspace_id}/duplicate"):
        names = _route_dependency_names(app, path, "POST")
        assert not {n for n in names if n.startswith("enforce_")} & {
            "enforce_computer_limit",
            "enforce_workspace_limit",
        }


@pytest.mark.asyncio
async def test_create_without_a_computer_asks_for_none(client):
    with patch("src.server.app.workspaces.WorkspaceManager") as MockWM:
        mock_manager = AsyncMock()
        mock_manager.create_workspace = AsyncMock(return_value=_ws())
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post("/api/v1/workspaces", json={"name": "W"})

    assert resp.status_code == 201
    assert mock_manager.create_workspace.call_args.kwargs["computer_id"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "refusal",
    ["no_computer", "backup_off"],
)
async def test_a_user_with_no_computer_for_home_is_answered_once_by_the_app(refusal):
    """The route lets the refusal through its catch-all, and the app's one
    handler answers 409 with the body the client reads."""
    from src.server.app.errors import _needs_computer_handler
    from src.server.app.workspaces import router
    from src.server.contracts.computer_errors import NeedsComputer

    mac = {"computer_id": COMPUTER_ID, "name": "MacBook Pro"}
    exc = (
        NeedsComputer.no_computer()
        if refusal == "no_computer"
        else NeedsComputer.backup_off(mac)
    )
    app = create_test_app(router)
    app.add_exception_handler(NeedsComputer, _needs_computer_handler)
    with patch("src.server.app.workspaces.WorkspaceManager") as MockWM:
        mock_manager = AsyncMock()
        mock_manager.create_workspace = AsyncMock(side_effect=exc)
        MockWM.get_instance.return_value = mock_manager
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.post("/api/v1/workspaces", json={"name": "W"})

    assert resp.status_code == 409
    detail = resp.json()["detail"]
    if refusal == "no_computer":
        assert detail == {"code": "needs_computer", "message": str(exc)}
    else:
        assert detail == {
            "code": "needs_backup",
            "message": str(exc),
            "computer_id": COMPUTER_ID,
            "computer_name": "MacBook Pro",
        }
        assert "MacBook Pro" in detail["message"]


@pytest.mark.asyncio
async def test_create_on_a_chosen_computer_passes_it_to_the_manager(client):
    computer_id = str(uuid.uuid4())
    with patch("src.server.app.workspaces.WorkspaceManager") as MockWM:
        mock_manager = AsyncMock()
        mock_manager.create_workspace = AsyncMock(
            return_value=_ws(computer_id=computer_id)
        )
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(
            "/api/v1/workspaces", json={"name": "W", "computer_id": computer_id}
        )

    assert resp.status_code == 201
    assert resp.json()["computer_id"] == computer_id
    assert mock_manager.create_workspace.call_args.kwargs["computer_id"] == computer_id


@pytest.mark.asyncio
async def test_create_on_a_computer_the_caller_cannot_use_is_404(client):
    """Another user's computer answers like a missing one, so an id probe
    learns nothing."""
    from src.server.contracts.computer_errors import ComputerNotFoundError

    with patch("src.server.app.workspaces.WorkspaceManager") as MockWM:
        mock_manager = AsyncMock()
        mock_manager.create_workspace = AsyncMock(
            side_effect=ComputerNotFoundError("Computer not found")
        )
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(
            "/api/v1/workspaces",
            json={"name": "W", "computer_id": str(uuid.uuid4())},
        )

    assert resp.status_code == 404
    assert resp.json()["detail"] == "Computer not found"


@pytest.mark.asyncio
async def test_create_on_a_computer_still_being_prepared_is_a_coded_409(client):
    """Coded like the other 409s, so a client tells it apart without reading
    the English sentence."""
    from src.server.contracts.computer_errors import ComputerPreparingError

    with patch("src.server.app.workspaces.WorkspaceManager") as MockWM:
        mock_manager = AsyncMock()
        mock_manager.create_workspace = AsyncMock(
            side_effect=ComputerPreparingError("This computer is still being prepared.")
        )
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(
            "/api/v1/workspaces",
            json={"name": "W", "computer_id": str(uuid.uuid4())},
        )

    assert resp.status_code == 409
    assert resp.json()["detail"] == {
        "code": "computer_preparing",
        "message": "This computer is still being prepared.",
    }


@pytest.mark.asyncio
async def test_create_on_a_malformed_computer_id_is_rejected_by_the_model(client):
    resp = await client.post(
        "/api/v1/workspaces", json={"name": "W", "computer_id": "not-a-uuid"}
    )
    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_create_workspace_value_error_returns_400(client):
    with patch(
        "src.server.app.workspaces.WorkspaceManager"
    ) as MockWM:
        mock_manager = AsyncMock()
        mock_manager.create_workspace = AsyncMock(
            side_effect=ValueError("bad config")
        )
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(
            "/api/v1/workspaces",
            json={"name": "Bad"},
        )

    assert resp.status_code == 400


@pytest.mark.asyncio
async def test_create_workspace_internal_error(client):
    with patch(
        "src.server.app.workspaces.WorkspaceManager"
    ) as MockWM:
        mock_manager = AsyncMock()
        mock_manager.create_workspace = AsyncMock(
            side_effect=RuntimeError("boom")
        )
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(
            "/api/v1/workspaces",
            json={"name": "Fail"},
        )

    assert resp.status_code == 500


@pytest.mark.asyncio
async def test_create_workspace_validation_empty_name(client):
    resp = await client.post(
        "/api/v1/workspaces",
        json={"name": ""},
    )
    assert resp.status_code == 422


# ---------------------------------------------------------------------------
# POST /api/v1/workspaces/reorder
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_reorder_workspaces(client):
    ws_id = str(uuid.uuid4())
    with patch(
        "src.server.app.workspaces.batch_update_sort_order",
        new_callable=AsyncMock,
    ) as mock_reorder:
        resp = await client.post(
            "/api/v1/workspaces/reorder",
            json={"items": [{"workspace_id": ws_id, "sort_order": 1}]},
        )

    assert resp.status_code == 204
    mock_reorder.assert_awaited_once()


@pytest.mark.asyncio
async def test_reorder_workspaces_empty_items(client):
    resp = await client.post(
        "/api/v1/workspaces/reorder",
        json={"items": []},
    )
    assert resp.status_code == 422


# ---------------------------------------------------------------------------
# GET /api/v1/workspaces — list
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_list_workspaces(client):
    ws1 = _ws(name="WS1")
    ws2 = _ws(name="WS2")
    with patch(
        "src.server.app.workspaces.get_workspaces_for_user",
        new_callable=AsyncMock,
        return_value=([ws1, ws2], 2),
    ):
        resp = await client.get("/api/v1/workspaces")

    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 2
    assert len(body["workspaces"]) == 2


@pytest.mark.asyncio
async def test_list_workspaces_with_params(client):
    with patch(
        "src.server.app.workspaces.get_workspaces_for_user",
        new_callable=AsyncMock,
        return_value=([], 0),
    ) as mock_list:
        resp = await client.get(
            "/api/v1/workspaces?limit=5&offset=10&sort_by=activity"
        )

    assert resp.status_code == 200
    mock_list.assert_awaited_once_with(
        user_id="test-user-123", limit=5, offset=10, sort_by="activity",
        include_home=False,
    )


@pytest.mark.asyncio
async def test_list_workspaces_invalid_sort_by(client):
    resp = await client.get("/api/v1/workspaces?sort_by=invalid")
    assert resp.status_code == 422


# ---------------------------------------------------------------------------
# GET /api/v1/workspaces/quota
# ---------------------------------------------------------------------------


_ALL_SCOPES = [
    "workspace:spec:performance",
    "workspace:spec:max",
    "workspace:spec:xlarge",
    "workspace:always_on",
]


def _quota_platform(scopes, capacity):
    """Patch the platform reads behind /quota: the scope list and the count quotas."""
    counts = AsyncMock(side_effect=lambda _uid, quota: capacity[quota])
    return (
        patch(
            "src.server.services.platform_client.platform_gating_active",
            return_value=True,
        ),
        patch(
            "src.server.dependencies.usage_limits._get_user_scopes",
            new=AsyncMock(return_value=scopes),
        ),
        patch("src.server.dependencies.usage_limits.get_capacity_status", new=counts),
        patch(
            "src.server.app.workspaces.get_computers_status",
            new=AsyncMock(return_value=(capacity["computer_count"], _RUNNING_COST)),
        ),
    )


_BY_SIZE = {"idle_per_hour": None, "usual_per_hour": None}
_CREDIT_RATES = {
    "e2b": {"per_vcpu": 50.4, "per_memory_gib": 16.2, "per_disk_gib": 0.0, "free_disk_gib": 0.0, **_BY_SIZE},
    "daytona": {"per_vcpu": 50.4, "per_memory_gib": 16.2, "per_disk_gib": 0.108, "free_disk_gib": 5.0, **_BY_SIZE},
    "daytona_v2": {
        "per_vcpu": 57.96, "per_memory_gib": 18.63, "per_disk_gib": 0.124, "free_disk_gib": 0.0,
        "idle_per_hour": 24.0, "usual_per_hour": 31.0,
    },
}
_RUNNING_COST = {
    "rates": _CREDIT_RATES, "charged": True, "monthly_hours": 24.2, "hours_basis": "own",
}

_CAPACITY = {
    "spec_performance": {"used": 1, "limit": 3},
    "spec_max": {"used": 0, "limit": 2},
    "spec_xlarge": {"used": 1, "limit": 1},
    "always_on": {"used": 2, "limit": -1},
    "computer_count": {"used": 2, "limit": 2},
}


@pytest.mark.asyncio
async def test_get_workspace_quota_platform(client):
    """Platform mode surfaces per-tier {used, limit}; /quota is not shadowed by /{id}."""
    gating, scopes, capacity, counts = _quota_platform(_ALL_SCOPES, _CAPACITY)
    with gating, scopes, capacity, counts:
        resp = await client.get("/api/v1/workspaces/quota")

    assert resp.status_code == 200
    assert resp.json() == {
        "performance": {"used": 1, "limit": 3},
        "max": {"used": 0, "limit": 2},
        "xlarge": {"used": 1, "limit": 1},
        "always_on": {"used": 2, "limit": -1},
        "computers": {"used": 2, "limit": 2},
        "running_cost": _RUNNING_COST,
        "allowance": None,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("own_sizes", [True, False])
async def test_a_cost_not_charged_yet_shows_only_to_those_trying_their_own_sizes(client, own_sizes):
    gating, scopes, capacity, _ = _quota_platform(_ALL_SCOPES, _CAPACITY)
    cost = {**_RUNNING_COST, "charged": False}
    module = "src.server.app.workspaces"
    with (
        gating, scopes, capacity,
        patch(f"{module}.get_computers_status", AsyncMock(return_value=(None, cost))),
        patch(f"{module}.user_feature_enabled_or", AsyncMock(return_value=own_sizes)),
    ):
        resp = await client.get("/api/v1/workspaces/quota")
    assert resp.json()["running_cost"] == (cost if own_sizes else None)


@pytest.mark.asyncio
async def test_a_user_held_to_totals_gets_those_and_none_of_the_older_limits(client):
    """The size a Home left to the plan takes still goes by the named sizes."""
    gating, scopes, capacity, computers = _quota_platform(_ALL_SCOPES, _CAPACITY)
    limits = {"vcpu": 4, "memory_gib": 8, "disk_gib": 50, "can_grow": True}
    with (
        gating, scopes, capacity, computers,
        patch("src.server.app.workspaces.computer_allowance.limits", AsyncMock(return_value=limits)),
    ):
        resp = await client.get("/api/v1/workspaces/quota")
    quota = resp.json()
    # Extra Large's one slot is taken; Large has one free.
    assert quota["allowance"] == {**limits, "automatic_tier": "max"}
    assert [quota[k] for k in ("performance", "max", "xlarge", "computers")] == [None] * 4
    assert quota["always_on"] == {"used": 2, "limit": -1}


@pytest.mark.asyncio
async def test_get_workspace_quota_missing_scope_reads_not_on_plan(client):
    """A count limit the plan's scopes do not grant must not advertise an upgrade the gate refuses."""
    gating, scopes, capacity, counts = _quota_platform(
        ["workspace:spec:performance"], _CAPACITY
    )
    with gating, scopes, capacity, counts:
        resp = await client.get("/api/v1/workspaces/quota")

    assert resp.json() == {
        "performance": {"used": 1, "limit": 3},
        "max": {"used": 0, "limit": 0},
        "xlarge": {"used": 0, "limit": 0},
        "always_on": {"used": 0, "limit": 0},
        # Held computers need no scope, so a plan's scopes never zero them.
        "computers": {"used": 2, "limit": 2},
        "running_cost": _RUNNING_COST,
        "allowance": None,
    }


@pytest.mark.asyncio
async def test_get_workspace_quota_unknown_scopes_fail_open(client):
    """No scope list from the platform is unknown, not denial: the counts pass through."""
    gating, scopes, capacity, counts = _quota_platform(None, _CAPACITY)
    with gating, scopes, capacity, counts:
        resp = await client.get("/api/v1/workspaces/quota")

    assert resp.json()["max"] == {"used": 0, "limit": 2}


@pytest.mark.asyncio
async def test_get_workspace_quota_back_from_the_plan_page_reads_the_plan_again(client):
    """A plan changed seconds after the last read shows what it opens on the read that says so,
    where any other read answers from the list cached just before it."""
    import time

    from src.server.dependencies.usage_limits import _scope_cache

    counts = AsyncMock(side_effect=lambda _uid, quota: _CAPACITY[quota])
    for query, limit in (("", 0), ("?plan_changed=true", 3)):
        _scope_cache["test-user-123"] = ([], time.time() + 300 - 5)
        with (
            patch("src.server.services.platform_client.platform_gating_active", return_value=True),
            patch(
                "src.server.services.platform_client.call_validate",
                new=AsyncMock(return_value={"scopes": ["workspace:spec:performance"]}),
            ),
            patch("src.server.dependencies.usage_limits.get_capacity_status", new=counts),
        ):
            resp = await client.get(f"/api/v1/workspaces/quota{query}")
        assert resp.json()["performance"]["limit"] == limit
    _scope_cache.pop("test-user-123", None)


@pytest.mark.asyncio
async def test_get_workspace_quota_oss_all_null(client):
    """OSS mode: every capability is None, so the response fields are null."""
    with patch(
        "src.server.services.platform_client.platform_gating_active",
        return_value=False,
    ):
        resp = await client.get("/api/v1/workspaces/quota")

    assert resp.status_code == 200
    assert resp.json() == {
        "performance": None,
        "max": None,
        "xlarge": None,
        "always_on": None,
        "computers": None,
        "running_cost": None,
        "allowance": None,
    }


# ---------------------------------------------------------------------------
# GET /api/v1/workspaces/{workspace_id}
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_get_workspace_success(client):
    ws = _ws()
    with patch(
        "src.server.app.workspaces.db_get_workspace",
        new_callable=AsyncMock,
        return_value=ws,
    ):
        resp = await client.get(
            f"/api/v1/workspaces/{ws['workspace_id']}"
        )

    assert resp.status_code == 200
    assert resp.json()["workspace_id"] == ws["workspace_id"]


@pytest.mark.asyncio
async def test_an_incomplete_restore_is_reported_on_the_detail_and_the_list(client):
    """The reader has to be able to tell a file the restore never recovered
    from a file that was never there. The web seeds the detail query from the
    cached list, so both answers carry it or the notice flickers."""
    incomplete = _ws(name="Missing files", files_restore_incomplete=True)
    intact = _ws(name="Whole")

    with patch(
        "src.server.app.workspaces.db_get_workspace",
        new_callable=AsyncMock,
        return_value=incomplete,
    ):
        detail = await client.get(f"/api/v1/workspaces/{incomplete['workspace_id']}")

    assert detail.status_code == 200
    assert detail.json()["files_restore_incomplete"] is True

    with patch(
        "src.server.app.workspaces.get_workspaces_for_user",
        new_callable=AsyncMock,
        return_value=([incomplete, intact], 2),
    ):
        listed = await client.get("/api/v1/workspaces")

    assert listed.status_code == 200
    assert [w["files_restore_incomplete"] for w in listed.json()["workspaces"]] == [
        True,
        False,
    ]


@pytest.mark.asyncio
async def test_the_roots_its_paths_start_under_ride_on_the_detail_and_the_list(client):
    """The agent spells a file under its computer's root, and a turn from before
    a move under the root of the computer it left. The web reads a workspace's
    links from its row, seeded from the cached list, so both carry them."""
    moved = _ws(
        computer_root_dir="/home/someone/langalpha",
        previous_root_dirs=["/srv/old", "/home/other/langalpha"],
    )
    never = _ws(name="Never moved", computer_root_dir="/home/workspace")

    with patch(
        "src.server.app.workspaces.db_get_workspace",
        new_callable=AsyncMock,
        return_value=moved,
    ):
        detail = (await client.get(f"/api/v1/workspaces/{moved['workspace_id']}")).json()

    assert detail["root_dir"] == "/home/someone/langalpha"
    assert detail["previous_root_dirs"] == ["/srv/old", "/home/other/langalpha"]

    with patch(
        "src.server.app.workspaces.get_workspaces_for_user",
        new_callable=AsyncMock,
        return_value=([moved, never], 2),
    ):
        listed = (await client.get("/api/v1/workspaces")).json()["workspaces"]

    assert [(w["root_dir"], w["previous_root_dirs"]) for w in listed] == [
        ("/home/someone/langalpha", ["/srv/old", "/home/other/langalpha"]),
        ("/home/workspace", []),
    ]


@pytest.mark.asyncio
async def test_get_workspace_not_found(client):
    with patch(
        "src.server.app.workspaces.db_get_workspace",
        new_callable=AsyncMock,
        return_value=None,
    ):
        resp = await client.get(f"/api/v1/workspaces/{uuid.uuid4()}")

    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_get_workspace_forbidden(client):
    ws = _ws(user_id="other-user")
    with patch(
        "src.server.app.workspaces.db_get_workspace",
        new_callable=AsyncMock,
        return_value=ws,
    ):
        resp = await client.get(
            f"/api/v1/workspaces/{ws['workspace_id']}"
        )

    assert resp.status_code == 403


@pytest.mark.asyncio
async def test_get_workspace_malformed_id_returns_404(client):
    """A non-UUID id is a clean 404, not a 500.

    Regression: a memory-file key reaching the uuid column raised psycopg
    InvalidTextRepresentation (22P02) in prod, surfaced as a 500. The guard in
    db_get_workspace must short-circuit to None (→ 404) before any DB access.
    """
    resp = await client.get("/api/v1/workspaces/my_notes.md")
    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_workspace_events_malformed_id_returns_404(client):
    """The /events endpoint has no try/except, so a malformed id used to be a
    raw 500. The db_get_workspace guard makes it a clean 404."""
    resp = await client.get(
        "/api/v1/workspaces/my_notes.md/events"
    )
    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# PUT /api/v1/workspaces/{workspace_id}
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_update_workspace_success(client):
    ws = _ws()
    updated = {**ws, "name": "Updated Name"}
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch(
            "src.server.app.workspaces.db_update_workspace",
            new_callable=AsyncMock,
            return_value=updated,
        ),
    ):
        resp = await client.put(
            f"/api/v1/workspaces/{ws['workspace_id']}",
            json={"name": "Updated Name"},
        )

    assert resp.status_code == 200
    assert resp.json()["name"] == "Updated Name"


@pytest.mark.asyncio
async def test_update_workspace_not_found(client):
    with patch(
        "src.server.app.workspaces.db_get_workspace",
        new_callable=AsyncMock,
        return_value=None,
    ):
        resp = await client.put(
            f"/api/v1/workspaces/{uuid.uuid4()}",
            json={"name": "X"},
        )

    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_update_workspace_forbidden(client):
    ws = _ws(user_id="other-user")
    with patch(
        "src.server.app.workspaces.db_get_workspace",
        new_callable=AsyncMock,
        return_value=ws,
    ):
        resp = await client.put(
            f"/api/v1/workspaces/{ws['workspace_id']}",
            json={"name": "X"},
        )

    assert resp.status_code == 403


@pytest.mark.asyncio
async def test_update_workspace_db_returns_none(client):
    ws = _ws()
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch(
            "src.server.app.workspaces.db_update_workspace",
            new_callable=AsyncMock,
            return_value=None,
        ),
    ):
        resp = await client.put(
            f"/api/v1/workspaces/{ws['workspace_id']}",
            json={"name": "Gone"},
        )

    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# POST /api/v1/workspaces/{workspace_id}/start
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_start_workspace_from_stopped(client):
    ws = _ws(status="stopped")
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ) as read,
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        mock_manager = AsyncMock()
        mock_manager.get_session_for_workspace = AsyncMock()
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/start"
        )

    assert resp.status_code == 200
    assert resp.json()["status"] == "running"
    # Keyed by the project, so this workspace's folder is what gets attached.
    mock_manager.get_session_for_workspace.assert_awaited_once_with(
        ws["workspace_id"], user_id="test-user-123"
    )
    assert read.await_count == 1


@pytest.mark.asyncio
async def test_start_workspace_already_running(client):
    ws = _ws(status="running")
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        MockWM.get_instance.return_value = AsyncMock()

        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/start"
        )

    assert resp.status_code == 200
    assert "already running" in resp.json()["message"]


@pytest.mark.asyncio
async def test_start_workspace_invalid_state(client):
    ws = _ws(status="stopping")
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        MockWM.get_instance.return_value = AsyncMock()

        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/start"
        )

    assert resp.status_code == 400


@pytest.mark.asyncio
async def test_start_workspace_repairs_an_abandoned_stopping_computer(client):
    stopping = _ws(status="stopping")
    stopped = {**stopping, "status": "stopped"}
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            AsyncMock(side_effect=[stopping, stopped]),
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as manager_cls,
    ):
        manager = AsyncMock()
        manager_cls.get_instance.return_value = manager
        response = await client.post(
            f"/api/v1/workspaces/{stopping['workspace_id']}/start"
        )

    assert response.status_code == 200
    manager.reconcile_stopping_computer.assert_awaited_once_with(COMPUTER_ID)
    manager.get_session_for_workspace.assert_awaited_once()


@pytest.mark.asyncio
async def test_start_workspace_not_found(client):
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=None,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        MockWM.get_instance.return_value = AsyncMock()

        resp = await client.post(
            f"/api/v1/workspaces/{uuid.uuid4()}/start"
        )

    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_starting_a_former_home_that_home_folded_in_is_not_found(client):
    """Binding Home folds the user's former Home rows into it and retires
    them, so the row this start named is gone by the time it is read again."""
    former = _ws(status="unbound", computer_id=None)
    ensure_home = AsyncMock()
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            AsyncMock(side_effect=[former, None]),
        ),
        patch("src.server.app.workspaces.ensure_home", ensure_home),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        MockWM.get_instance.return_value = AsyncMock()

        resp = await client.post(f"/api/v1/workspaces/{former['workspace_id']}/start")

    assert resp.status_code == 404
    ensure_home.assert_awaited_once_with("test-user-123", former)


@pytest.mark.asyncio
async def test_start_workspace_forbidden(client):
    ws = _ws(status="stopped", user_id="other-user")
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        MockWM.get_instance.return_value = AsyncMock()

        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/start"
        )

    assert resp.status_code == 403


@pytest.fixture(autouse=True)
def _computer_answers():
    """Every start here is on a computer that answers, unless a test says otherwise."""
    with patch(
        "src.server.app.workspaces.computer_away", AsyncMock(return_value=None)
    ) as away:
        yield away


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["stopped", "running"])
async def test_a_warm_leaves_a_computer_that_is_away_alone(
    client, _computer_answers, status
):
    """Opening a workspace on a sleeping machine starts nothing: the start
    could only fail and leave a failed start on the computer."""
    ws = _ws(status=status)
    _computer_answers.return_value = {"computer_id": COMPUTER_ID}
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
        patch("src.server.app.workspaces._schedule_warm_restart") as mock_schedule,
    ):
        MockWM.get_instance.return_value = AsyncMock()
        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/start?lazy=true"
        )

    assert resp.status_code == 200
    assert resp.json()["status"] == status
    mock_schedule.assert_not_called()


@pytest.mark.asyncio
async def test_start_workspace_lazy_returns_202_and_schedules(client):
    """lazy=true returns 202 with status='starting' and schedules a background task."""
    ws = _ws(status="stopped")

    # Use a long-running coroutine so we can verify the endpoint did NOT await it.
    started_event = asyncio.Event()
    finish_event = asyncio.Event()

    async def slow_get_session(*args, **kwargs):
        started_event.set()
        await finish_event.wait()

    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        mock_manager = AsyncMock()
        mock_manager.get_session_for_workspace = AsyncMock(side_effect=slow_get_session)
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/start?lazy=true"
        )

        assert resp.status_code == 202
        body = resp.json()
        assert body["status"] == "starting"
        assert body["workspace_id"] == ws["workspace_id"]

        # The background task should have started but not finished. Wait on the
        # event directly rather than a single scheduler tick (asyncio.sleep(0)),
        # which can flake under load if the task needs more than one tick to
        # reach started_event.set().
        await asyncio.wait_for(started_event.wait(), timeout=0.5)

        # Let the task complete so it doesn't leak into other tests.
        finish_event.set()
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_start_workspace_running_attaches_before_it_answers(client):
    """A running row is a fact about the machine, not about this project.

    A project created or duplicated while its machine was up is born running
    with no folder, no files and no tool overlay of its own, all of which the
    first attach materialises. Answering from the row alone sent the caller
    straight to paths nothing had created.
    """
    ws = _ws(status="running")
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        mock_manager = AsyncMock()
        mock_manager.get_session_for_workspace = AsyncMock()
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(f"/api/v1/workspaces/{ws['workspace_id']}/start")

    assert resp.status_code == 200
    assert resp.json()["status"] == "running"
    mock_manager.get_session_for_workspace.assert_awaited_once_with(
        ws["workspace_id"], user_id=ANY
    )


@pytest.mark.asyncio
async def test_start_workspace_lazy_running_answers_starting(client):
    """The lazy caller is told the attach is in flight rather than done."""
    ws = _ws(status="running")
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
        patch("src.server.app.workspaces._schedule_warm_restart") as mock_schedule,
    ):
        MockWM.get_instance.return_value = AsyncMock()

        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/start?lazy=true"
        )

    assert resp.status_code == 202
    assert resp.json()["status"] == "starting"
    assert mock_schedule.call_args.args[1] == ws["workspace_id"]


@pytest.mark.asyncio
async def test_start_workspace_lazy_already_starting_short_circuits(client):
    """lazy=true on a starting workspace returns 200 without scheduling."""
    ws = _ws(status="starting")
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        mock_manager = AsyncMock()
        mock_manager.get_session_for_workspace = AsyncMock()
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/start?lazy=true"
        )

    assert resp.status_code == 200
    assert resp.json()["status"] == "starting"
    mock_manager.get_session_for_workspace.assert_not_awaited()


@pytest.mark.asyncio
async def test_blocking_start_waits_for_an_already_starting_workspace(client):
    ws = _ws(status="starting")
    with (
        patch("src.server.app.workspaces.db_get_workspace", AsyncMock(return_value=ws)),
        patch("src.server.app.workspaces.WorkspaceManager") as manager_cls,
    ):
        manager = AsyncMock()
        manager_cls.get_instance.return_value = manager
        response = await client.post(f"/api/v1/workspaces/{ws['workspace_id']}/start")
    assert response.status_code == 200
    assert response.json()["status"] == "running"
    manager.get_session_for_workspace.assert_awaited_once()


@pytest.mark.asyncio
async def test_start_workspace_lazy_invalid_state_rejects(client):
    """lazy=true on a non-startable status returns 400."""
    ws = _ws(status="stopping")
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        MockWM.get_instance.return_value = AsyncMock()

        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/start?lazy=true"
        )

    assert resp.status_code == 400


@pytest.mark.asyncio
@pytest.mark.parametrize("query,expected", [("", 200), ("?lazy=true", 202)])
async def test_start_workspace_recovers_creating_computer(client, query, expected):
    ws = _ws(status="creating")
    with (
        patch("src.server.app.workspaces.db_get_workspace", AsyncMock(return_value=ws)),
        patch("src.server.app.workspaces.WorkspaceManager") as manager_cls,
        patch("src.server.app.workspaces._schedule_warm_restart") as schedule,
    ):
        manager = AsyncMock()
        manager_cls.get_instance.return_value = manager
        response = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/start{query}"
        )

    assert response.status_code == expected
    if query:
        schedule.assert_called_once()
        manager.get_session_for_workspace.assert_not_awaited()
    else:
        manager.get_session_for_workspace.assert_awaited_once()


@pytest.mark.asyncio
async def test_drain_start_tasks_cancels_in_flight_warms():
    """A warm scheduled through the workspace route is cancelled and awaited by
    the shared drain, so a task cancelled mid-Phase-2 can revert its row
    instead of being torn down with the loop."""
    from src.server.app import workspaces as ws_mod
    from src.server.services import background_starts

    started = asyncio.Event()

    async def never_finishes(*args, **kwargs):
        started.set()
        await asyncio.Event().wait()  # blocks forever until cancelled

    manager = AsyncMock()
    manager.get_session_for_workspace = AsyncMock(side_effect=never_finishes)
    ws_mod._schedule_warm_restart(manager, "ws-drain", "user-1")
    task = background_starts._start_tasks["workspace:ws-drain"]
    await started.wait()

    await background_starts.drain_start_tasks()

    assert task.cancelled()
    assert "workspace:ws-drain" not in background_starts._start_tasks


# ---------------------------------------------------------------------------
# POST /api/v1/workspaces/{workspace_id}/always-on
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("initial_status", ["stopped", "creating"])
async def test_always_on_enable_on_stopped_starts_immediately(client, initial_status):
    """Enabling always-on on a stopped workspace warms it now, returns 'starting'."""
    ws = _ws(status=initial_status)
    persisted = _ws(status=initial_status, is_always_on=True)

    started_event = asyncio.Event()
    finish_event = asyncio.Event()

    async def slow_get_session(*args, **kwargs):
        started_event.set()
        await finish_event.wait()

    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        mock_manager = AsyncMock()
        mock_manager.set_workspace_always_on = AsyncMock(return_value=persisted)
        mock_manager.get_session_for_workspace = AsyncMock(side_effect=slow_get_session)
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/always-on",
            json={"enabled": True},
        )

        assert resp.status_code == 200
        body = resp.json()
        assert body["is_always_on"] is True
        # Response optimistically reflects the start kicked off this request.
        assert body["status"] == "starting"
        mock_manager.set_workspace_always_on.assert_awaited_once_with(
            ws["workspace_id"], True, user_id="test-user-123"
        )

        # The warm start was scheduled in the background, not awaited inline.
        await asyncio.wait_for(started_event.wait(), timeout=0.5)
        finish_event.set()
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_always_on_enable_on_running_does_not_start(client):
    """Enabling always-on on a running workspace stays running, no warm start."""
    ws = _ws(status="running")
    persisted = _ws(status="running", is_always_on=True)

    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        mock_manager = AsyncMock()
        mock_manager.set_workspace_always_on = AsyncMock(return_value=persisted)
        mock_manager.get_session_for_workspace = AsyncMock()
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/always-on",
            json={"enabled": True},
        )

    assert resp.status_code == 200
    assert resp.json()["status"] == "running"
    mock_manager.get_session_for_workspace.assert_not_awaited()


@pytest.mark.asyncio
async def test_always_on_disable_does_not_start(client):
    """Disabling always-on never starts the sandbox (and is never gated)."""
    ws = _ws(status="stopped", is_always_on=True)
    persisted = _ws(status="stopped", is_always_on=False)

    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        mock_manager = AsyncMock()
        mock_manager.set_workspace_always_on = AsyncMock(return_value=persisted)
        mock_manager.get_session_for_workspace = AsyncMock()
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/always-on",
            json={"enabled": False},
        )

    assert resp.status_code == 200
    assert resp.json()["status"] == "stopped"
    mock_manager.set_workspace_always_on.assert_awaited_once_with(
        ws["workspace_id"], False, user_id="test-user-123"
    )
    mock_manager.get_session_for_workspace.assert_not_awaited()


# ---------------------------------------------------------------------------
# POST /api/v1/workspaces/{workspace_id}/duplicate
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_duplicate_workspace_forbidden_for_non_owner(client):
    """Ownership is enforced at the router (403), matching the sibling endpoints."""
    ws = _ws(user_id="other-user", status="stopped")
    with patch(
        "src.server.app.workspaces.db_get_workspace",
        new_callable=AsyncMock,
        return_value=ws,
    ):
        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/duplicate"
        )
    assert resp.status_code == 403


@pytest.mark.asyncio
async def test_duplicate_workspace_returns_created_copy(client):
    ws = _ws(status="stopped")
    copy = _ws(status="stopped")
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        mock_manager = AsyncMock()
        mock_manager.duplicate_workspace = AsyncMock(return_value=copy)
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/duplicate"
        )

    assert resp.status_code == 201
    assert resp.json()["workspace_id"] == copy["workspace_id"]
    mock_manager.duplicate_workspace.assert_awaited_once()


# ---------------------------------------------------------------------------
# Name refusals on create, rename and duplicate: the shape clients read
# ---------------------------------------------------------------------------

_NAMING_ROUTES = ("create", "rename", "duplicate")
_RESERVED = '"tools" is reserved; choose another name.'


async def _refused(client, route: str, error: Exception):
    ws = _ws(status="stopped")
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch(
            "src.server.app.workspaces.db_update_workspace",
            new_callable=AsyncMock,
            side_effect=error,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        mock_manager = AsyncMock()
        mock_manager.create_workspace = AsyncMock(side_effect=error)
        mock_manager.duplicate_workspace = AsyncMock(side_effect=error)
        MockWM.get_instance.return_value = mock_manager
        if route == "create":
            return await client.post("/api/v1/workspaces", json={"name": "Research"})
        if route == "rename":
            return await client.put(
                f"/api/v1/workspaces/{ws['workspace_id']}", json={"name": "Research"}
            )
        return await client.post(f"/api/v1/workspaces/{ws['workspace_id']}/duplicate")


@pytest.mark.asyncio
@pytest.mark.parametrize("route", _NAMING_ROUTES)
async def test_a_taken_name_answers_409_naming_the_holder(client, route):
    from src.server.database.workspace_names import WorkspaceNameTaken

    resp = await _refused(client, route, WorkspaceNameTaken("Research", "ws-holder-1"))

    assert resp.status_code == 409
    assert resp.json()["detail"] == {
        "code": "workspace_name_taken",
        "message": 'A workspace named "Research" already exists.',
        "name": "Research",
        "workspace_id": "ws-holder-1",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("route", _NAMING_ROUTES)
async def test_an_invalid_name_answers_400_before_the_value_error_arm(client, route):
    """The refusal is a ValueError, which create reads as a bare 400 and duplicate as 404."""
    from src.server.database.workspace_names import WorkspaceNameInvalid

    resp = await _refused(
        client, route, WorkspaceNameInvalid(_RESERVED, reason="reserved", name="tools")
    )

    assert resp.status_code == 400
    assert resp.json()["detail"] == {
        "code": "workspace_name_invalid",
        "reason": "reserved",
        "message": _RESERVED,
        "name": "tools",
    }


# ---------------------------------------------------------------------------
# GET /api/v1/workspaces/{workspace_id}/events — SSE status stream
# ---------------------------------------------------------------------------


def _parse_sse(buffer: str):
    """Yield (event_name, data) tuples from an SSE wire buffer."""
    for chunk in buffer.split("\n\n"):
        if not chunk.strip():
            continue
        event_name = ""
        data = ""
        for line in chunk.split("\n"):
            if line.startswith("event:"):
                event_name = line[6:].strip()
            elif line.startswith("data:"):
                data += line[5:].strip()
        yield event_name, data


async def _collect_sse_events(client, url, *, want_events: int, timeout: float = 2.0):
    """Open an SSE stream and collect up to `want_events` events, then close."""
    import json as _json

    events: list[tuple[str, dict]] = []
    async with client.stream("GET", url) as resp:
        assert resp.status_code == 200
        buffer = ""

        async def _read_loop():
            nonlocal buffer
            async for chunk in resp.aiter_text():
                buffer += chunk
                while "\n\n" in buffer:
                    raw, _, buffer = buffer.partition("\n\n")
                    for name, data in _parse_sse(raw + "\n\n"):
                        if name == "status" and data:
                            try:
                                events.append((name, _json.loads(data)))
                            except Exception as exc:
                                # Fail fast — a malformed payload is a real
                                # serialization regression, not something to mask.
                                raise AssertionError(
                                    f"Invalid SSE JSON payload for 'status': {data!r}"
                                ) from exc
                        elif name == "timeout":
                            events.append((name, {}))
                    if len(events) >= want_events:
                        return

        try:
            await asyncio.wait_for(_read_loop(), timeout=timeout)
        except asyncio.TimeoutError:
            pass
    return events


@pytest.mark.asyncio
async def test_workspace_events_emits_initial_status_then_pubsub_transition(client):
    """SSE endpoint sends current status immediately, then each pub/sub transition."""
    from contextlib import asynccontextmanager

    ws = _ws(status="starting")
    ws_running = {**ws, "status": "running"}
    # 1st DB read (initial event), 2nd DB read (post-subscribe), 3rd DB read after notify
    db_seq = iter([ws, ws, ws_running])

    async def fake_db(workspace_id, conn=None):
        try:
            return next(db_seq)
        except StopIteration:
            return ws_running

    @asynccontextmanager
    async def fake_subscribe(workspace_id, *, computer_id=None):
        sent = False

        async def wait(timeout):
            nonlocal sent
            if not sent:
                sent = True
                return ("message", {"workspace_id": workspace_id, "status": "running"})
            return ("timeout", None)

        yield wait

    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new=AsyncMock(side_effect=fake_db),
        ),
        patch(
            "src.server.app.workspaces.subscribe_to_status",
            new=fake_subscribe,
        ),
    ):
        events = await _collect_sse_events(
            client,
            f"/api/v1/workspaces/{ws['workspace_id']}/events",
            want_events=2,
            timeout=2.0,
        )

    statuses = [e[1].get("status") for e in events if e[0] == "status"]
    assert "starting" in statuses
    assert "running" in statuses
    # Running is terminal — stream closes immediately after, no further events.


@pytest.mark.asyncio
async def test_workspace_events_forwards_archived_sandbox_state(client):
    """A pub/sub hint carrying sandbox_state='archived' during the 'starting'
    phase is forwarded as a refinement event (no DB re-read, stream stays open)
    so the FE can escalate to the slow-restore spinner even when a background
    warm — not this client — owns the start."""
    from contextlib import asynccontextmanager

    ws = _ws(status="starting")
    ws_running = {**ws, "status": "running"}
    # initial read, post-subscribe read; the archived refinement does NOT
    # re-read; the running transition re-reads.
    db_seq = iter([ws, ws, ws_running])

    async def fake_db(workspace_id, conn=None):
        try:
            return next(db_seq)
        except StopIteration:
            return ws_running

    @asynccontextmanager
    async def fake_subscribe(workspace_id, *, computer_id=None):
        msgs = iter(
            [
                {"workspace_id": workspace_id, "status": "starting",
                 "sandbox_state": "archived"},
                {"workspace_id": workspace_id, "status": "running"},
            ]
        )

        async def wait(timeout):
            payload = next(msgs, None)
            return ("message", payload) if payload else ("timeout", None)

        yield wait

    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new=AsyncMock(side_effect=fake_db),
        ),
        patch(
            "src.server.app.workspaces.subscribe_to_status",
            new=fake_subscribe,
        ),
    ):
        events = await _collect_sse_events(
            client,
            f"/api/v1/workspaces/{ws['workspace_id']}/events",
            want_events=3,
            timeout=2.0,
        )

    status_events = [e[1] for e in events if e[0] == "status"]
    # The archived refinement carries status 'starting' + sandbox_state.
    assert any(
        e.get("status") == "starting" and e.get("sandbox_state") == "archived"
        for e in status_events
    )
    assert any(e.get("status") == "running" for e in status_events)


@pytest.mark.asyncio
async def test_workspace_events_terminates_on_initial_running(client):
    """If the workspace is already running, the stream emits one event then closes."""
    from contextlib import asynccontextmanager

    ws = _ws(status="running")

    @asynccontextmanager
    async def fake_subscribe(workspace_id, *, computer_id=None):
        async def wait(timeout):
            return ("timeout", None)

        yield wait

    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new=AsyncMock(return_value=ws),
        ),
        patch(
            "src.server.app.workspaces.subscribe_to_status",
            new=fake_subscribe,
        ),
    ):
        events = await _collect_sse_events(
            client,
            f"/api/v1/workspaces/{ws['workspace_id']}/events",
            want_events=1,
            timeout=1.0,
        )

    assert events[0][0] == "status"
    assert events[0][1].get("status") == "running"


@pytest.mark.asyncio
async def test_workspace_events_forbidden(client):
    """SSE endpoint enforces ownership."""
    ws = _ws(user_id="other-user", status="stopped")
    with patch(
        "src.server.app.workspaces.db_get_workspace",
        new_callable=AsyncMock,
        return_value=ws,
    ):
        resp = await client.get(
            f"/api/v1/workspaces/{ws['workspace_id']}/events"
        )
    assert resp.status_code == 403


@pytest.mark.asyncio
async def test_workspace_events_subscribes_by_computer_and_frames_both_ids(client):
    """The route subscribes on the machine's channel -- where every writer
    publishes -- and names both ids in each frame, so a client holding only a
    workspace id learns its computer from the stream."""
    from contextlib import asynccontextmanager

    ws = _ws(status="starting", computer_id="comp-9")
    ws_running = {**ws, "status": "running"}
    db_seq = iter([ws, ws, ws_running])
    subscribed: list[tuple[str, str | None]] = []

    async def fake_db(workspace_id, conn=None):
        try:
            return next(db_seq)
        except StopIteration:
            return ws_running

    @asynccontextmanager
    async def fake_subscribe(workspace_id, *, computer_id=None):
        subscribed.append((workspace_id, computer_id))
        sent = False

        async def wait(timeout):
            nonlocal sent
            if not sent:
                sent = True
                return ("message", {"computer_id": computer_id, "status": "running"})
            return ("timeout", None)

        yield wait

    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new=AsyncMock(side_effect=fake_db),
        ),
        patch("src.server.app.workspaces.subscribe_to_status", new=fake_subscribe),
    ):
        events = await _collect_sse_events(
            client,
            f"/api/v1/workspaces/{ws['workspace_id']}/events",
            want_events=2,
            timeout=2.0,
        )

    assert subscribed == [(ws["workspace_id"], "comp-9")]
    status_events = [e[1] for e in events if e[0] == "status"]
    assert all(e["computer_id"] == "comp-9" for e in status_events)
    assert all(e["workspace_id"] == ws["workspace_id"] for e in status_events)
    assert [e["status"] for e in status_events] == ["starting", "running"]


@pytest.mark.asyncio
async def test_workspace_events_falls_back_to_the_workspace_channel(client):
    """A workspace with no machine keeps its own channel, and frames a null
    computer_id rather than dropping the key."""
    from contextlib import asynccontextmanager

    ws = _ws(status="stopped", computer_id=None)
    ws_running = {**ws, "status": "running"}
    db_seq = iter([ws, ws, ws_running])
    subscribed: list[tuple[str, str | None]] = []

    async def fake_db(workspace_id, conn=None):
        try:
            return next(db_seq)
        except StopIteration:
            return ws_running

    @asynccontextmanager
    async def fake_subscribe(workspace_id, *, computer_id=None):
        subscribed.append((workspace_id, computer_id))
        sent = False

        async def wait(timeout):
            nonlocal sent
            if not sent:
                sent = True
                return ("message", {"workspace_id": workspace_id, "status": "running"})
            return ("timeout", None)

        yield wait

    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new=AsyncMock(side_effect=fake_db),
        ),
        patch("src.server.app.workspaces.subscribe_to_status", new=fake_subscribe),
    ):
        events = await _collect_sse_events(
            client,
            f"/api/v1/workspaces/{ws['workspace_id']}/events",
            want_events=2,
            timeout=2.0,
        )

    assert subscribed == [(ws["workspace_id"], None)]
    status_events = [e[1] for e in events if e[0] == "status"]
    assert all(e["computer_id"] is None for e in status_events)
    assert [e["status"] for e in status_events] == ["stopped", "running"]


@pytest.mark.asyncio
async def test_workspace_events_resubscribes_after_legacy_binding(client):
    """A stream opened before lazy adoption follows the workspace-to-computer handoff."""
    from contextlib import asynccontextmanager

    ws = _ws(status="stopped", computer_id=None)
    bound = {**ws, "computer_id": "comp-9"}
    running = {**bound, "status": "running"}
    db_seq = iter([ws, ws, bound, bound, running])
    subscribed: list[tuple[str, str | None]] = []

    async def fake_db(workspace_id, conn=None):
        return next(db_seq, running)

    @asynccontextmanager
    async def fake_subscribe(workspace_id, *, computer_id=None):
        subscribed.append((workspace_id, computer_id))
        sent = False

        async def wait(timeout):
            nonlocal sent
            if sent:
                return ("timeout", None)
            sent = True
            if computer_id is None:
                return (
                    "message",
                    {
                        "workspace_id": workspace_id,
                        "computer_id": "comp-9",
                        "status": "stopped",
                    },
                )
            return ("message", {"computer_id": "comp-9", "status": "running"})

        yield wait

    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new=AsyncMock(side_effect=fake_db),
        ),
        patch("src.server.app.workspaces.subscribe_to_status", new=fake_subscribe),
    ):
        events = await _collect_sse_events(
            client,
            f"/api/v1/workspaces/{ws['workspace_id']}/events",
            want_events=2,
            timeout=2.0,
        )

    assert subscribed == [
        (ws["workspace_id"], None),
        (ws["workspace_id"], "comp-9"),
    ]
    status_events = [e[1] for e in events if e[0] == "status"]
    assert [e["status"] for e in status_events] == ["stopped", "running"]
    assert status_events[-1]["computer_id"] == "comp-9"


# ---------------------------------------------------------------------------
# POST /api/v1/workspaces/{workspace_id}/archive
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_archive_addresses_this_project_and_runs_one_transition(client):
    ws = _ws(status="stopped")
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ) as read,
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        mock_manager = AsyncMock()
        mock_manager.archive_workspace.return_value = ws
        MockWM.get_instance.return_value = mock_manager

        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/archive"
        )

    assert resp.status_code == 200
    assert resp.json()["message"] == "Workspace archived successfully"
    mock_manager.archive_workspace.assert_awaited_once_with(ws["workspace_id"])
    mock_manager.archive_computer.assert_not_awaited()
    assert read.await_count == 1


@pytest.mark.asyncio
async def test_archive_workspace_not_found(client):
    """Archive re-raises require_workspace_owner's 404 (via the shared
    _workspace_action_errors context manager), not masked as a 500."""
    with patch(
        "src.server.app.workspaces.db_get_workspace",
        new_callable=AsyncMock,
        return_value=None,
    ):
        resp = await client.post(
            f"/api/v1/workspaces/{uuid.uuid4()}/archive"
        )

    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_archive_workspace_forbidden(client):
    """Archive re-raises require_workspace_owner's 403 for a non-owner."""
    ws = _ws(user_id="other-user", status="stopped")
    with patch(
        "src.server.app.workspaces.db_get_workspace",
        new_callable=AsyncMock,
        return_value=ws,
    ):
        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/archive"
        )

    assert resp.status_code == 403


# ---------------------------------------------------------------------------
# DELETE /api/v1/workspaces/{workspace_id}
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query, delete_files",
    [("", False), ("?delete_files=true", True), ("?delete_files=false", False)],
)
async def test_delete_workspace_success(client, query, delete_files):
    """Only a request that asks deletes the folder on the owner's machine."""
    ws = _ws(status="stopped")
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        mock_manager = AsyncMock()
        mock_manager.delete_workspace = AsyncMock()
        MockWM.get_instance.return_value = mock_manager

        resp = await client.delete(
            f"/api/v1/workspaces/{ws['workspace_id']}{query}"
        )

    assert resp.status_code == 204
    mock_manager.delete_workspace.assert_awaited_once_with(
        ws["workspace_id"], delete_files=delete_files
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("bound", [False, True], ids=["unbound", "bound"])
async def test_deleting_home_is_refused(client, bound):
    from src.server.database.home_workspace import get_home_workspace_id

    ws = _ws(
        workspace_id=get_home_workspace_id("test-user-123"),
        name="Home",
        **({} if bound else {"status": "unbound", "computer_id": None}),
    )
    with patch(
        "src.server.app.workspaces.db_get_workspace",
        new_callable=AsyncMock,
        return_value=ws,
    ):
        resp = await client.delete(
            f"/api/v1/workspaces/{ws['workspace_id']}"
        )

    assert resp.status_code == 400
    assert resp.json()["detail"] == "Cannot delete Home"


@pytest.mark.asyncio
async def test_deleting_homes_stand_in_is_refused_before_the_user_is_asked(client):
    """The stand-in is Home to the user and the agent, and an agent's `la`
    reaches this route, so it is refused before any approval card."""
    from src.server.database.home_workspace import HOME_STAND_IN_KEY, get_home_stand_in_id

    ws = _ws(
        workspace_id=get_home_stand_in_id("test-user-123"),
        name="Home",
        config={HOME_STAND_IN_KEY: True},
    )
    ask = AsyncMock(side_effect=AssertionError("the user must not be asked"))
    with patch(
        "src.server.app.workspaces.db_get_workspace",
        new_callable=AsyncMock,
        return_value=ws,
    ), patch("src.server.app.workspaces.cli_approval.workspace_delete", ask):
        resp = await client.delete(f"/api/v1/workspaces/{ws['workspace_id']}")

    assert resp.status_code == 400
    assert resp.json()["detail"] == "Cannot delete Home"


@pytest.mark.asyncio
async def test_deleting_a_shared_workspace_bots_live_in_names_them(client):
    """The app moves or removes them first, so the refusal says which."""
    from src.server.database.workspace import WorkspaceHasBots
    from src.server.services.shared_workspaces.access import Access

    ws = _ws(user_id="shared-holder")
    shared = Access("shared-holder", SimpleNamespace())
    refused = WorkspaceHasBots(["b-1", "b-2"], ["Desk", "Macro"])
    with (
        patch("src.server.app.workspaces.db_get_workspace", AsyncMock(return_value=ws)),
        patch("src.server.app.workspaces.workspace_access", AsyncMock(return_value=shared)),
        patch("src.server.app.workspaces.shared_service.delete", AsyncMock(side_effect=refused)),
    ):
        resp = await client.delete(f"/api/v1/workspaces/{ws['workspace_id']}")

    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert detail["type"] == "workspace_has_bots"
    assert (detail["bot_ids"], detail["bot_names"]) == (["b-1", "b-2"], ["Desk", "Macro"])
    assert detail["message"]


@pytest.mark.asyncio
async def test_delete_workspace_not_found(client):
    with patch(
        "src.server.app.workspaces.db_get_workspace",
        new_callable=AsyncMock,
        return_value=None,
    ):
        resp = await client.delete(f"/api/v1/workspaces/{uuid.uuid4()}")

    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_delete_workspace_forbidden(client):
    ws = _ws(user_id="other-user")
    with patch(
        "src.server.app.workspaces.db_get_workspace",
        new_callable=AsyncMock,
        return_value=ws,
    ):
        resp = await client.delete(
            f"/api/v1/workspaces/{ws['workspace_id']}"
        )

    assert resp.status_code == 403


@pytest.mark.asyncio
async def test_implicit_computer_capacity_denial_preserves_429(client):
    from fastapi import HTTPException

    with patch('src.server.app.workspaces.WorkspaceManager') as manager:
        manager.get_instance.return_value.create_workspace = AsyncMock(
            side_effect=HTTPException(429, {'type': 'workspace', 'limit': 0})
        )
        response = await client.post('/api/v1/workspaces', json={'name': 'first'})
    assert response.status_code == 429
    assert response.json()['detail']['limit'] == 0


# ---------------------------------------------------------------------------
# Moving a workspace to another computer: accept, read back, cancel
# ---------------------------------------------------------------------------

TARGET_ID = "33333333-3333-4333-8333-333333333333"


def _move(workspace_id, **overrides):
    """A ``workspace_moves`` row as every read of it returns it."""
    row = {
        "move_id": str(uuid.uuid4()),
        "workspace_id": workspace_id,
        "source_computer_id": COMPUTER_ID,
        "target_computer_id": TARGET_ID,
        "make_primary": False,
        "phase": "preparing",
        "error": None,
        "stale": False,
        "created_at": NOW,
        "committed_at": None,
        "finished_at": None,
    }
    row.update(overrides)
    return row


def _assert_move_refusal(resp, code, status=409):
    assert resp.status_code == status
    detail = resp.json()["detail"]
    assert detail["code"] == code
    assert isinstance(detail["message"], str) and detail["message"]
    assert detail["files"] == []


@pytest.fixture
def move_runner():
    """The background runner an accepted move is handed to."""
    manager = MagicMock()
    manager.run_accepted_move = AsyncMock()
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch("src.server.app.computers.schedule_start", MagicMock()) as schedule,
    ):
        yield SimpleNamespace(manager=manager, schedule=schedule)


@pytest.mark.asyncio
async def test_a_move_is_accepted_with_202_and_run_after_answering(client, move_runner):
    ws = _ws()
    move = _move(ws["workspace_id"])
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch(
            "src.server.app.computers.claim_workspace_move",
            AsyncMock(return_value=move),
        ) as claim,
    ):
        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/move",
            json={"computer_id": TARGET_ID},
        )

    assert resp.status_code == 202
    body = resp.json()
    assert body["move_id"] == move["move_id"]
    assert body["workspace_id"] == ws["workspace_id"]
    assert body["source_computer_id"] == COMPUTER_ID
    assert body["target_computer_id"] == TARGET_ID
    assert body["make_primary"] is False
    assert body["phase"] == "preparing"
    assert body["error"] is None
    claim.assert_awaited_once_with(
        user_id="test-user-123",
        workspace_id=ws["workspace_id"],
        target_computer_id=TARGET_ID,
        make_primary=False,
        from_backup=False,
    )
    move_runner.schedule.assert_called_once()
    key, start = move_runner.schedule.call_args.args
    assert key == f"workspace-move:{move['move_id']}"
    await start()
    move_runner.manager.run_accepted_move.assert_awaited_once_with(move)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("code", "status"),
    [
        ("not_found", 404),
        ("not_movable", 409),
        ("same_computer", 409),
        ("target_unavailable", 409),
        ("turn_active", 409),
        ("move_in_progress", 409),
        ("no_backup", 409),
    ],
)
async def test_a_refused_move_answers_in_the_shape_its_failure_is_read_in(
    client, move_runner, code, status
):
    from src.server.database.workspace_move import MoveRefused

    ws = _ws()
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch(
            "src.server.app.computers.claim_workspace_move",
            AsyncMock(side_effect=MoveRefused(code)),
        ),
    ):
        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/move",
            json={"computer_id": TARGET_ID},
        )

    _assert_move_refusal(resp, code, status)
    move_runner.schedule.assert_not_called()


@pytest.mark.asyncio
async def test_another_users_workspace_is_not_moved(client, move_runner):
    ws = _ws(user_id="other-user")
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.computers.claim_workspace_move", AsyncMock()) as claim,
    ):
        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/move",
            json={"computer_id": TARGET_ID},
        )

    assert resp.status_code == 403
    claim.assert_not_awaited()
    move_runner.schedule.assert_not_called()


@pytest.mark.asyncio
async def test_a_move_from_the_backup_reaches_the_claim(client, move_runner):
    """The claim is where a move that leaves its folder behind is refused, so
    the flag must arrive there rather than stop at the route."""
    ws = _ws()
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch(
            "src.server.app.computers.claim_workspace_move",
            AsyncMock(return_value=_move(ws["workspace_id"], from_backup=True)),
        ) as claim,
    ):
        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/move",
            json={"computer_id": TARGET_ID, "from_backup": True},
        )

    assert resp.status_code == 202
    assert resp.json()["from_backup"] is True
    assert claim.await_args.kwargs["from_backup"] is True


# ---------------------------------------------------------------------------
# Restore choice: the owner answers a restore offer
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("restore", [True, False])
async def test_a_restore_choice_answers_with_the_workspace_as_it_now_reads(client, restore):
    """The offer clears in the row the choice settled, so the answer is a
    fresh read, not the row read before it."""
    ws = _ws(files_restore_offered_at=NOW)
    manager = MagicMock()
    manager.settle_files_restore_offer = AsyncMock(return_value=True)
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            side_effect=[ws, {**ws, "files_restore_offered_at": None}],
        ),
        patch("src.server.app.workspaces.WorkspaceManager.get_instance", return_value=manager),
    ):
        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/files/restore-choice",
            json={"restore": restore},
        )

    assert resp.status_code == 200, resp.text
    assert resp.json()["files_restore_offered_at"] is None
    manager.settle_files_restore_offer.assert_awaited_once_with(
        ws["workspace_id"], user_id="test-user-123", restore=restore
    )


@pytest.mark.asyncio
async def test_a_restore_choice_with_none_waiting_is_a_conflict(client):
    """The folder came back or another tab chose; the client then reads the
    workspace again rather than showing a choice that took."""
    ws = _ws()
    manager = MagicMock()
    manager.settle_files_restore_offer = AsyncMock(return_value=False)
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager.get_instance", return_value=manager),
    ):
        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/files/restore-choice",
            json={"restore": True},
        )

    assert resp.status_code == 409
    assert resp.json()["detail"] == "No restore is waiting on a choice for this workspace."


@pytest.mark.asyncio
async def test_another_users_restore_offer_is_not_answered(client):
    ws = _ws(user_id="other-user", files_restore_offered_at=NOW)
    manager = MagicMock()
    manager.settle_files_restore_offer = AsyncMock()
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch("src.server.app.workspaces.WorkspaceManager.get_instance", return_value=manager),
    ):
        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/files/restore-choice",
            json={"restore": False},
        )

    assert resp.status_code == 403
    manager.settle_files_restore_offer.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_move_without_the_computer_runtime_answers_503(client):
    """As every computer action does, rather than as a server error."""
    from src.server.app.computers import ComputerRuntimeUnavailable

    ws = _ws()
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch(
            "src.server.app.computers._computer_manager",
            side_effect=ComputerRuntimeUnavailable("no provider stack"),
        ),
        patch("src.server.app.computers.claim_workspace_move", AsyncMock()) as claim,
    ):
        resp = await client.post(
            f"/api/v1/workspaces/{ws['workspace_id']}/move",
            json={"computer_id": TARGET_ID},
        )

    assert resp.status_code == 503
    claim.assert_not_awaited()


@pytest.mark.asyncio
async def test_reading_the_move_answers_the_latest_one(client):
    ws = _ws()
    move = _move(ws["workspace_id"], phase="done", finished_at=NOW)
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch(
            "src.server.app.workspaces.get_latest_workspace_move",
            AsyncMock(return_value=move),
        ) as latest,
    ):
        resp = await client.get(f"/api/v1/workspaces/{ws['workspace_id']}/move")

    assert resp.status_code == 200
    body = resp.json()
    assert (body["move_id"], body["phase"], body["error"]) == (move["move_id"], "done", None)
    latest.assert_awaited_once_with(ws["workspace_id"])


@pytest.mark.asyncio
async def test_reading_the_move_of_a_workspace_never_moved_is_null(client):
    ws = _ws()
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch(
            "src.server.app.workspaces.get_latest_workspace_move",
            AsyncMock(return_value=None),
        ),
    ):
        resp = await client.get(f"/api/v1/workspaces/{ws['workspace_id']}/move")

    assert resp.status_code == 200
    assert resp.json() is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row", "phase"),
    [
        # A runner lost before staging changed nothing: the next claim or
        # sweep would end it, so a reader is told now.
        ({"phase": "backing_up", "stale": True}, "failed"),
        # Past staging recovery finishes it, so it is still in progress.
        ({"phase": "staged", "stale": True}, "staged"),
        # The sweep records only the code.
        ({"phase": "failed", "error": {"code": "interrupted"}}, "failed"),
    ],
    ids=["stale-early", "stale-staged", "code-only"],
)
async def test_a_move_reads_in_the_shape_a_client_switches_on(client, row, phase):
    ws = _ws()
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch(
            "src.server.app.workspaces.get_latest_workspace_move",
            AsyncMock(return_value=_move(ws["workspace_id"], **row)),
        ),
    ):
        resp = await client.get(f"/api/v1/workspaces/{ws['workspace_id']}/move")

    body = resp.json()
    assert body["phase"] == phase
    if phase == "failed":
        assert body["error"]["code"] == "interrupted"
        assert isinstance(body["error"]["message"], str) and body["error"]["message"]
        assert body["error"]["files"] == []
    else:
        assert body["error"] is None


def _cancel_patches(ws, *, cancelled=None, latest=None):
    return (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            new_callable=AsyncMock,
            return_value=ws,
        ),
        patch(
            "src.server.app.workspaces.db_cancel_workspace_move",
            AsyncMock(return_value=cancelled),
        ),
        patch(
            "src.server.app.workspaces.get_latest_workspace_move",
            AsyncMock(return_value=latest),
        ),
    )


@pytest.mark.asyncio
async def test_cancelling_a_move_that_has_not_set_its_folder_aside(client):
    ws = _ws()
    move = _move(ws["workspace_id"], phase="cancelled", finished_at=NOW)
    read, cancel, latest = _cancel_patches(ws, cancelled=move)
    with read, cancel as cancelled, latest as latest_read:
        resp = await client.post(f"/api/v1/workspaces/{ws['workspace_id']}/move/cancel")

    assert resp.status_code == 200
    assert (resp.json()["move_id"], resp.json()["phase"]) == (move["move_id"], "cancelled")
    cancelled.assert_awaited_once_with(ws["workspace_id"], "test-user-123")
    latest_read.assert_not_awaited()


@pytest.mark.asyncio
async def test_cancelling_with_no_move_is_not_found(client):
    ws = _ws()
    read, cancel, latest = _cancel_patches(ws)
    with read, cancel, latest:
        resp = await client.post(f"/api/v1/workspaces/{ws['workspace_id']}/move/cancel")

    _assert_move_refusal(resp, "not_found", 404)


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["done", "failed", "cancelled"])
async def test_cancelling_a_move_that_ended_answers_as_it_ended(client, phase):
    """A retried cancel, or one racing the move's end, is not an error."""
    ws = _ws()
    move = _move(ws["workspace_id"], phase=phase, finished_at=NOW)
    read, cancel, latest = _cancel_patches(ws, latest=move)
    with read, cancel, latest:
        resp = await client.post(f"/api/v1/workspaces/{ws['workspace_id']}/move/cancel")

    assert resp.status_code == 200
    assert (resp.json()["move_id"], resp.json()["phase"]) == (move["move_id"], phase)


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["staged", "committed"])
async def test_a_move_past_setting_its_folder_aside_is_not_cancellable(client, phase):
    ws = _ws()
    read, cancel, latest = _cancel_patches(
        ws, latest=_move(ws["workspace_id"], phase=phase)
    )
    with read, cancel, latest:
        resp = await client.post(f"/api/v1/workspaces/{ws['workspace_id']}/move/cancel")

    _assert_move_refusal(resp, "not_cancellable")


# ---------------------------------------------------------------------------
# A shared workspace's provider ref and config stay with its owner
# ---------------------------------------------------------------------------


def _shared_ws(**overrides):
    return _ws(
        user_id="shared-holder",
        config={"owner": "setting"},
        **overrides,
    )


@pytest.mark.asyncio
async def test_a_member_reading_a_shared_workspace_gets_no_provider_ref_or_config(client):
    from src.server.services.shared_workspaces.access import Access

    ws = _shared_ws()
    with (
        patch("src.server.app.workspaces.db_get_workspace", AsyncMock(return_value=ws)),
        patch("src.server.app.workspaces.workspace_access", AsyncMock(return_value=Access("test-user-123"))),
    ):
        body = (await client.get(f"/api/v1/workspaces/{ws['workspace_id']}")).json()

    assert body["sandbox_id"] is None
    assert body["config"] is None


@pytest.mark.asyncio
async def test_a_manager_updating_a_shared_workspace_gets_no_provider_ref_or_config(client):
    from src.server.services.shared_workspaces.access import Access

    ws = _shared_ws()
    with (
        patch("src.server.app.workspaces.db_get_workspace", AsyncMock(return_value=ws)),
        patch("src.server.app.workspaces.workspace_access", AsyncMock(return_value=Access("test-user-123"))),
        patch("src.server.app.workspaces.publish_workspace_changed", AsyncMock()),
        patch(
            "src.server.app.workspaces.db_update_workspace",
            AsyncMock(return_value={**ws, "name": "New"}),
        ),
    ):
        resp = await client.put(f"/api/v1/workspaces/{ws['workspace_id']}", json={"name": "New"})

    assert resp.status_code == 200
    assert resp.json()["name"] == "New"
    assert resp.json()["sandbox_id"] is None
    assert resp.json()["config"] is None


@pytest.mark.asyncio
async def test_an_owner_still_reads_the_provider_ref_and_config_on_get_and_put(client):
    ws = _ws(config={"owner": "setting"})
    with (
        patch("src.server.app.workspaces.db_get_workspace", AsyncMock(return_value=ws)),
        patch("src.server.app.workspaces.db_update_workspace", AsyncMock(return_value=ws)),
    ):
        got = (await client.get(f"/api/v1/workspaces/{ws['workspace_id']}")).json()
        put = (await client.put(f"/api/v1/workspaces/{ws['workspace_id']}", json={"name": "x"})).json()

    for body in (got, put):
        assert body["sandbox_id"] == "sandbox-abc"
        assert body["config"] == {"owner": "setting"}


@pytest.mark.asyncio
async def test_the_shared_workspaces_list_and_create_withhold_the_ref_and_config():
    from src.server.app import shared_workspaces as route
    from src.server.models.shared_workspace import SharedBlock, SharedWorkspaceCreate

    ws = _shared_ws()
    block = MagicMock(spec=SharedBlock)
    principal = SimpleNamespace(user_id="test-user-123", computer_id=None)
    policy = MagicMock()
    policy.allows.return_value = True
    with (
        patch.object(route.service, "require_seat", AsyncMock()),
        patch.object(route, "require_policy", AsyncMock(return_value=policy)),
        patch.object(route.service, "list_for", AsyncMock(return_value=[(ws, block, False)])),
        patch.object(route.service, "create", AsyncMock(return_value=(ws, object()))),
        patch.object(route.service, "shared_block", AsyncMock(return_value=block)),
        patch.object(route, "db_get_workspace", AsyncMock(return_value=ws)),
    ):
        listed = await route.list_shared_workspaces(principal)
        created = await route.create_shared_workspace(
            SharedWorkspaceCreate(name="n"),
            principal,
        )

    for response in (listed.workspaces[0].workspace, created.workspace):
        assert response.sandbox_id is None
        assert response.config is None
