"""Tests for the Computers API router (src/server/app/computers.py).

Two surfaces in one file, because they are one implementation: the
``/api/v1/computers`` routes, and the ``/api/v1/workspaces/{id}/...`` lifecycle
aliases that resolve workspace to computer and call the same action functions.
The alias arms are what guarantee the sandbox settings panel keeps working
while both paths are live.
"""

import contextlib
import functools
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, MagicMock, patch
from uuid import UUID

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from harness.config.core import CustomSizes, E2BConfig
from src.server.contracts.computer_errors import ProviderNotOffered, UnknownResourceTier
from src.server.services.removal_moves import RemovalPlan
from tests.conftest import create_test_app

USER = "test-user-123"
OTHER_USER = "someone-else"
COMPUTER_ID = "11111111-1111-4111-8111-111111111111"
WORKSPACE_ID = "22222222-2222-4222-8222-222222222222"
OTHER_COMPUTER_ID = "66666666-6666-4666-8666-666666666666"


@pytest.fixture(autouse=True)
def workspace_alias_quota_gate_off():
    with (
        patch(
            "src.server.services.platform_client.platform_gating_active",
            return_value=False,
        ),
        patch(
            "src.server.app.computers.platform_gating_active", return_value=False
        ),
    ):
        yield


@pytest.fixture(autouse=True)
def sandbox_config():
    """The deployment's sandbox settings, which the manager mocks here lack.

    Daytona by default with nothing else offered; a test that offers a kind
    sets ``offered_providers`` on what this yields.
    """
    from harness.config.core import SandboxConfig

    config = SandboxConfig()
    with patch("src.server.app.computers._sandbox_config", return_value=config):
        yield config


@pytest.fixture(autouse=True)
def stand_in_host():
    """No computer is kept for Home's stand-in unless a test says one is."""
    with patch(
        "src.server.app.computers._stand_in_host", AsyncMock(return_value=None)
    ) as host:
        yield host


@pytest.fixture(autouse=True)
def moves():
    """No computer has been moved unless a test says one has."""
    with patch(
        "src.server.app.computers.latest_computer_moves", AsyncMock(return_value={})
    ) as latest:
        yield latest


@pytest.fixture(autouse=True)
def capacity_lock():
    """Every create and rename holds the user's capacity lock; a test that
    asks about it patches its own over this one."""
    held = []

    @contextlib.asynccontextmanager
    async def _lock(user_id):
        held.append(user_id)
        yield

    with patch("src.server.app.computers.computer_capacity_lock", _lock):
        yield held


@pytest.fixture(autouse=True)
def names_free():
    """None of the caller's other computers holds the name an ssh create asks for."""
    with patch(
        "src.server.app.computers.name_taken", AsyncMock(return_value=None)
    ) as taken:
        yield taken


@pytest_asyncio.fixture
async def client():
    from src.server.app.computers import router

    app = create_test_app(router)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c


@pytest_asyncio.fixture
async def ws_client():
    """A client on the workspaces router, for the alias arms."""
    from src.server.app.workspaces import router

    app = create_test_app(router)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c


@pytest.fixture
def computer(sample_computer_dict):
    return sample_computer_dict(computer_id=COMPUTER_ID)


def _ws(**overrides):
    from datetime import datetime, timezone

    now = datetime.now(timezone.utc)
    data = {
        "workspace_id": WORKSPACE_ID,
        "user_id": USER,
        "name": "Test Workspace",
        "description": None,
        "sandbox_id": "sandbox-abc",
        "computer_id": COMPUTER_ID,
        "status": "running",
        "is_pinned": False,
        "sort_order": 0,
        "created_at": now,
        "updated_at": now,
        "last_activity_at": None,
        "stopped_at": None,
        "config": None,
        "resource_tier": "standard",
        "is_always_on": False,
    }
    data.update(overrides)
    return data


# ---------------------------------------------------------------------------
# Create: the one route that allocates a machine, so the one that is metered
# ---------------------------------------------------------------------------


@pytest.fixture
def entitled():
    """The tier gate dials the platform; these tests are about the route."""
    with patch(
        "src.server.services.computer_create.assert_spec_allowed", AsyncMock(return_value=None)
    ) as gate:
        yield gate


@pytest.fixture
def prepares():
    """A create hands the row to a background start; the start path has its own tests.

    Yields the stand-in, which answers with the status the claim leaves.
    """
    with patch(
        "src.server.app.computers._schedule_claimed_start",
        AsyncMock(return_value="starting"),
    ) as schedule:
        yield schedule


@pytest.mark.asyncio
async def test_create_computer_returns_the_new_machine(
    client, computer, entitled, prepares
):
    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock(
        return_value={**computer, "status": "creating", "provider_ref": None}
    )
    with patch("src.server.app.computers._computer_manager", return_value=manager):
        resp = await client.post(
            "/api/v1/computers",
            json={"name": "Research box", "resource_tier": "performance"},
        )

    assert resp.status_code == 201
    body = resp.json()
    assert body["computer_id"] == COMPUTER_ID
    # The sandbox is being built in the background, so the row answers as
    # starting with no sandbox yet; the client follows its events.
    assert body["status"] == "starting"
    assert body["provider_ref"] is None
    kwargs = manager.create_computer_for_user.call_args.kwargs
    assert kwargs["name"] == "Research box"
    assert kwargs["resource_tier"] == "performance"
    assert kwargs["prepare"] is True
    prepares.assert_awaited_once_with(COMPUTER_ID)


@pytest.mark.asyncio
async def test_a_create_asked_to_make_it_primary_keeps_that_on_the_row(
    client, computer, entitled, prepares
):
    """Applied once its first start completes, so a client that goes away
    meanwhile leaves nothing half done; the details show it pending."""
    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock(
        side_effect=lambda user_id, **kw: {
            **computer,
            "status": "creating",
            "is_primary": False,
            "config": kw.get("config"),
        }
    )
    with patch("src.server.app.computers._computer_manager", return_value=manager):
        resp = await client.post("/api/v1/computers", json={"make_primary": True})
        plain = await client.post("/api/v1/computers", json={})

    assert resp.status_code == 201
    config = manager.create_computer_for_user.call_args_list[0].kwargs["config"]
    assert config == {"make_primary": {"state": "pending"}}
    assert resp.json()["make_primary"] == {"state": "pending", "error": None}
    assert "config" not in manager.create_computer_for_user.call_args_list[1].kwargs
    assert plain.json()["make_primary"] is None


def test_a_dropped_make_primary_and_a_removal_read_from_the_row(sample_computer_dict):
    from src.server.app.computers import computer_to_response

    row = sample_computer_dict(
        computer_id=COMPUTER_ID,
        config={
            "make_primary": {
                "state": "dropped",
                "error": {"code": "not_backed_up", "message": "Turn on file backup.", "files": []},
            },
            "removal": {
                "state": "home_did_not_move",
                "move_id": "m-1",
                "error": {"code": "busy", "message": "The computer is busy."},
            },
        },
    )
    response = computer_to_response(row)
    assert response.make_primary.state == "dropped"
    assert response.make_primary.error.code == "not_backed_up"
    assert response.removal.state == "home_did_not_move"
    assert response.removal.move_id == "m-1"
    assert computer_to_response({**row, "config": {"removal": "bad"}}).removal is None


@pytest.mark.asyncio
async def test_the_first_computer_is_primary_and_the_second_is_not(
    client, computer, entitled, prepares
):
    """Without this the first machine a user names is never their primary, and
    their first project then mints a second "My computer" beside it. The route
    only asks; the insert's NOT EXISTS is what decides, so asking is race-safe.
    """
    primaries: set[str] = set()

    async def _create(
        user_id,
        *,
        kind=None,
        name=None,
        resource_tier=None,
        is_primary=False,
        prepare=False,
        files_backup=True,
        config=None,
    ):
        # Mirrors the insert's `%s AND NOT EXISTS (... is_primary ...)`, which
        # test_computer_db locks as SQL.
        won = bool(is_primary) and user_id not in primaries
        if won:
            primaries.add(user_id)
        return {**computer, "is_primary": won}

    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock(side_effect=_create)
    with patch("src.server.app.computers._computer_manager", return_value=manager):
        first = await client.post("/api/v1/computers", json={"name": "Research box"})
        second = await client.post("/api/v1/computers", json={"name": "Second box"})

    assert first.json()["is_primary"] is True
    assert second.json()["is_primary"] is False
    assert manager.create_computer_for_user.call_args.kwargs["is_primary"] is True


@pytest.mark.asyncio
async def test_create_computer_defaults_to_the_standard_tier(
    client, computer, entitled, prepares
):
    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock(return_value=computer)
    with patch("src.server.app.computers._computer_manager", return_value=manager):
        resp = await client.post("/api/v1/computers", json={})

    assert resp.status_code == 201
    kwargs = manager.create_computer_for_user.call_args.kwargs
    assert kwargs["resource_tier"] == "standard"
    assert kwargs["name"] is None


@pytest.mark.asyncio
async def test_a_cloud_computer_keeps_the_size_its_owner_picked_here(
    client, computer, entitled, prepares
):
    """The first one made here becomes Home, which otherwise follows the plan."""
    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock(return_value=computer)
    with patch("src.server.app.computers._computer_manager", return_value=manager):
        resp = await client.post("/api/v1/computers", json={"resource_tier": "standard"})

    assert resp.status_code == 201
    assert manager.create_computer_for_user.call_args.kwargs["config"] == {"sized_by_owner": True}


@pytest.mark.asyncio
async def test_a_computer_left_at_the_default_size_follows_the_plan(
    client, computer, entitled, prepares
):
    """A CLI add with no tier picked nothing, so no size is marked as chosen."""
    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock(return_value=computer)
    with patch("src.server.app.computers._computer_manager", return_value=manager):
        resp = await client.post("/api/v1/computers", json={})

    assert resp.status_code == 201
    assert "config" not in manager.create_computer_for_user.call_args.kwargs


OTHER_COMPUTER_ID = "33333333-3333-4333-8333-333333333333"


@pytest.mark.asyncio
async def test_a_name_another_computer_has_is_refused_by_the_insert(
    client, entitled, prepares, names_free
):
    """A name says which of the user's computers it means. Nothing is dialed
    ahead of a hosted computer's insert, so the insert alone refuses it; the
    holder is named for the client to word."""
    from src.server.database.computer_names import ComputerNameTaken

    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock(
        side_effect=ComputerNameTaken("Research box", OTHER_COMPUTER_ID)
    )
    with patch("src.server.app.computers._computer_manager", return_value=manager):
        resp = await client.post("/api/v1/computers", json={"name": "  research BOX "})

    assert resp.status_code == 409
    assert resp.json()["detail"] == {
        "code": "name_taken",
        "message": 'You already have a computer named "Research box".',
        "name": "Research box",
        "computer_id": OTHER_COMPUTER_ID,
    }
    assert manager.create_computer_for_user.call_args.kwargs["name"] == "research BOX"
    names_free.assert_not_awaited()
    prepares.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_blank_name_is_no_name(client, computer, entitled, prepares, names_free):
    """Left to the default, which is numbered rather than refused."""
    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock(return_value=computer)
    with patch("src.server.app.computers._computer_manager", return_value=manager):
        resp = await client.post("/api/v1/computers", json={"name": "   "})

    assert resp.status_code == 201
    assert manager.create_computer_for_user.call_args.kwargs["name"] is None
    names_free.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_rename_onto_another_computers_name_is_409(client, computer):
    from src.server.database.computer_names import ComputerNameTaken

    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=computer)),
        patch(
            "src.server.app.computers.db_rename_computer",
            AsyncMock(side_effect=ComputerNameTaken("Lab", OTHER_COMPUTER_ID)),
        ),
    ):
        resp = await client.patch(
            f"/api/v1/computers/{COMPUTER_ID}", json={"name": " lab "}
        )

    assert resp.status_code == 409
    assert resp.json()["detail"] == {
        "code": "name_taken",
        "message": 'You already have a computer named "Lab".',
        "name": "Lab",
        "computer_id": OTHER_COMPUTER_ID,
    }


@pytest.mark.asyncio
async def test_a_computer_renamed_to_its_own_name_in_another_case_is_renamed(
    client, computer
):
    """Its own name is never taken from it, so nothing ahead of the update
    asks whether the name is free; the index excludes the row itself."""
    renamed = {**computer, "name": "MY COMPUTER"}
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=computer)),
        patch(
            "src.server.app.computers.db_rename_computer",
            AsyncMock(return_value=renamed),
        ) as rename,
        patch(
            "src.server.app.computers.count_live_workspaces_by_computer",
            AsyncMock(return_value={}),
        ),
    ):
        resp = await client.patch(
            f"/api/v1/computers/{COMPUTER_ID}", json={"name": "MY COMPUTER"}
        )

    assert resp.status_code == 200
    assert resp.json()["name"] == "MY COMPUTER"
    rename.assert_awaited_once_with(COMPUTER_ID, "MY COMPUTER", user_id=USER)


@pytest.mark.asyncio
async def test_create_serializes_the_tier_check_with_the_insert(
    client, computer
):
    events = []

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def quota_lock(user_id):
        events.append(("lock", user_id))
        yield
        events.append(("unlock", user_id))

    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock(
        side_effect=lambda *_args, **_kwargs: (
            events.append(("insert", USER)) or computer
        )
    )
    gate = AsyncMock(side_effect=lambda *_args, **_kwargs: events.append(("gate", USER)))
    held = AsyncMock(side_effect=lambda *_args, **_kwargs: events.append(("held", USER)))
    limit = AsyncMock(
        side_effect=lambda *_args, **_kwargs: events.append(("limit", USER))
    )
    schedule = AsyncMock(
        side_effect=lambda *_args, **_kwargs: events.append(("prepare", USER))
        or "starting"
    )
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch("src.server.services.computer_create.assert_spec_allowed", gate),
        patch("src.server.services.computer_create.enforce_computer_count", held),
        patch("src.server.services.computer_create.enforce_computer_limit", limit),
        patch("src.server.app.computers._schedule_claimed_start", schedule),
        patch("src.server.app.computers.platform_gating_active", return_value=True),
        patch("src.server.app.computers.computer_capacity_lock", quota_lock),
    ):
        response = await client.post(
            "/api/v1/computers", json={"resource_tier": "performance"}
        )

    assert response.status_code == 201
    # The new row holds a running slot from its insert, so the limit is read
    # under the same lock; the start claims that slot after the lock is gone.
    # The held count goes first, so a user at the cap is not sent to step
    # down a size only to be refused for the cap.
    assert events == [
        ("lock", USER),
        ("held", USER),
        ("gate", USER),
        ("limit", USER),
        ("insert", USER),
        ("unlock", USER),
        ("prepare", USER),
    ]


@pytest.mark.asyncio
async def test_a_capped_user_is_refused_before_the_row_is_written(
    client, entitled, prepares
):
    """Preparing takes a running slot, so the platform's refusal reaches the
    form with its own message, and no row is left behind to clean up."""
    from fastapi import HTTPException

    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock()
    capped = AsyncMock(
        side_effect=HTTPException(
            status_code=429, detail={"message": "Limit reached", "remaining": 0}
        )
    )
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch("src.server.services.computer_create.enforce_computer_limit", capped),
    ):
        resp = await client.post("/api/v1/computers", json={})

    assert resp.status_code == 429
    assert resp.json()["detail"]["message"] == "Limit reached"
    manager.create_computer_for_user.assert_not_awaited()
    prepares.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_user_holding_their_cap_is_refused_before_the_row_is_written(
    client, entitled, prepares
):
    """A stopped computer still counts toward the plan's cap, so stopping one
    does not make room for another."""
    from fastapi import HTTPException

    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock()
    held = AsyncMock(
        side_effect=HTTPException(
            status_code=429, detail={"message": "Limit reached", "remaining": 0}
        )
    )
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch("src.server.services.computer_create.enforce_computer_count", held),
        patch("src.server.services.computer_create.enforce_computer_limit", AsyncMock()),
    ):
        resp = await client.post("/api/v1/computers", json={})

    assert resp.status_code == 429
    held.assert_awaited_once()
    manager.create_computer_for_user.assert_not_awaited()
    prepares.assert_not_awaited()


@pytest.mark.asyncio
async def test_totals_that_admit_a_create_stand_in_for_the_older_limits(
    client, computer, entitled, prepares
):
    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock(return_value=computer)
    refuses = AsyncMock(side_effect=AssertionError("an older limit was asked"))
    module = "src.server.app.computers"
    with (
        patch(f"{module}._computer_manager", return_value=manager),
        patch(f"{module}.computer_allowance.admit", AsyncMock(return_value=True)) as admit,
        patch("src.server.services.computer_create.enforce_computer_count", refuses),
        patch("src.server.services.computer_create.assert_spec_allowed", refuses),
        patch("src.server.services.computer_create.enforce_computer_limit", refuses),
    ):
        resp = await client.post("/api/v1/computers", json={"resource_tier": "performance"})
    assert resp.status_code == 201
    assert admit.await_args.args[2] is not None and "computer" not in admit.await_args.kwargs


@pytest.mark.asyncio
async def test_an_unentitled_tier_is_refused_before_the_row_is_written(client):
    """The cap and the tier are separate entitlements, so clearing one does not
    buy the other; refusing after the insert would leave a machine to clean up.
    """
    from fastapi import HTTPException

    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock()
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch(
            "src.server.services.computer_create.assert_spec_allowed",
            AsyncMock(side_effect=HTTPException(403, detail="Requires scope")),
        ),
    ):
        resp = await client.post("/api/v1/computers", json={"resource_tier": "max"})

    assert resp.status_code == 403
    manager.create_computer_for_user.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_unknown_tier_is_rejected_by_the_model(client):
    resp = await client.post("/api/v1/computers", json={"resource_tier": "huge"})
    assert resp.status_code == 422


# ---------------------------------------------------------------------------
# Provider choice: a computer is created on one of the offered kinds, for good
# ---------------------------------------------------------------------------


def _creating_manager(computer):
    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock(
        return_value={**computer, "status": "stopped", "provider_ref": None}
    )
    return manager


@pytest.mark.asyncio
async def test_a_create_without_a_kind_lands_on_the_deployment_default(
    client, computer, entitled, prepares
):
    manager = _creating_manager(computer)
    with patch("src.server.app.computers._computer_manager", return_value=manager):
        resp = await client.post("/api/v1/computers", json={})

    assert resp.status_code == 201
    assert manager.create_computer_for_user.call_args.kwargs["kind"] == "daytona"


@pytest.mark.asyncio
async def test_an_offered_kind_reaches_the_manager(
    client, computer, entitled, sandbox_config, prepares
):
    sandbox_config.offered_providers = ("e2b",)
    manager = _creating_manager({**computer, "kind": "e2b"})
    with patch("src.server.app.computers._computer_manager", return_value=manager):
        resp = await client.post("/api/v1/computers", json={"kind": "e2b"})

    assert resp.status_code == 201
    assert resp.json()["kind"] == "e2b"
    assert manager.create_computer_for_user.call_args.kwargs["kind"] == "e2b"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "refusal",
    [
        ProviderNotOffered("Provider not offered"),
        UnknownResourceTier("Unknown resource tier"),
    ],
)
async def test_a_create_the_manager_refuses_is_the_clients_error(
    client, computer, entitled, sandbox_config, refusal
):
    """Both are ValueErrors, which this router otherwise answers as a
    computer that is not there."""
    sandbox_config.offered_providers = ("e2b",)
    manager = _creating_manager(computer)
    manager.create_computer_for_user.side_effect = refusal
    with patch("src.server.app.computers._computer_manager", return_value=manager):
        resp = await client.post(
            "/api/v1/computers", json={"kind": "e2b", "resource_tier": "max"}
        )

    assert resp.status_code == 400
    assert resp.json()["detail"] == str(refusal)


@pytest.mark.asyncio
async def test_an_unentitled_kind_is_refused_before_the_row_is_written(
    client, computer, entitled, sandbox_config
):
    from fastapi import HTTPException

    sandbox_config.offered_providers = ("e2b",)
    manager = _creating_manager(computer)
    gate = AsyncMock(
        side_effect=HTTPException(403, detail="Requires scope: workspace:provider:e2b")
    )
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch("src.server.services.computer_create.assert_provider_allowed", gate),
    ):
        resp = await client.post("/api/v1/computers", json={"kind": "e2b"})

    assert resp.status_code == 403
    gate.assert_awaited_once_with(USER, "e2b", default_kind="daytona")
    entitled.assert_not_awaited()
    manager.create_computer_for_user.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_unknown_kind_is_rejected_by_the_model(client):
    resp = await client.post("/api/v1/computers", json={"kind": "memory"})
    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_providers_lists_only_the_default_when_nothing_is_offered(client):
    with patch("src.server.app.computers.get_computer") as get_computer:
        resp = await client.get("/api/v1/computers/providers")

    assert resp.status_code == 200
    assert resp.json()["providers"] == [
        {
            "kind": "daytona",
            "is_default": True,
            "allowed": True,
            "tiers": ANY,
            "sizes": None,
            "default_name": "Cloud computer",
            "keeps_disk_on_resize": False,
        }
    ]
    assert resp.json()["idle_stop"] == {
        "saver": {"unattended": 2, "warm": 5, "inactive": 5},
        "balanced": {"unattended": 5, "warm": 5, "inactive": 20},
        "ready": {"unattended": 5, "warm": 10, "inactive": 60},
    }
    # Not read as a computer id by GET /{computer_id}.
    get_computer.assert_not_called()


@pytest.mark.asyncio
async def test_providers_lists_the_default_first_with_what_the_caller_may_pick(
    client, sandbox_config
):
    sandbox_config.provider = "e2b"
    sandbox_config.offered_providers = ("daytona", "docker")
    allowances = AsyncMock(
        return_value={"e2b": True, "daytona": False, "docker": None}
    )
    with patch("src.server.app.computers.get_provider_allowances", allowances):
        resp = await client.get("/api/v1/computers/providers")

    assert resp.status_code == 200
    assert [
        {k: v for k, v in p.items() if k not in ("tiers", "sizes", "keeps_disk_on_resize")}
        for p in resp.json()["providers"]
    ] == [
        {"kind": "e2b", "is_default": True, "allowed": True, "default_name": "Cloud computer"},
        {"kind": "daytona", "is_default": False, "allowed": False, "default_name": "Cloud computer"},
        {"kind": "docker", "is_default": False, "allowed": None, "default_name": "Local computer"},
    ]
    allowances.assert_awaited_once_with(
        USER, ("e2b", "daytona", "docker"), default_kind="e2b"
    )


@pytest.mark.asyncio
async def test_providers_reads_an_ungated_offer_as_unknown_in_oss_mode(
    client, sandbox_config
):
    sandbox_config.offered_providers = ("e2b",)
    resp = await client.get("/api/v1/computers/providers")

    assert resp.json()["providers"][1] == {
        "kind": "e2b",
        "is_default": False,
        "allowed": None,
        "tiers": ANY,
        "sizes": None,
        "default_name": "Cloud computer",
        "keeps_disk_on_resize": False,
    }


@pytest.mark.asyncio
async def test_providers_list_each_ones_sizes_from_its_config(client, sandbox_config):
    """The pickers render specs from here, so Extra Large shows only on E2B."""
    sandbox_config.offered_providers = ("e2b", "ssh")
    resp = await client.get("/api/v1/computers/providers")

    tiers = {p["kind"]: p["tiers"] for p in resp.json()["providers"]}
    assert tiers["daytona"] == [
        {"tier": "standard", "cpu": 1, "memory_gib": 2, "disk_gib": 5},
        {"tier": "performance", "cpu": 2, "memory_gib": 4, "disk_gib": 10},
        {"tier": "max", "cpu": 2, "memory_gib": 8, "disk_gib": 10},
    ]
    assert tiers["e2b"][-1] == {
        "tier": "xlarge", "cpu": 4, "memory_gib": 8, "disk_gib": 20
    }
    assert [t["tier"] for t in tiers["e2b"]] == [
        "standard", "performance", "max", "xlarge"
    ]
    # Its owner sizes the machine.
    assert tiers["ssh"] == []


@pytest.mark.asyncio
async def test_extra_large_on_daytona_is_refused_before_the_plan_gate(client):
    """A plan without xlarge would otherwise be offered an upgrade for a size
    Daytona never builds."""
    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock()
    spec_gate = AsyncMock()
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch("src.server.services.computer_create.assert_spec_allowed", spec_gate),
    ):
        resp = await client.post(
            "/api/v1/computers", json={"kind": "daytona", "resource_tier": "xlarge"}
        )

    assert resp.status_code == 400
    assert "does not offer the 'xlarge' spec" in resp.json()["detail"]
    spec_gate.assert_not_awaited()
    manager.create_computer_for_user.assert_not_awaited()


@pytest.mark.asyncio
async def test_extra_large_on_e2b_is_gated_then_created(
    client, sandbox_config, entitled, prepares, sample_computer_dict
):
    sandbox_config.offered_providers = ("e2b",)
    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock(
        return_value=sample_computer_dict(
            computer_id=COMPUTER_ID, kind="e2b", resource_tier="xlarge"
        )
    )
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch("src.server.services.computer_create.assert_provider_allowed", AsyncMock()),
        patch("src.server.services.computer_create.enforce_computer_count", AsyncMock()),
        patch("src.server.services.computer_create.enforce_computer_limit", AsyncMock()),
    ):
        resp = await client.post(
            "/api/v1/computers", json={"kind": "e2b", "resource_tier": "xlarge"}
        )

    assert resp.status_code == 201, resp.text
    assert resp.json()["resource_tier"] == "xlarge"
    entitled.assert_awaited_once_with(USER, "xlarge")
    assert manager.create_computer_for_user.await_args.kwargs["resource_tier"] == "xlarge"


_SIZES = CustomSizes(cpu=[1, 2, 4, 6, 8], memory=[2, 4, 6, 8], disk=[5, 10, 20, 30, 50])


@pytest.fixture(autouse=True)
def own_sizes():
    """The feature that lets the user size a computer themselves, on."""
    choices, feature = "src.server.services.computer_choices", AsyncMock(return_value=True)
    with (
        patch(f"{choices}.user_feature_enabled", feature),
        patch(f"{choices}.user_feature_enabled_or", feature),
        patch("src.server.app.computers.user_feature_enabled_or", feature),
    ):
        yield feature


@pytest.fixture
def custom_e2b(sandbox_config):
    """E2B as the default, with sizes of the user's own on offer."""
    sandbox_config.provider = "e2b"
    sandbox_config.e2b = E2BConfig(custom_sizes=_SIZES)
    return sandbox_config


@pytest.mark.asyncio
async def test_providers_list_the_values_a_custom_size_is_made_of(client, custom_e2b):
    resp = await client.get("/api/v1/computers/providers")
    assert resp.json()["providers"][0]["sizes"] == {
        "cpu": [1, 2, 4, 6, 8],
        "memory_gib": [2, 4, 6, 8],
        "disk_gib": [5, 10, 20, 30, 50],
    }


@pytest.mark.asyncio
async def test_without_the_feature_only_presets_are_listed_and_made(
    client, custom_e2b, entitled, prepares, own_sizes, sample_computer_dict
):
    own_sizes.return_value = False
    resp = await client.get("/api/v1/computers/providers")
    assert resp.json()["providers"][0]["sizes"] is None

    own = {"spec": {"cpu": 4, "memory_gib": 6, "disk_gib": 30}}
    resp, manager = await _create_with(client, sample_computer_dict, own)
    assert resp.status_code == 400
    manager.create_computer_for_user.assert_not_awaited()

    preset = {"spec": {"cpu": 2, "memory_gib": 4, "disk_gib": 10}}
    resp, _ = await _create_with(client, sample_computer_dict, preset)
    assert resp.json()["resource_tier"] == "performance"


@pytest.mark.asyncio
@pytest.mark.parametrize("has_it", [True, False])
async def test_a_granted_provider_exists_for_those_with_the_feature_alone(
    client, sandbox_config, entitled, prepares, own_sizes, sample_computer_dict, has_it
):
    """Their plan, which opens no such provider here, is not asked."""
    own_sizes.return_value = has_it
    sandbox_config.granted_providers = ("daytona_v2",)
    by_plan = AsyncMock(side_effect=AssertionError("asked the plan"))
    listed = (await client.get("/api/v1/computers/providers")).json()["providers"]
    resp, manager = await _create_with(
        client, sample_computer_dict, {"kind": "daytona_v2"}, by_plan
    )

    assert [(p["kind"], p["allowed"]) for p in listed] == [
        ("daytona", True), *([("daytona_v2", True)] if has_it else [])
    ]
    assert resp.status_code == (201 if has_it else 400)
    assert manager.create_computer_for_user.await_count == has_it


async def _create_with(client, sample_computer_dict, body, by_plan=None):
    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock(
        side_effect=lambda user, **kw: sample_computer_dict(
            computer_id=COMPUTER_ID, kind=kw["kind"], resource_tier=kw["resource_tier"]
        )
    )
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch("src.server.services.computer_create.assert_provider_allowed", by_plan or AsyncMock()),
        patch("src.server.services.computer_create.enforce_computer_count", AsyncMock()),
        patch("src.server.services.computer_create.enforce_computer_limit", AsyncMock()),
    ):
        return await client.post("/api/v1/computers", json=body), manager


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("spec", "tier", "gated_as"),
    [
        ((4, 6, 30), "c4-m6-d30", "xlarge"),
        ((1, 6, 5), "c1-m6-d5", "max"),
        ((8, 8, 50), "c8-m8-d50", "xlarge"),
        # Spelled out, a preset is still that preset.
        ((2, 4, 10), "performance", "performance"),
    ],
)
async def test_a_custom_size_is_created_and_gated_by_the_preset_that_holds_it(
    client, custom_e2b, entitled, prepares, sample_computer_dict, spec, tier, gated_as
):
    cpu, memory, disk = spec
    resp, manager = await _create_with(
        client,
        sample_computer_dict,
        {"spec": {"cpu": cpu, "memory_gib": memory, "disk_gib": disk}},
    )
    assert resp.status_code == 201, resp.text
    assert resp.json()["resource_tier"] == tier
    entitled.assert_awaited_once_with(USER, gated_as)
    created = manager.create_computer_for_user.await_args.kwargs
    assert created["resource_tier"] == tier
    # The plan never resizes one its owner sized.
    assert created["config"]["sized_by_owner"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("offered", [True, False], ids=["off-the-list", "not-offered"])
async def test_a_size_the_provider_does_not_run_is_refused_before_the_plan_gate(
    client, custom_e2b, entitled, sample_computer_dict, offered
):
    if not offered:
        custom_e2b.e2b = E2BConfig()
    memory = 7 if offered else 6
    resp, manager = await _create_with(
        client, sample_computer_dict, {"spec": {"cpu": 4, "memory_gib": memory, "disk_gib": 30}}
    )
    assert resp.status_code == 400
    assert f"does not run 4 vCPU with {memory} GB" in resp.json()["detail"]
    entitled.assert_not_awaited()
    manager.create_computer_for_user.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_create_names_a_preset_or_a_size_never_both(client):
    size = {"cpu": 4, "memory_gib": 6, "disk_gib": 30}
    both = await client.post("/api/v1/computers", json={"resource_tier": "max", "spec": size})
    assert both.status_code == 422
    path = f"/api/v1/computers/{COMPUTER_ID}/spec"
    for body in ({}, {"tier": "max", "spec": size}):
        assert (await client.post(path, json=body)).status_code == 422


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled", [True, False])
async def test_providers_say_whether_an_ssh_machine_may_connect_out(client, enabled):
    with patch("src.server.app.computers.tunnels_enabled", return_value=enabled):
        resp = await client.get("/api/v1/computers/providers")

    assert resp.json()["tunnels"] is enabled


_HOST_KEY = (
    "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl"
)
_SSH_CREATE = {
    "kind": "ssh",
    "ssh": {
        "host": "203.0.113.10",
        "port": 22,
        "username": "dev",
        "host_key": _HOST_KEY,
        "root_dir": "/home/dev/langalpha",
    },
}
_SSH = "src.server.services.ssh_computers"


@pytest.fixture(autouse=True)
def ssh_computers_held():
    """How many live ssh computers the caller has, which the cap counts."""
    with patch(
        f"{_SSH}.count_live_computers_of_kind", AsyncMock(return_value=0)
    ) as count:
        yield count


def _found(**overrides):
    """What a probe of the machine in ``_SSH_CREATE`` finds."""
    from harness.core.sandbox.providers.ssh import SSHProbe

    fields = {
        "host_key": _HOST_KEY,
        "fingerprint": "SHA256:x",
        "os": "Linux",
        "arch": "x86_64",
        "distro": "ubuntu",
        "home": "/home/dev",
        "shell": "/bin/bash",
        "is_root": False,
        "has_sudo": False,
        "disk_free_bytes": None,
        "supported": True,
    }
    return SSHProbe(**{**fields, **overrides})


def _dial_answering(found):
    """A probe answering as the machine does, the folder asked about coming
    back as its disk spells it (here, as asked)."""
    from dataclasses import replace

    async def dial(*_args, root_dir=None, **_kwargs):
        return replace(found, root_dir=root_dir or "")

    return AsyncMock(side_effect=dial)


@pytest.mark.asyncio
async def test_an_ssh_create_where_ssh_is_not_offered_dials_nothing(
    client, computer, entitled
):
    """The probe connects to the address in the request, which a server that
    does not offer the kind has no business doing for anyone."""
    manager = _creating_manager(computer)
    dial = AsyncMock()
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch(f"{_SSH}.probe", dial),
        patch(f"{_SSH}.has_client_key", AsyncMock(return_value=True)),
    ):
        resp = await client.post("/api/v1/computers", json=_SSH_CREATE)

    assert resp.status_code == 400
    dial.assert_not_awaited()
    manager.create_computer_for_user.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_ssh_create_under_a_name_another_computer_has_dials_nothing(
    client, entitled, sandbox_config, names_free
):
    """Refused ahead of the probe, so a typed name never costs a dial to a
    machine, and in the shape the insert's own refusal answers."""
    from src.server.database.computer_names import ComputerNameTaken

    sandbox_config.offered_providers = ("ssh",)
    names_free.return_value = ComputerNameTaken("Research box", OTHER_COMPUTER_ID)
    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock()
    dial = AsyncMock()
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch(f"{_SSH}.probe", dial),
        patch(f"{_SSH}.has_client_key", AsyncMock(return_value=True)),
    ):
        resp = await client.post(
            "/api/v1/computers", json={**_SSH_CREATE, "name": "  research BOX "}
        )

    assert resp.status_code == 409
    assert resp.json()["detail"] == {
        "code": "name_taken",
        "message": 'You already have a computer named "Research box".',
        "name": "Research box",
        "computer_id": OTHER_COMPUTER_ID,
    }
    names_free.assert_awaited_once_with(USER, "research BOX")
    dial.assert_not_awaited()
    manager.create_computer_for_user.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_name_taken_while_the_probe_ran_is_refused_before_any_take_over(
    client, computer, entitled, sandbox_config, names_free, capacity_lock
):
    """A take-over stops the folder's old computer for good, so the name is
    asked again under the lock every rename holds, before the take-over runs."""
    from src.server.database.computer_names import ComputerNameTaken

    sandbox_config.offered_providers = ("ssh",)
    names_free.side_effect = [None, ComputerNameTaken("Research box", OTHER_COMPUTER_ID)]
    manager = _creating_manager({**computer, "kind": "ssh"})
    recheck = AsyncMock()
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch(f"{_SSH}.has_client_key", AsyncMock(return_value=True)),
        patch(f"{_SSH}.client_key", AsyncMock(return_value="private key")),
        patch(f"{_SSH}.probe", AsyncMock(return_value=_found())),
        patch(f"{_SSH}.get_computers_for_user", AsyncMock(return_value=[])),
        patch(f"{_SSH}.SSHCreatePlan.recheck", recheck),
    ):
        resp = await client.post(
            "/api/v1/computers", json={**_SSH_CREATE, "name": "Research box"}
        )

    assert resp.status_code == 409
    assert resp.json()["detail"]["code"] == "name_taken"
    assert names_free.await_count == 2
    assert capacity_lock == [USER]
    recheck.assert_not_awaited()
    manager.create_computer_for_user.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_rename_holds_the_lock_a_create_holds_to_its_insert(
    client, computer, capacity_lock
):
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=computer)),
        patch(
            "src.server.app.computers.db_rename_computer",
            AsyncMock(return_value={**computer, "name": "Lab"}),
        ),
        patch(
            "src.server.app.computers.count_live_workspaces_by_computer",
            AsyncMock(return_value={}),
        ),
    ):
        resp = await client.patch(f"/api/v1/computers/{COMPUTER_ID}", json={"name": "Lab"})

    assert resp.status_code == 200, resp.text
    assert capacity_lock == [USER]


@pytest.mark.asyncio
async def test_a_folder_taken_while_the_probe_ran_is_refused_under_the_lock(
    client, computer, entitled, sandbox_config, prepares
):
    """The probe is too slow to hold the lock, so the folder is checked again
    under it: two creates for one folder both pass the first check."""
    import contextlib

    sandbox_config.offered_providers = ("ssh",)
    manager = _creating_manager({**computer, "kind": "ssh"})
    sibling = {
        "kind": "ssh",
        "name": "first",
        "root_dir": "/home/dev/langalpha",
        "provider_config": {"host": "203.0.113.10", "port": 22, "host_key": _HOST_KEY},
    }
    held = []
    live = iter([[], [sibling]])

    async def _computers(user_id, *, include_deleted=False):
        return [] if include_deleted else next(live)

    @contextlib.asynccontextmanager
    async def _lock(user_id):
        held.append(user_id)
        yield

    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch(f"{_SSH}.has_client_key", AsyncMock(return_value=True)),
        patch(f"{_SSH}.client_key", AsyncMock(return_value="private key")),
        patch(f"{_SSH}.probe", _dial_answering(_found())),
        patch(f"{_SSH}.get_computers_for_user", _computers),
        patch("src.server.app.computers.computer_capacity_lock", _lock),
    ):
        resp = await client.post("/api/v1/computers", json=_SSH_CREATE)

    assert resp.status_code == 409
    assert '"first"' in resp.json()["detail"]
    # Taken with platform gating off too.
    assert held == [USER]
    manager.create_computer_for_user.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_ssh_create_without_a_folder_works_in_langalpha_in_the_home(
    client, computer, entitled, sandbox_config, prepares
):
    """Never the deployment's root: that sits beside the homes and needs sudo."""
    import contextlib

    @contextlib.asynccontextmanager
    async def _lock(user_id):
        yield

    sandbox_config.offered_providers = ("ssh",)
    manager = _creating_manager({**computer, "kind": "ssh"})
    probe = _dial_answering(_found())
    body = {**_SSH_CREATE, "ssh": {**_SSH_CREATE["ssh"], "root_dir": None}}
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch(f"{_SSH}.has_client_key", AsyncMock(return_value=True)),
        patch(f"{_SSH}.client_key", AsyncMock(return_value="private key")),
        patch(f"{_SSH}.probe", probe),
        patch(f"{_SSH}.get_computers_for_user", AsyncMock(return_value=[])),
        patch("src.server.app.computers.computer_capacity_lock", _lock),
        patch("src.server.services.computer_create.enforce_computer_limit", AsyncMock()),
    ):
        resp = await client.post("/api/v1/computers", json=body)

    assert resp.status_code == 201, resp.text
    # The folder is checked on the machine before the row exists.
    assert probe.await_args.kwargs["root_dir"] == "/home/dev/langalpha"
    kwargs = manager.create_computer_for_user.await_args.kwargs
    assert kwargs["root_dir"] == "/home/dev/langalpha"


@pytest.mark.asyncio
@pytest.mark.parametrize(("helper", "os"), [(True, "Darwin"), (False, "Linux")])
async def test_an_ssh_computer_keeps_the_helper_and_system_its_probe_found(
    client, computer, entitled, sandbox_config, prepares, helper, os
):
    """Only the probe can say so: the request never carries them."""
    import contextlib

    @contextlib.asynccontextmanager
    async def _lock(user_id):
        yield

    sandbox_config.offered_providers = ("ssh",)
    manager = _creating_manager({**computer, "kind": "ssh"})
    body = {**_SSH_CREATE, "ssh": {**_SSH_CREATE["ssh"], "helper": not helper}}
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch(f"{_SSH}.has_client_key", AsyncMock(return_value=True)),
        patch(f"{_SSH}.client_key", AsyncMock(return_value="private key")),
        patch(f"{_SSH}.probe", AsyncMock(return_value=_found(helper=helper, os=os))),
        patch(f"{_SSH}.get_computers_for_user", AsyncMock(return_value=[])),
        patch("src.server.app.computers.computer_capacity_lock", _lock),
        patch("src.server.services.computer_create.enforce_computer_limit", AsyncMock()),
    ):
        resp = await client.post("/api/v1/computers", json=body)

    assert resp.status_code == 201, resp.text
    kwargs = manager.create_computer_for_user.await_args.kwargs
    assert kwargs["provider_config"]["helper"] is helper
    assert kwargs["provider_config"]["os"] == os


@pytest.mark.asyncio
async def test_an_ssh_computer_is_created_outside_the_plan_caps_and_may_skip_backups(
    client, computer, sandbox_config, prepares
):
    """Its owner brings and pays for the machine, so neither the computer cap
    nor the tier gate counts it, and only such a machine may start with its
    file backups off."""
    import contextlib

    from fastapi import HTTPException

    @contextlib.asynccontextmanager
    async def _lock(user_id):
        yield

    sandbox_config.offered_providers = ("ssh",)
    manager = _creating_manager({**computer, "kind": "ssh", "files_backup": False})
    capped = AsyncMock(side_effect=HTTPException(429, detail="Limit reached"))
    tier = AsyncMock(side_effect=HTTPException(403, detail="Requires scope"))
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch(f"{_SSH}.has_client_key", AsyncMock(return_value=True)),
        patch(f"{_SSH}.client_key", AsyncMock(return_value="private key")),
        patch(f"{_SSH}.probe", AsyncMock(return_value=_found())),
        patch(f"{_SSH}.get_computers_for_user", AsyncMock(return_value=[])),
        patch("src.server.app.computers.computer_capacity_lock", _lock),
        patch("src.server.services.computer_create.enforce_computer_limit", capped),
        patch("src.server.services.computer_create.assert_spec_allowed", tier),
    ):
        resp = await client.post(
            "/api/v1/computers", json={**_SSH_CREATE, "files_backup": False}
        )

    assert resp.status_code == 201, resp.text
    assert resp.json()["files_backup"] is False
    assert manager.create_computer_for_user.await_args.kwargs["files_backup"] is False
    capped.assert_not_awaited()
    tier.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_ssh_create_at_the_limit_is_refused_before_dialing(
    client, computer, entitled, sandbox_config, ssh_computers_held
):
    sandbox_config.offered_providers = ("ssh",)
    sandbox_config.ssh.max_computers_per_user = 2
    ssh_computers_held.return_value = 2
    manager = _creating_manager({**computer, "kind": "ssh"})
    dial = AsyncMock()
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch(f"{_SSH}.probe", dial),
    ):
        resp = await client.post("/api/v1/computers", json=_SSH_CREATE)

    assert resp.status_code == 409
    assert resp.json()["detail"] == {
        "code": "ssh_computer_limit",
        "message": "You can have up to 2 SSH computers. Remove one to add another.",
        "limit": 2,
    }
    ssh_computers_held.assert_awaited_once_with(USER, "ssh")
    dial.assert_not_awaited()
    manager.create_computer_for_user.assert_not_awaited()


@pytest.mark.asyncio
async def test_two_creates_for_the_last_ssh_computer_add_one(
    client, computer, entitled, sandbox_config, prepares, ssh_computers_held
):
    """Both pass the count made before their probes; the count again under
    the lock, which the insert holds too, refuses the second."""
    import asyncio
    import contextlib

    sandbox_config.offered_providers = ("ssh",)
    sandbox_config.ssh.max_computers_per_user = 3
    held = [{"kind": "ssh"}, {"kind": "ssh"}]
    ssh_computers_held.side_effect = lambda *_args: len(held)
    lock = asyncio.Lock()

    @contextlib.asynccontextmanager
    async def _lock(user_id):
        async with lock:
            yield

    async def _insert(*_args, **kwargs):
        await asyncio.sleep(0)
        held.append({"kind": "ssh"})
        return {**computer, "kind": "ssh", "status": "stopped", "provider_ref": None}

    async def _probe(*_args, **_kwargs):
        # Both creates are past the first count before either inserts.
        await asyncio.sleep(0.01)
        return _found()

    manager = MagicMock()
    manager.create_computer_for_user = AsyncMock(side_effect=_insert)
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch(f"{_SSH}.has_client_key", AsyncMock(return_value=True)),
        patch(f"{_SSH}.client_key", AsyncMock(return_value="private key")),
        patch(f"{_SSH}.probe", _probe),
        patch(f"{_SSH}.get_computers_for_user", AsyncMock(return_value=[])),
        patch("src.server.app.computers.computer_capacity_lock", _lock),
    ):
        answers = await asyncio.gather(
            client.post("/api/v1/computers", json=_SSH_CREATE),
            client.post(
                "/api/v1/computers",
                json={
                    **_SSH_CREATE,
                    "ssh": {**_SSH_CREATE["ssh"], "root_dir": "/home/dev/other"},
                },
            ),
        )

    assert sorted(a.status_code for a in answers) == [201, 409]
    refused = next(a for a in answers if a.status_code == 409)
    assert refused.json()["detail"]["code"] == "ssh_computer_limit"
    assert manager.create_computer_for_user.await_count == 1
    assert len(held) == 3


@pytest.mark.asyncio
async def test_no_limit_counts_nothing(
    client, computer, entitled, sandbox_config, prepares, ssh_computers_held
):
    import contextlib

    @contextlib.asynccontextmanager
    async def _lock(user_id):
        yield

    sandbox_config.offered_providers = ("ssh",)
    sandbox_config.ssh.max_computers_per_user = 0
    manager = _creating_manager({**computer, "kind": "ssh"})
    with (
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch(f"{_SSH}.has_client_key", AsyncMock(return_value=True)),
        patch(f"{_SSH}.client_key", AsyncMock(return_value="private key")),
        patch(f"{_SSH}.probe", AsyncMock(return_value=_found())),
        patch(f"{_SSH}.get_computers_for_user", AsyncMock(return_value=[])),
        patch("src.server.app.computers.computer_capacity_lock", _lock),
    ):
        resp = await client.post("/api/v1/computers", json=_SSH_CREATE)

    assert resp.status_code == 201, resp.text
    ssh_computers_held.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_computer_the_server_rebuilds_is_never_created_without_backups(
    client, computer, entitled, prepares
):
    """Its folders are laid again from the backup whenever it is rebuilt.
    Refused before the row is written, so no such machine exists to go
    without one."""
    manager = _creating_manager(computer)
    with patch("src.server.app.computers._computer_manager", return_value=manager):
        resp = await client.post("/api/v1/computers", json={"files_backup": False})

    assert resp.status_code == 422
    assert resp.json()["detail"] == (
        "File backup can only be turned off on a computer you brought yourself."
    )
    manager.create_computer_for_user.assert_not_awaited()
    prepares.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["computer", "workspace"])
@pytest.mark.parametrize("wrapped", [False, True])
@pytest.mark.parametrize(
    ("code", "status"), [("auth_failed", 422), ("unreachable", 503)]
)
async def test_an_ssh_failure_answers_alike_however_it_was_wrapped(
    route, wrapped, code, status
):
    """A reconnect wraps what it cannot place as transient, and a foreground
    start must not answer 503 where a background one reports the refusal,
    nor a workspace's start other than its computer's."""
    from fastapi import HTTPException

    from harness.core.sandbox.providers.ssh_errors import SSHConnectError
    from harness.core.sandbox.runtime import SandboxTransientError
    from src.server.app.computers import _computer_action_errors
    from src.server.app.workspaces import _workspace_action_errors

    errors = (
        _computer_action_errors("start", COMPUTER_ID)
        if route == "computer"
        else _workspace_action_errors("start", WORKSPACE_ID)
    )
    cause = SSHConnectError(code, "dev@203.0.113.10 did not accept our key.")

    with pytest.raises(HTTPException) as caught:
        async with errors:
            if not wrapped:
                raise cause
            try:
                raise cause
            except SSHConnectError as e:
                raise SandboxTransientError(f"Could not reach sandbox x: {e}") from e

    assert caught.value.status_code == status


# ---------------------------------------------------------------------------
# Reads: list, get, ownership
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_list_computers_returns_the_callers_own(client, computer):
    with (
        patch(
            "src.server.app.computers.get_computers_for_user",
            AsyncMock(return_value=[computer]),
        ) as get_all,
        patch(
            "src.server.app.computers.count_live_workspaces_by_computer",
            AsyncMock(return_value={COMPUTER_ID: 3}),
        ) as counted,
    ):
        resp = await client.get("/api/v1/computers")

    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 1
    assert body["computers"][0]["computer_id"] == COMPUTER_ID
    assert body["computers"][0]["provider_ref"] == "sandbox-abc"
    # Stopping a machine takes every project on it down together, so the card
    # says how many before asking. One query for the whole list.
    assert body["computers"][0]["workspace_count"] == 3
    counted.assert_awaited_once_with([COMPUTER_ID])
    get_all.assert_awaited_once_with(USER)


@pytest.mark.asyncio
async def test_the_list_says_which_computer_is_kept_for_homes_stand_in(
    client, computer, stand_in_host
):
    """Its card says why an empty cloud computer stays."""
    stand_in_host.return_value = COMPUTER_ID
    with (
        patch(
            "src.server.app.computers.get_computers_for_user",
            AsyncMock(return_value=[computer]),
        ),
        patch(
            "src.server.app.computers.count_live_workspaces_by_computer",
            AsyncMock(return_value={}),
        ),
    ):
        resp = await client.get("/api/v1/computers")

    assert resp.json()["computers"][0]["stands_in_for_home"] is True
    stand_in_host.assert_awaited_once_with(USER)


@pytest.mark.asyncio
async def test_a_machine_with_no_live_project_counts_zero(client, computer):
    """A machine absent from the count is zero, not missing."""
    with (
        patch(
            "src.server.app.computers.get_computers_for_user",
            AsyncMock(return_value=[computer]),
        ),
        patch(
            "src.server.app.computers.count_live_workspaces_by_computer",
            AsyncMock(return_value={}),
        ),
    ):
        resp = await client.get("/api/v1/computers")

    assert resp.status_code == 200
    assert resp.json()["computers"][0]["workspace_count"] == 0


@pytest.mark.asyncio
async def test_get_computer_returns_the_row(client, computer):
    with (
        patch(
            "src.server.app.computers.get_computer", AsyncMock(return_value=computer)
        ),
        patch(
            "src.server.app.computers.count_live_workspaces_by_computer",
            AsyncMock(return_value={COMPUTER_ID: 2}),
        ),
    ):
        resp = await client.get(f"/api/v1/computers/{COMPUTER_ID}")

    assert resp.status_code == 200
    body = resp.json()
    assert body["kind"] == "daytona"
    assert body["root_dir"] == "/home/workspace"
    assert body["is_primary"] is True
    assert body["workspace_count"] == 2


@pytest.mark.asyncio
async def test_get_computer_not_found(client):
    with patch("src.server.app.computers.get_computer", AsyncMock(return_value=None)):
        resp = await client.get(f"/api/v1/computers/{COMPUTER_ID}")

    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_get_computer_forbidden_for_another_user(client, sample_computer_dict):
    foreign = sample_computer_dict(computer_id=COMPUTER_ID, user_id=OTHER_USER)
    with patch(
        "src.server.app.computers.get_computer", AsyncMock(return_value=foreign)
    ):
        resp = await client.get(f"/api/v1/computers/{COMPUTER_ID}")

    assert resp.status_code == 403


@pytest.mark.asyncio
async def test_provider_ref_is_withheld_from_a_non_owner(sample_computer_dict):
    """The vendor id addresses a real billed machine, so it never leaves the row
    for a caller who does not own it. Asserted on the serializer because every
    route 403s first: this is the guard for a future shared-computer reader."""
    from src.server.app.computers import computer_to_response

    row = sample_computer_dict(provider_ref="sandbox-secret")
    assert computer_to_response(row, owner=True).provider_ref == "sandbox-secret"
    assert computer_to_response(row, owner=False).provider_ref is None


def _shared_computer(sample_computer_dict, **overrides):
    """A shared workspace's computer: its row is the holder's, and the
    caller reaches it as one of the workspace's members."""
    return sample_computer_dict(
        computer_id=COMPUTER_ID,
        user_id="shared-0000",
        provider_ref="sandbox-secret",
        config={"cli_slots": 2},
        **overrides,
    )


@pytest.mark.asyncio
async def test_a_member_reads_a_shared_computer_without_its_ref_or_config(
    client, sample_computer_dict
):
    shared = _shared_computer(sample_computer_dict)
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=shared)),
        patch("src.server.app.computers.computer_access", AsyncMock()),
        patch(
            "src.server.app.computers.count_live_workspaces_by_computer",
            AsyncMock(return_value={COMPUTER_ID: 1}),
        ),
    ):
        resp = await client.get(f"/api/v1/computers/{COMPUTER_ID}")

    assert resp.status_code == 200
    body = resp.json()
    assert body["provider_ref"] is None
    assert body["config"] is None
    assert body["workspace_count"] == 1


@pytest.mark.asyncio
async def test_a_member_reads_a_shared_computers_session_without_its_refs(
    client, sample_computer_dict, mock_computer_manager
):
    shared = _shared_computer(sample_computer_dict, status="running")
    session = MagicMock()
    session.sandbox.sandbox_id = "sandbox-live"
    session.sandbox.runtime = MagicMock()
    mock_computer_manager.cached_session_for_computer = MagicMock(return_value=session)
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=shared)),
        patch("src.server.app.computers.computer_access", AsyncMock()),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.get(f"/api/v1/computers/{COMPUTER_ID}/session")

    assert resp.status_code == 200
    body = resp.json()
    assert body["ready"] is True
    assert body["provider_ref"] is None
    assert body["session_provider_ref"] is None


@pytest.mark.asyncio
async def test_an_unobserved_layout_is_null_not_version_zero(sample_computer_dict):
    """046 backfills the column at 0 and only an asset sync replaces it, so a
    reader that renders 0 as a version is reporting a layout nothing observed."""
    from src.server.app.computers import computer_to_response

    assert computer_to_response(sample_computer_dict()).layout_version == 3
    assert (
        computer_to_response(sample_computer_dict(layout_version=0)).layout_version
        is None
    )


# ---------------------------------------------------------------------------
# Session info
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_session_reports_the_row_without_resolving_when_not_running(
    client, sample_computer_dict, mock_computer_manager
):
    """A GET must never provision a machine, so a stopped computer is answered
    from Postgres alone."""
    stopped = sample_computer_dict(computer_id=COMPUTER_ID, status="stopped")
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=stopped)),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.get(f"/api/v1/computers/{COMPUTER_ID}/session")

    assert resp.status_code == 200
    assert resp.json() == {
        "computer_id": COMPUTER_ID,
        "status": "stopped",
        "provider_ref": "sandbox-abc",
        "ready": False,
        "session_provider_ref": None,
    }
    mock_computer_manager.get_session_for_computer.assert_not_awaited()


@pytest.mark.asyncio
async def test_session_reports_what_this_worker_holds(
    client, computer, mock_computer_manager
):
    session = MagicMock()
    session.sandbox.sandbox_id = "sandbox-live"
    session.sandbox.runtime = MagicMock()
    mock_computer_manager.cached_session_for_computer = MagicMock(return_value=session)

    with (
        patch(
            "src.server.app.computers.get_computer", AsyncMock(return_value=computer)
        ),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.get(f"/api/v1/computers/{COMPUTER_ID}/session")

    assert resp.status_code == 200
    body = resp.json()
    assert body["ready"] is True
    assert body["session_provider_ref"] == "sandbox-live"
    mock_computer_manager.cached_session_for_computer.assert_called_once_with(computer)
    mock_computer_manager.get_session_for_computer.assert_not_awaited()


@pytest.mark.asyncio
async def test_session_degrades_when_this_worker_has_no_cached_session(
    client, computer, mock_computer_manager
):
    mock_computer_manager.cached_session_for_computer = MagicMock(return_value=None)
    with (
        patch(
            "src.server.app.computers.get_computer", AsyncMock(return_value=computer)
        ),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.get(f"/api/v1/computers/{COMPUTER_ID}/session")

    assert resp.status_code == 200
    assert resp.json()["ready"] is False
    assert resp.json()["status"] == "running"
    mock_computer_manager.get_session_for_computer.assert_not_awaited()


# ---------------------------------------------------------------------------
# Status events (SSE)
# ---------------------------------------------------------------------------


def _parse_sse(raw: str) -> list[tuple[str, str]]:
    """(event, data) pairs from one SSE chunk; comments and blanks ignored."""
    name, data = "", ""
    for line in raw.split("\n"):
        if line.startswith("event:"):
            name = line[6:].strip()
        elif line.startswith("data:"):
            data = line[5:].strip()
    return [(name, data)] if name else []


async def _collect_sse_events(client, url, *, want_events: int, timeout: float = 2.0):
    """Open an SSE stream and collect up to `want_events` events, then close."""
    import asyncio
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
                            events.append((name, _json.loads(data)))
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
@pytest.mark.parametrize("late_error", [False, True])
async def test_computer_events_streams_the_transition(client, sample_computer_dict, late_error):
    """The frozen frame: {computer_id, status}. The subject is the machine, so a
    client watching one no longer has to pick a project to watch it through."""
    from contextlib import asynccontextmanager

    starting = sample_computer_dict(computer_id=COMPUTER_ID, status="starting")
    running = {**starting, "status": "running"}
    current = starting
    subscribed: list[str] = []

    async def fake_get(computer_id):
        return current

    @asynccontextmanager
    async def fake_subscribe(computer_id):
        subscribed.append(computer_id)

        async def wait(timeout):
            nonlocal current, late_error
            if late_error:
                # The retry has claimed the row before the old error arrives.
                late_error = False
                return ("message", {"computer_id": computer_id, "status": "error", "error": "previous start"})
            current = running
            return ("message", {"computer_id": computer_id, "status": "running"})

        yield wait

    with (
        patch(
            "src.server.app.computers.get_computer", new=AsyncMock(side_effect=fake_get)
        ),
        patch(
            "src.server.app.computers.subscribe_to_computer_status",
            new=fake_subscribe,
        ),
    ):
        events = await _collect_sse_events(
            client, f"/api/v1/computers/{COMPUTER_ID}/events", want_events=2
        )

    assert subscribed == [COMPUTER_ID]
    payloads = [e[1] for e in events if e[0] == "status"]
    assert payloads == [
        {"computer_id": COMPUTER_ID, "status": "starting"},
        {"computer_id": COMPUTER_ID, "status": "running"},
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("same_claim", [True, False])
async def test_failed_release_rechecks_the_claim_after_a_read_outage(same_claim):
    from src.server.app import status_stream
    from src.server.services import computer_start

    async def fail(cid, *, on_start_claimed):
        on_start_claimed("first")
        raise RuntimeError("provider failed")

    row = {"status": "starting"}
    with (
        patch.object(computer_start, "get_computer", AsyncMock(return_value=row)),
        patch.object(computer_start, "owns_start_claim", AsyncMock(return_value=True)),
        patch.object(
            computer_start, "publish_computer_status_change", AsyncMock()
        ) as publish,
        pytest.raises(RuntimeError, match="provider failed"),
    ):
        await computer_start.schedule(SimpleNamespace(start_computer=fail), COMPUTER_ID)

    hint = publish.await_args.kwargs["extra"]
    assert hint["start_claim_id"] == "first"
    reads = AsyncMock(
        side_effect=["starting", OSError("connection lost"), "starting", "running"]
    )

    @contextlib.asynccontextmanager
    async def subscribe():
        yield AsyncMock(
            side_effect=[
                ("message", dict(hint, computer_id=COMPUTER_ID, status="error")),
                ("message", {"status": "running"}),
            ]
        )

    with patch.object(
        status_stream, "owns_start_claim", AsyncMock(return_value=same_claim)
    ) as check:
        events = [
            frame
            async for frame in status_stream.status_event_stream(
                initial_status="starting",
                read_status=reads,
                subscribe=subscribe,
                frame=functools.partial(status_stream.sse_status_event, {}),
            )
        ]
    check.assert_awaited_once_with(COMPUTER_ID, "first")
    assert len(events) == 2
    assert "start_claim_id" not in events[1]
    if same_claim:
        assert hint["error"] in events[1]
    else:
        assert '"status": "running"' in events[1]


@pytest.mark.asyncio
async def test_computer_events_forwards_a_failed_start_with_its_reason(
    client, sample_computer_dict
):
    """A failed start hands its claim back. Even with the row stopped again,
    the stream must carry the reason from the failure notification."""
    from contextlib import asynccontextmanager

    stopped = sample_computer_dict(computer_id=COMPUTER_ID, status="stopped")

    @asynccontextmanager
    async def fake_subscribe(computer_id):
        sent = False

        async def wait(timeout):
            nonlocal sent
            if not sent:
                sent = True
                return (
                    "message",
                    {
                        "computer_id": computer_id,
                        "status": "error",
                        "error": "Unknown sandbox provider: 'nope'",
                    },
                )
            return ("timeout", None)

        yield wait

    with (
        patch(
            "src.server.app.computers.get_computer",
            new=AsyncMock(return_value=stopped),
        ),
        patch(
            "src.server.app.computers.subscribe_to_computer_status",
            new=fake_subscribe,
        ),
    ):
        events = await _collect_sse_events(
            client, f"/api/v1/computers/{COMPUTER_ID}/events", want_events=2
        )

    payloads = [e[1] for e in events if e[0] == "status"]
    assert payloads == [
        {"computer_id": COMPUTER_ID, "status": "stopped"},
        {
            "computer_id": COMPUTER_ID,
            "status": "error",
            "error": "Unknown sandbox provider: 'nope'",
        },
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("hint", [
    {"sandbox_state": "archived"},
    {"runtime_progress": {"phase": "downloading", "downloaded": 3, "total": 10, "reused": 2}},
])
async def test_computer_events_forwards_start_hints(
    client, sample_computer_dict, hint
):
    """A start hint is emitted without a DB re-read and carries the
    payload's own status, the same contract the workspace stream has."""
    from contextlib import asynccontextmanager

    starting = sample_computer_dict(computer_id=COMPUTER_ID, status="starting")
    running = {**starting, "status": "running"}
    # initial read, post-subscribe read; the archived refinement does NOT
    # re-read; the running transition re-reads.
    rows = iter([starting, starting, running])

    @asynccontextmanager
    async def fake_subscribe(computer_id):
        msgs = iter(
            [
                {
                    "computer_id": computer_id,
                    "status": "starting",
                    **hint,
                },
                {"computer_id": computer_id, "status": "running"},
            ]
        )

        async def wait(timeout):
            payload = next(msgs, None)
            return ("message", payload) if payload else ("timeout", None)

        yield wait

    with (
        patch(
            "src.server.app.computers.get_computer",
            new=AsyncMock(side_effect=lambda _cid: next(rows, running)),
        ),
        patch(
            "src.server.app.computers.subscribe_to_computer_status",
            new=fake_subscribe,
        ),
    ):
        events = await _collect_sse_events(
            client, f"/api/v1/computers/{COMPUTER_ID}/events", want_events=3
        )

    assert events[1][1] == {
        "computer_id": COMPUTER_ID,
        "status": "starting",
        **hint,
    }
    assert events[2][1] == {"computer_id": COMPUTER_ID, "status": "running"}


@pytest.mark.asyncio
async def test_computer_events_closes_on_a_terminal_initial_status(
    client, sample_computer_dict
):
    running = sample_computer_dict(computer_id=COMPUTER_ID, status="running")
    with patch(
        "src.server.app.computers.get_computer", new=AsyncMock(return_value=running)
    ):
        events = await _collect_sse_events(
            client,
            f"/api/v1/computers/{COMPUTER_ID}/events",
            want_events=1,
            timeout=1.0,
        )

    assert events == [("status", {"computer_id": COMPUTER_ID, "status": "running"})]


@pytest.mark.asyncio
async def test_computer_events_polls_when_pubsub_is_unavailable(
    client, sample_computer_dict
):
    """Redis down degrades to a DB poll, never to a dead stream: the route must
    still report the transition."""
    from contextlib import asynccontextmanager

    import src.server.app.status_stream as status_stream

    stopped = sample_computer_dict(computer_id=COMPUTER_ID, status="stopped")
    running = {**stopped, "status": "running"}
    rows = iter([stopped, running])

    @asynccontextmanager
    async def no_subscription(computer_id):
        yield None

    with (
        patch(
            "src.server.app.computers.get_computer",
            new=AsyncMock(side_effect=lambda _cid: next(rows, running)),
        ),
        patch(
            "src.server.app.computers.subscribe_to_computer_status",
            new=no_subscription,
        ),
        patch.object(status_stream, "EVENTS_KEEPALIVE_S", 0.01),
    ):
        events = await _collect_sse_events(
            client, f"/api/v1/computers/{COMPUTER_ID}/events", want_events=2
        )

    assert [e[1]["status"] for e in events if e[0] == "status"] == [
        "stopped",
        "running",
    ]


@pytest.mark.asyncio
async def test_computer_events_forbidden_for_another_user(client, sample_computer_dict):
    foreign = sample_computer_dict(computer_id=COMPUTER_ID, user_id=OTHER_USER)
    with patch(
        "src.server.app.computers.get_computer", new=AsyncMock(return_value=foreign)
    ):
        resp = await client.get(f"/api/v1/computers/{COMPUTER_ID}/events")

    assert resp.status_code == 403


@pytest.mark.asyncio
async def test_computer_events_not_found(client):
    with patch(
        "src.server.app.computers.get_computer", new=AsyncMock(return_value=None)
    ):
        resp = await client.get(f"/api/v1/computers/{COMPUTER_ID}/events")

    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# Lifecycle
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_start_from_stopped(client, sample_computer_dict, mock_computer_manager):
    stopped = sample_computer_dict(computer_id=COMPUTER_ID, status="stopped")
    running = sample_computer_dict(computer_id=COMPUTER_ID, status="running")
    mock_computer_manager.start_computer.return_value = running
    with (
        patch(
            "src.server.app.computers.get_computer",
            AsyncMock(return_value=stopped),
        ),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/start")

    assert resp.status_code == 200
    assert resp.json()["status"] == "running"
    mock_computer_manager.start_computer.assert_awaited_once_with(COMPUTER_ID)


@pytest.mark.asyncio
async def test_start_is_a_no_op_when_already_running(
    client, computer, mock_computer_manager
):
    with (
        patch(
            "src.server.app.computers.get_computer", AsyncMock(return_value=computer)
        ),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/start")

    assert resp.status_code == 200
    assert resp.json()["status"] == "running"
    mock_computer_manager.start_computer.assert_not_awaited()


@pytest.mark.asyncio
async def test_blocking_start_joins_an_existing_start(
    client, sample_computer_dict, mock_computer_manager
):
    starting = sample_computer_dict(computer_id=COMPUTER_ID, status="starting")
    running = sample_computer_dict(computer_id=COMPUTER_ID, status="running")
    mock_computer_manager.start_computer.return_value = running
    with (
        patch(
            "src.server.app.computers.get_computer",
            AsyncMock(return_value=starting),
        ),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/start")

    assert resp.status_code == 200
    assert resp.json()["status"] == "running"
    mock_computer_manager.start_computer.assert_awaited_once_with(COMPUTER_ID)


@pytest.mark.asyncio
async def test_start_rejects_a_state_it_cannot_start_from(
    client, sample_computer_dict, mock_computer_manager
):
    stopping = sample_computer_dict(computer_id=COMPUTER_ID, status="stopping")
    with (
        patch(
            "src.server.app.computers.get_computer", AsyncMock(return_value=stopping)
        ),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/start")

    assert resp.status_code == 400
    mock_computer_manager.start_computer.assert_not_awaited()


@pytest.mark.asyncio
async def test_start_repairs_an_abandoned_stopping_computer(
    client, sample_computer_dict, mock_computer_manager
):
    stopping = sample_computer_dict(computer_id=COMPUTER_ID, status="stopping")
    stopped = {**stopping, "status": "stopped"}
    running = {**stopping, "status": "running"}
    mock_computer_manager.reconcile_stopping_computer.return_value = stopped
    mock_computer_manager.start_computer.return_value = running
    with (
        patch(
            "src.server.app.computers.get_computer",
            AsyncMock(side_effect=[stopping, stopped]),
        ),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        response = await client.post(f"/api/v1/computers/{COMPUTER_ID}/start")

    assert response.status_code == 200
    mock_computer_manager.reconcile_stopping_computer.assert_awaited_once_with(
        COMPUTER_ID
    )
    mock_computer_manager.start_computer.assert_awaited_once_with(COMPUTER_ID)


@pytest.mark.asyncio
async def test_lazy_start_returns_202_and_schedules(
    client, sample_computer_dict, mock_computer_manager
):
    import asyncio

    stopped = sample_computer_dict(computer_id=COMPUTER_ID, status="stopped")
    async def start(_id, *, on_start_claimed):
        stopped['status'] = 'starting'
        on_start_claimed()
    mock_computer_manager.start_computer.side_effect = start
    with (
        patch("src.server.services.computer_start.get_computer", AsyncMock(return_value=stopped)),
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=stopped)),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/start?lazy=true")
        assert resp.status_code == 202
        assert resp.json()["status"] == "starting"
        # The background task holds a strong ref until it finishes; let it run.
        await asyncio.sleep(0)

    mock_computer_manager.start_computer.assert_awaited_once_with(COMPUTER_ID, on_start_claimed=ANY)


@pytest.mark.asyncio
async def test_deduplicated_lazy_waiters_acknowledge_before_provisioning_finishes(
    client, sample_computer_dict, mock_computer_manager
):
    import asyncio

    from src.server.app import computers

    row = sample_computer_dict(computer_id=COMPUTER_ID, status="creating")
    before_claim = asyncio.Event()
    release_claim = asyncio.Event()
    release_provision = asyncio.Event()
    scheduled_twice = asyncio.Event()
    schedules = 0
    schedule = computers.computer_start.schedule

    def tracked_schedule(*args, **kwargs):
        nonlocal schedules
        schedules += 1
        if schedules == 2:
            scheduled_twice.set()
        return schedule(*args, **kwargs)

    async def start(_id, *, on_start_claimed):
        before_claim.set()
        await release_claim.wait()
        row["status"] = "starting"
        on_start_claimed()
        await release_provision.wait()

    mock_computer_manager.start_computer.side_effect = start
    with (
        patch("src.server.services.computer_start.get_computer", AsyncMock(return_value=row)),
        patch.object(computers, "get_computer", AsyncMock(return_value=row)),
        patch.object(computers, "_computer_manager", return_value=mock_computer_manager),
        patch.object(computers.computer_start, "schedule", tracked_schedule),
    ):
        requests = []
        try:
            requests.append(asyncio.create_task(client.post(
                f"/api/v1/computers/{COMPUTER_ID}/start?lazy=true"
            )))
            await asyncio.wait_for(before_claim.wait(), 1)
            requests.append(asyncio.create_task(client.post(
                f"/api/v1/computers/{COMPUTER_ID}/start?lazy=true"
            )))
            await asyncio.wait_for(scheduled_twice.wait(), 1)
            release_claim.set()
            responses = await asyncio.wait_for(asyncio.gather(*requests), 1)
            assert [r.status_code for r in responses] == [202, 202]
            assert all(r.json()["status"] == "starting" for r in responses)
            assert not release_provision.is_set()
            mock_computer_manager.start_computer.assert_awaited_once()
        finally:
            release_claim.set()
            release_provision.set()
            await asyncio.gather(*requests, return_exceptions=True)
            await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_stop(client, computer, sample_computer_dict, mock_computer_manager):
    stopped = sample_computer_dict(computer_id=COMPUTER_ID, status="stopped")
    mock_computer_manager.stop_computer.return_value = stopped
    with (
        patch(
            "src.server.app.computers.get_computer", AsyncMock(return_value=computer)
        ) as read,
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/stop")

    assert resp.status_code == 200
    assert resp.json()["status"] == "stopped"
    mock_computer_manager.stop_computer.assert_awaited_once_with(COMPUTER_ID)
    # One read for ownership; the settled row comes from the transition itself.
    assert read.await_count == 1


@pytest.mark.asyncio
async def test_archive(client, sample_computer_dict, mock_computer_manager):
    stopped = sample_computer_dict(computer_id=COMPUTER_ID, status="stopped")
    mock_computer_manager.archive_computer.return_value = stopped
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=stopped)),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/archive")

    assert resp.status_code == 200
    mock_computer_manager.archive_computer.assert_awaited_once_with(COMPUTER_ID)


@pytest.mark.asyncio
async def test_stop_forbidden_for_another_user(
    client, sample_computer_dict, mock_computer_manager
):
    foreign = sample_computer_dict(computer_id=COMPUTER_ID, user_id=OTHER_USER)
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=foreign)),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/stop")

    assert resp.status_code == 403
    mock_computer_manager.stop_computer.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("action", "status"), [("start", "stopped"), ("stop", "running")]
)
async def test_an_own_machine_is_not_started_or_stopped_by_asking(
    client, sample_computer_dict, mock_computer_manager, action, status
):
    """Its connection decides its status, so the buttons have nothing to do."""
    own = sample_computer_dict(computer_id=COMPUTER_ID, kind="ssh", status=status)
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=own)),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/{action}?lazy=true")

    assert resp.status_code == 409
    assert resp.json()["detail"]["code"] == "own_machine"
    mock_computer_manager.start_computer.assert_not_awaited()
    mock_computer_manager.stop_computer.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(("code", "tried"), [
    ("install_failed", True), ("runtime_unavailable", True), ("start_failed", True),
    ("not_connected", False), ("auth_failed", False), ("use_refused", False),
])
async def test_an_own_machine_whose_start_failed_there_may_be_tried_again(
    client, sample_computer_dict, mock_computer_manager, code, tried
):
    own = sample_computer_dict(
        computer_id=COMPUTER_ID, kind="ssh", status="stopped",
        start_failure={"code": code, "message": "No."},
    )
    schedule = AsyncMock(return_value="starting")
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=own)),
        patch("src.server.app.computers._computer_manager", return_value=mock_computer_manager),
        patch("src.server.app.computers._schedule_claimed_start", schedule),
    ):
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/start?lazy=true")

    assert resp.status_code == (202 if tried else 409)
    assert schedule.await_count == int(tried)


# ---------------------------------------------------------------------------
# Remove: an empty computer other than the primary, sandbox and all
# ---------------------------------------------------------------------------


def _removing(row, manager):
    # A bare mock would answer a truthy refusal; no code means nothing holds it.
    manager.removal_refusal = AsyncMock(return_value=None)
    # The removal itself runs as the manager runs it, over the mocked steps.
    from src.server.services.workspace_manager import WorkspaceManager

    manager.remove_computer_for_owner = functools.partial(
        WorkspaceManager.remove_computer_for_owner, manager
    )
    manager.config = MagicMock()
    return (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=row)),
        patch("src.server.app.computers._computer_manager", return_value=manager),
    )


@pytest.mark.asyncio
async def test_remove_of_a_hosted_computer_has_no_key_to_report(
    client, computer, mock_computer_manager
):
    leave = AsyncMock()
    get_row, get_manager = _removing(computer, mock_computer_manager)
    with get_row, get_manager, patch("src.server.services.ssh_removal.leave_machine", leave):
        resp = await client.delete(f"/api/v1/computers/{COMPUTER_ID}")

    assert resp.status_code == 200
    assert resp.json() == {
        "key": None,
        "files": None,
        "token": None,
        "workspaces_deleted": [],
        "move_id": None,
    }
    # Naming none, the computer must be empty: nothing on it is deleted.
    mock_computer_manager.remove_computer_with_workspaces.assert_awaited_once_with(
        COMPUTER_ID, [], delete_files=False, go_ahead=None
    )
    leave.assert_not_awaited()


@pytest.mark.asyncio
async def test_remove_naming_workspaces_deletes_those_first(
    client, computer, mock_computer_manager
):
    # One named but moved off meanwhile is skipped, and the client must not
    # forget it: the answer names only the ones that went.
    mock_computer_manager.remove_computer_with_workspaces.return_value = ["ws-a"]
    get_row, get_manager = _removing(computer, mock_computer_manager)
    with get_row, get_manager:
        resp = await client.request(
            "DELETE",
            f"/api/v1/computers/{COMPUTER_ID}",
            json={"delete_workspaces": ["ws-a", "ws-b"]},
        )

    assert resp.status_code == 200
    assert resp.json()["workspaces_deleted"] == ["ws-a"]
    mock_computer_manager.remove_computer_with_workspaces.assert_awaited_once_with(
        COMPUTER_ID, ["ws-a", "ws-b"], delete_files=False, go_ahead=None
    )


@pytest.mark.asyncio
async def test_remove_joins_the_workspaces_an_older_client_names_in_the_query(
    client, computer, mock_computer_manager
):
    get_row, get_manager = _removing(computer, mock_computer_manager)
    with get_row, get_manager:
        resp = await client.request(
            "DELETE",
            f"/api/v1/computers/{COMPUTER_ID}",
            params=[("delete_workspaces", "ws-a"), ("delete_workspaces", "ws-b")],
            json={"delete_workspaces": ["ws-b", "ws-c"]},
        )

    assert resp.status_code == 200
    mock_computer_manager.remove_computer_with_workspaces.assert_awaited_once_with(
        COMPUTER_ID, ["ws-a", "ws-b", "ws-c"], delete_files=False, go_ahead=None
    )


def _ssh_row(computer, *, tunnel=""):
    return {
        **computer,
        "kind": "ssh",
        "provider_config": {
            "host": "203.0.113.10",
            "port": 22,
            "username": "dev",
            "host_key": _HOST_KEY,
            "key_owner": USER,
            "tunnel": tunnel,
        },
    }


@pytest.mark.asyncio
async def test_remove_asked_to_delete_files_passes_it_on_and_reports_them(
    client, computer, mock_computer_manager
):
    from src.server.models.computer import ComputerFilesRemoval
    from src.server.services.ssh_removal import MachineLeft

    files = ComputerFilesRemoval(outcome="deleted", runtime_kept=True)
    leave = AsyncMock(return_value=MachineLeft(key=None, tunnel_released=False, files=files))
    get_row, get_manager = _removing(_ssh_row(computer), mock_computer_manager)
    with get_row, get_manager, patch("src.server.services.ssh_removal.leave_machine", leave):
        resp = await client.delete(
            f"/api/v1/computers/{COMPUTER_ID}",
            params=[("delete_workspaces", "ws-a"), ("delete_files", "true")],
        )

    assert resp.status_code == 200
    assert resp.json()["files"] == files.model_dump()
    mock_computer_manager.remove_computer_with_workspaces.assert_awaited_once_with(
        COMPUTER_ID, ["ws-a"], delete_files=True, go_ahead=None
    )
    assert leave.await_args.kwargs["delete_files"] is True


@pytest.mark.asyncio
async def test_remove_reports_a_claude_code_token_left_on_the_machine(
    client, computer, mock_computer_manager
):
    from src.server.models.computer import ComputerTokenRemoval
    from src.server.services.ssh_removal import MachineLeft

    token = ComputerTokenRemoval(
        outcome="unreached", path=f"~/.config/langalpha/claude-code/{COMPUTER_ID}"
    )
    leave = AsyncMock(
        return_value=MachineLeft(key=None, tunnel_released=False, token=token)
    )
    get_row, get_manager = _removing(_ssh_row(computer), mock_computer_manager)
    with get_row, get_manager, patch("src.server.services.ssh_removal.leave_machine", leave):
        resp = await client.delete(f"/api/v1/computers/{COMPUTER_ID}")

    assert resp.status_code == 200
    assert resp.json()["token"] == token.model_dump()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("query", "remove_key"), [("", True), ("?remove_key=false", False)]
)
async def test_remove_of_an_ssh_computer_reports_its_key_after_the_delete(
    client, computer, mock_computer_manager, query, remove_key
):
    from src.server.models.computer import ComputerKeyRemoval
    from src.server.services.ssh_removal import MachineLeft

    events = []
    mock_computer_manager.remove_computer_with_workspaces.side_effect = (
        lambda *_, **__: events.append("delete") or []
    )
    key = ComputerKeyRemoval(
        outcome="removed", fingerprint="SHA256:abc/def+", comment="langalpha"
    )

    async def _leave(user_id, row, *, settings, remove_key, delete_files):
        events.append(("leave", user_id, row["computer_id"], remove_key, delete_files))
        return MachineLeft(key=key if remove_key else None, tunnel_released=False)

    row = _ssh_row(computer)
    get_row, get_manager = _removing(row, mock_computer_manager)
    with get_row, get_manager, patch("src.server.services.ssh_removal.leave_machine", _leave):
        resp = await client.delete(f"/api/v1/computers/{COMPUTER_ID}{query}")

    assert resp.status_code == 200
    assert resp.json()["key"] == (key.model_dump() if remove_key else None)
    assert events == ["delete", ("leave", USER, COMPUTER_ID, remove_key, False)]


@pytest.mark.asyncio
@pytest.mark.parametrize("released", [True, False])
async def test_a_tunnel_not_released_on_the_deletes_connection_is_released_later(
    client, computer, mock_computer_manager, released
):
    from src.server.services.ssh_removal import MachineLeft

    schedule = MagicMock()
    leave = AsyncMock(return_value=MachineLeft(key=None, tunnel_released=released))
    row = _ssh_row(computer, tunnel="t-1")
    get_row, get_manager = _removing(row, mock_computer_manager)
    with (
        get_row,
        get_manager,
        patch("src.server.services.ssh_removal.leave_machine", leave),
        patch("src.server.services.background_starts.schedule_start", schedule),
    ):
        resp = await client.delete(f"/api/v1/computers/{COMPUTER_ID}")

    assert resp.status_code == 200
    assert schedule.called is not released
    if not released:
        assert schedule.call_args.args[0] == f"tunnel-release:{COMPUTER_ID}"


@pytest.mark.asyncio
async def test_removing_the_primary_with_home_to_moves_home_first_and_answers_202(
    client, computer, mock_computer_manager
):
    """The owner's checks run with Home leaving, then Home's move; the
    computer goes once the move commits, not in this request."""
    move = {"move_id": "44444444-4444-4444-8444-444444444444"}
    mock_computer_manager.move_then_remove = AsyncMock(return_value=move)
    get_row, get_manager = _removing(computer, mock_computer_manager)
    with get_row, get_manager:
        resp = await client.request(
            "DELETE",
            f"/api/v1/computers/{COMPUTER_ID}",
            params={"home_to": OTHER_COMPUTER_ID, "delete_files": "true"},
            json={"delete_workspaces": ["ws-a"]},
        )

    assert resp.status_code == 202
    assert resp.json()["move_id"] == move["move_id"]
    assert mock_computer_manager.removal_refusal.await_args.kwargs["home_leaves"] is True
    mock_computer_manager.move_then_remove.assert_awaited_once_with(
        computer,
        RemovalPlan(
            home_to=OTHER_COMPUTER_ID, from_backup=True,
            delete_workspaces=["ws-a"], delete_files=True,
        ),
    )
    mock_computer_manager.remove_computer_with_workspaces.assert_not_awaited()


@pytest.mark.asyncio
async def test_removing_the_primary_whose_home_need_not_move_removes_it_now(
    client, computer, mock_computer_manager
):
    mock_computer_manager.move_then_remove = AsyncMock(return_value=None)
    get_row, get_manager = _removing(computer, mock_computer_manager)
    with get_row, get_manager:
        resp = await client.delete(
            f"/api/v1/computers/{COMPUTER_ID}", params={"home_to": OTHER_COMPUTER_ID}
        )

    assert resp.status_code == 200
    assert resp.json()["move_id"] is None
    mock_computer_manager.remove_computer_with_workspaces.assert_awaited_once_with(
        COMPUTER_ID, [], delete_files=False, go_ahead=None
    )


@pytest.mark.asyncio
async def test_removing_the_primary_is_refused_with_make_primary_s_codes(
    client, computer, mock_computer_manager
):
    from src.server.database.workspace_move import MoveRefused

    mock_computer_manager.move_then_remove = AsyncMock(
        side_effect=MoveRefused("not_backed_up")
    )
    get_row, get_manager = _removing(computer, mock_computer_manager)
    with get_row, get_manager:
        resp = await client.delete(
            f"/api/v1/computers/{COMPUTER_ID}", params={"home_to": OTHER_COMPUTER_ID}
        )

    assert resp.status_code == 409
    assert resp.json()["detail"]["code"] == "not_backed_up"
    mock_computer_manager.remove_computer_with_workspaces.assert_not_awaited()


_CHAT = {"thread_id": "55555555-5555-4555-8555-555555555555", "title": "Deep dive"}


@pytest.mark.asyncio
@pytest.mark.parametrize("running", [[_CHAT], []], ids=["running", "ended-since"])
async def test_a_removal_refused_for_running_work_names_the_chats(
    client, computer, mock_computer_manager, running
):
    from src.server.database.workspace_move import MoveRefused

    mock_computer_manager.move_then_remove = AsyncMock(side_effect=MoveRefused("turn_active"))
    get_row, get_manager = _removing(computer, mock_computer_manager)
    read = AsyncMock(return_value=running)
    stop = AsyncMock()
    with (
        get_row, get_manager,
        patch("src.server.app.computers.running_threads", read),
        patch("src.server.app.computers.stop_work_on_computer", stop),
    ):
        resp = await client.delete(
            f"/api/v1/computers/{COMPUTER_ID}", params={"home_to": OTHER_COMPUTER_ID}
        )

    assert resp.status_code == 409
    assert resp.json()["detail"]["code"] == "turn_active"
    assert resp.json()["detail"].get("running", []) == running
    stop.assert_not_awaited()


@pytest.mark.asyncio
async def test_stop_running_stops_the_work_before_home_moves(
    client, computer, mock_computer_manager
):
    order = []
    mock_computer_manager.move_then_remove = AsyncMock(
        side_effect=lambda *a, **k: order.append("move") or {"move_id": "m-1"}
    )
    get_row, get_manager = _removing(computer, mock_computer_manager)
    stop = AsyncMock(side_effect=lambda _id: order.append("stop"))
    with get_row, get_manager, patch("src.server.app.computers.stop_work_on_computer", stop):
        resp = await client.delete(
            f"/api/v1/computers/{COMPUTER_ID}",
            params={"home_to": OTHER_COMPUTER_ID, "stop_running": "true"},
        )

    assert resp.status_code == 202
    assert order == ["stop", "move"]
    stop.assert_awaited_once_with(COMPUTER_ID)
    assert mock_computer_manager.removal_refusal.await_args.kwargs["stopping_work"] is True


@pytest.mark.asyncio
async def test_stop_running_stops_nothing_when_something_else_refuses(
    client, computer, mock_computer_manager
):
    from src.server.contracts.computer_errors import Retirement

    get_row, get_manager = _removing(computer, mock_computer_manager)
    mock_computer_manager.removal_refusal = AsyncMock(return_value=Retirement.HAS_WORKSPACES)
    stop = AsyncMock()
    with get_row, get_manager, patch("src.server.app.computers.stop_work_on_computer", stop):
        resp = await client.delete(
            f"/api/v1/computers/{COMPUTER_ID}", params={"stop_running": "true"}
        )

    assert resp.status_code == 409
    stop.assert_not_awaited()


@pytest.mark.asyncio
async def test_only_the_app_stops_the_work_to_remove_a_computer(pat_client):
    stop = AsyncMock()
    with patch("src.server.app.computers.stop_work_on_computer", stop):
        resp = await pat_client.delete(
            f"/api/v1/computers/{COMPUTER_ID}", params={"stop_running": "true"}
        )

    assert resp.status_code == 403
    stop.assert_not_awaited()


@pytest.mark.asyncio
async def test_moving_its_workspaces_first_answers_202_and_deletes_none_of_them(
    client, computer, mock_computer_manager
):
    order = []
    mock_computer_manager.check_removal_moves = AsyncMock(
        side_effect=lambda *a: order.append("check")
    )
    mock_computer_manager.move_then_remove = AsyncMock(
        side_effect=lambda *a: order.append("move") or {"move_id": "m-1"}
    )
    get_row, get_manager = _removing(computer, mock_computer_manager)
    stop = AsyncMock(side_effect=lambda _id: order.append("stop"))
    with get_row, get_manager, patch("src.server.app.computers.stop_work_on_computer", stop):
        resp = await client.request(
            "DELETE",
            f"/api/v1/computers/{COMPUTER_ID}",
            params={"home_to": OTHER_COMPUTER_ID, "stop_running": "true"},
            # One in both lists is kept.
            json={
                "move": {"to": OTHER_COMPUTER_ID, "workspaces": ["ws-a", "ws-b"]},
                "delete_workspaces": ["ws-b", "ws-c"],
            },
        )

    assert resp.status_code == 202
    assert resp.json()["move_id"] == "m-1"
    assert order == ["check", "stop", "move"]
    assert set(mock_computer_manager.removal_refusal.await_args.args[1]) == {"ws-a", "ws-b", "ws-c"}
    mock_computer_manager.move_then_remove.assert_awaited_once_with(
        computer,
        RemovalPlan(
            move_to=OTHER_COMPUTER_ID, move_workspaces=["ws-a", "ws-b"],
            home_to=OTHER_COMPUTER_ID, delete_workspaces=["ws-c"],
        ),
    )
    mock_computer_manager.remove_computer_with_workspaces.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_move_sure_to_be_refused_stops_nothing(client, computer, mock_computer_manager):
    from src.server.database.workspace_move import MoveRefused

    mock_computer_manager.check_removal_moves = AsyncMock(
        side_effect=MoveRefused("target_unreachable", "Research")
    )
    mock_computer_manager.move_then_remove = AsyncMock()
    get_row, get_manager = _removing(computer, mock_computer_manager)
    stop = AsyncMock()
    with get_row, get_manager, patch("src.server.app.computers.stop_work_on_computer", stop):
        resp = await client.request(
            "DELETE",
            f"/api/v1/computers/{COMPUTER_ID}",
            params={"home_to": OTHER_COMPUTER_ID, "stop_running": "true"},
            json={"move": {"to": OTHER_COMPUTER_ID, "workspaces": ["ws-a"]}},
        )

    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert (detail["code"], detail["workspace_name"]) == ("target_unreachable", "Research")
    stop.assert_not_awaited()
    mock_computer_manager.move_then_remove.assert_not_awaited()


@pytest.mark.asyncio
async def test_only_the_app_moves_the_workspaces_to_remove_a_computer(pat_client):
    resp = await pat_client.request(
        "DELETE",
        f"/api/v1/computers/{COMPUTER_ID}",
        json={"move": {"to": OTHER_COMPUTER_ID, "workspaces": ["ws-a"]}},
    )
    assert resp.status_code == 403


@pytest.mark.asyncio
async def test_home_to_is_read_only_for_the_primary(
    client, sample_computer_dict, mock_computer_manager
):
    spare = sample_computer_dict(computer_id=COMPUTER_ID, is_primary=False)
    get_row, get_manager = _removing(spare, mock_computer_manager)
    with get_row, get_manager:
        resp = await client.delete(
            f"/api/v1/computers/{COMPUTER_ID}", params={"home_to": OTHER_COMPUTER_ID}
        )

    assert resp.status_code == 200
    assert mock_computer_manager.removal_refusal.await_args.kwargs["home_leaves"] is False
    mock_computer_manager.move_then_remove.assert_awaited_once_with(
        spare, RemovalPlan(from_backup=True)
    )


@pytest_asyncio.fixture
async def pat_client():
    """A client whose every request comes with a personal access token
    holding ``computer:write``, not an app session."""
    from src.server.app.computers import router
    from src.server.dependencies.principal import Principal, get_principal

    app = create_test_app(router)
    app.dependency_overrides[get_principal] = lambda: Principal(
        "test-user-123", "pat", scopes=("computer:write", "computer:read")
    )
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


@pytest.mark.asyncio
async def test_only_the_app_moves_home_off_the_primary(pat_client, mock_computer_manager):
    """Moving Home makes ``home_to`` primary, which Make primary keeps to the app."""
    mock_computer_manager.move_then_remove = AsyncMock()
    resp = await pat_client.delete(
        f"/api/v1/computers/{COMPUTER_ID}", params={"home_to": OTHER_COMPUTER_ID}
    )

    assert resp.status_code == 403
    mock_computer_manager.move_then_remove.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("computer_token", [False, True], ids=["pat", "computer-token"])
async def test_only_the_app_renames_a_computer(
    computer_token, computer, caplog, monkeypatch
):
    """A computer's name is what an approval shows of who asks and what it
    would act on, so a token cannot rename one, its own or another."""
    from src.server.app.computers import router

    monkeypatch.setattr("src.utils.refusals._seen", {})
    from src.server.dependencies.principal import Principal, get_principal

    # A computer's token authenticates as its own class, as get_principal reads it.
    auth = "computer" if computer_token else "pat"
    app = create_test_app(router)
    app.dependency_overrides[get_principal] = lambda: Principal(
        "test-user-123",
        auth,
        scopes=("computer:write", "computer:read"),
        computer_id=OTHER_COMPUTER_ID if computer_token else None,
    )
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=computer)),
        patch(
            "src.server.app.computers.db_rename_computer",
            AsyncMock(return_value={**computer, "name": "Laptop"}),
        ) as rename,
    ):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            resp = await c.patch(f"/api/v1/computers/{COMPUTER_ID}", json={"name": "Laptop"})

    assert resp.status_code == 403
    rename.assert_not_awaited()
    [line] = [
        r.getMessage()
        for r in caplog.records
        if r.getMessage().startswith("[guard:computers.rename]")
    ]
    assert COMPUTER_ID in line and "test-user-123" in line and f"a {auth} token" in line


@pytest.mark.asyncio
async def test_only_the_app_asks_a_new_computer_to_be_primary(pat_client):
    with patch("src.server.app.computers._computer_manager") as manager:
        resp = await pat_client.post(
            "/api/v1/computers", json={"kind": "docker", "make_primary": True}
        )

    assert resp.status_code == 403
    manager.assert_not_called()


_MOVE_ID = "44444444-4444-4444-8444-444444444444"


def _taken(minutes: int) -> str:
    """A removal's claim stamp as Postgres writes it, ``minutes`` ago."""
    from datetime import datetime, timedelta, timezone

    taken = datetime.now(timezone.utc) - timedelta(minutes=minutes)
    return taken.strftime("%Y-%m-%d %H:%M:%S.%f+00")


@pytest.mark.parametrize(
    ("status", "removal", "answer"),
    [
        (
            "running",
            {"state": "waiting_for_home", "move_id": _MOVE_ID},
            {"state": "waiting_for_home", "removed": None},
        ),
        (
            "deleted",
            {
                "state": "removed",
                "move_id": _MOVE_ID,
                "removed": {"key": {"outcome": "unreached", "fingerprint": "SHA256:abc"}},
            },
            {"state": "removed", "removed": {"key": {"outcome": "unreached"}}},
        ),
        # Gone before the removal recorded what it left: removed, nothing said.
        (
            "deleted",
            {"state": "waiting_for_home", "move_id": _MOVE_ID},
            {"state": "removed", "removed": None},
        ),
        # Still leaving the machine: waiting, so what it left is told.
        (
            "deleted",
            {"state": "waiting_for_home", "move_id": _MOVE_ID, "taken_at": _taken(minutes=1)},
            {"state": "waiting_for_home", "removed": None},
        ),
        # Its worker went midway: removed, nothing said.
        (
            "deleted",
            {"state": "waiting_for_home", "move_id": _MOVE_ID, "taken_at": _taken(minutes=31)},
            {"state": "removed", "removed": None},
        ),
    ],
)
@pytest.mark.asyncio
async def test_a_removal_waiting_on_home_is_read_even_once_the_computer_is_gone(
    client, sample_computer_dict, status, removal, answer
):
    row = sample_computer_dict(
        computer_id=COMPUTER_ID, status=status, config={"removal": removal}
    )
    with patch(
        "src.server.app.computers.get_computer", AsyncMock(return_value=row)
    ) as get_row:
        resp = await client.get(f"/api/v1/computers/{COMPUTER_ID}/removal")

    assert resp.status_code == 200
    body = resp.json()
    assert body["state"] == answer["state"] and body["move_id"] == _MOVE_ID
    if answer["removed"] is None:
        assert body["removed"] is None
    else:
        assert body["removed"]["key"]["outcome"] == "unreached"
    assert get_row.await_args.kwargs == {"include_deleted": True}


@pytest.mark.asyncio
async def test_a_computer_no_removal_waited_on_has_none_to_read(
    client, sample_computer_dict
):
    row = sample_computer_dict(computer_id=COMPUTER_ID)
    with patch("src.server.app.computers.get_computer", AsyncMock(return_value=row)):
        resp = await client.get(f"/api/v1/computers/{COMPUTER_ID}/removal")

    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_remove_of_an_unknown_computer_is_404(client, mock_computer_manager):
    get_row, get_manager = _removing(None, mock_computer_manager)
    with get_row, get_manager:
        resp = await client.delete(f"/api/v1/computers/{COMPUTER_ID}")

    assert resp.status_code == 404
    mock_computer_manager.remove_computer_with_workspaces.assert_not_awaited()


@pytest.mark.asyncio
async def test_remove_is_forbidden_for_another_user(
    client, sample_computer_dict, mock_computer_manager
):
    foreign = sample_computer_dict(computer_id=COMPUTER_ID, user_id=OTHER_USER)
    get_row, get_manager = _removing(foreign, mock_computer_manager)
    with get_row, get_manager:
        resp = await client.delete(f"/api/v1/computers/{COMPUTER_ID}")

    assert resp.status_code == 403
    mock_computer_manager.remove_computer_with_workspaces.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("code", ["primary", "has_workspaces", "busy"])
async def test_a_refused_remove_is_409_with_the_code_the_client_words(
    client, computer, mock_computer_manager, code
):
    """Read before the user is asked, so an approval is never spent on a
    removal the manager would refuse."""
    from src.server.contracts.computer_errors import ComputerRemovalRefused

    get_row, get_manager = _removing(computer, mock_computer_manager)
    mock_computer_manager.removal_refusal = AsyncMock(return_value=code)
    gate = AsyncMock()
    with (
        get_row,
        get_manager,
        patch("src.server.app.computers.cli_approval.computer_remove", gate),
    ):
        resp = await client.delete(f"/api/v1/computers/{COMPUTER_ID}")

    assert resp.status_code == 409
    assert resp.json()["detail"] == {"code": code, "message": str(ComputerRemovalRefused(code))}
    gate.assert_not_awaited()
    mock_computer_manager.remove_computer_with_workspaces.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("code", ["primary", "has_workspaces", "busy"])
async def test_a_remove_refused_after_the_gate_is_409_too(
    client, computer, mock_computer_manager, code
):
    """The manager reads it again, decisively, and a change in between still
    answers as a refusal."""
    from src.server.contracts.computer_errors import ComputerRemovalRefused

    refusal = ComputerRemovalRefused(code)
    mock_computer_manager.remove_computer_with_workspaces.side_effect = refusal
    get_row, get_manager = _removing(computer, mock_computer_manager)
    with get_row, get_manager:
        resp = await client.delete(f"/api/v1/computers/{COMPUTER_ID}")

    assert resp.status_code == 409
    assert resp.json()["detail"] == {"code": code, "message": str(refusal)}


@pytest.mark.asyncio
async def test_a_remove_reaches_the_gate_before_the_manager_removes(
    client, computer, mock_computer_manager
):
    order: list[str] = []
    gate = AsyncMock(side_effect=lambda *a, **kw: order.append("gate"))
    mock_computer_manager.remove_computer_with_workspaces.side_effect = (
        lambda *a, **kw: order.append("remove") or []
    )
    get_row, get_manager = _removing(computer, mock_computer_manager)
    with (
        get_row,
        get_manager,
        patch("src.server.app.computers.cli_approval.computer_remove", gate),
    ):
        resp = await client.delete(f"/api/v1/computers/{COMPUTER_ID}")

    assert resp.status_code == 200
    assert order == ["gate", "remove"]


@pytest.mark.asyncio
async def test_a_remove_refused_partway_names_the_workspaces_already_deleted(
    client, computer, mock_computer_manager
):
    from src.server.contracts.computer_errors import ComputerRemovalRefused

    mock_computer_manager.remove_computer_with_workspaces.side_effect = (
        ComputerRemovalRefused("has_workspaces", deleted=["ws-a"])
    )
    get_row, get_manager = _removing(computer, mock_computer_manager)
    with get_row, get_manager:
        resp = await client.delete(f"/api/v1/computers/{COMPUTER_ID}")

    assert resp.status_code == 409
    assert resp.json()["detail"]["workspaces_deleted"] == ["ws-a"]


@pytest.mark.asyncio
async def test_a_computer_retired_under_the_remove_is_404(
    client, computer, mock_computer_manager
):
    """Another remove, or the last workspace leaving, retired it first."""
    mock_computer_manager.remove_computer_with_workspaces.side_effect = ValueError(
        f"Computer {COMPUTER_ID} not found"
    )
    get_row, get_manager = _removing(computer, mock_computer_manager)
    with get_row, get_manager:
        resp = await client.delete(f"/api/v1/computers/{COMPUTER_ID}")

    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_a_missing_runtime_is_503_not_a_silent_success(
    client, sample_computer_dict
):
    """The read routes stay up without the computer runtime; an action must not
    claim a transition it could not make."""
    from src.server.app.computers import ComputerRuntimeUnavailable

    stopped = sample_computer_dict(computer_id=COMPUTER_ID, status="stopped")
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=stopped)),
        patch(
            "src.server.app.computers._computer_manager",
            side_effect=ComputerRuntimeUnavailable("no module"),
        ),
    ):
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/stop")

    assert resp.status_code == 503


@pytest.mark.asyncio
async def test_storage_reuses_a_breakdown_younger_than_a_minute(
    client, computer, mock_computer_manager
):
    """The panel asks on every open; a du over the whole root on each one is
    what the reuse window exists to avoid, so the route has to ask for it."""
    from src.server.services.computer_disk import STORAGE_BREAKDOWN_MAX_AGE_SECONDS

    mock_computer_manager.measures_disk = MagicMock(return_value=True)
    mock_computer_manager.refresh_computer_disk = AsyncMock(
        return_value=(computer, {"alpha": 300})
    )
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=computer)),
        patch("src.server.app.computers._computer_manager", return_value=mock_computer_manager),
        patch(
            "src.server.app.computers.get_live_workspace_folders_for_computer",
            AsyncMock(return_value=[]),
        ),
    ):
        resp = await client.get(f"/api/v1/computers/{COMPUTER_ID}/storage")

    assert resp.status_code == 200
    assert resp.json()["live"] is True
    assert mock_computer_manager.refresh_computer_disk.await_args.kwargs == {
        "breakdown": True,
        "breakdown_max_age_s": STORAGE_BREAKDOWN_MAX_AGE_SECONDS,
    }


# ---------------------------------------------------------------------------
# Spec tier and always-on
# ---------------------------------------------------------------------------


def _spec_claim(computer, **change):
    from datetime import datetime, timezone

    return {
        **computer,
        "spec_change": {
            "target_tier": "performance",
            "from_tier": "standard",
            "state": "in_progress",
            "error": None,
            "started_at": datetime.now(timezone.utc).isoformat(),
            "finished_at": None,
            "claim_id": "claim-1",
            **change,
        },
        "spec_change_stale": False,
    }


def _spec_client_patches(computer, manager):
    return (
        patch(
            "src.server.app.computers.get_computer",
            AsyncMock(return_value=computer),
        ),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=manager,
        ),
    )


@pytest.mark.asyncio
async def test_set_spec_accepts_then_runs_the_claim_in_the_background(
    client, computer, mock_computer_manager
):
    """A recreate outlives an edge-proxied request, so the route answers 202 and
    hands the claim to a background run whose outcome is read back from the row."""
    import inspect

    from src.server.services.computer_manager import ComputerManager

    mock_computer_manager.precheck_computer_spec = AsyncMock(return_value=False)
    mock_computer_manager.claim_computer_spec = AsyncMock(
        return_value=_spec_claim(computer)
    )
    mock_computer_manager.run_accepted_spec_change = AsyncMock()
    get_row, get_manager = _spec_client_patches(computer, mock_computer_manager)
    with (
        get_row,
        get_manager,
        patch(
            "src.server.app.computers.count_live_workspaces_by_computer",
            AsyncMock(return_value={COMPUTER_ID: 2}),
        ),
    ):
        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/spec", json={"tier": "performance"}
        )
        await _drain_start_tasks()

    assert resp.status_code == 202
    body = resp.json()
    assert body["spec_change"]["state"] == "in_progress"
    assert body["spec_change"]["claim_id"] == "claim-1"
    assert body["workspace_count"] == 2
    mock_computer_manager.claim_computer_spec.assert_awaited_once_with(
        COMPUTER_ID, "performance"
    )
    mock_computer_manager.run_accepted_spec_change.assert_awaited_once_with(
        COMPUTER_ID, "performance", user_id=USER, claim_id="claim-1"
    )
    # The manager is a bare mock: hold every call the route made to the real
    # signatures, so a renamed method or keyword fails here, not in production.
    for name in (
        "precheck_computer_spec",
        "claim_computer_spec",
        "run_accepted_spec_change",
    ):
        call = getattr(mock_computer_manager, name).await_args
        inspect.signature(getattr(ComputerManager, name)).bind(
            None, *call.args, **call.kwargs
        )


def _assert_refusal(resp, code):
    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert detail["code"] == code
    assert isinstance(detail["message"], str) and detail["message"]
    assert detail["files"] == []


@pytest.mark.asyncio
async def test_set_spec_to_a_custom_size_is_gated_by_the_presets_on_both_sides(
    client, sample_computer_dict, mock_computer_manager
):
    row = sample_computer_dict(
        computer_id=COMPUTER_ID, kind="e2b", resource_tier="c2-m6-d10"
    )
    mock_computer_manager.settings_of.return_value = E2BConfig(custom_sizes=_SIZES)
    mock_computer_manager.precheck_computer_spec = AsyncMock(return_value=False)
    mock_computer_manager.claim_computer_spec = AsyncMock(return_value=_spec_claim(row))
    mock_computer_manager.run_accepted_spec_change = AsyncMock()
    gate = AsyncMock()
    get_row, get_manager = _spec_client_patches(row, mock_computer_manager)
    with (
        get_row,
        get_manager,
        patch("src.server.app.computers.platform_gating_active", return_value=True),
        patch("src.server.dependencies.usage_limits.assert_spec_allowed", gate),
        patch(
            "src.server.app.computers.count_live_workspaces_by_computer",
            AsyncMock(return_value={}),
        ),
    ):
        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/spec",
            json={"spec": {"cpu": 4, "memory_gib": 6, "disk_gib": 30}},
        )
        await _drain_start_tasks()

    assert resp.status_code == 202, resp.text
    gate.assert_awaited_once_with(USER, "xlarge", current_tier="max", plan_changed=False)
    mock_computer_manager.claim_computer_spec.assert_awaited_once_with(
        COMPUTER_ID, "c4-m6-d30"
    )


@pytest.mark.asyncio
async def test_set_spec_to_a_size_the_provider_lacks_is_a_400_before_the_gate(
    client, computer, mock_computer_manager
):
    """Extra Large on a Daytona computer: refused as a bad request, never
    offered as an upgrade."""
    mock_computer_manager.precheck_computer_spec = AsyncMock(
        side_effect=UnknownResourceTier(
            "This computer's provider does not offer the 'xlarge' spec"
        )
    )
    mock_computer_manager.claim_computer_spec = AsyncMock()
    gate = AsyncMock()
    get_row, get_manager = _spec_client_patches(computer, mock_computer_manager)
    with (
        get_row,
        get_manager,
        patch("src.server.app.computers.platform_gating_active", return_value=True),
        patch("src.server.dependencies.usage_limits.assert_spec_allowed", gate),
    ):
        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/spec", json={"tier": "xlarge"}
        )

    assert resp.status_code == 400
    assert "xlarge" in resp.json()["detail"]
    gate.assert_not_awaited()
    mock_computer_manager.claim_computer_spec.assert_not_awaited()


@pytest.mark.asyncio
async def test_set_spec_back_from_the_plan_page_asks_the_gate_to_read_the_plan_again(
    client, computer, mock_computer_manager
):
    """The change can land on a worker whose list predates the plan change, so the gate is told."""
    from fastapi import HTTPException

    mock_computer_manager.precheck_computer_spec = AsyncMock(return_value=False)
    for query, plan_changed in (("", False), ("?plan_changed=true", True)):
        gate = AsyncMock(side_effect=HTTPException(403, detail="Requires scope"))
        get_row, get_manager = _spec_client_patches(computer, mock_computer_manager)
        with (
            get_row,
            get_manager,
            patch("src.server.app.computers.platform_gating_active", return_value=True),
            patch("src.server.dependencies.usage_limits.assert_spec_allowed", gate),
        ):
            resp = await client.post(
                f"/api/v1/computers/{COMPUTER_ID}/spec{query}", json={"tier": "performance"}
            )
        assert resp.status_code == 403
        assert gate.await_args.kwargs["plan_changed"] is plan_changed


@pytest.mark.asyncio
async def test_set_spec_refuses_a_second_change_while_one_runs(
    client, computer, mock_computer_manager
):
    mock_computer_manager.precheck_computer_spec = AsyncMock(return_value=False)
    mock_computer_manager.claim_computer_spec = AsyncMock(return_value=None)
    mock_computer_manager.run_accepted_spec_change = AsyncMock()
    get_row, get_manager = _spec_client_patches(computer, mock_computer_manager)
    with get_row, get_manager:
        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/spec", json={"tier": "performance"}
        )

    _assert_refusal(resp, "spec_in_progress")
    mock_computer_manager.run_accepted_spec_change.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_repeat_of_a_running_change_is_refused_not_read_as_done(
    client, computer, mock_computer_manager
):
    """A running change persists its target tier early, so the same-tier
    shortcut would answer a repeat 200 as if the change had finished."""
    row = _spec_claim({**computer, "resource_tier": "performance"})
    mock_computer_manager.precheck_computer_spec = AsyncMock(return_value=True)
    get_row, get_manager = _spec_client_patches(row, mock_computer_manager)
    with get_row, get_manager:
        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/spec", json={"tier": "performance"}
        )

    _assert_refusal(resp, "spec_in_progress")


@pytest.mark.asyncio
async def test_a_stale_change_does_not_block_a_new_one(
    client, computer, mock_computer_manager
):
    """The database says the old claim is stale, so the route reads it as
    interrupted and lets the claim take the row over."""
    row = _spec_claim(computer)
    row["spec_change_stale"] = True
    mock_computer_manager.precheck_computer_spec = AsyncMock(return_value=False)
    mock_computer_manager.claim_computer_spec = AsyncMock(
        return_value=_spec_claim(computer, claim_id="claim-2")
    )
    mock_computer_manager.run_accepted_spec_change = AsyncMock()
    get_row, get_manager = _spec_client_patches(row, mock_computer_manager)
    with (
        get_row,
        get_manager,
        patch(
            "src.server.app.computers.count_live_workspaces_by_computer",
            AsyncMock(return_value={}),
        ),
    ):
        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/spec", json={"tier": "performance"}
        )

    assert resp.status_code == 202
    assert resp.json()["spec_change"]["claim_id"] == "claim-2"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("raised", "code"),
    [("turn", "turn_active"), ("busy", "busy")],
)
async def test_set_spec_refuses_before_accepting_in_the_outcome_shape(
    client, computer, mock_computer_manager, raised, code
):
    from src.server.contracts.computer_errors import (
        ComputerBusyError,
        MachineBusyError,
    )

    exc = {
        "turn": MachineBusyError("turn running"),
        "busy": ComputerBusyError("mid-operation"),
    }[raised]
    mock_computer_manager.precheck_computer_spec = AsyncMock(side_effect=exc)
    mock_computer_manager.claim_computer_spec = AsyncMock()
    get_row, get_manager = _spec_client_patches(computer, mock_computer_manager)
    with get_row, get_manager:
        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/spec", json={"tier": "performance"}
        )

    _assert_refusal(resp, code)
    mock_computer_manager.claim_computer_spec.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_incomplete_backup_names_its_files_on_the_spec_route_only():
    from fastapi import HTTPException

    from src.server.app.computers import _computer_action_errors
    from src.server.services.persistence.sync_result import (
        BackupIncomplete,
        UnsavedFile,
    )

    exc = BackupIncomplete("ws-1 unsaved", [UnsavedFile("a.bin", "too_large", 9)])
    with pytest.raises(HTTPException) as spec:
        async with _computer_action_errors("set spec for", "c1", spec=True):
            raise exc
    assert spec.value.status_code == 409
    assert spec.value.detail["code"] == "backup_incomplete"
    assert spec.value.detail["files"] == [
        {"path": "a.bin", "reason": "too_large", "size": 9}
    ]
    assert "ws-1" not in spec.value.detail["message"]

    with pytest.raises(HTTPException) as other:
        async with _computer_action_errors("stop", "c1"):
            raise exc
    assert other.value.status_code == 400
    assert other.value.detail == exc.user_message


@pytest.mark.asyncio
async def test_set_spec_rejects_an_unknown_tier(client, computer):
    with patch(
        "src.server.app.computers.get_computer", AsyncMock(return_value=computer)
    ):
        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/spec", json={"tier": "enormous"}
        )

    assert resp.status_code == 422


@pytest.mark.asyncio
@pytest.mark.parametrize("initial_status", ["stopped", "creating"])
async def test_enabling_always_on_on_a_stopped_computer_starts_it(
    client, sample_computer_dict, mock_computer_manager, initial_status
):
    import asyncio

    stopped = sample_computer_dict(computer_id=COMPUTER_ID, status=initial_status)
    enabled = sample_computer_dict(
        computer_id=COMPUTER_ID, status=initial_status, is_always_on=True
    )
    events = []

    async def set_always_on(*args, **kwargs):
        events.append(("write", args[0]))
        return enabled
    mock_computer_manager.set_computer_always_on.side_effect = set_always_on
    async def start(_id, *, on_start_claimed):
        stopped['status'] = 'starting'
        on_start_claimed()
    mock_computer_manager.start_computer.side_effect = start
    with (
        patch("src.server.services.computer_start.get_computer", AsyncMock(return_value=stopped)),
        patch(
            "src.server.app.computers.get_computer",
            AsyncMock(return_value=stopped),
        ),
        patch(
            "src.server.app.computers.count_live_workspaces_by_computer",
            AsyncMock(return_value={}),
        ),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/always-on", json={"enabled": True}
        )
        await asyncio.sleep(0)

    assert resp.status_code == 200
    # Always-on means up now, so the response reports the start it just began.
    assert resp.json()["status"] == "starting"
    assert resp.json()["is_always_on"] is True
    assert events == [("write", COMPUTER_ID)]
    mock_computer_manager.set_computer_always_on.assert_awaited_once_with(
        COMPUTER_ID, True, user_id=USER
    )
    mock_computer_manager.start_computer.assert_awaited_once_with(COMPUTER_ID, on_start_claimed=ANY)


@pytest.mark.asyncio
async def test_disabling_always_on_is_never_gated_and_starts_nothing(
    client, sample_computer_dict, mock_computer_manager
):
    on = sample_computer_dict(
        computer_id=COMPUTER_ID, status="stopped", is_always_on=True
    )
    off = sample_computer_dict(
        computer_id=COMPUTER_ID, status="stopped", is_always_on=False
    )
    mock_computer_manager.set_computer_always_on.return_value = off
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=on)),
        patch(
            "src.server.app.computers.count_live_workspaces_by_computer",
            AsyncMock(return_value={}),
        ),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/always-on", json={"enabled": False}
        )

    assert resp.status_code == 200
    assert resp.json()["status"] == "stopped"
    mock_computer_manager.set_computer_always_on.assert_awaited_once_with(
        COMPUTER_ID, False, user_id=USER
    )
    mock_computer_manager.start_computer.assert_not_awaited()


@pytest.mark.asyncio
async def test_re_enabling_an_always_on_computer_skips_the_gate(
    client, sample_computer_dict, mock_computer_manager
):
    """An idempotent retry at the quota limit must not 429: no new slot is
    consumed by re-asserting a flag that is already set."""
    on = sample_computer_dict(
        computer_id=COMPUTER_ID, status="running", is_always_on=True
    )
    mock_computer_manager.set_computer_always_on.return_value = on
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=on)),
        patch(
            "src.server.app.computers.count_live_workspaces_by_computer",
            AsyncMock(return_value={}),
        ),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/always-on", json={"enabled": True}
        )

    assert resp.status_code == 200
    mock_computer_manager.set_computer_always_on.assert_awaited_once_with(
        COMPUTER_ID, True, user_id=USER
    )


# ---------------------------------------------------------------------------
# File backup: the owner of a machine they brought may turn it off
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "enabled"), [("ssh", False), ("daytona", True)], ids=["ssh-off", "hosted-on"]
)
async def test_the_file_backup_switch_answers_with_the_machine(
    client, sample_computer_dict, kind, enabled
):
    """Nothing on the machine changes, so the write is the whole answer."""
    before = sample_computer_dict(computer_id=COMPUTER_ID, kind=kind, is_primary=False)
    write = AsyncMock(return_value={**before, "files_backup": enabled})
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=before)),
        patch("src.server.app.computers.set_computer_files_backup", write),
        patch(
            "src.server.app.computers.count_live_workspaces_by_computer",
            AsyncMock(return_value={COMPUTER_ID: 2}),
        ),
    ):
        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/files-backup", json={"enabled": enabled}
        )

    assert resp.status_code == 200
    assert resp.json()["files_backup"] is enabled
    assert resp.json()["workspace_count"] == 2
    write.assert_awaited_once_with(COMPUTER_ID, enabled)


@pytest_asyncio.fixture
async def browser_client():
    """The browser routes, mounted after the computer routes as the app mounts
    them, so a path the computer routes would take is seen here."""
    from src.server.app.computers import router
    from src.server.app.computers_browser import router as browser_router

    app = create_test_app(router, browser_router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


@contextlib.contextmanager
def _browser_route(before, saved=None, *, applied=True):
    """The owned computer *before* the save, the row *saved* as the save's one
    write answers it, and its machine taking it or not."""
    write = AsyncMock(return_value=saved)
    apply_now = AsyncMock(return_value=applied)
    with contextlib.ExitStack() as stack:
        stack.enter_context(
            patch("src.server.app.computers.get_computer", AsyncMock(return_value=before))
        )
        stack.enter_context(patch("src.server.database.computer.save_browser_choices", write))
        stack.enter_context(patch("src.server.services.browser_settings.apply_now", apply_now))
        stack.enter_context(
            patch(
                "src.server.app.computers.count_live_workspaces_by_computer",
                AsyncMock(return_value={COMPUTER_ID: 1}),
            )
        )
        yield SimpleNamespace(write=write, apply_now=apply_now)


def _mac(sample_computer_dict, *, helper=True):
    return {
        **sample_computer_dict(computer_id=COMPUTER_ID, kind="ssh"),
        "provider_config": {"helper": helper, "os": "Darwin"},
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("applied", [True, False], ids=["taken", "not-taken"])
async def test_a_browser_save_writes_only_what_it_names_and_answers_the_browser(
    browser_client, sample_computer_dict, applied
):
    """The answer says whether the machine took it: a running one that did not
    keeps an open browser as it was until its next acquire."""
    before = sample_computer_dict(computer_id=COMPUTER_ID, kind="docker")
    saved = {**before, "config": {"browser_quality": "sharp", "browser_signins": False}}
    with _browser_route(before, saved, applied=applied) as route:
        resp = await browser_client.patch(
            f"/api/v1/computers/{COMPUTER_ID}/browser", json={"quality": "sharp", "signins": False}
        )

    assert resp.status_code == 200
    assert resp.json() == {
        "browser": {"quality": "sharp", "signins": False, "window": False, "window_available": False},
        "applied": applied,
    }
    route.write.assert_awaited_once_with(
        COMPUTER_ID, "test-user-123", {"browser_quality": "sharp", "browser_signins": False}
    )
    route.apply_now.assert_awaited_once_with(saved)


@pytest.mark.asyncio
async def test_a_null_quality_follows_the_computers_size(browser_client, sample_computer_dict):
    before = sample_computer_dict(computer_id=COMPUTER_ID, kind="daytona")
    with _browser_route(before, before) as route:
        resp = await browser_client.patch(
            f"/api/v1/computers/{COMPUTER_ID}/browser", json={"quality": None}
        )

    assert resp.status_code == 200
    # None removes the key, which is what following the computer's size is.
    route.write.assert_awaited_once_with(COMPUTER_ID, "test-user-123", {"browser_quality": None})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [{}, {"quality": "8k"}, {"signins": "yes please"}, {"window": None}],
    ids=["nothing", "unknown-quality", "not-yes-or-no", "null-window"],
)
async def test_a_browser_save_that_means_nothing_is_refused(browser_client, sample_computer_dict, body):
    before = sample_computer_dict(computer_id=COMPUTER_ID, kind="daytona")
    with _browser_route(before, before) as route:
        resp = await browser_client.patch(f"/api/v1/computers/{COMPUTER_ID}/browser", json=body)

    assert resp.status_code == 422
    route.write.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_browser_save_on_a_computer_gone_meanwhile_is_not_found(
    browser_client, sample_computer_dict
):
    before = sample_computer_dict(computer_id=COMPUTER_ID, kind="docker")
    with _browser_route(before, None) as route:
        resp = await browser_client.patch(
            f"/api/v1/computers/{COMPUTER_ID}/browser", json={"signins": True}
        )

    assert resp.status_code == 404
    route.apply_now.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_macs_browser_window_is_saved_and_reaches_its_machine(
    browser_client, sample_computer_dict
):
    before = _mac(sample_computer_dict)
    saved = {**before, "config": {"browser_window": True}}
    with _browser_route(before, saved) as route:
        resp = await browser_client.patch(
            f"/api/v1/computers/{COMPUTER_ID}/browser", json={"window": True}
        )

    assert resp.status_code == 200
    assert resp.json()["browser"]["window"] is True
    assert resp.json()["browser"]["window_available"] is True
    route.write.assert_awaited_once_with(COMPUTER_ID, "test-user-123", {"browser_window": True})


@pytest.mark.asyncio
async def test_only_a_mac_under_remote_control_can_show_a_browser_window(
    browser_client, sample_computer_dict
):
    """The whole save is refused, the other choices sent with it included."""
    before = _mac(sample_computer_dict, helper=False)
    with _browser_route(before, before) as route:
        resp = await browser_client.patch(
            f"/api/v1/computers/{COMPUTER_ID}/browser", json={"window": True, "quality": "sharp"}
        )

    assert resp.status_code == 409
    assert resp.json()["detail"] == "Only a Mac under remote control can show the browser as a window."
    route.write.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_browser_save_on_someone_elses_computer_is_refused(
    browser_client, sample_computer_dict
):
    before = {**sample_computer_dict(computer_id=COMPUTER_ID, kind="docker"), "user_id": "someone-else"}
    with _browser_route(before, before) as route:
        resp = await browser_client.patch(
            f"/api/v1/computers/{COMPUTER_ID}/browser", json={"quality": "sharp"}
        )

    assert resp.status_code == 403
    route.write.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("quality", ["retina", None], ids=["chosen", "follows-size"])
async def test_the_quality_route_a_web_deployed_ahead_calls_still_answers_the_computer(
    browser_client, sample_computer_dict, quality
):
    """The route before ``PATCH /browser``, kept so a web Worker deployed
    before the backend still saves: it answers the whole computer, as it did."""
    before = sample_computer_dict(computer_id=COMPUTER_ID, kind="daytona")
    saved = {**before, "config": {"browser_quality": quality} if quality else {}}
    with _browser_route(before, saved) as route:
        resp = await browser_client.post(
            f"/api/v1/computers/{COMPUTER_ID}/browser-quality", json={"quality": quality}
        )

    assert resp.status_code == 200
    assert resp.json()["config"] == saved["config"]
    assert resp.json()["workspace_count"] == 1
    assert resp.json()["browser"]["quality"] == quality
    assert "applied" not in resp.json()
    route.write.assert_awaited_once_with(COMPUTER_ID, "test-user-123", {"browser_quality": quality})
    route.apply_now.assert_awaited_once_with(saved)


@pytest.mark.asyncio
async def test_a_computer_says_what_its_browser_is_set_to(client, sample_computer_dict):
    """Read off the row as its machine is handed it: an unknown quality is none."""
    computer = {
        **_mac(sample_computer_dict),
        "config": {"browser_quality": "blurry", "browser_window": True},
    }
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=computer)),
        patch(
            "src.server.app.computers.count_live_workspaces_by_computer",
            AsyncMock(return_value={}),
        ),
    ):
        resp = await client.get(f"/api/v1/computers/{COMPUTER_ID}")

    assert resp.status_code == 200
    assert resp.json()["browser"] == {
        "quality": None,
        "signins": True,
        "window": True,
        "window_available": True,
    }


@pytest.mark.asyncio
async def test_bringing_in_sign_ins_answers_what_the_machine_brought(
    browser_client, sample_computer_dict
):
    from src.server.models.computer import BrowserSigninBringResponse

    before = sample_computer_dict(computer_id=COMPUTER_ID, kind="ssh")
    bring = AsyncMock(return_value=BrowserSigninBringResponse(done=True, count=7, skipped=1))
    with (
        _browser_route(before),
        patch("src.server.services.browser_everyday.bring", bring),
    ):
        resp = await browser_client.post(
            f"/api/v1/computers/{COMPUTER_ID}/browser-signins/bring",
            json={"browser": "arc", "profile": "Default"},
        )

    assert resp.status_code == 200
    assert resp.json() == {"done": True, "count": 7, "skipped": 1, "reason": None}
    bring.assert_awaited_once_with(before, "arc", "Default")


@pytest.mark.asyncio
async def test_file_backup_stays_on_for_a_primary_machine_of_the_users_own(
    client, sample_computer_dict
):
    """Home lives on the primary, and its backup is what restores Home if the
    machine is lost."""
    before = sample_computer_dict(computer_id=COMPUTER_ID, kind="ssh", is_primary=True)
    # The write refuses a primary itself, so a flip that lands between a
    # read and the write cannot slip past it.
    write = AsyncMock(return_value=None)
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=before)),
        patch("src.server.app.computers.set_computer_files_backup", write),
    ):
        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/files-backup", json={"enabled": False}
        )

    assert resp.status_code == 409
    assert resp.json()["detail"]["code"] == "primary_backup_required"
    write.assert_awaited_once_with(COMPUTER_ID, False)


@pytest.mark.asyncio
async def test_file_backup_stays_on_for_a_machine_the_server_rebuilds(client, computer):
    """A rebuild lays its folders again from the backup, which off would leave
    stale."""
    write = AsyncMock()
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=computer)),
        patch("src.server.app.computers.set_computer_files_backup", write),
    ):
        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/files-backup", json={"enabled": False}
        )

    assert resp.status_code == 409
    assert resp.json()["detail"] == (
        "File backup can only be turned off on a computer you brought yourself."
    )
    write.assert_not_awaited()


# ---------------------------------------------------------------------------
# Aliases: /api/v1/workspaces/{id}/... resolves to the computer
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "action,method_name",
    [
        ("archive", "archive_workspace"),
    ],
)
async def test_the_workspace_alias_runs_one_transition(
    ws_client, mock_computer_manager, action, method_name
):
    """The sandbox settings panel posts /workspaces/{id}/{action} with the action
    interpolated, so these paths must keep answering while both surfaces are
    live. The project-addressed manager resolves the machine and runs the one
    transition, so the route must not reach the computer surface as well."""
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            AsyncMock(return_value=_ws(status="running")),
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        manager = AsyncMock()
        getattr(manager, method_name).return_value = _ws(status="stopped")
        MockWM.get_instance.return_value = manager
        resp = await ws_client.post(f"/api/v1/workspaces/{WORKSPACE_ID}/{action}")

    assert resp.status_code == 200
    getattr(manager, method_name).assert_awaited_once_with(WORKSPACE_ID)
    mock_computer_manager.stop_computer.assert_not_awaited()
    mock_computer_manager.archive_computer.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_spec_alias_answers_with_the_workspace(ws_client):
    upgraded = _ws(resource_tier="performance")
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            AsyncMock(return_value=_ws()),
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        manager = AsyncMock()
        manager.set_workspace_spec.return_value = upgraded
        MockWM.get_instance.return_value = manager
        resp = await ws_client.post(
            f"/api/v1/workspaces/{WORKSPACE_ID}/spec", json={"tier": "performance"}
        )

    assert resp.status_code == 200
    body = resp.json()
    assert body["resource_tier"] == "performance"
    # WorkspaceResponse keeps its whole shape and gains the binding.
    assert body["workspace_id"] == WORKSPACE_ID
    assert body["computer_id"] == COMPUTER_ID
    assert body["sandbox_id"] == "sandbox-abc"
    manager.set_workspace_spec.assert_awaited_once_with(
        WORKSPACE_ID, "performance", user_id=USER
    )


@pytest.mark.asyncio
async def test_the_spec_alias_delegates_the_quota_decision_to_the_manager(ws_client):
    events = []

    manager = AsyncMock()
    manager.set_workspace_spec.side_effect = lambda *_args, **_kwargs: (
        events.append(("write", WORKSPACE_ID)) or _ws(resource_tier="performance")
    )
    with (
        patch("src.server.app.workspaces.db_get_workspace", AsyncMock(return_value=_ws())),
        patch("src.server.app.workspaces.WorkspaceManager") as manager_cls,
    ):
        manager_cls.get_instance.return_value = manager
        response = await ws_client.post(
            f"/api/v1/workspaces/{WORKSPACE_ID}/spec",
            json={"tier": "performance"},
        )

    assert response.status_code == 200
    assert events == [("write", WORKSPACE_ID)]


@pytest.mark.asyncio
async def test_the_always_on_alias_answers_with_the_workspace(ws_client):
    enabled = _ws(is_always_on=True, status="running")
    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            AsyncMock(return_value=_ws()),
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
    ):
        manager = AsyncMock()
        manager.set_workspace_always_on.return_value = enabled
        MockWM.get_instance.return_value = manager
        resp = await ws_client.post(
            f"/api/v1/workspaces/{WORKSPACE_ID}/always-on", json={"enabled": True}
        )

    assert resp.status_code == 200
    assert resp.json()["is_always_on"] is True
    manager.set_workspace_always_on.assert_awaited_once_with(
        WORKSPACE_ID, True, user_id=USER
    )


@pytest.mark.asyncio
async def test_the_always_on_alias_delegates_the_quota_decision_to_the_manager(ws_client):
    events = []

    manager = AsyncMock()
    manager.set_workspace_always_on.side_effect = lambda *_args, **_kwargs: (
        events.append(("write", WORKSPACE_ID))
        or _ws(is_always_on=True, status="running")
    )
    with (
        patch("src.server.app.workspaces.db_get_workspace", AsyncMock(return_value=_ws())),
        patch("src.server.app.workspaces.WorkspaceManager") as manager_cls,
    ):
        manager_cls.get_instance.return_value = manager
        response = await ws_client.post(
            f"/api/v1/workspaces/{WORKSPACE_ID}/always-on",
            json={"enabled": True},
        )

    assert response.status_code == 200
    assert events == [("write", WORKSPACE_ID)]


@pytest.mark.asyncio
@pytest.mark.parametrize("query", ["", "?lazy=true"])
async def test_the_start_alias_addresses_this_project_not_the_machine(
    ws_client, mock_computer_manager, query
):
    """Start is addressed at the project for the same reason every alias is.

    Starting the machine alone attaches whichever live sibling it finds, which
    prepares that sibling's folder and tool overlay and leaves this project
    with neither on a machine its own row now calls running.
    """
    import asyncio

    with (
        patch(
            "src.server.app.workspaces.db_get_workspace",
            AsyncMock(return_value=_ws(status="stopped")),
        ),
        patch(
            "src.server.app.workspaces.computer_away", AsyncMock(return_value=None)
        ),
        patch("src.server.app.workspaces.WorkspaceManager") as MockWM,
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
    ):
        manager = AsyncMock()
        MockWM.get_instance.return_value = manager
        resp = await ws_client.post(f"/api/v1/workspaces/{WORKSPACE_ID}/start{query}")
        await asyncio.sleep(0)

    assert resp.status_code == (202 if query else 200)
    mock_computer_manager.start_computer.assert_not_awaited()
    manager.get_session_for_workspace.assert_awaited_once_with(
        WORKSPACE_ID, user_id=ANY
    )


# ---------------------------------------------------------------------------
# A background start that fails
# ---------------------------------------------------------------------------


async def _drain_start_tasks():
    """Await whatever schedule_computer_start left running."""
    import asyncio

    from src.server.services import background_starts

    await asyncio.gather(
        *list(background_starts._start_tasks.values()), return_exceptions=True
    )


@pytest.mark.asyncio
async def test_a_failed_lazy_start_publishes_the_reason(
    client, sample_computer_dict, mock_computer_manager
):
    """The 202 is a promise that something will be published. A start that
    raises is the one transition the row cannot describe on its own, so the
    failure goes out on the machine's channel with its reason. The start
    hands its own claim back before it raises; the route writes nothing."""
    stopped = sample_computer_dict(computer_id=COMPUTER_ID, status="stopped")
    mock_computer_manager.start_computer = AsyncMock(
        side_effect=ValueError("provider https://user:synthetic-password@private.invalid/sandbox/private-id")
    )
    publish = AsyncMock()

    with (
        patch("src.server.services.computer_start.get_computer", AsyncMock(return_value=stopped)),
        patch(
            "src.server.app.computers.get_computer",
            AsyncMock(side_effect=[stopped, stopped]),
        ),
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
        patch("src.server.services.computer_start.publish_computer_status_change", publish),
    ):
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/start?lazy=true")
        assert resp.status_code == 503
        assert resp.json()["detail"] == "Sandbox is not reachable: please retry in a moment"
        await _drain_start_tasks()

    publish.assert_awaited_once_with(
        COMPUTER_ID,
        "error",
        extra={"error": "Sandbox is not reachable: please retry in a moment"},
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["starting", "running"])
async def test_a_late_failure_does_not_report_against_a_new_start(status):
    from src.server.services import computer_start

    with (
        patch.object(computer_start, "get_computer", AsyncMock(return_value={"status": status})),
        patch.object(computer_start, "publish_computer_status_change", AsyncMock()) as publish,
    ):
        await computer_start.report_start_failure(COMPUTER_ID, RuntimeError("previous start"))
    publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_drained_start_publishes_nothing(mock_computer_manager):
    """Cancellation is the start being taken away, not failing: the machine is
    coming down with the worker, so its subscribers are told nothing."""
    import asyncio

    from src.server.app import computers
    from src.server.services import background_starts

    started = asyncio.Event()

    async def _never_finishes(_computer_id, *, on_start_claimed):
        started.set()
        await asyncio.sleep(3600)

    mock_computer_manager.start_computer = AsyncMock(side_effect=_never_finishes)
    publish = AsyncMock()

    with (
        patch.object(
            computers, "_computer_manager", return_value=mock_computer_manager
        ),
        patch.object(computers.computer_start, "publish_computer_status_change", publish),
    ):
        computers.schedule_computer_start(COMPUTER_ID)
        await started.wait()
        await background_starts.drain_start_tasks()

    publish.assert_not_awaited()


# ---------------------------------------------------------------------------
# Shutdown drain
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_drain_cancels_in_flight_starts(mock_computer_manager):
    """A start cancelled mid-bringup reverts its own claim; torn down abruptly
    it can leave the row wedged in 'starting'."""
    import asyncio

    from src.server.app import computers
    from src.server.services import background_starts

    started = asyncio.Event()

    async def _never_finishes(_computer_id, *, on_start_claimed):
        started.set()
        await asyncio.sleep(3600)

    mock_computer_manager.start_computer = AsyncMock(side_effect=_never_finishes)
    with patch.object(
        computers, "_computer_manager", return_value=mock_computer_manager
    ):
        computers.schedule_computer_start(COMPUTER_ID)
        await started.wait()
        assert f"computer:{COMPUTER_ID}" in background_starts._start_tasks
        await background_starts.drain_start_tasks()

    assert background_starts._start_tasks == {}


@pytest.mark.asyncio
async def test_a_second_lazy_start_joins_the_one_in_flight(mock_computer_manager):
    """Two 202s for the same machine must not bring it up twice. The second
    schedule finds the first task under the same key and leaves it alone; only
    once it has settled does a new schedule start the machine again."""
    import asyncio

    from src.server.app import computers
    from src.server.services import background_starts

    started = asyncio.Event()
    release = asyncio.Event()

    async def _held(_computer_id, *, on_start_claimed):
        started.set()
        await release.wait()

    mock_computer_manager.start_computer = AsyncMock(side_effect=_held)
    with patch.object(
        computers, "_computer_manager", return_value=mock_computer_manager
    ):
        computers.schedule_computer_start(COMPUTER_ID)
        await started.wait()
        computers.schedule_computer_start(COMPUTER_ID)
        await asyncio.sleep(0)
        assert mock_computer_manager.start_computer.await_count == 1

        release.set()
        await _drain_start_tasks()
        assert f"computer:{COMPUTER_ID}" not in background_starts._start_tasks

        computers.schedule_computer_start(COMPUTER_ID)
        await _drain_start_tasks()

    assert mock_computer_manager.start_computer.await_count == 2


@pytest.mark.asyncio
async def test_lazy_start_preserves_capacity_denial(client, sample_computer_dict, mock_computer_manager):
    from fastapi import HTTPException

    stopped = sample_computer_dict(computer_id=COMPUTER_ID, status="stopped")
    mock_computer_manager.start_computer = AsyncMock(side_effect=HTTPException(429, "capacity exhausted"))
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=stopped)),
        patch("src.server.app.computers._computer_manager", return_value=mock_computer_manager),
        patch("src.server.services.computer_start.publish_computer_status_change", AsyncMock()),
    ):
        response = await client.post(f"/api/v1/computers/{COMPUTER_ID}/start?lazy=true")
        await _drain_start_tasks()
    assert response.status_code == 429
    assert response.json()["detail"] == "capacity exhausted"


# ---------------------------------------------------------------------------
# Make primary: the flip lands now, or Home moves first and the flip with it
# ---------------------------------------------------------------------------


def _home_move(**overrides):
    from datetime import datetime, timezone

    from src.server.database.home_workspace import get_home_workspace_id

    row = {
        "move_id": "44444444-4444-4444-8444-444444444444",
        "workspace_id": get_home_workspace_id(USER),
        "source_computer_id": "55555555-5555-4555-8555-555555555555",
        "target_computer_id": COMPUTER_ID,
        "make_primary": True,
        "phase": "preparing",
        "error": None,
        "stale": False,
        "created_at": datetime.now(timezone.utc),
        "committed_at": None,
        "finished_at": None,
    }
    row.update(overrides)
    return row


@pytest.fixture
def make_primary_patches(computer, mock_computer_manager):
    """The owner's computer, the flip, the Home claim and the background runner."""
    from types import SimpleNamespace

    from src.server.services.workspace_manager import WorkspaceManager

    mock_computer_manager.run_accepted_move = AsyncMock()
    # Make primary runs as the manager runs it, over the mocked flip and claim.
    mock_computer_manager.make_primary = functools.partial(
        WorkspaceManager.make_primary, mock_computer_manager
    )
    mock_computer_manager._claim_home_move = functools.partial(
        WorkspaceManager._claim_home_move, mock_computer_manager
    )
    move = "src.server.services.computer_manager._move"
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=computer)),
        patch(f"{move}.get_computer", AsyncMock(return_value=computer)) as target,
        patch(f"{move}.get_home_computer", AsyncMock(return_value=None)) as home,
        patch(
            "src.server.app.computers._computer_manager",
            return_value=mock_computer_manager,
        ),
        patch(f"{move}.set_primary_computer", AsyncMock(return_value=True)) as flip,
        patch(
            f"{move}.claim_workspace_move", AsyncMock(return_value=_home_move())
        ) as claim,
        patch(f"{move}.schedule_start", MagicMock()) as schedule,
    ):
        yield SimpleNamespace(
            flip=flip,
            claim=claim,
            schedule=schedule,
            manager=mock_computer_manager,
            target=target,
            home=home,
        )


@pytest.mark.asyncio
async def test_make_primary_flips_now_when_home_need_not_move(
    client, make_primary_patches
):
    resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/make-primary")

    assert resp.status_code == 200
    assert resp.json() == {"computer_id": COMPUTER_ID, "is_primary": True, "move": None}
    make_primary_patches.flip.assert_awaited_once_with(
        USER, COMPUTER_ID, intent_taken_at=None
    )
    make_primary_patches.claim.assert_not_awaited()
    make_primary_patches.schedule.assert_not_called()


@pytest.mark.asyncio
async def test_make_primary_moves_home_first_and_answers_202_with_the_move(
    client, make_primary_patches
):
    """Home lives on the primary, so a flip that would leave it behind becomes
    Home's move, which commits the flip; the client reads both from the move."""
    from src.server.database.home_workspace import get_home_workspace_id

    make_primary_patches.flip.return_value = False
    move = make_primary_patches.claim.return_value

    resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/make-primary")

    assert resp.status_code == 202
    body = resp.json()
    assert body["computer_id"] == COMPUTER_ID
    assert body["is_primary"] is False
    assert body["move"]["move_id"] == move["move_id"]
    assert body["move"]["workspace_id"] == get_home_workspace_id(USER)
    assert body["move"]["target_computer_id"] == COMPUTER_ID
    assert body["move"]["make_primary"] is True
    assert body["move"]["phase"] == "preparing"
    make_primary_patches.claim.assert_awaited_once_with(
        user_id=USER,
        workspace_id=get_home_workspace_id(USER),
        target_computer_id=COMPUTER_ID,
        make_primary=True,
        from_backup=False,
        removal=None,
        expected_source=None,
        intent_taken_at=None,
        step_of=None,
    )
    make_primary_patches.schedule.assert_called_once()
    key, start = make_primary_patches.schedule.call_args.args
    assert key == f"workspace-move:{move['move_id']}"
    await start()
    make_primary_patches.manager.run_accepted_move.assert_awaited_once_with(move)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("step", "code", "status"),
    [
        ("flip", "move_in_progress", 409),
        ("flip", "target_unavailable", 409),
        ("flip", "not_found", 404),
        ("claim", "not_movable", 409),
        ("claim", "turn_active", 409),
        ("claim", "move_in_progress", 409),
    ],
)
async def test_make_primary_refusals_answer_in_the_move_outcome_shape(
    client, make_primary_patches, step, code, status
):
    from src.server.database.workspace_move import MoveRefused

    make_primary_patches.flip.return_value = False
    getattr(make_primary_patches, step).side_effect = MoveRefused(code)

    resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/make-primary")

    assert resp.status_code == status
    detail = resp.json()["detail"]
    assert detail["code"] == code
    assert isinstance(detail["message"], str) and detail["message"]
    assert detail["files"] == []
    make_primary_patches.schedule.assert_not_called()


@pytest.mark.asyncio
async def test_make_primary_from_the_backup_moves_home_from_it(
    client, make_primary_patches
):
    """Home's computer is a machine that can't be reached, so Home is laid on
    the new primary from its last backup."""
    make_primary_patches.flip.return_value = False

    resp = await client.post(
        f"/api/v1/computers/{COMPUTER_ID}/make-primary", json={"from_backup": True}
    )

    assert resp.status_code == 202
    assert make_primary_patches.claim.await_args.kwargs["from_backup"] is True


@pytest.mark.asyncio
async def test_make_primary_left_unsaid_lays_home_from_backup_when_its_machine_is_away(
    client, make_primary_patches
):
    """A client that does not say where Home comes from gets the server's
    judgement: from its backup, since the machine it is on can't hand over."""
    make_primary_patches.flip.return_value = False
    away = {"computer_id": "mac", "kind": "ssh", "status": "running"}
    make_primary_patches.home.return_value = away

    with patch(
        "src.server.services.ssh_tunnel_reach.computer_unreachable",
        AsyncMock(side_effect=lambda computer: computer is away),
    ):
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/make-primary")

    assert resp.status_code == 202
    assert make_primary_patches.claim.await_args.kwargs["from_backup"] is True


@pytest.mark.asyncio
async def test_make_primary_refuses_a_machine_whose_tunnel_is_down(
    client, make_primary_patches
):
    """It could hold neither Home nor new workspaces until it connects."""
    with patch(
        "src.server.services.ssh_tunnel_reach.computer_unreachable",
        AsyncMock(side_effect=lambda computer: computer is make_primary_patches.target.return_value),
    ):
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/make-primary")

    assert resp.status_code == 409
    assert resp.json()["detail"]["code"] == "target_unreachable"
    make_primary_patches.flip.assert_not_awaited()
    make_primary_patches.claim.assert_not_awaited()


@pytest.mark.asyncio
async def test_make_primary_is_the_apps_alone(pat_client, make_primary_patches):
    resp = await pat_client.post(f"/api/v1/computers/{COMPUTER_ID}/make-primary")

    assert resp.status_code == 403
    make_primary_patches.flip.assert_not_awaited()


@pytest.mark.asyncio
async def test_make_primary_refuses_a_computer_whose_files_are_not_backed_up(
    client, make_primary_patches
):
    from src.server.database.workspace_move import MoveRefused

    make_primary_patches.flip.side_effect = MoveRefused("not_backed_up")

    resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/make-primary")

    assert resp.status_code == 409
    assert resp.json()["detail"]["code"] == "not_backed_up"
    make_primary_patches.claim.assert_not_awaited()


@pytest.mark.asyncio
async def test_make_primary_can_turn_backup_on_in_the_same_request(
    client, make_primary_patches, sample_computer_dict
):
    mac = sample_computer_dict(
        computer_id=COMPUTER_ID, kind="ssh", is_primary=False, files_backup=False
    )
    order = []
    turn_on = AsyncMock(side_effect=lambda *a: order.append("backup") or {**mac})
    make_primary_patches.flip.side_effect = lambda *a, **k: order.append("flip") or True
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=mac)),
        patch("src.server.app.computers.set_computer_files_backup", turn_on),
    ):
        resp = await client.post(
            f"/api/v1/computers/{COMPUTER_ID}/make-primary", json={"turn_on_backup": True}
        )

    assert resp.status_code == 200
    turn_on.assert_awaited_once_with(COMPUTER_ID, True)
    assert order == ["backup", "flip"]


@pytest.mark.asyncio
async def test_make_primary_is_refused_on_another_users_computer(
    client, make_primary_patches, sample_computer_dict
):
    with patch(
        "src.server.app.computers.get_computer",
        AsyncMock(return_value=sample_computer_dict(computer_id=COMPUTER_ID, user_id=OTHER_USER)),
    ):
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/make-primary")

    assert resp.status_code == 403
    make_primary_patches.flip.assert_not_awaited()
    make_primary_patches.claim.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_computer_token_cannot_create_a_computer():
    """A computer it made would hold a token of its own, which outlives
    revoking this one."""
    from src.server.app.computers import router
    from tests.unit.server.dependencies.reach_world import act_as_computer

    app = create_test_app(router)
    act_as_computer(app)
    with patch("src.server.app.computers._sandbox_config") as config:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            resp = await c.post("/api/v1/computers", json={"name": "Spare"})

    assert resp.status_code == 403
    assert "add or pair a computer" in resp.json()["detail"]["message"]
    config.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("status, saved, code", [
    ("running", False, 409), ("stopped", False, 409), ("stopped", True, 200)
])
async def test_ssh_runtime_change(client, computer, status, saved, code):
    previous = {"host": "machine", "username": "me", "os": "Linux"}
    row = {**computer, "computer_id": UUID(COMPUTER_ID), "kind": "ssh", "status": status, "provider_config": previous}
    choice = {"runtime_profile": "minimal", "reuse_dependencies": True}
    updated = {**row, "provider_config": {**previous, **choice}}
    with (
        patch("src.server.services.ssh_computer_info.profiles_available", return_value=True),
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=row)),
        patch("src.server.services.ssh_runtime_settings.update_ssh_runtime", AsyncMock(return_value=updated if saved else None)) as write,
        patch("src.server.app.computers.count_live_workspaces_by_computer", AsyncMock(return_value={})),
    ):
        resp = await client.put(f"/api/v1/computers/{COMPUTER_ID}/ssh/runtime", json=choice)
    assert resp.status_code == code
    if status == "running":
        write.assert_not_awaited()
    else:
        write.assert_awaited_once_with(COMPUTER_ID, user_id=USER, expected=previous, choice=choice)
    if saved:
        assert resp.json()["ssh"]["runtime_profile"] == "minimal"
        assert resp.json()["ssh"]["reuse_dependencies"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("busy", [False, True])
@pytest.mark.parametrize("action", ["repair", "upgrade", "add", "remove"])
async def test_restart_linux_runtime(client, computer, busy, action):
    from contextlib import asynccontextmanager
    from src.server.services.computer_manager._repair import ComputerRepairMixin
    from src.server.services.computer_manager._lifecycle import ComputerHasWork

    previous = {"host": "machine", "username": "me", "os": "Linux",
                "runtime_profile": "minimal", "reuse_dependencies": True}
    body = None
    if action in ("add", "remove"):
        previous["runtime_options"] = ["documents"]
        body = {"options": ["images", "documents"] if action == "add" else ["images"]}
    row = {**computer, "kind": "ssh", "status": "running", "provider_config": previous}
    stopped = {**row, "status": "stopped"}

    @asynccontextmanager
    async def lock(_):
        yield True

    manager = ComputerRepairMixin()
    manager._machine_decision_lock = lock
    runtime = AsyncMock()
    manager._ssh_runtime = AsyncMock(return_value=runtime)
    manager._machine_has_active_tasks = AsyncMock(return_value=False)
    manager.stop_computer = AsyncMock(side_effect=ComputerHasWork("busy") if busy else None)
    manager.retire_computer_session_if_present = AsyncMock()
    with (
        patch("src.server.database.runtime_upgrade.enqueue", AsyncMock(return_value=True)) as enqueue,
        patch("src.server.services.runtime_upgrade.schedule") as schedule,
        patch("src.server.services.ssh_computer_info.profiles_available", return_value=True),
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=row)),
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch("src.server.services.computer_manager._repair.get_computer", AsyncMock(side_effect=[row, stopped])),
        patch("src.server.services.computer_manager._repair.update_ssh_runtime", AsyncMock(return_value=stopped)) as write,
        patch("src.server.app.computers._schedule_claimed_start", AsyncMock(return_value="starting")) as start,
    ):
        route = "upgrade" if body else action
        resp = await client.post(f"/api/v1/computers/{COMPUTER_ID}/ssh/runtime/{route}", json=body)
    if action in ("upgrade", "add"):
        assert resp.status_code == 202 and resp.json()["status"] == "running"
        enqueue.assert_awaited_once_with(row, ("documents", "images") if action == "add" else ())
        schedule.assert_called_once_with(COMPUTER_ID)
        runtime.prepare_upgrade.assert_not_awaited()
        manager.stop_computer.assert_not_awaited()
        start.assert_not_awaited()
        return
    enqueue.assert_not_awaited()
    if action == "remove":
        runtime.prepare_upgrade.assert_not_awaited()
        manager.stop_computer.assert_not_awaited()
    if busy or action == "remove":
        assert resp.status_code == 409
        write.assert_not_awaited()
        runtime.request_repair.assert_not_awaited()
        start.assert_not_awaited()
    elif action == "repair":
        assert resp.status_code == 202 and resp.json()["status"] == "starting"
        runtime.request_repair.assert_awaited_once_with()
        write.assert_not_awaited()
        start.assert_awaited_once_with(COMPUTER_ID)


@pytest.mark.asyncio
async def test_upgrade_preserves_start_failure_when_rollback_fails(computer):
    from contextlib import nullcontext
    from src.server.services.computer_manager import _repair

    manager = _repair.ComputerRepairMixin()
    manager._ssh_runtime = AsyncMock()
    manager._machine_has_active_tasks = AsyncMock(return_value=False)
    manager._machine_decision_lock = lambda _: nullcontext(True)
    manager._repair_row = AsyncMock(return_value={"provider_config": {"runtime_profile": "minimal"}})
    manager._forget_machine_handles = AsyncMock()
    start = AsyncMock(side_effect=RuntimeError("start failed"))
    with (
        patch.object(_repair, "update_ssh_runtime", AsyncMock(side_effect=[
            {"provider_config": {"runtime_profile": "full"}}, RuntimeError("rollback failed")
        ])) as write,
        pytest.raises(RuntimeError, match="start failed"),
    ):
        await manager.upgrade_ssh_runtime(computer, start=start)
    assert write.await_count == 2


@pytest.mark.asyncio
async def test_runtime_scanner_resumes_pending_upgrades_unless_draining():
    from src.server.services import runtime_upgrade as worker

    with (
        patch.object(worker.jobs, "outstanding", AsyncMock(return_value=[COMPUTER_ID])) as outstanding,
        patch.object(worker, "schedule") as schedule,
        patch.object(worker, "draining", side_effect=[True, False]),
    ):
        scanner = worker.RuntimeUpgradeScanner()
        await scanner.sweep_once()
        outstanding.assert_not_awaited()
        await scanner.sweep_once()
        schedule.assert_called_once_with(COMPUTER_ID)


@pytest.mark.asyncio
async def test_online_upgrade_resumes_when_idle_and_rechecks_the_latest_intent():
    from contextlib import nullcontext
    from src.server.services import runtime_upgrade as worker

    row = {"computer_id": COMPUTER_ID, "user_id": USER, "status": "running", "provider_config": {}}
    job = dict(id="ticket", source=worker.jobs.source(row), phase="preparing", options=["images"])
    row["config"] = {"runtime_upgrade": job}
    manager = AsyncMock()
    manager._machine_has_active_tasks.side_effect = [True, False]
    async def advance(cid, previous, phase, **changes):
        assert row["config"]["runtime_upgrade"] == previous
        row["config"]["runtime_upgrade"] = dict(previous, phase=phase, **changes)
        return True

    with (
        patch.object(worker, "try_own_session_lock", lambda key: nullcontext(True)),
        patch.object(worker, "get_computer", AsyncMock(return_value=row)),
        patch.object(worker.jobs, "advance", advance),
        patch("src.server.services.computer_manager.ComputerManager.get_instance", return_value=manager),
    ):
        await worker.resume(COMPUTER_ID)
        assert row["config"]["runtime_upgrade"]["phase"] == "waiting"
        manager.upgrade_ssh_runtime.assert_not_awaited()
        await worker.resume(COMPUTER_ID)
        manager.prepare_ssh_upgrade.assert_awaited_once_with(row, ("images",), operation="ticket")
        decided = manager.upgrade_ssh_runtime.await_args.args[0]
        assert decided["config"]["runtime_upgrade"]["phase"] == "switching"
        assert manager.upgrade_ssh_runtime.await_args.kwargs["options"] == ("images",)


@pytest.mark.asyncio
async def test_marker_failure_restarts_running_machine_and_preserves_error():
    from contextlib import nullcontext
    from src.server.services.computer_manager._repair import ComputerRepairMixin

    manager = ComputerRepairMixin()
    manager._machine_decision_lock = lambda cid: nullcontext(True)
    manager._repair_row = AsyncMock(return_value={"status": "stopped"})
    runtime = AsyncMock()
    runtime.request_repair.side_effect = RuntimeError("marker failed")
    manager._ssh_runtime = AsyncMock(return_value=runtime)
    start = AsyncMock(side_effect=RuntimeError("restart failed"))
    with pytest.raises(RuntimeError, match="marker failed"):
        await manager.repair_ssh_runtime({"computer_id": COMPUTER_ID, "status": "running"}, start=start)
    start.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("method,enabled,code", [("GET", True, 200), ("POST", True, 200), ("POST", False, 403)])
async def test_computer_browser_installation(browser_client, computer, method, enabled, code):
    row = {
        **computer, "kind": "ssh", "status": "running",
        "provider_config": {"host": "machine", "username": "me", "os": "Linux", "runtime_profile": "minimal"},
    }
    with (
        patch("src.server.services.ssh_computer_info.profiles_available", return_value=True),
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=row)),
        patch("src.server.app.computers_browser.user_feature_enabled", AsyncMock(return_value=enabled)),
        patch("src.server.services.browser_view.browser_installation", AsyncMock(return_value="missing")) as setup,
    ):
        resp = await browser_client.request(method, f"/api/v1/computers/{COMPUTER_ID}/ssh/runtime/browser")
    assert resp.status_code == code
    if enabled:
        setup.assert_awaited_once_with(row, start=method == "POST")
    else:
        setup.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(("distro", "asked"), [("Windows (Ubuntu 24.04 LTS)", True), ("Ubuntu 24.04 LTS", False)])
async def test_only_a_windows_pc_is_asked_how_it_starts(client, computer, distro, asked):
    from src.server.services.computer_manager._repair import ComputerRepairMixin

    row = {**computer, "kind": "ssh", "status": "running", "config": {"machine": {"distro": distro, "arch": "x86_64"}},
           "provider_config": {"host": "pc", "username": "me", "os": "Linux", "helper": True}}
    health = dict(python=True, packages=True, tools=True, files=True, browser=False)
    manager = ComputerRepairMixin()
    manager.config = MagicMock()
    runtime = AsyncMock()
    runtime.check_installation.return_value = health
    manager._ssh_runtime = AsyncMock(return_value=runtime)
    with (
        patch("src.server.services.ssh_computer_info.profiles_available", return_value=True),
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=row)),
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch("src.server.services.computer_manager._repair.starts_with_windows", AsyncMock(return_value=False)) as ask,
    ):
        check = await client.post(f"/api/v1/computers/{COMPUTER_ID}/ssh/runtime/check")
        assert check.json() == {**health, "automatic_start": False if asked else None}
        assert ask.await_count == asked
        turned_on = await client.post(f"/api/v1/computers/{COMPUTER_ID}/ssh/automatic-start")
    if asked:
        assert turned_on.json() == {"automatic_start": False}
        ask.assert_awaited_with(runtime, turn_on=True)
    else:
        assert turned_on.status_code == 409
        ask.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["check", "repair", "upgrade", "browser", "dependencies"])
async def test_ssh_runtime_obeys_machine_policy(client, browser_client, computer, action):
    from fastapi import HTTPException

    row = {**computer, "kind": "ssh", "status": "running"}
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=row)),
        patch("src.server.app.computers.account.refuse_machine_use", AsyncMock(side_effect=HTTPException(403))) as gate,
        patch("src.server.app.computers._computer_manager") as manager,
    ):
        api = browser_client if action == "browser" else client
        request = api.get if action == "dependencies" else api.post
        resp = await request(f"/api/v1/computers/{COMPUTER_ID}/ssh/runtime/{action}")
        assert resp.status_code == 403
        gate.assert_awaited_once_with("ssh", USER)
        manager.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["denied", "timeout", "offline", "busy"])
async def test_resume_checks_policy_and_limits_retries(case):
    from contextlib import nullcontext
    from fastapi import HTTPException
    from src.server.services import runtime_upgrade as worker

    row = {"user_id": USER, "provider_config": {}, "status": "running"}
    job = dict(id="a" * 32, source=worker.jobs.source(row), options=[], phase="preparing")
    row["config"] = {"runtime_upgrade": job}
    manager = AsyncMock()
    manager._machine_has_active_tasks.return_value = False
    policy = AsyncMock()
    if case == "denied":
        policy.side_effect = HTTPException(403)
    elif case == "timeout":
        job.update(phase="waiting", deadline=1)
    elif case == "offline":
        manager.prepare_ssh_upgrade.side_effect = worker.SandboxTransientError("offline")
    else:
        job.update(phase="switching")
        manager.upgrade_ssh_runtime.side_effect = worker.ComputerRepairRefused("busy", "busy")
    with (
        patch.object(worker, "try_own_session_lock", lambda key: nullcontext(True)),
        patch.object(worker, "get_computer", AsyncMock(return_value=row)),
        patch.object(worker.account, "refuse_machine_use", policy),
        patch.object(worker.jobs, "advance", AsyncMock()) as advance,
        patch("src.server.services.computer_manager.ComputerManager.get_instance", return_value=manager),
    ):
        await worker.resume(COMPUTER_ID)
        if case in ("offline", "busy"):
            advance.assert_awaited_once_with(COMPUTER_ID, job, job["phase"], retries=1)
            job["retries"] = 2
            await worker.resume(COMPUTER_ID)
        else:
            manager.prepare_ssh_upgrade.assert_not_awaited()
            manager.upgrade_ssh_runtime.assert_not_awaited()
        advance.assert_awaited_with(COMPUTER_ID, job, "failed")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "ok",
        "stopped",
        "direct",
        "mac",
        "old",
        "invalid",
        "duplicate",
        "null",
        "conflict",
        "coercion",
    ],
)
async def test_read_system_dependencies(client, computer, case):
    config = {
        "host": "linux",
        "os": "Darwin" if case == "mac" else "Linux",
        "username": "dev",
        "helper": case != "direct",
    }
    row = {
        **computer,
        "kind": "ssh",
        "status": "stopped" if case == "stopped" else "running",
        "provider_config": config,
    }
    report = json.loads(Path("web/src/lib/__tests__/__fixtures__/inventory.json").read_text())
    if case == "invalid":
        report["programs"][0]["name"] = "git; extra"
    if case == "duplicate":
        report["programs"][0] = report["programs"][1]
    if case == "conflict":
        report["programs"][0]["status"] = "missing"
    if case == "coercion":
        report["apt"] = 1
    if case == "null":
        report = None
    manager = AsyncMock()
    manager.ssh_system_dependencies.return_value = (
        None if case == "old" else json.dumps(report).encode()
    )
    with (
        patch(
            "src.server.services.ssh_computer_info.profiles_available",
            return_value=False,
        ),
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=row)),
        patch("src.server.app.computers._computer_manager", return_value=manager),
    ):
        resp = await client.get(
            f"/api/v1/computers/{COMPUTER_ID}/ssh/runtime/dependencies"
        )
    if case in ("stopped", "direct", "mac"):
        assert resp.status_code == 409
        manager.ssh_system_dependencies.assert_not_awaited()
    elif case in ("invalid", "duplicate", "null", "conflict", "coercion"):
        assert resp.status_code == 502
        assert "extra" not in resp.text
    else:
        assert resp.status_code == 200
        assert resp.json() == (None if case == "old" else report)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode", ["control", "old", "failed", "expired", "forbidden", "wrong-pin", "replay", "tampered"]
)
async def test_tunnel_inventory_route(client, computer, mode):
    contract = Path("helper/contract")
    pin = (contract / "inventory-host.pub").read_text().strip()
    row = {
        **computer,
        "user_id": OTHER_USER if mode == "forbidden" else USER,
        "kind": "ssh",
        "status": "running",
        "provider_config": {
            "helper": True, "os": "linux", "tunnel": "test-tunnel",
            "host_key": _HOST_KEY if mode == "wrong-pin" else pin,
        },
    }
    messages = (contract / "control-from-helper").read_text().splitlines()
    answer = next(m for m in map(json.loads, messages) if m["type"] == "inventory_v1")
    inventory = json.loads(answer["report"])
    if mode == "replay":
        answer["id"] = "different-delivery"
    if mode == "tampered":
        answer["report"] += " "
    manager = AsyncMock()
    via_ssh = {**inventory, "helper_version": "ssh-only"}
    manager.ssh_system_dependencies.return_value = json.dumps(via_ssh).encode()
    with (
        patch("src.server.app.computers.get_computer", AsyncMock(return_value=row)),
        patch("src.server.app.computers._computer_manager", return_value=manager),
        patch(
            "src.server.database.helper_inventory.request",
            AsyncMock(return_value=None if mode == "old" else 1),
        ) as request,
        patch(
            "src.server.database.helper_inventory.result",
            AsyncMock(
                side_effect=TimeoutError if mode == "expired" else None,
                return_value={} if mode == "failed" else answer,
            ),
        ) as result,
    ):
        response = await client.get(
            f"/api/v1/computers/{COMPUTER_ID}/ssh/runtime/dependencies"
        )
    if mode == "forbidden":
        assert response.status_code == 403
        request.assert_not_awaited()
    else:
        request.assert_awaited_once_with(
            "test-tunnel", COMPUTER_ID, USER, host_key=row["provider_config"]["host_key"]
        )
        if mode == "expired":
            assert response.status_code == 504
        else:
            assert response.status_code == 200
            assert response.json() == (inventory if mode == "control" else via_ssh)
    if mode == "old":
        result.assert_not_awaited()
    if mode in {"control", "expired", "forbidden"}:
        manager.ssh_system_dependencies.assert_not_awaited()
    else:
        manager.ssh_system_dependencies.assert_awaited_once_with(row)
