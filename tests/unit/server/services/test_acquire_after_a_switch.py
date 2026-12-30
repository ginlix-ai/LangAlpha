"""A computer's settings can change between a request's first read of its row
and the machine lock: a repair or a runtime switch stops it, saves them and
starts it again under the same id and ref. What the acquire connects, keeps or
hands its sync comes from a read made under the lock."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.config.core import SSHConfig
from src.server.services.computer_manager import ComputerManager
from tests.computer_manager_patch import cm_patch

_LIFECYCLE = "src.server.services.computer_manager._lifecycle"
WS = "22222222-2222-2222-2222-222222222222"
CID = "11111111-1111-1111-1111-111111111111"
MINIMAL = {"host": "h", "username": "dev", "runtime_profile": "minimal"}
FULL = {**MINIMAL, "runtime_profile": "full"}


def _computer(provider_config, **fields):
    return {
        "computer_id": CID,
        "user_id": "user-1",
        "kind": "ssh",
        "root_dir": "/srv/la",
        "provider_ref": "ref",
        "provider_config": provider_config,
        "status": "running",
        **fields,
    }


def _workspace(status, **fields):
    return {"workspace_id": WS, "user_id": "user-1", "status": status, "sandbox_id": "ref", **fields}


def _session(provider_config):
    session = MagicMock()
    session._initialized = True
    session.sandbox.sandbox_id = "ref"
    session.sandbox.is_ready.return_value = True
    session.config.filesystem.working_directory = "/srv/la"
    session.config.sandbox.ssh = SSHConfig.model_validate(provider_config)
    return session


@pytest.fixture
def manager(monkeypatch):
    """One whose request read the row on Minimal, before the lock."""
    manager = ComputerManager(MagicMock())
    before = manager._binding_from_computer(WS, _computer(MINIMAL))
    manager.resolve_binding = AsyncMock(return_value=before)
    manager._complete_phase2_sync = AsyncMock(side_effect=lambda _b, session, **_k: session)
    monkeypatch.setattr(f"{_LIFECYCLE}.refuse_machine_use", AsyncMock())
    return manager


@pytest.mark.asyncio
@pytest.mark.parametrize("held", [FULL, MINIMAL], ids=["the-new-start's", "the-old-one"])
async def test_a_kept_session_is_judged_by_the_row_as_it_is_now(manager, held):
    """The first of two requests waiting out the stop starts the computer on
    Full. The second must not retire that session for its own older read, nor
    keep one that is on Minimal still, and asks after the tunnel in use now."""
    session = _session(held)
    manager._put_session(CID, session)
    manager._attach_running_session = AsyncMock(return_value=(_session(FULL), True))
    row = _computer(FULL)
    identity = {
        "status": "running",
        "sandbox_id": "ref",
        "provider_ref": "ref",
        "computer_status": "running",
        "computer_kind": "ssh",
        "computer_root_dir": row["root_dir"],
        "computer_provider_config": FULL,
    }
    with (
        patch("src.server.services.ssh_tunnel_reach.refuse_if_tunnel_down") as reach,
        cm_patch("db_get_workspace_identity", AsyncMock(return_value=identity)),
        cm_patch("db_get_workspace", AsyncMock(return_value=_workspace("running"))),
        patch(f"{_LIFECYCLE}.get_computer", AsyncMock(return_value=row)),
    ):
        got = await manager._acquire_session(WS)

    assert (got is session) is (held is FULL)
    if held is FULL:
        reach.assert_awaited_once_with(CID, "ssh", FULL)
    else:
        assert manager._attach_running_session.await_args.args[0].provider_config == FULL


@pytest.mark.asyncio
async def test_a_start_and_its_sync_use_what_the_claim_read(manager):
    """The start connects on the claimed row's settings, and its Phase 2 gets
    that row's binding and the workspace versions read with the claim."""
    from harness.core.session import Session

    connected: list = []

    async def initialize_lazy(session, **_k):
        session._initialized, session.sandbox = True, MagicMock(sandbox_id="ref")
        connected.append(session.config)

    manager._core_config_for = lambda binding: binding.provider_config
    manager._compute_sandbox_config_hash = lambda *_a: "hash"
    manager._host_unavailable_policy = MagicMock()
    manager._claim_start_with_capacity = AsyncMock(
        return_value={**_computer(FULL, status="starting"), "start_claim_id": "claim-1"}
    )
    manager._computer_start_heartbeat = MagicMock()
    before = _workspace("stopped", mcp_config_version=1, platform_secret_version=1)
    claimed = _workspace(
        "starting",
        mcp_config_version=2,
        platform_secret_version=3,
        config={"sandbox_config_hash": "hash"},
    )
    with (
        cm_patch("db_get_workspace", AsyncMock(side_effect=[before, claimed])),
        patch.object(Session, "__init__", _bare_session),
        patch.object(Session, "initialize_lazy", initialize_lazy),
        patch.dict("harness.core.session.SessionManager._sessions", clear=True),
        patch(f"{_LIFECYCLE}.update_workspace_status", AsyncMock(return_value=claimed)),
    ):
        await manager._acquire_session(WS)

    assert connected == [FULL]
    sync = manager._complete_phase2_sync.await_args
    assert sync.args[0].provider_config == FULL
    assert sync.kwargs["ws_mcp_version"] == 2
    assert sync.kwargs["ws_platform_secret_version"] == 3


def _bare_session(self, _label, config, **_k):
    self.config, self._initialized, self.sandbox = config, False, None
