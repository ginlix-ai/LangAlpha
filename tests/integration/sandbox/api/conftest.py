"""API integration test fixtures: real Sandbox + mocked DB/auth.

Self-contained conftest that wires a real Sandbox (backed by MemoryProvider)
to FastAPI workspace endpoint routers via httpx.AsyncClient. Database and auth
layers are mocked so tests exercise the full sandbox-to-HTTP path without
external infrastructure.
"""

from __future__ import annotations

from contextlib import nullcontext
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

# Imported before the fixtures below patch src.server.database.workspace:
# a module first imported while that patch is live (``patch`` imports its
# target) binds the mock for the rest of the session, and a later test that
# reaches the real database, such as test_message_hot_path, gets this file's
# workspace row instead.
import src.server.app.workspace_files.crud  # noqa: F401
import src.server.services.warm_files  # noqa: F401
import src.server.services.workspace_files  # noqa: F401
from tests.conftest import create_test_app
from tests.integration.sandbox.conftest import _make_core_config
from tests.integration.sandbox.memory_provider import MemoryProvider
from harness.core.project_context import ProjectContext
from harness.core.sandbox.sandbox import Sandbox

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

TEST_USER_ID = "test-user-123"
TEST_WS_ID = "ws-test-001"
TEST_COMPUTER_ID = "cmp-test-001"
TEST_PROJECT = ProjectContext(TEST_WS_ID, "api-test-ab12")


def _make_workspace(status="running", **overrides):
    ws = {
        "id": TEST_WS_ID,
        "user_id": TEST_USER_ID,
        "workspace_id": TEST_WS_ID,
        "computer_id": TEST_COMPUTER_ID,
        "dir_name": TEST_PROJECT.dir_name,
        "status": status,
        "sandbox_id": "sb-123",
        "created_at": "2026-01-01T00:00:00Z",
    }
    ws.update(overrides)
    return ws


@pytest.fixture(autouse=True)
def _no_secret_db_lookup(monkeypatch):
    """Keep DB reads mocked while exercising redaction on real sandbox files."""
    monkeypatch.setattr(
        "src.server.utils.secret_redactor._connector_secret_literals",
        AsyncMock(return_value={}),
    )
    monkeypatch.setattr(
        "src.server.database.workspace.get_workspace",
        AsyncMock(return_value=_make_workspace()),
    )
    monkeypatch.setattr(
        "src.server.database.user_vault_secrets.get_user_secrets_decrypted",
        AsyncMock(return_value={}),
    )


@pytest.fixture
def sandbox_base_dir(tmp_path):
    d = tmp_path / "sandboxes"
    d.mkdir()
    return str(d)


@pytest_asyncio.fixture
async def sandbox(sandbox_base_dir):
    """Self-contained Sandbox backed by MemoryProvider."""
    provider = MemoryProvider(base_dir=sandbox_base_dir)
    config = _make_core_config(working_directory=sandbox_base_dir)
    with patch(
        "harness.core.sandbox.sandbox.create_provider",
        return_value=provider,
    ):
        sb = Sandbox(config)
        await sb.setup_sandbox_workspace(dir_name=TEST_PROJECT.dir_name)
        actual_work_dir = await sb.runtime.fetch_working_dir()
        sb.config.filesystem.working_directory = actual_work_dir
        sb.config.filesystem.allowed_directories = [actual_work_dir, "/tmp"]
        yield sb
        try:
            await sb.cleanup()
        except Exception:
            pass


@pytest_asyncio.fixture
async def mock_session(sandbox):
    """Mock session object with real sandbox."""
    session = MagicMock()
    session.sandbox = sandbox
    session.mcp_registry = MagicMock()
    session.mcp_registry.connectors = MagicMock()
    session.mcp_registry.connectors.keys.return_value = ["fmp", "sec"]
    return session


@pytest_asyncio.fixture
async def files_client(mock_session, sandbox):
    """httpx client wired to workspace_files router with real sandbox."""
    from src.server.app.workspace_files import router

    app = create_test_app(router)

    mock_manager = MagicMock()
    mock_manager.get_session_for_workspace = AsyncMock(return_value=mock_session)
    mock_manager._sessions = {TEST_WS_ID: mock_session}
    mock_manager.config = MagicMock()
    mock_manager.config.to_core_config.return_value = sandbox.config

    # The dual-router package resolves sessions from three modules — patch
    # WorkspaceManager at every import site or the real singleton gets hit.
    # The row is read twice: once for ownership, and again after acquisition.
    workspace = AsyncMock(return_value=_make_workspace())
    with (
        patch("src.server.app.workspace_files.crud.db_get_workspace", workspace),
        patch("src.server.services.workspace_files.db_get_workspace", workspace),
        # The folder hold is an advisory lock; the database is mocked here.
        patch(
            "src.server.services.workspace_files.workspace_folder_in_use",
            lambda _workspace_id, *, changing=False: nullcontext(),
        ),
        patch("src.server.app.workspace_files.crud.WorkspaceManager") as MockWM,
        patch(
            "src.server.services.workspace_files.WorkspaceManager"
        ) as MockWMShared,
        patch(
            "src.server.services.warm_files.WorkspaceManager"
        ) as MockWMServe,
    ):
        MockWM.get_instance.return_value = mock_manager
        MockWMShared.get_instance.return_value = mock_manager
        MockWMServe.get_instance.return_value = mock_manager
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as client:
            yield client, sandbox


def _make_computer(status="running", **overrides):
    comp = {
        "computer_id": TEST_COMPUTER_ID,
        "user_id": TEST_USER_ID,
        "kind": "daytona",
        "provider_ref": "sb-123",
        "name": "My computer",
        "is_primary": True,
        "status": status,
        "resource_tier": "standard",
        "is_always_on": False,
        "root_dir": "/home/workspace",
        "last_activity_at": None,
        "stopped_at": None,
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-01T00:00:00Z",
        "config": {},
    }
    comp.update(overrides)
    return comp


@pytest_asyncio.fixture
async def computers_client():
    """Exercise mounted lifecycle routes with a mocked computer manager."""
    from src.server.app.computers import router

    app = create_test_app(router)

    session = MagicMock()
    session.sandbox = MagicMock()
    session.sandbox.sandbox_id = "sb-123"

    manager = MagicMock()
    manager.get_session_for_computer = AsyncMock(return_value=session)
    manager.cached_session_for_computer = MagicMock(return_value=session)
    manager.start_computer = AsyncMock(return_value=_make_computer())
    manager.stop_computer = AsyncMock(return_value=_make_computer("stopped"))
    manager.archive_computer = AsyncMock(return_value=_make_computer("stopped"))
    # The spec route answers 202 and runs the change later; a same-tier request
    # is the synchronous 200 shortcut the precheck reports.
    manager.precheck_computer_spec = AsyncMock(return_value=True)
    manager.set_computer_always_on = AsyncMock(return_value=_make_computer())

    with (
        patch(
            "src.server.app.computers.get_computer",
            AsyncMock(return_value=_make_computer()),
        ),
        patch(
            "src.server.app.computers.get_computers_for_user",
            AsyncMock(return_value=[_make_computer()]),
        ),
        patch(
            "src.server.app.computers._computer_manager", return_value=manager
        ),
        patch(
            "src.server.app.computers._stand_in_host", AsyncMock(return_value=None)
        ),
        patch(
            "src.server.app.computers.latest_computer_moves", AsyncMock(return_value={})
        ),
    ):
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as client:
            yield client, manager


@pytest_asyncio.fixture
async def sandbox_client(mock_session, sandbox):
    """httpx client wired to workspace_sandbox router with real sandbox."""
    from src.server.app.workspace_sandbox import router

    app = create_test_app(router)

    mock_manager = MagicMock()
    mock_manager.get_session_for_workspace = AsyncMock(return_value=mock_session)
    mock_manager._sessions = {TEST_WS_ID: mock_session}
    mock_manager.config = MagicMock()
    mock_manager.config.to_core_config.return_value = sandbox.config

    with (
        patch(
            "src.server.services.workspace_files.db_get_workspace",
            AsyncMock(return_value=_make_workspace()),
        ),
        patch("src.server.app.workspace_sandbox.WorkspaceManager") as MockWM,
    ):
        MockWM.get_instance.return_value = mock_manager
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as client:
            yield client, sandbox
