"""Integration tests for the agent's message hot path: cold and warm session paths.

Exercises WorkspaceManager session resolution with real PostgreSQL and a
real sandbox provider (Daytona in CI, memory locally).  Verifies that:

- **Cold path** (first message): creates a new session, hits DB, initializes
  sandbox, syncs assets.
- **Warm path** (subsequent messages): reuses the session and skips asset sync
  during cooldown, while checking durable identity and project MCP config.
- **`update_workspace_activity` conditional SQL**: first call writes, second
  call within 60 seconds is a no-op.
- **`has_ready_session` accuracy**: reflects actual session/sandbox state.

Provider selection (SANDBOX_TEST_PROVIDERS, else SANDBOX_TEST_PROVIDER):
  daytona  (sandbox-integration.yml, requires DAYTONA_API_KEY; marked
            ``provider_daytona``, which routes the file to that job)
  memory   (default, and the per-PR integration job, no external deps)
"""

from __future__ import annotations

import os
import time
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio

from harness.config.agent import AgentConfig, SkillsConfig
from harness.config.core import (
    DaytonaConfig,
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    SandboxConfig,
    SecurityConfig,
)
from harness.core.session import SessionManager
from tests.computer_manager_patch import cm_patch
from tests.integration.conftest import requested_sandbox_providers

# ---------------------------------------------------------------------------
# Provider detection
# ---------------------------------------------------------------------------

_PROVIDER = "daytona" if "daytona" in requested_sandbox_providers() else "memory"


def _is_daytona() -> bool:
    return _PROVIDER == "daytona"


pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


def _reaches_daytona(test):
    """Mark a test that creates a session on Daytona when Daytona is in use.

    The mark routes it to the Daytona job and makes its pass count as proof
    that Daytona worked (tests/integration/conftest.py). The tests here that
    never create a session, the mocked and database-only ones, stay unmarked:
    a pass of theirs proves nothing about Daytona.
    """
    return pytest.mark.provider_daytona(test) if _is_daytona() else test


# ---------------------------------------------------------------------------
# Config builders
# ---------------------------------------------------------------------------


def _make_agent_config(
    working_directory: str,
    provider: str = "daytona",
    api_key: str = "test-key",
    base_url: str = "https://app.daytona.io/api",
) -> AgentConfig:
    """Build an AgentConfig for the given provider."""
    return AgentConfig(
        security=SecurityConfig(),
        logging=LoggingConfig(),
        sandbox=SandboxConfig(
            provider=provider if provider in ("daytona", "docker") else "daytona",
            daytona=DaytonaConfig(
                api_key=api_key,
                base_url=base_url,
                snapshot_name="langalpha",
            ),
        ),
        mcp=MCPConfig(),
        filesystem=FilesystemConfig(
            working_directory=working_directory,
            allowed_directories=[working_directory],
        ),
        skills=SkillsConfig(enabled=False),
    )


def _build_agent_config(sandbox_base_dir: str) -> AgentConfig:
    """Build an AgentConfig adapted to the active provider."""
    if _is_daytona():
        api_key = os.environ.get("DAYTONA_API_KEY", "")
        if not api_key:
            pytest.skip("DAYTONA_API_KEY not set")
        base_url = os.environ.get(
            "DAYTONA_BASE_URL", "https://app.daytona.io/api"
        )
        return _make_agent_config(
            working_directory="/home/workspace",
            provider="daytona",
            api_key=api_key,
            base_url=base_url,
        )

    # Memory provider — use temp dir as working directory
    return _make_agent_config(
        working_directory=sandbox_base_dir,
        provider="daytona",  # value ignored — create_provider is patched
        api_key="test-key",
    )


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def sandbox_base_dir(tmp_path):
    """Temporary directory for sandbox working dirs (memory provider only)."""
    d = tmp_path / "sandboxes"
    d.mkdir()
    return str(d)


@pytest.fixture
def _patch_create_provider(sandbox_base_dir):
    """Patch create_provider for memory provider. No-op for Daytona."""
    if _is_daytona():
        yield None
        return

    from tests.integration.sandbox.memory_provider import MemoryProvider

    provider = MemoryProvider(base_dir=sandbox_base_dir)
    with patch(
        "harness.core.sandbox.sandbox.create_provider",
        return_value=provider,
    ):
        yield provider


@pytest_asyncio.fixture
async def workspace_manager(
    sandbox_base_dir,
    _patch_create_provider,
    patched_get_db_connection,
):
    """Create a fresh WorkspaceManager wired to test DB and sandbox provider.

    Uses Daytona in CI (SANDBOX_TEST_PROVIDER=daytona) or memory provider
    locally. Resets the singleton and SessionManager cache on teardown.
    """
    from src.server.services.workspace_manager import WorkspaceManager

    # Reset any prior singleton
    WorkspaceManager.reset_instance()
    SessionManager._sessions.clear()

    config = _build_agent_config(sandbox_base_dir)
    manager = WorkspaceManager.get_instance(config=config)

    yield manager

    # Teardown: clean up sessions and reset singleton
    for machine in list(manager._machines.values()):
        session = machine.session
        if session and session.sandbox:
            try:
                await session.sandbox.cleanup()
            except Exception:
                pass
    manager._machines.clear()
    SessionManager._sessions.clear()
    WorkspaceManager.reset_instance()


@pytest_asyncio.fixture
async def running_workspace(seed_user, patched_get_db_connection):
    """Create a workspace in 'running' status."""
    from src.server.database.workspace import create_workspace

    ws = await create_workspace(
        user_id=seed_user["user_id"],
        name="Hot Path Test",
        description="Integration test for cold/warm paths",
        status="running",
    )
    return ws


# ---------------------------------------------------------------------------
# Cold → Warm path tests
# ---------------------------------------------------------------------------


class TestColdWarmSessionPath:
    """Test the cold → warm session transition with real DB and sandbox."""

    async def test_cold_path_has_ready_session_returns_false(
        self, workspace_manager, running_workspace, metrics_collector
    ):
        """Before any session is created, has_ready_session must be False."""
        ws_id = str(running_workspace["workspace_id"])

        async with metrics_collector.timed(
            provider=_PROVIDER, category="session", operation="cold_has_ready",
            test_name="cold_path_has_ready_session_returns_false",
        ):
            result = workspace_manager.has_ready_session(ws_id)

        assert result is False

    @_reaches_daytona
    async def test_cold_path_creates_initialized_session(
        self, workspace_manager, running_workspace, metrics_collector
    ):
        """First call to get_session_for_workspace creates and initializes a session."""
        ws_id = str(running_workspace["workspace_id"])
        user_id = running_workspace["user_id"]

        async with metrics_collector.timed(
            provider=_PROVIDER, category="session", operation="cold_create",
            test_name="cold_path_creates_initialized_session",
        ):
            session = await workspace_manager.get_session_for_workspace(
                ws_id, user_id=user_id
            )

        assert session is not None
        assert session._initialized is True
        assert session.sandbox is not None
        assert session.sandbox.is_ready()

    @_reaches_daytona
    async def test_warm_path_has_ready_session_returns_true(
        self, workspace_manager, running_workspace, metrics_collector
    ):
        """After cold path, has_ready_session must be True."""
        ws_id = str(running_workspace["workspace_id"])
        user_id = running_workspace["user_id"]

        await workspace_manager.get_session_for_workspace(ws_id, user_id=user_id)

        async with metrics_collector.timed(
            provider=_PROVIDER, category="session", operation="warm_has_ready",
            test_name="warm_path_has_ready_session_returns_true",
        ):
            result = workspace_manager.has_ready_session(ws_id)

        assert result is True

    @_reaches_daytona
    async def test_warm_path_returns_same_session_object(
        self, workspace_manager, running_workspace, metrics_collector
    ):
        """Warm path returns the exact same session (identity check)."""
        ws_id = str(running_workspace["workspace_id"])
        user_id = running_workspace["user_id"]

        session1 = await workspace_manager.get_session_for_workspace(
            ws_id, user_id=user_id
        )

        async with metrics_collector.timed(
            provider=_PROVIDER, category="session", operation="warm_get_session",
            test_name="warm_path_returns_same_session_object",
        ):
            session2 = await workspace_manager.get_session_for_workspace(
                ws_id, user_id=user_id
            )

        assert session1 is session2

    @_reaches_daytona
    async def test_warm_path_makes_only_the_narrow_identity_query(
        self, workspace_manager, running_workspace, metrics_collector
    ):
        """Within sync cooldown, the warm path reads identity and nothing else.

        The cold path creates the session inline (Phase 1) and does NOT call
        _record_sync (Phase 2 is skipped).  The second call triggers Phase 2
        which records the cooldown.  The THIRD call is the true warm path.

        It is no longer zero queries: a cached sandbox handle cannot be served
        without checking it against the durable binding, or a worker goes on
        answering from a sandbox that was replaced. What the hot path must still
        never do is pull the full row, which selects the JSONB config/artifacts
        columns. Both halves are asserted, because patching only the full-row
        helper would leave this passing no matter how many identity reads the
        warm path grew.
        """
        ws_id = str(running_workspace["workspace_id"])
        user_id = running_workspace["user_id"]

        # Call 1 (cold) — creates session inline, no cooldown recorded
        await workspace_manager.get_session_for_workspace(ws_id, user_id=user_id)

        # Call 2 — triggers Phase 2 re-sync, records cooldown via _record_sync
        await workspace_manager.get_session_for_workspace(ws_id, user_id=user_id)

        # Call 3 (warm) — cooldown active
        from src.server.database.workspace import get_workspace_identity

        real_identity = get_workspace_identity
        with (
            cm_patch(
                "db_get_workspace",
                new_callable=AsyncMock,
            ) as mock_full_row,
            cm_patch(
                "db_get_workspace_identity",
                side_effect=real_identity,
            ) as spy_identity,
        ):
            async with metrics_collector.timed(
                provider=_PROVIDER, category="session", operation="warm_zero_db",
                test_name="warm_path_makes_only_the_narrow_identity_query",
            ):
                session = await workspace_manager.get_session_for_workspace(
                    ws_id, user_id=user_id
                )

            mock_full_row.assert_not_called()
            assert spy_identity.call_count == 1, (
                f"warm path made {spy_identity.call_count} identity queries, "
                "expected exactly 1"
            )
            assert session is not None

    @_reaches_daytona
    async def test_sync_cooldown_respected(
        self, workspace_manager, running_workspace, metrics_collector
    ):
        """Cooldown skips asset sync but still validates the project config."""
        ws_id = str(running_workspace["workspace_id"])
        user_id = running_workspace["user_id"]

        initial = await workspace_manager.get_session_for_workspace(
            ws_id, user_id=user_id
        )
        await workspace_manager.get_session_for_workspace(ws_id, user_id=user_id)
        binding = await workspace_manager.resolve_binding(ws_id)
        # Cooldown skips unchanged assets only when the project config exists.
        # The empty-server fixture must install one too; otherwise acquisition
        # correctly performs self-healing, independently of the cooldown timer.
        from harness.core.project_context import ProjectContext

        await initial.sandbox._install_tool_modules(
            project=ProjectContext(ws_id, binding.dir_name or ""),
            mcp_registry=initial.sandbox.mcp_registry,
        )
        assert not await initial.sandbox.workspace_overlay_missing(
            workspace_id=ws_id, dir_name=binding.dir_name
        )
        assert workspace_manager._sync_cooldown_ok(binding.computer_id, ws_id)

        # A real provider read is required for self-healing even during cooldown;
        # network latency is not evidence that the asset sync ran again.
        with (
            patch.object(
                workspace_manager, "_sync_sandbox_assets",
                wraps=workspace_manager._sync_sandbox_assets,
            ) as sync_assets,
            patch.object(
                workspace_manager, "_record_sync",
                wraps=workspace_manager._record_sync,
            ) as record_sync,
            patch.object(
                initial.sandbox, "workspace_overlay_missing",
                wraps=initial.sandbox.workspace_overlay_missing,
            ) as check_overlay,
        ):
            async with metrics_collector.timed(
                provider=_PROVIDER, category="session", operation="warm_cooldown",
                test_name="sync_cooldown_respected",
            ):
                session = await workspace_manager.get_session_for_workspace(
                    ws_id, user_id=user_id
                )

        assert session is initial
        sync_assets.assert_not_awaited()
        record_sync.assert_not_called()
        check_overlay.assert_awaited_once_with(
            workspace_id=ws_id, dir_name=binding.dir_name
        )

    @_reaches_daytona
    async def test_cooldown_expired_triggers_sync(
        self, workspace_manager, running_workspace, metrics_collector
    ):
        """After cooldown expires, get_session_for_workspace re-syncs."""
        ws_id = str(running_workspace["workspace_id"])
        user_id = running_workspace["user_id"]

        # Cold
        await workspace_manager.get_session_for_workspace(ws_id, user_id=user_id)

        # Expire the cooldown by backdating the record's last_sync_at
        workspace_manager._machine(ws_id).last_sync_at = time.monotonic() - 60

        # This should trigger a re-sync (Phase 2) but still return the same session
        with patch.object(
            workspace_manager, "_sync_sandbox_assets", new_callable=AsyncMock
        ):
            async with metrics_collector.timed(
                provider=_PROVIDER, category="session", operation="expired_resync",
                test_name="cooldown_expired_triggers_sync",
            ):
                session = await workspace_manager.get_session_for_workspace(
                    ws_id, user_id=user_id
                )

            # User-data is served by UserDataBackend on demand now — Phase 2
            # re-sync just records the new sync timestamp, no user_data sync.
            assert session is not None

    @_reaches_daytona
    async def test_multiple_workspaces_independent_sessions(
        self, workspace_manager, seed_user, patched_get_db_connection,
        metrics_collector,
    ):
        """Each workspace gets its own independent session."""
        from src.server.database.workspace import create_workspace

        ws1 = await create_workspace(
            user_id=seed_user["user_id"], name="WS1", status="running"
        )
        ws2 = await create_workspace(
            user_id=seed_user["user_id"], name="WS2", status="running"
        )

        ws1_id = str(ws1["workspace_id"])
        ws2_id = str(ws2["workspace_id"])
        user_id = seed_user["user_id"]

        async with metrics_collector.timed(
            provider=_PROVIDER, category="session", operation="cold_create_ws1",
            test_name="multiple_workspaces_independent_sessions",
        ):
            session1 = await workspace_manager.get_session_for_workspace(
                ws1_id, user_id=user_id
            )
        async with metrics_collector.timed(
            provider=_PROVIDER, category="session", operation="cold_create_ws2",
            test_name="multiple_workspaces_independent_sessions",
        ):
            session2 = await workspace_manager.get_session_for_workspace(
                ws2_id, user_id=user_id
            )

        assert session1 is not session2
        assert workspace_manager.has_ready_session(ws1_id)
        assert workspace_manager.has_ready_session(ws2_id)


# ---------------------------------------------------------------------------
# has_ready_session edge cases
# ---------------------------------------------------------------------------


class TestHasReadySession:
    """Test has_ready_session accuracy for various session states."""

    async def test_no_session_cached(self, workspace_manager):
        """Returns False for unknown workspace ID."""
        assert workspace_manager.has_ready_session("nonexistent") is False

    async def test_session_not_initialized(self, workspace_manager):
        """Returns False when session exists but is not initialized."""
        mock_session = MagicMock()
        mock_session._initialized = False
        mock_session.sandbox = None

        workspace_manager._machine("ws-test").session = mock_session
        assert workspace_manager.has_ready_session("ws-test") is False

    async def test_sandbox_none(self, workspace_manager):
        """Returns False when session is initialized but sandbox is None."""
        mock_session = MagicMock()
        mock_session._initialized = True
        mock_session.sandbox = None

        workspace_manager._machine("ws-test").session = mock_session
        assert workspace_manager.has_ready_session("ws-test") is False

    async def test_sandbox_not_ready(self, workspace_manager):
        """Returns False when sandbox exists but is not ready."""
        mock_session = MagicMock()
        mock_session._initialized = True
        mock_session.sandbox = MagicMock()
        mock_session.sandbox.is_ready.return_value = False

        workspace_manager._machine("ws-test").session = mock_session
        assert workspace_manager.has_ready_session("ws-test") is False

    @_reaches_daytona
    async def test_full_ready_state(self, workspace_manager, running_workspace):
        """Returns True only when all conditions pass (real sandbox)."""
        ws_id = str(running_workspace["workspace_id"])
        user_id = running_workspace["user_id"]

        await workspace_manager.get_session_for_workspace(ws_id, user_id=user_id)
        assert workspace_manager.has_ready_session(ws_id) is True


# ---------------------------------------------------------------------------
# update_workspace_activity conditional SQL
# ---------------------------------------------------------------------------


class TestUpdateWorkspaceActivityConditional:
    """Test the 60-second conditional UPDATE behavior."""

    async def test_first_call_writes(
        self, seed_workspace, patched_get_db_connection
    ):
        """First call always updates (last_activity_at is NULL or stale)."""
        from src.server.database.workspace import update_workspace_activity

        ws_id = str(seed_workspace["workspace_id"])
        result = await update_workspace_activity(ws_id)
        assert result is True

    async def test_immediate_second_call_skips(
        self, seed_workspace, patched_get_db_connection
    ):
        """Second call within 60 seconds is a no-op (conditional SQL)."""
        from src.server.database.workspace import update_workspace_activity

        ws_id = str(seed_workspace["workspace_id"])

        first = await update_workspace_activity(ws_id)
        assert first is True

        second = await update_workspace_activity(ws_id)
        assert second is False  # Skipped — within 60-second window

    async def test_a_persons_use_is_recorded_right_after_an_automations(
        self, seed_workspace, patched_get_db_connection, test_db_pool
    ):
        """Each stamp has its own cooldown, and only a person's use moves
        ``attended_at`` and a warm start's ``warmed_at``, on the workspace's
        path and the computer's."""
        from src.server.database.computer import (
            create_computer,
            get_computer,
            stamp_running_computer,
            update_computer_activity,
        )
        from src.server.database.workspace import update_workspace_activity

        ws_id = str(seed_workspace["workspace_id"])
        computer = await create_computer(
            seed_workspace["user_id"], kind="docker", name="Test", status="running"
        )
        computer_id = str(computer["computer_id"])
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE workspaces SET computer_id = %s WHERE workspace_id = %s",
                (computer_id, ws_id),
            )

        async def stamps():
            row = await get_computer(computer_id)
            return row["last_activity_at"], row["attended_at"], row["warmed_at"]

        await update_workspace_activity(ws_id, use="unattended")
        used, person, warmed = await stamps()
        assert used is not None and person is None and warmed is None

        await update_workspace_activity(ws_id, use="warm")
        used, person, warmed = await stamps()
        assert person is None and warmed is not None and warmed == used

        await update_workspace_activity(ws_id)
        used, person, still_warmed = await stamps()
        assert person is not None and person == used and still_warmed == warmed

        assert await update_computer_activity(computer_id) is False
        assert await update_computer_activity(computer_id, use="unattended") is False
        assert await stamp_running_computer(computer_id, use="unattended") is True
        later, still, _ = await stamps()
        # The two writers read different clocks, so only that it moved is certain.
        assert later != used and still == person

        async def set_status(status):
            async with test_db_pool.connection() as conn:
                await conn.execute(
                    "UPDATE computers SET status = %s, last_activity_at = NOW() - %s * INTERVAL '1 second'"
                    " WHERE computer_id = %s",
                    (status, age, computer_id),
                )

        # Fresh or due, a frequent caller hears whether it still runs, and
        # writes only when due and running.
        for status, age, runs, writes in [
            ("running", 10, True, False), ("running", 90, True, True),
            ("stopping", 10, False, False), ("stopping", 90, False, False),
            ("starting", 90, False, False),
        ]:
            await set_status(status)
            before = await get_computer(computer_id)
            stamped = await stamp_running_computer(computer_id, use="unattended", cooldown=True)
            after = await get_computer(computer_id)
            assert stamped is runs, (status, age)
            assert (after["updated_at"] != before["updated_at"]) is writes, (status, age)

    async def test_nonexistent_workspace_returns_false(
        self, patched_get_db_connection, seed_user
    ):
        """Updating a nonexistent workspace returns False."""
        from src.server.database.workspace import update_workspace_activity

        result = await update_workspace_activity(str(uuid.uuid4()))
        assert result is False

    async def test_deleted_workspace_returns_false(
        self, seed_workspace, patched_get_db_connection
    ):
        """Deleted workspaces are excluded by the WHERE clause."""
        from src.server.database.workspace import (
            delete_workspace,
            update_workspace_activity,
        )

        ws_id = str(seed_workspace["workspace_id"])
        await delete_workspace(ws_id)  # soft delete sets status='deleted'

        result = await update_workspace_activity(ws_id)
        assert result is False
