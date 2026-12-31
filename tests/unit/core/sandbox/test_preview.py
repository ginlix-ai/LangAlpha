"""
Tests for Sandbox preview methods and workspace_sandbox preview redirect endpoint.

Part 1: Sandbox unit tests covering the preview server lifecycle,
         reachability checks, and leak fixes.
Part 2: preview URL resolution, and the legacy preview redirect to the
         app's ``/a/`` link.
"""

import asyncio
from contextlib import ExitStack, asynccontextmanager
from unittest.mock import ANY, AsyncMock, MagicMock, patch

import pytest

from harness.config.core import (
    CoreConfig,
    DaytonaConfig,
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    SandboxConfig,
    SecurityConfig,
)
from harness.core.paths import WorkspaceLayout
from harness.core.sandbox.execution import app_command
from harness.core.sandbox.runtime import (
    PreviewInfo,
    PreviewPortInUse,
    SessionCommandResult,
    SandboxProvider,
    SandboxRuntime,
    SessionState,
)
from harness.core.sandbox.sessions import _preview_session_id
from tests.unit.sandbox_call_fakes import with_runtime_deadlines


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_config(**overrides) -> CoreConfig:
    defaults = dict(
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")),
        security=SecurityConfig(),
        mcp=MCPConfig(),
        logging=LoggingConfig(),
        filesystem=FilesystemConfig(),
    )
    defaults.update(overrides)
    return CoreConfig(**defaults)


def _make_sandbox(mock_provider, mock_runtime):
    """Create a ready Sandbox wired to mocks."""
    from harness.core.sandbox.sandbox import Sandbox

    with patch(
        "harness.core.sandbox.sandbox.create_provider",
        return_value=mock_provider,
    ):
        sandbox = Sandbox(config=_make_config())
    sandbox.runtime = mock_runtime
    sandbox._ready_event = asyncio.Event()
    sandbox._ready_event.set()
    return sandbox


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def mock_runtime():
    runtime = with_runtime_deadlines(AsyncMock(spec=SandboxRuntime))
    runtime.id = "test-sandbox"
    runtime.working_dir = "/workspace"
    runtime.create_session = AsyncMock()
    runtime.delete_session = AsyncMock()
    runtime.session_execute = AsyncMock(return_value="cmd-001")
    runtime.session_logs = AsyncMock(
        return_value=SessionCommandResult(
            cmd_id="cmd-001", exit_code=None, stdout="some output", stderr=""
        )
    )
    runtime.list_sessions = AsyncMock(return_value=[])
    runtime.exec = AsyncMock()
    runtime.upload_file = AsyncMock()
    runtime.get_preview_url = AsyncMock(
        return_value=PreviewInfo(url="https://preview.example.com/signed", token="tok")
    )
    runtime.get_preview_link = AsyncMock(
        return_value=PreviewInfo(
            url="https://preview.example.com/link",
            token="tok",
            auth_headers={"Authorization": "Bearer tok"},
        )
    )
    return runtime


@pytest.fixture
def mock_provider():
    provider = AsyncMock(spec=SandboxProvider)
    provider.is_transient_error = MagicMock(return_value=False)
    provider.close = AsyncMock()
    return provider


@pytest.fixture
def sandbox(mock_provider, mock_runtime):
    return _make_sandbox(mock_provider, mock_runtime)


# ===================================================================
# Part 1: Sandbox unit tests
# ===================================================================


class TestStartPreviewServer:
    """Tests for Sandbox.start_preview_server."""

    @pytest.mark.asyncio
    async def test_happy_path_creates_per_port_session(self, sandbox, mock_runtime):
        mock_runtime.session_execute.return_value = "preview-cmd-1"

        cmd_id = await sandbox.start_preview_server("python -m http.server 8080", 8080)

        assert cmd_id == "preview-cmd-1"
        mock_runtime.create_session.assert_called_once()
        # Verify the session is stored correctly
        assert 8080 in sandbox._preview_sessions
        assert sandbox._preview_sessions[8080].startswith("preview-8080-")

    @pytest.mark.asyncio
    async def test_stale_session_teardown(self, sandbox, mock_runtime):
        # Pre-populate a stale session for port 8080
        sandbox._preview_sessions[8080] = "preview-8080"

        mock_runtime.session_execute.return_value = "new-cmd"

        cmd_id = await sandbox.start_preview_server("python app.py", 8080)

        assert cmd_id == "new-cmd"
        # delete_session should have been called for the stale session
        assert mock_runtime.delete_session.call_count >= 1
        # Verify updated preview sessions
        assert sandbox._preview_sessions[8080].startswith("preview-8080-")

    @pytest.mark.asyncio
    async def test_stale_session_cleanup_failure_continues(
        self, sandbox, mock_runtime
    ):
        sandbox._preview_sessions[8080] = "preview-8080"
        # delete_session fails but we should continue
        mock_runtime.delete_session.side_effect = Exception("cleanup failed")

        mock_runtime.session_execute.return_value = "new-cmd"

        cmd_id = await sandbox.start_preview_server("python app.py", 8080)
        assert cmd_id == "new-cmd"

    @pytest.mark.asyncio
    async def test_already_exists_on_create_continues(self, sandbox, mock_runtime):
        mock_runtime.create_session.side_effect = Exception(
            "Session already exists for this sandbox"
        )
        mock_runtime.session_execute.return_value = "reused-cmd"

        cmd_id = await sandbox.start_preview_server("node server.js", 3000)
        assert cmd_id == "reused-cmd"


class TestIsPreviewReachable:
    """Tests for Sandbox._is_preview_reachable."""

    @pytest.mark.asyncio
    async def test_returns_true_for_200(self, sandbox, mock_runtime):
        mock_response = MagicMock()
        mock_response.status_code = 200

        with patch("httpx.AsyncClient") as MockClient:
            client_instance = AsyncMock()
            client_instance.head = AsyncMock(return_value=mock_response)
            MockClient.return_value.__aenter__ = AsyncMock(
                return_value=client_instance
            )
            MockClient.return_value.__aexit__ = AsyncMock(return_value=False)

            result = await sandbox._is_preview_reachable(8080)
            assert result is True

    @pytest.mark.asyncio
    async def test_returns_true_for_404(self, sandbox, mock_runtime):
        """404 means server IS running but path not found."""
        mock_response = MagicMock()
        mock_response.status_code = 404

        with patch("httpx.AsyncClient") as MockClient:
            client_instance = AsyncMock()
            client_instance.head = AsyncMock(return_value=mock_response)
            MockClient.return_value.__aenter__ = AsyncMock(
                return_value=client_instance
            )
            MockClient.return_value.__aexit__ = AsyncMock(return_value=False)

            result = await sandbox._is_preview_reachable(8080)
            assert result is True

    @pytest.mark.asyncio
    async def test_returns_false_for_502(self, sandbox, mock_runtime):
        """502 means proxy can't reach the backend."""
        mock_response = MagicMock()
        mock_response.status_code = 502

        with patch("httpx.AsyncClient") as MockClient:
            client_instance = AsyncMock()
            client_instance.head = AsyncMock(return_value=mock_response)
            MockClient.return_value.__aenter__ = AsyncMock(
                return_value=client_instance
            )
            MockClient.return_value.__aexit__ = AsyncMock(return_value=False)

            result = await sandbox._is_preview_reachable(8080)
            assert result is False

    @pytest.mark.asyncio
    async def test_returns_false_for_503(self, sandbox, mock_runtime):
        mock_response = MagicMock()
        mock_response.status_code = 503

        with patch("httpx.AsyncClient") as MockClient:
            client_instance = AsyncMock()
            client_instance.head = AsyncMock(return_value=mock_response)
            MockClient.return_value.__aenter__ = AsyncMock(
                return_value=client_instance
            )
            MockClient.return_value.__aexit__ = AsyncMock(return_value=False)

            result = await sandbox._is_preview_reachable(8080)
            assert result is False

    @pytest.mark.asyncio
    async def test_returns_false_on_exception(self, sandbox, mock_runtime):
        mock_runtime.get_preview_link.side_effect = Exception("connection refused")

        result = await sandbox._is_preview_reachable(8080)
        assert result is False


class TestStopPreviewServer:
    """Tests for Sandbox.stop_preview_server."""

    @pytest.mark.asyncio
    async def test_found_and_deleted(self, sandbox, mock_runtime):
        sandbox._preview_sessions[8080] = "preview-8080"
        result = await sandbox.stop_preview_server(8080)
        assert result is True
        mock_runtime.delete_session.assert_called_once()
        assert 8080 not in sandbox._preview_sessions

    @pytest.mark.asyncio
    async def test_not_found_returns_false(self, sandbox):
        result = await sandbox.stop_preview_server(9999)
        assert result is False

    @pytest.mark.asyncio
    async def test_delete_fails_still_cleans_up(self, sandbox, mock_runtime):
        sandbox._preview_sessions[8080] = "preview-8080"
        mock_runtime.delete_session.side_effect = Exception("network error")

        result = await sandbox.stop_preview_server(8080)
        # Returns True even if delete fails (session entry is still cleaned up)
        assert result is True
        assert 8080 not in sandbox._preview_sessions


class TestGetPreviewServerLogs:
    """Tests for Sandbox.get_preview_server_logs."""

    @pytest.mark.asyncio
    async def test_entry_exists_returns_logs(self, sandbox, mock_runtime):
        sandbox._preview_sessions[8080] = "preview-8080"
        mock_runtime.session_logs.return_value = SessionCommandResult(
            cmd_id="cmd-1", exit_code=None, stdout="server started", stderr=""
        )

        result = await sandbox.get_preview_server_logs(8080)
        assert result["success"] is True
        assert result["is_running"] is True
        assert result["stdout"] == "server started"
        assert result["port"] == 8080

    @pytest.mark.asyncio
    async def test_no_entry_returns_error_dict(self, sandbox):
        result = await sandbox.get_preview_server_logs(9999)
        assert result["success"] is False
        assert result["is_running"] is False
        assert "No preview session" in result["stderr"]
        assert result["port"] == 9999

    @pytest.mark.asyncio
    async def test_logs_api_failure_returns_error_dict(self, sandbox, mock_runtime):
        sandbox._preview_sessions[8080] = "preview-8080"
        mock_runtime.session_logs.side_effect = Exception("API error")

        result = await sandbox.get_preview_server_logs(8080)
        assert result["success"] is False
        assert "Failed to get logs" in result["stderr"]


# ===================================================================
# Part 2: preview resolution and the legacy redirect
# ===================================================================


def _make_workspace(status="running", **overrides):
    ws = {
        "id": "ws-test-001",
        "user_id": "test-user-123",
        "workspace_id": "ws-test-001",
        "status": status,
        "sandbox_id": "sb-123",
        "computer_root_dir": "/home/workspace",
        "dir_name": "project-a",
        "created_at": "2026-01-01T00:00:00Z",
    }
    ws.update(overrides)
    return ws


@pytest.fixture
def mock_sandbox_for_endpoint():
    sandbox = AsyncMock()
    sandbox.sandbox_id = "sb-123"
    sandbox.start_and_get_preview_url = AsyncMock(
        return_value=PreviewInfo(
            url="https://preview.example.com/signed?token=abc", token="abc"
        )
    )
    sandbox.get_preview_url = AsyncMock(
        return_value=PreviewInfo(
            url="https://preview.example.com/signed?token=abc", token="abc"
        )
    )
    return sandbox


@pytest.fixture
def mock_session_for_endpoint(mock_sandbox_for_endpoint):
    session = MagicMock()
    session.sandbox = mock_sandbox_for_endpoint
    return session


class TestWorkspaceScopedPreviewCommands:
    @pytest.fixture(autouse=True)
    def _available_preview_coordination(self):
        cache = MagicMock()
        cache.acquire_lock = AsyncMock(return_value=True)
        cache.release_lock = AsyncMock()
        cache.get = AsyncMock(return_value=None)
        cache.set = AsyncMock(return_value=True)
        cache.delete = AsyncMock()
        with patch(
            "src.server.services.preview_links.get_cache_client",
            return_value=cache,
        ):
            yield

    @pytest.mark.asyncio
    async def test_stored_command_restarts_inside_the_workspace_folder(
        self, mock_sandbox_for_endpoint
    ):
        from src.server.services.preview_links import resolve_preview

        with patch(
            "src.server.services.preview_links._set_cached_signed_url",
            AsyncMock(),
        ):
            await resolve_preview(
                mock_sandbox_for_endpoint,
                "ws-test-001",
                8080,
                command="python -m http.server 8080",
                force=True,
                folder=WorkspaceLayout("/home/workspace", "project-a"),
            )

        mock_sandbox_for_endpoint.start_and_get_preview_url.assert_awaited_once_with(
            app_command(
                WorkspaceLayout("/home/workspace", "project-a"),
                "python -m http.server 8080",
            ),
            8080,
            expires_in=3600,
            owner="ws-test-001",
        )

    @staticmethod
    def _held_folder(sandbox, events, dir_name="project-a"):
        """The folder hold and the row read under it, each recorded, with every
        launch recorded by the folder it starts in."""

        @asynccontextmanager
        async def hold(_workspace_id, **_):
            events.append("hold")
            try:
                yield
            finally:
                events.append("release")

        async def read(_workspace_id):
            events.append("read")
            return _make_workspace(dir_name=dir_name)

        def launched(returns=None):
            async def launch(cmd, *_args, **_kwargs):
                cd = next(p for p in cmd.split(" && ") if p.startswith("cd "))
                events.append(f"launch {cd}")
                return returns
            return launch

        sandbox.start_preview_server.side_effect = launched()
        sandbox.start_and_get_preview_url.side_effect = launched(
            sandbox.start_and_get_preview_url.return_value
        )
        return (
            patch("src.server.app.workspace_sandbox._get_sandbox",
                  AsyncMock(return_value=(MagicMock(), sandbox))),
            patch("src.server.services.preview_links._set_cached_signed_url", AsyncMock()),
            patch("src.server.services.workspace_files.workspace_folder_in_use", hold),
            # Every read of the row, the owner check's included, goes through
            # here, so one outside the hold shows as out of order rather than
            # missing.
            patch("src.server.services.workspace_files.db_get_workspace", read),
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("route", ["restart", "open"])
    async def test_a_launch_starts_in_the_folder_read_under_the_hold(
        self, mock_sandbox_for_endpoint, route
    ):
        """A settle on any worker moves only a folder it can hold. Read before
        the hold, the folder could move and a sibling land on its old name,
        and the server would start in the sibling's folder."""
        from src.server.app.workspace_sandbox import (
            PreviewRestartRequest,
            owner_preview,
            restart_preview_server,
        )

        events = []
        patches = self._held_folder(mock_sandbox_for_endpoint, events)
        with ExitStack() as stack:
            for p in patches:
                stack.enter_context(p)
            if route == "restart":
                response = await restart_preview_server(
                    "ws-test-001",
                    "test-user-123",
                    PreviewRestartRequest(port=8080, command="python -m http.server 8080"),
                )
                assert response.success is True
            else:
                await owner_preview(
                    "ws-test-001", "test-user-123", 8080,
                    command="python -m http.server 8080", force=True,
                )

        assert events == ["hold", "read", "launch cd /home/workspace/project-a", "release"]

    @pytest.mark.asyncio
    async def test_the_command_that_starts_the_app_is_the_one_its_key_names(
        self, mock_sandbox_for_endpoint
    ):
        """The owner's grant is tied to the key. Read apart from the launch
        (before the computer woke, say), it could name a command replaced
        meanwhile, and the new program would read under the old one's grant."""
        from src.server.app.workspace_sandbox import owner_preview
        from src.server.database.share_links import command_key

        stored = AsyncMock(return_value="python app.py")
        events = []
        with ExitStack() as stack:
            for p in self._held_folder(mock_sandbox_for_endpoint, events):
                stack.enter_context(p)
            stack.enter_context(
                patch("src.server.app.workspace_sandbox.get_preview_command", stored)
            )
            lookup = stack.enter_context(
                patch("src.server.services.preview_links.get_preview_command", AsyncMock())
            )
            preview = await owner_preview("ws-test-001", "test-user-123", 8080, force=True)

        stored.assert_awaited_once_with("ws-test-001", 8080)
        lookup.assert_not_awaited()
        launched = mock_sandbox_for_endpoint.start_and_get_preview_url.await_args.args[0]
        assert launched.endswith("&& python app.py")
        assert preview.command_key == command_key("python app.py")

    @pytest.mark.asyncio
    async def test_a_url_a_browser_cannot_open_is_cached_and_returned_as_published(
        self, mock_sandbox_for_endpoint
    ):
        """Whatever reaches the panel or the cache is publish's answer, never
        the raw sandbox host that needs a header."""
        from src.server.services.preview_links import resolve_preview

        private = PreviewInfo(
            url="https://8080-sb-123.e2b.app",
            token=None,
            auth_headers={"e2b-traffic-access-token": "tok"},
            browser_ready=False,
        )
        mock_sandbox_for_endpoint.get_preview_url = AsyncMock(return_value=private)
        capability = "https://8080-cap.preview.example.com/"
        with (
            patch(
                "src.server.services.preview_links.publish",
                AsyncMock(return_value=capability),
            ) as publish,
            patch(
                "src.server.services.preview_links._set_cached_signed_url", AsyncMock()
            ) as cache_url,
        ):
            url = await resolve_preview(
                mock_sandbox_for_endpoint,
                "ws-test-001",
                8080,
                command=None,
                folder=WorkspaceLayout("/home/workspace", "project-a"),
            )

        assert url == capability
        publish.assert_awaited_once_with(
            private,
            sandbox_id="sb-123",
            port=8080,
            workspace_id="ws-test-001",
            expires_in=3600,
            viewer_id=None,
        )
        assert cache_url.await_args.args[2] == capability

    @pytest.mark.asyncio
    async def test_a_computer_needing_the_proxy_where_there_is_none_is_501(
        self, mock_sandbox_for_endpoint, monkeypatch
    ):
        from fastapi import HTTPException

        from src.config import env
        from src.server.app.workspace_sandbox import owner_preview

        monkeypatch.setattr(env, "PREVIEW_PROXY_BASE_URL", "")
        mock_sandbox_for_endpoint.get_preview_url = AsyncMock(
            return_value=PreviewInfo(
                url="https://8080-sb-123.e2b.app",
                token=None,
                auth_headers={"e2b-traffic-access-token": "tok"},
                browser_ready=False,
            )
        )
        events = []
        with ExitStack() as stack:
            for p in self._held_folder(mock_sandbox_for_endpoint, events):
                stack.enter_context(p)
            with pytest.raises(HTTPException) as raised:
                await owner_preview(
                    "ws-test-001", "test-user-123", 8080, command=None
                )

        assert raised.value.status_code == 501
        assert "preview proxy" in raised.value.detail

    @pytest.mark.asyncio
    @pytest.mark.parametrize("route", ["restart", "open"])
    async def test_a_port_held_by_something_else_is_409_with_its_message(
        self, mock_sandbox_for_endpoint, route
    ):
        """The message says to choose another port, which a 500 "Failed to
        get preview URL" kept from the reader."""
        from fastapi import HTTPException

        from src.server.app.workspace_sandbox import (
            PreviewRestartRequest,
            owner_preview,
            restart_preview_server,
        )

        events = []
        with ExitStack() as stack:
            for p in self._held_folder(mock_sandbox_for_endpoint, events):
                stack.enter_context(p)
            mock_sandbox_for_endpoint.start_and_get_preview_url.side_effect = (
                PreviewPortInUse(8080)
            )
            stack.enter_context(
                patch(
                    "src.server.app.workspace_sandbox.get_preview_owner",
                    AsyncMock(return_value="ws-other"),
                )
            )
            mock_sandbox_for_endpoint._is_preview_reachable = AsyncMock(return_value=True)
            with pytest.raises(HTTPException) as raised:
                if route == "restart":
                    await restart_preview_server(
                        "ws-test-001",
                        "test-user-123",
                        PreviewRestartRequest(port=8080, command="python -m http.server 8080"),
                    )
                else:
                    await owner_preview(
                        "ws-test-001", "test-user-123", 8080,
                        command="python -m http.server 8080", force=True,
                    )

        assert raised.value.status_code == 409
        # The agent reads the same words as the preview tool's result.
        assert raised.value.detail == {
            "code": "port_in_use",
            "message": "Port 8080 is already in use on this computer. Choose another port.",
        }

    @pytest.mark.asyncio
    async def test_no_launch_starts_in_a_folder_left_mid_move(self, mock_sandbox_for_endpoint):
        from fastapi import HTTPException

        from src.server.app.workspace_sandbox import (
            PreviewRestartRequest,
            restart_preview_server,
        )

        events = []
        patches = self._held_folder(
            mock_sandbox_for_endpoint, events, dir_name="_internal/moving/ws-test-001"
        )
        with ExitStack() as stack:
            for p in patches:
                stack.enter_context(p)
            with pytest.raises(HTTPException) as raised:
                await restart_preview_server(
                    "ws-test-001",
                    "test-user-123",
                    PreviewRestartRequest(port=8080, command="python -m http.server 8080"),
                )

        assert raised.value.status_code == 503
        assert events == ["hold", "read", "release"]

    @pytest.mark.asyncio
    async def test_cache_miss_reuses_owned_preview_from_another_worker(
        self, mock_sandbox_for_endpoint
    ):
        from src.server.services.preview_links import resolve_preview

        mock_sandbox_for_endpoint._is_preview_reachable = AsyncMock(return_value=True)
        with (
            patch(
                "src.server.services.preview_links.get_preview_owner",
                AsyncMock(return_value="ws-test-001"),
            ),
            patch(
                "src.server.services.preview_links._get_cached_signed_url",
                AsyncMock(return_value=None),
            ),
            patch(
                "src.server.services.preview_links._set_cached_signed_url",
                AsyncMock(),
            ) as cache_url,
        ):
            url = await resolve_preview(
                mock_sandbox_for_endpoint,
                "ws-test-001",
                8080,
                command="python -m http.server 8080",
                folder=WorkspaceLayout("/home/workspace", "project-a"),
            )

        assert url == "https://preview.example.com/signed?token=abc"
        mock_sandbox_for_endpoint.start_and_get_preview_url.assert_not_awaited()
        cache_url.assert_awaited_once_with(
            "sb-123",
            8080,
            "https://preview.example.com/signed?token=abc",
            expires_in=60,
            owner_workspace_id="ws-test-001",
            url_expires_at=ANY,
            viewer_id=None,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("claim,port_in_use", [("ws-test-001", False), (None, True)])
    async def test_a_held_port_this_workspace_claimed_is_not_another_programs(
        self, mock_sandbox_for_endpoint, claim, port_in_use
    ):
        """A worker that did not start the workspace's app cannot tell it from
        another program when it does not answer, so the workspace's own claim
        keeps it a failure rather than a port another program holds."""
        from src.server.services.preview_links import resolve_preview

        mock_sandbox_for_endpoint._is_preview_reachable = AsyncMock(return_value=False)
        mock_sandbox_for_endpoint.start_and_get_preview_url.side_effect = PreviewPortInUse(8080)
        with (
            patch(
                "src.server.services.preview_links.get_preview_owner",
                AsyncMock(return_value=claim),
            ),
            patch(
                "src.server.services.preview_links._get_cached_signed_url",
                AsyncMock(return_value=None),
            ),
            pytest.raises(RuntimeError, match="already in use") as raised,
        ):
            await resolve_preview(
                mock_sandbox_for_endpoint,
                "ws-test-001",
                8080,
                command="python -m http.server 8080",
                folder=WorkspaceLayout("/home/workspace", "project-a"),
            )

        assert isinstance(raised.value, PreviewPortInUse) is port_in_use

    @pytest.mark.asyncio
    async def test_a_port_this_workspace_claimed_reads_the_same_on_the_next_try(
        self, mock_sandbox_for_endpoint
    ):
        """The claim outlives a failed try, or the next would find no claim and
        tell the reader another program holds the workspace's own port."""
        from src.server.services.preview_links import resolve_preview

        cache = MagicMock()
        cache.acquire_lock = AsyncMock(return_value=True)
        cache.release_lock = AsyncMock()
        values = {"preview:owner:sb-123:8080": "ws-test-001"}
        cache.get = AsyncMock(side_effect=lambda key: values.get(key))
        cache.set = AsyncMock(side_effect=lambda key, value, ttl=None: values.__setitem__(key, value) or True)
        cache.delete = AsyncMock(side_effect=lambda key: values.pop(key, None))
        mock_sandbox_for_endpoint._is_preview_reachable = AsyncMock(return_value=False)
        mock_sandbox_for_endpoint.start_and_get_preview_url.side_effect = PreviewPortInUse(8080)

        with patch(
            "src.server.services.preview_links.get_cache_client",
            return_value=cache,
        ):
            for _ in range(2):
                with pytest.raises(RuntimeError) as raised:
                    await resolve_preview(
                        mock_sandbox_for_endpoint,
                        "ws-test-001",
                        8080,
                        command="python -m http.server 8080",
                        folder=WorkspaceLayout("/home/workspace", "project-a"),
                        force=True,
                    )
                assert not isinstance(raised.value, PreviewPortInUse)

        assert values["preview:owner:sb-123:8080"] == "ws-test-001"

    @pytest.mark.asyncio
    async def test_cross_worker_launch_reserves_owner_before_provider_work(self):
        from src.server.services.preview_links import resolve_preview

        class Cache:
            def __init__(self):
                self.values = {}
                self.locks = {}

            async def acquire_lock(self, key, token, _ttl_ms):
                if key in self.locks:
                    return False
                self.locks[key] = token
                return True

            async def release_lock(self, key, token):
                if self.locks.get(key) == token:
                    self.locks.pop(key)

            async def get(self, key):
                return self.values.get(key)

            async def set(self, key, value, ttl=None):
                self.values[key] = value
                return True

            async def delete(self, key):
                self.values.pop(key, None)

        cache = Cache()
        launch_entered = asyncio.Event()
        finish_launch = asyncio.Event()
        first = AsyncMock()
        first.sandbox_id = "shared-sandbox"

        async def launch(*_args, **_kwargs):
            assert cache.values["preview:owner:shared-sandbox:8080"] == "workspace-a"
            launch_entered.set()
            await finish_launch.wait()
            return PreviewInfo(url="https://preview.example.com/a", token="a")

        first.start_and_get_preview_url = AsyncMock(side_effect=launch)
        second = AsyncMock()
        second.sandbox_id = "shared-sandbox"
        second.start_and_get_preview_url = AsyncMock()

        with (
            patch(
                "src.server.services.preview_links.get_cache_client",
                return_value=cache,
            ),
            patch(
                "src.server.services.preview_links._check_signed_url_healthy",
                AsyncMock(return_value=True),
            ),
        ):
            first_task = asyncio.create_task(resolve_preview(
                first,
                "workspace-a",
                8080,
                command="python -m http.server 8080",
                folder=WorkspaceLayout("/home/workspace", "a"),
            ))
            await launch_entered.wait()
            second_task = asyncio.create_task(resolve_preview(
                second,
                "workspace-b",
                8080,
                command="python -m http.server 8080",
                folder=WorkspaceLayout("/home/workspace", "b"),
            ))
            await asyncio.sleep(0.1)
            second.start_and_get_preview_url.assert_not_awaited()
            finish_launch.set()
            assert await first_task == "https://preview.example.com/a"
            with pytest.raises(PreviewPortInUse, match="already in use"):
                await second_task

    @pytest.mark.asyncio
    async def test_failed_launch_releases_owner_reservation(
        self, mock_sandbox_for_endpoint
    ):
        from src.server.services.preview_links import resolve_preview

        cache = MagicMock()
        cache.acquire_lock = AsyncMock(return_value=True)
        cache.release_lock = AsyncMock()
        values = {}
        cache.get = AsyncMock(side_effect=lambda key: values.get(key))
        cache.set = AsyncMock(side_effect=lambda key, value, ttl=None: values.__setitem__(key, value) or True)
        cache.delete = AsyncMock(side_effect=lambda key: values.pop(key, None))
        mock_sandbox_for_endpoint.start_and_get_preview_url.side_effect = RuntimeError("boom")

        with patch(
            "src.server.services.preview_links.get_cache_client",
            return_value=cache,
        ):
            with pytest.raises(RuntimeError, match="boom"):
                await resolve_preview(
                    mock_sandbox_for_endpoint,
                    "workspace-a",
                    8080,
                    command="python -m http.server 8080",
                    folder=WorkspaceLayout("/home/workspace", "a"),
                )

        assert "preview:owner:sb-123:8080" not in values
        cache.release_lock.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_commandless_redirect_rejects_a_sibling_preview(
        self, mock_sandbox_for_endpoint
    ):
        from src.server.services.preview_links import resolve_preview

        mock_sandbox_for_endpoint._is_preview_reachable = AsyncMock(return_value=True)
        with (
            patch(
                "src.server.services.preview_links.get_preview_owner",
                AsyncMock(return_value="workspace-b"),
            ),
            patch(
                "src.server.services.preview_links._get_cached_signed_url",
                AsyncMock(return_value="https://preview.example.com/b"),
            ),
        ):
            with pytest.raises(PreviewPortInUse, match="already in use"):
                await resolve_preview(
                    mock_sandbox_for_endpoint,
                    "workspace-a",
                    8080,
                    command=None,
                    folder=WorkspaceLayout("/home/workspace", "a"),
                )

        mock_sandbox_for_endpoint.get_preview_url.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_launch_fails_closed_without_preview_coordination(
        self, mock_sandbox_for_endpoint
    ):
        from src.server.services.preview_links import resolve_preview

        cache = MagicMock()
        cache.acquire_lock = AsyncMock(return_value=None)
        with patch(
            "src.server.services.preview_links.get_cache_client",
            return_value=cache,
        ):
            with pytest.raises(RuntimeError, match="coordination is unavailable"):
                await resolve_preview(
                    mock_sandbox_for_endpoint,
                    "workspace-a",
                    8080,
                    command="python -m http.server 8080",
                    folder=WorkspaceLayout("/home/workspace", "a"),
                )

        mock_sandbox_for_endpoint.start_and_get_preview_url.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_signed_urls_expiry_is_counted_from_its_mint_not_from_the_read():
    """The ``/a/`` page renews an app's URL off this, and a cached URL is older
    than the request that gets it back."""
    from src.server.services import preview_links as links

    store: dict = {}
    cache = MagicMock()
    cache.set = AsyncMock(side_effect=lambda key, value, ttl=None: store.__setitem__(key, value))
    cache.get = AsyncMock(side_effect=lambda key: store.get(key))
    with (
        patch.object(links, "get_cache_client", return_value=cache),
        patch.object(links.time, "time", return_value=1_000_000),
    ):
        await links._set_cached_signed_url("sb-1", 8080, "https://a", url_expires_at=1_003_600)
        await links._set_cached_signed_url("sb-1", 8081, "https://b")
        assert await links.signed_url_expires_at("https://a") == 1_003_600
        assert await links.signed_url_expires_at("https://b") == 1_000_000 + 3600
        # Cached by a worker that kept no record: the cache's own margin.
        assert await links.signed_url_expires_at("https://c") == 1_000_000 + 600


class TestPreviewRedirectEndpoint:
    """The legacy ``/api/v1/preview/{ws}/{port}`` route: a redirect to the
    app's ``/a/`` link that never touches a session or the sandbox."""

    _COMMAND = "src.server.app.workspace_sandbox.get_preview_command"
    _LINK = "src.server.app.workspace_sandbox.ensure_app_link"
    _WSMGR = "src.server.app.workspace_sandbox.WorkspaceManager"

    @staticmethod
    def _client():
        from httpx import ASGITransport, AsyncClient

        from src.server.app.workspace_sandbox import preview_redirect_router
        from tests.conftest import create_test_app

        app = create_test_app(preview_redirect_router)
        return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")

    @pytest.mark.asyncio
    async def test_no_server_on_the_port_returns_404(self):
        """An unknown workspace and an unregistered port read the same."""
        with (
            patch(self._COMMAND, AsyncMock(return_value=None)),
            patch(self._LINK, AsyncMock()) as link,
        ):
            async with self._client() as client:
                resp = await client.get(
                    "/api/v1/preview/ws-test-001/8080", follow_redirects=False
                )
        assert resp.status_code == 404
        link.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("suffix", "query"),
        [
            ("", "?path=/"),
            ("/timeline.html", "?path=timeline.html"),
            ("/reports/q3.html", "?path=reports/q3.html"),
        ],
    )
    async def test_registered_port_redirects_to_the_link_without_a_session(self, suffix, query):
        """#378: the redirect never acquires a session, so a manager and a
        sandbox lookup that both blow up leave the answer untouched."""
        from src.config.env import PUBLIC_APP_URL
        from src.server.database.share_links import ShareLink

        link = MagicMock(spec=ShareLink, code="k3Vq9ZtR2mXa")
        with (
            patch(self._COMMAND, AsyncMock(return_value="python -m http.server 8080")),
            patch(self._LINK, AsyncMock(return_value=link)) as ensure,
            patch(self._WSMGR) as manager,
            patch(
                "src.server.app.workspace_sandbox._get_sandbox",
                AsyncMock(side_effect=RuntimeError("no session for you")),
            ),
        ):
            manager.get_instance.side_effect = RuntimeError("manager is down")
            async with self._client() as client:
                resp = await client.get(
                    f"/api/v1/preview/ws-test-001/8080{suffix}", follow_redirects=False
                )
        assert resp.status_code == 302
        # The old URL's suffix rides the redirect; it is never stored on the
        # link, which anyone holding the UUID could otherwise choose.
        assert resp.headers["location"] == f"{PUBLIC_APP_URL}/a/k3Vq9ZtR2mXa{query}"
        assert resp.headers["cache-control"] == "no-store"
        ensure.assert_awaited_once_with("ws-test-001", 8080)
        manager.get_instance.assert_not_called()


_SIGNED = "https://8050-sbx.proxy.test/?token=abc"


@pytest.mark.parametrize(
    ("page", "expected"),
    [
        (None, _SIGNED),
        ("/", _SIGNED),
        ("reports/q3.html", "https://8050-sbx.proxy.test/reports/q3.html?token=abc"),
        # The page's query follows the signed one, which is what admits the request.
        ("dashboard?tab=positions", "https://8050-sbx.proxy.test/dashboard?token=abc&tab=positions"),
        ("dashboard#top", "https://8050-sbx.proxy.test/dashboard?token=abc#top"),
        ("/?tab=a b", "https://8050-sbx.proxy.test/?token=abc&tab=a+b"),
    ],
)
def test_a_page_opens_inside_the_signed_url_without_displacing_its_token(page, expected):
    from src.server.app.workspace_sandbox import with_preview_path

    assert with_preview_path(_SIGNED, page) == expected


@pytest.mark.asyncio
async def test_occupied_preview_port_never_returns_sibling_url(sandbox, mock_runtime):
    mock_runtime.exec.return_value = MagicMock(exit_code=0)
    with pytest.raises(PreviewPortInUse, match="already in use"):
        await sandbox.start_and_get_preview_url("python -m http.server 8080", 8080)
    mock_runtime.session_execute.assert_not_awaited()
    mock_runtime.get_preview_url.assert_not_awaited()


def _machine_has(mock_runtime, *session_ids: str, stopped: tuple[str, ...] = ()) -> None:
    """The machine's own sessions, whichever worker started them."""
    mock_runtime.list_sessions.return_value = [
        SessionState(sid, running=True) for sid in session_ids
    ] + [SessionState(sid, running=False) for sid in stopped]


@pytest.mark.asyncio
async def test_occupied_preview_port_reuses_the_owning_workspace_server(
    sandbox, mock_runtime
):
    """No process remembers the session after a restart; the machine's
    session list still names its workspace."""
    _machine_has(mock_runtime, _preview_session_id(8080, "ws-1"))
    mock_runtime.exec.return_value = MagicMock(exit_code=0)
    with patch.object(sandbox, "_is_preview_reachable", AsyncMock(return_value=True)):
        result = await sandbox.start_and_get_preview_url(
            "python -m http.server 8080", 8080, owner="ws-1"
        )

    assert result.url == "https://preview.example.com/signed"
    mock_runtime.session_execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_occupied_preview_port_rejects_a_sibling_workspace(
    sandbox, mock_runtime
):
    _machine_has(mock_runtime, _preview_session_id(8080, "ws-1"))
    mock_runtime.exec.return_value = MagicMock(exit_code=0)
    with pytest.raises(PreviewPortInUse, match="already in use"):
        await sandbox.start_and_get_preview_url(
            "python -m http.server 8080", 8080, owner="ws-2"
        )
    mock_runtime.get_preview_url.assert_not_awaited()
    mock_runtime.delete_session.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_stale_record_of_a_sibling_never_decides_the_port(
    sandbox, mock_runtime
):
    """This process last saw ws-1 on the port; ws-2's app runs there now,
    started by another worker."""
    sandbox._preview_sessions[8080] = _preview_session_id(8080, "ws-1")
    _machine_has(mock_runtime, _preview_session_id(8080, "ws-2"))
    mock_runtime.exec.return_value = MagicMock(exit_code=0)
    with patch.object(sandbox, "_is_preview_reachable", AsyncMock(return_value=True)):
        result = await sandbox.start_and_get_preview_url(
            "python -m http.server 8080", 8080, owner="ws-2"
        )

    assert result.url == "https://preview.example.com/signed"


@pytest.mark.asyncio
async def test_a_session_that_names_no_owner_is_never_taken_on(sandbox, mock_runtime):
    _machine_has(mock_runtime, "preview-8080-a46b34fc6737")
    mock_runtime.exec.return_value = MagicMock(exit_code=0)
    with pytest.raises(PreviewPortInUse, match="already in use"):
        await sandbox.start_and_get_preview_url(
            "python -m http.server 8080", 8080, owner="ws-1"
        )
    mock_runtime.delete_session.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_session_that_names_no_owner_beside_the_owners_refuses_the_port(
    sandbox, mock_runtime
):
    """The owner's session may not have bound yet; what answers on the port
    may be the unidentified one."""
    _machine_has(
        mock_runtime, "preview-8080-a46b34fc6737", _preview_session_id(8080, "ws-1")
    )
    mock_runtime.exec.return_value = MagicMock(exit_code=0)
    with pytest.raises(PreviewPortInUse, match="already in use"):
        await sandbox.start_and_get_preview_url(
            "python -m http.server 8080", 8080, owner="ws-1"
        )
    mock_runtime.get_preview_url.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_restart_replaces_every_session_of_the_owner_on_the_port(
    sandbox, mock_runtime
):
    """Another worker replaced the session this process started; both go, or
    the one still running keeps the port and the new one dies binding it."""
    stale = _preview_session_id(8080, "ws-1")
    running = _preview_session_id(8080, "ws-1")
    sandbox._preview_sessions[8080] = stale
    _machine_has(mock_runtime, running)
    await sandbox.start_preview_server("python app.py", 8080, owner="ws-1")

    deleted = {c.args[0] for c in mock_runtime.delete_session.await_args_list}
    assert deleted == {stale, running}
    assert sandbox._preview_sessions[8080] not in deleted


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "holder",
    [_preview_session_id(8080, "ws-1"), "preview-8080-a46b34fc6737"],
    ids=["sibling", "names-no-owner"],
)
async def test_a_restart_refuses_while_another_session_runs_on_the_port(
    sandbox, mock_runtime, holder
):
    _machine_has(mock_runtime, holder)
    with pytest.raises(PreviewPortInUse):
        await sandbox.start_preview_server("python app.py", 8080, owner="ws-2")
    mock_runtime.delete_session.assert_not_awaited()
    mock_runtime.session_execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_restart_deletes_the_owners_stopped_sessions(sandbox, mock_runtime):
    """Every start mints a new id, so a stopped one another worker left is
    deleted here or never."""
    exited = _preview_session_id(8080, "ws-1")
    _machine_has(mock_runtime, stopped=(exited,))
    await sandbox.start_preview_server("python app.py", 8080, owner="ws-1")

    mock_runtime.delete_session.assert_awaited_once_with(exited)


@pytest.mark.asyncio
async def test_a_siblings_stopped_session_leaves_the_port_free(sandbox, mock_runtime):
    sibling = _preview_session_id(8080, "ws-1")
    _machine_has(mock_runtime, stopped=(sibling,))
    await sandbox.start_preview_server("python app.py", 8080, owner="ws-2")

    mock_runtime.delete_session.assert_not_awaited()
    mock_runtime.session_execute.assert_awaited_once()


@pytest.mark.asyncio
async def test_an_occupied_port_with_only_a_stopped_session_of_the_owner_is_refused(
    sandbox, mock_runtime
):
    """Something other than the owner's session answers there."""
    _machine_has(mock_runtime, stopped=(_preview_session_id(8080, "ws-1"),))
    mock_runtime.exec.return_value = MagicMock(exit_code=0)
    with pytest.raises(PreviewPortInUse, match="already in use"):
        await sandbox.start_and_get_preview_url(
            "python -m http.server 8080", 8080, owner="ws-1"
        )
    mock_runtime.get_preview_url.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["create_session", "session_execute"])
@pytest.mark.parametrize("failure", [RuntimeError("lost reply"), asyncio.CancelledError()])
async def test_a_launch_that_never_runs_its_command_deletes_its_session(
    sandbox, mock_runtime, step, failure
):
    """A session with no command lists as running, and would hold the port
    against every other workspace. A cancel or a lost reply can leave one
    made by either call."""
    getattr(mock_runtime, step).side_effect = failure
    with pytest.raises(type(failure)):
        await sandbox.start_preview_server("python app.py", 8080, owner="ws-1")

    created = mock_runtime.create_session.await_args.args[0]
    mock_runtime.delete_session.assert_awaited_once_with(created)
    assert 8080 not in sandbox._preview_sessions


@pytest.mark.asyncio
async def test_failed_preview_command_never_returns_an_existing_server(sandbox, mock_runtime):
    mock_runtime.exec.side_effect = [MagicMock(exit_code=1), MagicMock(stdout="READY")]
    mock_runtime.session_logs.return_value = SessionCommandResult(
        cmd_id="cmd-001", exit_code=1, stdout="", stderr="Address already in use"
    )
    with pytest.raises(RuntimeError, match="Address already in use"):
        await sandbox.start_and_get_preview_url("python -m http.server 8080", 8080)
    mock_runtime.get_preview_url.assert_not_awaited()
