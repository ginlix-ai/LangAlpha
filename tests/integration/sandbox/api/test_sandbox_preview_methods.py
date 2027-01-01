"""Integration tests for the sandbox's preview server methods.

A real Sandbox on MemoryProvider: start/stop/logs for preview servers. The
legacy ``/api/v1/preview`` redirect never touches a sandbox, so its tests are
unit tests (``tests/unit/core/sandbox/test_preview.py``).
"""

from __future__ import annotations

import pytest

from harness.core.sandbox.runtime import SessionCommandResult

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ---------------------------------------------------------------------------
# Sandbox method tests: Preview Server lifecycle
# ---------------------------------------------------------------------------


class TestStartPreviewServer:
    """Sandbox.start_preview_server with MemoryProvider.

    MemoryProvider's runtime does not implement sessions (raises
    NotImplementedError), so we mock the session methods on the runtime
    to verify the sandbox-level orchestration logic.
    """

    async def test_creates_per_port_session(self, sandbox):
        """Each start owns a distinct session so another worker cannot replace it."""
        created_sessions = []

        async def fake_create_session(session_id):
            created_sessions.append(session_id)

        async def fake_session_execute(session_id, command):
            return "cmd-001"

        sandbox.runtime.create_session = fake_create_session
        sandbox.runtime.session_execute = fake_session_execute

        cmd_id = await sandbox.start_preview_server("python -m http.server 8080", 8080)

        assert cmd_id == "cmd-001"
        assert any(sid.startswith("preview-8080-") for sid in created_sessions)
        assert 8080 in sandbox._preview_sessions
        session_id = sandbox._preview_sessions[8080]
        assert session_id in created_sessions
        assert session_id.startswith("preview-8080-")

    async def test_replaces_existing_session_on_same_port(self, sandbox):
        """Starting on a port that already has a session tears down the old one."""
        deleted_sessions = []
        created_sessions = []
        call_count = 0

        async def fake_create_session(session_id):
            created_sessions.append(session_id)

        async def fake_delete_session(session_id):
            deleted_sessions.append(session_id)

        async def fake_session_execute(session_id, command):
            nonlocal call_count
            call_count += 1
            return f"cmd-{call_count:03d}"

        sandbox.runtime.create_session = fake_create_session
        sandbox.runtime.delete_session = fake_delete_session
        sandbox.runtime.session_execute = fake_session_execute

        # First start
        cmd_id_1 = await sandbox.start_preview_server("python -m http.server 8080", 8080)
        assert cmd_id_1 == "cmd-001"
        assert 8080 in sandbox._preview_sessions

        first_session = sandbox._preview_sessions[8080]
        # Second start on the same port
        cmd_id_2 = await sandbox.start_preview_server("python -m http.server 8080", 8080)
        assert cmd_id_2 == "cmd-002"

        # Old session should have been deleted, and the replacement is distinct.
        assert first_session in deleted_sessions
        assert sandbox._preview_sessions[8080] != first_session

    async def test_multiple_ports_get_separate_sessions(self, sandbox):
        """Different ports get different sessions."""
        created_sessions = []
        call_count = 0

        async def fake_create_session(session_id):
            created_sessions.append(session_id)

        async def fake_session_execute(session_id, command):
            nonlocal call_count
            call_count += 1
            return f"cmd-{call_count:03d}"

        sandbox.runtime.create_session = fake_create_session
        sandbox.runtime.session_execute = fake_session_execute

        await sandbox.start_preview_server("python -m http.server 3000", 3000)
        await sandbox.start_preview_server("python -m http.server 8080", 8080)

        assert any(sid.startswith("preview-3000-") for sid in created_sessions)
        assert any(sid.startswith("preview-8080-") for sid in created_sessions)
        assert 3000 in sandbox._preview_sessions
        assert 8080 in sandbox._preview_sessions
        assert sandbox._preview_sessions[3000] in created_sessions
        assert sandbox._preview_sessions[8080] in created_sessions
        assert sandbox._preview_sessions[3000] != sandbox._preview_sessions[8080]


class TestGetPreviewServerLogs:
    """Sandbox.get_preview_server_logs with mocked runtime sessions."""

    async def test_logs_for_running_server(self, sandbox):
        """Get logs for a running preview server."""
        async def fake_create_session(session_id):
            pass

        async def fake_session_execute(session_id, command):
            return "cmd-001"

        async def fake_session_logs(session_id):
            return SessionCommandResult(
                cmd_id="cmd-001",
                exit_code=None,  # still running
                stdout="Serving HTTP on 0.0.0.0 port 8080\n",
                stderr="",
            )

        sandbox.runtime.create_session = fake_create_session
        sandbox.runtime.session_execute = fake_session_execute
        sandbox.runtime.session_logs = fake_session_logs

        await sandbox.start_preview_server("python -m http.server 8080", 8080)

        logs = await sandbox.get_preview_server_logs(8080)

        assert logs["success"] is True
        assert logs["is_running"] is True
        assert logs["port"] == 8080
        assert "Serving HTTP" in logs["stdout"]

    async def test_logs_for_nonexistent_port(self, sandbox):
        """Getting logs for a non-tracked port returns a failure result."""
        logs = await sandbox.get_preview_server_logs(9999)

        assert logs["success"] is False
        assert logs["is_running"] is False
        assert logs["port"] == 9999
        assert "No preview session" in logs["stderr"]

    async def test_logs_for_exited_server(self, sandbox):
        """Logs show exit code when server has stopped."""
        async def fake_create_session(session_id):
            pass

        async def fake_session_execute(session_id, command):
            return "cmd-001"

        async def fake_session_logs(session_id):
            return SessionCommandResult(
                cmd_id="cmd-001",
                exit_code=1,
                stdout="",
                stderr="Address already in use",
            )

        sandbox.runtime.create_session = fake_create_session
        sandbox.runtime.session_execute = fake_session_execute
        sandbox.runtime.session_logs = fake_session_logs

        await sandbox.start_preview_server("python -m http.server 8080", 8080)

        logs = await sandbox.get_preview_server_logs(8080)

        assert logs["success"] is True
        assert logs["is_running"] is False
        assert logs["exit_code"] == 1
        assert "Address already in use" in logs["stderr"]
