"""
Tests for DaytonaRuntime and DaytonaProvider with mocked Daytona SDK.

Covers:
- DaytonaRuntime delegates all operations to the SDK sandbox object
- DaytonaRuntime maps SDK state strings to RuntimeState enum
- DaytonaRuntime exposes correct abilities and metadata
- DaytonaProvider.create() returns DaytonaRuntime
- DaytonaProvider.get() returns DaytonaRuntime
- DaytonaProvider.close() delegates to client
- DaytonaProvider.is_transient_error() classifies errors correctly
"""

import json
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from daytona.v0 import DaytonaError, DaytonaNotFoundError
from daytona.v0.common.snapshot import PaginatedSnapshots, Snapshot
from daytona_api_client import SnapshotState

from harness.config.core import DaytonaConfig
from harness.core.sandbox._defaults import SANDBOX_IMAGE_ENV, sandbox_thread_env
from harness.core.sandbox.providers import _daytona_exec
from harness.core.sandbox.providers._daytona_exec import (
    exec_capped,
    session_command_logs_capped,
)
from harness.core.sandbox.runtime import (
    ExecResult,
    RuntimeState,
    SandboxGoneError,
)
from tests.unit.core.sandbox.fake_daytona_toolbox import (
    FakeResponse,
    fake_sdk_sandbox,
    toolbox_process,
)


def _snapshot(name: str, state: str, day: int = 1) -> Snapshot:
    return Snapshot.model_construct(
        name=name,
        state=SnapshotState(state),
        created_at=datetime(2026, 11, day, tzinfo=UTC),
        error_reason=None,
    )


def _page(*snapshots: Snapshot, page: int = 1, total_pages: int = 1) -> PaginatedSnapshots:
    return PaginatedSnapshots.model_construct(
        items=list(snapshots), total=len(snapshots), page=page, total_pages=total_pages
    )


def _sdk_stream(*chunks: bytes, error: Exception | None = None):
    """What the SDK's ``download_file_stream`` hands back: *chunks*, then
    *error* if given."""

    async def stream():
        for chunk in chunks:
            yield chunk
        if error is not None:
            raise error

    return stream()


# ---------------------------------------------------------------------------
# DaytonaRuntime
# ---------------------------------------------------------------------------


class TestDaytonaRuntime:
    """Mock the SDK sandbox object, verify DaytonaRuntime delegates correctly."""

    @pytest.fixture
    def mock_sdk_sandbox(self):
        return fake_sdk_sandbox()

    @pytest.fixture
    def runtime(self, mock_sdk_sandbox):
        from harness.core.sandbox.providers.daytona_runtime import DaytonaRuntime

        return DaytonaRuntime(mock_sdk_sandbox)

    @pytest.mark.asyncio
    async def test_exec_delegates(self, runtime, mock_sdk_sandbox):
        result = await runtime.exec("echo hello")
        mock_sdk_sandbox.process.exec.assert_called_once()
        assert isinstance(result, ExecResult)
        assert result.exit_code == 0

    @pytest.mark.asyncio
    async def test_upload_file_delegates(self, runtime, mock_sdk_sandbox):
        from harness.core.sandbox.providers.daytona_runtime import _FS_TIMEOUT_S

        await runtime.upload_file(b"data", "/path/file.txt")
        mock_sdk_sandbox.fs.upload_file.assert_called_once()
        assert (
            mock_sdk_sandbox.fs.upload_file.call_args.kwargs["timeout"]
            == _FS_TIMEOUT_S
        )

    @pytest.mark.asyncio
    async def test_upload_files_delegates(self, runtime, mock_sdk_sandbox):
        from harness.core.sandbox.providers.daytona_runtime import _FS_TIMEOUT_S

        await runtime.upload_files([(b"a", "/a.txt"), (b"b", "/b.txt")])
        mock_sdk_sandbox.fs.upload_files.assert_called_once()
        assert (
            mock_sdk_sandbox.fs.upload_files.call_args.kwargs["timeout"]
            == _FS_TIMEOUT_S
        )

    @pytest.mark.asyncio
    async def test_download_file_reads_the_stream(self, runtime, mock_sdk_sandbox):
        from harness.core.sandbox.providers.daytona_runtime import _STREAM_TIMEOUT_S

        mock_sdk_sandbox.fs.download_file_stream = AsyncMock(
            return_value=_sdk_stream(b"con", b"tent")
        )
        data = await runtime.download_file("/path/file.txt")
        mock_sdk_sandbox.fs.download_file_stream.assert_called_once_with(
            "/path/file.txt", timeout=_STREAM_TIMEOUT_S
        )
        assert data == b"content"

    @pytest.mark.asyncio
    async def test_an_empty_file_the_sdk_fails_on_reads_as_empty(
        self, runtime, mock_sdk_sandbox
    ):
        """The SDK raises for a file with no bytes instead of ending; the
        sandbox saying the file is empty answers it."""
        mock_sdk_sandbox.fs.download_file_stream = AsyncMock(
            return_value=_sdk_stream(
                error=DaytonaError("No file data received for: /w/empty.txt")
            )
        )
        runtime.exec = AsyncMock(return_value=ExecResult("", "", 0))

        assert [c async for c in runtime.download_file_stream("/w/empty.txt")] == []
        assert "! -s /w/empty.txt" in runtime.exec.await_args.args[0]

    @pytest.mark.asyncio
    async def test_a_file_with_bytes_the_sdk_fails_on_still_fails(
        self, runtime, mock_sdk_sandbox
    ):
        mock_sdk_sandbox.fs.download_file_stream = AsyncMock(
            return_value=_sdk_stream(
                error=DaytonaError("No file data received for: /w/full.txt")
            )
        )
        runtime.exec = AsyncMock(return_value=ExecResult("", "", 1))

        with pytest.raises(DaytonaError, match="No file data"):
            async for _ in runtime.download_file_stream("/w/full.txt"):
                pass

    @pytest.mark.asyncio
    async def test_another_stream_failure_asks_nothing_of_the_sandbox(
        self, runtime, mock_sdk_sandbox
    ):
        mock_sdk_sandbox.fs.download_file_stream = AsyncMock(
            return_value=_sdk_stream(error=DaytonaError("upstream reset"))
        )
        runtime.exec = AsyncMock(return_value=ExecResult("", "", 0))

        with pytest.raises(DaytonaError, match="upstream reset"):
            async for _ in runtime.download_file_stream("/w/f.txt"):
                pass
        runtime.exec.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_list_files_delegates(self, runtime, mock_sdk_sandbox):
        files = await runtime.list_files("/home/workspace")
        mock_sdk_sandbox.fs.list_files.assert_called_once()
        assert files == []

    @pytest.mark.asyncio
    async def test_start_delegates(self, runtime, mock_sdk_sandbox):
        await runtime.start()
        mock_sdk_sandbox.start.assert_called_once()

    @pytest.mark.asyncio
    async def test_stop_delegates(self, runtime, mock_sdk_sandbox):
        await runtime.stop()
        mock_sdk_sandbox.stop.assert_called_once()

    @pytest.mark.asyncio
    async def test_delete_delegates(self, runtime, mock_sdk_sandbox):
        await runtime.delete()
        mock_sdk_sandbox.delete.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_state_maps_started_to_running(self, runtime, mock_sdk_sandbox):
        mock_sdk_sandbox.state = "started"
        state = await runtime.get_state()
        assert state == RuntimeState.RUNNING

    @pytest.mark.asyncio
    async def test_get_state_maps_stopped(self, runtime, mock_sdk_sandbox):
        mock_sdk_sandbox.state = "stopped"
        state = await runtime.get_state()
        assert state == RuntimeState.STOPPED

    @pytest.mark.asyncio
    async def test_get_state_maps_restoring_to_starting(self, runtime, mock_sdk_sandbox):
        """A reconnect racing an archive restore must wait, not call start again."""
        mock_sdk_sandbox.state = "restoring"
        state = await runtime.get_state()
        assert state == RuntimeState.STARTING

    @pytest.mark.asyncio
    async def test_get_state_maps_archiving(self, runtime, mock_sdk_sandbox):
        """Never error: a start mid-archive can break the sandbox for good."""
        mock_sdk_sandbox.state = "archiving"
        state = await runtime.get_state()
        assert state == RuntimeState.ARCHIVING

    @pytest.mark.asyncio
    async def test_recoverable_error_recovers(self, runtime, mock_sdk_sandbox):
        mock_sdk_sandbox.state = "error"
        mock_sdk_sandbox.recoverable = True
        await runtime.recover_from_error(timeout=90)
        mock_sdk_sandbox.recover.assert_awaited_once_with(timeout=90)
        mock_sdk_sandbox.start.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_unrecoverable_error_is_gone(self, runtime, mock_sdk_sandbox):
        """Daytona refuses start and recover alike, so a restart fails every open."""
        mock_sdk_sandbox.state = "error"
        mock_sdk_sandbox.recoverable = False
        mock_sdk_sandbox.error_reason = "error starting container: timed out"
        with pytest.raises(SandboxGoneError) as gone:
            await runtime.recover_from_error()
        assert "starting" not in str(gone.value)
        mock_sdk_sandbox.recover.assert_not_awaited()
        mock_sdk_sandbox.start.assert_not_awaited()

    @pytest.mark.parametrize(
        ("state", "recoverable"),
        [("resizing", False), ("error", None)],
    )
    @pytest.mark.asyncio
    async def test_no_verdict_restarts(self, runtime, mock_sdk_sandbox, state, recoverable):
        """Unlisted states read as error and a healthy sandbox reads not recoverable."""
        mock_sdk_sandbox.state = state
        mock_sdk_sandbox.recoverable = recoverable
        await runtime.recover_from_error(timeout=90)
        mock_sdk_sandbox.start.assert_awaited_once_with(timeout=90)
        mock_sdk_sandbox.recover.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_retry_after_a_recovery_that_landed_is_a_no_op(self, runtime, mock_sdk_sandbox):
        mock_sdk_sandbox.state = "started"
        mock_sdk_sandbox.recoverable = False
        await runtime.recover_from_error()
        mock_sdk_sandbox.start.assert_not_awaited()
        mock_sdk_sandbox.recover.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_archive_delegates(self, runtime, mock_sdk_sandbox):
        await runtime.archive()
        mock_sdk_sandbox.archive.assert_called_once()

    def test_id_property(self, runtime):
        assert runtime.id == "daytona-123"

    def test_working_dir_property(self, runtime):
        assert runtime.working_dir == "/home/workspace"

    def test_capabilities_includes_archive_and_snapshot(self, runtime):
        assert runtime.archives
        assert runtime.updates_env
        assert runtime.autostops

    @pytest.mark.asyncio
    async def test_get_metadata(self, runtime):
        meta = await runtime.get_metadata()
        assert meta["id"] == "daytona-123"
        assert meta["working_dir"] == "/home/workspace"

    @pytest.mark.asyncio
    async def test_finished_command_output_is_read_after_its_status(
        self, runtime, mock_sdk_sandbox
    ):
        # Logs fetched alongside the status that shows the command finished
        # may predate its last write, so the ones returned come after it.
        process = mock_sdk_sandbox.process
        process.execute_session_command = AsyncMock(return_value=MagicMock(cmd_id="c1"))
        process.get_session = AsyncMock(
            return_value=MagicMock(commands=[MagicMock(id="c1", exit_code=0)])
        )
        process.get_session_command_logs = AsyncMock(
            side_effect=[MagicMock(stdout="partial", stderr=""), MagicMock(stdout="all", stderr="")]
        )
        await runtime.session_execute("bg-0123456789ab", "job")

        result = await runtime.session_logs("bg-0123456789ab")

        assert (result.exit_code, result.stdout) == (0, "all")

    @pytest.mark.asyncio
    async def test_logs_follow_the_latest_command_not_the_one_started_here(
        self, runtime, mock_sdk_sandbox
    ):
        process = mock_sdk_sandbox.process
        process.execute_session_command = AsyncMock(return_value=MagicMock(cmd_id="c1"))
        process.get_session = AsyncMock(
            return_value=MagicMock(
                commands=[MagicMock(id="c1", exit_code=0), MagicMock(id="c2", exit_code=None)]
            )
        )

        async def logs(session_id, command_id, **_):
            return MagicMock(stdout=command_id, stderr="")

        process.get_session_command_logs = AsyncMock(side_effect=logs)
        await runtime.session_execute("bg-0123456789ab", "job")

        result = await runtime.session_logs("bg-0123456789ab")

        assert (result.cmd_id, result.exit_code, result.stdout) == ("c2", None, "c2")


class TestToolboxReads:
    """The toolbox's answers, read in chunks: JSON strings decoded across any
    cut, and nothing past a bound held."""

    TEXT = 'a"b\\c\n\t<>& é\U0001f600\x01/' * 40

    @pytest.mark.asyncio
    @pytest.mark.parametrize("ascii_only", [True, False])
    @pytest.mark.parametrize("chunk", [1, 2, 3, 5, 6, 7, 11, 12, 13, 4096])
    async def test_strings_cut_anywhere_decode_as_json_does(self, ascii_only, chunk):
        body = json.dumps({"exitCode": 0, "result": self.TEXT}, ensure_ascii=ascii_only)

        result = await exec_capped(toolbox_process(FakeResponse(body, chunk=chunk)), "cmd")

        assert (result.stdout, result.exit_code) == (self.TEXT, 0)

    @pytest.mark.asyncio
    async def test_an_older_toolbox_exit_code_is_read_from_code(self):
        body = json.dumps({"result": "out", "code": 2})

        result = await exec_capped(toolbox_process(FakeResponse(body)), "cmd")

        assert (result.stdout, result.exit_code) == ("out", 2)

    @pytest.mark.asyncio
    async def test_an_error_status_raises_the_sdks_error_from_the_start_of_its_body(self):
        body = json.dumps({"message": "no such session", "code": "NOT_FOUND"}) + " " * (
            1024 * 1024
        )
        response = FakeResponse(body, status=404, chunk=4096)

        with pytest.raises(DaytonaNotFoundError, match="no such session"):
            await session_command_logs_capped(
                toolbox_process(response), "s", "c", request_timeout=30
            )
        assert response.content.read_bytes <= _daytona_exec._ERROR_BODY_MAX
        assert response.closed

    @pytest.mark.asyncio
    async def test_a_body_past_the_bound_is_refused(self, monkeypatch):
        monkeypatch.setattr(_daytona_exec, "_BODY_MAX", 1000)
        body = json.dumps({"exitCode": 0, "result": "x" * 5000})
        response = FakeResponse(body, chunk=100)

        with pytest.raises(DaytonaError, match="Failed to execute command"):
            await exec_capped(toolbox_process(response), "cmd", cap=10)
        assert response.content.read_bytes <= 1100
        assert response.closed

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "body",
        [
            '{"exitCode": 0, "result": "cut sho',
            '["not", "an object"]',
            '{"exitCode": 0, "result": "bad \\x escape"}',
            '{"' + "k" * (70 * 1024) + '": 1}',
            "plain text",
        ],
    )
    async def test_a_malformed_body_is_an_sdk_error(self, body):
        with pytest.raises(DaytonaError, match="Failed to execute command"):
            await exec_capped(toolbox_process(FakeResponse(body, chunk=4096)), "cmd")


# ---------------------------------------------------------------------------
# DaytonaProvider
# ---------------------------------------------------------------------------


class TestDaytonaProvider:
    """Mock AsyncDaytona client, verify provider creates/gets runtimes."""

    @pytest.fixture
    def mock_daytona_client(self):
        client = AsyncMock()
        mock_sandbox = MagicMock()
        mock_sandbox.id = "new-123"
        mock_sandbox.state = "started"
        mock_sandbox.get_work_dir = MagicMock(return_value="/home/workspace")
        mock_sandbox.process.exec = AsyncMock(return_value=SimpleNamespace(result="", exit_code=0))
        client.create = AsyncMock(return_value=mock_sandbox)

        mock_existing = MagicMock()
        mock_existing.id = "existing-456"
        mock_existing.state = "started"
        mock_existing.get_work_dir = MagicMock(return_value="/home/workspace")
        client.get = AsyncMock(return_value=mock_existing)

        client.close = AsyncMock()
        return client

    @patch("harness.core.sandbox.providers.daytona.AsyncDaytona")
    @pytest.mark.asyncio
    async def test_create_returns_runtime(
        self, MockAsyncDaytona, mock_daytona_client
    ):
        from harness.core.sandbox.providers.daytona import DaytonaProvider
        from harness.core.sandbox.providers.daytona_runtime import DaytonaRuntime

        provider = DaytonaProvider.__new__(DaytonaProvider)
        provider._config = DaytonaConfig(api_key="test-key")
        provider._working_dir = "/home/workspace"
        provider._client = mock_daytona_client

        # Bypass snapshot logic for this unit test
        with patch.object(provider, "_ensure_snapshot", return_value=None):
            runtime = await provider.create(env_vars={"FOO": "bar"})

        assert isinstance(runtime, DaytonaRuntime)
        mock_daytona_client.create.assert_called_once()

    @staticmethod
    def _sandbox_missing(name: str, missing: str) -> MagicMock:
        sandbox = MagicMock()
        sandbox.id = name
        sandbox.process.exec = AsyncMock(
            return_value=SimpleNamespace(result=missing, exit_code=0)
        )
        return sandbox

    @staticmethod
    def _bare_provider(client):
        from harness.core.sandbox.providers.daytona import DaytonaProvider

        provider = DaytonaProvider.__new__(DaytonaProvider)
        provider._config = DaytonaConfig(api_key="test-key")
        provider._working_dir = "/home/workspace"
        provider._client = client
        return provider

    @pytest.mark.asyncio
    async def test_a_sandbox_without_bash_or_python_is_replaced_once(self):
        """A runner serving the wrong image hands out a sandbox nothing can run
        in; it is deleted and the create is tried once more."""
        broken = self._sandbox_missing("broken", "bash\npython3\nuv\n")
        healthy = self._sandbox_missing("healthy", "")
        client = AsyncMock()
        client.create = AsyncMock(side_effect=[broken, healthy])
        provider = self._bare_provider(client)

        with patch.object(provider, "_ensure_snapshot", return_value=None):
            runtime = await provider.create()

        assert runtime.id == "healthy"
        client.delete.assert_awaited_once_with(broken)

    @pytest.mark.asyncio
    async def test_a_second_broken_sandbox_fails_with_the_reason(self):
        from harness.core.sandbox.providers.daytona import SandboxImageBrokenError

        first = self._sandbox_missing("first", "python3\n")
        second = self._sandbox_missing("second", "python3\n")
        client = AsyncMock()
        client.create = AsyncMock(side_effect=[first, second])
        provider = self._bare_provider(client)

        with patch.object(provider, "_ensure_snapshot", return_value=None):
            with pytest.raises(SandboxImageBrokenError, match="without python3"):
                await provider.create()

        assert [c.args[0] for c in client.delete.await_args_list] == [first, second]

    @pytest.mark.asyncio
    async def test_a_sandbox_whose_check_fails_is_deleted_not_leaked(self):
        sandbox = MagicMock()
        sandbox.id = "unchecked"
        sandbox.process.exec = AsyncMock(side_effect=RuntimeError("Failed to execute command"))
        client = AsyncMock()
        client.create = AsyncMock(return_value=sandbox)
        provider = self._bare_provider(client)

        with patch.object(provider, "_ensure_snapshot", return_value=None):
            with pytest.raises(RuntimeError, match="Failed to execute command"):
                await provider.create()

        client.delete.assert_awaited_once_with(sandbox)

    @pytest.mark.asyncio
    async def test_a_check_that_exits_nonzero_without_output_replaces_the_sandbox(self):
        failed = MagicMock()
        failed.id = "failed"
        failed.process.exec = AsyncMock(return_value=SimpleNamespace(result="", exit_code=127))
        healthy = self._sandbox_missing("healthy", "")
        client = AsyncMock()
        client.create = AsyncMock(side_effect=[failed, healthy])
        provider = self._bare_provider(client)

        with patch.object(provider, "_ensure_snapshot", return_value=None):
            runtime = await provider.create()

        assert runtime.id == "healthy"
        client.delete.assert_awaited_once_with(failed)

    @pytest.mark.asyncio
    async def test_shell_noise_in_the_check_output_is_not_a_missing_tool(self):
        sandbox = self._sandbox_missing("noisy", "warning: locale not set\n")
        client = AsyncMock()
        client.create = AsyncMock(return_value=sandbox)
        provider = self._bare_provider(client)

        with patch.object(provider, "_ensure_snapshot", return_value=None):
            runtime = await provider.create()

        assert runtime.id == "noisy"
        client.delete.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_refused_delete_of_a_broken_sandbox_is_retried(self, monkeypatch):
        from daytona.v0 import DaytonaError

        monkeypatch.setattr("asyncio.sleep", AsyncMock())
        broken = self._sandbox_missing("broken", "python3\n")
        healthy = self._sandbox_missing("healthy", "")
        client = AsyncMock()
        client.create = AsyncMock(side_effect=[broken, healthy])
        client.delete = AsyncMock(side_effect=[DaytonaError("busy", status_code=503), None])
        provider = self._bare_provider(client)

        with patch.object(provider, "_ensure_snapshot", return_value=None):
            runtime = await provider.create()

        assert runtime.id == "healthy"
        assert [c.args[0] for c in client.delete.await_args_list] == [broken, broken]

    @pytest.mark.asyncio
    async def test_a_toolbox_answering_503_keeps_the_sandbox(self, monkeypatch):
        from daytona.v0 import DaytonaError

        monkeypatch.setattr("asyncio.sleep", AsyncMock())
        sandbox = self._sandbox_missing("busy", "")
        sandbox.process.exec = AsyncMock(
            side_effect=[
                DaytonaError("Failed to execute command: unavailable", status_code=503),
                SimpleNamespace(result="", exit_code=0),
            ]
        )
        client = AsyncMock()
        client.create = AsyncMock(return_value=sandbox)
        provider = self._bare_provider(client)

        with patch.object(provider, "_ensure_snapshot", return_value=None):
            runtime = await provider.create()

        assert runtime.id == "busy"
        client.delete.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_cancelled_delete_finishes_before_the_cancel_propagates(self):
        import asyncio

        deleted = asyncio.Event()
        started = asyncio.Event()

        async def slow_delete(_sandbox):
            started.set()
            await asyncio.sleep(0.05)
            deleted.set()

        client = AsyncMock()
        client.delete = slow_delete
        provider = self._bare_provider(client)
        from harness.core.sandbox.providers._client_lifetime import shielded

        task = asyncio.create_task(shielded(provider._discard(MagicMock(id="x"), "test")))
        await started.wait()
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task
        assert deleted.is_set()

    @pytest.mark.asyncio
    async def test_a_toolbox_not_answering_yet_keeps_the_sandbox(self, monkeypatch):
        """Create returns at started, which can be before the toolbox answers;
        that sandbox is healthy and is checked again rather than replaced."""
        monkeypatch.setattr("asyncio.sleep", AsyncMock())
        sandbox = MagicMock()
        sandbox.id = "slow"
        sandbox.process.exec = AsyncMock(
            side_effect=[ConnectionResetError("toolbox"), SimpleNamespace(result="", exit_code=0)]
        )
        client = AsyncMock()
        client.create = AsyncMock(return_value=sandbox)
        provider = self._bare_provider(client)

        with patch.object(provider, "_ensure_snapshot", return_value=None):
            runtime = await provider.create()

        assert runtime.id == "slow"
        client.create.assert_awaited_once()
        client.delete.assert_not_awaited()

    @patch("harness.core.sandbox.providers.daytona.AsyncDaytona")
    @pytest.mark.asyncio
    async def test_create_raises_when_elevated_tier_snapshot_missing(
        self, MockAsyncDaytona, mock_daytona_client
    ):
        """An elevated tier whose snapshot can't be built must fail loudly, not
        silently create a base-sized (under-provisioned) sandbox for a billed tier."""
        from harness.core.sandbox.providers.daytona import DaytonaProvider

        provider = DaytonaProvider.__new__(DaytonaProvider)
        provider._config = DaytonaConfig(api_key="test-key")  # default_tier=standard
        provider._working_dir = "/home/workspace"
        provider._client = mock_daytona_client

        # performance resolves to real resources; snapshot build fails (None).
        with patch.object(provider, "_ensure_snapshot", return_value=None):
            with pytest.raises(RuntimeError, match="tier snapshot"):
                await provider.create(tier="performance")

        mock_daytona_client.create.assert_not_called()

    def test_snapshot_hash_changes_on_resource_retune(self):
        """C1: retuning a tier's cpu (same packages) must change the snapshot
        hash so the stale-sized snapshot isn't silently reused."""
        from daytona.v0 import Resources

        provider = self._snapshot_provider()

        def family(cpu):
            return provider._image_name(
                ["pkg-a"], "standard", Resources(cpu=cpu, memory=1, disk=3)
            ).family

        # Same resources, same packages -> stable (deterministic cache key).
        assert family(1) == family(1)
        assert family(1) != family(2)

    def test_snapshot_hash_covers_image_env(self):
        """An env-only edit must move the hash. Nothing else in the hash changes
        when a variable is added to SANDBOX_IMAGE_ENV, so without this the name
        is unchanged, the old snapshot is reused verbatim, and the new variable
        is never built (NODE_PATH shipped dead this way)."""
        from daytona.v0 import Resources

        provider = self._snapshot_provider()
        res = Resources(cpu=1, memory=1, disk=3)

        baseline = provider._image_name([], "standard", res).family
        with patch(
            "harness.core.sandbox.providers._image_recipe.SANDBOX_IMAGE_ENV",
            {**SANDBOX_IMAGE_ENV, "NEW_VAR": "/somewhere"},
        ):
            with_added = provider._image_name([], "standard", res).family

        assert baseline != with_added

    def test_snapshot_image_bakes_every_shared_env_var(self):
        """Both delivery layers carry the same values: the image ENV here, and
        the create-time injection in Sandbox._build_sandbox_env_vars."""
        provider = self._snapshot_provider()

        dockerfile = provider._create_snapshot_image([]).dockerfile()
        for key, value in SANDBOX_IMAGE_ENV.items():
            assert f"ENV {key}={value}" in dockerfile

    def test_snapshot_image_caps_threads_at_the_tier_cpu(self):
        """The tier's cpu is baked as the BLAS/OpenMP cap. NumPy sizes its pools
        from the host's visible CPU count, which the sandbox's cgroup does not
        mask, so an uncapped 2-vCPU sandbox oversubscribes by an order of
        magnitude. A snapshot is per tier, so the image can carry the number."""
        from daytona.v0 import Resources

        provider = self._snapshot_provider()

        dockerfile = provider._create_snapshot_image(
            [], resources=Resources(cpu=4, memory=8, disk=10)
        ).dockerfile()
        for key in sandbox_thread_env(4):
            assert f"ENV {key}=4" in dockerfile

    def test_config_rejects_default_tier_missing_from_tiers(self):
        """C4a: the default tier must be present in resource_tiers, else the
        create path can't size base sandboxes — fail fast at config load."""
        from harness.config.core import ResourceTier

        with pytest.raises(ValueError, match="default_tier"):
            DaytonaConfig(
                default_tier="ghost",
                resource_tiers={
                    "standard": ResourceTier(cpu=1, memory=1, disk=3)
                },
            )

    @pytest.mark.asyncio
    async def test_ensure_snapshot_name_changes_on_resource_retune(self):
        """C1 end-to-end: the built snapshot NAME differs across a resize, so a
        retune yields a new snapshot instead of reusing the stale-sized one."""
        from daytona.v0 import Resources

        provider = self._snapshot_provider()

        name_small = await provider._ensure_snapshot(
            ["pkg"], tier="performance",
            resources=Resources(cpu=2, memory=4, disk=5),
        )
        name_big = await provider._ensure_snapshot(
            ["pkg"], tier="performance",
            resources=Resources(cpu=4, memory=8, disk=10),
        )
        assert name_small and name_big
        assert name_small != name_big
        assert name_small.startswith("ptc-base-performance-")

    @pytest.mark.asyncio
    async def test_prebuilt_snapshot_name_is_the_one_create_looks_for(self):
        """scripts/daytona_snapshots.py builds what ``snapshot_name`` says; a
        sandbox only starts from it if create asks for the same name."""
        provider = self._snapshot_provider(snapshot_name="la")

        for tier in provider._config.resource_tiers:
            _, resources = provider._resolve_tier(tier)
            asked = await provider._ensure_snapshot(
                ["pkg"], tier=tier, resources=resources
            )
            assert asked == provider.snapshot_name(["pkg"], tier=tier)
            assert asked.startswith(f"la-{tier}-")

    @staticmethod
    def _snapshot_provider(client=None, **config):
        """A provider whose organization has no snapshots until a test lists some."""
        from daytona.v0 import DaytonaNotFoundError

        from harness.core.sandbox.providers.daytona import DaytonaProvider

        provider = DaytonaProvider.__new__(DaytonaProvider)
        provider._working_dir = "/home/workspace"
        provider._config = DaytonaConfig(api_key="test-key", **config)
        provider._client = client or AsyncMock()
        provider._client.snapshot.get = AsyncMock(side_effect=DaytonaNotFoundError("absent"))
        provider._client.snapshot.list = AsyncMock(return_value=_page())
        return provider

    def _wanted(self, provider, packages=("pkg",)):
        choice, resources = provider._resolve_tier(None)
        wanted = provider._image_name(list(packages), choice.name, resources)
        return wanted, choice, resources

    @pytest.mark.asyncio
    async def test_an_active_snapshot_costs_one_lookup(self):
        client = AsyncMock()
        provider = self._snapshot_provider(client)
        wanted, choice, resources = self._wanted(provider)
        client.snapshot.get = AsyncMock(return_value=_snapshot(str(wanted), "active"))

        got = await provider._ensure_snapshot(["pkg"], tier=choice.name, resources=resources)

        assert got == str(wanted)
        client.snapshot.get.assert_awaited_once_with(str(wanted))
        client.snapshot.list.assert_not_awaited()
        client.snapshot.create.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("listed", ["pending", "pulling", "building", "snapshotting"])
    async def test_a_build_under_way_is_waited_on_not_duplicated(self, listed, monkeypatch):
        """Another worker's first create, or the prebuild, holds the name in any
        of these on its way to active, and a sandbox started before then fails."""
        monkeypatch.setattr("asyncio.sleep", AsyncMock())
        client = AsyncMock()
        provider = self._snapshot_provider(client)
        wanted, choice, resources = self._wanted(provider)
        name = str(wanted)
        client.snapshot.list = AsyncMock(return_value=_page(_snapshot(name, listed)))
        client.snapshot.get = AsyncMock(
            side_effect=[_snapshot(name, listed), _snapshot(name, "active")]
        )

        got = await provider._ensure_snapshot(["pkg"], tier=choice.name, resources=resources)

        assert got == name
        assert client.snapshot.get.await_count == 2
        client.snapshot.create.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("settles", "usable"), [("active", True), ("build_failed", False)])
    async def test_a_name_another_build_took_is_used_only_once_active(
        self, settles, usable, monkeypatch
    ):
        from daytona.v0 import DaytonaNotFoundError

        monkeypatch.setattr("asyncio.sleep", AsyncMock())
        client = AsyncMock()
        provider = self._snapshot_provider(client)
        wanted, choice, resources = self._wanted(provider)
        name = str(wanted)
        client.snapshot.create = AsyncMock(
            side_effect=RuntimeError(f"Snapshot with name {name} already exists")
        )
        client.snapshot.get = AsyncMock(
            side_effect=[
                DaytonaNotFoundError("absent"),
                _snapshot(name, "pending"),
                _snapshot(name, settles),
            ]
        )

        got = await provider._ensure_snapshot(["pkg"], tier=choice.name, resources=resources)

        assert got == (name if usable else None)

    @pytest.mark.asyncio
    async def test_an_inactive_snapshot_is_activated_before_use(self, monkeypatch):
        """Daytona deactivates a snapshot left unused and refuses to create a
        sandbox from it."""
        monkeypatch.setattr("asyncio.sleep", AsyncMock())
        client = AsyncMock()
        provider = self._snapshot_provider(client)
        wanted, choice, resources = self._wanted(provider)
        name = str(wanted)
        client.snapshot.activate = AsyncMock(return_value=_snapshot(name, "pending"))
        client.snapshot.get = AsyncMock(
            side_effect=[_snapshot(name, "inactive"), _snapshot(name, "active")]
        )

        got = await provider._ensure_snapshot(["pkg"], tier=choice.name, resources=resources)

        assert got == name
        client.snapshot.activate.assert_awaited_once_with(name)
        client.snapshot.list.assert_not_awaited()
        client.snapshot.create.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_name_another_build_took_that_settles_inactive_is_not_used(
        self, monkeypatch
    ):
        from daytona.v0 import DaytonaNotFoundError

        monkeypatch.setattr("asyncio.sleep", AsyncMock())
        client = AsyncMock()
        provider = self._snapshot_provider(client)
        wanted, choice, resources = self._wanted(provider)
        name = str(wanted)
        client.snapshot.create = AsyncMock(
            side_effect=RuntimeError(f"Snapshot with name {name} already exists")
        )
        client.snapshot.get = AsyncMock(
            side_effect=[DaytonaNotFoundError("absent"), _snapshot(name, "inactive")]
        )

        got = await provider._ensure_snapshot(["pkg"], tier=choice.name, resources=resources)

        assert got is None

    @pytest.mark.asyncio
    async def test_a_failed_snapshot_is_removed_and_built_again(self, monkeypatch):
        from daytona.v0 import DaytonaNotFoundError

        monkeypatch.setattr("asyncio.sleep", AsyncMock())
        client = AsyncMock()
        provider = self._snapshot_provider(client)
        wanted, choice, resources = self._wanted(provider)
        name = str(wanted)
        client.snapshot.get = AsyncMock(
            side_effect=[_snapshot(name, "build_failed"), DaytonaNotFoundError("gone")]
        )

        got = await provider._ensure_snapshot(["pkg"], tier=choice.name, resources=resources)

        assert got == name
        client.snapshot.delete.assert_awaited_once_with(name)
        assert client.snapshot.create.await_args.args[0].name == name

    def test_a_snapshot_is_named_by_its_base_and_its_toolset(self, monkeypatch):
        """A new table moves only the tag; a new base moves the family."""
        from harness.core.sandbox.providers import _image_recipe
        from harness.core.sandbox.providers._image_recipe import ImageName
        from harness.core.sandbox import toolset_table

        provider = self._snapshot_provider()
        wanted, _, resources = self._wanted(provider)
        assert re.fullmatch(r"ptc-base-standard-[0-9a-f]{8}", wanted.family)
        table = toolset_table.table()
        assert wanted.tag == f"{table.revision}-{table.version[:8]}"
        assert provider.snapshot_name(["pkg"], tier="standard") == str(wanted)

        monkeypatch.setattr(_image_recipe, "toolset_tag", lambda: "1-01234567")
        bumped = provider._image_name(["pkg"], "standard", resources)
        assert bumped == ImageName(wanted.family, "1-01234567")
        assert provider._image_name(["other"], "standard", resources).family != bumped.family

        # Without resources the family has no tier, as before.
        assert re.fullmatch(
            r"ptc-base-[0-9a-f]{8}", provider._image_name(["pkg"], "standard", None).family
        )

    @pytest.mark.asyncio
    async def test_a_create_takes_the_newest_snapshot_of_its_base(self, monkeypatch):
        """No snapshot for the exact pair: the newest active one with the same
        base serves, and nothing is built on the person's create."""
        from harness.core.sandbox.providers._image_recipe import ImageName

        monkeypatch.setattr("asyncio.sleep", AsyncMock())
        client = AsyncMock()
        provider = self._snapshot_provider(client)
        wanted, choice, resources = self._wanted(provider)
        other, _, _ = self._wanted(provider, ["other"])
        family = wanted.family
        client.snapshot.list = AsyncMock(
            return_value=_page(
                _snapshot(str(ImageName(family, "1-aaaaaaa1")), "active", 1),
                _snapshot(str(ImageName(family, "1-aaaaaaa3")), "build_failed", 4),
                _snapshot(str(ImageName(family, "1-aaaaaaa2")), "active", 3),
                _snapshot(str(ImageName(family, "1-aaaaaaa4")), "building", 5),
                _snapshot(str(ImageName(other.family, "1-aaaaaaa5")), "active", 6),
                _snapshot(f"{ImageName(family, '1-aaaaaaa6')}-x", "active", 7),
            )
        )

        got = await provider._ensure_snapshot(["pkg"], tier=choice.name, resources=resources)

        assert got == str(ImageName(family, "1-aaaaaaa2"))
        client.snapshot.create.assert_not_awaited()
        client.snapshot.get.assert_awaited_once_with(str(wanted))

    @pytest.mark.asyncio
    async def test_an_inactive_snapshot_of_the_base_is_activated_for_the_fallback(
        self, monkeypatch
    ):
        from harness.core.sandbox.providers._image_recipe import ImageName

        monkeypatch.setattr("asyncio.sleep", AsyncMock())
        client = AsyncMock()
        provider = self._snapshot_provider(client)
        wanted, choice, resources = self._wanted(provider)
        sibling = str(ImageName(wanted.family, "1-aaaaaaa1"))
        client.snapshot.list = AsyncMock(return_value=_page(_snapshot(sibling, "inactive")))
        client.snapshot.activate = AsyncMock(return_value=_snapshot(sibling, "active"))

        got = await provider._ensure_snapshot(["pkg"], tier=choice.name, resources=resources)

        assert got == sibling
        client.snapshot.activate.assert_awaited_once_with(sibling)
        client.snapshot.create.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_the_fallback_takes_an_active_sibling_first_and_activates_at_most_one(
        self, monkeypatch
    ):
        """Each activation can hold the create for minutes."""
        from harness.core.sandbox.providers._image_recipe import ImageName

        monkeypatch.setattr("asyncio.sleep", AsyncMock())
        client = AsyncMock()
        provider = self._snapshot_provider(client)
        wanted, choice, resources = self._wanted(provider)
        newer, older = (str(ImageName(wanted.family, tag)) for tag in ("1-aaaaaaa2", "1-aaaaaaa1"))
        client.snapshot.list = AsyncMock(
            return_value=_page(_snapshot(newer, "inactive", 3), _snapshot(older, "active", 2))
        )
        assert await provider._newest_usable_sibling(wanted) == older
        client.snapshot.activate.assert_not_awaited()

        oldest = str(ImageName(wanted.family, "1-aaaaaaa0"))
        client.snapshot.list = AsyncMock(
            return_value=_page(_snapshot(newer, "inactive", 3), _snapshot(oldest, "inactive", 1))
        )
        client.snapshot.activate = AsyncMock(return_value=_snapshot(newer, "error"))
        client.snapshot.get = AsyncMock(return_value=_snapshot(newer, "error"))
        assert await provider._newest_usable_sibling(wanted) is None
        client.snapshot.activate.assert_awaited_once_with(newer)

    @pytest.mark.asyncio
    async def test_a_prebuild_under_way_does_not_hold_a_create_that_can_fall_back(
        self, monkeypatch
    ):
        """``make daytona-snapshots`` building the new name takes many minutes;
        the snapshot before it serves meanwhile."""
        from harness.core.sandbox.providers._image_recipe import ImageName

        monkeypatch.setattr("asyncio.sleep", AsyncMock())
        client = AsyncMock()
        provider = self._snapshot_provider(client)
        wanted, choice, resources = self._wanted(provider)
        name, sibling = str(wanted), str(ImageName(wanted.family, "1-aaaaaaa1"))
        client.snapshot.get = AsyncMock(return_value=_snapshot(name, "building", 2))
        client.snapshot.list = AsyncMock(
            return_value=_page(_snapshot(name, "building", 2), _snapshot(sibling, "active", 1))
        )

        got = await provider._ensure_snapshot(["pkg"], tier=choice.name, resources=resources)

        assert got == sibling
        client.snapshot.get.assert_awaited_once_with(name)
        client.snapshot.create.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_new_base_with_nothing_to_fall_back_on_builds_the_exact_name(self):
        from harness.core.sandbox.providers._image_recipe import ImageName

        client = AsyncMock()
        provider = self._snapshot_provider(client)
        wanted, choice, resources = self._wanted(provider)
        other, _, _ = self._wanted(provider, ["other"])
        client.snapshot.list = AsyncMock(
            return_value=_page(_snapshot(str(ImageName(other.family, "1-aaaaaaa1")), "active"))
        )

        got = await provider._ensure_snapshot(["pkg"], tier=choice.name, resources=resources)

        assert got == str(wanted)
        assert client.snapshot.create.await_args.args[0].name == str(wanted)

    @pytest.mark.asyncio
    async def test_every_page_of_snapshots_is_read(self):
        from harness.core.sandbox.providers._image_recipe import ImageName

        client = AsyncMock()
        provider = self._snapshot_provider(client)
        wanted, choice, resources = self._wanted(provider)
        sibling = str(ImageName(wanted.family, "1-aaaaaaa1"))
        pages = {
            1: _page(_snapshot("unrelated", "active", 1), page=1, total_pages=2),
            2: _page(_snapshot(sibling, "active", 2), page=2, total_pages=2),
        }
        client.snapshot.list = AsyncMock(side_effect=lambda page, limit: pages[page])

        got = await provider._ensure_snapshot(["pkg"], tier=choice.name, resources=resources)

        assert got == sibling
        assert client.snapshot.list.await_count == 2
        client.snapshot.create.assert_not_awaited()

    def test_the_image_copies_the_toolset_runtime_and_converges_it(self):
        from daytona.v0 import Resources

        from harness.core.sandbox.providers._image_recipe import Copy, Run, toolset_steps

        provider = self._snapshot_provider()
        lines = provider._create_snapshot_image(
            [], resources=Resources(cpu=1, memory=1, disk=3)
        ).dockerfile().splitlines()
        copy, run = toolset_steps()
        assert isinstance(copy, Copy) and isinstance(run, Run)
        copies = [json.loads(line.removeprefix("COPY "))[-1] for line in lines if line.startswith("COPY ")]
        assert copies == [f"{copy.dest}/{f}" for f in copy.files]
        assert lines[lines.index(f"RUN {run.commands[0]}") - 1].startswith("COPY ")

    @patch("harness.core.sandbox.providers.daytona.AsyncDaytona")
    @pytest.mark.asyncio
    async def test_create_default_tier_resolves_configured_resources(
        self, MockAsyncDaytona, mock_daytona_client
    ):
        """C2: the default tier's configured cpu/mem/disk are now applied
        (resolved and baked into its snapshot) instead of being inert."""
        from harness.core.sandbox.providers.daytona import DaytonaProvider

        provider = DaytonaProvider.__new__(DaytonaProvider)
        provider._config = DaytonaConfig(api_key="test-key")  # standard 1/2/5
        provider._working_dir = "/home/workspace"
        provider._client = mock_daytona_client

        mock_ensure = AsyncMock(return_value="ptc-base-standard-deadbeef")
        with patch.object(provider, "_ensure_snapshot", mock_ensure):
            await provider.create()

        kwargs = mock_ensure.call_args.kwargs
        assert kwargs["tier"] == "standard"
        assert kwargs["resources"].cpu == 1
        assert kwargs["resources"].memory == 2
        assert kwargs["resources"].disk == 5

    @patch("harness.core.sandbox.providers.daytona.AsyncDaytona")
    @pytest.mark.asyncio
    async def test_create_default_tier_no_raise_when_snapshot_missing(
        self, MockAsyncDaytona, mock_daytona_client
    ):
        """C2 guardrail: the default tier degrades to a base-sized sandbox when
        its snapshot can't be built — base-size ~= default, so no hard failure."""
        from harness.core.sandbox.providers.daytona import DaytonaProvider
        from harness.core.sandbox.providers.daytona_runtime import DaytonaRuntime

        provider = DaytonaProvider.__new__(DaytonaProvider)
        provider._config = DaytonaConfig(api_key="test-key")
        provider._working_dir = "/home/workspace"
        provider._client = mock_daytona_client

        with patch.object(provider, "_ensure_snapshot", return_value=None):
            runtime = await provider.create(tier="standard")

        assert isinstance(runtime, DaytonaRuntime)
        mock_daytona_client.create.assert_called_once()

    @patch("harness.core.sandbox.providers.daytona.AsyncDaytona")
    @pytest.mark.asyncio
    async def test_create_elevated_tier_no_raise_when_snapshots_disabled(
        self, MockAsyncDaytona, mock_daytona_client
    ):
        """Guardrail: snapshots globally disabled never expected a sized snapshot,
        so an elevated tier degrades to base-sized instead of raising."""
        from harness.core.sandbox.providers.daytona import DaytonaProvider
        from harness.core.sandbox.providers.daytona_runtime import DaytonaRuntime

        provider = DaytonaProvider.__new__(DaytonaProvider)
        provider._config = DaytonaConfig(api_key="test-key", snapshot_enabled=False)
        provider._working_dir = "/home/workspace"
        provider._client = mock_daytona_client

        # _ensure_snapshot runs for real and returns None (disabled), no raise.
        runtime = await provider.create(tier="performance")

        assert isinstance(runtime, DaytonaRuntime)
        mock_daytona_client.create.assert_called_once()

    @patch("harness.core.sandbox.providers.daytona.AsyncDaytona")
    @pytest.mark.asyncio
    async def test_create_unknown_tier_falls_back_without_raising(
        self, MockAsyncDaytona, mock_daytona_client
    ):
        """C4b: a tier removed from config must stay recoverable — warn + base
        size, not raise (raising would lock the workspace out permanently)."""
        from harness.core.sandbox.providers.daytona import DaytonaProvider
        from harness.core.sandbox.providers.daytona_runtime import DaytonaRuntime

        provider = DaytonaProvider.__new__(DaytonaProvider)
        provider._config = DaytonaConfig(api_key="test-key")
        provider._working_dir = "/home/workspace"
        provider._client = mock_daytona_client

        with patch.object(provider, "_ensure_snapshot", return_value=None):
            runtime = await provider.create(tier="ghost-tier")

        assert isinstance(runtime, DaytonaRuntime)
        mock_daytona_client.create.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_returns_runtime(self, mock_daytona_client):
        from harness.core.sandbox.providers.daytona import DaytonaProvider
        from harness.core.sandbox.providers.daytona_runtime import DaytonaRuntime

        provider = DaytonaProvider.__new__(DaytonaProvider)
        provider._config = DaytonaConfig(api_key="test-key")
        provider._working_dir = "/home/workspace"
        provider._client = mock_daytona_client
        runtime = await provider.get("existing-456")
        assert isinstance(runtime, DaytonaRuntime)
        mock_daytona_client.get.assert_called_once_with("existing-456", request_timeout=30)

    @pytest.mark.asyncio
    async def test_close_delegates(self, mock_daytona_client):
        from harness.core.sandbox.providers.daytona import DaytonaProvider

        provider = DaytonaProvider.__new__(DaytonaProvider)
        provider._config = DaytonaConfig(api_key="test-key")
        provider._working_dir = "/home/workspace"
        provider._client = mock_daytona_client
        await provider.close()
        mock_daytona_client.close.assert_called_once()

    @pytest.mark.asyncio
    async def test_a_provider_dropped_unclosed_closes_its_client(self):
        """A retired session leaves its provider to whoever still holds it;
        the last to let go must not leave aiohttp an open session to warn of."""
        import asyncio
        import gc

        from harness.core.sandbox.providers import daytona as daytona_module

        client = MagicMock(close=AsyncMock())
        with patch.object(daytona_module, "AsyncDaytona", return_value=client):
            provider = daytona_module.DaytonaProvider(DaytonaConfig(api_key="test-key"))
        del provider
        gc.collect()
        for _ in range(3):
            await asyncio.sleep(0)
        client.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_provider_dropped_on_another_thread_closes_on_its_loop(self):
        """The collector runs on whichever thread allocates, a worker thread
        too, where no loop runs to close the client on."""
        import asyncio

        from harness.core.sandbox.providers import daytona as daytona_module

        client = MagicMock(close=AsyncMock())
        with patch.object(daytona_module, "AsyncDaytona", return_value=client):
            held = [daytona_module.DaytonaProvider(DaytonaConfig(api_key="test-key"))]
        await asyncio.to_thread(held.clear)
        for _ in range(3):
            await asyncio.sleep(0)
        client.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_runtime_still_in_use_keeps_its_providers_client_open(self):
        """A toolset converge holds only the runtime, past the session that
        made it; the sandbox object talks through the provider's client."""
        import asyncio
        import gc

        from harness.core.sandbox.providers import daytona as daytona_module

        client = MagicMock(close=AsyncMock(), get=AsyncMock(return_value=MagicMock(id="sb-1")))
        with patch.object(daytona_module, "AsyncDaytona", return_value=client):
            provider = daytona_module.DaytonaProvider(DaytonaConfig(api_key="test-key"))
        runtime = await provider.get("sb-1")
        del provider
        gc.collect()
        for _ in range(3):
            await asyncio.sleep(0)
        client.close.assert_not_awaited()

        del runtime
        gc.collect()
        for _ in range(3):
            await asyncio.sleep(0)
        client.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_closed_provider_is_not_closed_again_when_dropped(self):
        import asyncio
        import gc

        from harness.core.sandbox.providers import daytona as daytona_module

        client = MagicMock(close=AsyncMock())
        with patch.object(daytona_module, "AsyncDaytona", return_value=client):
            provider = daytona_module.DaytonaProvider(DaytonaConfig(api_key="test-key"))
        await provider.close()
        del provider
        gc.collect()
        for _ in range(3):
            await asyncio.sleep(0)
        client.close.assert_awaited_once()

    def test_is_transient_error_connection_reset(self):
        from harness.core.sandbox.providers.daytona import DaytonaProvider

        provider = DaytonaProvider.__new__(DaytonaProvider)
        assert provider.is_transient_error(
            ConnectionError("connection reset")
        )

    def test_is_transient_error_not_transient(self):
        from harness.core.sandbox.providers.daytona import DaytonaProvider

        provider = DaytonaProvider.__new__(DaytonaProvider)
        assert not provider.is_transient_error(ValueError("bad arg"))

    def test_is_transient_error_timeout(self):
        from harness.core.sandbox.providers.daytona import DaytonaProvider

        provider = DaytonaProvider.__new__(DaytonaProvider)
        assert provider.is_transient_error(Exception("timed out"))

    def test_is_transient_error_execution_not_transient(self):
        """'failed to execute command' should NOT be transient."""
        from harness.core.sandbox.providers.daytona import DaytonaProvider

        provider = DaytonaProvider.__new__(DaytonaProvider)
        assert not provider.is_transient_error(
            Exception("failed to execute command: timeout reached")
        )

    def test_is_transient_error_502(self):
        from harness.core.sandbox.providers.daytona import DaytonaProvider

        provider = DaytonaProvider.__new__(DaytonaProvider)
        assert provider.is_transient_error(Exception("502 bad gateway"))

    def test_is_transient_error_remote_disconnected(self):
        from harness.core.sandbox.providers.daytona import DaytonaProvider

        provider = DaytonaProvider.__new__(DaytonaProvider)
        assert provider.is_transient_error(
            Exception("RemoteDisconnected: peer closed")
        )


# ---------------------------------------------------------------------------
# DaytonaProvider.metrics_since
# ---------------------------------------------------------------------------

_T0 = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def _bucket(ts: datetime, **fields) -> SimpleNamespace:
    """An SDK ``SandboxMetrics``: what Daytona did not report is 0."""
    values = {
        "cpu_count": 2,
        "cpu_used_pct": 12.5,
        "disk_total": 10 * 2**30,
        "disk_used": 2**30,
        "mem_total": 4 * 2**30,
        "mem_used": 2**29,
        "mem_cache": 2**28,
    }
    return SimpleNamespace(timestamp=ts, **{**values, **fields})


def _metrics_provider(buckets):
    from harness.core.sandbox.providers.daytona import DaytonaProvider

    provider = DaytonaProvider.__new__(DaytonaProvider)
    sdk_sandbox = MagicMock()
    sdk_sandbox.get_metrics = AsyncMock(return_value=buckets)
    sdk_sandbox.start = AsyncMock()
    provider._client = MagicMock()
    provider._client.get = AsyncMock(return_value=sdk_sandbox)
    return provider, sdk_sandbox


class TestDaytonaMetricsSince:
    def test_reports_metrics(self):
        from harness.core.sandbox.providers.daytona import DaytonaProvider

        assert DaytonaProvider.reports_metrics is True

    @pytest.mark.asyncio
    async def test_maps_fields_and_reads_without_starting(self):
        provider, sdk_sandbox = _metrics_provider([_bucket(_T0 + timedelta(minutes=1))])
        until = _T0 + timedelta(hours=1)

        [sample] = await provider.metrics_since("sbx", _T0, until=until)

        provider._client.get.assert_awaited_once_with("sbx", request_timeout=30)
        sdk_sandbox.start.assert_not_awaited()
        sdk_sandbox.get_metrics.assert_awaited_once_with(_T0, until)
        assert sample.timestamp == _T0 + timedelta(minutes=1)
        assert sample.cpu_used_pct == 12.5
        assert sample.cpu_count == 2
        assert sample.mem_used_bytes == 2**29
        assert sample.mem_cache_bytes == 2**28
        assert sample.mem_total_bytes == 4 * 2**30
        assert sample.disk_used_bytes == 2**30
        assert sample.disk_total_bytes == 10 * 2**30

    @pytest.mark.asyncio
    async def test_without_until_the_window_ends_now(self):
        provider, sdk_sandbox = _metrics_provider([])

        await provider.metrics_since("sbx", _T0)

        end = sdk_sandbox.get_metrics.await_args.args[1]
        assert end.tzinfo is not None
        assert abs(datetime.now(UTC) - end) < timedelta(seconds=5)

    @pytest.mark.asyncio
    async def test_unreported_sizes_are_none_and_idle_cpu_is_a_reading(self):
        provider, _ = _metrics_provider(
            [
                _bucket(
                    _T0 + timedelta(minutes=1),
                    cpu_count=0,
                    cpu_used_pct=0.0,
                    disk_total=0,
                    disk_used=0,
                    mem_total=0,
                )
            ]
        )

        [sample] = await provider.metrics_since("sbx", _T0)

        assert sample.cpu_used_pct == 0.0
        assert sample.cpu_count is None
        assert sample.mem_total_bytes is None
        assert sample.disk_total_bytes is None
        assert sample.disk_used_bytes is None

    @pytest.mark.asyncio
    async def test_window_is_strict_after_since_and_up_to_until(self):
        until = _T0 + timedelta(minutes=10)
        provider, _ = _metrics_provider(
            [
                _bucket(_T0),
                _bucket(_T0 + timedelta(minutes=5)),
                _bucket(until),
                _bucket(until + timedelta(seconds=1)),
            ]
        )

        samples = await provider.metrics_since("sbx", _T0, until=until)

        assert [s.timestamp for s in samples] == [_T0 + timedelta(minutes=5), until]

    @pytest.mark.asyncio
    async def test_samples_are_oldest_first_and_utc(self):
        naive = datetime(2026, 1, 1, 12, 5)
        provider, _ = _metrics_provider(
            [
                _bucket(_T0 + timedelta(minutes=9)),
                _bucket(naive),
                _bucket(_T0 + timedelta(minutes=7)),
            ]
        )

        samples = await provider.metrics_since("sbx", _T0)

        assert [s.timestamp for s in samples] == [
            _T0 + timedelta(minutes=5),
            _T0 + timedelta(minutes=7),
            _T0 + timedelta(minutes=9),
        ]
        assert all(s.timestamp.utcoffset() == timedelta(0) for s in samples)

    @pytest.mark.asyncio
    async def test_sdk_errors_propagate(self):
        provider, sdk_sandbox = _metrics_provider([])
        sdk_sandbox.get_metrics.side_effect = RuntimeError("telemetry down")

        with pytest.raises(RuntimeError, match="telemetry down"):
            await provider.metrics_since("sbx", _T0)

        provider._client.get.side_effect = RuntimeError("lookup failed")
        with pytest.raises(RuntimeError, match="lookup failed"):
            await provider.metrics_since("sbx", _T0)

    @pytest.mark.asyncio
    async def test_a_429_on_the_cause_is_a_rate_limited_error(self):
        from daytona.v0 import DaytonaError

        from harness.core.sandbox.runtime import SandboxRateLimitedError

        provider, sdk_sandbox = _metrics_provider([])
        cause = RuntimeError("too many requests")
        cause.status = 429  # type: ignore[attr-defined]
        error = DaytonaError("Failed to get sandbox metrics\nrate limited")
        error.__cause__ = cause
        sdk_sandbox.get_metrics.side_effect = error

        with pytest.raises(SandboxRateLimitedError, match="Failed to get sandbox metrics"):
            await provider.metrics_since("sbx", _T0)

    @pytest.mark.asyncio
    async def test_any_other_status_propagates_unchanged(self):
        from daytona.v0 import DaytonaError

        from harness.core.sandbox.runtime import SandboxRateLimitedError

        provider, sdk_sandbox = _metrics_provider([])
        error = DaytonaError("not found", status_code=404)
        sdk_sandbox.get_metrics.side_effect = error

        with pytest.raises(DaytonaError) as raised:
            await provider.metrics_since("sbx", _T0)

        assert raised.value is error
        assert not isinstance(raised.value, SandboxRateLimitedError)

    @pytest.mark.asyncio
    async def test_memory_in_use_is_not_adjusted_by_the_cache(self):
        provider, _ = _metrics_provider(
            [_bucket(_T0 + timedelta(minutes=1), mem_used=2**29, mem_cache=2**28)]
        )

        [sample] = await provider.metrics_since("sbx", _T0)

        assert sample.mem_used_bytes == 2**29
        assert sample.mem_cache_bytes == 2**28


class TestDaytonaAllocation:
    """What the usage ledger costs a run by, read without starting the sandbox."""

    @staticmethod
    def _provider(**fields):
        from harness.core.sandbox.providers.daytona import DaytonaProvider

        values = {
            "state": SimpleNamespace(value="stopped"),
            "cpu": 4,
            "memory": 8,
            "disk": 10,
            "auto_archive_interval": 10080,
            "sandbox_class": "container",
        }
        sdk_sandbox = SimpleNamespace(**{**values, **fields}, start=AsyncMock())
        provider = DaytonaProvider.__new__(DaytonaProvider)
        provider._client = MagicMock()
        provider._client.get = AsyncMock(return_value=sdk_sandbox)
        return provider, sdk_sandbox

    def test_reports_allocation(self):
        from harness.core.sandbox.providers.daytona import DaytonaProvider

        assert DaytonaProvider.reports_allocation is True

    @pytest.mark.asyncio
    async def test_reads_the_sandboxs_own_size_and_archive_interval(self):
        provider, sdk_sandbox = self._provider()

        found = await provider.allocation("sbx")

        provider._client.get.assert_awaited_once_with("sbx", request_timeout=30)
        sdk_sandbox.start.assert_not_awaited()
        assert found.state is RuntimeState.STOPPED
        assert (found.cpu, found.memory_gb, found.disk_gb) == (4.0, 8.0, 10.0)
        assert found.archive_after_s == 7 * 24 * 3600

    @pytest.mark.asyncio
    async def test_an_archived_sandbox_reads_as_archived(self):
        provider, _ = self._provider(state=SimpleNamespace(value="archived"))

        assert (await provider.allocation("sbx")).state is RuntimeState.ARCHIVED

    @pytest.mark.asyncio
    async def test_an_interval_of_0_is_daytonas_longest(self):
        provider, _ = self._provider(auto_archive_interval=0)

        assert (await provider.allocation("sbx")).archive_after_s == 30 * 86400

    @pytest.mark.asyncio
    async def test_a_stopped_vm_has_given_up_its_disk_and_is_never_archived(self):
        provider, _ = self._provider(sandbox_class="linux-vm")

        found = await provider.allocation("sbx")

        assert found.state is RuntimeState.ARCHIVED
        assert found.archive_after_s is None

    @pytest.mark.asyncio
    async def test_a_paused_vm_still_holds_its_disk(self):
        provider, _ = self._provider(
            sandbox_class="linux-vm", state=SimpleNamespace(value="paused")
        )

        assert (await provider.allocation("sbx")).state is RuntimeState.STOPPED

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("raw", "state"),
        [
            ("paused", RuntimeState.STOPPED),
            ("pausing", RuntimeState.STOPPING),
            ("resizing", None),
            ("destroying", None),
            ("unknown", None),
            ("build_failed", RuntimeState.ERROR),
        ],
    )
    async def test_only_a_failure_reads_as_an_error_and_the_unknown_as_nothing(
        self, raw, state
    ):
        provider, _ = self._provider(state=SimpleNamespace(value=raw))

        assert (await provider.allocation("sbx")).state is state

    @pytest.mark.asyncio
    async def test_a_destroyed_sandbox_is_gone(self):
        provider, _ = self._provider(state=SimpleNamespace(value="destroyed"))

        with pytest.raises(SandboxGoneError):
            await provider.allocation("sbx")
