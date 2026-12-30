"""
Tests for Sandbox delegation to runtime/provider after refactor.

Verifies that Sandbox routes operations through the abstract
SandboxRuntime/SandboxProvider interfaces rather than calling
the Daytona SDK directly.

Covers:
- execute_bash_command -> runtime.exec
- aupload_file_bytes -> runtime.upload_file
- adownload_file_bytes -> runtime.download_file
- als_directory -> runtime.list_files
- stop_sandbox -> runtime.stop
- cleanup -> runtime.delete + provider.close
- close -> provider.close
- the deadline each typed call takes from its timeout or size
"""

from unittest.mock import AsyncMock, MagicMock, patch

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
from harness.core.sandbox.retry import RetryPolicy
from harness.core.sandbox.runtime import (
    ExecResult,
    RuntimeState,
    SandboxGoneError,
    SandboxRuntime,
)
from tests.unit.core.sandbox.fake_provider import fake_provider
from tests.unit.sandbox_call_fakes import with_runtime_deadlines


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


@pytest.fixture
def mock_runtime():
    runtime = AsyncMock(spec=SandboxRuntime)
    runtime.id = "mock-runtime-1"
    runtime.working_dir = "/home/workspace"
    with_runtime_deadlines(runtime)
    runtime.exec = AsyncMock(return_value=ExecResult("output", "", 0))
    runtime.upload_file = AsyncMock()
    runtime.upload_files = AsyncMock()
    runtime.download_file = AsyncMock(return_value=b"data")
    runtime.list_files = AsyncMock(return_value=[{"name": "file.txt", "is_dir": False}])
    runtime.get_state = AsyncMock(return_value=RuntimeState.RUNNING)
    runtime.start = AsyncMock()
    runtime.stop = AsyncMock()
    runtime.delete = AsyncMock()
    return runtime


@pytest.fixture
def mock_provider(mock_runtime):
    provider = fake_provider()
    provider.create = AsyncMock(return_value=mock_runtime)
    provider.get = AsyncMock(return_value=mock_runtime)
    provider.close = AsyncMock()
    provider.is_transient_error = MagicMock(return_value=False)
    return provider


class TestSandboxDelegation:
    """Patch create_provider to return mock, verify Sandbox routes through runtime."""

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_execute_bash_routes_to_runtime_exec(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime

        await sandbox.execute_bash_command("ls -la")
        mock_runtime.exec.assert_called()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_aupload_file_bytes_routes_to_runtime(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime

        await sandbox.aupload_file_bytes("/test/file.txt", b"content")
        mock_runtime.upload_file.assert_called()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_adownload_file_bytes_streams_from_runtime(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime

        async def stream(path):
            yield b"da"
            yield b"ta"

        mock_runtime.download_file_stream = stream

        assert await sandbox.adownload_file_bytes("/test/file.txt") == b"data"
        mock_runtime.download_file.assert_not_called()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_a_capped_download_starts_over_after_a_transient_failure(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """Nothing has left before the download ends, so a reset mid-file is
        retried from the start, as the whole-file download is."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        mock_provider.is_transient_error = MagicMock(
            side_effect=lambda e: isinstance(e, ConnectionResetError)
        )
        attempts = []

        async def stream(path):
            attempts.append(path)
            yield b"%PDF-1.7 "
            if len(attempts) == 1:
                raise ConnectionResetError("connection reset")
            yield b"rest"

        mock_runtime.download_file_stream = stream
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime

        with patch("asyncio.sleep", new=AsyncMock()):
            data = await sandbox.adownload_file_bytes_capped("/w/r.pdf", lambda head: 1024)

        assert data == b"%PDF-1.7 rest"
        assert attempts == ["/w/r.pdf", "/w/r.pdf"]

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_a_capped_download_stops_at_the_cap_and_holds_a_download_slot(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        from harness.core.sandbox.files import FileOverCap
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime
        free = []
        closed = []

        async def stream(path):
            try:
                while True:
                    free.append(sandbox._download_semaphore._value)
                    yield b"x" * 512
            finally:
                closed.append(path)

        mock_runtime.download_file_stream = stream

        with pytest.raises(FileOverCap) as raised:
            await sandbox.adownload_file_bytes_capped("/w/big.png", lambda head: 1024)

        assert raised.value.limit == 1024
        assert closed == ["/w/big.png"]
        # One slot taken while it read, given back after.
        assert set(free) == {3}
        assert sandbox._download_semaphore._value == 4

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_als_directory_routes_to_runtime(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime

        await sandbox.als_directory("/home/workspace")
        mock_runtime.list_files.assert_called()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_stop_sandbox_routes_to_runtime(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime

        await sandbox.stop_sandbox()
        mock_runtime.stop.assert_called()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_a_stop_or_delete_that_times_out_never_reconnects(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """A reconnect would start the very machine being stopped or deleted,
        and reset the client every other call on it is using."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        mock_provider.is_transient_error = MagicMock(return_value=True)
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime
        sandbox.sandbox_id = "s"
        reconnect = AsyncMock()
        sandbox._ensure_sandbox_connected = reconnect
        mock_runtime.stop.side_effect = [TimeoutError(), None]
        mock_runtime.delete.side_effect = [TimeoutError(), None]

        await sandbox.stop_sandbox()
        await sandbox.cleanup()

        assert mock_runtime.stop.await_count == 2
        assert mock_runtime.delete.await_count == 2
        reconnect.assert_not_awaited()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_a_refused_stop_raises(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """Swallowed, the caller recorded the computer stopped over a machine
        still running, which Docker and SSH never stop on their own."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime
        mock_runtime.stop.side_effect = RuntimeError("daemon refused")

        with pytest.raises(RuntimeError, match="daemon refused"):
            await sandbox.stop_sandbox()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error, state_after",
        [
            (SandboxGoneError("gone"), RuntimeState.RUNNING),
            (RuntimeError("not stoppable"), RuntimeState.ARCHIVED),
        ],
    )
    async def test_a_stop_that_finds_the_machine_down_succeeds(
        self, mock_create_provider, mock_provider, mock_runtime, error, state_after
    ):
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime
        mock_runtime.stop.side_effect = error
        # The cached state still reads running; only a fresh read sees it down.
        mock_runtime.refresh_state.return_value = state_after

        await sandbox.stop_sandbox()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_cleanup_routes_to_runtime_and_provider(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime

        await sandbox.cleanup()
        mock_runtime.delete.assert_called()
        mock_provider.close.assert_called()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    @pytest.mark.parametrize("recreatable", [True, False])
    async def test_a_sandbox_cleanup_could_not_delete_is_left_to_the_sweep(
        self, mock_create_provider, mock_provider, mock_runtime, recreatable
    ):
        """Its computer may be gone by then, and nothing else would name it."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        type(mock_provider).recreatable = recreatable
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime
        sandbox.sandbox_id = "s"
        sandbox.release_for_removal()
        mock_runtime.delete.side_effect = RuntimeError("refused")

        with patch("harness.core.sandbox.sandbox.report_abandoned", AsyncMock()) as report:
            await sandbox.cleanup()
        if recreatable:
            report.assert_awaited_once_with(
                "daytona", "s", "its delete failed: RuntimeError"
            )
        else:
            report.assert_not_awaited()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_close_routes_to_provider(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())

        await sandbox.close()
        mock_provider.close.assert_called()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_archived_sandbox_is_restored_not_replaced(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """Daytona reports recoverable=False on every healthy sandbox, archived included."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        mock_runtime.get_state.return_value = RuntimeState.ARCHIVED
        mock_runtime.get_metadata.return_value = {"recoverable": False}
        mock_runtime.fetch_working_dir = AsyncMock(return_value="/home/workspace")
        sandbox = Sandbox(config=_make_config())

        await sandbox.reconnect("archived-sandbox")

        mock_runtime.start.assert_awaited_once()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_archiving_sandbox_waits_for_the_archive_then_restores(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """A start mid-archive can land after the container is gone and strand the sandbox."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        states = iter(
            [RuntimeState.ARCHIVING, RuntimeState.ARCHIVING, RuntimeState.ARCHIVED]
        )
        reads = []

        async def get_state():
            state = next(states)
            reads.append(state)
            return state

        async def start(**kwargs):
            assert reads[-1] is RuntimeState.ARCHIVED

        mock_runtime.get_state = AsyncMock(side_effect=get_state)
        mock_runtime.start = AsyncMock(side_effect=start)
        mock_runtime.fetch_working_dir = AsyncMock(return_value="/home/workspace")
        observed = MagicMock()
        sandbox = Sandbox(config=_make_config())

        with patch("asyncio.sleep", new=AsyncMock()):
            await sandbox.reconnect("archiving-sandbox", on_state_observed=observed)

        assert len(reads) == 3
        mock_runtime.start.assert_awaited_once()
        assert mock_runtime.start.await_args.kwargs["timeout"] == 300
        observed.assert_called_once_with("archived")

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_sandbox_still_archiving_is_transient_and_never_started(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """Still archiving is a sandbox that exists, so a retry and never a replacement."""
        from harness.core.sandbox.sandbox import Sandbox
        from harness.core.sandbox.runtime import SandboxTransientError

        mock_create_provider.return_value = mock_provider
        mock_runtime.get_state = AsyncMock(return_value=RuntimeState.ARCHIVING)
        sandbox = Sandbox(config=_make_config())
        clock = [0.0]

        async def sleep(seconds):
            clock[0] += seconds + 1  # each poll also pays a provider read

        with (
            patch("asyncio.sleep", new=AsyncMock(side_effect=sleep)),
            patch(
                "harness.core.sandbox.reconnect.time.monotonic",
                side_effect=lambda: clock[0],
            ),
        ):
            with pytest.raises(SandboxTransientError) as excinfo:
                await sandbox.reconnect("archiving-sandbox")

        assert not isinstance(excinfo.value, SandboxGoneError)
        assert "being archived" in str(excinfo.value)
        assert clock[0] <= 47  # the wait is bounded by time, not poll count
        mock_runtime.start.assert_not_awaited()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_archive_cancelled_mid_wait_starts_the_stopped_sandbox(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """A cancelled archive ends stopped, which is safe to start."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        mock_runtime.get_state = AsyncMock(
            side_effect=[RuntimeState.ARCHIVING, RuntimeState.STOPPED]
        )
        mock_runtime.fetch_working_dir = AsyncMock(return_value="/home/workspace")
        sandbox = Sandbox(config=_make_config())

        with patch("asyncio.sleep", new=AsyncMock()):
            await sandbox.reconnect("archiving-sandbox")

        mock_runtime.start.assert_awaited_once()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_archive_cancelled_into_running_is_used_as_is(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """Something else started it mid-wait: usable, so no retry and no start."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        mock_runtime.get_state = AsyncMock(
            side_effect=[RuntimeState.ARCHIVING, RuntimeState.RUNNING]
        )
        mock_runtime.fetch_working_dir = AsyncMock(return_value="/home/workspace")
        sandbox = Sandbox(config=_make_config())

        with patch("asyncio.sleep", new=AsyncMock()):
            await sandbox.reconnect("archiving-sandbox")

        mock_runtime.start.assert_not_awaited()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_errored_sandbox_the_provider_cannot_recover_is_gone(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        """Gone survives a transient-looking reason, and cleanup keeps the sandbox."""
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        mock_provider.is_transient_error = MagicMock(
            side_effect=lambda e: "timed out" in str(e)
        )
        mock_runtime.get_state.return_value = RuntimeState.ERROR
        mock_runtime.recover_from_error = AsyncMock(
            side_effect=SandboxGoneError("errored-sandbox", "container start timed out")
        )
        sandbox = Sandbox(config=_make_config())

        with pytest.raises(SandboxGoneError):
            await sandbox.reconnect("errored-sandbox")

        mock_runtime.recover_from_error.assert_awaited_once()
        mock_runtime.start.assert_not_awaited()
        assert sandbox.runtime is mock_runtime
        await sandbox.cleanup()
        mock_runtime.delete.assert_not_awaited()

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_cleanup_deletes_once_a_reconnect_completes(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        mock_runtime.fetch_working_dir = AsyncMock(return_value="/home/workspace")
        sandbox = Sandbox(config=_make_config())

        await sandbox.reconnect("running-sandbox")
        await sandbox.cleanup()

        mock_runtime.delete.assert_awaited_once()


class TestEgressRelayCredentialPush:
    """The egress credential file is published atomically and fail-closed.

    The in-sandbox client reads it on every relay call, so a torn or missing
    write breaks the connector. The write stages to a temp and atomically
    renames; a nonzero sandbox exit is a failure the caller must see (it gates
    whether the JWT expiry is recorded), because ``exec`` returns a nonzero
    ``ExecResult`` rather than raising.
    """

    def _sandbox(self, mock_create_provider, mock_provider, mock_runtime):
        from harness.core.sandbox.sandbox import Sandbox

        mock_create_provider.return_value = mock_provider
        sandbox = Sandbox(config=_make_config())
        sandbox.runtime = mock_runtime
        sandbox._work_dir = "/home/workspace"
        return sandbox

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_publish_stages_to_temp_then_atomically_replaces(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        sandbox = self._sandbox(mock_create_provider, mock_provider, mock_runtime)
        mock_runtime.exec = AsyncMock(return_value=ExecResult("", "", 0))

        ok = await sandbox.upload_egress_relay_credentials(
            {"relay_base_url": "https://relay.test", "token": "jwt", "grants": {}}
        )

        assert ok is True
        # Upload landed on a temp, never the live path.
        (_content, dest), _ = mock_runtime.upload_file.call_args
        assert dest.endswith(".tmp")
        assert dest.startswith("/home/workspace/_internal/.egress_relay.json.")
        # Publish is chmod-then-atomic-rename via os.replace (not `mv`), and the
        # temp is the one just uploaded.
        publish_cmd = mock_runtime.exec.call_args_list[0].args[0]
        assert "os.replace" in publish_cmd
        assert "chmod 600" in publish_cmd
        # The temp path (no shell-special chars → quoted verbatim) is the source.
        assert dest in publish_cmd

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_nonzero_exit_fails_closed_and_scavenges_temp(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        sandbox = self._sandbox(mock_create_provider, mock_provider, mock_runtime)
        # The rename exec reports failure via exit code, not an exception.
        mock_runtime.exec = AsyncMock(return_value=ExecResult("", "boom", 1))

        ok = await sandbox.upload_egress_relay_credentials(
            {"relay_base_url": "https://relay.test", "token": "jwt", "grants": {}}
        )

        assert ok is False
        # A failed publish scavenges its orphaned temp (the last exec is the rm).
        assert any(
            "rm -f" in c.args[0] for c in mock_runtime.exec.call_args_list
        )

    @patch("harness.core.sandbox.sandbox.create_provider")
    @pytest.mark.asyncio
    async def test_removal_reports_confirmed_success(
        self, mock_create_provider, mock_provider, mock_runtime
    ):
        sandbox = self._sandbox(mock_create_provider, mock_provider, mock_runtime)
        mock_runtime.exec = AsyncMock(return_value=ExecResult("", "", 0))

        ok = await sandbox.upload_egress_relay_credentials(None)

        assert ok is True
        mock_runtime.upload_file.assert_not_called()
        assert "rm -f" in mock_runtime.exec.call_args_list[0].args[0]


def _ssh_runtime() -> SandboxRuntime:
    from harness.core.sandbox.providers.ssh_runtime import SSHRuntime

    # Only its bound methods are read; none is called.
    return object.__new__(SSHRuntime)


class TestCallDeadlines:
    """Each typed call takes its deadline from what it moves, so a long command
    or a large file is not cut at the default. On SSH an exec may wait up to
    its timeout for a command slot and then run up to its timeout, and SFTP
    lets a transfer run at 128 KiB/s."""

    @staticmethod
    async def _call(mock_provider, call: str, *args, **kwargs) -> tuple:
        from harness.core.sandbox import sandbox as sandbox_module

        seen: dict = {}

        async def retry(func, *args, total_timeout, **kwargs):
            seen["func"], seen["deadline"] = func, total_timeout

        with (
            patch.object(sandbox_module, "create_provider", return_value=mock_provider),
            patch.object(sandbox_module, "async_retry_with_backoff", retry),
        ):
            sandbox = sandbox_module.Sandbox(config=_make_config())
            sandbox.runtime = _ssh_runtime()
            await getattr(sandbox, call)(*args, retry_policy=RetryPolicy.SAFE, **kwargs)
        return sandbox.runtime, seen["func"], seen["deadline"]

    @pytest.mark.asyncio
    async def test_a_default_exec_outlasts_its_slot_wait_and_its_run(self, mock_provider):
        runtime, func, deadline = await self._call(mock_provider, "_exec_call", "make")
        assert func == runtime.exec
        assert deadline == runtime.exec_deadline_s(60)
        assert deadline > 60 + 60

    @pytest.mark.asyncio
    async def test_an_exec_deadline_follows_its_own_timeout(self, mock_provider):
        _, _, deadline = await self._call(mock_provider, "_exec_call", "make", 600)
        assert deadline > 600 + 600

    @pytest.mark.asyncio
    async def test_a_root_exec_runs_as_root_under_the_same_deadline(self, mock_provider):
        runtime, func, deadline = await self._call(
            mock_provider, "_exec_call", "mount", 30, root=True
        )
        assert func == runtime.exec_as_root
        assert deadline == runtime.exec_deadline_s(30)

    @pytest.mark.asyncio
    async def test_an_ssh_upload_is_allowed_sftps_slowest_rate(self, mock_provider):
        size = 32 * 1024 * 1024
        _, _, deadline = await self._call(
            mock_provider, "_upload_call", b"\0" * size, "/w/big.bin"
        )
        assert deadline > size / (128 * 1024)

    @pytest.mark.asyncio
    async def test_a_batch_upload_counts_the_files_a_path_names(self, mock_provider, tmp_path):
        size = 32 * 1024 * 1024
        local = tmp_path / "big.bin"
        local.write_bytes(b"\0" * size)
        _, _, deadline = await self._call(
            mock_provider, "_upload_files_call", [(str(local), "/w/big.bin")]
        )
        assert deadline > size / (128 * 1024)

    @pytest.mark.asyncio
    async def test_an_ssh_batch_of_small_files_is_allowed_each_files_own_bound(
        self, mock_provider
    ):
        """SSH sends a batch eight files at a time, each under its own bound,
        so a slow link can take far longer than one transfer of their sum."""
        from harness.core.sandbox.providers._machine_folder import SHORT_S, UPLOAD_CONCURRENCY

        files = [(b"x", f"/w/{i}.py") for i in range(200)]
        _, _, deadline = await self._call(mock_provider, "_upload_files_call", files)
        assert deadline >= len(files) * SHORT_S / UPLOAD_CONCURRENCY

    def test_a_transfer_is_allowed_a_slow_self_hosted_uplink(self):
        """A 200 MB upload over an uplink of a few Mbit/s still finishes."""
        size = 200 * 1024 * 1024
        assert SandboxRuntime.transfer_deadline_s(object(), size) >= size / (256 * 1024)

    @pytest.mark.asyncio
    async def test_a_download_is_allowed_the_largest_file(self, mock_provider):
        from harness.core.sandbox import sandbox as sandbox_module

        seen: dict = {}

        async def retry(func, *args, total_timeout, **kwargs):
            seen["deadline"] = total_timeout
            return b""

        with (
            patch.object(sandbox_module, "create_provider", return_value=mock_provider),
            patch.object(sandbox_module, "async_retry_with_backoff", retry),
        ):
            sandbox = sandbox_module.Sandbox(config=_make_config())
            sandbox.runtime = _ssh_runtime()
            sandbox._wait_ready = AsyncMock()
            await sandbox.adownload_file_bytes("/w/f")
        assert seen["deadline"] == sandbox.runtime.transfer_deadline_s(None)

    @pytest.mark.asyncio
    async def test_a_named_deadline_wins(self, mock_provider):
        _, _, deadline = await self._call(
            mock_provider, "_exec_call", "make", total_timeout=7.0
        )
        assert deadline == 7.0

    @pytest.mark.asyncio
    async def test_a_plain_runtime_call_takes_the_default(self, mock_provider):
        from harness.core.sandbox.runtime import CALL_DEADLINE_S

        runtime = _ssh_runtime()
        _, _, deadline = await self._call(mock_provider, "_runtime_call", runtime.exec, "make")
        assert deadline == CALL_DEADLINE_S
