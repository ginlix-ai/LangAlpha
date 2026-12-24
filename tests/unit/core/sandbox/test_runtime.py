"""
Tests for harness.core.sandbox.runtime — ABCs and data classes.

Covers:
- ExecResult, RuntimeState data classes
- SandboxRuntime ABC contract (cannot instantiate, subclass works, optional abilities, archive)
- SandboxProvider ABC contract (cannot instantiate, is_transient_error default)
"""

import base64
import shlex

import pytest

from harness.core.sandbox import runtime as runtime_module
from harness.core.sandbox.runtime import (
    ExecResult,
    RuntimeState,
    SandboxProvider,
    SandboxRuntime,
)


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------


class TestExecResult:
    def test_fields(self):
        r = ExecResult(stdout="hello", stderr="", exit_code=0)
        assert r.stdout == "hello"
        assert r.stderr == ""
        assert r.exit_code == 0

    def test_nonzero_exit_code(self):
        r = ExecResult(stdout="", stderr="fail", exit_code=1)
        assert r.exit_code == 1
        assert r.stderr == "fail"


class TestRuntimeState:
    def test_enum_values(self):
        assert RuntimeState.RUNNING == "running"
        assert RuntimeState.STOPPED == "stopped"
        assert RuntimeState.STARTING == "starting"
        assert RuntimeState.STOPPING == "stopping"
        assert RuntimeState.ARCHIVED == "archived"
        assert RuntimeState.ARCHIVING == "archiving"
        assert RuntimeState.ERROR == "error"

    def test_is_string(self):
        assert isinstance(RuntimeState.RUNNING, str)

    def test_all_members(self):
        assert len(RuntimeState) == 7


# ---------------------------------------------------------------------------
# SandboxRuntime ABC
# ---------------------------------------------------------------------------


class _NoSessions:
    """The session methods every runtime must define, for stubs that never use them."""

    async def create_session(self, session_id):
        raise NotImplementedError

    async def session_execute(self, session_id, command):
        raise NotImplementedError

    async def session_command_logs(self, session_id, command_id):
        raise NotImplementedError

    async def session_logs(self, session_id):
        raise NotImplementedError

    async def list_sessions(self):
        raise NotImplementedError

    async def delete_session(self, session_id):
        raise NotImplementedError


class TestSandboxRuntimeABC:
    def test_cannot_instantiate(self):
        with pytest.raises(TypeError):
            SandboxRuntime()

    def test_concrete_subclass_works(self):
        """A minimal stub implementing all abstract methods should instantiate."""

        class StubRuntime(_NoSessions, SandboxRuntime):
            @property
            def id(self) -> str:
                return "stub-1"

            @property
            def working_dir(self) -> str:
                return "/work"

            async def start(self, timeout=120):
                pass

            async def stop(self, timeout=60):
                pass

            async def delete(self):
                pass

            async def get_state(self):
                return RuntimeState.RUNNING

            async def exec(self, command, timeout=60):
                return ExecResult("", "", 0)

            async def upload_file(self, content, dest_path):
                pass

            async def upload_files(self, files):
                pass

            async def download_file(self, path):
                return b""

            async def list_files(self, directory):
                return []

        runtime = StubRuntime()
        assert runtime.id == "stub-1"
        assert runtime.working_dir == "/work"

    def test_default_capabilities(self):
        """A runtime claims no optional ability until it overrides one."""

        class StubRuntime(_NoSessions, SandboxRuntime):
            @property
            def id(self):
                return "s"

            @property
            def working_dir(self):
                return "/"

            async def start(self, timeout=120):
                pass

            async def stop(self, timeout=60):
                pass

            async def delete(self):
                pass

            async def get_state(self):
                return RuntimeState.RUNNING

            async def exec(self, command, timeout=60):
                return ExecResult("", "", 0)

            async def upload_file(self, content, dest_path):
                pass

            async def upload_files(self, files):
                pass

            async def download_file(self, path):
                return b""

            async def list_files(self, directory):
                return []

        runtime = StubRuntime()
        assert not runtime.updates_env
        assert not runtime.archives
        assert not runtime.autostops

    @pytest.mark.asyncio
    async def test_archive_raises_not_implemented(self):
        class StubRuntime(_NoSessions, SandboxRuntime):
            @property
            def id(self):
                return "s"

            @property
            def working_dir(self):
                return "/"

            async def start(self, timeout=120):
                pass

            async def stop(self, timeout=60):
                pass

            async def delete(self):
                pass

            async def get_state(self):
                return RuntimeState.RUNNING

            async def exec(self, command, timeout=60):
                return ExecResult("", "", 0)

            async def upload_file(self, content, dest_path):
                pass

            async def upload_files(self, files):
                pass

            async def download_file(self, path):
                return b""

            async def list_files(self, directory):
                return []

        runtime = StubRuntime()
        with pytest.raises(NotImplementedError):
            await runtime.archive()

    @pytest.mark.asyncio
    async def test_get_metadata_defaults(self):
        class StubRuntime(_NoSessions, SandboxRuntime):
            @property
            def id(self):
                return "meta-1"

            @property
            def working_dir(self):
                return "/home/test"

            async def start(self, timeout=120):
                pass

            async def stop(self, timeout=60):
                pass

            async def delete(self):
                pass

            async def get_state(self):
                return RuntimeState.RUNNING

            async def exec(self, command, timeout=60):
                return ExecResult("", "", 0)

            async def upload_file(self, content, dest_path):
                pass

            async def upload_files(self, files):
                pass

            async def download_file(self, path):
                return b""

            async def list_files(self, directory):
                return []

        runtime = StubRuntime()
        meta = await runtime.get_metadata()
        assert meta == {"id": "meta-1", "working_dir": "/home/test"}


class _FileRuntime(_NoSessions, SandboxRuntime):
    """Serves one file, or none, through the base ranged reads."""

    id = "file-1"
    working_dir = "/work"

    def __init__(self, content: bytes | None) -> None:
        self.content = content
        self.reads = 0

    async def exec(self, command, timeout=60):
        if self.content is None:
            return ExecResult("missing", "", 0)
        self.reads += 1
        start, size = map(int, shlex.split(command)[-2:])
        chunk = self.content[start : start + size]
        return ExecResult("data:" + base64.b64encode(chunk).decode(), "", 0)

    async def start(self, timeout=120):
        pass

    async def stop(self, timeout=60):
        pass

    async def delete(self):
        pass

    async def get_state(self):
        return RuntimeState.RUNNING

    async def upload_file(self, content, dest_path):
        pass

    async def upload_files(self, files):
        pass

    async def list_files(self, directory):
        return []


class TestWholeDownload:
    """``download_file`` reads ``download_file_stream``, the base one here."""

    @pytest.mark.asyncio
    async def test_an_empty_file_streams_nothing_and_ends(self):
        runtime = _FileRuntime(b"")
        assert [c async for c in runtime.download_file_stream("/work/empty")] == []
        assert await runtime.download_file("/work/empty") == b""
        assert runtime.reads == 2

    @pytest.mark.asyncio
    async def test_a_missing_file_is_not_found(self):
        with pytest.raises(FileNotFoundError):
            await _FileRuntime(None).download_file("/work/missing")

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "result",
        [ExecResult("", "", 1), ExecResult("", "", -1), ExecResult("", "", 0, True), ExecResult("", "", 0)],
    )
    async def test_failed_first_range_is_not_a_missing_file(self, result, monkeypatch):
        runtime = _FileRuntime(None)

        async def fail(command, timeout):
            return result

        monkeypatch.setattr(runtime, "exec", fail)
        with pytest.raises(RuntimeError, match="failed at byte 0"):
            await runtime.download_file("/work/ledger")

    @pytest.mark.asyncio
    async def test_a_file_at_the_cap_arrives_whole(self, monkeypatch):
        monkeypatch.setattr(runtime_module, "STREAM_CHUNK_BYTES", 4)
        monkeypatch.setattr(runtime_module, "DOWNLOAD_MAX_BYTES", 10)
        assert await _FileRuntime(b"x" * 10).download_file("/work/f") == b"x" * 10

    @pytest.mark.asyncio
    async def test_a_file_past_the_cap_stops_as_it_arrives(self, monkeypatch):
        monkeypatch.setattr(runtime_module, "STREAM_CHUNK_BYTES", 4)
        monkeypatch.setattr(runtime_module, "DOWNLOAD_MAX_BYTES", 10)
        runtime = _FileRuntime(b"x" * 1000)
        with pytest.raises(ValueError, match="larger than the 10 bytes"):
            await runtime.download_file("/work/big")
        # 12 bytes passed the cap; nothing after them was read.
        assert runtime.reads == 3


# ---------------------------------------------------------------------------
# SandboxProvider ABC
# ---------------------------------------------------------------------------


class TestSandboxProviderABC:
    def test_cannot_instantiate(self):
        with pytest.raises(TypeError):
            SandboxProvider()

    def test_is_transient_error_default_false(self):
        """Default is_transient_error should return False for any exception."""

        class StubProvider(SandboxProvider):
            async def create(self, *, env_vars=None, **kwargs):
                pass

            async def get(self, sandbox_id):
                pass

            async def close(self):
                pass

        provider = StubProvider()
        assert provider.is_transient_error(ConnectionError("test")) is False
        assert provider.is_transient_error(ValueError("test")) is False
        assert provider.is_transient_error(RuntimeError("test")) is False


@pytest.mark.asyncio
async def test_a_download_past_the_cap_is_a_guard_line(monkeypatch):
    from structlog.testing import capture_logs

    monkeypatch.setattr("src.utils.refusals._seen", {})
    monkeypatch.setattr(runtime_module, "STREAM_CHUNK_BYTES", 4)
    monkeypatch.setattr(runtime_module, "DOWNLOAD_MAX_BYTES", 10)
    with capture_logs() as logs, pytest.raises(ValueError):
        await _FileRuntime(b"x" * 1000).download_file("/work/big")
    (line,) = [e for e in logs if e["event"].startswith("[guard:sandbox.download_cap]")]
    assert line["log_level"] == "warning"
    assert "/work/big" in line["event"]
