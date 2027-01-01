"""Unit tests for DockerRuntime and DockerProvider with mocked aiodocker.

Covers:
- DockerRuntime state mapping (_DOCKER_STATE_MAP)
- DockerRuntime exec: mock container.exec(), verify ExecResult
- DockerRuntime lifecycle: start/stop/delete delegate to container methods
- DockerRuntime abilities: no archive, env update or auto-stop
- DockerRuntime archive: raises NotImplementedError
- DockerRuntime tar upload/download: mock container.put_archive/get_archive
- DockerRuntime bind upload/download: use tmp_path for real filesystem
- DockerProvider create: mock aiodocker.Docker client
- DockerProvider create with bind-mount: verify host_config includes Binds
- DockerProvider get: mock container lookup
- DockerProvider close: verify client is closed
- DockerProvider is_transient_error: test classification
- parse_memory helper: test conversions
"""

from __future__ import annotations

import asyncio
import io
import os
import re
import shlex
import subprocess
import tarfile
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest

from harness.config.core import (
    DockerConfig,
    ResourceTier,
)
from harness.core.sandbox._shared import TOOLSET_SOURCE_DIR, package_files
from harness.core.sandbox.providers import _docker_image as docker_image
from harness.core.sandbox.providers import docker as docker_provider
from harness.core.sandbox.providers._streams import PID_MARK
from harness.core.sandbox.providers._tiers import parse_memory
from harness.core.sandbox.providers.docker import (
    DockerProvider,
    DockerRuntime,
    _DOCKER_STATE_MAP,
    _parse_proxy_port_range,
)
from harness.core.sandbox.runtime import (
    ExecResult,
    RuntimeState,
    SandboxTransientError,
    SessionState,
)
from tests.unit.core.sandbox.docker_fakes import (
    Forwarders,
    exec_command,
    make_exec_mock,
    make_mock_container,
    stub_sandbox_network,
)


@pytest.fixture(autouse=True)
def _sandbox_network_exists(monkeypatch):
    stub_sandbox_network(monkeypatch)


# ---------------------------------------------------------------------------
# parse_memory helper
# ---------------------------------------------------------------------------


class TestParseMemory:
    def test_bytes_plain(self):
        assert parse_memory("1024") == 1024

    def test_kilobytes(self):
        assert parse_memory("1k") == 1024

    def test_kilobytes_with_b(self):
        assert parse_memory("1kb") == 1024

    def test_megabytes(self):
        assert parse_memory("512m") == 512 * 1024**2

    def test_megabytes_with_b(self):
        assert parse_memory("512mb") == 512 * 1024**2

    def test_gigabytes(self):
        assert parse_memory("4g") == 4 * 1024**3

    def test_gigabytes_with_b(self):
        assert parse_memory("4gb") == 4 * 1024**3

    def test_terabytes(self):
        assert parse_memory("1t") == 1024**4

    def test_fractional(self):
        assert parse_memory("1.5g") == int(1.5 * 1024**3)

    def test_with_whitespace(self):
        assert parse_memory("  4g  ") == 4 * 1024**3

    def test_uppercase_is_lowered(self):
        assert parse_memory("4G") == 4 * 1024**3

    def test_invalid_raises(self):
        with pytest.raises(ValueError, match="Cannot parse memory limit"):
            parse_memory("not_a_number")


# ---------------------------------------------------------------------------
# DockerRuntime — state mapping
# ---------------------------------------------------------------------------


class TestDockerRuntimeStateMapping:
    """Verify _DOCKER_STATE_MAP covers expected Docker statuses."""

    def test_running_maps_to_running(self):
        assert _DOCKER_STATE_MAP["running"] == RuntimeState.RUNNING

    def test_created_maps_to_stopped(self):
        assert _DOCKER_STATE_MAP["created"] == RuntimeState.STOPPED

    def test_exited_maps_to_stopped(self):
        assert _DOCKER_STATE_MAP["exited"] == RuntimeState.STOPPED

    def test_paused_maps_to_stopped(self):
        assert _DOCKER_STATE_MAP["paused"] == RuntimeState.STOPPED

    def test_dead_maps_to_error(self):
        assert _DOCKER_STATE_MAP["dead"] == RuntimeState.ERROR

    def test_restarting_maps_to_starting(self):
        assert _DOCKER_STATE_MAP["restarting"] == RuntimeState.STARTING

    def test_removing_maps_to_stopping(self):
        assert _DOCKER_STATE_MAP["removing"] == RuntimeState.STOPPING


# ---------------------------------------------------------------------------
# DockerRuntime — properties and lifecycle
# ---------------------------------------------------------------------------


class TestDockerRuntimeProperties:
    @pytest.fixture
    def container(self):
        return make_mock_container()

    @pytest.fixture
    def runtime(self, container):
        return DockerRuntime(
            container,
            runtime_id="docker-test123",
            working_dir="/home/workspace",
        )

    def test_id_property(self, runtime):
        assert runtime.id == "docker-test123"

    @pytest.mark.asyncio
    async def test_a_container_removed_outside_us_reads_as_gone(self, runtime, container):
        """So a stop of it counts as done, not refused."""
        from aiodocker.exceptions import DockerError

        from harness.core.sandbox.runtime import SandboxGoneError

        container.stop = AsyncMock(side_effect=DockerError(404, {"message": "No such container"}))
        container.show = AsyncMock(side_effect=DockerError(404, {"message": "No such container"}))
        with pytest.raises(SandboxGoneError):
            await runtime.stop()
        with pytest.raises(SandboxGoneError):
            await runtime.get_state()

        container.stop = AsyncMock(side_effect=DockerError(500, {"message": "daemon busy"}))
        with pytest.raises(DockerError):
            await runtime.stop()

    def test_working_dir_property(self, runtime):
        assert runtime.working_dir == "/home/workspace"

    @pytest.mark.asyncio
    async def test_fetch_working_dir(self, runtime):
        result = await runtime.fetch_working_dir()
        assert result == "/home/workspace"

    def test_capabilities_no_archive(self, runtime):
        assert not runtime.archives
        assert not runtime.updates_env
        assert not runtime.autostops

    @pytest.mark.asyncio
    async def test_archive_raises_not_implemented(self, runtime):
        with pytest.raises(NotImplementedError, match="does not support archive"):
            await runtime.archive()

    @pytest.mark.asyncio
    async def test_get_metadata(self, runtime):
        meta = await runtime.get_metadata()
        assert meta["id"] == "docker-test123"
        assert meta["working_dir"] == "/home/workspace"
        assert meta["provider"] == "docker"
        assert meta["dev_mode"] is False
        assert "state" in meta
        assert meta["state"] in {s.value for s in RuntimeState}

    @pytest.mark.asyncio
    async def test_get_metadata_reports_container_limits(self, container, runtime):
        """Daytona reports cpu/memory/created_at, so without these the settings
        panel shows "---" on every resource card for a local sandbox."""
        container.show.return_value = {
            **container.show.return_value,
            "Created": "2026-01-02T03:04:05Z",
            "HostConfig": {"NanoCpus": 2_000_000_000, "Memory": 4 * 1024**3},
        }

        meta = await runtime.get_metadata()

        assert meta["cpu"] == 2.0
        assert meta["memory"] == 4.0
        assert meta["created_at"] == "2026-01-02T03:04:05Z"
        # No size quota is set, so there is no sandbox-scoped disk figure to report.
        assert "disk" not in meta

    @pytest.mark.asyncio
    async def test_get_metadata_omits_unset_limits(self, container, runtime):
        """A container created outside this provider's config reads back 0, which
        means "unlimited" — reporting it as a 0-core, 0-GiB sandbox would be wrong."""
        container.show.return_value = {
            **container.show.return_value,
            "HostConfig": {"NanoCpus": 0, "Memory": 0},
        }

        meta = await runtime.get_metadata()

        assert "cpu" not in meta
        assert "memory" not in meta


class TestDockerRuntimeLifecycle:
    @pytest.fixture
    def container(self):
        return make_mock_container()

    @pytest.fixture
    def runtime(self, container):
        return DockerRuntime(
            container,
            runtime_id="docker-lc",
            working_dir="/home/workspace",
        )

    @pytest.mark.asyncio
    async def test_start_reads_the_host_ports_docker_picked_and_forgets_dead_forwarders(self, container):
        runtime = DockerRuntime(
            container,
            runtime_id="docker-x",
            working_dir="/home/workspace",
            proxy_ports=[13000],
            host_port_map={13000: 50000},
        )
        runtime._port_map[9224] = 13000
        container.show = AsyncMock(
            return_value={"NetworkSettings": {"Ports": {"13000/tcp": [{"HostPort": "61878"}]}}}
        )
        await runtime.start()
        assert runtime._host_port_for(13000) == 61878
        assert runtime._port_map == {}

    @pytest.mark.asyncio
    async def test_start_delegates(self, runtime, container):
        await runtime.start()
        container.start.assert_called_once()

    @pytest.mark.asyncio
    async def test_stop_delegates(self, runtime, container):
        await runtime.stop(timeout=30)
        container.stop.assert_called_once_with(t=30)

    @pytest.mark.asyncio
    async def test_delete_stops_then_force_deletes(self, runtime, container):
        await runtime.delete()
        container.stop.assert_called_once_with(t=5)
        container.delete.assert_called_once_with(force=True)

    @pytest.mark.asyncio
    async def test_a_stop_the_daemon_never_answers_times_out(
        self, runtime, container, monkeypatch
    ):
        monkeypatch.setattr(docker_provider, "_STOP_MARGIN_S", 0.01)

        async def never(**_):
            await asyncio.Event().wait()

        container.stop = AsyncMock(side_effect=never)
        with pytest.raises(TimeoutError):
            await runtime.stop(timeout=0)

    @pytest.mark.asyncio
    async def test_delete_ignores_stop_error(self, runtime, container):
        """delete() should still force-remove even if stop() fails."""
        container.stop.side_effect = Exception("already stopped")
        await runtime.delete()
        container.delete.assert_called_once_with(force=True)

    @pytest.mark.asyncio
    async def test_get_state_running(self, runtime, container):
        container._container = {"State": {"Status": "running"}}
        state = await runtime.get_state()
        assert state == RuntimeState.RUNNING
        container.show.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_state_exited(self, runtime, container):
        container.show = AsyncMock(return_value={"State": {"Status": "exited"}})
        state = await runtime.get_state()
        assert state == RuntimeState.STOPPED

    @pytest.mark.asyncio
    async def test_get_state_unknown_defaults_to_error(self, runtime, container):
        container.show = AsyncMock(return_value={"State": {"Status": "something_weird"}})
        state = await runtime.get_state()
        assert state == RuntimeState.ERROR


@pytest.mark.asyncio
async def test_the_client_bounds_connect_and_reads_but_not_whole_requests():
    """A request with no limit hangs forever on a daemon that went quiet; a
    total would cut off a big archive transfer, and aiohttp's ``connect`` would
    also cut the calls waiting for a pooled connection behind many execs."""
    import aiohttp

    with patch("aiodocker.Docker") as docker_cls:
        await DockerProvider(DockerConfig())._get_client()
    assert docker_cls.call_args.kwargs["timeout"] == aiohttp.ClientTimeout(
        total=None, connect=None, sock_connect=10, sock_read=300
    )


# ---------------------------------------------------------------------------
# DockerRuntime — exec
# ---------------------------------------------------------------------------


class TestDockerRuntimeExec:
    @pytest.fixture
    def container(self):
        return make_mock_container()

    @pytest.fixture
    def runtime(self, container):
        return DockerRuntime(
            container,
            runtime_id="docker-exec",
            working_dir="/home/workspace",
        )

    @pytest.mark.asyncio
    async def test_exec_returns_result(self, runtime, container):
        exec_mock = make_exec_mock("hello world\n", exit_code=0)
        container.exec = AsyncMock(return_value=exec_mock)

        result = await runtime.exec("echo hello world")
        assert isinstance(result, ExecResult)
        assert result.stdout == "hello world\n"
        assert result.exit_code == 0
        assert result.stderr == ""

    @pytest.mark.asyncio
    async def test_exec_passes_workdir(self, runtime, container):
        exec_mock = make_exec_mock("", exit_code=0)
        container.exec = AsyncMock(return_value=exec_mock)

        await runtime.exec("ls")
        container.exec.assert_called_once()
        kwargs = container.exec.call_args.kwargs
        assert kwargs["cmd"][:2] == ["bash", "-c"]
        # The command runs as a process group of its own, in the same shell.
        assert exec_command(**kwargs) == "ls"
        assert (kwargs["workdir"], kwargs["user"], kwargs["environment"]) == (
            "/home/workspace",
            "",
            None,
        )

    @pytest.mark.asyncio
    async def test_exec_as_root_overrides_the_image_user(self, runtime, container):
        exec_mock = make_exec_mock("", exit_code=0)
        container.exec = AsyncMock(return_value=exec_mock)

        await runtime.exec_as_root("id -u", env={"SECRET": "x"})
        assert container.exec.call_args.kwargs["user"] == "root"
        # The secret rides the exec's environment, never its command line.
        assert container.exec.call_args.kwargs["environment"] == {"SECRET": "x"}
        assert "x" not in exec_command(**container.exec.call_args.kwargs)

    @pytest.mark.asyncio
    async def test_exec_nonzero_exit_code(self, runtime, container):
        exec_mock = make_exec_mock("", exit_code=1)
        container.exec = AsyncMock(return_value=exec_mock)

        result = await runtime.exec("false")
        assert result.exit_code == 1

    @pytest.mark.asyncio
    async def test_exec_timeout_returns_error(self, runtime, container):
        """A command that runs to its own limit answers as one that failed."""
        exec_mock = make_exec_mock()

        async def never():
            await asyncio.Event().wait()

        exec_mock.start.return_value.__aenter__.return_value.read_out = AsyncMock(
            side_effect=never
        )
        container.exec = AsyncMock(return_value=exec_mock)
        result = await runtime.exec("sleep 999", timeout=0.05)
        assert result.exit_code == -1
        assert result.stderr == "timeout"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(asyncio.TimeoutError(), id="client-timeout"),
            pytest.param(ConnectionRefusedError("refused"), id="socket"),
        ],
    )
    async def test_a_request_that_never_reached_the_daemon_is_raised(
        self, runtime, container, error
    ):
        """Said of no command, so it is raised to be retried as transient
        rather than read as a command that failed."""
        container.exec = AsyncMock(side_effect=error)
        with pytest.raises(type(error)) as caught:
            await runtime.exec("echo hi")
        assert DockerProvider(DockerConfig()).is_transient_error(caught.value)

    @pytest.mark.asyncio
    async def test_a_lost_daemon_connection_mid_read_is_raised(self, runtime, container):
        import aiohttp

        exec_mock = make_exec_mock()
        exec_mock.start.return_value.__aenter__.return_value.read_out = AsyncMock(
            side_effect=aiohttp.ServerDisconnectedError()
        )
        container.exec = AsyncMock(return_value=exec_mock)
        with pytest.raises(aiohttp.ServerDisconnectedError) as caught:
            await runtime.exec("echo hi", timeout=5)
        assert DockerProvider(DockerConfig()).is_transient_error(caught.value)

    @pytest.mark.asyncio
    async def test_exec_container_gone_raises_transient(self, runtime, container):
        container.exec = AsyncMock(
            side_effect=Exception("no such container: abc123")
        )
        with pytest.raises(SandboxTransientError):
            await runtime.exec("echo hi")

    @pytest.mark.asyncio
    async def test_exec_generic_error_returns_error_result(self, runtime, container):
        container.exec = AsyncMock(
            side_effect=Exception("something unexpected")
        )
        result = await runtime.exec("echo hi")
        assert result.exit_code == -1
        assert "something unexpected" in result.stderr

    @pytest.mark.asyncio
    async def test_a_cut_listing_keeps_its_whole_names_whatever_the_exit_code(self, runtime):
        """Docker answers -1 for a command still running when the stream was
        cut: the whole lines before the notice are the listing."""
        runtime.exec = AsyncMock(
            return_value=ExecResult(
                "a\tf\nsub\td\npart"
                "\n[output truncated: kept the first 32 MiB; the rest was not read]",
                "",
                -1,
                stdout_truncated=True,
            )
        )

        assert await runtime.list_files("/home/workspace") == [
            {"name": "a", "is_dir": False},
            {"name": "sub", "is_dir": True},
        ]

    @pytest.mark.asyncio
    async def test_a_listing_that_failed_uncut_is_empty(self, runtime):
        runtime.exec = AsyncMock(return_value=ExecResult("a\tf\n", "", 2))

        assert await runtime.list_files("/home/workspace") == []


# ---------------------------------------------------------------------------
# DockerRuntime — tar upload
# ---------------------------------------------------------------------------


class TestDockerRuntimeTarUpload:
    @pytest.fixture
    def container(self):
        c = make_mock_container()
        # exec is needed for mkdir -p in _tar_upload
        exec_mock = make_exec_mock("", exit_code=0)
        c.exec = AsyncMock(return_value=exec_mock)
        return c

    @pytest.fixture
    def runtime(self, container):
        return DockerRuntime(
            container,
            runtime_id="docker-tar-up",
            working_dir="/home/workspace",
            dev_mode=False,
        )

    @pytest.mark.asyncio
    async def test_upload_calls_put_archive(self, runtime, container):
        await runtime.upload_file(b"file content", "/home/workspace/test.txt")
        container.put_archive.assert_called_once()

        # Verify put_archive is called with root "/" and full path in tar entry
        call_args = container.put_archive.call_args
        assert call_args[0][0] == "/"

        # Verify the second arg is valid tar data with full path as entry name
        tar_data = call_args[0][1]
        assert isinstance(tar_data, bytes)
        with tarfile.open(fileobj=io.BytesIO(tar_data), mode="r") as tar:
            members = tar.getmembers()
            assert len(members) == 1
            assert members[0].name == "home/workspace/test.txt"
            f = tar.extractfile(members[0])
            assert f.read() == b"file content"

    @pytest.mark.asyncio
    async def test_upload_creates_parent_dir(self, runtime, container):
        """_tar_upload should exec mkdir -p for the parent directory."""
        await runtime.upload_file(b"data", "/home/workspace/subdir/file.txt")
        # The exec call is for mkdir
        container.exec.assert_called()

    @pytest.mark.asyncio
    async def test_uploads_are_owned_by_the_container_user(self, runtime, container):
        """A tar entry defaults to root, and put_archive extracts what it says.

        The container runs as its own non-root user, and a file that user does
        not own can be read but never chmod'd or utime'd — which is what
        placing a restored workspace file has to do."""
        container.exec = AsyncMock(side_effect=lambda **kw: make_exec_mock("1001\n1001\n"))
        await runtime.upload_file(b"x", "/home/workspace/a.txt")
        await runtime.upload_files([(b"y", "/home/workspace/b.txt")])
        for call in container.put_archive.call_args_list:
            with tarfile.open(fileobj=io.BytesIO(call[0][1]), mode="r") as tar:
                for m in tar.getmembers():
                    assert (m.uid, m.gid) == (1001, 1001)
        # One lookup for the runtime's whole life, not one per upload.
        cmds = [" ".join(c.kwargs["cmd"]) for c in container.exec.call_args_list]
        assert sum("id -u" in c for c in cmds) == 1

    @pytest.mark.asyncio
    async def test_uploads_carry_the_upload_time(self, runtime, container):
        """Extraction applies each entry's mtime, and ``TarInfo`` defaults it to 0.

        At the epoch, a same-size rewrite keeps the (mtime, size) stamp the
        sandbox detects changes by, so a rotated secret or a re-uploaded file
        reads as unchanged. The PAX record keeps the sub-second part, which is
        what separates two rewrites within one second."""
        before = time.time()
        await runtime.upload_file(b"x", "/home/workspace/a.txt")
        await runtime.upload_files([(b"y", "/home/workspace/b.txt")])
        after = time.time()
        for call in container.put_archive.call_args_list:
            with tarfile.open(fileobj=io.BytesIO(call[0][1]), mode="r") as tar:
                for m in tar.getmembers():
                    assert "mtime" in m.pax_headers
                    assert before <= m.mtime <= after

    @pytest.mark.asyncio
    async def test_an_unreadable_uid_falls_back_to_root(self, runtime, container):
        """Losing the lookup must not lose the upload; root is what it was before."""
        container.exec = AsyncMock(side_effect=lambda **kw: make_exec_mock(""))
        await runtime.upload_file(b"x", "/home/workspace/a.txt")
        tar_data = container.put_archive.call_args[0][1]
        with tarfile.open(fileobj=io.BytesIO(tar_data), mode="r") as tar:
            assert tar.getmembers()[0].uid == 0


# ---------------------------------------------------------------------------
# DockerRuntime — tar download
# ---------------------------------------------------------------------------


class TestDockerRuntimeDownload:
    @pytest.fixture
    def container(self):
        return make_mock_container()

    @pytest.fixture
    def runtime(self, container):
        return DockerRuntime(
            container,
            runtime_id="docker-download",
            working_dir="/home/workspace",
            dev_mode=False,
        )

    @pytest.mark.asyncio
    async def test_download_via_exec_base64(self, runtime, container):
        """download_file uses exec + base64 to read files."""
        import base64 as b64

        content = b"downloaded content"
        encoded = "data:" + b64.b64encode(content).decode() + "\n"

        exec_mock = make_exec_mock(output=encoded, exit_code=0)
        container.exec = AsyncMock(return_value=exec_mock)

        result = await runtime.download_file("/home/workspace/file.txt")
        assert result == content

    @pytest.mark.asyncio
    async def test_download_file_not_found(self, runtime, container):
        """download_file raises FileNotFoundError for missing files."""
        exec_mock = make_exec_mock(output="missing\n", exit_code=0)
        container.exec = AsyncMock(return_value=exec_mock)

        with pytest.raises(FileNotFoundError):
            await runtime.download_file("/home/workspace/missing.txt")

    @pytest.mark.asyncio
    async def test_a_download_the_daemon_did_not_answer_is_not_a_missing_file(
        self, runtime, container
    ):
        import aiohttp

        container.exec = AsyncMock(side_effect=aiohttp.ServerTimeoutError("read timed out"))
        with pytest.raises(aiohttp.ServerTimeoutError):
            await runtime.download_file("/home/workspace/file.txt")


# ---------------------------------------------------------------------------
# DockerRuntime — bind-mount upload/download
# ---------------------------------------------------------------------------


class TestDockerRuntimeBindMount:
    @pytest.fixture
    def container(self):
        return make_mock_container()

    @pytest.fixture
    def runtime(self, container, tmp_path):
        host_dir = str(tmp_path / "sandbox_work")
        return DockerRuntime(
            container,
            runtime_id="docker-bind",
            working_dir="/home/workspace",
            dev_mode=True,
            host_work_dir=host_dir,
        )

    @pytest.mark.asyncio
    async def test_upload_writes_to_host_fs(self, runtime, tmp_path):
        await runtime.upload_file(b"hello bind", "/home/workspace/test.txt")
        host_file = tmp_path / "sandbox_work" / "test.txt"
        assert host_file.exists()
        assert host_file.read_bytes() == b"hello bind"

    @pytest.mark.asyncio
    async def test_upload_creates_subdirs(self, runtime, tmp_path):
        await runtime.upload_file(b"nested", "/home/workspace/a/b/file.txt")
        host_file = tmp_path / "sandbox_work" / "a" / "b" / "file.txt"
        assert host_file.exists()
        assert host_file.read_bytes() == b"nested"

    @pytest.mark.asyncio
    async def test_download_reads_from_host_fs(self, runtime, tmp_path):
        host_dir = tmp_path / "sandbox_work"
        host_dir.mkdir(parents=True, exist_ok=True)
        (host_dir / "read_me.txt").write_bytes(b"read this")

        data = await runtime.download_file("/home/workspace/read_me.txt")
        assert data == b"read this"

    @pytest.mark.asyncio
    async def test_download_not_found_raises(self, runtime):
        with pytest.raises(FileNotFoundError):
            await runtime.download_file("/home/workspace/does_not_exist.txt")

    @pytest.mark.asyncio
    async def test_bind_mode_does_not_call_put_archive(self, runtime, container):
        """In bind mode, upload should NOT use the Docker tar API."""
        await runtime.upload_file(b"data", "/home/workspace/x.txt")
        container.put_archive.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_path_outside_the_working_dir_is_the_containers_own(
        self, runtime, container, tmp_path
    ):
        """The host folder is bound to the working directory alone, so a file
        elsewhere must land where the container's own commands see it."""
        import base64 as b64

        container.exec = AsyncMock(
            side_effect=lambda *a, **k: make_exec_mock(output="1000\n1000\n", exit_code=0)
        )
        await runtime.upload_file(b"one", "/tmp/one.csv")
        await runtime.upload_files(
            [
                (b"two", "/tmp/two.csv"),
                (b"beside", "/home/workspace2/x.csv"),
                (b"inside", "/home/workspace/in.csv"),
            ]
        )

        host_dir = tmp_path / "sandbox_work"
        assert [p.name for p in host_dir.rglob("*")] == ["in.csv"]
        sent = []
        for call in container.put_archive.call_args_list:
            with tarfile.open(fileobj=io.BytesIO(call.args[1])) as tar:
                sent += tar.getnames()
        assert sent == ["tmp/one.csv", "tmp/two.csv", "home/workspace2/x.csv"]

        made = "data:" + b64.b64encode(b"made by a command").decode() + "\n"
        container.exec = AsyncMock(return_value=make_exec_mock(output=made, exit_code=0))
        assert await runtime.download_file("/tmp/made.csv") == b"made by a command"


# ---------------------------------------------------------------------------
# DockerProvider
# ---------------------------------------------------------------------------


class TestDockerProvider:
    @pytest.fixture
    def mock_client(self):
        client = MagicMock()
        # containers.create returns a DockerContainer directly
        mock_container = make_mock_container(container_id="container-id-abc")
        client.containers.create = AsyncMock(return_value=mock_container)
        # containers.get returns a DockerContainer for reconnecting
        client.containers.get = AsyncMock(return_value=mock_container)

        # images.inspect (for ensure_image)
        client.images.inspect = AsyncMock()

        client.close = AsyncMock()
        return client

    @pytest.fixture
    def provider(self, mock_client):
        # Built through __init__ rather than __new__ so the instance carries
        # whatever per-provider state the real constructor sets up.
        p = DockerProvider(
            DockerConfig(image="test-sandbox:latest"), working_dir="/home/workspace"
        )
        p._client = mock_client
        return p

    @pytest.mark.asyncio
    async def test_create_returns_docker_runtime(self, provider, mock_client):
        runtime = await provider.create(env_vars={"FOO": "bar"})
        assert isinstance(runtime, DockerRuntime)
        mock_client.containers.create.assert_called_once()

    @pytest.mark.asyncio
    async def test_a_lost_daemon_during_the_mcp_install_still_returns_the_runtime(
        self, provider, monkeypatch
    ):
        """The install is optional, and the runtime is the only owner left of
        the container it started."""

        async def lost(self, command, **kwargs):
            raise aiohttp.ServerDisconnectedError()

        monkeypatch.setattr(DockerRuntime, "exec", lost)
        runtime = await provider.create(mcp_packages=["some-mcp"])
        assert isinstance(runtime, DockerRuntime)

    @pytest.mark.asyncio
    async def test_ensure_image_builds_with_aiodocker_tar_stream(
        self, provider, mock_client, tmp_path, monkeypatch
    ):
        """aiodocker build expects fileobj/path_dockerfile, not Docker SDK path kwargs."""
        monkeypatch.chdir(tmp_path)
        (tmp_path / "Dockerfile.sandbox").write_text("FROM scratch\n")
        (tmp_path / "unrelated.txt").write_text("not part of the build context\n")
        mock_client.images.inspect = AsyncMock(side_effect=Exception("missing image"))
        build_kwargs = {}

        async def build_iter(**kwargs):
            build_kwargs.update(kwargs)
            yield {"stream": "ok"}

        mock_client.images.build = build_iter

        await docker_image.ensure_image(mock_client, provider._config.image)

        assert "fileobj" in build_kwargs
        with tarfile.open(fileobj=build_kwargs["fileobj"], mode="r") as tar:
            # The Dockerfile and the toolset runtime it copies in, nothing else.
            names = tar.getnames()
        assert names[0] == "Dockerfile.sandbox"
        assert names[1:] == [
            f"src/harness/core/sandbox/toolset_runtime/{path.name}"
            for path in package_files(TOOLSET_SOURCE_DIR)
        ]
        assert build_kwargs["path_dockerfile"] == "Dockerfile.sandbox"
        assert build_kwargs["tag"] == "test-sandbox:latest"
        assert build_kwargs["stream"] is True
        assert build_kwargs["encoding"] == "identity"
        assert "path" not in build_kwargs
        assert "dockerfile" not in build_kwargs

    @pytest.fixture
    def registry_provider(self, provider):
        provider._config.image = "ghcr.io/example/sandbox:latest"
        return provider

    @staticmethod
    def _pull(mock_client, *lines, raises=None):
        calls = []

        async def pull(image, **kwargs):
            calls.append((image, kwargs))
            for line in lines:
                yield line
            if raises is not None:
                raise raises

        mock_client.images.pull = pull
        mock_client.images.inspect = AsyncMock(side_effect=Exception("missing image"))
        return calls

    @staticmethod
    def _build(mock_client):
        built = []

        async def build(**kwargs):
            built.append(kwargs["tag"])
            yield {"stream": "ok"}

        mock_client.images.build = build
        return built

    @pytest.mark.asyncio
    async def test_an_image_on_a_registry_is_pulled_and_not_built(
        self, registry_provider, mock_client, tmp_path, monkeypatch
    ):
        monkeypatch.chdir(tmp_path)
        (tmp_path / "Dockerfile.sandbox").write_text("FROM scratch\n")
        calls = self._pull(mock_client, {"status": "Pulling"})
        built = self._build(mock_client)

        await docker_image.ensure_image(mock_client, registry_provider._config.image)

        assert [image for image, _ in calls] == ["ghcr.io/example/sandbox:latest"]
        assert calls[0][1]["tag"] is None
        assert built == []

    @pytest.mark.asyncio
    async def test_a_present_image_is_not_pulled(self, registry_provider, mock_client):
        calls = self._pull(mock_client)
        mock_client.images.inspect = AsyncMock()
        await docker_image.ensure_image(mock_client, registry_provider._config.image)
        assert calls == []

    @pytest.mark.asyncio
    async def test_a_plain_local_tag_is_built_and_never_pulled(
        self, provider, mock_client, tmp_path, monkeypatch
    ):
        monkeypatch.chdir(tmp_path)
        (tmp_path / "Dockerfile.sandbox").write_text("FROM scratch\n")
        calls = self._pull(mock_client)
        built = self._build(mock_client)
        await docker_image.ensure_image(mock_client, provider._config.image)
        assert calls == []
        assert built == ["test-sandbox:latest"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "pull",
        [
            {"lines": [{"error": "denied: not allowed"}]},
            {"raises": RuntimeError("denied: not allowed")},
        ],
    )
    async def test_a_failed_pull_falls_back_to_the_build(
        self, registry_provider, mock_client, tmp_path, monkeypatch, pull
    ):
        monkeypatch.chdir(tmp_path)
        (tmp_path / "Dockerfile.sandbox").write_text("FROM scratch\n")
        self._pull(mock_client, *pull.get("lines", ()), raises=pull.get("raises"))
        built = self._build(mock_client)
        await docker_image.ensure_image(mock_client, registry_provider._config.image)
        assert built == ["ghcr.io/example/sandbox:latest"]

    @pytest.mark.asyncio
    async def test_with_nothing_to_build_from_the_error_says_what_the_pull_said(
        self, registry_provider, mock_client, tmp_path, monkeypatch
    ):
        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr(docker_image.os.path, "isfile", lambda _path: False)
        self._pull(mock_client, {"error": "denied: not allowed"})
        with pytest.raises(RuntimeError) as failure:
            await docker_image.ensure_image(mock_client, registry_provider._config.image)
        message = str(failure.value)
        assert "ghcr.io/example/sandbox:latest" in message
        assert "denied: not allowed" in message
        assert "Dockerfile.sandbox not found" in message

    @pytest.mark.asyncio
    async def test_a_pull_that_stalls_is_bounded(
        self, registry_provider, mock_client, monkeypatch
    ):
        monkeypatch.setattr(docker_image, "IMAGE_PULL_TIMEOUT_S", 0.01)

        async def pull(image, **kwargs):
            await asyncio.sleep(30)
            yield {"status": "never"}

        mock_client.images.pull = pull
        assert "no result within" in await docker_image.pull_image(
            mock_client, registry_provider._config.image
        )

    @pytest.mark.asyncio
    async def test_a_build_that_stalls_is_bounded(
        self, registry_provider, mock_client, monkeypatch
    ):
        monkeypatch.setattr(docker_image, "IMAGE_BUILD_TIMEOUT_S", 0.01)

        async def build(**kwargs):
            await asyncio.sleep(30)
            yield {"stream": "never"}

        mock_client.images.build = build
        with pytest.raises(RuntimeError, match="did not build within"):
            await docker_image.build_image(mock_client, registry_provider._config.image)

    @pytest.mark.asyncio
    async def test_a_connect_timeout_is_not_read_as_a_build_that_ran_out(
        self, registry_provider, mock_client
    ):
        async def build(**kwargs):
            raise TimeoutError()
            yield {}

        mock_client.images.build = build
        with pytest.raises(RuntimeError, match="Failed to build"):
            await docker_image.build_image(mock_client, registry_provider._config.image)

    @pytest.mark.parametrize(
        ("image", "named", "versioned"),
        [
            ("langalpha-sandbox:latest", False, True),
            ("langalpha-sandbox", False, False),
            ("someone/sandbox:1", False, True),
            ("ghcr.io/example/sandbox:latest", True, True),
            ("ghcr.io/example/sandbox", True, False),
            ("registry.local:5000/sandbox", True, False),
            ("localhost/sandbox", True, False),
            ("ghcr.io/example/sandbox@sha256:abc", True, True),
        ],
    )
    def test_what_names_a_registry_and_a_version(self, image, named, versioned):
        assert docker_image.names_a_registry(image) is named
        assert docker_image.names_a_version(image) is versioned

    @pytest.mark.asyncio
    async def test_a_repository_with_no_tag_pulls_one_and_not_all(
        self, registry_provider, mock_client, tmp_path
    ):
        registry_provider._config.image = "ghcr.io/example/sandbox"
        calls = self._pull(mock_client)
        await docker_image.ensure_image(mock_client, registry_provider._config.image)
        assert calls[0][1]["tag"] == "latest"

    @pytest.mark.asyncio
    async def test_create_starts_container(self, provider, mock_client):
        """create() should call container.start() after creation."""
        await provider.create()
        mock_container = mock_client.containers.create.return_value
        mock_container.start.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_config_includes_image(self, provider, mock_client):
        await provider.create()
        call_kwargs = mock_client.containers.create.call_args
        config = call_kwargs.kwargs.get("config") or call_kwargs[1].get("config")
        assert config["Image"] == "test-sandbox:latest"

    @pytest.mark.asyncio
    async def test_create_config_includes_env_vars(self, provider, mock_client):
        await provider.create(env_vars={"MY_VAR": "value1", "OTHER": "value2"})
        call_kwargs = mock_client.containers.create.call_args
        config = call_kwargs.kwargs.get("config") or call_kwargs[1].get("config")
        env = config.get("Env", [])
        assert "MY_VAR=value1" in env
        assert "OTHER=value2" in env

    @pytest.mark.asyncio
    async def test_create_no_env_vars_still_sets_thread_pools(
        self, provider, mock_client
    ):
        """Without caller env the container still gets the BLAS thread caps."""
        await provider.create()
        call_kwargs = mock_client.containers.create.call_args
        config = call_kwargs.kwargs.get("config") or call_kwargs[1].get("config")
        # One helper for both providers; the image bakes NUMEXPR at 1, so the
        # container has to override it too.
        assert set(config["Env"]) == {
            "OMP_NUM_THREADS=2",
            "OPENBLAS_NUM_THREADS=2",
            "MKL_NUM_THREADS=2",
            "NUMEXPR_NUM_THREADS=2",
        }

    @pytest.mark.asyncio
    async def test_create_with_bind_mount(self, mock_client, tmp_path):
        """When dev_mode=True and host_work_dir is set, Binds should appear in host config."""
        host_dir = str(tmp_path / "host_sandbox")
        p = DockerProvider(
            DockerConfig(
                image="test-sandbox:latest",
                dev_mode=True,
                host_work_dir=host_dir,
            ),
            working_dir="/home/workspace",
        )
        p._client = mock_client

        first = await p.create()
        second = await p.create()
        binds = [
            call.kwargs["config"]["HostConfig"]["Binds"]
            for call in mock_client.containers.create.call_args_list
        ]
        # A folder of its own per container, never the shared one.
        assert binds == [
            [f"{host_dir}/{first.id}:/home/workspace"],
            [f"{host_dir}/{second.id}:/home/workspace"],
        ]
        assert first._host_work_dir == f"{host_dir}/{first.id}"
        assert os.path.isdir(f"{host_dir}/{first.id}")

    @pytest.mark.asyncio
    async def test_a_new_host_folder_takes_its_parents_permissions(self, mock_client, tmp_path):
        """The image's user is not the server's, so a parent the operator made
        writable for others gives the same to the folder made under it."""
        host_dir = tmp_path / "host_sandbox"
        host_dir.mkdir()
        host_dir.chmod(0o777)
        p = DockerProvider(
            DockerConfig(image="test-sandbox:latest", dev_mode=True, host_work_dir=str(host_dir)),
            working_dir="/home/workspace",
        )
        p._client = mock_client

        old = os.umask(0o022)
        try:
            runtime = await p.create()
        finally:
            os.umask(old)
        assert (host_dir / runtime.id).stat().st_mode & 0o777 == 0o777

    @pytest.mark.asyncio
    async def test_create_without_bind_mount_no_binds(self, provider, mock_client):
        """Default (non-dev) mode should not include Binds."""
        await provider.create()
        call_kwargs = mock_client.containers.create.call_args
        config = call_kwargs.kwargs.get("config") or call_kwargs[1].get("config")
        host_config = config["HostConfig"]
        assert "Binds" not in host_config

    @pytest.mark.asyncio
    async def test_containers_gain_no_privileges_and_have_a_process_limit(
        self, provider, mock_client
    ):
        await provider.create()
        host_config = mock_client.containers.create.call_args.kwargs["config"]["HostConfig"]
        assert "no-new-privileges:true" in host_config["SecurityOpt"]
        assert host_config["PidsLimit"] == 4096

    @pytest.mark.asyncio
    async def test_create_installs_mcp_packages(self, provider, mock_client):
        """create() should run npm install -g for each MCP package."""
        mock_container = mock_client.containers.create.return_value
        exec_mock = make_exec_mock("added 1 package\n", exit_code=0)
        mock_container.exec = AsyncMock(return_value=exec_mock)

        runtime = await provider.create(mcp_packages=["@tavily/mcp-server"])
        assert isinstance(runtime, DockerRuntime)

        # Verify exec was called with npm install -g containing the package
        mock_container.exec.assert_called_once()
        call_args = mock_container.exec.call_args
        cmd = call_args.kwargs.get("cmd") or call_args[1].get("cmd") or call_args[0]
        # cmd is ["bash", "-c", "npm install -g @tavily/mcp-server"]
        assert cmd[0] == "bash"
        assert "npm install -g" in cmd[2]
        assert "@tavily/mcp-server" in cmd[2]

    @pytest.mark.asyncio
    async def test_create_empty_mcp_packages_skips_install(self, provider, mock_client):
        """create() should not call exec when mcp_packages is empty or None."""
        mock_container = mock_client.containers.create.return_value

        # Test with empty list
        await provider.create(mcp_packages=[])
        mock_container.exec.assert_not_called()

        mock_container.exec.reset_mock()

        # Test with None (default)
        await provider.create(mcp_packages=None)
        mock_container.exec.assert_not_called()

    @pytest.mark.asyncio
    async def test_get_returns_runtime(self, provider, mock_client):
        mock_container = mock_client.containers.get.return_value
        mock_container.show = AsyncMock(return_value={
            "State": {"Status": "running"},
            "Config": {"WorkingDir": "/home/workspace", "Env": []},
            "Mounts": [],
        })
        runtime = await provider.get("docker-abc123")
        assert isinstance(runtime, DockerRuntime)
        assert runtime.id == "docker-abc123"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("dev_mode", [True, False])
    async def test_get_detects_bind_mount_while_dev_mode_runs(self, mock_client, dev_mode):
        """get() detects dev_mode from an existing bind mount, while the config
        still runs it; otherwise the files go through the daemon."""
        provider = DockerProvider(
            DockerConfig(image="test-sandbox:latest", dev_mode=dev_mode),
            working_dir="/home/workspace",
        )
        provider._client = mock_client
        mock_container = mock_client.containers.get.return_value
        mock_container.show = AsyncMock(return_value={
            "State": {"Status": "running"},
            "Config": {"WorkingDir": "/home/workspace", "Env": []},
            "Mounts": [
                {
                    "Destination": "/home/workspace",
                    "Source": "/host/path/work",
                    "Type": "bind",
                }
            ],
        })
        runtime = await provider.get("docker-xyz")
        assert runtime._dev_mode is dev_mode
        assert runtime._host_work_dir == ("/host/path/work" if dev_mode else None)

    @pytest.mark.asyncio
    async def test_get_container_not_found_raises(self, provider, mock_client):
        from aiodocker.exceptions import DockerError
        from harness.core.sandbox.runtime import SandboxGoneError, SandboxFailureKind

        mock_client.containers.get = AsyncMock(side_effect=DockerError(404, {"message": "missing"}))
        with pytest.raises(SandboxGoneError) as error:
            await provider.get("nonexistent")
        assert provider.classify_error(error.value) is SandboxFailureKind.SANDBOX_GONE

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [403, 500])
    async def test_get_error_does_not_authorize_replacement(self, provider, mock_client, status):
        from aiodocker.exceptions import DockerError
        from harness.core.sandbox.runtime import SandboxFailureKind

        error = DockerError(status, {"message": "unavailable"})
        mock_client.containers.get = AsyncMock(side_effect=error)
        with pytest.raises(DockerError) as caught:
            await provider.get("existing")
        assert caught.value is error
        assert provider.classify_error(error) is not SandboxFailureKind.SANDBOX_GONE

    @pytest.mark.asyncio
    async def test_close_closes_client(self, provider, mock_client):
        await provider.close()
        mock_client.close.assert_called_once()
        assert provider._client is None

    @pytest.mark.asyncio
    async def test_close_idempotent(self, provider, mock_client):
        """Closing twice should not error."""
        await provider.close()
        await provider.close()  # should be no-op since _client is None

    @pytest.mark.asyncio
    async def test_close_handles_client_error(self, mock_client):
        """close() should not raise even if the client fails."""
        mock_client.close = AsyncMock(side_effect=Exception("connection lost"))
        p = DockerProvider.__new__(DockerProvider)
        p._config = DockerConfig()
        p._client = mock_client
        await p.close()  # should not raise
        assert p._client is None


class TestDockerProviderTransientErrors:
    @pytest.fixture
    def provider(self):
        p = DockerProvider.__new__(DockerProvider)
        p._config = DockerConfig()
        p._client = None
        return p

    def test_connection_refused(self, provider):
        assert provider.is_transient_error(Exception("connection refused"))

    def test_connection_reset(self, provider):
        assert provider.is_transient_error(Exception("connection reset"))

    def test_connection_aborted(self, provider):
        assert provider.is_transient_error(Exception("connection aborted"))

    def test_broken_pipe(self, provider):
        assert provider.is_transient_error(Exception("broken pipe"))

    def test_timed_out(self, provider):
        assert provider.is_transient_error(Exception("timed out"))

    def test_timeout(self, provider):
        assert provider.is_transient_error(Exception("timeout"))

    def test_transient_by_type_with_no_message(self, provider):
        assert provider.is_transient_error(TimeoutError())
        assert provider.is_transient_error(ConnectionResetError())

    @pytest.mark.asyncio
    async def test_a_restart_mid_preview_setup_is_retried(self, provider):
        """The restart verdict says the next setup can succeed, so a waking
        preview call retries it rather than failing the request."""
        from harness.core.sandbox.retry import RetryPolicy, async_retry_with_backoff

        runtime = DockerRuntime(
            make_mock_container(),
            runtime_id="docker-test123",
            working_dir="/home/workspace",
            proxy_ports=[13000],
        )
        runtime._ports_generation = 1
        with pytest.raises(SandboxTransientError) as caught:
            runtime._check_generation(0)
        assert provider.is_transient_error(caught.value)

        calls = AsyncMock(side_effect=[caught.value, "ok"])
        result = await async_retry_with_backoff(
            calls,
            retry_policy=RetryPolicy.SAFE,
            is_transient=provider.is_transient_error,
            initial_delay_s=0,
        )
        assert result == "ok"
        assert calls.await_count == 2

    def test_non_transient_value_error(self, provider):
        assert not provider.is_transient_error(ValueError("bad argument"))

    def test_non_transient_generic(self, provider):
        assert not provider.is_transient_error(Exception("file not found"))

    def test_case_insensitive(self, provider):
        assert provider.is_transient_error(Exception("Connection Refused"))


# ---------------------------------------------------------------------------
# DockerProvider — lazy client creation
# ---------------------------------------------------------------------------


class TestDockerProviderLazyClient:
    @pytest.mark.asyncio
    async def test_get_client_creates_lazily(self):
        """_get_client() should import and create aiodocker.Docker on first call."""
        p = DockerProvider(DockerConfig())
        assert p._client is None

        mock_docker_cls = MagicMock()
        mock_docker_instance = MagicMock()
        mock_docker_cls.return_value = mock_docker_instance

        # aiodocker is imported lazily inside _get_client via `import aiodocker`,
        # so we patch it in sys.modules before the call.
        mock_mod = MagicMock()
        mock_mod.Docker = mock_docker_cls
        with patch.dict("sys.modules", {"aiodocker": mock_mod}):
            client = await p._get_client()

        assert client is mock_docker_instance
        assert p._client is mock_docker_instance


# ---------------------------------------------------------------------------
# _parse_proxy_port_range helper
# ---------------------------------------------------------------------------


class TestParseProxyPortRange:
    def test_valid_range(self):
        assert _parse_proxy_port_range("13000-13009") == list(range(13000, 13010))

    def test_single_port(self):
        assert _parse_proxy_port_range("8080-8080") == [8080]

    def test_invalid_format(self):
        with pytest.raises(ValueError, match="Invalid proxy port range"):
            _parse_proxy_port_range("8080")

    def test_start_greater_than_end(self):
        with pytest.raises(ValueError, match="start.*>.*end"):
            _parse_proxy_port_range("9000-8000")


# ---------------------------------------------------------------------------
# DockerRuntime — preview URLs (proxy port pool)
# ---------------------------------------------------------------------------


class TestDockerRuntimePreviewUrl:
    @pytest.fixture
    def container(self):
        return make_mock_container()

    @pytest.fixture
    def runtime(self, container):
        return DockerRuntime(
            container,
            runtime_id="docker-test123",
            working_dir="/home/workspace",
            proxy_ports=[13000, 13001, 13002],
        )

    @staticmethod
    def _serve(runtime, forwarders=None):
        forwarders = forwarders or Forwarders()
        runtime._container.exec = AsyncMock(side_effect=forwarders.exec)
        return forwarders

    @pytest.mark.asyncio
    async def test_allocates_proxy_port(self, runtime):
        """get_preview_url allocates a proxy port and starts socat."""
        forwarders = self._serve(runtime)
        info = await runtime.get_preview_url(8080)
        assert info.url == "http://localhost:13000"
        assert info.token == ""
        assert runtime._port_map[8080] == 13000
        assert runtime._forwarder_pids[13000] == "12345"
        assert forwarders.started == [(13000, 8080)]

    @pytest.mark.asyncio
    async def test_reuses_existing_mapping(self, runtime):
        """Same target port returns same proxy port without re-allocating."""
        self._serve(runtime)
        info1 = await runtime.get_preview_url(8080)
        call_count_after_first = runtime._container.exec.call_count
        info2 = await runtime.get_preview_url(8080)
        assert info1.url == info2.url
        # No additional exec calls for the second request (cached)
        assert runtime._container.exec.call_count == call_count_after_first

    @pytest.mark.asyncio
    async def test_multiple_ports_different_proxies(self, runtime):
        """Different target ports get different proxy ports."""
        self._serve(runtime)
        info1 = await runtime.get_preview_url(8080)
        info2 = await runtime.get_preview_url(3000)
        assert info1.url == "http://localhost:13000"
        assert info2.url == "http://localhost:13001"

    @pytest.mark.asyncio
    async def test_exhausted_pool_raises(self, runtime):
        """RuntimeError when all proxy ports are allocated."""
        self._serve(runtime)
        await runtime.get_preview_url(8080)
        await runtime.get_preview_url(8081)
        await runtime.get_preview_url(8082)
        with pytest.raises(RuntimeError, match="No free proxy ports"):
            await runtime.get_preview_url(8083)

    @pytest.mark.asyncio
    async def test_explicit_base_url(self, container):
        """preview_base_url overrides localhost."""
        runtime = DockerRuntime(
            container,
            runtime_id="docker-test",
            working_dir="/home/workspace",
            proxy_ports=[13000],
            preview_base_url="http://192.168.1.100",
        )
        self._serve(runtime)
        info = await runtime.get_preview_url(8080)
        assert info.url == "http://192.168.1.100:13000"

    @pytest.mark.asyncio
    async def test_get_preview_link_reuses_proxy_port(self, runtime):
        """get_preview_link allocates the same proxy port as get_preview_url."""
        self._serve(runtime)
        # Seed the host cache — get_preview_link otherwise resolves
        # host.docker.internal via live DNS (order-dependent under the
        # socket tripwire; the host is irrelevant to this assertion).
        DockerRuntime._server_side_host = "http://localhost"
        try:
            url_info = await runtime.get_preview_url(8080)
            link_info = await runtime.get_preview_link(8080)
            # Same proxy port even if host may differ (server-side vs browser)
            assert url_info.url.split(":")[-1] == link_info.url.split(":")[-1]
        finally:
            DockerRuntime._server_side_host = None

    @pytest.mark.asyncio
    async def test_preview_link_uses_docker_internal_when_available(self, runtime):
        """get_preview_link uses host.docker.internal when DNS resolves."""
        self._serve(runtime)
        DockerRuntime._server_side_host = None  # clear class cache
        mock_loop = AsyncMock()
        mock_loop.getaddrinfo = AsyncMock(return_value=[("", "", 0, "", ("127.0.0.1", 0))])
        with patch("asyncio.get_running_loop", return_value=mock_loop):
            info = await runtime.get_preview_link(8080)
        assert info.url == "http://host.docker.internal:13000"
        DockerRuntime._server_side_host = None  # cleanup

    @pytest.mark.asyncio
    async def test_preview_link_falls_back_to_localhost(self, runtime):
        """get_preview_link falls back to localhost when not in Docker."""
        self._serve(runtime)
        DockerRuntime._server_side_host = None  # clear class cache
        mock_loop = AsyncMock()
        mock_loop.getaddrinfo = AsyncMock(side_effect=OSError)
        with patch("asyncio.get_running_loop", return_value=mock_loop):
            info = await runtime.get_preview_link(8080)
        assert info.url == "http://localhost:13000"
        DockerRuntime._server_side_host = None  # cleanup

    @pytest.mark.asyncio
    async def test_resolve_server_side_host_is_cached(self, runtime):
        """_resolve_server_side_host only does DNS once, then caches."""
        DockerRuntime._server_side_host = None
        mock_loop = AsyncMock()
        mock_loop.getaddrinfo = AsyncMock(side_effect=OSError)
        with patch("asyncio.get_running_loop", return_value=mock_loop):
            await DockerRuntime._resolve_server_side_host()
            await DockerRuntime._resolve_server_side_host()
            assert mock_loop.getaddrinfo.call_count == 1
        DockerRuntime._server_side_host = None  # cleanup

    @pytest.mark.asyncio
    async def test_socat_exec_command(self, runtime):
        """The setup reads the container, starts socat, then checks the listener."""
        forwarders = self._serve(runtime)
        await runtime.get_preview_url(8080)
        probe, start, check = forwarders.commands
        assert probe.startswith("python3 -I -c ") and "13000 13001 13002" in probe
        assert "socat TCP-LISTEN:13000,fork,reuseaddr TCP:localhost:8080" in start
        assert "/tmp/.proxy_13000_8080.py" in start
        assert check.startswith("python3 -I -c ")
        assert check.endswith("--wait 13000 13000")
        assert not any("fuser" in c or "pkill" in c for c in forwarders.commands)

    @pytest.mark.asyncio
    async def test_adopts_a_forwarder_another_worker_started(self, runtime):
        """A worker that has never seen the target's forwarder takes the one
        the container already runs, starting none and killing none."""
        forwarders = self._serve(runtime, Forwarders(listening={13001: 8080}))
        info = await runtime.get_preview_url(8080)
        assert info.url == "http://localhost:13001"
        assert runtime._port_map == {8080: 13001}
        assert forwarders.started == []
        assert len(forwarders.commands) == 1

    @pytest.mark.asyncio
    async def test_skips_ports_another_forwarder_holds(self, runtime):
        """A port listening for another target, or whose forwarder is still
        starting, is left alone: it may be another worker's."""
        forwarders = self._serve(
            runtime, Forwarders(listening={13000: 3000}, starting={13001: 3000})
        )
        info = await runtime.get_preview_url(8080)
        assert info.url == "http://localhost:13002"
        assert forwarders.started == [(13002, 8080)]
        assert not any("pkill" in c for c in forwarders.commands)

    @pytest.mark.asyncio
    async def test_no_port_free_in_the_container_raises(self, runtime):
        self._serve(
            runtime, Forwarders(listening={13000: 3000, 13001: None, 13002: 4000})
        )
        with pytest.raises(RuntimeError, match="No free proxy ports"):
            await runtime.get_preview_url(8080)
        assert runtime._port_map == {}

    @pytest.mark.asyncio
    async def test_a_port_another_setup_won_releases_its_reservation(self, runtime):
        """Two setups race to one free port and the other's forwarder binds it:
        the port listens, but not for this target, so the setup frees its
        reservation and takes the next free port, leaving the winner alone."""
        forwarders = self._serve(runtime, Forwarders(stolen={13000: 3000}))
        info = await runtime.get_preview_url(8080)
        assert info.url == "http://localhost:13001"
        assert forwarders.started == [(13000, 8080), (13001, 8080)]
        assert forwarders.listening == {13000: 3000, 13001: 8080}
        assert runtime._port_map == {8080: 13001}
        assert 13000 not in runtime._forwarder_pids
        assert not any("pkill" in c or "kill " in c for c in forwarders.commands)

    @pytest.mark.asyncio
    async def test_losing_every_picked_port_gives_up_after_three(self, runtime):
        forwarders = self._serve(
            runtime, Forwarders(stolen={13000: 3000, 13001: 3001, 13002: 3002})
        )
        with pytest.raises(SandboxTransientError, match="taken by another forwarder") as caught:
            await runtime.get_preview_url(8080)
        # Contention a later attempt can win, so a waking call retries it.
        assert DockerProvider(DockerConfig()).is_transient_error(caught.value)
        assert len(forwarders.started) == 3
        assert runtime._port_map == {}
        assert runtime._forwarder_pids == {}

    @pytest.mark.asyncio
    async def test_a_forwarder_that_never_listens_releases_its_port(self, runtime):
        """A forwarder that never listens raises and frees its reservation."""
        self._serve(runtime, Forwarders(never_listens=True))
        with pytest.raises(RuntimeError, match="did not start listening"):
            await runtime._allocate_proxy_port(8080)
        assert 8080 not in runtime._port_map
        assert 13000 not in runtime._forwarder_pids

    @pytest.mark.asyncio
    async def test_an_unreadable_container_raises_before_reserving(self, runtime):
        runtime._container.exec = AsyncMock(return_value=make_exec_mock("12345\n"))
        with pytest.raises(RuntimeError, match="Could not read the preview forwarders"):
            await runtime._allocate_proxy_port(8080)
        assert runtime._port_map == {}

    @pytest.mark.asyncio
    async def test_concurrent_allocations_get_different_ports(self, runtime):
        """Two concurrent _allocate_proxy_port calls get different proxy ports."""
        import asyncio

        self._serve(runtime)
        p1, p2 = await asyncio.gather(
            runtime._allocate_proxy_port(8080),
            runtime._allocate_proxy_port(9090),
        )
        assert p1 != p2
        assert {p1, p2} == {13000, 13001}

    @pytest.mark.asyncio
    async def test_allocate_proxy_port_rolls_back_on_failure(self, runtime):
        """Port reservation is rolled back if exec raises a transient error."""
        forwarders = Forwarders()

        async def fake_exec(*args, **kwargs):
            if "nohup" in exec_command(*args, **kwargs):
                # "no such container" triggers SandboxTransientError
                raise RuntimeError("no such container")
            return await forwarders.exec(*args, **kwargs)

        runtime._container.exec = AsyncMock(side_effect=fake_exec)
        with pytest.raises(SandboxTransientError):
            await runtime._allocate_proxy_port(8080)
        # Port should be released for retry
        assert 8080 not in runtime._port_map
        assert 13000 not in runtime._forwarder_pids

    @staticmethod
    def _hang_at_start(runtime, started):
        """Answer probes, and hang the forwarder's start until cancelled."""
        forwarders = Forwarders()

        async def fake_exec(*args, **kwargs):
            if "nohup" in exec_command(*args, **kwargs):
                started.set()
                await asyncio.Event().wait()
            return await forwarders.exec(*args, **kwargs)

        runtime._container.exec = AsyncMock(side_effect=fake_exec)

    @pytest.mark.asyncio
    async def test_a_cancelled_allocation_sets_the_forwarder_up_on_retry(
        self, runtime
    ):
        """A setup cut by its deadline leaves no reservation, so the retry
        starts a forwarder instead of handing back a port nothing listens on."""
        import asyncio

        started = asyncio.Event()
        self._hang_at_start(runtime, started)
        task = asyncio.create_task(runtime.get_preview_url(8080))
        await started.wait()
        assert runtime._port_map == {8080: 13000}
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert 8080 not in runtime._port_map
        assert 13000 not in runtime._forwarder_pids

        forwarders = self._serve(runtime)
        info = await runtime.get_preview_url(8080)
        assert info.url == "http://localhost:13000"
        assert forwarders.started == [(13000, 8080)]

    @pytest.mark.asyncio
    async def test_a_cancel_after_a_start_leaves_the_newer_reservation(
        self, runtime, container
    ):
        """A start mid-setup resets the maps, and a newer setup for the same
        target takes the same port and is itself still pending. Cancelling the
        old one stays a cancel and leaves the newer reservation alone."""
        import asyncio

        started = asyncio.Event()
        self._hang_at_start(runtime, started)
        old = asyncio.create_task(runtime._allocate_proxy_port(8080))
        await started.wait()
        container.show = AsyncMock(return_value={"NetworkSettings": {"Ports": {}}})
        await runtime.start()
        started.clear()
        newer = asyncio.create_task(runtime._allocate_proxy_port(8080))
        await started.wait()
        assert runtime._port_map == {8080: 13000}

        old.cancel()
        with pytest.raises(asyncio.CancelledError):
            await old
        assert runtime._port_map == {8080: 13000}
        assert runtime._forwarder_pids == {13000: ""}
        newer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await newer

    @pytest.mark.asyncio
    @pytest.mark.skipif(
        not os.path.exists("/proc/net/tcp"), reason="the probe reads Linux's /proc"
    )
    async def test_the_probe_ignores_python_files_in_the_workspace(
        self, runtime, tmp_path
    ):
        """The probe runs in the workspace, where a file named like a stdlib
        module would otherwise be imported in its place."""
        runtime._container.exec = AsyncMock(return_value=make_exec_mock("13000 free -\n"))
        await runtime._probe_forwarders([13000])
        probe = exec_command(*runtime._container.exec.call_args.args,
                              **runtime._container.exec.call_args.kwargs)
        (tmp_path / "re.py").write_text("raise SystemExit('shadowed by the workspace')\n")
        done = subprocess.run(
            ["bash", "-c", probe], cwd=tmp_path, capture_output=True, text=True
        )
        assert "shadowed by the workspace" not in done.stdout + done.stderr
        # The probe ran to its end on this host's port table, whatever 13000's state.
        assert done.returncode == 0, done.stderr
        assert re.fullmatch(r"13000 (free|starting|listen) \S+\n", done.stdout)

    @pytest.mark.asyncio
    async def test_a_start_during_the_first_read_adopts_nothing(
        self, runtime, container
    ):
        """A start mid-read restarted the forwarders the read saw, so a
        listener it found for the target is not taken."""
        forwarders = Forwarders(listening={13000: 8080})

        async def fake_exec(*args, **kwargs):
            if not forwarders.commands:
                container.show = AsyncMock(return_value={"NetworkSettings": {"Ports": {}}})
                await runtime.start()
            return await forwarders.exec(*args, **kwargs)

        runtime._container.exec = AsyncMock(side_effect=fake_exec)
        with pytest.raises(SandboxTransientError, match="restarted"):
            await runtime._allocate_proxy_port(8080)
        assert runtime._port_map == {}
        assert runtime._port_pending == {}
        assert forwarders.started == []

    @pytest.mark.asyncio
    async def test_a_start_during_the_check_fails_the_setup(self, runtime, container):
        """A forwarder checked across a start served the container before it."""
        forwarders = Forwarders()
        launched_before_restart: list[tuple[int, int]] = []

        async def fake_exec(*args, **kwargs):
            cmd = exec_command(*args, **kwargs)
            words = shlex.split(cmd)
            # The probe's flag sits after its script; the script itself names
            # "--wait" too, so the whole command would match the first probe.
            if words[:3] == ["python3", "-I", "-c"] and "--wait" in words[4:]:
                launched_before_restart.extend(forwarders.started)
                container.show = AsyncMock(return_value={"NetworkSettings": {"Ports": {}}})
                await runtime.start()
            return await forwarders.exec(*args, **kwargs)

        runtime._container.exec = AsyncMock(side_effect=fake_exec)
        with pytest.raises(SandboxTransientError, match="restarted"):
            await runtime._allocate_proxy_port(8080)
        assert launched_before_restart == [(13000, 8080)]
        assert runtime._port_map == {}

    @pytest.mark.asyncio
    async def test_a_waiter_resuming_after_a_start_sets_up_again(
        self, runtime, container
    ):
        """A setup's verdict that a start overtook before its waiter resumed
        names a port of the container before the start, so it is not returned."""
        pending: asyncio.Future[int] = asyncio.Future()
        runtime._port_pending[8080] = pending
        waiter = asyncio.create_task(runtime._allocate_proxy_port(8080))
        await asyncio.sleep(0)
        forwarders = self._serve(runtime, Forwarders(listening={13000: 3000}))
        container.show = AsyncMock(return_value={"NetworkSettings": {"Ports": {}}})
        pending.set_result(13000)
        await runtime.start()
        assert await waiter == 13001
        assert forwarders.started == [(13001, 8080)]

    @pytest.mark.asyncio
    async def test_a_waiter_resuming_after_a_start_retries_a_failed_setup(
        self, runtime, container
    ):
        """A setup's failure that a start overtook read the container before
        the start, so its waiter sets up again rather than raising it."""
        pending: asyncio.Future[int] = asyncio.Future()
        runtime._port_pending[8080] = pending
        waiter = asyncio.create_task(runtime._allocate_proxy_port(8080))
        await asyncio.sleep(0)
        forwarders = self._serve(runtime)
        container.show = AsyncMock(return_value={"NetworkSettings": {"Ports": {}}})
        pending.set_exception(RuntimeError("No free proxy ports"))
        await runtime.start()
        assert await waiter == 13000
        assert forwarders.started == [(13000, 8080)]

    @pytest.mark.asyncio
    async def test_a_forwarder_starting_for_the_target_is_waited_for(self, runtime):
        """Another worker's forwarder for this target, not yet listening, is
        waited for and taken, rather than a second one started beside it."""
        forwarders = self._serve(
            runtime, Forwarders(starting={13001: 8080}, comes_up={13001})
        )
        assert await runtime._allocate_proxy_port(8080) == 13001
        assert forwarders.started == []
        assert forwarders.commands[1].endswith("--wait 13001 13000 13001 13002")

    @pytest.mark.asyncio
    async def test_a_starting_forwarder_that_never_listens_is_left_to_a_retry(
        self, runtime
    ):
        """A second forwarder beside one still starting would hold its own port
        once the first listens, so the setup fails as transient instead."""
        forwarders = self._serve(runtime, Forwarders(starting={13001: 8080}))
        with pytest.raises(SandboxTransientError, match="still starting") as caught:
            await runtime._allocate_proxy_port(8080)
        assert forwarders.started == []
        assert runtime._port_map == {}
        assert DockerProvider(DockerConfig()).is_transient_error(caught.value)

    @pytest.mark.asyncio
    async def test_socat_starts_before_the_fallback_script_is_written(self, runtime):
        """The fallback script is written only when socat fails, so a full or
        read-only /tmp never keeps socat from starting."""
        forwarders = self._serve(runtime)
        await runtime.get_preview_url(8080)
        start = forwarders.commands[1]
        assert "exit 1" not in start
        words = shlex.split(start)
        assert words[:3] == ["nohup", "bash", "-c"]
        inner = words[3]
        assert inner.startswith("socat TCP-LISTEN:13000,")
        assert inner.index("base64 -d > /tmp/.proxy_13000_8080.py") > inner.index("||")

    @pytest.mark.asyncio
    async def test_a_second_ask_waits_for_the_first_setups_verdict(self, runtime):
        """A second ask for a target mid-setup is not handed the reservation,
        which is not yet a port that serves: it gets the setup's failure."""
        forwarders = self._serve(runtime, Forwarders(never_listens=True))
        first, second = await asyncio.gather(
            runtime._allocate_proxy_port(8080),
            runtime._allocate_proxy_port(8080),
            return_exceptions=True,
        )
        assert isinstance(first, RuntimeError)
        assert isinstance(second, RuntimeError)
        assert "did not start listening" in str(second)
        assert forwarders.started == [(13000, 8080)]
        assert runtime._port_map == {}
        assert runtime._port_pending == {}

    @pytest.mark.asyncio
    async def test_concurrent_asks_for_one_target_share_one_setup(self, runtime):
        forwarders = self._serve(runtime)
        ports = await asyncio.gather(
            runtime._allocate_proxy_port(8080), runtime._allocate_proxy_port(8080)
        )
        assert ports == [13000, 13000]
        assert forwarders.started == [(13000, 8080)]
        assert runtime._port_pending == {}

    @pytest.mark.asyncio
    async def test_an_ask_waiting_on_a_cancelled_setup_sets_up_itself(self, runtime):
        started = asyncio.Event()
        self._hang_at_start(runtime, started)
        owner = asyncio.create_task(runtime._allocate_proxy_port(8080))
        await started.wait()
        waiter = asyncio.create_task(runtime._allocate_proxy_port(8080))
        for _ in range(3):
            await asyncio.sleep(0)
        assert not waiter.done()
        forwarders = self._serve(runtime)
        owner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await owner
        assert await waiter == 13000
        assert forwarders.started == [(13000, 8080)]

    @pytest.mark.asyncio
    async def test_a_cancelled_waiter_leaves_the_setup_running(self, runtime):
        started = asyncio.Event()
        self._hang_at_start(runtime, started)
        owner = asyncio.create_task(runtime._allocate_proxy_port(8080))
        await started.wait()
        waiter = asyncio.create_task(runtime._allocate_proxy_port(8080))
        await asyncio.sleep(0)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        assert not owner.done()
        assert not runtime._port_pending[8080].done()
        owner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await owner

    @pytest.mark.asyncio
    async def test_a_failure_no_one_waited_for_logs_nothing(self, runtime):
        import gc

        self._serve(runtime, Forwarders(never_listens=True))
        seen: list[dict] = []
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda _loop, context: seen.append(context))

        async def ask():
            try:
                await runtime._allocate_proxy_port(8080)
            except RuntimeError:
                pass

        try:
            await ask()
            gc.collect()
        finally:
            loop.set_exception_handler(None)
        assert not seen


# ---------------------------------------------------------------------------
# DockerRuntime — sessions
# ---------------------------------------------------------------------------


class TestDockerRuntimeSessions:
    @pytest.fixture
    def container(self):
        return make_mock_container()

    @pytest.fixture
    def runtime(self, container):
        return DockerRuntime(
            container,
            runtime_id="docker-test123",
            working_dir="/home/workspace",
        )

    @pytest.mark.asyncio
    async def test_create_session(self, runtime):
        """create_session creates the session directory in one exec."""
        runtime._container.exec = AsyncMock(return_value=make_exec_mock(exit_code=0))
        await runtime.create_session("preview-8080")
        assert runtime._container.exec.call_count == 1

    @pytest.mark.asyncio
    async def test_create_session_already_exists(self, runtime):
        """create_session raises when session dir already exists."""
        runtime._container.exec = AsyncMock(
            return_value=make_exec_mock(exit_code=3)  # dir exists
        )
        with pytest.raises(RuntimeError, match="Session already exists"):
            await runtime.create_session("preview-8080")

    @pytest.mark.asyncio
    async def test_create_session_that_fails_raises(self, runtime):
        """A launch into a directory that was never made would fail later and
        less clearly."""
        runtime._container.exec = AsyncMock(return_value=make_exec_mock(exit_code=1))
        with pytest.raises(RuntimeError, match="Could not create session"):
            await runtime.create_session("preview-8080")

    @pytest.mark.asyncio
    async def test_create_session_invalid_id(self, runtime):
        """create_session rejects invalid session IDs."""
        with pytest.raises(ValueError, match="Invalid session_id"):
            await runtime.create_session("../evil")

    @pytest.mark.asyncio
    async def test_session_execute_async(self, runtime):
        """session_execute starts the command in the background and returns its id."""
        runtime._container.exec = AsyncMock(
            return_value=make_exec_mock(output="99999\n")
        )
        cmd_id = await runtime.session_execute("preview-8080", "python -m http.server 8080")
        assert cmd_id  # non-empty
        # Verify base64 encoding is in the exec command
        call_args = runtime._container.exec.call_args
        cmd = call_args[1].get("cmd", call_args[0][0] if call_args[0] else None)
        cmd_str = cmd[-1] if isinstance(cmd, list) else str(cmd)
        assert "base64" in cmd_str
        assert "L=setsid" in cmd_str and "nohup $L bash" in cmd_str

    @pytest.mark.asyncio
    async def test_session_command_logs_finished(self, runtime):
        """session_command_logs returns exit code when process finished."""
        # Single exec returns exit code, stdout, stderr separated by null bytes
        runtime._container.exec = AsyncMock(
            return_value=make_exec_mock(
                output="0\x00output data\n\x00error data\n", exit_code=0
            ),
        )
        result = await runtime.session_command_logs("preview-8080", "abc12345")
        assert result.exit_code == 0
        assert result.stdout == "output data\n"
        assert result.stderr == "error data\n"
        assert result.cmd_id == "abc12345"

    @pytest.mark.asyncio
    async def test_session_command_logs_running(self, runtime):
        """session_command_logs returns None exit_code when process still running."""
        # Exit file doesn't exist yet, so the exit segment is empty
        runtime._container.exec = AsyncMock(
            return_value=make_exec_mock(output="\x00\x00", exit_code=0),
        )
        result = await runtime.session_command_logs("preview-8080", "abc12345")
        assert result.exit_code is None

    @pytest.mark.asyncio
    async def test_session_command_logs_invalid_id(self, runtime):
        """session_command_logs rejects invalid command IDs."""
        with pytest.raises(ValueError, match="Invalid command_id"):
            await runtime.session_command_logs("preview-8080", "../etc/passwd")

    @pytest.mark.asyncio
    async def test_delete_missing_session_raises_not_found(self, runtime):
        """A stop tells "no such command" from a failed delete by this."""
        runtime._container.exec = AsyncMock(return_value=make_exec_mock(exit_code=3))
        with pytest.raises(FileNotFoundError):
            await runtime.delete_session("bg-0123456789ab")

    @pytest.mark.asyncio
    async def test_delete_that_did_not_finish_raises(self, runtime):
        """exec reports a timeout as -1, and the command may still be running."""
        runtime._container.exec = AsyncMock(return_value=make_exec_mock(exit_code=-1))
        with pytest.raises(RuntimeError, match="Could not delete session"):
            await runtime.delete_session("bg-0123456789ab")

    @pytest.mark.asyncio
    async def test_a_stop_before_the_pid_is_written_keeps_the_command_from_running(
        self, runtime, tmp_path
    ):
        """The launch returns before its wrapper writes the .pid, so a stop in
        that window finds no PID to kill; the wrapper must then not run."""
        sessions = tmp_path / "sessions"
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir()
        env = {**os.environ, "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}"}

        async def local_exec(command: str, timeout: int = 60) -> ExecResult:
            done = subprocess.run(
                ["bash", "-c", command.replace("/tmp/.sessions", str(sessions))],
                capture_output=True, text=True, env=env,
            )
            return ExecResult(stdout=done.stdout, stderr=done.stderr, exit_code=done.returncode)

        stop_scripts: list[str] = []

        async def record(command: str, timeout: int = 60) -> ExecResult:
            stop_scripts.append(command.replace("/tmp/.sessions", str(sessions)))
            return ExecResult(stdout="", stderr="", exit_code=0)

        runtime.exec = record
        await runtime.delete_session("bg-0123456789ab")

        # The wrapper starts through setsid, so a setsid on PATH runs the stop
        # after the launch returned and before the .pid is written.
        ran, launched = tmp_path / "ran", tmp_path / "launched"
        setsid = bin_dir / "setsid"
        setsid.write_text(
            f"#!/bin/bash\nbash -c {shlex.quote(stop_scripts[0])}\n\"$@\"\ntouch {launched}\n"
        )
        setsid.chmod(0o755)

        runtime.exec = local_exec
        await runtime.create_session("bg-0123456789ab")
        await runtime.session_execute("bg-0123456789ab", f"touch {ran}")
        for _ in range(100):
            if launched.exists():
                break
            await asyncio.sleep(0.05)

        assert launched.exists()
        assert not ran.exists()
        assert not list(sessions.glob("*/bg-0123456789ab"))

    @pytest.mark.asyncio
    async def test_delete_session_invalid_id(self, runtime):
        """delete_session rejects invalid session IDs."""
        with pytest.raises(ValueError, match="Invalid session_id"):
            await runtime.delete_session("../../etc")

    @pytest.mark.asyncio
    async def test_session_execute_invalid_id(self, runtime):
        """session_execute rejects invalid session IDs."""
        with pytest.raises(ValueError, match="Invalid session_id"):
            await runtime.session_execute("../evil", "echo hi")

    @pytest.mark.asyncio
    async def test_session_command_logs_invalid_session_id(self, runtime):
        """session_command_logs rejects invalid session IDs."""
        with pytest.raises(ValueError, match="Invalid session_id"):
            await runtime.session_command_logs("../evil", "abc12345")


def _stat_line(pid: int, start: int, pgrp: int = 0) -> str:
    """A /proc/<pid>/stat line whose start time (field 22) is ``start`` and
    group (field 5) ``pgrp``, behind a command name with the spaces and parens
    one may hold."""
    return f"{pid} (a) b (c) S 0 {pgrp} {' '.join(['0'] * 16)} {start} 0 0\n"


class TestDockerSessionsAcrossRestartsAndPidReuse:
    """The session scripts run in a local bash, with the session root and /proc
    moved into a temp dir, so a test sets which process each pid names. A real
    process in its own group stands in for whatever a pid names now, so a kill
    that reaches it shows."""

    SID = "bg-0123456789ab"

    @pytest.fixture
    def machine(self, tmp_path):
        sessions, proc = tmp_path / "sessions", tmp_path / "proc"
        proc.mkdir()

        async def local_exec(command: str, timeout: int = 60) -> ExecResult:
            command = command.replace("/tmp/.sessions", str(sessions))
            command = command.replace("/proc/", f"{proc}/")
            done = subprocess.run(["bash", "-c", command], capture_output=True, text=True)
            # The Docker exec stream carries stderr in stdout too.
            return ExecResult(
                stdout=done.stdout + done.stderr, stderr="", exit_code=done.returncode
            )

        def set_start(pid: int, start: int) -> None:
            (proc / str(pid)).mkdir(exist_ok=True)
            (proc / str(pid) / "stat").write_text(_stat_line(pid, start))

        def add_member(pgrp: int, environ: bytes) -> None:
            """A process in group ``pgrp`` with ``environ``, under a pid no
            test records."""
            member = proc / "424242"
            member.mkdir()
            (member / "stat").write_text(_stat_line(424242, 400, pgrp=pgrp))
            (member / "environ").write_bytes(environ)

        def record(run: int, pid: int, start: int) -> None:
            """A command whose wrapper wrote no exit code."""
            session = sessions / f"run-{run}" / self.SID
            session.mkdir(parents=True)
            (session / "c0ffee00.pid").write_text(f"{pid} {start}\n")

        runtime = DockerRuntime(
            make_mock_container(), runtime_id="docker-test", working_dir="/home/workspace"
        )
        runtime.exec = local_exec
        victim = subprocess.Popen(["sleep", "30"], start_new_session=True)
        yield SimpleNamespace(
            runtime=runtime,
            sessions=sessions,
            set_start=set_start,
            add_member=add_member,
            record=record,
            victim=victim,
        )
        victim.kill()
        victim.wait()

    @pytest.mark.asyncio
    async def test_a_restart_leaves_no_sessions_and_signals_nothing(self, machine):
        """A stop ends every process in the container, but the session files
        stay on its disk, and pids count up from 1 again, so the pid a killed
        command recorded soon names a new run's job."""
        runtime, victim = machine.runtime, machine.victim
        machine.set_start(1, 100)
        machine.record(100, victim.pid, 150)
        machine.set_start(1, 200)
        machine.set_start(victim.pid, 250)

        assert await runtime.list_sessions() == []
        assert await runtime.session_logs(self.SID) is None
        with pytest.raises(FileNotFoundError):
            await runtime.session_command_logs(self.SID, "c0ffee00")
        with pytest.raises(FileNotFoundError):
            await runtime.delete_session(self.SID)
        assert victim.poll() is None

        await runtime.create_session("bg-ba5eba11ba5e")
        assert sorted(p.name for p in machine.sessions.iterdir()) == ["run-200"]

    @pytest.mark.asyncio
    async def test_a_pid_that_names_another_process_reads_as_ended_and_is_not_signalled(
        self, machine
    ):
        """Within a run, a wrapper can die without writing its exit code (the
        OOM killer), and its pid can then be handed to another process."""
        runtime, victim = machine.runtime, machine.victim
        machine.set_start(1, 200)
        machine.record(200, victim.pid, 250)
        machine.set_start(victim.pid, 300)

        assert await runtime.list_sessions() == [SessionState(self.SID, running=False)]
        assert (await runtime.session_logs(self.SID)).exit_code == 137
        assert (await runtime.session_command_logs(self.SID, "c0ffee00")).exit_code == 137
        await runtime.delete_session(self.SID)
        assert victim.poll() is None

    @pytest.mark.asyncio
    async def test_a_live_wrapper_reads_as_running_and_its_group_is_stopped(self, machine):
        runtime, victim = machine.runtime, machine.victim
        machine.set_start(1, 200)
        machine.record(200, victim.pid, 300)
        machine.set_start(victim.pid, 300)

        assert await runtime.list_sessions() == [SessionState(self.SID, running=True)]
        assert (await runtime.session_logs(self.SID)).exit_code is None
        await runtime.delete_session(self.SID)
        assert victim.wait(timeout=5) is not None

    @pytest.mark.asyncio
    async def test_a_finished_commands_leftovers_go_with_its_session(self, machine):
        """With the wrapper gone, a group by its id whose member carries the
        command's mark holds what the command left running."""
        runtime, victim = machine.runtime, machine.victim
        machine.set_start(1, 200)
        machine.record(200, victim.pid, 300)
        machine.add_member(
            victim.pid, f"PATH=/bin\0LANGALPHA_EXEC={victim.pid}-300\0".encode()
        )

        await runtime.delete_session(self.SID)
        assert victim.wait(timeout=5) is not None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("mark", ["", "LANGALPHA_EXEC={pid}-299\0"])
    async def test_a_group_that_took_a_finished_commands_id_is_not_signalled(
        self, machine, mark
    ):
        """Once the command's group emptied, its id could go to someone else's:
        a group by that id carrying no mark, or another command's, is not its."""
        runtime, victim = machine.runtime, machine.victim
        machine.set_start(1, 200)
        machine.record(200, victim.pid, 300)
        machine.add_member(
            victim.pid, f"PATH=/bin\0{mark.format(pid=victim.pid)}".encode()
        )

        await runtime.delete_session(self.SID)
        assert victim.poll() is None


# ---------------------------------------------------------------------------
# DockerProvider — container creation with proxy ports and Init
# ---------------------------------------------------------------------------


class TestDockerProviderPreviewConfig:
    @pytest.mark.asyncio
    async def test_create_removes_a_container_when_post_start_inspection_fails(self):
        config = DockerConfig()
        provider = DockerProvider(config, working_dir="/home/workspace")

        mock_container = make_mock_container()
        mock_container.show.side_effect = RuntimeError("inspect unavailable")
        mock_client = MagicMock()
        mock_client.containers = MagicMock()
        mock_client.containers.create = AsyncMock(return_value=mock_container)
        mock_client.images = MagicMock()
        mock_client.images.inspect = AsyncMock()
        provider._client = mock_client

        with pytest.raises(RuntimeError, match="inspect unavailable"):
            await provider.create()

        mock_container.start.assert_awaited_once()
        mock_container.delete.assert_awaited_once_with(force=True)

    @pytest.mark.asyncio
    async def test_a_host_without_fuse_runs_the_sandbox_without_the_mount(self):
        provider = DockerProvider(DockerConfig(), working_dir="/home/workspace")
        refused = make_mock_container()
        refused.start.side_effect = RuntimeError(
            'error gathering device information while adding custom device "/dev/fuse"'
        )
        started = make_mock_container()
        sent: list[dict] = []

        async def create(*, config, name):
            sent.append(dict(config["HostConfig"]))
            return refused if len(sent) == 1 else started

        mock_client = MagicMock()
        mock_client.containers.create = AsyncMock(side_effect=create)
        mock_client.images.inspect = AsyncMock()
        provider._client = mock_client

        await provider.create()

        fuse = {"Devices", "CapAdd"}
        assert fuse <= set(sent[0])
        assert not fuse & set(sent[1])
        assert sent[0]["SecurityOpt"] == ["no-new-privileges:true", "apparmor=unconfined"]
        # Unconfined only for the mount; the rest holds without it.
        assert sent[1]["SecurityOpt"] == ["no-new-privileges:true"]
        assert sent[1]["PidsLimit"] == sent[0]["PidsLimit"] > 0
        refused.delete.assert_awaited_once_with(force=True)
        started.start.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_create_publishes_proxy_ports_with_dynamic_host_ports(self):
        """Container creation uses dynamic host ports (HostPort: '') for proxy ports."""
        config = DockerConfig(preview_proxy_ports="13000-13002")
        provider = DockerProvider(config, working_dir="/home/workspace")

        mock_container = make_mock_container()
        mock_client = MagicMock()
        mock_client.containers = MagicMock()
        mock_client.containers.create = AsyncMock(return_value=mock_container)
        mock_client.images = MagicMock()
        mock_client.images.inspect = AsyncMock()
        provider._client = mock_client

        await provider.create()

        create_call = mock_client.containers.create.call_args
        container_config = create_call[1]["config"]
        host_config = container_config["HostConfig"]

        assert "PortBindings" in host_config
        assert "13000/tcp" in host_config["PortBindings"]
        # Dynamic host ports (empty string = Docker picks), on loopback only,
        # so neither the machine's network nor a container through the
        # host's gateway reaches a sandbox's dev server.
        loopback = [{"HostIp": "127.0.0.1", "HostPort": ""}]
        assert host_config["PortBindings"]["13000/tcp"] == loopback
        assert host_config["PortBindings"]["13001/tcp"] == loopback
        assert host_config["PortBindings"]["13002/tcp"] == loopback

        assert "ExposedPorts" in container_config
        assert "13000/tcp" in container_config["ExposedPorts"]

    @pytest.mark.asyncio
    async def test_create_includes_init(self):
        """Container creation includes Init: True for zombie reaping."""
        config = DockerConfig()
        provider = DockerProvider(config, working_dir="/home/workspace")

        mock_container = make_mock_container()
        mock_client = MagicMock()
        mock_client.containers = MagicMock()
        mock_client.containers.create = AsyncMock(return_value=mock_container)
        mock_client.images = MagicMock()
        mock_client.images.inspect = AsyncMock()
        provider._client = mock_client

        await provider.create()

        create_call = mock_client.containers.create.call_args
        host_config = create_call[1]["config"]["HostConfig"]
        assert host_config.get("Init") is True

    @pytest.mark.asyncio
    async def test_create_passes_proxy_ports_to_runtime(self):
        """Runtime receives proxy_ports from provider config."""
        config = DockerConfig(preview_proxy_ports="13000-13002")
        provider = DockerProvider(config, working_dir="/home/workspace")

        mock_container = make_mock_container()
        mock_client = MagicMock()
        mock_client.containers = MagicMock()
        mock_client.containers.create = AsyncMock(return_value=mock_container)
        mock_client.images = MagicMock()
        mock_client.images.inspect = AsyncMock()
        provider._client = mock_client

        runtime = await provider.create()
        assert runtime._proxy_ports == [13000, 13001, 13002]

    @pytest.mark.asyncio
    async def test_create_passes_preview_base_url(self):
        """Runtime receives preview_base_url from provider config."""
        config = DockerConfig(preview_base_url="http://10.0.0.1")
        provider = DockerProvider(config, working_dir="/home/workspace")

        mock_container = make_mock_container()
        mock_client = MagicMock()
        mock_client.containers = MagicMock()
        mock_client.containers.create = AsyncMock(return_value=mock_container)
        mock_client.images = MagicMock()
        mock_client.images.inspect = AsyncMock()
        provider._client = mock_client

        runtime = await provider.create()
        assert runtime._preview_base_url == "http://10.0.0.1"

    @pytest.mark.asyncio
    async def test_get_passes_proxy_ports(self):
        """get() passes proxy_ports from provider config to runtime."""
        config = DockerConfig(preview_proxy_ports="13000-13004")
        provider = DockerProvider(config, working_dir="/home/workspace")

        mock_container = make_mock_container()
        mock_client = MagicMock()
        mock_client.containers = MagicMock()
        mock_client.containers.get = AsyncMock(return_value=mock_container)
        provider._client = mock_client

        runtime = await provider.get("docker-abc123")
        assert runtime._proxy_ports == [13000, 13001, 13002, 13003, 13004]
        assert runtime._preview_base_url is None

    @pytest.mark.asyncio
    async def test_create_reads_dynamic_host_ports(self):
        """create() reads actual host port mappings from container inspect."""
        config = DockerConfig(preview_proxy_ports="13000-13001")
        provider = DockerProvider(config, working_dir="/home/workspace")

        mock_container = make_mock_container()
        # After start, show() returns port mappings with dynamic host ports
        mock_container.show = AsyncMock(return_value={
            "State": {"Status": "running"},
            "NetworkSettings": {
                "Ports": {
                    "13000/tcp": [{"HostIp": "0.0.0.0", "HostPort": "49152"}],
                    "13001/tcp": [{"HostIp": "0.0.0.0", "HostPort": "49153"}],
                }
            },
        })
        mock_client = MagicMock()
        mock_client.containers = MagicMock()
        mock_client.containers.create = AsyncMock(return_value=mock_container)
        mock_client.images = MagicMock()
        mock_client.images.inspect = AsyncMock()
        provider._client = mock_client

        runtime = await provider.create()
        assert runtime._host_port_map == {13000: 49152, 13001: 49153}

    @pytest.mark.asyncio
    async def test_preview_url_uses_dynamic_host_port(self):
        """Preview URL uses the host port, not the container port."""
        container = make_mock_container()
        runtime = DockerRuntime(
            container,
            runtime_id="docker-test",
            working_dir="/home/workspace",
            proxy_ports=[13000, 13001],
            host_port_map={13000: 49152, 13001: 49153},
        )
        runtime._container.exec = AsyncMock(side_effect=Forwarders().exec)
        info = await runtime.get_preview_url(8080)
        assert info.url == "http://localhost:49152"

    @pytest.mark.asyncio
    async def test_get_reads_dynamic_host_ports(self):
        """get() reads host port mappings from running container inspect."""
        config = DockerConfig(preview_proxy_ports="13000-13001")
        provider = DockerProvider(config, working_dir="/home/workspace")

        mock_container = make_mock_container()
        mock_container.show = AsyncMock(return_value={
            "State": {"Status": "running"},
            "Mounts": [],
            "NetworkSettings": {
                "Ports": {
                    "13000/tcp": [{"HostIp": "0.0.0.0", "HostPort": "49200"}],
                    "13001/tcp": [{"HostIp": "0.0.0.0", "HostPort": "49201"}],
                }
            },
        })
        mock_client = MagicMock()
        mock_client.containers = MagicMock()
        mock_client.containers.get = AsyncMock(return_value=mock_container)
        provider._client = mock_client

        runtime = await provider.get("docker-abc123")
        assert runtime._host_port_map == {13000: 49200, 13001: 49201}


# ---------------------------------------------------------------------------
# DockerProvider, resource tiers
# ---------------------------------------------------------------------------

_GIB = 1024**3


def _make_tier_client(
    *,
    applied_host_config: dict | None = None,
    create_error: Exception | None = None,
) -> tuple[MagicMock, MagicMock]:
    """A client whose inspect echoes the HostConfig it was asked to create with.

    That echo is what the elevated-tier check reads, so overriding it is how a
    daemon that drops a limit is simulated.
    """
    container = make_mock_container()
    client = MagicMock()
    client.images = MagicMock()
    client.images.inspect = AsyncMock()
    client.containers = MagicMock()

    async def _create(*, config, name):
        if create_error is not None:
            raise create_error
        applied = (
            applied_host_config
            if applied_host_config is not None
            else config["HostConfig"]
        )
        container.show = AsyncMock(
            return_value={
                "State": {"Status": "running"},
                "HostConfig": dict(applied),
                "NetworkSettings": {"Ports": {}},
            }
        )
        return container

    client.containers.create = AsyncMock(side_effect=_create)
    return client, container


def _created_host_config(client: MagicMock) -> dict:
    return client.containers.create.call_args.kwargs["config"]["HostConfig"]


def _created_env(client: MagicMock) -> dict[str, str]:
    env = client.containers.create.call_args.kwargs["config"].get("Env", [])
    return dict(entry.split("=", 1) for entry in env)


class TestDockerProviderResourceTiers:
    @pytest.mark.asyncio
    async def test_default_tier_keeps_the_configured_size(self):
        """tier=None sizes at the operator's own memory_limit/cpu_count."""
        provider = DockerProvider(
            DockerConfig(memory_limit="4g", cpu_count=2.0),
            working_dir="/home/workspace",
        )
        client, _ = _make_tier_client()
        provider._client = client

        await provider.create()

        host_config = _created_host_config(client)
        assert host_config["Memory"] == 4 * _GIB
        assert host_config["NanoCpus"] == 2_000_000_000

    @pytest.mark.asyncio
    async def test_elevated_tier_raises_cpu_and_memory(self):
        provider = DockerProvider(
            DockerConfig(memory_limit="1g", cpu_count=1.0),
            working_dir="/home/workspace",
        )
        client, _ = _make_tier_client()
        provider._client = client

        await provider.create(tier="max")

        host_config = _created_host_config(client)
        assert host_config["Memory"] == 8 * _GIB
        assert host_config["NanoCpus"] == 2_000_000_000

    @pytest.mark.asyncio
    async def test_performance_tier_sizes_from_the_preset(self):
        provider = DockerProvider(
            DockerConfig(memory_limit="1g", cpu_count=1.0),
            working_dir="/home/workspace",
        )
        client, _ = _make_tier_client()
        provider._client = client

        await provider.create(tier="performance")

        host_config = _created_host_config(client)
        assert host_config["Memory"] == 4 * _GIB
        assert host_config["NanoCpus"] == 2_000_000_000

    @pytest.mark.asyncio
    async def test_tier_never_shrinks_below_the_configured_size(self):
        """A bigger box stays bigger: the config is a floor, not a default."""
        provider = DockerProvider(
            DockerConfig(memory_limit="16g", cpu_count=8.0),
            working_dir="/home/workspace",
        )
        client, _ = _make_tier_client()
        provider._client = client

        await provider.create(tier="performance")

        host_config = _created_host_config(client)
        assert host_config["Memory"] == 16 * _GIB
        assert host_config["NanoCpus"] == 8_000_000_000

    @pytest.mark.asyncio
    async def test_unknown_tier_falls_back_to_the_configured_size(self):
        """A tier dropped from config must not lock its workspace out."""
        provider = DockerProvider(
            DockerConfig(memory_limit="4g", cpu_count=2.0),
            working_dir="/home/workspace",
        )
        client, _ = _make_tier_client()
        provider._client = client

        await provider.create(tier="retired-tier")

        host_config = _created_host_config(client)
        assert host_config["Memory"] == 4 * _GIB
        assert host_config["NanoCpus"] == 2_000_000_000

    @pytest.mark.asyncio
    async def test_custom_tier_preset_is_honoured(self):
        provider = DockerProvider(
            DockerConfig(
                memory_limit="1g",
                cpu_count=1.0,
                resource_tiers={
                    "standard": ResourceTier(cpu=1, memory=1, disk=3),
                    "wide": ResourceTier(cpu=3, memory=6, disk=8),
                },
            ),
            working_dir="/home/workspace",
        )
        client, _ = _make_tier_client()
        provider._client = client

        await provider.create(tier="wide")

        host_config = _created_host_config(client)
        assert host_config["Memory"] == 6 * _GIB
        assert host_config["NanoCpus"] == 3_000_000_000

    @pytest.mark.asyncio
    async def test_a_tier_larger_than_other_providers_build_is_honoured(self):
        """The host is Docker's only ceiling, and the daemon refuses past it."""
        provider = DockerProvider(
            DockerConfig(
                memory_limit="1g",
                cpu_count=1.0,
                resource_tiers={
                    "standard": ResourceTier(cpu=1, memory=1, disk=3),
                    "huge": ResourceTier(cpu=16, memory=32, disk=100),
                },
            ),
            working_dir="/home/workspace",
        )
        client, _ = _make_tier_client()
        provider._client = client

        await provider.create(tier="huge")

        host_config = _created_host_config(client)
        assert host_config["NanoCpus"] == 16 * 1_000_000_000
        assert host_config["Memory"] == 32 * _GIB


class TestDockerProviderTierDisk:
    @pytest.mark.asyncio
    async def test_disk_is_applied_when_the_driver_supports_quotas(self):
        provider = DockerProvider(
            DockerConfig(memory_limit="1g", cpu_count=1.0, storage_quota_enabled=True),
            working_dir="/home/workspace",
        )
        client, _ = _make_tier_client()
        provider._client = client

        await provider.create(tier="max")

        assert _created_host_config(client)["StorageOpt"] == {"size": "10G"}

    @pytest.mark.asyncio
    async def test_disk_is_skipped_when_not_configured(self):
        provider = DockerProvider(
            DockerConfig(memory_limit="1g", cpu_count=1.0),
            working_dir="/home/workspace",
        )
        client, _ = _make_tier_client()
        provider._client = client

        await provider.create(tier="max")

        assert "StorageOpt" not in _created_host_config(client)

    @pytest.mark.asyncio
    async def test_disk_notice_is_logged_once_per_provider(self):
        provider = DockerProvider(
            DockerConfig(memory_limit="1g", cpu_count=1.0),
            working_dir="/home/workspace",
        )
        client, _ = _make_tier_client()
        provider._client = client

        with patch.object(docker_provider.logger, "info") as mock_info:
            await provider.create(tier="max")
            await provider.create(tier="max")

        notices = [
            call
            for call in mock_info.call_args_list
            if "storage_quota_enabled" in call.args[0]
        ]
        assert len(notices) == 1


class TestDockerProviderTierFailsLoudly:
    @pytest.mark.asyncio
    async def test_daemon_rejecting_the_limits_raises(self):
        provider = DockerProvider(
            DockerConfig(memory_limit="1g", cpu_count=1.0),
            working_dir="/home/workspace",
        )
        client, _ = _make_tier_client(
            create_error=Exception("invalid argument: NanoCpus not supported")
        )
        provider._client = client

        with pytest.raises(RuntimeError, match="refusing to create a base-sized"):
            await provider.create(tier="max")

    @pytest.mark.asyncio
    async def test_default_tier_create_failure_is_not_relabelled(self):
        """Only an elevated tier turns a create failure into a sizing error."""
        provider = DockerProvider(
            DockerConfig(memory_limit="1g", cpu_count=1.0),
            working_dir="/home/workspace",
        )
        boom = ValueError("name already in use")
        client, _ = _make_tier_client(create_error=boom)
        provider._client = client

        with pytest.raises(ValueError, match="name already in use"):
            await provider.create()

    @pytest.mark.asyncio
    async def test_silently_dropped_limits_raise_and_remove_the_container(self):
        """A daemon that warns instead of failing must not leave a host-sized box."""
        provider = DockerProvider(
            DockerConfig(memory_limit="1g", cpu_count=1.0),
            working_dir="/home/workspace",
        )
        client, container = _make_tier_client(
            applied_host_config={"Memory": 0, "NanoCpus": 0}
        )
        provider._client = client

        with pytest.raises(RuntimeError, match="refusing to run an elevated tier"):
            await provider.create(tier="max")

        container.delete.assert_awaited_once_with(force=True)

    @pytest.mark.asyncio
    async def test_cpu_quota_readback_counts_as_applied(self):
        """NanoCpus and CpuQuota/CpuPeriod are the same limit written two ways."""
        provider = DockerProvider(
            DockerConfig(memory_limit="1g", cpu_count=1.0),
            working_dir="/home/workspace",
        )
        client, container = _make_tier_client(
            applied_host_config={
                "Memory": 8 * _GIB,
                "CpuQuota": 200_000,
                "CpuPeriod": 100_000,
            }
        )
        provider._client = client

        runtime = await provider.create(tier="max")

        assert runtime.id.startswith("docker-")
        container.delete.assert_not_called()

    @pytest.mark.asyncio
    async def test_default_tier_is_not_verified(self):
        """The default tier keeps today's best-effort sizing, not a hard gate."""
        provider = DockerProvider(
            DockerConfig(memory_limit="1g", cpu_count=1.0),
            working_dir="/home/workspace",
        )
        client, container = _make_tier_client(applied_host_config={})
        provider._client = client

        await provider.create()

        container.delete.assert_not_called()


class TestDockerProviderThreadPools:
    @pytest.mark.asyncio
    async def test_thread_pools_match_the_tier_vcpus(self):
        provider = DockerProvider(
            DockerConfig(memory_limit="1g", cpu_count=1.0),
            working_dir="/home/workspace",
        )
        client, _ = _make_tier_client()
        provider._client = client

        await provider.create(tier="max")

        env = _created_env(client)
        assert env["OMP_NUM_THREADS"] == "2"
        assert env["OPENBLAS_NUM_THREADS"] == "2"
        assert env["MKL_NUM_THREADS"] == "2"

    @pytest.mark.asyncio
    async def test_thread_pools_follow_the_applied_size_not_the_preset(self):
        """The floor won, so the pools track the floor rather than the tier."""
        provider = DockerProvider(
            DockerConfig(memory_limit="16g", cpu_count=8.0),
            working_dir="/home/workspace",
        )
        client, _ = _make_tier_client()
        provider._client = client

        await provider.create(tier="performance")

        assert _created_env(client)["OMP_NUM_THREADS"] == "8"

    @pytest.mark.asyncio
    async def test_fractional_cpu_still_gets_one_thread(self):
        provider = DockerProvider(
            DockerConfig(memory_limit="1g", cpu_count=0.5),
            working_dir="/home/workspace",
        )
        client, _ = _make_tier_client()
        provider._client = client

        await provider.create()

        assert _created_env(client)["OMP_NUM_THREADS"] == "1"

    @pytest.mark.asyncio
    async def test_caller_env_wins_over_the_thread_defaults(self):
        provider = DockerProvider(
            DockerConfig(memory_limit="1g", cpu_count=4.0),
            working_dir="/home/workspace",
        )
        client, _ = _make_tier_client()
        provider._client = client

        await provider.create(env_vars={"OMP_NUM_THREADS": "1", "MY_VAR": "v"})

        env = _created_env(client)
        assert env["OMP_NUM_THREADS"] == "1"
        assert env["MKL_NUM_THREADS"] == "4"
        assert env["MY_VAR"] == "v"


class TestReconnectResourceRepair:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("quota", [False, True])
    async def test_repairs_only_smaller_limits_and_rechecks(self, quota):
        host = {"Memory": 2 * 1024**3, "MemorySwap": 4 * 1024**3}
        host.update({"CpuQuota": 100000, "CpuPeriod": 100000} if quota else {"NanoCpus": 1_000_000_000})
        container = SimpleNamespace(show=AsyncMock(side_effect=[
            {"Id": "existing", "HostConfig": host},
            {"HostConfig": {"NanoCpus": 2_000_000_000, "Memory": 8 * 1024**3}},
        ]), delete=AsyncMock())
        provider = DockerProvider(DockerConfig(cpu_count=1.0))
        client = SimpleNamespace(_query_json=AsyncMock())
        provider._client = client
        runtime = SimpleNamespace(_container=container, id="existing")
        await provider.prepare_reconnect(runtime, tier="max")
        changes = client._query_json.await_args.kwargs["data"]
        assert changes == {
            ("CpuQuota" if quota else "NanoCpus"): (200000 if quota else 2_000_000_000),
            "Memory": 8 * 1024**3, "MemorySwap": 8 * 1024**3,
        }
        assert container.show.await_count == 2
        container.delete.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("cpu,memory", [(8_000_000_000, 16 * 1024**3), (0, 0)])
    async def test_preserves_larger_and_unlimited_resources(self, cpu, memory):
        provider = DockerProvider(DockerConfig())
        provider._client = SimpleNamespace(_query_json=AsyncMock())
        runtime = SimpleNamespace(_container=SimpleNamespace(show=AsyncMock(return_value={
            "HostConfig": {"NanoCpus": cpu, "Memory": memory}
        })))
        await provider.prepare_reconnect(runtime, tier="max")
        provider._client._query_json.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failure", ["refused", "ignored", "dropped"])
    async def test_failed_repair_never_deletes_container(self, failure):
        before = {"Id": "existing", "HostConfig": {"NanoCpus": 2_000_000_000, "Memory": 4 * 1024**3}}
        after = {"HostConfig": {}} if failure == "dropped" else before
        container = SimpleNamespace(show=AsyncMock(side_effect=[before, after]), delete=AsyncMock())
        provider = DockerProvider(DockerConfig())
        provider._client = SimpleNamespace(_query_json=AsyncMock(
            side_effect=RuntimeError("refused") if failure == "refused" else None
        ))
        with pytest.raises(RuntimeError):
            await provider.prepare_reconnect(SimpleNamespace(_container=container, id="existing"), tier="max")
        container.delete.assert_not_awaited()


class TestAnExecThatReturnsEarlyEndsItsCommand:
    """A call that returns before its command ended (cut at the cap, timed
    out, cancelled) ends the command's whole process group first."""

    PID = 4242

    @staticmethod
    def _message(stream: int, data: bytes) -> MagicMock:
        msg = MagicMock()
        msg.stream = stream
        msg.data = data
        return msg

    def _runtime(self, chunks: list[bytes], *, hangs: bool, running: bool):
        """A container whose first exec writes the pid line and *chunks*,
        then ends or hangs; any later exec is a kill, recorded in ``kills``."""
        container = make_mock_container()
        kills: list[str] = []
        messages = [self._message(2, f"{PID_MARK} {self.PID}\n".encode())]
        messages += [self._message(1, c) for c in chunks]

        async def read_out():
            if messages:
                return messages.pop(0)
            if hangs:
                await asyncio.Event().wait()
            return None

        main = make_exec_mock()
        main.start.return_value.__aenter__.return_value.read_out = AsyncMock(side_effect=read_out)
        main.inspect = AsyncMock(return_value={"Running": running, "ExitCode": 0})
        calls = []

        async def exec_(**kwargs):
            calls.append(kwargs)
            if len(calls) == 1:
                return main
            kills.append(kwargs["cmd"][-1])
            return make_exec_mock()

        container.exec = AsyncMock(side_effect=exec_)
        runtime = DockerRuntime(container, runtime_id="docker-x", working_dir="/home/workspace")
        return runtime, kills

    @pytest.mark.asyncio
    async def test_the_cap_ends_the_group_once(self):
        runtime, kills = self._runtime([b"x" * 100], hangs=True, running=True)
        result = await runtime._exec("yes", 5, cap=10)
        assert result.stdout_truncated
        assert result.stdout.startswith("x" * 10)
        assert PID_MARK not in result.stdout
        assert kills == [f"kill -KILL -- -{self.PID}"]

    @pytest.mark.asyncio
    async def test_a_timeout_ends_the_group_once(self):
        runtime, kills = self._runtime([b"partial"], hangs=True, running=True)
        result = await runtime.exec("sleep 99", timeout=0.1)
        assert (result.exit_code, result.stderr) == (-1, "timeout")
        assert kills == [f"kill -KILL -- -{self.PID}"]

    @pytest.mark.asyncio
    async def test_a_cancelled_call_ends_the_group_once(self):
        runtime, kills = self._runtime([b"partial"], hangs=True, running=True)
        task = asyncio.ensure_future(runtime.exec("sleep 99", timeout=30))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert kills == [f"kill -KILL -- -{self.PID}"]

    @pytest.mark.asyncio
    async def test_a_command_that_ended_is_not_killed(self):
        runtime, kills = self._runtime([b"done\n"], hangs=False, running=False)
        result = await runtime.exec("echo done")
        assert (result.stdout, result.exit_code) == ("done\n", 0)
        assert kills == []

    @pytest.mark.asyncio
    async def test_a_kill_that_fails_changes_nothing_the_caller_sees(self):
        runtime, kills = self._runtime([b"partial"], hangs=True, running=True)
        first = runtime._container.exec.side_effect

        async def failing(**kwargs):
            if kwargs["cmd"][-1].startswith("kill"):
                raise aiohttp.ClientError("daemon gone")
            return await first(**kwargs)

        runtime._container.exec.side_effect = failing
        result = await runtime.exec("sleep 99", timeout=0.1)
        assert result.stderr == "timeout"


class TestPublishAddressWarning:
    """Previews published on loopback reach no other machine; a server that
    serves other machines is told which setting changes that."""

    @staticmethod
    def _warnings(config: DockerConfig, monkeypatch, *, many_users: bool) -> list[dict]:
        from structlog.testing import capture_logs

        monkeypatch.setattr(docker_provider, "multi_user", lambda: many_users)
        monkeypatch.setattr(docker_provider, "_LOOPBACK_PREVIEWS_TOLD", set())
        with capture_logs() as logs:
            DockerProvider(config, working_dir="/home/workspace")
            # A provider is built for every sandbox: the second says nothing.
            DockerProvider(config, working_dir="/home/workspace")
        return [e for e in logs if e["log_level"] == "warning"]

    def test_a_multi_user_server_on_loopback_is_told(self, monkeypatch):
        warned = self._warnings(DockerConfig(), monkeypatch, many_users=True)
        assert len(warned) == 1
        assert "docker.publish_address" in warned[0]["event"]

    def test_a_preview_url_on_another_host_is_told(self, monkeypatch):
        config = DockerConfig(preview_base_url="https://previews.example.com")
        warned = self._warnings(config, monkeypatch, many_users=False)
        assert len(warned) == 1
        assert "docker.publish_address" in warned[0]["event"]

    @pytest.mark.parametrize(
        "config",
        [
            DockerConfig(),
            DockerConfig(preview_base_url="http://localhost:8000"),
            DockerConfig(publish_address="0.0.0.0", preview_base_url="https://p.example.com"),
        ],
        ids=["plain local", "loopback url", "published for others"],
    )
    def test_a_plain_local_setup_is_not(self, config, monkeypatch):
        assert self._warnings(config, monkeypatch, many_users=False) == []
