"""The host folder a Docker sandbox in dev_mode shares with the server.

dev_mode reads and writes a folder the sandbox writes too: the server never
follows a link the sandbox made out of that folder, and runs dev_mode only
where one person uses the server.
"""

from __future__ import annotations

import asyncio
import os

import pytest

from harness.config.core import DockerConfig
from harness.core.sandbox.providers import docker as docker_provider
from harness.core.sandbox.providers._docker_host_files import _host_open
from harness.core.sandbox.providers.docker import (
    DockerDevModeNotAllowed,
    DockerProvider,
    DockerRuntime,
)
from tests.unit.core.sandbox.docker_fakes import make_mock_container


@pytest.fixture
def folder(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    return work


@pytest.fixture
def runtime(folder):
    return DockerRuntime(
        make_mock_container(),
        runtime_id="docker-dev",
        working_dir="/home/workspace",
        dev_mode=True,
        host_work_dir=str(folder),
    )


class TestDockerHostFolderContainment:
    @pytest.mark.asyncio
    async def test_a_link_out_of_the_folder_is_not_read(self, runtime, folder, tmp_path):
        secret = tmp_path / "server-env"
        secret.write_bytes(b"KEY=secret")
        (folder / "x").symlink_to(secret)

        with pytest.raises(PermissionError):
            await runtime.download_file("/home/workspace/x")
        with pytest.raises(PermissionError):
            async for _ in runtime.download_file_stream("/home/workspace/x"):
                pass

    @pytest.mark.asyncio
    async def test_a_link_out_of_the_folder_is_not_written(self, runtime, folder, tmp_path):
        code = tmp_path / "app.py"
        code.write_text("original")
        (folder / "app.py").symlink_to(code)
        (folder / "src").symlink_to(tmp_path)

        with pytest.raises(PermissionError):
            await runtime.upload_file(b"payload", "/home/workspace/app.py")
        with pytest.raises(PermissionError):
            await runtime.upload_file(b"payload", "/home/workspace/src/app.py")
        assert code.read_text() == "original"

    @pytest.mark.asyncio
    async def test_dotdot_does_not_leave_the_folder(self, runtime, tmp_path):
        (tmp_path / "outside").write_bytes(b"no")
        with pytest.raises(PermissionError):
            await runtime.download_file("/home/workspace/../outside")

    @pytest.mark.asyncio
    async def test_a_link_inside_the_folder_still_reads(self, runtime, folder):
        (folder / "data.csv").write_bytes(b"a,b")
        (folder / "latest.csv").symlink_to("data.csv")
        assert await runtime.download_file("/home/workspace/latest.csv") == b"a,b"

    @pytest.mark.asyncio
    async def test_an_empty_host_file_reads_as_empty(self, runtime, folder):
        (folder / "empty.txt").write_bytes(b"")

        assert await runtime.download_file("/home/workspace/empty.txt") == b""

    @pytest.mark.asyncio
    async def test_a_fifo_is_refused_rather_than_read_forever(self, runtime, folder):
        os.mkfifo(folder / "pipe")
        with pytest.raises(PermissionError):
            await asyncio.wait_for(runtime.download_file("/home/workspace/pipe"), 5)

    def test_a_link_swapped_in_after_the_check_is_not_followed(
        self, runtime, folder, tmp_path, monkeypatch
    ):
        """Resolved before the open, then opened component by component
        without following a link: a folder the sandbox replaces by a link in
        between fails the open."""
        (folder / "sub").mkdir()
        (tmp_path / "elsewhere").mkdir()
        (tmp_path / "elsewhere" / "f").write_bytes(b"outside")
        real_realpath = os.path.realpath

        def swap_then_resolve(path, *args, **kwargs):
            resolved = real_realpath(path, *args, **kwargs)
            if path.endswith("sub/f") and (folder / "sub").is_dir():
                (folder / "sub").rmdir()
                (folder / "sub").symlink_to(tmp_path / "elsewhere")
            return resolved

        monkeypatch.setattr(docker_provider.os.path, "realpath", swap_then_resolve)
        with pytest.raises(PermissionError):
            _host_open(str(folder), "/home/workspace", "/home/workspace/sub/f", os.O_RDONLY)


@pytest.mark.parametrize("host_mode", ["platform", "hosted", ""])
def test_dev_mode_is_refused_on_a_server_of_many_users(monkeypatch, host_mode):
    import src.config.settings as settings

    monkeypatch.setattr(settings, "HOST_MODE", host_mode)
    with pytest.raises(DockerDevModeNotAllowed):
        DockerProvider(
            DockerConfig(dev_mode=True, host_work_dir="/tmp/x"),
            working_dir="/home/workspace",
        )
    # Without dev_mode the provider runs there.
    DockerProvider(DockerConfig(), working_dir="/home/workspace")


def _guard_lines(logs, guard):
    return [e for e in logs if e["event"].startswith(f"[guard:{guard}]")]


@pytest.fixture
def fresh_refusals(monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})


@pytest.mark.usefixtures("fresh_refusals")
class TestRefusalsAreGuardLines:
    @pytest.mark.asyncio
    async def test_a_link_out_of_the_folder(self, runtime, folder, tmp_path):
        from structlog.testing import capture_logs

        (tmp_path / "server-env").write_bytes(b"KEY=secret")
        (folder / "x").symlink_to(tmp_path / "server-env")
        with capture_logs() as logs, pytest.raises(PermissionError):
            await runtime.download_file("/home/workspace/x")
        (line,) = _guard_lines(logs, "sandbox.host_file")
        assert line["log_level"] == "warning"
        assert "/home/workspace/x" in line["event"]
        assert "outside" in line["event"]

    @pytest.mark.asyncio
    async def test_a_fifo(self, runtime, folder):
        from structlog.testing import capture_logs

        os.mkfifo(folder / "pipe")
        with capture_logs() as logs, pytest.raises(PermissionError):
            await asyncio.wait_for(runtime.download_file("/home/workspace/pipe"), 5)
        (line,) = _guard_lines(logs, "sandbox.host_file")
        assert "not a regular file" in line["event"]

    def test_a_link_swapped_in(self, folder, tmp_path, monkeypatch):
        from structlog.testing import capture_logs

        (folder / "sub").mkdir()
        (tmp_path / "elsewhere").mkdir()
        (tmp_path / "elsewhere" / "f").write_bytes(b"outside")
        real_realpath = os.path.realpath

        def swap_then_resolve(path, *args, **kwargs):
            resolved = real_realpath(path, *args, **kwargs)
            if path.endswith("sub/f") and (folder / "sub").is_dir():
                (folder / "sub").rmdir()
                (folder / "sub").symlink_to(tmp_path / "elsewhere")
            return resolved

        monkeypatch.setattr(docker_provider.os.path, "realpath", swap_then_resolve)
        with capture_logs() as logs, pytest.raises(PermissionError):
            _host_open(str(folder), "/home/workspace", "/home/workspace/sub/f", os.O_RDONLY)
        (line,) = _guard_lines(logs, "sandbox.host_file")
        assert "changed into a link" in line["event"]

    def test_dev_mode_on_a_server_of_many_users(self, monkeypatch):
        from structlog.testing import capture_logs

        import src.config.settings as settings

        monkeypatch.setattr(settings, "HOST_MODE", "platform")
        with capture_logs() as logs, pytest.raises(DockerDevModeNotAllowed):
            DockerProvider(
                DockerConfig(dev_mode=True, host_work_dir="/tmp/x"),
                working_dir="/home/workspace",
            )
        (line,) = _guard_lines(logs, "sandbox.dev_mode")
        assert "docker.dev_mode" in line["event"]
        assert "HOST_MODE=oss" in line["event"]

    def test_previews_left_on_loopback_on_a_server_of_many_users(self, monkeypatch):
        from structlog.testing import capture_logs

        import src.config.settings as settings

        monkeypatch.setattr(settings, "HOST_MODE", "platform")
        monkeypatch.setattr(docker_provider, "_LOOPBACK_PREVIEWS_TOLD", set())
        with capture_logs() as logs:
            DockerProvider(DockerConfig(), working_dir="/home/workspace")
            DockerProvider(DockerConfig(), working_dir="/home/workspace")
        (line,) = _guard_lines(logs, "sandbox.docker_publish")
        assert "docker.publish_address" in line["event"]
