"""The cap on what one ``exec`` brings back into the server, per provider.

Each runtime keeps the first ``OUTPUT_CAP`` bytes of a command's output and
says it cut the rest (``truncation_notice``); where reading stops at the cap,
the command is killed or its stream closed, and where the exit code follows
the output, the rest is read and dropped so the code is still known.
"""

from __future__ import annotations

import asyncio
import json
import shlex
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from harness.core.sandbox.providers import _e2b_stream
from harness.core.sandbox.providers import docker as docker_provider
from harness.core.sandbox.providers._daytona_exec import exec_capped
from harness.core.sandbox.providers._output_cap import (
    CappedOutput,
    truncation_notice,
    whole_lines,
)
from harness.core.sandbox.providers.docker import DockerRuntime
from harness.core.sandbox.providers.e2b_runtime import E2BRuntime
from harness.core.sandbox.runtime import OUTPUT_CAP, ExecResult
from tests.unit.core.sandbox.docker_fakes import make_exec_mock, make_mock_container
from tests.unit.core.sandbox.fake_daytona_toolbox import (
    FakeResponse,
    fake_sdk_sandbox,
    toolbox_client,
    toolbox_process,
)
from tests.unit.core.sandbox.fake_e2b_sandbox import (
    command_sandbox,
    data_event,
    e2b_client,
    end_event,
)


class TestWholeLines:
    def test_the_line_the_cap_ran_through_and_the_notice_are_dropped(self):
        capped = CappedOutput(10)
        capped.add(b"ab\ncd\nefgh\nij")

        assert whole_lines(capped.text()) == "ab\ncd\n"

    def test_a_notice_after_a_cut_mid_line_leaves_the_earlier_lines(self):
        cut = "a\tf\nsub\td\npart" + truncation_notice(1234)

        assert whole_lines(cut) == "a\tf\nsub\td\n"

    def test_a_cut_exactly_on_a_newline_keeps_that_line(self):
        cut = "one\ntwo\n" + truncation_notice(cap=9)

        assert whole_lines(cut) == "one\ntwo\n"

    def test_without_a_notice_the_text_after_the_last_newline_is_dropped(self):
        assert whole_lines("one\ntwo\nthr") == "one\ntwo\n"

    def test_a_single_cut_line_leaves_nothing(self):
        assert whole_lines("partial" + truncation_notice()) == ""

    def test_a_character_cut_in_two_is_in_the_dropped_line(self):
        capped = CappedOutput(7)
        # The cap lands between the two bytes of the last character.
        capped.add("ab\nhéé".encode())
        text = capped.text()

        assert "\ufffd" in text
        assert whole_lines(text) == "ab\n"


# ---------------------------------------------------------------------------
# Docker
# ---------------------------------------------------------------------------


def _streaming_exec_mock(chunks: list[bytes], *, running_after: bool = False) -> MagicMock:
    """An exec whose stream hands *chunks* over one frame at a time, counting
    how many were read."""
    frames = iter(chunks)
    read = {"frames": 0, "closed": False}

    async def read_out():
        frame = next(frames, None)
        if frame is None:
            return None
        read["frames"] += 1
        return SimpleNamespace(data=frame, stream=1)

    stream = SimpleNamespace(read_out=read_out)
    ctx = AsyncMock()
    ctx.__aenter__ = AsyncMock(return_value=stream)

    async def close(*_):
        read["closed"] = True
        return False

    ctx.__aexit__ = AsyncMock(side_effect=close)
    exec_obj = MagicMock()
    exec_obj.start = MagicMock(return_value=ctx)
    exec_obj.inspect = AsyncMock(
        return_value={"ExitCode": 0, "Running": running_after}
    )
    exec_obj.read = read
    return exec_obj


def _capped_at(cap: int):
    return lambda: CappedOutput(cap)


class TestDockerExecOutputCap:
    @pytest.fixture
    def runtime(self):
        return DockerRuntime(
            make_mock_container(), runtime_id="docker-cap", working_dir="/home/workspace"
        )

    def test_the_runtime_names_its_cap(self, runtime):
        assert runtime.exec_output_cap == OUTPUT_CAP

    @pytest.mark.asyncio
    async def test_reading_stops_at_the_cap_and_says_so(self, runtime, monkeypatch):
        monkeypatch.setattr(docker_provider, "CappedOutput", _capped_at(10))
        # A command that would print without end: the frames never run out.
        exec_obj = _streaming_exec_mock([b"abcd"] * 1000, running_after=True)
        # The command's group is then killed by an exec of its own.
        runtime._container.exec = AsyncMock(side_effect=[exec_obj, make_exec_mock()])

        result = await runtime.exec("yes")

        assert result.stdout == "abcdabcdab" + truncation_notice(cap=10)
        assert result.stdout_truncated
        # Three frames passed the cap; nothing after them was read, and the
        # stream was closed on the command.
        assert exec_obj.read == {"frames": 3, "closed": True}
        # Still running when the server stopped reading: no exit code.
        assert result.exit_code == -1

    @pytest.mark.asyncio
    async def test_a_stalled_inspect_after_the_cap_ends_at_the_timeout(
        self, runtime, monkeypatch
    ):
        monkeypatch.setattr(docker_provider, "CappedOutput", _capped_at(10))
        exec_obj = _streaming_exec_mock([b"abcd"] * 1000, running_after=True)

        async def stalled():
            await asyncio.Event().wait()

        exec_obj.inspect = AsyncMock(side_effect=stalled)
        group_kill = make_exec_mock()
        runtime._container.exec = AsyncMock(side_effect=[exec_obj, group_kill])

        result = await asyncio.wait_for(runtime.exec("yes", timeout=1), 30)

        assert (result.stderr, result.exit_code) == ("timeout", -1)
        # The command's group was still ended.
        assert runtime._container.exec.await_count == 2

    @pytest.mark.asyncio
    async def test_a_cancel_while_the_start_is_entered_still_ends_the_group(
        self, runtime, monkeypatch
    ):
        exec_obj = _streaming_exec_mock([b"abc"])
        exec_obj.start.return_value.__aenter__ = AsyncMock(
            side_effect=asyncio.CancelledError
        )
        runtime._container.exec = AsyncMock(return_value=exec_obj)
        end_group = AsyncMock()
        monkeypatch.setattr(runtime, "_end_group", end_group)

        with pytest.raises(asyncio.CancelledError):
            await runtime.exec("sleep 100")

        end_group.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_command_cut_at_the_cap_has_its_group_ended_though_not_running(
        self, runtime, monkeypatch
    ):
        monkeypatch.setattr(docker_provider, "CappedOutput", _capped_at(10))
        exec_obj = _streaming_exec_mock([b"abcd"] * 1000, running_after=False)
        runtime._container.exec = AsyncMock(return_value=exec_obj)
        end_group = AsyncMock()
        monkeypatch.setattr(runtime, "_end_group", end_group)

        result = await runtime.exec("yes & exit")

        assert result.stdout_truncated
        end_group.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_command_that_ended_under_the_cap_has_no_group_to_end(
        self, runtime, monkeypatch
    ):
        monkeypatch.setattr(docker_provider, "CappedOutput", _capped_at(10))
        exec_obj = _streaming_exec_mock([b"abc"], running_after=False)
        runtime._container.exec = AsyncMock(return_value=exec_obj)
        end_group = AsyncMock()
        monkeypatch.setattr(runtime, "_end_group", end_group)

        await runtime.exec("echo abc")

        end_group.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_output_under_the_cap_is_whole(self, runtime, monkeypatch):
        monkeypatch.setattr(docker_provider, "CappedOutput", _capped_at(10))
        exec_obj = _streaming_exec_mock([b"abc", b"def"])
        runtime._container.exec = AsyncMock(return_value=exec_obj)

        result = await runtime.exec("echo")

        assert (result.stdout, result.exit_code) == ("abcdef", 0)
        assert not result.stdout_truncated

    @pytest.mark.asyncio
    async def test_a_whole_download_reads_in_ranges_under_the_cap(self, runtime, tmp_path, monkeypatch):
        """Run the actual reader on a file whose name needs shell quoting."""
        monkeypatch.setattr("harness.core.sandbox.runtime.STREAM_CHUNK_BYTES", 4)
        path = tmp_path / "a 'quoted' name"
        path.write_bytes(b"fullrange")
        replies = []

        async def exec_(command, timeout):
            process = await asyncio.create_subprocess_exec(
                *shlex.split(command), stdout=asyncio.subprocess.PIPE
            )
            output, _ = await process.communicate()
            replies.append(output)
            return ExecResult(output.decode(), "", process.returncode)

        runtime.exec = exec_
        assert await runtime.download_file(str(path)) == b"fullrange"
        assert len(replies) == 3
        path.unlink()
        with pytest.raises(FileNotFoundError):
            await runtime.download_file(str(path))


class TestDockerSessionLogsUnderTheCap:
    @pytest.mark.asyncio
    async def test_a_cut_log_still_carries_the_exit_code(self):
        """The exit code is printed ahead of the output, so a log the cap cuts
        never reads as a command still running."""
        runtime = DockerRuntime(
            make_mock_container(), runtime_id="docker-logs", working_dir="/home/workspace"
        )
        cut = "0\x00" + "x" * 100 + truncation_notice(cap=102)
        runtime.exec = AsyncMock(return_value=ExecResult(stdout=cut, stderr="", exit_code=0))

        result = await runtime.session_command_logs("preview-8080", "abc12345")
        assert result.exit_code == 0

        runtime.exec = AsyncMock(
            return_value=ExecResult(stdout="abc12345\x000\x00" + "x" * 100, stderr="", exit_code=0)
        )
        latest = await runtime.session_logs("preview-8080")
        assert (latest.cmd_id, latest.exit_code) == ("abc12345", 0)


# ---------------------------------------------------------------------------
# Daytona
# ---------------------------------------------------------------------------


class TestDaytonaOutputCap:
    @pytest.fixture
    def mock_sdk_sandbox(self):
        return fake_sdk_sandbox()

    @pytest.fixture
    def runtime(self, mock_sdk_sandbox):
        from harness.core.sandbox.providers.daytona_runtime import DaytonaRuntime

        return DaytonaRuntime(mock_sdk_sandbox)

    @pytest.mark.asyncio
    async def test_exec_output_past_the_cap_is_cut_and_its_exit_code_still_read(
        self, runtime, mock_sdk_sandbox
    ):
        # The exit code may follow the output, so the rest is read and dropped.
        text = "y" * (OUTPUT_CAP + 1024)
        body = json.dumps({"result": text, "exitCode": 3})
        response = FakeResponse(body, chunk=1024 * 1024)
        execute = AsyncMock(return_value=response)
        mock_sdk_sandbox.process._api_client = toolbox_client(
            execute_command_without_preload_content=execute
        )

        result = await runtime.exec("yes | head -c 33M", timeout=30)

        assert result.stdout == "y" * OUTPUT_CAP + truncation_notice(len(text))
        assert result.stdout_truncated
        assert result.exit_code == 3
        assert response.content.read_bytes == len(body)
        assert response.closed
        request = execute.await_args.kwargs["request"]
        assert (request.command, request.timeout) == ("yes | head -c 33M", 30)
        assert execute.await_args.kwargs["_request_timeout"] == 35.0

    @pytest.mark.asyncio
    async def test_session_logs_are_cut_at_the_cap(self, runtime, mock_sdk_sandbox):
        process = mock_sdk_sandbox.process
        process.get_session = AsyncMock(
            return_value=MagicMock(commands=[MagicMock(id="c1", exit_code=0)])
        )
        text = "z" * OUTPUT_CAP
        body = json.dumps({"output": text + "e", "stdout": text, "stderr": "e"})
        logs = AsyncMock(return_value=FakeResponse(body, chunk=1024 * 1024))
        process._api_client = toolbox_client(
            get_session_command_logs_without_preload_content=logs
        )

        result = await runtime.session_logs("bg-0123456789ab")

        half = OUTPUT_CAP // 2
        assert result.stdout == "z" * half + truncation_notice(len(text), cap=half)
        assert (result.stderr, result.exit_code) == ("e", 0)

    @pytest.mark.asyncio
    async def test_the_cap_counts_bytes_of_text_and_reports_the_total(self):
        text = "é" * 20
        body = json.dumps({"result": text, "exitCode": 1})

        result = await exec_capped(toolbox_process(FakeResponse(body)), "cmd", cap=10)

        assert result.stdout == "é" * 5 + truncation_notice(40, cap=10)
        assert result.exit_code == 1


# ---------------------------------------------------------------------------
# E2B
# ---------------------------------------------------------------------------


class TestE2BOutputCap:
    @pytest.mark.asyncio
    async def test_output_past_the_cap_is_cut_and_the_command_killed(self):
        # The command writes without end until it is killed; the server keeps
        # the cap of it, and the handle holds no more than the chunk in hand.
        chunk = b"y" * (1024 * 1024)

        async def script(commands):
            while not commands.killed.is_set():
                await asyncio.sleep(0)  # the read off the connection
                yield data_event("stdout", chunk)
            yield end_event(-1, "signal: killed")

        sandbox = command_sandbox(script)
        runtime = E2BRuntime(
            e2b_client(), "sbx-1", sandbox=sandbox, window_s=3600, max_timeout_s=3600
        )

        result = await asyncio.wait_for(runtime.exec("yes", timeout=30), 30)

        assert sandbox.commands.killed.is_set()
        assert result.stdout == "y" * OUTPUT_CAP + truncation_notice()
        assert result.stdout_truncated
        assert result.exit_code == 137
        assert sandbox.commands.most_chunks_held <= 1

    @pytest.mark.asyncio
    async def test_a_killed_command_whose_end_never_comes_reads_as_killed(self, monkeypatch):
        monkeypatch.setattr(_e2b_stream, "_KILL_SETTLE_S", 0.05)

        async def script(commands):
            yield data_event("stdout", b"x" * 64)
            await asyncio.Event().wait()  # a child holds the output open
            yield end_event(0)

        sandbox = command_sandbox(script)
        result = await asyncio.wait_for(
            _e2b_stream.run_capped(sandbox, "cmd", timeout=30, cap=16), 30
        )

        assert sandbox.commands.killed.is_set()
        assert result.stdout == "x" * 16 + truncation_notice(cap=16)
        assert result.exit_code == 137

    @pytest.mark.asyncio
    async def test_a_command_ending_under_the_cap_is_not_killed(self):
        async def script(_):
            yield data_event("stdout", "héllo ".encode())
            yield data_event("stdout", "wörld".encode())
            yield end_event(0)

        sandbox = command_sandbox(script)
        result = await _e2b_stream.run_capped(sandbox, "cmd", timeout=30, cap=64)

        assert (result.stdout, result.exit_code) == ("héllo wörld", 0)
        assert not result.stdout_truncated
        assert not sandbox.commands.killed.is_set()


# ---------------------------------------------------------------------------
# Each cut is a guard line in the server's log, once per sandbox or session
# ---------------------------------------------------------------------------


def _cut_lines(logs):
    return [e for e in logs if e["event"].startswith("[guard:sandbox.output_cap]")]


@pytest.fixture
def fresh_refusals(monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})


@pytest.mark.usefixtures("fresh_refusals")
class TestACutIsLogged:
    @pytest.mark.asyncio
    async def test_docker_once_per_sandbox_not_per_command(self, monkeypatch):
        from structlog.testing import capture_logs

        monkeypatch.setattr(docker_provider, "CappedOutput", _capped_at(10))
        runtime = DockerRuntime(
            make_mock_container(), runtime_id="docker-cap", working_dir="/home/workspace"
        )
        runtime._container.exec = AsyncMock(
            side_effect=[
                _streaming_exec_mock([b"abcd"] * 10),
                _streaming_exec_mock([b"abcd"] * 10),
            ]
        )
        with capture_logs() as logs:
            await runtime.exec("yes")
            await runtime.exec("yes")
        (line,) = _cut_lines(logs)
        assert line["log_level"] == "warning"
        assert "docker-cap" in line["event"]

    @pytest.mark.asyncio
    async def test_output_under_the_cap_logs_nothing(self, monkeypatch):
        from structlog.testing import capture_logs

        monkeypatch.setattr(docker_provider, "CappedOutput", _capped_at(10))
        runtime = DockerRuntime(
            make_mock_container(), runtime_id="docker-cap", working_dir="/home/workspace"
        )
        runtime._container.exec = AsyncMock(return_value=_streaming_exec_mock([b"abc"]))
        with capture_logs() as logs:
            await runtime.exec("echo")
        assert _cut_lines(logs) == []

    @pytest.mark.asyncio
    async def test_daytona_exec(self):
        from structlog.testing import capture_logs

        from harness.core.sandbox.providers.daytona_runtime import DaytonaRuntime

        sdk = fake_sdk_sandbox()
        text = "y" * (OUTPUT_CAP + 1024)
        sdk.process._api_client = toolbox_client(
            execute_command_without_preload_content=AsyncMock(
                return_value=FakeResponse(
                    json.dumps({"result": text, "exitCode": 0}), chunk=1024 * 1024
                )
            )
        )
        runtime = DaytonaRuntime(sdk)
        with capture_logs() as logs:
            await runtime.exec("yes", timeout=30)
        (line,) = _cut_lines(logs)
        assert runtime.id in line["event"]

    @pytest.mark.asyncio
    async def test_daytona_session_logs(self):
        from structlog.testing import capture_logs

        from harness.core.sandbox.providers._daytona_exec import (
            session_command_logs_capped,
        )

        body = json.dumps({"stdout": "z" * 100, "stderr": ""})
        with capture_logs() as logs:
            await session_command_logs_capped(
                toolbox_process(FakeResponse(body)), "bg-1", "c1", request_timeout=30, cap=20
            )
        (line,) = _cut_lines(logs)
        assert "bg-1" in line["event"]

    @pytest.mark.asyncio
    async def test_a_daytona_answer_past_its_bound(self, monkeypatch):
        from daytona.v0 import DaytonaError
        from structlog.testing import capture_logs

        from harness.core.sandbox.providers import _daytona_exec

        monkeypatch.setattr(_daytona_exec, "_BODY_MAX", 1000)
        body = json.dumps({"exitCode": 0, "result": "x" * 5000})
        with capture_logs() as logs, pytest.raises(DaytonaError):
            await exec_capped(toolbox_process(FakeResponse(body, chunk=100)), "cmd")
        (line,) = [
            e for e in logs if e["event"].startswith("[guard:sandbox.daytona_reply]")
        ]
        assert "1000 bytes" in line["event"]

    @pytest.mark.asyncio
    async def test_e2b_exec(self, monkeypatch):
        from structlog.testing import capture_logs

        async def script(commands):
            while not commands.killed.is_set():
                await asyncio.sleep(0)
                yield data_event("stdout", b"y" * 64)
            yield end_event(-1, "signal: killed")

        real_run_capped = _e2b_stream.run_capped

        async def small_cap(*args, **kwargs):
            kwargs["cap"] = 16
            return await real_run_capped(*args, **kwargs)

        from harness.core.sandbox.providers import e2b_runtime

        monkeypatch.setattr(e2b_runtime, "run_capped", small_cap)
        runtime = E2BRuntime(
            e2b_client(),
            "sbx-1",
            sandbox=command_sandbox(script),
            window_s=3600,
            max_timeout_s=3600,
        )
        with capture_logs() as logs:
            await asyncio.wait_for(runtime.exec("yes", timeout=30), 30)
        (line,) = _cut_lines(logs)
        assert "sbx-1" in line["event"]
        assert "killed" in line["event"]
