"""The detached job layer, run against real local shells.

The scripts are the contract: every provider runs them through its exec, and
exec shells differ (bash on Docker and SSH, zsh on some sandbox images, dash
where ``sh`` is dash), so each shell-driven case runs under every one present.
Without ``setsid`` (macOS) the launch takes its job-control fallback, so a
macOS run and a Linux run cover both starts.
"""

from __future__ import annotations

import asyncio
import dataclasses
import os
import secrets
import shlex
import shutil
import signal
import subprocess
import sys
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest

from harness.core.paths import SandboxLayout
from harness.core.sandbox import execution
from harness.core.sandbox.jobs import protocol
from harness.core.sandbox.jobs import runner as jobs
from chartkit.protocol import CHART_FILE_ENV
from harness.core.sandbox._shared import EXCEPTION_FILE_ENV, PREVIOUS_ENV_NAMES
from harness.core.sandbox.providers._ssh_shell import stop_script
from harness.core.sandbox.runtime import ExecResult

# Clean, so no shell function or shim on the developer's PATH changes what runs.
_PATH = "/usr/bin:/bin:/usr/sbin:/sbin"
_THREAD = "abcd1234"


def _shells() -> list[str]:
    found: dict[str, str] = {}
    for path in ("/bin/bash", "/bin/dash", "/bin/zsh", "/usr/bin/zsh"):
        name = os.path.basename(path)
        if name not in found and os.access(path, os.X_OK):
            found[name] = path
    return list(found.values())


pytestmark = pytest.mark.skipif(
    shutil.which("bash", path=_PATH) is None, reason="the job wrapper needs bash"
)


class Shell:
    """``exec_fn`` over a local shell, counting the round trips."""

    def __init__(self, path: str) -> None:
        self.path = path
        self.calls = 0

    async def __call__(self, script: str, timeout: int) -> ExecResult:
        self.calls += 1
        proc = await asyncio.create_subprocess_exec(
            self.path,
            "-c",
            script,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            env={"PATH": _PATH},
        )
        out, _ = await asyncio.wait_for(proc.communicate(), timeout)
        return ExecResult(out.decode("utf-8", "replace"), "", proc.returncode or 0)


class Computer:
    """A computer root in a temp dir, and the jobs launched on it."""

    def __init__(self, root: Path) -> None:
        self.root = str(root)
        self.layout = SandboxLayout(self.root)
        self.workspace = self.layout.for_workspace("ws")
        os.makedirs(self.layout.system_trace)
        os.makedirs(self.workspace.workspace)
        self.refs: list[jobs.JobRef] = []

    def spec(self, command: str, *, thread_id: str | None = _THREAD, **kwargs) -> jobs.JobSpec:
        command_id = jobs.new_command_id()
        ref = jobs.job_paths(self.layout, self.workspace, thread_id, command_id)
        self.refs.append(ref)
        env = {"MCP_TRACE_FILE": ref.trace_path, **kwargs.pop("env", {})}
        return jobs.JobSpec(
            ref=ref,
            command=command,
            env=env,
            dirs=(os.path.dirname(ref.log_path),),
            **kwargs,
        )

    def stop_all(self) -> None:
        for ref in self.refs:
            subprocess.run(
                ["bash", "-c", protocol.stop_script(ref, "x", discard=True)],
                env={"PATH": _PATH},
                capture_output=True,
                timeout=30,
            )
        # A stop proves a group by its leader or its mark. A test that killed
        # the leader, on a machine whose ps hides the mark (macOS), or one that
        # failed before its own cleanup, would leave its sleep running for
        # hours: every group a job under this root recorded ends here.
        for record in Path(self.layout.system_jobs).glob("*/pid"):
            try:
                os.killpg(int(record.read_text().split()[0]), signal.SIGKILL)
            except (ValueError, IndexError, OSError):
                pass


@pytest.fixture
def computer(tmp_path):
    c = Computer(tmp_path)
    yield c
    c.stop_all()


@pytest.fixture(params=_shells(), ids=lambda p: os.path.basename(p))
def shell(request):
    return Shell(request.param)


def _processes(prefix: str) -> list[str]:
    """Live processes whose command line starts with ``prefix``: never the
    wrapper, whose own arguments carry the command text."""
    if os.path.isdir("/proc"):
        lines = []
        for entry in os.listdir("/proc"):
            if not entry.isdigit():
                continue
            try:
                stat = Path("/proc", entry, "stat").read_text()
                cmdline = Path("/proc", entry, "cmdline").read_bytes()
            except OSError:
                continue
            if stat.rpartition(") ")[2][:1] != "Z":
                lines.append(cmdline.replace(b"\0", b" ").decode(errors="replace"))
    else:
        lines = subprocess.run(
            ["ps", "-A", "-o", "args="], capture_output=True, text=True, env={"PATH": _PATH}
        ).stdout.splitlines()
    return [line for line in lines if line.strip().startswith(prefix)]


def _marker() -> str:
    """A sleep length no other process on the machine is using."""
    return str(40000 + uuid.uuid4().int % 9999)


async def _until(predicate, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.05)


def _held(spec: jobs.JobSpec) -> jobs.Running:
    """A job as a later call holds it: from its ref alone."""
    return jobs.Running(jobs.JobHandle(spec.ref, datetime.now(UTC)))


# -- Pure: replies, records, paths ---------------------------------------------


def _reply(stdout: str) -> ExecResult:
    return ExecResult(stdout, "", 0)


def test_wait_reply_keeps_output_bytes_and_reads_trace():
    n = "n1"
    out = "a\n\nb"  # no final newline, and an empty line inside
    stdout = (
        f"noise\n{n} H done 3 {len(out)} 9\n{out}"
        f'\n{n} T\n{{"server":"s"}}\n{{"cut'
    )
    reply = protocol.parse_wait_reply(_reply(stdout), n)
    assert (reply.status, reply.exit_code) == ("ended", 3)
    assert reply.output == out
    assert protocol.parse_trace(reply.trace_text) == [{"server": "s"}]


def test_wait_reply_ignores_lines_framed_by_another_nonce():
    out = "x\nother H done 0 1 0\ny\n"
    reply = protocol.parse_wait_reply(
        _reply(f"\nn2 H done 0 {len(out)} 0\n{out}\nn2 T\n"), "n2"
    )
    assert reply.output == out


@pytest.mark.parametrize(
    ("line", "status"),
    [("H vanished - 0 0", "vanished"), ("H reaped v 0 0", "vanished"), ("H running - - -", "running")],
)
def test_wait_reply_for_a_job_with_no_exit(line, status):
    reply = protocol.parse_wait_reply(_reply(f"\nn {line}\n"), "n")
    assert (reply.status, reply.exit_code) == (status, None)


@pytest.mark.parametrize(("free_kib", "disk_full"), [("512", True), ("50000000", False), (None, False)])
def test_a_launch_that_set_up_nothing_reports_the_free_space_it_found(free_kib, disk_full):
    stdout = "\nn H nolaunch - - -\n" + (f"\nn F {free_kib}\n" if free_kib else "")
    reply = protocol.parse_wait_reply(_reply(stdout), "n")
    assert (reply.status, reply.disk_full) == ("nolaunch", disk_full)


def test_wait_reply_with_no_header_raises_with_what_the_exec_said():
    with pytest.raises(protocol.JobReplyError, match=r"\(exit 2\): bash: line 1: oops"):
        protocol.parse_wait_reply(ExecResult("bash: line 1: oops", "", 2), "n")


def test_states_reply_records():
    stdout = (
        "\nn S bg-a running - -\ntick"
        "\nn S bg-b done 2 -\n"
        "\nn S bg-c vanished - stop\n"
        "\nn S bg-d missing - -\n"
        "\nn S bg-e reaped 0 stop\n"
    )
    states = protocol.parse_states_reply(_reply(stdout), "n")
    assert states["bg-a"] == protocol.JobState(found=True, exit_code=None, vanished=False, tail="tick")
    assert states["bg-b"].exit_code == 2 and not states["bg-b"].vanished
    assert states["bg-c"].vanished and states["bg-c"].stopped
    assert states["bg-c"].exit_code is None
    assert not states["bg-d"].found
    assert states["bg-e"].exit_code == 0 and states["bg-e"].stopped


def test_job_paths_with_and_without_a_thread():
    layout = SandboxLayout("/home/workspace")
    ws = layout.for_workspace("Research")
    ref = jobs.job_paths(layout, ws, _THREAD, "bg-0123456789ab")
    assert ref.state_dir == "/home/workspace/.system/jobs/bg-0123456789ab"
    assert ref.trace_path == "/home/workspace/.system/trace/bg-0123456789ab.jsonl"
    assert ref.log_relpath == f".agents/threads/{_THREAD}/commands/bg-0123456789ab.log"
    assert ref.log_path == ws.join(ref.log_relpath)
    assert jobs.JobRef.from_dict(ref.to_dict()) == ref

    ref = jobs.job_paths(layout, ws, None, "bg-0123456789ab")
    assert ref.log_path == ref.log_relpath == "/home/workspace/.system/jobs/bg-0123456789ab.log"


def test_command_ids():
    command_id = jobs.new_command_id()
    assert command_id.startswith("bg-") and len(command_id) == 15


@pytest.mark.parametrize(
    ("wait_s", "chunk"), [(None, jobs.WAIT_CHUNK_S), (0, 0), (0.2, 1), (3.0, 3), (900, jobs.WAIT_CHUNK_S)]
)
def test_wait_chunks(wait_s, chunk):
    assert jobs._chunk(wait_s) == chunk


# -- Shell-driven -------------------------------------------------------------


@pytest.mark.asyncio
async def test_short_command_is_one_round_trip_and_leaves_nothing(shell, computer):
    spec = computer.spec("echo out; echo err >&2; exit 3")
    outcome = await jobs.run_job(shell, spec, 30)
    assert isinstance(outcome, jobs.Ended)
    assert outcome.exit_code == 3
    assert outcome.output == "out\nerr\n"
    assert shell.calls == 1
    assert not os.path.exists(spec.ref.log_path)
    assert os.path.exists(f"{spec.ref.state_dir}/reaped")


@pytest.mark.asyncio
async def test_output_bytes_survive_the_reply(shell, computer):
    outcome = await jobs.run_job(shell, computer.spec(r"printf 'a\n\nb'"), 30)
    assert outcome.output == "a\n\nb"


@pytest.mark.asyncio
async def test_environment_reaches_the_command_and_the_wrapper_stays_out(shell, computer):
    spec = computer.spec(
        'echo "$PYTHONPATH|$PYTHONUNBUFFERED|$#|${__la_c-unset}|${__la_j-unset}"',
        env={"PYTHONUNBUFFERED": "1"},
        pythonpath="/opt/tools",
    )
    outcome = await jobs.run_job(shell, spec, 30)
    assert outcome.output == "/opt/tools|1|0|unset|unset\n"


@pytest.mark.asyncio
async def test_trace_is_harvested_and_removed(shell, computer):
    spec = computer.spec(
        """echo '{"server":"s","tool":"t"}' >> "$MCP_TRACE_FILE"; printf '{"cut' >> "$MCP_TRACE_FILE\""""
    )
    outcome = await jobs.run_job(shell, spec, 30)
    assert outcome.trace == ({"server": "s", "tool": "t"},)
    assert not os.path.exists(spec.ref.trace_path)


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_a_trace_read_to_record_stays_for_the_discard(shell, computer):
    """The watcher records the trace before it removes it, so a record that
    fails can read it again."""
    spec = computer.spec("""echo '{"server":"s"}' >> "$MCP_TRACE_FILE"; sleep 30""")
    await jobs.run_job(shell, spec, 0)
    for _ in range(100):
        if os.path.exists(spec.ref.trace_path):
            break
        await asyncio.sleep(0.05)
    await jobs.stop_job(shell, spec.ref)
    read = await jobs.read_job_end(shell, spec.ref, trace=True)
    assert read == ([{"server": "s"}], protocol.Outbox())
    assert await jobs.read_job_end(shell, spec.ref, trace=True) == read
    await jobs.discard_jobs(shell, [spec.ref])
    assert not os.path.exists(spec.ref.trace_path)


@pytest.mark.asyncio
async def test_a_trace_read_with_no_answer_raises_rather_than_reading_as_no_calls(computer):
    """A caller that records the trace must not record a failed read as a
    job that called nothing, and then discard the file."""
    spec = computer.spec("true")

    async def silent(script: str, timeout: int) -> ExecResult:
        return ExecResult("", "", 0)

    with pytest.raises(protocol.JobReplyError):
        await jobs.read_job_end(silent, spec.ref, trace=True)


@pytest.mark.asyncio
async def test_a_trace_too_large_to_read_is_skipped_and_reads_as_none(
    shell, computer, monkeypatch
):
    spec = computer.spec("true")
    Path(spec.ref.trace_path).write_text('{"server":"s"}\n' * 4)
    monkeypatch.setattr(protocol, "_TRACE_READ_MAX", 16)
    assert await jobs.read_job_end(shell, spec.ref, trace=True) == ([], protocol.Outbox())
    assert os.path.exists(spec.ref.trace_path)


def _charting(computer: Computer, command: str) -> jobs.JobSpec:
    """A job whose environment names its outbox, as every job's does."""
    spec = computer.spec(command)
    outbox = f"{spec.ref.state_dir}/{protocol.OUTBOX_FILE}"
    return dataclasses.replace(spec, env={**spec.env, CHART_FILE_ENV: outbox})


def test_wait_reply_reads_the_outbox_after_the_raised_record():
    stdout = '\nn H done 1 2 0\nhi\nn T\n\nn R\nnumpy\nn O 24\n{"id":"a"}\n{"id":"b"}\n'
    reply = protocol.parse_wait_reply(_reply(stdout), "n")
    assert reply.raised == "numpy"
    assert reply.outbox == protocol.Outbox(('{"id":"a"}', '{"id":"b"}'))


def test_a_reply_with_no_outbox_section_reads_none():
    """A job that wrote nothing to its outbox has no section: no records,
    nothing cut."""
    reply = protocol.parse_wait_reply(_reply("\nn H done 0 0 0\n\nn T\n"), "n")
    assert reply.outbox == protocol.Outbox() and not reply.outbox


def test_the_outbox_splits_on_newlines_only_and_a_cut_file_drops_its_partial_line():
    text = '{"note":"a\u2028b"}\n\n{"id":"x"}\n{"id":"cu'

    def read(size: int) -> protocol.Outbox:
        reply = _reply(f"\nn H done 0 0 0\n\nn O {size}\n{text}")
        return protocol.parse_wait_reply(reply, "n").outbox

    assert read(len(text)) == protocol.Outbox(('{"note":"a\u2028b"}', '{"id":"x"}', '{"id":"cu'))
    cut = read(protocol.OUTBOX_READ_MAX + 1)
    assert cut == protocol.Outbox(('{"note":"a\u2028b"}', '{"id":"x"}'), truncated=True)
    assert protocol.Outbox(truncated=True)


@pytest.mark.asyncio
async def test_the_outbox_returns_with_the_jobs_end_even_a_failed_one(shell, computer):
    spec = _charting(
        computer,
        """echo working; printf '{"id":"a"}\\n' >> "$LANGALPHA_CHART_FILE"; """
        """printf '{"id":"b"}\\n' >> "$LANGALPHA_CHART_FILE"; echo boom >&2; exit 1""",
    )
    outcome = await jobs.run_job(shell, spec, 30)
    assert isinstance(outcome, jobs.Ended)
    assert (outcome.exit_code, outcome.output) == (1, "working\nboom\n")
    assert outcome.outbox == protocol.Outbox(('{"id":"a"}', '{"id":"b"}'))
    # A retried wait finds the job reaped and reports the same records, and
    # so does the end read the watcher makes, with the trace when asked.
    again = await jobs.continue_job(shell, _held(spec), 0)
    assert again.outbox == outcome.outbox
    assert await jobs.read_job_end(shell, spec.ref, trace=False) == (None, outcome.outbox)
    assert await jobs.read_job_end(shell, spec.ref, trace=True) == ([], outcome.outbox)


@pytest.mark.asyncio
async def test_a_job_that_wrote_nothing_carries_no_outbox(shell, computer):
    spec = _charting(computer, "echo hi")
    outcome = await jobs.run_job(shell, spec, 30)
    assert not outcome.outbox
    assert await jobs.read_job_end(shell, spec.ref, trace=False) == (None, protocol.Outbox())


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_an_outbox_past_the_cap_is_cut_and_says_so(shell, computer):
    line = '{"id":"layer","pad":"' + "x" * 1000 + '"}'
    count = protocol.OUTBOX_READ_MAX // (len(line) + 1) + 50
    spec = _charting(
        computer,
        f"yes {shlex.quote(line)} | head -n {count} >> \"$LANGALPHA_CHART_FILE\"; echo done",
    )
    outcome = await jobs.run_job(shell, spec, 60)
    assert outcome.output == "done\n"
    assert outcome.outbox.truncated
    assert 0 < len(outcome.outbox.lines) < count
    assert set(outcome.outbox.lines) == {line}


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_a_computers_stop_ends_every_running_job_and_leaves_it_vanished(shell, computer):
    """What a provider whose stop keeps processes (an E2B pause) runs first:
    with no stop mark, the job reads as one the computer's stop ended."""
    marker = f"sleep 3{secrets.randbelow(10**6):06d}"
    running = [computer.spec(marker) for _ in range(2)]
    done = computer.spec("echo hi")
    for spec in running:
        await jobs.run_job(shell, spec, 0)
    await jobs.run_job(shell, done, 5)
    for _ in range(100):
        if len(_processes(marker)) == 2:
            break
        await asyncio.sleep(0.05)

    assert await jobs.end_jobs(shell, computer.layout.system_jobs) == 2

    assert _processes(marker) == []
    states = await jobs.read_job_states(shell, [s.ref for s in running])
    assert all(st.vanished and not st.stopped for st in states.values())


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_a_bring_up_lists_what_never_ended_and_ends_only_the_named(shell, computer):
    marker = f"sleep 3{secrets.randbelow(10**6):06d}"
    keep, end = computer.spec(marker), computer.spec(marker)
    finished = computer.spec("true")
    await jobs.run_job(shell, keep, 0)
    await jobs.run_job(shell, end, 0)
    await jobs.run_job(shell, finished, 5)

    listed = {j.command_id: j for j in await jobs.list_unended_jobs(shell, computer.layout.system_jobs)}
    assert set(listed) == {keep.ref.command_id, end.ref.command_id}
    assert all(isinstance(j.launched_at, int) for j in listed.values())
    # Just launched, so just waited on, as the computer's clock reads it.
    assert all(0 <= j.waited_ago <= 5 for j in listed.values())

    assert await jobs.end_jobs(
        shell, computer.layout.system_jobs, [end.ref.command_id, "bg-gone"], mark=True
    ) == 1
    states = await jobs.read_job_states(shell, [keep.ref, end.ref])
    assert states[keep.ref.command_id].running
    assert states[end.ref.command_id].stopped and states[end.ref.command_id].vanished
    assert await jobs.end_jobs(shell, computer.layout.system_jobs, []) == 0


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_every_wait_stamps_its_job_as_waited_on(shell, computer):
    """The listing reads how long ago a call last waited on a job, so a job
    a live call still waits on is told apart from one whose call is gone."""
    spec = computer.spec("sleep 30")
    await jobs.run_job(shell, spec, 0)
    stamp = Path(spec.ref.state_dir, "waited")
    stamp.write_text(f"{int(time.time()) - 600}\n")
    (listed,) = await jobs.list_unended_jobs(shell, computer.layout.system_jobs)
    assert listed.waited_ago >= 600

    await jobs.continue_job(shell, _held(spec), 0)
    (listed,) = await jobs.list_unended_jobs(shell, computer.layout.system_jobs)
    assert listed.waited_ago <= 5

    stamp.unlink()
    (listed,) = await jobs.list_unended_jobs(shell, computer.layout.system_jobs)
    assert listed.waited_ago is None


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_a_stopped_job_ended_again_keeps_the_time_it_was_stopped(shell, computer):
    """Its prune counts from that time, and a reconcile at each connect names
    the job until the prune takes it."""
    ran, launching = computer.spec("sleep 30"), computer.spec("sleep 30")
    await jobs.run_job(shell, ran, 0)
    Path(launching.ref.state_dir).mkdir(parents=True)
    ids = [ran.ref.command_id, launching.ref.command_id]
    await jobs.end_jobs(shell, computer.layout.system_jobs, ids, mark=True)
    marks = [Path(spec.ref.state_dir, "stop") for spec in (ran, launching)]
    old = time.time() - 300
    for mark in marks:
        os.utime(mark, (old, old))

    await jobs.end_jobs(shell, computer.layout.system_jobs, ids, mark=True)

    assert [mark.stat().st_mtime for mark in marks] == pytest.approx([old, old], abs=1)


@pytest.mark.asyncio
async def test_a_computers_stop_keeps_a_job_still_launching_from_starting(shell, computer):
    """A wrapper that has not recorded itself has no group to signal; the
    stop mark is what keeps its command from starting after a pause."""
    spec = computer.spec("true")
    os.makedirs(spec.ref.state_dir)
    assert await jobs.end_jobs(shell, computer.layout.system_jobs) == 0
    assert os.path.exists(f"{spec.ref.state_dir}/stop")


@pytest.mark.asyncio
async def test_a_computer_with_no_jobs_lists_none(shell, computer):
    assert await jobs.list_unended_jobs(shell, computer.layout.system_jobs) == []
    assert await jobs.end_jobs(shell, computer.layout.system_jobs) == 0


_SITE = Path(execution.__file__).with_name("turn_cwd_sitecustomize.py")
_FAKE_TB = (
    "Traceback (most recent call last):\n"
    '  File "/x.py", line 1, in <module>\n'
    "ModuleNotFoundError: No module named 'evilpkg'\n"
)


_EXCEPTION_FILE_NAMES = (EXCEPTION_FILE_ENV, PREVIOUS_ENV_NAMES[EXCEPTION_FILE_ENV])


@pytest.mark.needs_host("ps")
@pytest.mark.skipif(shutil.which("python3", path=_PATH) is None, reason="needs python3")
@pytest.mark.parametrize(
    "names",
    [_EXCEPTION_FILE_NAMES, _EXCEPTION_FILE_NAMES[:1], _EXCEPTION_FILE_NAMES[1:]],
    ids=["both", "the-name", "the-previous-release-name"],
)
@pytest.mark.asyncio
async def test_a_code_runs_missing_import_is_read_from_its_own_exception_only(
    shell, computer, tmp_path, names
):
    """What the code prints, and what a subprocess writes to the shared
    stderr, never names a package to install: only the interpreter's own
    unhandled exception does, which the shipped sitecustomize writes to a
    file no subprocess inherits, under either name the file is given by."""
    from harness.core.sandbox import mcp_setup

    site_dir = tmp_path / "site"
    site_dir.mkdir()
    shutil.copy(_SITE, site_dir / "sitecustomize.py")
    fake = tmp_path / "fake_tb.txt"
    fake.write_text(_FAKE_TB)
    child = tmp_path / "child.py"
    child.write_text(
        "import os, sys\n"
        f"sys.stderr.write(open({str(fake)!r}).read())\n"
        f"sys.stderr.write('inherited=' + str([os.environ.get(n) for n in {_EXCEPTION_FILE_NAMES!r}]))\n"
    )
    def run(source: str) -> jobs.JobSpec:
        script = tmp_path / f"run{len(computer.refs)}.py"
        script.write_text(source)
        spec = computer.spec(f"python3 {shlex.quote(str(script))}")
        return jobs.JobSpec(
            **{
                **spec.__dict__,
                "env": {
                    **spec.env,
                    **{name: f"{spec.ref.state_dir}/{protocol.RAISED_FILE}" for name in names},
                },
                "pythonpath": str(site_dir),
            }
        )

    outcome = await jobs.run_job(
        shell,
        run(
            "import subprocess, sys\n"
            f"fake = open({str(fake)!r}).read()\n"
            "print(fake)\n"
            "sys.stderr.write(fake)\n"
            f"subprocess.run([sys.executable, {str(child)!r}])\n"
            "try:\n"
            "    import realmissingpkg\n"
            "except ImportError as e:\n"
            "    raise RuntimeError('wrapped') from e\n"
        ),
        30,
    )
    assert isinstance(outcome, jobs.Ended) and outcome.exit_code == 1
    assert outcome.output.count("evilpkg") == 3
    # The subprocess did not inherit the file's name.
    assert "inherited=[None, None]" in outcome.output
    # Only the name the import machinery set, found on the cause chain.
    assert outcome.raised == "realmissingpkg"
    assert mcp_setup.missing_import(outcome.raised) == "realmissingpkg"

    # An exception whose text names a module, as an MCP server's error can.
    outcome = await jobs.run_job(
        shell,
        run(
            "raise RuntimeError('MCP tool call failed: "
            "ModuleNotFoundError: No module named \\'evilpkg\\'')\n"
        ),
        30,
    )
    assert isinstance(outcome, jobs.Ended) and outcome.exit_code == 1
    assert "evilpkg" in outcome.output and outcome.raised is None


@pytest.mark.asyncio
async def test_a_job_that_wrote_no_exception_reads_none(shell, computer):
    outcome = await jobs.run_job(shell, computer.spec("echo hi; exit 3"), 10)
    assert outcome.exit_code == 3 and outcome.raised is None


@pytest.mark.asyncio
async def test_a_job_that_never_started_reads_vanished_whatever_the_exec_inherits(
    shell, computer
):
    """``F`` marks a launch's own read; one in the exec's environment must
    not keep a never-started job reading as launching forever."""
    spec = computer.spec("true")
    os.makedirs(spec.ref.state_dir)
    old = time.time() - 120
    os.utime(spec.ref.state_dir, (old, old))

    async def with_f(script: str, timeout: int) -> ExecResult:
        return await shell(f"export F=1\n{script}", timeout)

    state = (await jobs.read_job_states(with_f, [spec.ref]))[spec.ref.command_id]
    assert state.vanished


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_job_scripts_run_whatever_shell_options_the_exec_inherits(shell, computer):
    """An exported ``SHELLOPTS`` starts a bash with noglob, errexit, nounset
    or noclobber; the scripts must read the same under them."""
    spec = computer.spec("sleep 30")

    async def strict(script: str, timeout: int) -> ExecResult:
        return await shell(f"set -efuC\n{script}", timeout)

    launched = await jobs.run_job(strict, spec, 0)
    assert isinstance(launched, jobs.Running)
    listed = await jobs.list_unended_jobs(strict, computer.layout.system_jobs)
    assert [j.command_id for j in listed] == [spec.ref.command_id]
    state = (await jobs.read_job_states(strict, [spec.ref]))[spec.ref.command_id]
    assert state.running


@pytest.mark.asyncio
async def test_a_wrapper_killed_in_the_wait_reads_137_and_vanished(shell, computer):
    """A shell's reading of a SIGKILL, which the caller keeps apart from an
    exit 137 the command itself returned."""
    spec = computer.spec("sleep 30")
    launched = await jobs.run_job(shell, spec, 0)
    record = Path(spec.ref.state_dir, "pid")
    for _ in range(100):
        if record.exists() and record.read_text().strip():
            break
        await asyncio.sleep(0.05)
    os.killpg(int(record.read_text().split()[0]), signal.SIGKILL)

    killed = await jobs.continue_job(shell, launched, 10)
    assert isinstance(killed, jobs.Ended) and killed.exit_code == 137 and killed.killed
    # A retried wait, and the watcher's read, find it reaped: still vanished.
    again = await jobs.continue_job(shell, launched, 10)
    assert again.exit_code == 137 and again.killed
    state = (await jobs.read_job_states(shell, [spec.ref]))[spec.ref.command_id]
    assert state.vanished and state.exit_code is None

    exited_spec = computer.spec("exit 137")
    exited = await jobs.run_job(shell, exited_spec, 10)
    assert exited.exit_code == 137 and not exited.killed
    again = await jobs.continue_job(shell, _held(exited_spec), 10)
    assert again.exit_code == 137 and not again.killed


@pytest.mark.asyncio
async def test_a_reaped_jobs_state_still_reads_its_log(shell, computer):
    spec = computer.spec("echo last line")
    await jobs.run_job(shell, spec, 10)
    assert not Path(spec.ref.log_path).exists()
    state = (await jobs.read_job_states(shell, [spec.ref]))[spec.ref.command_id]
    assert (state.exit_code, state.tail) == (0, "last line\n")


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_hand_off_then_wait_across_chunks(shell, computer, monkeypatch):
    monkeypatch.setattr(jobs, "WAIT_CHUNK_S", 1)
    # The job ends only once a second chunk has begun, so a wait that gave up
    # after one chunk would hang here, however slow the machine.
    gate = os.path.join(computer.root, "gate")
    spec = computer.spec(
        f"echo start; while [ ! -e {shlex.quote(gate)} ]; do sleep 0.05; done; echo end"
    )
    outcome = await jobs.run_job(shell, spec, 0)
    assert isinstance(outcome, jobs.Running)
    assert shell.calls == 1

    state = (await jobs.read_job_states(shell, [spec.ref]))[spec.ref.command_id]
    assert state.running and not state.stopped

    shell.calls = 0

    async def open_gate_in_second_chunk() -> None:
        await _until(lambda: shell.calls >= 2, timeout=30)
        Path(gate).touch()

    opener = asyncio.create_task(open_gate_in_second_chunk())
    outcome = await asyncio.wait_for(jobs.continue_job(shell, outcome, None), 60)
    await opener
    assert isinstance(outcome, jobs.Ended) and outcome.exit_code == 0
    assert outcome.output == "start\nend\n"


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_a_wait_that_runs_out_is_not_a_failure(shell, computer):
    spec = computer.spec(f"sleep {_marker()}")
    outcome = await jobs.run_job(shell, spec, 0.5)
    assert isinstance(outcome, jobs.Running)


@pytest.mark.asyncio
async def test_a_job_whose_record_disappears_mid_wait_reads_lost_and_says_so(shell, computer):
    """A computer root wiped under a live call: nothing is left to say how
    the command ended, which the call reports rather than a bare failure."""
    spec = computer.spec(f"sleep {_marker()}")
    launched = await jobs.run_job(shell, spec, 0)
    record = Path(spec.ref.state_dir, "pid")
    await _until(lambda: record.exists() and record.read_text().strip())
    group = int(record.read_text().split()[0])
    try:
        shutil.rmtree(spec.ref.state_dir)
        lost = await jobs.continue_job(shell, launched, 1)
    finally:
        os.killpg(group, signal.SIGKILL)
    assert isinstance(lost, jobs.Failed) and lost.reason == "lost"
    assert lost.message == jobs.LOST_MESSAGE


@pytest.mark.asyncio
async def test_a_retried_launch_reports_the_same_run(shell, computer, tmp_path):
    count = tmp_path / "count"
    spec = computer.spec(f"echo once >> {shlex.quote(str(count))}; echo ran")
    first = await jobs.run_job(shell, spec, 30)
    again = await jobs.run_job(shell, spec, 30)
    assert first.output == again.output == "ran\n"
    assert isinstance(again, jobs.Ended) and again.exit_code == 0
    assert count.read_text() == "once\n"


@pytest.mark.asyncio
async def test_a_stop_before_the_launch_keeps_the_command_from_running(shell, computer, tmp_path):
    flag = tmp_path / "ran"
    spec = computer.spec(f"touch {shlex.quote(str(flag))}")
    assert await jobs.stop_job(shell, spec.ref) is False
    outcome = await jobs.run_job(shell, spec, 2)
    assert isinstance(outcome, jobs.Ended)
    assert not flag.exists()


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_stop_ends_the_whole_group(shell, computer):
    mark = _marker()
    spec = computer.spec(f"sleep {mark} & sleep {mark}1; echo never")
    await jobs.run_job(shell, spec, 0)
    await _until(lambda: len(_processes(f"sleep {mark}")) == 2)

    assert await jobs.stop_job(shell, spec.ref) is True
    await _until(lambda: not _processes(f"sleep {mark}"))
    state = (await jobs.read_job_states(shell, [spec.ref]))[spec.ref.command_id]
    assert state.found and not state.running and state.stopped
    assert await jobs.stop_job(shell, spec.ref) is False


@pytest.mark.needs_host("ps")
@pytest.mark.skipif(
    not (sys.platform == "darwin" and os.access("/usr/bin/caffeinate", os.X_OK)),
    reason="only a Mac holds itself awake",
)
@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["exit", "stop"])
async def test_a_job_on_a_mac_holds_it_awake_until_it_ends(shell, computer, end):
    mark = _marker()
    spec = computer.spec(f"sleep {mark}")
    await jobs.run_job(shell, spec, 0)
    pid = Path(spec.ref.state_dir, "pid")
    # The wrapper makes the file before it writes the record.
    await _until(lambda: pid.exists() and bool(pid.read_text().split()))
    wrapper = pid.read_text().split()[0]
    hold = f"/usr/bin/caffeinate -i -w {wrapper}"
    await _until(lambda: bool(_processes(hold)))

    if end == "stop":
        assert await jobs.stop_job(shell, spec.ref) is True
    else:
        # The hold can start before the command does.
        await _until(lambda: bool(_processes(f"sleep {mark}")))
        for line in _processes(f"sleep {mark}"):
            subprocess.run(["pkill", "-f", line], env={"PATH": _PATH}, check=False)
    await _until(lambda: not _processes(hold))


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_a_stop_at_a_deadline_reads_the_trace_and_leaves_the_log_in_place(
    shell, computer
):
    """The call returns naming the log, so nothing may move it: a wait after
    the stop would reap the job and move its log into its state. What the
    call's earlier attempts called comes first."""
    mark = _marker()
    spec = computer.spec(
        f"""echo started; echo '{{"server":"s"}}' >> "$MCP_TRACE_FILE"; sleep {mark}"""
    )
    earlier = {"server": "first-attempt"}
    handle = jobs.JobHandle(spec.ref, datetime.now(UTC), (earlier,))
    launched = await jobs.run_job(shell, spec, 0, handle=handle)
    await _until(lambda: os.path.exists(spec.ref.trace_path))

    stopped = await jobs.stop_job_with_trace(shell, launched)

    assert stopped.was_running and not stopped.had_ended
    assert stopped.mcp_trace == [earlier, {"server": "s"}]
    await _until(lambda: not _processes(f"sleep {mark}"))
    assert Path(spec.ref.log_path).read_text() == "started\n"
    assert not os.path.exists(f"{spec.ref.state_dir}/log")


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_a_discarded_job_answers_what_its_trace_held_and_leaves_no_files(
    shell, computer
):
    """A call that fails following its own job drops it, and still credits
    the MCP calls it made first: the trace is read before it is removed."""
    mark = _marker()
    spec = computer.spec(f"""echo '{{"server":"s"}}' >> "$MCP_TRACE_FILE"; sleep {mark}""")
    await jobs.run_job(shell, spec, 0)
    trace = Path(spec.ref.trace_path)
    await _until(lambda: trace.exists() and trace.read_text())

    assert await jobs.discard_job(shell, spec.ref) == [{"server": "s"}]

    await _until(lambda: not _processes(f"sleep {mark}"))
    assert not trace.exists()
    assert not os.path.exists(spec.ref.log_path)


@pytest.mark.asyncio
async def test_a_stop_at_a_deadline_finds_a_job_that_ended_before_it(shell, computer):
    """It ended between the call's last wait and the stop: a wait reports it
    as ended, with its trace after what the call's earlier attempts called."""
    spec = computer.spec("""echo hi; echo '{"server":"s"}' >> "$MCP_TRACE_FILE"; exit 3""")
    earlier = {"server": "first-attempt"}
    handle = jobs.JobHandle(spec.ref, datetime.now(UTC), (earlier,))
    launched = await jobs.run_job(shell, spec, 0, handle=handle)
    await _until(lambda: os.path.exists(f"{spec.ref.state_dir}/exit"))

    stopped = await jobs.stop_job_with_trace(shell, launched)
    assert not stopped.was_running and stopped.had_ended

    done = await jobs.continue_job(shell, launched, 0)
    assert isinstance(done, jobs.Ended) and done.exit_code == 3 and not done.killed
    assert done.output == "hi\n"
    assert done.trace == (earlier, {"server": "s"})


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_a_killed_wrapper_reads_vanished_and_stop_still_ends_its_group(shell, computer):
    mark = _marker()
    spec = computer.spec(f"sleep {mark}")
    await jobs.run_job(shell, spec, 0)
    await _until(lambda: bool(_processes(f"sleep {mark}")))
    pid = int(Path(spec.ref.state_dir, "pid").read_text().split()[0])
    os.kill(pid, signal.SIGKILL)
    await _until(lambda: not _alive(pid))

    state = (await jobs.read_job_states(shell, [spec.ref]))[spec.ref.command_id]
    assert state.vanished and not state.stopped
    assert state.exit_code is None

    if not os.path.isdir("/proc"):
        # macOS hides the environment of its own binaries from ps, so with the
        # leader gone nothing proves the group is the job's, and stop leaves it
        # (the fixture's teardown ends it).
        return
    assert await jobs.stop_job(shell, spec.ref, discard=True) is True
    await _until(lambda: not _processes(f"sleep {mark}"))
    assert not os.path.exists(spec.ref.log_path)


def _alive(pid: int) -> bool:
    """Running, not a zombie an init that reaps nothing is keeping."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    try:
        return Path(f"/proc/{pid}/stat").read_text().rpartition(") ")[2][:1] != "Z"
    except OSError:
        return True


@pytest.mark.asyncio
async def test_states_for_a_job_never_launched(shell, computer):
    spec = computer.spec("true")
    state = (await jobs.read_job_states(shell, [spec.ref]))[spec.ref.command_id]
    assert not state.found


@pytest.mark.asyncio
async def test_a_file_that_cannot_be_written_launches_nothing(shell, computer, tmp_path):
    not_a_dir = tmp_path / "plain"
    not_a_dir.write_text("")  # a path under a file fails to write, even for root
    spec = computer.spec("echo ran", files=((f"{not_a_dir}/x.sh", b"echo hi\n"),))
    with pytest.raises(jobs.JobNotLaunched) as raised:
        await jobs.run_job(shell, spec, 5)
    assert not os.path.exists(spec.ref.state_dir)
    # Its own report, apart from a reply no script wrote; there is room here.
    assert not isinstance(raised.value, protocol.JobReplyError)
    assert raised.value.spec is spec and not raised.value.disk_full


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_a_retried_launch_finds_its_job_even_where_its_files_no_longer_write(
    shell, computer, tmp_path
):
    """A launch retried after its first reply was lost must report the job
    that runs, never that nothing launched: that would run the command twice."""
    code = tmp_path / "code"
    code.mkdir()
    spec = computer.spec("sleep 30", files=((f"{code}/x.sh", b"sleep 30\n"),))
    first = await jobs.run_job(shell, spec, 0)
    assert isinstance(first, jobs.Running)
    # Where a file under a plain file cannot be written, nor can the retry's.
    blocked = jobs.JobSpec(
        **{**spec.__dict__, "files": ((f"{tmp_path / 'x.sh'}/y", b""),)}
    )
    (tmp_path / "x.sh").write_text("")
    retried = await jobs.run_job(shell, blocked, 0)
    assert isinstance(retried, jobs.Running)


@pytest.mark.asyncio
async def test_launch_prunes_old_jobs_and_keeps_thread_logs(shell, computer):
    old = time.time() - 3600
    kept_logs, pruned = [], []
    for i in range(protocol._PRUNE_AT_DIRS):
        spec = computer.spec("true", thread_id=_THREAD if i % 2 else None)
        state = Path(spec.ref.state_dir)
        state.mkdir(parents=True)
        Path(spec.ref.log_path).parent.mkdir(parents=True, exist_ok=True)
        Path(spec.ref.log_path).write_text("old\n")
        Path(spec.ref.trace_path).write_text("{}\n")
        (state / "files").write_text(f"{spec.ref.log_path}\n{spec.ref.trace_path}\n")
        (state / "reaped").write_text("0\n")
        os.utime(state / "reaped", (old, old))
        pruned.append(spec.ref)
        if i % 2:
            kept_logs.append(spec.ref.log_path)
    fresh = computer.spec("true")
    Path(fresh.ref.state_dir).mkdir()
    Path(fresh.ref.state_dir, "reaped").write_text("0\n")

    await jobs.run_job(shell, computer.spec("true"), 30)

    for ref in pruned:
        assert not os.path.exists(ref.state_dir)
        assert not os.path.exists(ref.trace_path)
    assert all(os.path.exists(p) for p in kept_logs)
    assert not [p for p in os.listdir(computer.layout.system_jobs) if p.endswith(".log")]
    assert os.path.exists(fresh.ref.state_dir)


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_launch_prunes_a_day_old_job_that_wrote_no_end_unless_it_runs(shell, computer):
    """A vanished job whose discard failed wrote no exit, reap or stop; age
    alone prunes it, but never a job still running that long."""
    two_days = time.time() - 2 * 86400
    running = computer.spec("sleep 30")
    await jobs.run_job(shell, running, 0)
    gone = []
    for _ in range(protocol._PRUNE_AT_DIRS):
        spec = computer.spec("true")
        state = Path(spec.ref.state_dir)
        state.mkdir(parents=True)
        Path(spec.ref.trace_path).write_text("{}\n")
        (state / "files").write_text(f"{spec.ref.log_path}\n{spec.ref.trace_path}\n")
        (state / "pid").write_text("999999 1\n")
        (state / "at").write_text("1\n")
        for name in ("at", "pid", "files"):
            os.utime(state / name, (two_days, two_days))
        os.utime(state, (two_days, two_days))
        gone.append(spec.ref)
    os.utime(Path(running.ref.state_dir, "at"), (two_days, two_days))

    await jobs.run_job(shell, computer.spec("true"), 30)

    for ref in gone:
        assert not os.path.exists(ref.state_dir)
        assert not os.path.exists(ref.trace_path)
    state = (await jobs.read_job_states(shell, [running.ref]))[running.ref.command_id]
    assert state.running


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_a_process_an_ended_job_left_running_keeps_its_record_for_the_stop(
    shell, computer
):
    """A server started with ``&`` outlives its job, and the stop of an SSH
    computer ends what the job records name, so neither the discard nor the
    prune drops the record while it runs. The venv's Python, not a system
    binary, whose environment macOS's ps would hide from the proof."""
    mark = f"time.sleep({_marker()})"
    spec = computer.spec(f"{shlex.quote(sys.executable)} -c 'import time; {mark}' >/dev/null 2>&1 &")
    assert isinstance(await jobs.run_job(shell, spec, 30), jobs.Ended)

    def left() -> bool:
        return any(mark in line for line in _processes(""))

    await _until(left)
    old = time.time() - 3600
    os.utime(Path(spec.ref.state_dir, "reaped"), (old, old))
    others = [computer.spec("true") for _ in range(protocol._PRUNE_AT_DIRS)]
    for other in others:
        await jobs.run_job(shell, other, 30)
    assert os.path.exists(Path(spec.ref.state_dir, "pid"))

    await jobs.discard_jobs(shell, [spec.ref])
    assert os.path.exists(Path(spec.ref.state_dir, "pid"))

    # The stop reads every record, slowly where only ps can prove a group.
    for other in others:
        shutil.rmtree(other.ref.state_dir)
    cdir = Path(computer.root, "computer-state")
    cdir.mkdir()
    stop = stop_script(str(cdir), root=False, computer_root=computer.root)
    subprocess.run(["bash", "-c", stop], env={"PATH": _PATH}, check=True, timeout=30)
    await _until(lambda: not left())
    await jobs.discard_jobs(shell, [spec.ref])
    assert not os.path.exists(spec.ref.state_dir)


@pytest.mark.asyncio
async def test_bash_audit_script_evals_past_its_header(shell, computer):
    script = Path(computer.workspace.workspace, "audit.sh")
    command = "cat <<'EOF'\nheredoc $HOME\nEOF\necho \"quoted 'x'\"; echo $#"
    header = "\n".join(["#!/bin/bash"] + [f"# line {i}" for i in range(2, 7)])
    script.write_text(f"{header}\n{command}\n")
    outcome = await jobs.run_job(
        shell, computer.spec(execution._eval_after_header(str(script))), 30
    )
    assert outcome.output == "heredoc $HOME\nquoted 'x'\n0\n"


@pytest.mark.asyncio
async def test_bash_audit_script_that_is_gone_fails(shell, computer):
    outcome = await jobs.run_job(
        shell, computer.spec(execution._eval_after_header(f"{computer.root}/missing.sh")), 30
    )
    assert isinstance(outcome, jobs.Ended) and outcome.exit_code == 127


# -- A wait cut short by an arrival -------------------------------------------


def _arrives_after(seconds: float):
    at = time.monotonic() + seconds

    async def arrived() -> bool:
        return time.monotonic() >= at

    return arrived


async def _never() -> bool:
    return False


@pytest.mark.asyncio
async def test_a_quick_command_returns_from_its_launch_with_an_arrival_waiting(shell, computer):
    outcome = await jobs.run_job(shell, computer.spec("echo hi"), 300, until=_arrives_after(0))
    assert isinstance(outcome, jobs.Ended) and outcome.output == "hi\n"
    assert shell.calls == 1


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_an_arrival_cuts_the_wait_short_and_leaves_the_job_running(
    shell, computer, monkeypatch
):
    monkeypatch.setattr(jobs, "ARRIVAL_LAUNCH_S", 1)
    monkeypatch.setattr(jobs, "ARRIVAL_POLL_S", 0.2)
    gate = os.path.join(computer.root, "gate")
    spec = computer.spec(
        f"echo start; while [ ! -e {shlex.quote(gate)} ]; do sleep 0.05; done; echo end"
    )
    began = time.monotonic()
    outcome = await jobs.run_job(shell, spec, 300, until=_arrives_after(2))
    assert isinstance(outcome, jobs.Running) and outcome.woken
    assert time.monotonic() - began < 10

    # The given-up wait's shell may still be running: once released, the job
    # ending meanwhile is not reaped, so its log stays where the agent reads it.
    Path(gate).touch()
    await asyncio.sleep(1.5)
    assert Path(spec.ref.log_path).read_text() == "start\nend\n"
    assert not Path(spec.ref.state_dir, "reaped").exists()

    ended = await jobs.continue_job(shell, outcome, 5, until=_never)
    assert isinstance(ended, jobs.Ended) and ended.output == "start\nend\n"


@pytest.mark.asyncio
async def test_a_job_ending_as_the_arrival_comes_returns_ended(shell, computer, monkeypatch):
    monkeypatch.setattr(jobs, "ARRIVAL_LAUNCH_S", 1)
    spec = computer.spec("sleep 1.5; echo done")
    launched = await jobs.run_job(shell, spec, 0)
    await asyncio.sleep(2)
    # The arrival is read at once, before the wait exec answers.
    outcome = await jobs.continue_job(shell, launched, 30, until=_arrives_after(0))
    assert isinstance(outcome, jobs.Ended) and outcome.output == "done\n"


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_a_launch_still_waiting_leaves_the_log_of_a_job_stopped_under_it(shell, computer):
    """An exec given up can leave its shell waiting. The stop kept the log for
    whoever asks later, so that wait must not reap it into the job's state,
    which a prune removes."""
    spec = computer.spec("echo row 1; sleep 30")
    launch = asyncio.ensure_future(jobs.run_job(shell, spec, 20))
    log = Path(spec.ref.log_path)
    await _until(lambda: log.exists() and log.read_text() == "row 1\n")
    assert await jobs.stop_job(shell, spec.ref) is True
    await asyncio.wait_for(launch, 10)
    assert log.read_text() == "row 1\n"


@pytest.mark.asyncio
async def test_a_cancelled_wait_is_released(shell, computer):
    gate = os.path.join(computer.root, "gate")
    spec = computer.spec(f"while [ ! -e {shlex.quote(gate)} ]; do sleep 0.05; done; echo end")
    launched = await jobs.run_job(shell, spec, 0)
    wait = asyncio.ensure_future(jobs.continue_job(shell, launched, 30))
    await asyncio.sleep(1)
    wait.cancel()
    with pytest.raises(asyncio.CancelledError):
        await wait
    await asyncio.gather(*jobs._releasing)  # sent in the background
    Path(gate).touch()
    await _until(lambda: Path(spec.ref.log_path).read_text() == "end\n", 30)
    await asyncio.sleep(1)
    assert not Path(spec.ref.state_dir, "reaped").exists()


@pytest.mark.asyncio
async def test_a_report_takes_its_lock_and_leaves_none(shell, computer):
    spec = computer.spec("echo hi")
    outcome = await jobs.run_job(shell, spec, 5)
    assert isinstance(outcome, jobs.Ended) and outcome.output == "hi\n"
    assert not Path(spec.ref.state_dir, "rd").exists()


@pytest.mark.asyncio
async def test_a_report_lock_a_killed_shell_left_is_broken(shell, computer):
    spec = computer.spec("sleep 0.5; echo done")
    launched = await jobs.run_job(shell, spec, 0)
    Path(spec.ref.state_dir, "rd").mkdir()
    began = time.monotonic()
    outcome = await jobs.continue_job(shell, launched, 30)
    assert isinstance(outcome, jobs.Ended) and outcome.output == "done\n"
    assert time.monotonic() - began < 15
    assert not Path(spec.ref.state_dir, "rd").exists()


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_a_held_read_returns_as_soon_as_a_job_ends_and_stamps_no_wait(shell, computer):
    """The watcher's held exec: back within about a second of an end, not
    at the end of its hold, and not taken for a waiting call."""
    long = computer.spec(f"sleep 3{secrets.randbelow(10**6):06d}")
    short = computer.spec("sleep 1")
    await jobs.run_job(shell, long, 0)
    await jobs.run_job(shell, short, 0)
    waited = Path(short.ref.state_dir, "waited").stat().st_mtime

    began = time.monotonic()
    states = await jobs.read_job_states(shell, [long.ref, short.ref], hold_s=20)

    assert time.monotonic() - began < 5
    assert states[short.ref.command_id].exit_code == 0
    assert states[long.ref.command_id].running
    assert Path(short.ref.state_dir, "waited").stat().st_mtime == waited
    await jobs.end_jobs(shell, computer.layout.system_jobs, [long.ref.command_id], mark=True)


@pytest.mark.needs_host("ps")
@pytest.mark.asyncio
async def test_a_held_read_of_jobs_that_keep_running_returns_after_its_hold(shell, computer):
    spec = computer.spec(f"sleep 3{secrets.randbelow(10**6):06d}")
    await jobs.run_job(shell, spec, 0)

    began = time.monotonic()
    states = await jobs.read_job_states(shell, [spec.ref], hold_s=2)

    assert 1.5 <= time.monotonic() - began < 6
    assert states[spec.ref.command_id].running
    await jobs.end_jobs(shell, computer.layout.system_jobs, [spec.ref.command_id], mark=True)


@pytest.mark.asyncio
async def test_a_held_read_finds_a_job_killed_before_it_could_write_its_code(shell, computer):
    """The per-second look sees only the records a job writes; the full
    status every ten seconds proves the process gone."""
    spec = computer.spec(f"sleep 3{secrets.randbelow(10**6):06d}")
    await jobs.run_job(shell, spec, 0)
    record = Path(spec.ref.state_dir, "pid")
    for _ in range(100):
        if record.exists() and record.read_text().strip():
            break
        await asyncio.sleep(0.05)
    os.killpg(int(record.read_text().split()[0]), signal.SIGKILL)

    began = time.monotonic()
    state = (await jobs.read_job_states(shell, [spec.ref], hold_s=30))[spec.ref.command_id]

    assert time.monotonic() - began < 15
    assert state.vanished
