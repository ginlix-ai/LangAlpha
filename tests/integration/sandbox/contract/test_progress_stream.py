"""Contract: a live progress stream on each runtime's ``open_stream``.

The stream script runs as the runtime runs any streamed process: plain on a
cloud sandbox, framed (inside ``( ... ) &``) on an SSH machine and the local
provider, where ``$$`` names the shell around it. Either way its watchdog
must end its own ``tail`` after its life, and a FIFO among the files must
not hold it up before the watchdog starts.
"""

from __future__ import annotations

import asyncio
import secrets
import shlex

import pytest

from harness.core.sandbox.jobs import progress

from tests.integration.sandbox.contract.test_stream import _processes, stream_runtime  # noqa: F401

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="class")]


async def _ended_early(stream, when: str) -> None:
    """Fail on a stream that closed too soon, with how it ended."""
    try:
        status = await asyncio.wait_for(stream.wait(), 5)
    except TimeoutError:
        status = "still running"
    try:
        err = (await asyncio.wait_for(stream.stderr.read(4096), 1)).decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001 - the status is what matters
        err = f"({type(e).__name__})"
    pytest.fail(f"stream ended {when}: exit {status}, stderr {err!r}")


class TestProgressStream:
    async def test_a_stream_reads_its_files_and_ends_its_own_tail(self, stream_runtime):  # noqa: F811
        runtime = stream_runtime
        nonce = secrets.token_hex(8)
        root = f"/tmp/progress-contract-{nonce}"
        dirs = [f"{root}/a", f"{root}/fifo", f"{root}/gone"]
        made = await runtime.exec(
            f"mkdir -p {shlex.quote(dirs[0])} {shlex.quote(dirs[1])} && "
            f"mkfifo {shlex.quote(dirs[1])}/progress"
        )
        assert made.exit_code == 0, made.stdout
        split = progress.TailSplit(nonce, [f"{d}/progress" for d in dirs])
        stream = await runtime.open_stream(
            progress.progress_stream_script(dirs, nonce, life_s=5), keep_awake=False
        )
        try:
            seen: list[str] = []
            async with asyncio.timeout(30):
                while not split.started:
                    chunk = await stream.stdout.read(65536)
                    # A closed stream answers b"" without suspending, so the
                    # timeout could never run: fail here instead.
                    if not chunk:
                        await _ended_early(stream, "before its preamble")
                    split.feed(chunk)
                wrote = await runtime.exec(
                    f"echo '[x] 1/2' >> {shlex.quote(dirs[0])}/progress"
                )
                assert wrote.exit_code == 0
                while not seen:
                    chunk = await asyncio.wait_for(stream.stdout.read(65536), 5)
                    if not chunk:
                        await _ended_early(stream, "before its line")
                    seen += [p.line for p in split.feed(chunk) + split.flush()]
            assert seen == ["[x] 1/2"]
            # It ends itself after its life: its watchdog ends the tail, not
            # the shell around it.
            await asyncio.wait_for(stream.wait(), 30)
            # Bracketed, so the check's own command line never matches.
            assert await _processes(runtime, f"[t]ail .*{nonce}") == "0"
            # A job directory that is gone is never made again.
            assert (await runtime.exec(f"test -e {shlex.quote(dirs[2])}")).exit_code != 0
        finally:
            await stream.close()
            await runtime.exec(f"rm -rf {shlex.quote(root)}")
