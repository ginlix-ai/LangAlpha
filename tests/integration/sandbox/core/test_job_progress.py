"""Live progress on a real provider, read by the server's own follower: one
stream over every followed file where the runtime can stream, held reads
where it cannot or its kind says not to, published into an in-memory Redis
that runs the progress scripts as Redis would."""

from __future__ import annotations

import asyncio
import base64
import time
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, patch

import pytest

from harness.agent.host import JobAddress
from harness.core.sandbox.jobs import job_progress
from harness.core.sandbox.jobs import runner as jobs
from harness.core.sandbox.retry import RetryPolicy
from src.server.ports import thread_lifecycle_feed
from src.server.services.job_progress import registry
from src.server.services.job_progress.follower import Follower
from src.server.services.job_progress.pace import Pace
from tests.unit.server.services.job_progress_fakes import Cache

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="class")]

COMPUTER = "computer-1"
TOKEN = "lease-1"

_LOOP = (
    "python3 -c '\n"
    "import json, os, time\n"
    "p = os.environ[\"LANGALPHA_PROGRESS_FILE\"]\n"
    "for i in range(1, {n} + 1):\n"
    "    with open(p, \"a\") as f:\n"
    "        f.write(json.dumps({{\"id\": \"{slot}\", \"done\": i, \"total\": {n}}}) + \"\\n\")\n"
    "    time.sleep({every})\n"
    "'"
)


async def _launch(sandbox, n: int, slot: str = "", every: float = 0.25) -> jobs.Running:
    running = await sandbox.start_bash_job(_LOOP.format(n=n, slot=slot, every=every), wait_s=0)
    assert isinstance(running, jobs.Running), running
    return running


@asynccontextmanager
async def _followed(runtime, refs: list[jobs.JobRef], *, stream: bool = True):
    """The follower of a computer whose jobs are ``refs``, running."""
    cache = Cache()
    cache.client.strings[registry.lease_key(COMPUTER)] = TOKEN.encode()
    computer = {"status": "running", "provider_ref": "sbx-1", "kind": "docker"}

    @asynccontextmanager
    async def jobs_runtime(_computer):
        yield runtime

    with (
        patch.object(registry, "get_cache_client", return_value=cache),
        patch.object(thread_lifecycle_feed, "get_cache_client", return_value=cache),
        patch(
            "src.server.services.shared_workspaces.access.shared_org_of",
            new=AsyncMock(return_value=None),
        ),
        patch("src.server.database.computer.get_computer", new=AsyncMock(return_value=computer)),
        patch("src.server.services.commands.control.computer_jobs_runtime", new=jobs_runtime),
        patch.object(Pace, "of", return_value=Pace(1.0, 20.0, stream)),
    ):
        for ref in refs:
            await registry.follow(
                JobAddress(
                    command_id=ref.command_id,
                    computer_id=COMPUTER,
                    job_ref=ref.to_dict(),
                    thread_id="thread-1",
                    user_id="user-1",
                )
            )
        task = asyncio.ensure_future(Follower(COMPUTER, TOKEN).run())
        try:
            yield cache
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


def _records(cache: Cache, ref: jobs.JobRef) -> list[dict]:
    return [r for e in cache.client.events(ref.command_id) for r in e["records"]]


def _counts(cache: Cache, ref: jobs.JobRef) -> list[float]:
    """The done counts a job has reported, in order. A record need not carry
    one: a slot can report a percentage or a message alone."""
    return [r["done"] for r in _records(cache, ref) if "done" in r]


async def _until(check, timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    while not check():
        assert time.monotonic() < deadline, "not reached in time"
        await asyncio.sleep(0.1)


class TestJobProgress:
    @pytest.mark.parametrize("stream", [True, False], ids=["stream", "held-reads"])
    async def test_one_follower_reads_every_job_on_the_computer(self, shared_sandbox, stream):
        a = await _launch(shared_sandbox, 20, "a")
        b = await _launch(shared_sandbox, 12, "b", every=0.4)
        async with _followed(shared_sandbox.runtime, [a.ref, b.ref], stream=stream) as cache:
            for running, n in ((a, 20), (b, 12)):
                await _until(lambda: _counts(cache, running.ref)[-1:] == [n])
                done = _counts(cache, running.ref)
                # Forward only, never a slot moved back.
                assert done == sorted(done)

    async def test_the_python_helper_writes_what_the_follower_reads(self, shared_sandbox):
        # This fixture runs no asset sync, so the helper is shipped here.
        src = base64.b64encode(open(job_progress.__file__, "rb").read()).decode()
        await shared_sandbox._exec_call(
            "mkdir -p /tmp/progresspkg/job_progress && "
            f"echo {src} | base64 -d > /tmp/progresspkg/job_progress/__init__.py",
            timeout=30,
            retry_policy=RetryPolicy.SAFE,
        )
        code = (
            "import sys, time\n"
            "sys.path.insert(0, '/tmp/progresspkg')\n"
            "from job_progress import update\n"
            "for i in range(1, 41):\n"
            "    update('bt', kind='demo.backtest', done=i, total=40, label='Backtest',\n"
            "           data={'nav': [1 + i / 100]})\n"
            "    time.sleep(0.1)\n"
            "update('bt', kind='demo.backtest', done=40, total=40, state='done')\n"
        )
        running = await shared_sandbox.start_code_job(code, wait_s=0)
        assert isinstance(running, jobs.Running), running
        async with _followed(shared_sandbox.runtime, [running.ref]) as cache:
            await _until(lambda: any(r.get("state") == "done" for r in _records(cache, running.ref)))
            records = _records(cache, running.ref)
        assert all(r["kind"] == "demo.backtest" for r in records)
        # Forty updates at ten a second: the helper paces them to 4 a second.
        assert len(records) < 40
        # The snapshot keeps the slot's last data, which its last line left out.
        (kept,) = [rec for _, rec in cache.client.kept][-1:]
        assert kept["state"] == "done" and kept["data"] == {"nav": [1.4]}
