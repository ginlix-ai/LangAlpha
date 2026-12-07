"""An unfenced start settles what it can and keeps trying the runs whose
lock was held: no periodic scan runs unfenced, so a run left once would stay
open, and its thread closed to new turns, until the next restart."""

import asyncio
from unittest.mock import AsyncMock, patch

import pytest

from src.server.services.runs import recovery
from src.server.services.runs.recovery import RecoveryScanner


class _Ledger:
    """Open runs, the locks other sessions hold on them, and a probe session."""

    def __init__(self, runs):
        self.open = {r: {"conversation_response_id": r, "conversation_thread_id": f"t-{r}"} for r in runs}
        self.held: set[str] = set()
        self.probes = 0

    async def list_open_runs(self):
        return list(self.open.values())

    async def session(self):
        self.probes += 1
        return self

    async def execute(self, sql, params=None):
        self._free = True
        if "pg_try_advisory_lock" in sql:
            self._free = params[0] not in self.held
        return self

    async def fetchone(self):
        return (self._free,)

    async def close(self):
        pass


@pytest.fixture
def ledger(monkeypatch):
    ledger = _Ledger(["dead", "held"])
    ledger.held.add("key-t-held")

    async def recover(self, run, run_id, thread_id):
        del ledger.open[run_id]
        return True

    monkeypatch.setattr(recovery.tl_db, "list_open_runs", ledger.list_open_runs)
    monkeypatch.setattr(recovery.sr_db, "list_open_task_runs", AsyncMock(return_value=[]))
    monkeypatch.setattr(RecoveryScanner, "heal_task_chains", AsyncMock())
    monkeypatch.setattr(RecoveryScanner, "settle_abandoned_usage", AsyncMock())
    monkeypatch.setattr(RecoveryScanner, "_recover_run", recover)
    monkeypatch.setattr(recovery, "get_recovery_scan_interval", lambda: 0.01)
    with (
        patch("src.server.database.pool.open_session_connection", ledger.session),
        patch("src.server.services.writer_guard.guard_enabled", lambda: False),
        patch("src.server.services.writer_guard.namespace_key", lambda thread, ns: f"key-{thread}"),
        patch("src.server.services.artifacts.comments.release_abandoned_claims", AsyncMock()),
    ):
        yield ledger


async def _until(done, tries=200):
    for _ in range(tries):
        if done():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("never happened")


@pytest.mark.asyncio
async def test_a_run_left_for_a_held_lock_is_recovered_once_the_lock_is_free(ledger):
    scanner = RecoveryScanner()

    assert await scanner.scan_once(assume_dead=True) == 1
    assert set(ledger.open) == {"held"}

    scanner.start()
    await _until(lambda: ledger.probes >= 3)
    assert set(ledger.open) == {"held"}  # still held: still left

    ledger.held.clear()
    await _until(lambda: not ledger.open)
    await _until(lambda: scanner._loop_task.done())
    await scanner.stop()


@pytest.mark.asyncio
async def test_a_run_opened_after_the_start_is_never_tried(ledger):
    scanner = RecoveryScanner()
    await scanner.scan_once(assume_dead=True)
    scanner.start()
    # This process's own turn: unfenced, it holds no lock, and it is live.
    ledger.open["mine"] = {"conversation_response_id": "mine", "conversation_thread_id": "t-mine"}
    ledger.held.clear()

    await _until(lambda: "held" not in ledger.open)
    await _until(lambda: scanner._loop_task.done())

    assert set(ledger.open) == {"mine"}
    await scanner.stop()


@pytest.mark.asyncio
async def test_a_start_that_settles_everything_runs_no_retry(ledger):
    ledger.held.clear()
    scanner = RecoveryScanner()

    assert await scanner.scan_once(assume_dead=True) == 2
    scanner.start()

    assert scanner._loop_task is None
