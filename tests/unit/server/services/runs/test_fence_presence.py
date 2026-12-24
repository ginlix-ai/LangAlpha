"""An unfenced server process starts only as the one on its database, and
nothing fenced starts beside it, read from one advisory lock every process
holds for its life: shared when fenced, exclusive when not. A process whose
session ends takes the lock again. It stops serving where another process
took it meanwhile, and an unfenced one also where the database stays out of
reach."""

import asyncio

import psycopg
import pytest

from src.server.services.runs import fence_presence


class _Postgres:
    """One advisory key's holders, as Postgres grants them."""

    def __init__(self):
        self.sessions: list["_Session"] = []
        self.reachable = True

    def take(self, session: "_Session", shared: bool) -> bool:
        others = [s for s in self.sessions if s.held is not None and not s.closed]
        if any(s.held is False for s in others) or (not shared and others):
            return False
        session.held = shared
        return True


class _Session:
    def __init__(self, db: _Postgres, name: str):
        self.db, self.name = db, name
        self.closed = False
        self.held: bool | None = None
        self._result = []

    def cursor(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, sql, params=None):
        if "pg_try_advisory_lock" in sql:
            self._result = [(self.db.take(self, "_shared" in sql),)]
        elif "pg_locks" in sql:
            self._result = [
                (i, s.name, "10.0.0.7/32", "ShareLock" if s.held else "ExclusiveLock")
                for i, s in enumerate(self.db.sessions)
                if s is not self and s.held is not None and not s.closed
            ]

    async def fetchone(self):
        return self._result[0]

    async def fetchall(self):
        return self._result

    async def close(self):
        self.closed = True


@pytest.fixture
def db(monkeypatch):
    db = _Postgres()
    names = iter(f"process {i}" for i in range(100))

    async def connect():
        if not db.reachable:
            raise psycopg.OperationalError("connection refused")
        session = _Session(db, next(names))
        db.sessions.append(session)
        return session

    monkeypatch.setattr(fence_presence, "_connect", connect)
    monkeypatch.setattr(fence_presence, "CLAIM_WAIT_S", 0)
    monkeypatch.setattr(fence_presence, "RETAKE_S", 0.3)
    monkeypatch.setattr(fence_presence.asyncio, "sleep", _no_wait)
    return db


_real_sleep = asyncio.sleep


async def _no_wait(_seconds):
    await _real_sleep(0)


async def _start(fenced: bool):
    """A process's claim, its held state handed back so another can claim."""
    await fence_presence.claim(fenced=fenced)
    fence_presence._watch.cancel()
    held = (fence_presence._conn, fence_presence._fenced)
    fence_presence._conn = fence_presence._fenced = fence_presence._watch = None
    return held


async def _stop(held):
    fence_presence._conn, fence_presence._fenced = held
    await fence_presence.release()


@pytest.mark.asyncio
async def test_fenced_processes_start_side_by_side_and_keep_an_unfenced_one_out(db):
    first, second = await _start(True), await _start(True)
    with pytest.raises(fence_presence.FencePresenceRefused, match=r"Held by process 0 from 10\.0\.0\.7/32 \(fenced\)"):
        await fence_presence.claim(fenced=False)
    await _stop(first)
    await _stop(second)
    await _stop(await _start(False))


@pytest.mark.asyncio
async def test_an_unfenced_process_keeps_every_other_out_until_it_stops(db):
    alone = await _start(False)
    for fenced in (True, False):
        with pytest.raises(fence_presence.FencePresenceRefused, match=r"\(unfenced\)"):
            await fence_presence.claim(fenced=fenced)
    await _stop(alone)
    await _stop(await _start(True))


@pytest.fixture
def lost(monkeypatch):
    """The held session ends once, at once; stopping the server is recorded."""
    stopped: list[str] = []
    ends = iter([None])

    async def until_lost(conn):
        try:
            next(ends)
        except StopIteration:
            await asyncio.Event().wait()  # held for good
        conn.closed = True
        return psycopg.OperationalError("terminating connection")

    async def stop_serving(hazard):
        stopped.append(hazard)

    monkeypatch.setattr(fence_presence, "_until_lost", until_lost)
    monkeypatch.setattr(fence_presence, "_stop_serving", stop_serving)
    return stopped


async def _settle():
    for _ in range(50):
        await _real_sleep(0)


@pytest.mark.asyncio
async def test_a_lost_session_is_taken_again_at_once(db, lost):
    await fence_presence.claim(fenced=False)
    first = fence_presence._conn
    await _settle()
    assert fence_presence._conn is not first and fence_presence._conn.held is False
    assert lost == []
    await fence_presence.release()


@pytest.mark.asyncio
async def test_a_process_whose_lock_another_took_meanwhile_stops_serving(db, lost):
    await fence_presence.claim(fenced=True)
    # The moment the session ends, an unfenced start takes the lock.
    intruder = _Session(db, "an unfenced start")
    db.sessions.append(intruder)
    fence_presence._conn.closed = True
    assert db.take(intruder, shared=False)
    await _settle()
    assert len(lost) == 1
    assert "an unfenced process took it" in lost[0] and "an unfenced start" in lost[0]
    assert "periodic recovery scan" in lost[0]
    await fence_presence.release()


@pytest.mark.asyncio
async def test_an_unfenced_process_that_cannot_reach_the_database_to_retake_stops_serving(db, lost):
    await fence_presence.claim(fenced=False)
    db.reachable = False
    for _ in range(20):
        await _real_sleep(0.05)
        if lost:
            break
    assert lost and "could not be taken again" in lost[0] and "connection refused" in lost[0]
    await fence_presence.release()


@pytest.mark.asyncio
async def test_a_fenced_process_outlasts_a_database_it_cannot_reach(db, lost):
    await fence_presence.claim(fenced=True)
    first = fence_presence._conn
    assert not fence_presence.retaking()
    db.reachable = False
    # Well past the unfenced limit.
    await _real_sleep(4 * fence_presence.RETAKE_S)
    assert lost == [] and fence_presence.retaking()
    db.reachable = True
    await _settle()
    assert lost == [] and not fence_presence.retaking()
    assert fence_presence._conn is not first and fence_presence._conn.held is True
    await fence_presence.release()


@pytest.mark.asyncio
async def test_a_fenced_process_stops_on_finding_an_unfenced_one_after_an_outage(db, lost):
    await fence_presence.claim(fenced=True)
    db.reachable = False
    await _real_sleep(4 * fence_presence.RETAKE_S)
    assert lost == []
    intruder = _Session(db, "an unfenced start")
    db.sessions.append(intruder)
    assert db.take(intruder, shared=False)
    db.reachable = True
    await _settle()
    assert len(lost) == 1 and "an unfenced process took it" in lost[0]
    # Still without the lock, so nothing of it scans on the way out.
    assert fence_presence.retaking()
    await fence_presence.release()
    assert not fence_presence.retaking()


@pytest.mark.asyncio
async def test_a_scan_pass_probes_no_further_run_once_the_session_has_ended(monkeypatch):
    from src.server.services.runs import recovery

    scanner = recovery.RecoveryScanner()
    probed: list[str] = []

    class Probe:
        async def execute(self, _sql, params):
            probed.append("probe")
            # The presence session ends while this run is looked at.
            monkeypatch.setattr(recovery.fence_presence, "retaking", lambda: True)

            class Held:
                async def fetchone(self):
                    return (False,)

            return Held()

    runs = [
        {"conversation_response_id": f"run-{i}", "conversation_thread_id": f"thread-{i}"}
        for i in range(3)
    ]
    monkeypatch.setattr(scanner, "_note_fenced", lambda *a: None)
    assert await scanner._scan(runs, Probe()) == 0
    assert probed == ["probe"]


@pytest.mark.asyncio
async def test_the_recovery_scan_waits_while_the_lock_is_being_taken_again(monkeypatch):
    from src.server.services.runs import recovery

    scanner = recovery.RecoveryScanner()
    passes = 0
    retaking = True

    async def scan_once():
        nonlocal passes
        passes += 1
        scanner._stop_event.set()

    monkeypatch.setattr(recovery, "get_recovery_scan_interval", lambda: 0.01)
    monkeypatch.setattr(recovery.fence_presence, "retaking", lambda: retaking)
    monkeypatch.setattr(scanner, "scan_once", scan_once)
    loop = asyncio.create_task(scanner._loop())
    await _real_sleep(0.1)
    assert passes == 0 and not loop.done()
    retaking = False
    await asyncio.wait_for(loop, timeout=2)
    assert passes == 1


def test_a_session_name_is_no_other_processs_and_keeps_the_end_of_the_host(monkeypatch):
    pod = "backend-7d9f8c6b5-x2x9k"
    monkeypatch.setattr(fence_presence.socket, "gethostname", lambda: "a-long-deployment-name-" * 3 + pod)
    mine = fence_presence.application_name()
    assert len(mine.encode()) <= 63 and mine.endswith(pod[-12:])
    assert f" pid {fence_presence.os.getpid()} " in mine
    # A container started from the same image has this one's pid and, cut to
    # fit, its host: only the token tells their sessions apart.
    monkeypatch.setattr(fence_presence, "_RUN_TOKEN", fence_presence.secrets.token_urlsafe(12))
    assert fence_presence.application_name() != mine
    assert len(fence_presence._RUN_TOKEN) >= 16


@pytest.mark.asyncio
async def test_health_is_503_while_the_lock_is_being_taken_again(monkeypatch):
    import json

    from src.server.app.utilities import health_check

    monkeypatch.setattr(fence_presence, "retaking", lambda: True)
    response = await health_check()
    assert response.status_code == 503
    body = json.loads(response.body)
    assert body["presence"] == "retaking" and body["draining"] is False
