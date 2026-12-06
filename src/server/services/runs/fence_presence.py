"""Keeps a server process that runs turns unfenced the only one serving.

A fenced process (``writer_guard``) holds each run's lock while it executes
the run, and recovery reaps a run only where that lock is free. An unfenced
one holds none, so every fenced process's scanner reads each of its live
runs as dead, and its own startup recovery, the proof of death being its
restart, is sound only with no other process serving. Which processes serve
no process can count from its own memory, nor from a setting it is told.

So every server process holds one advisory lock for its life, on a session
of its own in the app database every process shares: shared when fenced,
exclusive when not. An unfenced start beside any other process, or a fenced
start beside an unfenced one, is refused before recovery or any loop that
runs turns begins. A process whose session ends takes the lock again at
once. Where another process took it meanwhile in a way this one cannot
share, it stops serving, through the drain a SIGTERM starts. Where the
database cannot be reached, an unfenced process stops the same way after
``RETAKE_S``, and a fenced one keeps trying. Stopping would protect nothing
of a fenced process's: a run writes through the session that holds its
lock, so one whose session ended with the database writes nothing more,
and its recovery scan and its readiness wait until the lock is held again
(``retaking``). The session is this process's execution context; the lock
in Postgres is what every other process reads.

The lock keeps a second process from starting; it does not fence a write.
Between a session's end and its retake another process can take the lock
and run its recovery. A fenced process's runs whose sessions lived still
hold their own locks through that, so they are left for it to hand over as
it stops. An unfenced
process's hold none, on either side of the gap: its open turns are
finalized as lost while it still executes them, it goes on writing them
until its drain cancels them, and the process that took the lock may admit
a new turn on the same thread meanwhile; and where the unfenced process is
the one that took the lock, the scanner of the fenced one it displaced may
reap its new runs in the seconds before that one sees its own session has
ended. That window is why a
deployment of more than one process, or one that starts the new process
before the old one stops, runs fenced.

How long the lock outlives a holder: a session the server ends (a restart, a
failover, ``pg_terminate_backend``) is seen at once, since the holder waits
on its socket. A holder that vanishes (a lost node, a cut network) is given
up by both ends once TCP keepalives go unanswered, ``DEAD_PEER_S``, where
the session reaches Postgres directly. Through a session pooler the server's
keepalives probe the pooler, which is still there, so the pooler's own
keepalives toward its clients decide how long a vanished holder keeps the
lock, and every start out.
"""

from __future__ import annotations

import asyncio
import logging
import os
import secrets
import signal
import socket
from typing import Any

import psycopg

from src.server.database.pool import get_db_connection_string
from src.server.database.sql_fences import advisory_key

logger = logging.getLogger(__name__)

LOCK_KEY = advisory_key("runs", "fence_presence")

#: TCP keepalives on the lock's session, set on both ends: idle seconds
#: before the first probe, seconds between probes, probes unanswered before
#: the peer is taken for dead. Postgres's own default is the kernel's, about
#: two hours on Linux, through which a lost holder would keep every restart
#: of the deployment out.
KEEPALIVE_IDLE_S = 5
KEEPALIVE_INTERVAL_S = 5
KEEPALIVE_COUNT = 3
DEAD_PEER_S = KEEPALIVE_IDLE_S + KEEPALIVE_INTERVAL_S * KEEPALIVE_COUNT

#: How long a start waits for the lock: past a lost holder's ``DEAD_PEER_S``,
#: so a restart after one starts in one attempt.
CLAIM_WAIT_S = DEAD_PEER_S + 10.0
CLAIM_POLL_S = 0.5

#: How often a held session that has not ended is asked anyway, a backstop
#: to waiting on its socket.
CHECK_S = 5.0

#: How long an unfenced process whose session ended tries to take the lock
#: again before it stops serving, while the database cannot be reached.
RETAKE_S = 15.0

#: How often a process still trying to take the lock again says so.
RETAKE_NOTE_S = 30.0

#: The longest pause between two tries, which start a second apart: every
#: worker of a deployment tries at once while its database comes back.
RETAKE_PAUSE_MAX_S = 5.0

LISTEN_CHANNEL = "langalpha_fence_presence"

#: The sessions holding the lock, as ``pg_locks`` shows a lock on one bigint
#: key: its high 32 bits in ``classid``, its low 32 in ``objid``, 1 in
#: ``objsubid``.
_HOLDERS = """
    SELECT a.pid, a.application_name, a.client_addr::text, l.mode
    FROM pg_locks AS l JOIN pg_stat_activity AS a ON a.pid = l.pid
    WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
      AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
      AND l.classid::bigint = (%(k)s >> 32) & 4294967295
      AND l.objid::bigint = %(k)s & 4294967295
      AND a.pid <> pg_backend_pid()
"""


class FencePresenceRefused(RuntimeError):
    """Another server process makes this one's start unsafe."""


_conn: Any = None
_fenced: bool | None = None
_watch: asyncio.Task | None = None
_retaking = False


def retaking() -> bool:
    """True from this process's session ending until it holds the lock again.

    An unfenced process may start in that gap, and its live runs hold no
    lock, so a recovery scan would read them as dead. The scanner probes
    no run while this is true, and ``/health`` answers 503."""
    return _retaking


#: Tells this process's sessions from every other process's: a pid and a
#: host name repeat across containers, and a process ends the sessions that
#: carry its own name (``_end_own_stale``), so the name must be no one else's.
_RUN_TOKEN = secrets.token_urlsafe(12)

#: Postgres keeps this many bytes of an application name.
_NAME_BYTES = 63


def application_name() -> str:
    """What the lock's session calls itself, for an operator to find the
    process holding it: a token of this run, its pid, and the host. The host
    is what gives where the name is too long, from its start: a pod's name
    ends in what tells it from its siblings."""
    head = f"langalpha-server {_RUN_TOKEN} pid {os.getpid()}"
    host = socket.gethostname().encode("ascii", errors="ignore").decode()
    room = _NAME_BYTES - len(head) - 1
    return f"{head} {host[-room:]}" if host and room > 0 else head


def _kind(mode: str) -> str:
    return "fenced" if mode == "ShareLock" else "unfenced"


def _named(holders: list[tuple]) -> str:
    return ", ".join(
        f"{name or 'a session with no application name'} from {addr or 'a local socket'} ({_kind(mode)})"
        for _pid, name, addr, mode in holders
    ) or "a session that cannot be read"


async def _connect() -> Any:
    conn = await psycopg.AsyncConnection.connect(
        get_db_connection_string(),
        autocommit=True,
        connect_timeout=5,
        application_name=application_name(),
        keepalives=1,
        keepalives_idle=KEEPALIVE_IDLE_S,
        keepalives_interval=KEEPALIVE_INTERVAL_S,
        keepalives_count=KEEPALIVE_COUNT,
        tcp_user_timeout=DEAD_PEER_S * 1000,
    )
    try:
        async with conn.cursor() as cur:
            # The server's end gives a lost holder up as fast as the
            # holder's end gives the server up.
            await cur.execute(f"SET tcp_keepalives_idle = {KEEPALIVE_IDLE_S}")
            await cur.execute(f"SET tcp_keepalives_interval = {KEEPALIVE_INTERVAL_S}")
            await cur.execute(f"SET tcp_keepalives_count = {KEEPALIVE_COUNT}")
            await cur.execute(f"SET tcp_user_timeout = {DEAD_PEER_S * 1000}")
            await cur.execute("SHOW server_version_num")
            if int((await cur.fetchone())[0]) >= 140000:
                # The session sits idle for life: a server timeout must not
                # end it. The check is the server's backstop for a holder
                # gone while one of its statements runs.
                await cur.execute("SET idle_session_timeout = 0")
                await cur.execute(f"SET client_connection_check_interval = '{KEEPALIVE_INTERVAL_S}s'")
            await cur.execute(f"LISTEN {LISTEN_CHANNEL}")
    except BaseException:
        await conn.close()
        raise
    return conn


async def _open_and_take(fenced: bool) -> tuple[Any, list[tuple]]:
    """A session holding the lock, or no session and the other sessions
    holding it."""
    fn = "pg_try_advisory_lock_shared" if fenced else "pg_try_advisory_lock"
    conn = await _connect()
    try:
        async with conn.cursor() as cur:
            await cur.execute(f"SELECT {fn}(%s)", (LOCK_KEY,))
            if (await cur.fetchone())[0]:
                return conn, []
            await cur.execute(_HOLDERS, {"k": LOCK_KEY})
            holders = await cur.fetchall()
    except BaseException:
        await conn.close()
        raise
    await conn.close()
    return None, holders


async def _end_own_stale(holders: list[tuple]) -> bool:
    """End this process's own earlier sessions among ``holders``: one the
    server has not yet given up after a cut network holds the lock against
    the session that replaces it. True where it ended any. Another process's
    session, a restarted container's predecessor's included, is never ended:
    the server gives a lost one up within ``DEAD_PEER_S``."""
    mine = [pid for pid, name, _addr, _mode in holders if name == application_name()]
    if not mine:
        return False
    conn = await _connect()
    try:
        async with conn.cursor() as cur:
            for pid in mine:
                await cur.execute("SELECT pg_terminate_backend(%s)", (pid,))
    finally:
        await conn.close()
    return True


def _refusal(fenced: bool) -> str:
    if fenced:
        return (
            "a server process running turns without the WriterGuard fence holds this "
            "database: its live turns hold no run lock, so this process's recovery would "
            "finalize them as lost. Stop it, or give it the fence (a Postgres checkpointer "
            "in the same database as the app tables)"
        )
    return (
        "this process runs turns without the WriterGuard fence, which is safe only as "
        "the one server process on this database, and another holds it: this start's "
        "recovery would finalize that process's open turns without a probe. Use a "
        "Postgres checkpointer in the same database as the app tables, or run one process"
    )


async def claim(*, fenced: bool) -> None:
    """Hold the lock for this process's life, or refuse its start.

    Raises:
        FencePresenceRefused: Another process holds the lock in a way this
            one's kind cannot share.
    """
    global _conn, _fenced, _watch
    if _conn is not None and not _conn.closed:
        return
    loop = asyncio.get_running_loop()
    deadline = loop.time() + CLAIM_WAIT_S
    ended = False
    while True:
        conn, holders = await _open_and_take(fenced)
        if conn is not None:
            break
        if not ended and await _end_own_stale(holders):
            ended = True
            continue
        if loop.time() >= deadline:
            raise FencePresenceRefused(f"{_refusal(fenced)}. Held by {_named(holders)}.")
        await asyncio.sleep(CLAIM_POLL_S)
    _conn, _fenced = conn, fenced
    _watch = asyncio.create_task(_keep(), name="fence-presence")
    logger.info(
        "Holding the run fence presence lock (%s) as %r",
        "shared, fenced" if fenced else "exclusive, unfenced",
        application_name(),
    )


async def _until_lost(conn: Any) -> BaseException | None:
    """Wait on the session until it ends, and return why. Waiting on its
    notifications reads its socket, so a session the server ends is seen at
    once; a quiet one is asked every ``CHECK_S``."""
    try:
        while True:
            async for _ in conn.notifies(timeout=CHECK_S):
                pass
            await conn.execute("SELECT 1")
    except (psycopg.Error, OSError) as e:
        return e


async def _retake(fenced: bool) -> tuple[Any, str]:
    """A session holding the lock again, or None and why this process must
    stop. A fenced process is never stopped for a database it cannot reach,
    only for a holder it cannot share the lock with."""
    loop = asyncio.get_running_loop()
    started = noted = loop.time()
    pause = 1.0
    error: BaseException | None = None
    ended = False
    while fenced or loop.time() < started + RETAKE_S:
        try:
            conn, holders = await _open_and_take(fenced)
            if conn is not None:
                return conn, ""
            if not ended and await _end_own_stale(holders):
                ended = True
                continue
            others = [h for h in holders if h[1] != application_name()]
            if others:
                return None, _loss_hazard(fenced, others)
            error = None  # only this process's own session, not yet gone
        except (psycopg.Error, OSError) as e:
            error = e
        if loop.time() >= noted + RETAKE_NOTE_S:
            noted = loop.time()
            logger.warning(
                f"Run fence presence lock not taken again after {noted - started:.0f}s"
                f"{f' ({error})' if error else ''}; still trying"
            )
        await asyncio.sleep(pause)
        pause = min(pause * 2, RETAKE_PAUSE_MAX_S)
    return None, (
        f"its session ended and it could not be taken again in {RETAKE_S:.0f}s "
        f"({error or "this process's own ended session still held it"}); another process "
        f"may start beside this one meanwhile"
    )


def _loss_hazard(fenced: bool, holders: list[tuple]) -> str:
    """What serving on would do, now that ``holders`` took the lock while
    this process's session was gone."""
    held = _named(holders)
    if fenced:
        return (
            f"an unfenced process took it while this one's session was gone ({held}): its "
            f"live turns hold no run lock, so this process's periodic recovery scan would "
            f"finalize them as lost"
        )
    if all(mode == "ShareLock" for *_, mode in holders):
        return (
            f"fenced processes took it while this one's session was gone ({held}): this "
            f"process's live turns hold no run lock, so their recovery scans finalize them "
            f"as lost, and its checkpoint writes are unfenced beside theirs"
        )
    return (
        f"another unfenced process took it while this one's session was gone ({held}): "
        f"its startup recovery finalized this process's open turns without a probe, and "
        f"both write checkpoints unfenced"
    )


async def _keep() -> None:
    global _conn, _retaking
    while True:
        why = await _until_lost(_conn)
        _retaking = True
        logger.warning(f"Run fence presence lock lost with its session ({why}); taking it again")
        try:
            await _conn.close()
        except Exception:
            pass
        conn, hazard = await _retake(bool(_fenced))
        if conn is None:
            await _stop_serving(hazard)
            return
        _conn = conn
        _retaking = False
        logger.warning("Run fence presence lock taken again")


async def _stop_serving(hazard: str) -> None:
    """Stop this server the way a deploy stops it: SIGTERM starts the drain,
    which hands its turns over, and the shutdown after it. Under the
    multi-worker supervisor the supervisor is signalled, which stops every
    worker; one worker stopping alone would only be started again. The
    recovery scan is stopped here too, since the drain's grace runs before
    the lifespan would stop it, and after the signal, since a pass in flight
    may take its whole stop grace to end."""
    logger.error(f"Stopping this server: the run fence presence lock is gone, and {hazard}")
    supervised = os.environ.get("LANGALPHA_STARTUP_REFUSALS")
    os.kill(os.getppid() if supervised else os.getpid(), signal.SIGTERM)
    try:
        from src.server.services.runs.recovery import RecoveryScanner

        await RecoveryScanner.get_instance().stop()
    except Exception:
        logger.warning("Stopping the recovery scanner failed", exc_info=True)


async def release() -> None:
    """Let the lock go with its session, once nothing of this process's
    runs is left to finalize."""
    global _conn, _fenced, _watch, _retaking
    if _watch is not None:
        _watch.cancel()
        try:
            await _watch
        except BaseException:
            pass
        _watch = None
    _retaking = False
    if _conn is not None:
        try:
            await _conn.close()
        except Exception as e:
            logger.warning(f"Error closing the run fence presence session: {e}")
        _conn, _fenced = None, None
