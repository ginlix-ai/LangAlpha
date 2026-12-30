"""The gateway's SSH server: the tunnels' open logins and forwards, their
liveness in the database, and the dials to them. What one connection may do
once it logs in is ``login``'s."""

from __future__ import annotations

import asyncio
import logging
import signal
import sys
import weakref
from datetime import datetime, timezone
from typing import NoReturn

import asyncssh
from psycopg import AsyncConnection
from websockets.asyncio.server import Server as WebSocketServer

from src.config.logging_config import configure_logging
from src.config.settings import ssh_gateway_wss_listen_enabled
from src.server.database import ssh_tunnels as tunnels_db
from src.config.encryption import check_key_at_boot, encryption_configured
from src.server.database.pool import get_db_connection, get_or_create_pool
from src.server.contracts import tunnel_health
from src.server.ssh_gateway import admission, algorithms, websocket
from src.server.ssh_gateway.admission import Admission
from src.server.ssh_gateway.control import Controls, ControlSession
from src.server.ssh_gateway.endings import LOST, Ending, tunnel_event
from src.server.ssh_gateway.login import LOGIN_TIMEOUT_S, Forward, Login
from src.server.ssh_gateway.relay import AbandonedOpens, open_relay
from src.server.ssh_gateway.tally import Tally
from src.server.services.ssh_tunnels import (
    GatewayAddress,
    gateway_dial_listen,
    gateway_dialer_key,
    gateway_host_key,
    gateway_listen,
)

logger = logging.getLogger(__name__)

# asyncssh logs every channel and auth attempt at INFO; the gateway logs its
# own line per tunnel and per refused login instead. An explicit level set by
# the deployment is left alone.
if logging.getLogger("asyncssh").level == logging.NOTSET:
    logging.getLogger("asyncssh").setLevel(logging.WARNING)

# A machine that went away without closing its connection (asleep, unplugged,
# off the network) is given up on after about interval x (count + 1) seconds
# of silence, so its tunnel reads as down and a dial to it fails at once
# rather than wait out the channel-open timeout. Silence is literal: asyncssh
# restarts the interval on every byte received, so a machine busy sending,
# whose keepalive replies queue behind its data, stays up. A live machine
# answers a keepalive within a round trip.
KEEPALIVE_INTERVAL_S = 15
KEEPALIVE_COUNT_MAX = 2
# A machine that reconnected before its old connection timed out holds both
# for a while, and dials go to the newest. Past this many logins the oldest is
# closed, so a machine stuck reconnecting, or a tunnel's key used to open
# logins that never forward, cannot pile connections up.
MAX_CONNECTIONS_PER_TUNNEL = 4
# How long a shutdown waits for connections to close and writes to land.
_SHUTDOWN_GRACE_S = 5
# A lock session that does not answer in this long is taken as gone: Postgres
# may already have ended it, and freed the lock for another gateway.
_LOCK_CHECK_TIMEOUT_S = 10
# Every machine connects again at once when the gateway restarts. asyncio's
# default backlog of 100 drops the rest of such a burst, and a dropped machine
# waits out TCP's retries, past its own connect timeout in the worst case. The
# kernel caps this at net.core.somaxconn.
_LISTEN_BACKLOG = 4096
# An unspecified address means every address, on both families: asyncio binds
# "0.0.0.0" for IPv4 alone, and a machine may only have a route over IPv6.
_ANY_ADDRESS = frozenset({"0.0.0.0", "::"})
# How long a failed dial waits to learn why before saying not connected.
_DIAL_LOOKUP_TIMEOUT_S = 3


class Gateway:
    """The open tunnels, and their liveness as the workers read it."""

    def __init__(self, dialer_key: asyncssh.SSHKey) -> None:
        self.dialer_key = dialer_key
        # Per tunnel id, oldest first.
        self._forwards: dict[str, list[Forward]] = {}
        self._logins: dict[str, list[Login]] = {}
        self._connections: set[asyncssh.SSHServerConnection] = set()
        self._abandoned = AbandonedOpens(self._answered_late)
        # Connections on the machines' address not logged in yet.
        self._admission = Admission()
        self._refused_logins = Tally(logger, logging.INFO, "Refused %d logins")
        # The tunnels this run wrote connected and has not written down since:
        # a forward refused before its connect landed has nothing to undo.
        self._marked_up: set[str] = set()
        # The login dials last went to, per tunnel whose forwards are all
        # closed or connecting: why it ended is why the tunnel went down,
        # not why a login dials never reached ended.
        self._last_dialed: dict[str, Login] = {}
        # Held by a login while it looks its tunnel up.
        self.login_lookups = asyncio.Semaphore(admission.login_lookup_slots())
        # Held by a failed dial while it reads why.
        self._dial_lookups = asyncio.Semaphore(admission.dial_lookup_slots())
        # One lock per tunnel with a liveness write in flight, so the
        # disconnect of a connection that just closed cannot land after the
        # connect of the one that replaced it.
        self._locks: weakref.WeakValueDictionary[str, asyncio.Lock] = (
            weakref.WeakValueDictionary()
        )
        self._writes: set[asyncio.Task[None]] = set()
        # Set once the previous run's tunnels are marked down, which a
        # forward's connect waits for, so that sweep cannot land on it.
        self._swept = asyncio.Event()
        self._lock_lost = False
        self._stopping = False
        self.controls = Controls(
            lock=self._lock,
            spawn=self._spawn,
            # A share of its own, so a machine that talks a lot never holds
            # up another's login; sized as the dials', a share they also need.
            lookups=asyncio.Semaphore(admission.dial_lookup_slots()),
            session_of=self._control_of,
            login_of=self._dialed_login,
            tunnels=lambda: self._forwards.keys(),
        )

    # -- Connections ----------------------------------------------------------

    def connection_made(
        self, conn: asyncssh.SSHServerConnection, *, checked: bool = True
    ) -> bool:
        """Take a new connection; False for one to close unanswered.

        ``checked`` is False on the machines' address, where anyone may
        connect: those are admitted (see ``admission``) and count against its
        caps until their login completes.
        """
        if not checked and not self._admission.admit(conn):
            return False
        self._connections.add(conn)
        return True

    def logged_in(self, conn: asyncssh.SSHServerConnection) -> None:
        self._admission.release(conn)

    def login_refused(self, why: str, example: str) -> None:
        self._refused_logins.add(why, example)

    def connection_lost(self, conn: asyncssh.SSHServerConnection) -> None:
        self._connections.discard(conn)
        self._admission.release(conn)

    # -- Machines' logins -------------------------------------------------------

    def login_completed(self, login: Login) -> None:
        """Count a machine's login; past the cap, close its tunnel's oldest.

        Counted at login rather than at the forward: a login that never asks
        for one holds a file all the same.
        """
        logins = self._logins.setdefault(login.tunnel_id, [])
        logins.append(login)
        if len(logins) > MAX_CONNECTIONS_PER_TUNNEL:
            logger.info(
                "Tunnel %s has more than %d connections; closing the oldest",
                login.tunnel_id,
                MAX_CONNECTIONS_PER_TUNNEL,
            )
            self.close_login(logins[0], Ending.EVICTED)

    def login_lost(self, login: Login) -> None:
        logins = self._logins.get(login.tunnel_id)
        if not logins or login not in logins:
            return
        logins.remove(login)
        if not logins:
            del self._logins[login.tunnel_id]

    def close_login(self, login: Login, cause: Ending | None) -> None:
        """Close one of a tunnel's logins, uncounted and its forward unlisted
        now: asyncssh reports the close a loop turn later.

        ``cause`` when the gateway chose the close; None when the login's
        loss explains it: asyncssh closed its forward, or its machine said
        farewell and never closed.
        A machine whose tunnel was removed is told so first, so its helper
        stops rather than connect again.
        """
        if cause is not None:
            login.ending.close_for(cause)
        told = (
            cause is Ending.REMOVED
            and login.control is not None
            and login.control.send({"type": "removed"})
        )
        self.login_lost(login)
        if login.forward is not None:
            self.forward_closed(login.forward)
        if told and login.control is not None:
            self._spawn(login.control.close_when_gone(login.conn.close))
        else:
            login.conn.close()

    # -- Forwards ---------------------------------------------------------------

    def _lock(self, tunnel_id: str) -> asyncio.Lock:
        lock = self._locks.get(tunnel_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[tunnel_id] = lock
        return lock

    async def add_forward(self, fwd: Forward) -> bool:
        """Record a machine's forward; False when it is refused.

        The forward is listed before the connect is written, so a disconnect
        written meanwhile for the tunnel's previous connection sees it and
        stands down.
        """
        tunnel_id = fwd.tunnel_id
        self._forwards.setdefault(tunnel_id, []).append(fwd)
        exists: bool | None
        await self._swept.wait()
        async with self._lock(tunnel_id):
            if fwd not in self._forwards.get(tunnel_id, ()):
                # Closed while it waited, and its disconnect may have gone
                # first: a connect written now would outlive the forward.
                return False
            try:
                exists = await tunnels_db.mark_connected(tunnel_id)
            except Exception as e:
                logger.warning(
                    "Refused the forward of tunnel %s: recording it as "
                    "connected failed: %s",
                    tunnel_id,
                    e,
                )
                exists = None
                # The write may have landed before it failed, clearing the
                # row's health; writing the word again costs nothing.
                self.controls.connected(tunnel_id, cleared=False)
            if exists:
                self._marked_up.add(tunnel_id)
                tunnel_event("connected", tunnel_id)
                # The connect cleared the row's health, whichever login
                # dials go to once this settles.
                self.controls.connected(tunnel_id)
        if fwd not in self._forwards.get(tunnel_id, ()):
            return False  # its connection closed while the write was out
        if not exists:
            if exists is False:
                logger.info(
                    "Refused the forward of tunnel %s: it was removed", tunnel_id
                )
            self.forward_closed(fwd)
            return False
        fwd.ready = True
        self._last_dialed.pop(tunnel_id, None)
        # Only now that dials reach the machine, so a turn it starts finds it.
        self._spawn(self._release_waiting(tunnel_id))
        # Dials go to this login now, and its row is its own word, none yet.
        self.controls.sync(tunnel_id)
        logger.info(
            "Tunnel %s up (%d connected)", tunnel_id, len(self._forwards[tunnel_id])
        )
        return True

    @staticmethod
    async def _release_waiting(tunnel_id: str) -> None:
        """Start the turns that wait for this machine."""
        try:
            if released := await tunnels_db.release_waiting_turns(tunnel_id):
                logger.info("Tunnel %s is back: %d turn(s) due", tunnel_id, released)
        except Exception as e:  # noqa: BLE001 - the drainer's sweep finds them
            logger.warning("Could not release the turns of tunnel %s: %s", tunnel_id, e)

    def forward_closed(self, fwd: Forward) -> None:
        """Forget a forward; when it was its tunnel's last, mark the tunnel down.

        Called by asyncssh on a connection's close and again by the login's own
        teardown, so a second call does nothing.
        """
        tunnel_id = fwd.tunnel_id
        forwards = self._forwards.get(tunnel_id)
        if not forwards or fwd not in forwards:
            return
        told = self._control_of(tunnel_id)
        if self._dialed_login(tunnel_id) is fwd.login:
            self._last_dialed[tunnel_id] = fwd.login
        forwards.remove(fwd)
        if not forwards:
            del self._forwards[tunnel_id]
        if self._stopping:
            return
        if fwd.ready:
            logger.info("Tunnel %s down (%d connected)", tunnel_id, len(forwards))
        if self._dialed_login(tunnel_id) is not None:
            self._last_dialed.pop(tunnel_id, None)
        if not forwards:
            ended = self._last_dialed.pop(tunnel_id, fwd.login)
            self._spawn(self._write_disconnected(tunnel_id, ended))
        # The row holds the word of the login dials go to, which may have
        # changed, or of this one's connect, which cleared it.
        self.controls.sync(tunnel_id)
        if forwards and self._control_of(tunnel_id) not in (None, told):
            # Dials go back to an older login, whose channel missed what was
            # sent to this one, or never had a channel to take it.
            self.controls.reconcile_tunnel(tunnel_id)

    async def _write_disconnected(self, tunnel_id: str, login: Login) -> None:
        """Mark the tunnel down, with why its last connection ended.

        The cause is taken before anything is awaited, and is known by then:
        the gateway records its own before it closes a login, and asyncssh
        reports a connection's loss in the same call that closes its forward
        (``Login.forward_cancelled``), before this task first runs.
        """
        cause, error = login.ending.cause()
        async with self._lock(tunnel_id):
            if tunnel_id in self._forwards:
                return  # the machine came back meanwhile
            if tunnel_id not in self._marked_up:
                return  # no forward of it was written connected
            self._marked_up.discard(tunnel_id)
            try:
                await tunnels_db.mark_disconnected(tunnel_id, dropped=cause in LOST)
                tunnel_event("disconnected", tunnel_id, cause=cause, error=error)
            except Exception as e:
                # The row stops being refreshed, so it lapses on its own.
                logger.warning("Could not record tunnel %s as down: %s", tunnel_id, e)

    def _spawn(self, coro) -> None:
        task = asyncio.ensure_future(coro)
        self._writes.add(task)
        task.add_done_callback(self._writes.discard)

    def _drop(self, tunnel_id: str, why: str, cause: Ending) -> None:
        logins = list(self._logins.get(tunnel_id, ()))
        if logins:
            logger.info("Closing tunnel %s: %s", tunnel_id, why)
        for login in logins:
            self.close_login(login, cause)

    # -- Dials ------------------------------------------------------------------

    def _ready_forward(self, tunnel_id: str) -> Forward | None:
        """The forward dials to the tunnel go to: its newest that is up."""
        forwards = self._forwards.get(tunnel_id, ())
        return next((f for f in reversed(forwards) if f.ready), None)

    def _dialed_login(self, tunnel_id: str) -> Login | None:
        """The login dials to the tunnel go to, or None with none up."""
        fwd = self._ready_forward(tunnel_id)
        return fwd.login if fwd is not None else None

    def _control_of(self, tunnel_id: str) -> ControlSession | None:
        """The control channel a tunnel is told things on: that of the login
        its dials go to."""
        fwd = self._ready_forward(tunnel_id)
        return fwd.login.control if fwd is not None else None

    def dial(
        self,
        dialer_conn: asyncssh.SSHServerConnection,
        tunnel_id: str,
        orig_host: str,
        orig_port: int,
    ):
        """A worker's channel to a machine, as asyncssh takes it from
        ``connection_requested``.

        The answer is awaitable: asyncssh confirms the worker's channel only
        once it yields, so the forwarded-tcpip channel opens on the machine's
        connection first, and a machine that refuses it fails the worker's open
        with the machine's own reason.

        A tunnel with no connection open fails it too, with why (see
        ``_unanswered``).
        """
        fwd = self._ready_forward(tunnel_id)
        if fwd is None:
            return self._unanswered(tunnel_id)
        return open_relay(fwd, dialer_conn, orig_host, orig_port, self._abandoned)

    def _answered_late(self, fwd: Forward) -> None:
        self._spawn(self._write_slow(fwd))

    async def _write_slow(self, fwd: Forward) -> None:
        """Mark the tunnel's machine slow, unless dials go to a newer
        connection of it by now, which a late answer on this one says
        nothing of."""
        tunnel_id = fwd.tunnel_id
        async with self._lock(tunnel_id):
            if self._ready_forward(tunnel_id) is not fwd:
                return
            try:
                # A newer connection's own write waits for this one.
                async with asyncio.timeout(LOGIN_TIMEOUT_S):
                    await tunnels_db.mark_slow(tunnel_id)
            except Exception as e:
                logger.warning("Could not record tunnel %s as slow: %s", tunnel_id, e)

    async def _unanswered(self, tunnel_id: str) -> NoReturn:
        """Fail a dial to a tunnel with no connection open, saying why as
        its row does (``tunnel_health.dial_refusal``).

        The row is read in a small share of the pool of its own and briefly,
        since a worker may dial a machine that is away every second: a read
        that cannot be had answers not connected, as every dial did before.

        Raises:
            asyncssh.ChannelOpenError: Always.
        """
        try:
            async with asyncio.timeout(_DIAL_LOOKUP_TIMEOUT_S):
                async with self._dial_lookups:
                    row = await tunnels_db.get_tunnel(tunnel_id)
        except Exception as e:
            logger.warning(
                "Could not read tunnel %s for a failed dial: %r", tunnel_id, e
            )
            row = None
        reason = tunnel_health.dial_refusal(row, datetime.now(timezone.utc))
        raise asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, reason)

    async def supersede(self, tunnel_id: str) -> bool:
        """Record that a newer pairing of the tunnel's machine superseded it;
        False when that could not be written.

        A machine causes the write, so it takes the machines' share of the
        pool, as a login's lookup does, and leaves the rest to the liveness
        writes that keep every tunnel up.
        """
        try:
            async with asyncio.timeout(LOGIN_TIMEOUT_S):
                async with self.login_lookups:
                    await tunnels_db.mark_superseded(tunnel_id)
        except Exception as e:
            logger.warning("Could not record tunnel %s as superseded: %r", tunnel_id, e)
            return False
        logger.info("Tunnel %s superseded: its machine paired again", tunnel_id)
        for login in self._logins.get(tunnel_id, ()):
            login.ending.superseded = True
        tunnel_event("superseded", tunnel_id)
        return True

    # -- Heartbeat --------------------------------------------------------------

    async def _heartbeat(self, lock_conn: AsyncConnection, stop: asyncio.Event) -> None:
        """Keep the gateway's own row and the open tunnels' rows fresh, and
        close any tunnel whose row is gone.

        A deleted row is how a removed computer's tunnel ends: the workers
        delete it, and the gateway is the one holding the connection.

        The gateway's lock lasts only as long as its session. Once a Postgres
        restart or a reset connection ends it, a second gateway may start and
        write liveness too, so this one stops, to exit non-zero and be
        restarted to take the lock again.
        """
        while True:
            await asyncio.sleep(tunnels_db.HEARTBEAT.total_seconds())
            try:
                async with asyncio.timeout(_LOCK_CHECK_TIMEOUT_S):
                    await tunnels_db.check_gateway_lock(lock_conn)
            except Exception as e:
                logger.error("Lost the tunnel gateway's database lock; stopping: %r", e)
                self._lock_lost = True
                stop.set()
                return
            tunnel_ids = list(self._forwards)
            try:
                existing = await tunnels_db.gateway_beat(tunnel_ids)
            except Exception as e:
                logger.warning(
                    "Could not refresh the gateway and %d open tunnels: %s",
                    len(tunnel_ids),
                    e,
                )
                continue
            for tunnel_id in tunnel_ids:
                if tunnel_id not in existing:
                    self._drop(tunnel_id, "it was removed", Ending.REMOVED)

    # -- Serving ----------------------------------------------------------------

    async def listen(
        self, host_key: asyncssh.SSHKey, kex_algs: list[str]
    ) -> list[asyncssh.SSHAcceptor | WebSocketServer]:
        """Bind the gateway's addresses, offering ``kex_algs``
        (``algorithms.kex_algs``); logins are taken from here on.

        With ``SSH_GATEWAY_DIAL_LISTEN`` set, the workers' login has an
        address of its own, one the deployment keeps off the internet, and
        the machines' address refuses it: a copy of the dialer key is then of
        no use from outside. Without it, one address takes both.

        Raises:
            OSError: An address could not be bound.
        """
        dial_address = gateway_dial_listen()
        machine = gateway_listen()
        acceptors: list[asyncssh.SSHAcceptor | WebSocketServer] = [
            await self._listen(host_key, machine, kex_algs, dialer=dial_address is None)
        ]
        try:
            if dial_address is not None:
                acceptors.append(
                    await self._listen(host_key, dial_address, kex_algs, machines=False)
                )
            if ssh_gateway_wss_listen_enabled():
                options = self._ssh_options(host_key, kex_algs)
                acceptors.append(await websocket.listener(8023, self, options))
        except BaseException:
            for acceptor in acceptors:
                acceptor.close()
            raise
        return acceptors

    @staticmethod
    def _ssh_options(host_key: asyncssh.SSHKey, kex_algs: list[str]):
        return asyncssh.SSHServerConnectionOptions(
            server_host_keys=[host_key],
            config=None,
            login_timeout=LOGIN_TIMEOUT_S,
            kex_algs=kex_algs,
            encryption_algs=list(algorithms.ENCRYPTION_ALGS),
            mac_algs=list(algorithms.MAC_ALGS),
            compression_algs=["none"],
            keepalive_interval=KEEPALIVE_INTERVAL_S,
            keepalive_count_max=KEEPALIVE_COUNT_MAX,
            public_key_auth=True,
            password_auth=False,
            kbdint_auth=False,
            host_based_auth=False,
            gss_host=None,
            gss_kex=False,
            gss_auth=False,
            authorized_client_keys=None,
            x509_trusted_certs=None,
            allow_pty=False,
            agent_forwarding=False,
            x11_forwarding=False,
            sftp_factory=None,
            allow_scp=False,
        )

    async def _listen(
        self,
        host_key: asyncssh.SSHKey,
        address: GatewayAddress,
        kex_algs: list[str],
        *,
        dialer: bool = True,
        machines: bool = True,
    ) -> asyncssh.SSHAcceptor:
        if machines:
            admission.require_hooks()
        host = "" if address.host in _ANY_ADDRESS else address.host
        acceptor = await asyncssh.listen(
            host,
            address.port,
            backlog=_LISTEN_BACKLOG,
            server_factory=lambda: Login(self, dialer=dialer, machines=machines),
            options=self._ssh_options(host_key, kex_algs),
        )
        bound = ", ".join(_bound(a) for a in acceptor.get_addresses())
        takes = {(True, True): "machines and the workers", (False, True): "machines"}
        takes = takes.get((dialer, machines), "the workers")
        logger.info("Tunnel gateway listening on %s for %s", bound, takes)
        return acceptor

    async def serve(
        self,
        acceptors: list[asyncssh.SSHAcceptor | WebSocketServer],
        stop: asyncio.Event,
        lock_conn: AsyncConnection,
    ) -> bool:
        """Serve what *acceptors* take until *stop* is set, then close it all.

        Marks the previous run's tunnels down first, with this run's start,
        only now that this run holds the address: a gateway that cannot bind
        writes nothing. False when the gateway stopped for losing the lock
        held on *lock_conn*.
        """
        heartbeat: asyncio.Task[None] | None = None
        listener: asyncio.Task[None] | None = None
        try:
            closed = await tunnels_db.gateway_started()
            tunnel_event("gateway_start")
            if closed:
                logger.info("Marked %d tunnels down from the previous run", closed)
            self._swept.set()
            heartbeat = asyncio.create_task(self._heartbeat(lock_conn, stop))
            listener = asyncio.create_task(self.controls.listen())
            await stop.wait()
        finally:
            self._stopping = True
            for task in (heartbeat, listener):
                if task is not None:
                    task.cancel()
            for acceptor in acceptors:
                acceptor.close()
            await self._shutdown()
        return not self._lock_lost

    async def _shutdown(self) -> None:
        conns = list(self._connections)
        logger.info("Tunnel gateway stopping; closing %d connections", len(conns))
        for logins in self._logins.values():
            for login in logins:
                login.ending.close_for(Ending.GATEWAY_STOPPING)
        for conn in conns:
            conn.close()
        # Liveness is written for every tunnel at once below; each machine's
        # session still ends here, with why.
        for tunnel_id in sorted(self._marked_up):
            tunnel_event("disconnected", tunnel_id, cause=Ending.GATEWAY_STOPPING)
        pending = [conn.wait_closed() for conn in conns]
        pending += list(self._writes)
        if pending:
            await asyncio.wait(
                [asyncio.ensure_future(p) for p in pending], timeout=_SHUTDOWN_GRACE_S
            )
        if self._lock_lost:
            # The tunnels up now may be another gateway's, which took the
            # lock; whichever gateway holds it next marks this run's down.
            return
        try:
            await tunnels_db.gateway_stopped()
            tunnel_event("gateway_stop")
        except Exception as e:
            logger.warning("Could not mark the tunnels down at shutdown: %s", e)


def _bound(addr: tuple) -> str:
    host, port = addr[0], addr[1]
    return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"


async def _run(kex_algs: list[str]) -> int:
    pool = get_or_create_pool()
    await pool.open(wait=True)
    try:
        # Held for the life of the process, so one pooled connection is the
        # lock's; the lock ends with its session when the pool closes.
        async with get_db_connection() as lock_conn:
            if not await tunnels_db.try_gateway_lock(lock_conn):
                logger.error("Another tunnel gateway holds this database")
                return 1
            _, host_private = await gateway_host_key()
            dialer_public, _ = await gateway_dialer_key()
            gateway = Gateway(asyncssh.import_public_key(dialer_public))
            try:
                acceptors = await gateway.listen(
                    asyncssh.import_private_key(host_private), kex_algs
                )
            except OSError as e:
                logger.error("Tunnel gateway could not listen: %s", e)
                return 1
            stop = asyncio.Event()
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.add_signal_handler(sig, stop.set)
            if not await gateway.serve(acceptors, stop, lock_conn):
                return 1
    finally:
        await pool.close()
    logger.info("Tunnel gateway stopped")
    return 0


def main() -> None:
    configure_logging()
    if not encryption_configured():
        # The gateway's keys are kept encrypted, as the workers read them.
        logger.error("BYOK_ENCRYPTION_KEY is not set; the tunnel gateway needs it")
        sys.exit(1)
    try:
        # It decrypts what the backend does, so it takes the backend's check
        # of the key.
        if key_warning := check_key_at_boot():
            logger.warning(key_warning)
        kex_algs = algorithms.kex_algs()
    except (RuntimeError, ValueError) as e:
        logger.error("%s", e)
        sys.exit(1)
    admission.raise_open_file_limit()
    sys.exit(asyncio.run(_run(kex_algs)))
