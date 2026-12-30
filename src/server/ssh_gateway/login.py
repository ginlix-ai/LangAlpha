"""One connection to the gateway as it logs in and what its login may then
do: a worker's dials, or a machine's forward, control channel or supersede.

The gateway (``server.Gateway``) holds what spans connections: the tunnels'
forwards and logins, their liveness writes, and the pool's shares.
"""

from __future__ import annotations

import asyncio
import logging
import re
from typing import TYPE_CHECKING

import asyncssh

from harness.core.sandbox.providers._ssh_connect import GATEWAY_DIALER
from src.server.database import ssh_tunnels as tunnels_db
from src.server.ssh_gateway import algorithms
from src.server.ssh_gateway.control import ControlSession
from src.server.ssh_gateway.endings import Ending, LoginEnding
from src.server.ssh_gateway.uplink import Uplink

if TYPE_CHECKING:
    from src.server.ssh_gateway.server import Gateway

logger = logging.getLogger(__name__)

# A login takes a few round trips, seconds even over a satellite link. Anyone
# may hold a connection open this long before its login is checked, buffering
# what it sends meanwhile, so it is kept short.
LOGIN_TIMEOUT_S = 10
# Keys one connection may offer, as sshd's MaxAuthTries caps them: asyncssh
# has no cap of its own, and each offer costs a decode. A machine's tunnel
# offers its one key twice, once to ask and once signed.
MAX_KEY_OFFERS = 6
# A machine logs in for its forward alone; a login with none up this long
# after it completed is closed rather than kept alive on keepalives.
FORWARD_TIMEOUT_S = 30
# What a machine logs in as. Checked before the database is asked, so a
# stranger trying names costs no query.
_TUNNEL_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
# A refused login's name is logged as an example; a long one is cut, so a
# stranger cannot fill the log with it.
_LOGGED_NAME_MAX = 64
# The one command a machine's login may run, once its machine paired again
# and that newer pairing superseded the tunnel.
_SUPERSEDE = "supersede"


class Forward(asyncssh.SSHListener):
    """A machine's ``-R`` forward, recorded rather than bound.

    Nothing listens on the gateway: a dial reaches the machine as a
    forwarded-tcpip channel the gateway opens itself. asyncssh closes a
    connection's listeners when the connection ends and on a
    cancel-tcpip-forward, which is how the gateway learns a forward is gone.
    """

    def __init__(self, login: Login, listen_host: str, listen_port: int) -> None:
        super().__init__()
        self.login = login
        self.conn = login.conn
        self.tunnel_id = login.tunnel_id
        self.listen_host = listen_host
        self.listen_port = listen_port
        # What its machine may have on the way here, over every relay on it.
        self.uplink = Uplink()
        # Dials use a forward only once the database has its tunnel connected.
        self.ready = False

    def close(self) -> None:
        self.login.forward_cancelled()

    async def wait_closed(self) -> None:
        return None


class SupersedeSession(asyncssh.SSHServerSession):
    """A machine's ``supersede``: it paired again, and the newer pairing
    superseded this tunnel.

    It logs in with the tunnel's key one last time to say so, so a computer
    still on the tunnel is told the machine moved instead of asked whether it
    is awake. The exit status says whether that was recorded.
    """

    def __init__(self, gateway: Gateway, tunnel_id: str) -> None:
        self._gateway = gateway
        self._tunnel_id = tunnel_id
        self._chan: asyncssh.SSHServerChannel | None = None

    def connection_made(self, chan: asyncssh.SSHServerChannel) -> None:
        self._chan = chan

    def shell_requested(self) -> bool:
        return False

    def subsystem_requested(self, subsystem: str) -> bool:
        return False

    def exec_requested(self, command: str) -> bool:
        return command == _SUPERSEDE

    def session_started(self) -> None:
        self._gateway._spawn(self._record())

    async def _record(self) -> None:
        recorded = await self._gateway.supersede(self._tunnel_id)
        assert self._chan is not None
        self._chan.exit(0 if recorded else 1)


class Login(asyncssh.SSHServer):
    """One connection to the gateway: a worker's or a machine's.

    The login decides what the connection may do. The dialer may only open
    channels to machines, and a machine's login may be put to one use: its
    forward, or ``supersede`` once the machine paired again. Once its forward
    is up it may also open one control channel (``control``). Shells, SFTP,
    agent and X11 forwarding and Unix socket forwarding stay refused, as
    asyncssh's defaults have them.
    """

    def __init__(
        self, gateway: Gateway, *, dialer: bool, machines: bool, source: str | None = None
    ) -> None:
        self._source = source
        self._gateway = gateway
        # Which logins this connection's address takes (see ``Gateway.listen``).
        self._takes_dialer = dialer
        self._takes_machines = machines
        self._conn: asyncssh.SSHServerConnection | None = None
        self._username: str | None = None
        self._key: asyncssh.SSHKey | None = None
        self._tunnel_id: str | None = None
        self._refusal = "its key was not accepted"
        self._lookup_error: str | None = None
        self._key_offers = 0
        self._authed = False
        self._closed = False
        self._forward: Forward | None = None
        self._superseding = False
        self._forward_due: asyncio.TimerHandle | None = None
        self._peer: tuple | None = None
        self.ending = LoginEnding()
        # Its one control channel, taken whatever the session then asks for,
        # so a refused one is not tried again on the same login.
        self.control: ControlSession | None = None

    @classmethod
    def for_tunnel(
        cls, gateway: Gateway, conn: asyncssh.SSHServerConnection, tunnel_id: str
    ) -> Login:
        """A machine's login as it stands once checked, without the SSH
        exchange that checks it; what the gateway's tests start from."""
        login = cls(gateway, dialer=False, machines=True)
        login._conn = conn
        login._tunnel_id = tunnel_id
        return login

    @property
    def conn(self) -> asyncssh.SSHServerConnection:
        assert self._conn is not None
        return self._conn

    @property
    def tunnel_id(self) -> str:
        """The machine's tunnel; only a machine's login, once checked, has one."""
        assert self._tunnel_id is not None
        return self._tunnel_id

    @property
    def forward(self) -> Forward | None:
        return self._forward

    def close(self, cause: Ending | None) -> None:
        """Close this login: for *cause* when the gateway chose it, None when
        its loss explains it (see ``Gateway.close_login``)."""
        self._gateway.close_login(self, cause)

    def forward_cancelled(self) -> None:
        """asyncssh closed this login's forward: as the connection ends, in
        the same call that then reports the loss (``connection_lost``), or on
        the machine's cancel-tcpip-forward, which leaves the connection up.

        The machine letting its forward go is a clean close of its own, so
        that is the loss recorded now; asyncssh's report, when the connection
        is what ended, replaces it before anything reads it.
        """
        self.ending.lose(None)
        self.close(None)

    def connection_made(self, conn: asyncssh.SSHServerConnection) -> None:
        self._conn = conn
        if self._source is not None:
            # A WebSocket uses a local socket pair. Attribute admission to the
            # address supplied by the trusted TLS terminator, never loopback.
            conn.set_extra_info(peername=(self._source, 0))
        self._peer = conn.get_extra_info("peername")
        if not self._gateway.connection_made(conn, checked=not self._takes_machines):
            # Before asyncssh sends its banner, which it then skips.
            conn.abort()

    def connection_lost(self, exc: Exception | None) -> None:
        self._closed = True
        if exc is not None and self._username is None and self._conn is not None:
            algorithms.log_unshared(self._conn, self._peer)
        if self._forward_due is not None:
            self._forward_due.cancel()
            self._forward_due = None
        if self._conn is not None:
            self._gateway.connection_lost(self._conn)
            if self._tunnel_id is not None:
                if self._forward is not None:
                    self.ending.lose(exc)
                    cause, error = self.ending.cause()
                    logger.info(
                        "Login of tunnel %s ended: %s%s",
                        self._tunnel_id,
                        cause,
                        f" ({error})" if error else "",
                    )
                self._gateway.login_lost(self)
        if self._forward is not None:
            # Also covers a forward still waiting on its connect write, which
            # asyncssh has not taken as a listener yet.
            self._gateway.forward_closed(self._forward)
            self._forward = None
        if self._username is not None and not self._authed:
            example = repr(self._username[:_LOGGED_NAME_MAX])
            if self._lookup_error is not None:
                example += f" ({self._lookup_error})"
            self._gateway.login_refused(self._refusal, example)

    # -- Authentication ---------------------------------------------------------

    async def begin_auth(self, username: str) -> bool:
        if self._username is not None:
            # asyncssh begins again on every change of name, and has no cap
            # on attempts: each tunnel id tried would cost a lookup. As with
            # OpenSSH's sshd, a connection keeps the name it gave first.
            self._refusal = "it changed its login name"
            raise asyncssh.ProtocolError("Change of username not allowed")
        self._username = username
        # Until the key to accept is known, a connection that closes (the
        # login timeout, over a lookup that hangs) was never checked at all.
        self._refusal = "it closed before its login was checked"
        if username == GATEWAY_DIALER:
            if not self._takes_dialer:
                self._refusal = "the workers log in on the dial address"
                return True
            self._key = self._gateway.dialer_key
            self._refusal = "its key was not accepted"
            return True
        if not self._takes_machines or not _TUNNEL_ID.fullmatch(username):
            self._refusal = "no such login"
            return True
        try:
            # No longer than the login itself: asyncssh does not cancel this
            # when the connection closes, so a lookup held up by the database
            # would otherwise outlive it, and each connection after it add one.
            async with asyncio.timeout(LOGIN_TIMEOUT_S):
                async with self._gateway.login_lookups:
                    if self._closed:
                        return True  # its login timed out while it waited
                    row = await tunnels_db.get_tunnel(username)
        except Exception as e:
            # Not a refusal: a machine reads "Permission denied" as its tunnel
            # removed and waits ten minutes before asking again. A disconnect
            # is retried within seconds, which is what a database that is
            # down or busy for a moment calls for.
            self._refusal = "looking up the tunnel failed (told to retry)"
            self._lookup_error = str(e) or type(e).__name__
            raise asyncssh.ServiceNotAvailable(
                "The gateway cannot check logins right now; try again shortly"
            ) from None
        if row is None:
            self._refusal = "no such tunnel"
            return True
        try:
            self._key = asyncssh.import_public_key(row["public_key"])
        except (asyncssh.KeyImportError, ValueError):
            self._refusal = "the tunnel's key does not parse"
            return True
        self._tunnel_id = row["tunnel_id"]
        self._refusal = "its key was not accepted"
        return True

    def public_key_auth_supported(self) -> bool:
        return True

    def validate_public_key(self, username: str, key: asyncssh.SSHKey) -> bool:
        self._key_offers += 1
        if self._key_offers > MAX_KEY_OFFERS:
            self._refusal = "it offered too many keys"
            assert self._conn is not None
            self._conn.abort()
            return False
        return self._key is not None and key.public_data == self._key.public_data

    def password_auth_supported(self) -> bool:
        return False

    def kbdint_auth_supported(self) -> bool:
        return False

    def host_based_auth_supported(self) -> bool:
        return False

    def auth_completed(self) -> None:
        self._authed = True
        assert self._conn is not None
        self._gateway.logged_in(self._conn)
        algorithms.log_login(
            self._conn,
            "The workers" if self._tunnel_id is None else f"Tunnel {self._tunnel_id}",
        )
        if self._tunnel_id is None:
            return  # the workers' login
        self._gateway.login_completed(self)
        self._forward_due = asyncio.get_running_loop().call_later(
            FORWARD_TIMEOUT_S, self._forward_overdue
        )

    def _forward_overdue(self) -> None:
        self._forward_due = None
        if self._forward is not None and self._forward.ready:
            return
        assert self._conn is not None and self._tunnel_id is not None
        logger.info(
            "Closing a login of tunnel %s: no forward up within %ds",
            self._tunnel_id,
            FORWARD_TIMEOUT_S,
        )
        self.close(Ending.NO_FORWARD)

    # -- What each login may do ---------------------------------------------------

    def connection_requested(
        self, dest_host: str, dest_port: int, orig_host: str, orig_port: int
    ):
        """A worker's dial; ``dest_port`` is not used, as the machine chose
        where its forward leads when it opened it."""
        if not self._authed or self._username != GATEWAY_DIALER:
            raise asyncssh.ChannelOpenError(
                asyncssh.OPEN_ADMINISTRATIVELY_PROHIBITED, "not permitted"
            )
        assert self._conn is not None
        return self._gateway.dial(self._conn, dest_host, orig_host, orig_port)

    def _unused(self) -> bool:
        """A machine's login not yet put to its one use. One forward per
        connection keeps where a dial leads unambiguous, and one supersede
        keeps a tunnel's key from opening writes without bound: the login
        deadline then ends it."""
        return (
            self._authed
            and self._tunnel_id is not None
            and self._forward is None
            and not self._superseding
        )

    def session_requested(self) -> SupersedeSession | ControlSession | bool:
        """A machine's login runs ``supersede`` before any forward, or its one
        control channel once its forward is up; any other session is refused."""
        if self._unused():
            assert self._tunnel_id is not None
            self._superseding = True
            return SupersedeSession(self._gateway, self._tunnel_id)
        if (
            self._authed
            and self._tunnel_id is not None
            and self._forward is not None
            and self._forward.ready
            and self.control is None
        ):
            self.control = ControlSession(self._gateway.controls, self)
            return self.control
        return False

    def server_requested(self, listen_host: str, listen_port: int):
        if not self._unused():
            return False
        return self._open_forward(listen_host, listen_port)

    async def _open_forward(self, listen_host: str, listen_port: int):
        assert self._conn is not None and self._tunnel_id is not None
        fwd = Forward(self, listen_host, listen_port)
        # Kept even when refused: each ask costs a write, so a login gets one,
        # and the deadline set at login then ends it.
        self._forward = fwd
        if not await self._gateway.add_forward(fwd):
            return False
        if self._forward_due is not None:
            self._forward_due.cancel()
            self._forward_due = None
        return fwd
