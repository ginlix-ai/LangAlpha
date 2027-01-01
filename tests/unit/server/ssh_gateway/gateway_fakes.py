"""Fakes and helpers shared by the tunnel gateway's tests."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta

import asyncssh

from src.server.ssh_gateway import algorithms
from src.server.services.ssh_tunnels import GatewayAddress
from src.server.ssh_gateway.login import Forward, Login
from src.server.ssh_gateway.server import Gateway


TUNNEL = "0f8fad5b-d9cb-469f-a165-70867728950e"
KEX = algorithms.kex_algs()


class _TunnelsDb:
    """``database.ssh_tunnels`` as the gateway and its logins use it,
    recording each write."""

    HEARTBEAT = timedelta(minutes=1)

    def __init__(self, *, locked_elsewhere: bool = False) -> None:
        self.locked_elsewhere = locked_elsewhere
        self.writes: list[tuple[str, ...]] = []
        self.sweep_gate: asyncio.Event | None = None
        self.disconnect_gate: asyncio.Event | None = None
        # "alive", "gone" (the session ended) or "hung" (it never answers).
        self.lock_session = "alive"
        self.tunnel_rows: dict[str, dict] = {}
        self.supersede_fails = False
        self.dropped: list[str] = []
        self.slow: list[str] = []
        self.released: list[str] = []

    async def try_gateway_lock(self, conn: object) -> bool:
        return not self.locked_elsewhere

    async def check_gateway_lock(self, conn: object) -> None:
        if self.lock_session == "gone":
            raise ConnectionError("server closed the connection unexpectedly")
        if self.lock_session == "hung":
            await asyncio.Event().wait()

    async def gateway_started(self) -> int:
        if self.sweep_gate is not None:
            await self.sweep_gate.wait()
        self.writes.append(("all down",))
        return 0

    async def gateway_stopped(self) -> int:
        self.writes.append(("all down",))
        return 0

    async def mark_connected(self, tunnel_id: str) -> bool:
        self.writes.append(("up", tunnel_id))
        return True

    async def release_waiting_turns(self, tunnel_id: str) -> int:
        self.released.append(tunnel_id)
        return 0

    async def mark_disconnected(self, tunnel_id: str, *, dropped: bool = False) -> None:
        if self.disconnect_gate is not None:
            await self.disconnect_gate.wait()
        self.writes.append(("down", tunnel_id))
        if dropped:
            self.dropped.append(tunnel_id)

    async def mark_slow(self, tunnel_id: str) -> None:
        self.slow.append(tunnel_id)

    async def gateway_beat(self, tunnel_ids) -> set[str]:
        return set(tunnel_ids)

    async def mark_superseded(self, tunnel_id: str) -> None:
        if self.supersede_fails:
            raise ConnectionError("server closed the connection unexpectedly")
        self.writes.append(("superseded", tunnel_id))

    async def get_tunnel(self, tunnel_id: str) -> dict | None:
        return self.tunnel_rows.get(tunnel_id)

    async def control_requests(self, listening):
        await asyncio.Event().wait()
        yield ""  # pragma: no cover


class _Conn:
    def __init__(self, peer: str = "203.0.113.7") -> None:
        self.closed = False
        self.aborted = False
        self.peer = peer

    def get_extra_info(self, name: str, default: object = None) -> object:
        return (self.peer, 40000) if name == "peername" else default

    def close(self) -> None:
        self.closed = True

    def abort(self) -> None:
        self.closed = self.aborted = True

    def data_received(self, data: bytes, datatype: object = None) -> None:
        pass

    def is_closed(self) -> bool:
        return self.closed

    async def wait_closed(self) -> None:
        pass


class _Acceptor:
    def close(self) -> None:
        pass


def _forward(gateway: Gateway, conn: object = None) -> Forward:
    """A forward on a machine's login of its own, as ``_open_forward`` makes it."""
    login = Login.for_tunnel(gateway, conn or _Conn(), TUNNEL)  # type: ignore[arg-type]
    login._forward = Forward(login, "langalpha", 22)
    return login._forward


async def _settled(gateway: Gateway) -> None:
    """Let the liveness writes the gateway started land."""
    while gateway._writes:
        await asyncio.gather(*gateway._writes)
        # A write already done leaves the set at the loop's next turn, which
        # gathering only such writes never gives it.
        await asyncio.sleep(0)


def _serve(gateway: Gateway, stop: asyncio.Event) -> asyncio.Task[bool]:
    return asyncio.create_task(gateway.serve([_Acceptor()], stop, object()))  # type: ignore[arg-type]


@asynccontextmanager
async def _serving(gateway: Gateway):
    stop = asyncio.Event()
    serving = _serve(gateway, stop)
    await gateway._swept.wait()
    try:
        yield
    finally:
        stop.set()
        assert await serving  # a stop asked for, not a lost lock


@asynccontextmanager
async def _machines_address():
    gateway = Gateway(object())  # type: ignore[arg-type]
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    acceptor = await gateway._listen(
        host_key, GatewayAddress("127.0.0.1", 0), KEX, dialer=False
    )
    try:
        yield acceptor.get_port()
    finally:
        acceptor.close()


@asynccontextmanager
async def _gateway():
    gateway = Gateway(object())  # type: ignore[arg-type]
    async with _serving(gateway):
        acceptor = await gateway._listen(
            asyncssh.generate_private_key("ssh-ed25519"),
            GatewayAddress("127.0.0.1", 0),
            KEX,
            dialer=False,
        )
        try:
            yield gateway, acceptor.get_port()
        finally:
            acceptor.close()


async def _login(port: int, key: asyncssh.SSHKey) -> asyncssh.SSHClientConnection:
    return await asyncssh.connect(
        "127.0.0.1",
        port,
        username=TUNNEL,
        known_hosts=None,
        client_keys=[key],
        agent_path=None,
        config=None,
        connect_timeout=5,
    )


async def _stranger(port: int, **options: object) -> None:
    conn = await asyncssh.connect(
        "127.0.0.1",
        port,
        **{
            "username": TUNNEL,
            "known_hosts": None,
            "client_keys": None,
            "agent_path": None,
            "config": None,
            "connect_timeout": 5,
            **options,
        },
    )
    conn.close()


def _liveness(tunnels: _TunnelsDb) -> list[tuple[str, ...]]:
    return [w for w in tunnels.writes if w[0] != "all down"]


class _Session(asyncssh.SSHTCPSession):
    def __init__(self) -> None:
        self.lost = asyncio.Event()

    def connection_lost(self, exc: Exception | None) -> None:
        self.lost.set()


class _Channel:
    """The worker's channel, as the relay's worker end writes to it."""

    def __init__(self) -> None:
        self.data = b""
        self.closed = False

    def get_extra_info(self, name, default=None):
        return default

    def write(self, data: bytes) -> None:
        self.data += data

    def write_eof(self) -> None:
        pass

    def close(self) -> None:
        self.closed = True


class _Sshd(asyncssh.SSHTCPSession):
    """A machine's sshd: its banner goes out the moment its channel opens,
    with ``then_eof`` its end of file right behind it, and with
    ``then_close`` its channel closed after that."""

    def __init__(self, then_eof: bool = False, then_close: bool = False) -> None:
        self.then_eof = then_eof
        self.then_close = then_close
        self.spoke = asyncio.Event()
        self.lost = asyncio.Event()

    def connection_made(self, chan) -> None:
        chan.write(b"SSH-2.0-machine\r\n")
        if self.then_eof:
            chan.write_eof()
        if self.then_close:
            chan.close()
        self.spoke.set()

    def connection_lost(self, exc: Exception | None) -> None:
        self.lost.set()


async def sessions_lost(sessions: list[_Session]) -> None:
    while not sessions:
        await asyncio.sleep(0.01)
    await sessions[0].lost.wait()


async def _until(condition) -> None:
    while not condition():
        await asyncio.sleep(0.01)
