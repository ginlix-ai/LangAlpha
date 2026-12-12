"""The tunnel gateway's liveness writes and its one-instance rule.

The gateway is the only writer of whether a machine's tunnel is up, so a
second gateway on the same database exits before it writes anything, and one
that cannot bind its address writes nothing either. One tunnel's writes land
in the order its connections came and went: a connection that closes after
its replacement came up writes no disconnect.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import timedelta

import asyncssh
import pytest

from harness.core.sandbox.providers.ssh import generate_client_key
from src.server.ssh_gateway import admission, relay, server
from src.server.services.ssh_tunnels import GatewayAddress
from src.server.ssh_gateway.server import Gateway, _Forward

TUNNEL = "0f8fad5b-d9cb-469f-a165-70867728950e"


class _Tunnels:
    """The database module as the gateway uses it, recording each write."""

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

    async def mark_disconnected(self, tunnel_id: str) -> None:
        if self.disconnect_gate is not None:
            await self.disconnect_gate.wait()
        self.writes.append(("down", tunnel_id))

    async def gateway_beat(self, tunnel_ids) -> set[str]:
        return set(tunnel_ids)

    async def mark_superseded(self, tunnel_id: str) -> None:
        if self.supersede_fails:
            raise ConnectionError("server closed the connection unexpectedly")
        self.writes.append(("superseded", tunnel_id))

    async def get_tunnel(self, tunnel_id: str) -> dict | None:
        return self.tunnel_rows.get(tunnel_id)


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


@pytest.fixture
def tunnels(monkeypatch: pytest.MonkeyPatch) -> _Tunnels:
    fake = _Tunnels()
    monkeypatch.setattr(server, "tunnels_db", fake)
    return fake


def _forward(gateway: Gateway) -> _Forward:
    return _Forward(gateway, _Conn(), TUNNEL, "langalpha", 22)  # type: ignore[arg-type]


async def _settled(gateway: Gateway) -> None:
    """Let the liveness writes the gateway started land."""
    while gateway._writes:
        await asyncio.gather(*gateway._writes)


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
        host_key, GatewayAddress("127.0.0.1", 0), dialer=False
    )
    try:
        yield acceptor.get_port()
    finally:
        acceptor.close()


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


def _liveness(tunnels: _Tunnels) -> list[tuple[str, ...]]:
    return [w for w in tunnels.writes if w[0] != "all down"]


class TestOrdering:
    @pytest.mark.asyncio
    async def test_a_connection_closing_after_its_replacement_came_up_writes_no_disconnect(
        self, tunnels
    ):
        gateway = Gateway(object())  # type: ignore[arg-type]
        old, new = _forward(gateway), _forward(gateway)
        async with _serving(gateway):
            assert await gateway.add_forward(old)
            assert await gateway.add_forward(new)

            gateway.forward_closed(old)
            await _settled(gateway)
            assert _liveness(tunnels) == [("up", TUNNEL), ("up", TUNNEL)]

            gateway.forward_closed(new)
            await _settled(gateway)
            assert _liveness(tunnels)[-1] == ("down", TUNNEL)

    @pytest.mark.asyncio
    async def test_a_disconnect_not_yet_written_stands_down_for_a_replacement(
        self, tunnels
    ):
        gateway = Gateway(object())  # type: ignore[arg-type]
        old, new = _forward(gateway), _forward(gateway)
        async with _serving(gateway):
            assert await gateway.add_forward(old)

            # The machine reconnects before the old connection's disconnect
            # has been written.
            gateway.forward_closed(old)
            assert await gateway.add_forward(new)
            await _settled(gateway)

            assert _liveness(tunnels) == [("up", TUNNEL), ("up", TUNNEL)]

    @pytest.mark.asyncio
    async def test_a_disconnect_already_being_written_lands_before_the_connect(
        self, tunnels
    ):
        gateway = Gateway(object())  # type: ignore[arg-type]
        old, new = _forward(gateway), _forward(gateway)
        async with _serving(gateway):
            assert await gateway.add_forward(old)
            tunnels.disconnect_gate = asyncio.Event()
            gateway.forward_closed(old)
            await asyncio.sleep(0)  # the write has the tunnel's lock

            adding = asyncio.create_task(gateway.add_forward(new))
            await asyncio.sleep(0)
            tunnels.disconnect_gate.set()

            assert await adding
            await _settled(gateway)
            # The tunnel reads as up: its connect is the newer write.
            assert _liveness(tunnels) == [
                ("up", TUNNEL),
                ("down", TUNNEL),
                ("up", TUNNEL),
            ]

    @pytest.mark.asyncio
    async def test_a_connect_waits_for_the_previous_run_to_be_marked_down(
        self, tunnels
    ):
        gateway = Gateway(object())  # type: ignore[arg-type]
        tunnels.sweep_gate = asyncio.Event()
        stop = asyncio.Event()
        serving = _serve(gateway, stop)
        adding = asyncio.create_task(gateway.add_forward(_forward(gateway)))
        for _ in range(5):
            await asyncio.sleep(0)
        assert tunnels.writes == []

        tunnels.sweep_gate.set()
        assert await adding
        stop.set()
        await serving

        assert tunnels.writes[:2] == [("all down",), ("up", TUNNEL)]

    @pytest.mark.asyncio
    async def test_a_forward_closed_before_its_connect_is_written_writes_neither(
        self, tunnels
    ):
        gateway = Gateway(object())  # type: ignore[arg-type]
        tunnels.sweep_gate = asyncio.Event()
        stop = asyncio.Event()
        serving = _serve(gateway, stop)
        fwd = _forward(gateway)
        adding = asyncio.create_task(gateway.add_forward(fwd))
        await asyncio.sleep(0)
        gateway.forward_closed(fwd)  # dropped during the startup sweep
        await _settled(gateway)

        tunnels.sweep_gate.set()
        assert not await adding
        await _settled(gateway)
        stop.set()
        await serving

        assert _liveness(tunnels) == []

    @pytest.mark.asyncio
    async def test_a_refused_forward_writes_no_disconnect(self, tunnels, monkeypatch):
        async def removed(tunnel_id: str) -> bool:
            return False

        monkeypatch.setattr(tunnels, "mark_connected", removed)
        gateway = Gateway(object())  # type: ignore[arg-type]
        async with _serving(gateway):
            assert not await gateway.add_forward(_forward(gateway))
            await _settled(gateway)

        assert _liveness(tunnels) == []


class _Pool:
    def __init__(self) -> None:
        self.closed = False

    async def open(self, wait: bool = False) -> None:
        pass

    async def close(self) -> None:
        self.closed = True


@pytest.fixture
def process(monkeypatch: pytest.MonkeyPatch) -> _Pool:
    """``_run``'s surroundings: a pool, a connection for the lock, the keys."""
    pool = _Pool()

    @asynccontextmanager
    async def connection(conn=None):
        yield object()

    host, dialer = generate_client_key("host"), generate_client_key("dialer")

    async def host_key():
        return host.public_key, host.private_key

    async def dialer_key():
        return dialer.public_key, dialer.private_key

    monkeypatch.setattr(server, "get_or_create_pool", lambda: pool)
    monkeypatch.setattr(server, "get_db_connection", connection)
    monkeypatch.setattr(server, "gateway_host_key", host_key)
    monkeypatch.setattr(server, "gateway_dialer_key", dialer_key)
    return pool


class TestOneInstance:
    @pytest.mark.asyncio
    async def test_a_second_gateway_exits_before_it_binds_or_writes(
        self, tunnels, process, monkeypatch, caplog
    ):
        tunnels.locked_elsewhere = True

        async def listen(self, host_key):
            raise AssertionError("a refused gateway bound its address")

        monkeypatch.setattr(Gateway, "listen", listen)

        with caplog.at_level(logging.ERROR, logger=server.__name__):
            assert await server._run() == 1

        assert tunnels.writes == []
        assert "Another tunnel gateway holds this database" in caplog.text
        assert process.closed

    @pytest.mark.asyncio
    async def test_a_gateway_that_cannot_bind_writes_nothing(
        self, tunnels, process, monkeypatch
    ):
        async def listen(self, host_key):
            raise OSError("address already in use")

        monkeypatch.setattr(Gateway, "listen", listen)

        assert await server._run() == 1

        assert tunnels.writes == []
        assert process.closed


class TestLostLock:
    """A gateway whose lock session ends stops, so a restart can take it again."""

    @pytest.fixture(autouse=True)
    def fast_heartbeat(self, tunnels: _Tunnels) -> None:
        tunnels.HEARTBEAT = timedelta(0)

    @pytest.mark.asyncio
    async def test_it_stops_without_marking_another_gateways_tunnels_down(
        self, tunnels
    ):
        gateway = Gateway(object())  # type: ignore[arg-type]
        tunnels.lock_session = "gone"
        stop = asyncio.Event()
        serving = _serve(gateway, stop)
        await gateway._swept.wait()
        assert await gateway.add_forward(_forward(gateway))

        assert await asyncio.wait_for(serving, 5) is False
        # Once another gateway may hold the lock, the tunnels up are its own:
        # neither this run's tunnel nor the rest are written down.
        assert tunnels.writes == [("all down",), ("up", TUNNEL)]

    @pytest.mark.asyncio
    async def test_a_session_that_never_answers_counts_as_gone(
        self, tunnels, monkeypatch
    ):
        monkeypatch.setattr(server, "_LOCK_CHECK_TIMEOUT_S", 0.01)
        tunnels.lock_session = "hung"

        stop = asyncio.Event()
        assert await asyncio.wait_for(_serve(Gateway(object()), stop), 5) is False  # type: ignore[arg-type]

    @pytest.mark.asyncio
    async def test_the_process_exits_non_zero(
        self, tunnels, process, monkeypatch, caplog
    ):
        async def listen(self, host_key):
            return [_Acceptor()]

        monkeypatch.setattr(Gateway, "listen", listen)
        tunnels.lock_session = "gone"

        with caplog.at_level(logging.ERROR, logger=server.__name__):
            assert await asyncio.wait_for(server._run(), 5) == 1

        assert "Lost the tunnel gateway's database lock" in caplog.text
        assert process.closed


class TestWhichAddressTakesWhichLogin:
    """With a dial address of its own, the workers' login is refused on the
    machines' address, so a copy of the dialer key is no use from outside;
    without one, one address takes both."""

    @pytest.fixture
    def keys(self, tunnels: _Tunnels):
        dialer, machine = (generate_client_key(c) for c in ("dialer", "machine"))
        tunnels.tunnel_rows = {
            TUNNEL: {"tunnel_id": TUNNEL, "public_key": machine.public_key}
        }
        return dialer, machine

    @staticmethod
    async def _accepted(login: server._Login, username: str, public_key: str) -> bool:
        await login.begin_auth(username)
        return login.validate_public_key(
            username, asyncssh.import_public_key(public_key)
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "dialer,machines,dial_ok,machine_ok",
        [
            (True, True, True, True),
            (False, True, False, True),
            (True, False, True, False),
        ],
        ids=["one-address", "machines-address", "dial-address"],
    )
    async def test_each_address_takes_only_its_logins(
        self, keys, dialer, machines, dial_ok, machine_ok
    ):
        dialer_key, machine_key = keys
        gateway = Gateway(asyncssh.import_public_key(dialer_key.public_key))

        def login() -> server._Login:
            return server._Login(gateway, dialer=dialer, machines=machines)

        assert await self._accepted(login(), "dial", dialer_key.public_key) is dial_ok
        assert (
            await self._accepted(login(), TUNNEL, machine_key.public_key) is machine_ok
        )


class TestWhatALoginMayHold:
    """Anyone may attempt a login and a tunnel's key may open many, so each
    is bounded: a cap on connections not logged in yet, one lookup per
    connection, a share of the pool for lookups, a few logins per tunnel,
    and none left open without a forward."""

    @pytest.fixture
    def machine(self, tunnels: _Tunnels):
        key = generate_client_key("machine")
        tunnels.tunnel_rows = {
            TUNNEL: {"tunnel_id": TUNNEL, "public_key": key.public_key}
        }
        return key

    @staticmethod
    async def _logged_in(gateway: Gateway) -> tuple[server._Login, _Conn]:
        login, conn = server._Login(gateway, dialer=True, machines=True), _Conn()
        login.connection_made(conn)  # type: ignore[arg-type]
        await login.begin_auth(TUNNEL)
        login.auth_completed()
        return login, conn

    @staticmethod
    def _connected(
        gateway: Gateway, *, machines: bool = True
    ) -> tuple[server._Login, _Conn]:
        login, conn = server._Login(gateway, dialer=True, machines=machines), _Conn()
        login.connection_made(conn)  # type: ignore[arg-type]
        return login, conn

    @pytest.mark.asyncio
    async def test_past_the_cap_a_new_connection_is_closed_unanswered(
        self, machine, monkeypatch
    ):
        monkeypatch.setattr(admission, "unchecked_slots", lambda: 2)
        gateway = Gateway(object())  # type: ignore[arg-type]
        (first, _), (second, _), (_, refused) = (
            self._connected(gateway) for _ in range(3)
        )
        assert refused.aborted

        # A login that completes, and a connection that closes, each free a place.
        await first.begin_auth(TUNNEL)
        first.auth_completed()
        assert not self._connected(gateway)[1].aborted
        second.connection_lost(None)
        assert not self._connected(gateway)[1].aborted
        assert self._connected(gateway)[1].aborted

    @pytest.mark.asyncio
    async def test_the_workers_own_address_is_not_capped(self, monkeypatch):
        monkeypatch.setattr(admission, "unchecked_slots", lambda: 1)
        gateway = Gateway(object())  # type: ignore[arg-type]
        self._connected(gateway)

        assert not self._connected(gateway, machines=False)[1].aborted

    @pytest.mark.needs_host("loopback")
    @pytest.mark.enable_socket  # a loopback listener, nothing beyond it
    @pytest.mark.asyncio
    async def test_a_stranger_cannot_pick_a_costly_key_exchange(self, tunnels):
        """RSA and Diffie-Hellman key exchanges cost the gateway's one loop
        tens of milliseconds each, and anyone may ask for them before logging
        in; what is left still serves every OpenSSH since 6.5."""
        async with _machines_address() as port:
            for kex in (
                "rsa2048-sha256",
                "diffie-hellman-group14-sha256",
                "diffie-hellman-group-exchange-sha256",
            ):
                with pytest.raises(asyncssh.KeyExchangeFailed):
                    await _stranger(port, kex_algs=[kex])
            # Past the key exchange, to a login refused: it has no key to offer.
            with pytest.raises(asyncssh.PermissionDenied):
                await _stranger(port, kex_algs=["curve25519-sha256@libssh.org"])

    @pytest.mark.needs_host("loopback")
    @pytest.mark.enable_socket
    @pytest.mark.asyncio
    async def test_what_a_stranger_sends_before_logging_in_is_capped(
        self, tunnels, monkeypatch
    ):
        """asyncssh holds whatever arrives while a login is looked up; the
        budget is enforced on its real transport, here at a key exchange."""
        monkeypatch.setattr(admission, "MAX_BYTES_BEFORE_LOGIN", 256)
        async with _machines_address() as port:
            # Aborted with its key exchange unread, so reset or lost.
            with pytest.raises((asyncssh.ConnectionLost, ConnectionError)):
                await _stranger(port)

    @pytest.mark.needs_host("loopback")
    @pytest.mark.enable_socket
    @pytest.mark.asyncio
    async def test_a_certificate_is_refused_without_checking_its_signature(
        self, tunnels, monkeypatch
    ):
        """asyncssh would verify it with a signing key the sender picked,
        before asking whether its CA is trusted."""
        ca = asyncssh.generate_private_key("ssh-ed25519")
        key = asyncssh.generate_private_key("ssh-ed25519")
        cert = ca.generate_user_certificate(key, TUNNEL, principals=[TUNNEL])
        decoded: list[bytes] = []
        decode = asyncssh.connection.decode_ssh_certificate

        def recording(data: bytes, *args: object) -> object:
            # The client checks the gateway's host key here too, a plain key.
            if b"-cert-v01@openssh.com" in data[:64]:
                decoded.append(data)
            return decode(data, *args)

        monkeypatch.setattr(asyncssh.connection, "decode_ssh_certificate", recording)
        async with _machines_address() as port:
            with pytest.raises(asyncssh.PermissionDenied):
                await _stranger(port, client_keys=[(key, cert)])

        assert decoded == []

    @pytest.mark.asyncio
    async def test_a_connection_offering_too_many_keys_is_closed(self, tunnels):
        login, conn = self._connected(Gateway(object()))  # type: ignore[arg-type]
        await login.begin_auth(TUNNEL)
        key = asyncssh.generate_private_key("ssh-ed25519")
        for _ in range(server.MAX_KEY_OFFERS):
            assert not login.validate_public_key(TUNNEL, key)
        assert not conn.aborted

        assert not login.validate_public_key(TUNNEL, key)
        assert conn.aborted

    @pytest.mark.asyncio
    async def test_a_lookup_held_up_ends_with_its_login(self, tunnels, monkeypatch):
        """Nothing cancels it when its connection closes, so each held one
        behind a stuck query would otherwise stay."""
        monkeypatch.setattr(server, "LOGIN_TIMEOUT_S", 0.05)
        monkeypatch.setattr(server, "_login_lookup_slots", lambda: 1)

        async def get_tunnel(tunnel_id: str) -> None:
            await asyncio.Event().wait()

        monkeypatch.setattr(tunnels, "get_tunnel", get_tunnel)
        gateway = Gateway(object())  # type: ignore[arg-type]
        # One stuck on the query, one waiting its turn behind it.
        logins = [server._Login(gateway, dialer=True, machines=True) for _ in range(2)]
        checks = [login.begin_auth(TUNNEL) for login in logins]
        results = await asyncio.wait_for(
            asyncio.gather(*checks, return_exceptions=True), 1
        )

        assert all(isinstance(r, asyncssh.ServiceNotAvailable) for r in results)

    def test_the_cap_leaves_most_of_a_low_file_limit_free(self, monkeypatch):
        monkeypatch.setattr(admission.resource, "getrlimit", lambda _: (256, 256))
        assert admission.unchecked_slots() == 64

        monkeypatch.setattr(admission.resource, "getrlimit", lambda _: (65536, 65536))
        assert admission.unchecked_slots() == admission.MAX_UNCHECKED_CONNECTIONS

    @pytest.mark.parametrize(
        ("limits", "raised", "warned"),
        [
            ((1024, 1048576), (1048576, 1048576), False),
            ((1024, 2048), (2048, 2048), True),
            ((65536, 65536), None, False),
        ],
    )
    def test_the_soft_file_limit_is_lifted_and_a_low_hard_one_told(
        self, monkeypatch, caplog, limits, raised, warned
    ):
        """No pod spec sets a container's open-file limit, so the gateway
        lifts its soft limit itself, and says so where the runtime's hard
        limit leaves it short of what its login cap is sized for."""
        current = list(limits)
        set_to = []

        def setrlimit(_, value):
            set_to.append(value)
            current[:] = value

        monkeypatch.setattr(server.resource, "getrlimit", lambda _: tuple(current))
        monkeypatch.setattr(server.resource, "setrlimit", setrlimit)
        with caplog.at_level(logging.INFO, logger=server.__name__):
            server._raise_open_file_limit()

        assert set_to == ([raised] if raised else [])
        assert ("under the 4096 the gateway is sized for" in caplog.text) == warned

    @pytest.mark.asyncio
    async def test_a_connection_that_changes_its_name_is_disconnected(
        self, tunnels, monkeypatch
    ):
        looked_up: list[str] = []

        async def get_tunnel(tunnel_id: str) -> None:
            looked_up.append(tunnel_id)

        monkeypatch.setattr(tunnels, "get_tunnel", get_tunnel)
        login = server._Login(Gateway(object()), dialer=True, machines=True)  # type: ignore[arg-type]
        await login.begin_auth(TUNNEL)
        with pytest.raises(asyncssh.ProtocolError):
            await login.begin_auth("1f8fad5b-d9cb-469f-a165-70867728950e")

        assert looked_up == [TUNNEL]

    @pytest.mark.asyncio
    async def test_lookups_take_only_their_share_of_the_pool(
        self, tunnels, monkeypatch
    ):
        monkeypatch.setattr(server, "_login_lookup_slots", lambda: 2)
        gate, in_flight, peak = asyncio.Event(), [0], [0]

        async def get_tunnel(tunnel_id: str) -> None:
            in_flight[0] += 1
            peak[0] = max(peak[0], in_flight[0])
            await gate.wait()
            in_flight[0] -= 1

        monkeypatch.setattr(tunnels, "get_tunnel", get_tunnel)
        gateway = Gateway(object())  # type: ignore[arg-type]
        logins = [server._Login(gateway, dialer=True, machines=True) for _ in range(5)]
        checking = [asyncio.create_task(login.begin_auth(TUNNEL)) for login in logins]
        for _ in range(5):
            await asyncio.sleep(0)
        assert peak[0] == 2

        gate.set()
        await asyncio.gather(*checking)

    @pytest.mark.asyncio
    async def test_past_the_cap_a_tunnels_oldest_login_is_closed(self, machine):
        gateway = Gateway(object())  # type: ignore[arg-type]
        conns = [
            (await self._logged_in(gateway))[1]
            for _ in range(server.MAX_CONNECTIONS_PER_TUNNEL + 1)
        ]

        assert [c.closed for c in conns] == [True] + [False] * (len(conns) - 1)

    @pytest.mark.asyncio
    async def test_a_login_with_no_forward_up_is_closed(self, machine, monkeypatch):
        monkeypatch.setattr(server, "FORWARD_TIMEOUT_S", 0.01)
        _, conn = await self._logged_in(Gateway(object()))  # type: ignore[arg-type]

        await asyncio.sleep(0.05)
        assert conn.closed

    @pytest.mark.asyncio
    async def test_a_cancelled_forward_ends_its_login(self, tunnels, machine):
        gateway = Gateway(object())  # type: ignore[arg-type]
        async with _serving(gateway):
            login, conn = await self._logged_in(gateway)
            fwd = await login.server_requested("langalpha", 22)
            assert fwd

            fwd.close()  # asyncssh's answer to a cancel-tcpip-forward
            assert conn.closed
            await _settled(gateway)
            assert _liveness(tunnels) == [("up", TUNNEL), ("down", TUNNEL)]


class _SilentConn(_Conn):
    """A machine that never answers a channel open."""

    async def create_connection(self, *args: object) -> None:
        await asyncio.Event().wait()


class _Peer:
    def __init__(self) -> None:
        self.closed = False

    def set_peer(self, peer: object) -> None:
        pass

    def close(self) -> None:
        self.closed = True


class _LateConn(_Conn):
    """A machine whose answers to channel opens wait for ``answer``."""

    def __init__(self) -> None:
        super().__init__()
        self.answer = asyncio.Event()
        self.peers: list[_Peer] = []

    async def create_connection(self, *args: object) -> tuple[object, _Peer]:
        await self.answer.wait()
        peer = _Peer()
        self.peers.append(peer)
        return object(), peer


async def _turns(n: int = 5) -> None:
    for _ in range(n):
        await asyncio.sleep(0)


class TestDials:
    @pytest.mark.asyncio
    async def test_a_machine_that_answers_late_keeps_its_tunnel(
        self, tunnels, monkeypatch
    ):
        """A busy uplink holds a machine's answer back behind its data: the
        worker's dial fails, the tunnel stays up, and the channel that opens
        late is closed rather than left with nothing on its other end."""
        monkeypatch.setattr(relay, "GATEWAY_CHANNEL_OPEN_TIMEOUT_S", 0.01)
        gateway = Gateway(object())  # type: ignore[arg-type]
        conn = _LateConn()
        fwd = _Forward(gateway, conn, TUNNEL, "langalpha", 22)  # type: ignore[arg-type]
        async with _serving(gateway):
            assert await gateway.add_forward(fwd)

            with pytest.raises(asyncssh.ChannelOpenError) as raised:
                await gateway.dial(_Conn(), TUNNEL, "127.0.0.1", 0)  # type: ignore[arg-type]

            assert raised.value.reason == relay.GATEWAY_NO_ANSWER
            assert not conn.closed
            assert gateway._forwards[TUNNEL] == [fwd]
            assert gateway._abandoned.pending_for(conn)

            conn.answer.set()
            await _turns()
            assert [p.closed for p in conn.peers] == [True]
            assert not gateway._abandoned.pending_for(conn)
            assert not conn.closed
            # And the next dial, answered in time, relays.
            assert await gateway.dial(_Conn(), TUNNEL, "127.0.0.1", 0)  # type: ignore[arg-type]
            assert [p.closed for p in conn.peers] == [True, False]
        await _settled(gateway)
        assert _liveness(tunnels) == [("up", TUNNEL)]

    @pytest.mark.asyncio
    async def test_a_dial_cancelled_while_waiting_is_closed_when_it_opens(
        self, tunnels, monkeypatch
    ):
        gateway = Gateway(object())  # type: ignore[arg-type]
        conn = _LateConn()
        fwd = _Forward(gateway, conn, TUNNEL, "langalpha", 22)  # type: ignore[arg-type]
        async with _serving(gateway):
            assert await gateway.add_forward(fwd)
            dialing = asyncio.ensure_future(
                gateway.dial(_Conn(), TUNNEL, "127.0.0.1", 0)  # type: ignore[arg-type]
            )
            await _turns()
            dialing.cancel()
            with pytest.raises(asyncio.CancelledError):
                await dialing

            conn.answer.set()
            await _turns()
            assert [p.closed for p in conn.peers] == [True]
            assert not conn.closed

    @pytest.mark.asyncio
    async def test_a_machine_that_never_answers_its_opens_is_closed(
        self, tunnels, monkeypatch
    ):
        """Keepalives judge a machine by any bytes it sends; one that keeps
        sending but never answers an open is wedged, and closing it lets go
        of the opens SSH cannot withdraw."""
        monkeypatch.setattr(relay, "GATEWAY_CHANNEL_OPEN_TIMEOUT_S", 0.01)
        monkeypatch.setattr(relay, "_ABANDONED_OPEN_LIMIT_S", 0.05)
        gateway = Gateway(object())  # type: ignore[arg-type]
        fwd = _Forward(gateway, _SilentConn(), TUNNEL, "langalpha", 22)  # type: ignore[arg-type]
        async with _serving(gateway):
            assert await gateway.add_forward(fwd)

            with pytest.raises(asyncssh.ChannelOpenError):
                await gateway.dial(_Conn(), TUNNEL, "127.0.0.1", 0)  # type: ignore[arg-type]
            assert not fwd.conn.closed

            await asyncio.sleep(0.1)
            assert fwd.conn.closed
            assert TUNNEL not in gateway._forwards
            with pytest.raises(asyncssh.ChannelOpenError) as raised:
                await gateway.dial(_Conn(), TUNNEL, "127.0.0.1", 0)  # type: ignore[arg-type]
            assert raised.value.reason == server.GATEWAY_NOT_CONNECTED

    @pytest.mark.asyncio
    async def test_too_many_unanswered_opens_close_the_machine(
        self, tunnels, monkeypatch
    ):
        monkeypatch.setattr(relay, "GATEWAY_CHANNEL_OPEN_TIMEOUT_S", 0.001)
        monkeypatch.setattr(relay, "_MAX_ABANDONED_OPENS", 2)
        gateway = Gateway(object())  # type: ignore[arg-type]
        fwd = _Forward(gateway, _SilentConn(), TUNNEL, "langalpha", 22)  # type: ignore[arg-type]
        async with _serving(gateway):
            assert await gateway.add_forward(fwd)
            for _ in range(2):
                with pytest.raises(asyncssh.ChannelOpenError):
                    await gateway.dial(_Conn(), TUNNEL, "127.0.0.1", 0)  # type: ignore[arg-type]
            assert not fwd.conn.closed

            with pytest.raises(asyncssh.ChannelOpenError):
                await gateway.dial(_Conn(), TUNNEL, "127.0.0.1", 0)  # type: ignore[arg-type]
            assert fwd.conn.closed


class _Session(asyncssh.SSHTCPSession):
    def __init__(self) -> None:
        self.lost = asyncio.Event()

    def connection_lost(self, exc: Exception | None) -> None:
        self.lost.set()


@pytest.mark.needs_host("loopback")
class TestMachinesOverSSH:
    """The same over a real machine login, as the helper makes it."""

    @pytest.fixture
    def machine_key(self, tunnels: _Tunnels) -> asyncssh.SSHKey:
        key = generate_client_key("machine")
        tunnels.tunnel_rows = {
            TUNNEL: {"tunnel_id": TUNNEL, "public_key": key.public_key}
        }
        return asyncssh.import_private_key(key.private_key)

    @asynccontextmanager
    async def _tunnel(self, key: asyncssh.SSHKey, session_factory):
        gateway = Gateway(object())  # type: ignore[arg-type]
        host_key = asyncssh.generate_private_key("ssh-ed25519")
        async with _serving(gateway):
            acceptor = await gateway._listen(
                host_key, GatewayAddress("127.0.0.1", 0), dialer=False
            )
            try:
                conn = await asyncssh.connect(
                    "127.0.0.1",
                    acceptor.get_port(),
                    username=TUNNEL,
                    known_hosts=None,
                    client_keys=[key],
                    agent_path=None,
                    config=None,
                    connect_timeout=5,
                )
                async with conn:
                    await conn.create_server(session_factory, "langalpha", 22)
                    for _ in range(100):
                        if any(f.ready for f in gateway._forwards.get(TUNNEL, ())):
                            break
                        await asyncio.sleep(0.01)
                    yield gateway, conn
            finally:
                acceptor.close()

    @pytest.mark.enable_socket
    @pytest.mark.asyncio
    async def test_a_late_answer_keeps_the_tunnel_and_its_channel_is_closed(
        self, tunnels, machine_key, monkeypatch
    ):
        monkeypatch.setattr(relay, "GATEWAY_CHANNEL_OPEN_TIMEOUT_S", 0.1)
        answer, sessions = asyncio.Event(), []

        async def accept(orig_host: str, orig_port: int) -> _Session:
            await answer.wait()
            sessions.append(_Session())
            return sessions[-1]

        async with self._tunnel(machine_key, accept) as (gateway, conn):
            with pytest.raises(asyncssh.ChannelOpenError) as raised:
                await gateway.dial(_Conn(), TUNNEL, "127.0.0.1", 0)  # type: ignore[arg-type]
            assert raised.value.reason == relay.GATEWAY_NO_ANSWER

            answer.set()
            await asyncio.wait_for(sessions_lost(sessions), 2)
            assert not conn.is_closed()
            assert TUNNEL in gateway._forwards
            assert not gateway._abandoned.pending_for(gateway._forwards[TUNNEL][-1].conn)

    @pytest.mark.enable_socket
    @pytest.mark.asyncio
    async def test_a_machine_that_answers_nothing_is_dropped_by_keepalives(
        self, tunnels, machine_key, monkeypatch
    ):
        monkeypatch.setattr(server, "KEEPALIVE_INTERVAL_S", 0.05)

        async def accept(orig_host: str, orig_port: int) -> _Session:
            return _Session()

        async with self._tunnel(machine_key, accept) as (gateway, conn):
            assert TUNNEL in gateway._forwards
            conn._transport.pause_reading()  # asleep: TCP up, nothing answered

            await asyncio.wait_for(_until(lambda: TUNNEL not in gateway._forwards), 2)
            conn._transport.resume_reading()

    @pytest.mark.enable_socket
    @pytest.mark.asyncio
    async def test_a_machine_busy_sending_outlives_its_unanswered_keepalives(
        self, tunnels, machine_key, monkeypatch
    ):
        """Its keepalive replies queue behind its data, and the data is
        proof enough that it is there."""
        monkeypatch.setattr(server, "KEEPALIVE_INTERVAL_S", 0.05)

        async def accept(orig_host: str, orig_port: int) -> _Session:
            return _Session()

        async with self._tunnel(machine_key, accept) as (gateway, conn):
            conn._process_keepalive_at_openssh_dot_com_global_request = lambda packet: (
                None
            )
            for _ in range(40):  # 0.4s, past interval x (count + 1)
                conn.send_debug("busy")
                await asyncio.sleep(0.01)
            assert TUNNEL in gateway._forwards
            assert not conn.is_closed()


class _Speaker(asyncssh.SSHTCPSession):
    """A machine's sshd: it speaks first, the moment its channel opens."""

    def connection_made(self, chan) -> None:
        chan.write(b"SSH-2.0-machine\r\n")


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


@pytest.mark.needs_host("loopback")
class TestTheMachineSpeaksFirst:
    """The banner reaches the worker however the open and the join interleave."""

    @pytest.mark.enable_socket
    @pytest.mark.asyncio
    async def test_a_banner_sent_before_the_worker_end_opens_reaches_it(self, tunnels):
        key = generate_client_key("machine")
        tunnels.tunnel_rows = {
            TUNNEL: {"tunnel_id": TUNNEL, "public_key": key.public_key}
        }
        machine = TestMachinesOverSSH()
        async with machine._tunnel(
            asyncssh.import_private_key(key.private_key), lambda h, p: _Speaker()
        ) as (gateway, _conn):
            worker_end = await gateway.dial(_Conn(), TUNNEL, "127.0.0.1", 0)  # type: ignore[arg-type]
            await asyncio.sleep(0.2)  # the banner lands with nobody joined yet
            channel = _Channel()
            worker_end.connection_made(channel)  # type: ignore[arg-type]
            await asyncio.wait_for(
                _until(lambda: channel.data == b"SSH-2.0-machine\r\n"), 2
            )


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


@pytest.mark.needs_host("loopback")
class TestARelayEndToEnd:
    """A worker's dial over real connections on loopback: the worker logs in
    as the dialer and opens a channel to the tunnel, the machine answers it
    through its ``-R`` forward. Pins the relay to asyncssh's real channel
    order, so an upgrade that changes it fails here rather than in a login."""

    @pytest.fixture
    def keys(self, tunnels: _Tunnels):
        dialer, machine = (generate_client_key(c) for c in ("dialer", "machine"))
        tunnels.tunnel_rows = {
            TUNNEL: {"tunnel_id": TUNNEL, "public_key": machine.public_key}
        }
        return dialer, machine

    @asynccontextmanager
    async def _relay(self, keys, session_factory):
        dialer, machine = keys
        gateway = Gateway(asyncssh.import_public_key(dialer.public_key))
        host_key = asyncssh.generate_private_key("ssh-ed25519")
        options = {"known_hosts": None, "agent_path": None, "config": None}
        async with _serving(gateway):
            acceptor = await gateway._listen(host_key, GatewayAddress("127.0.0.1", 0))
            port = acceptor.get_port()
            try:
                async with (
                    asyncssh.connect(
                        "127.0.0.1",
                        port,
                        username=TUNNEL,
                        client_keys=[asyncssh.import_private_key(machine.private_key)],
                        **options,
                    ) as machine_conn,
                    asyncssh.connect(
                        "127.0.0.1",
                        port,
                        username="dial",
                        client_keys=[asyncssh.import_private_key(dialer.private_key)],
                        **options,
                    ) as worker,
                ):
                    await machine_conn.create_server(session_factory, "langalpha", 22)
                    await asyncio.wait_for(
                        _until(
                            lambda: any(
                                f.ready for f in gateway._forwards.get(TUNNEL, ())
                            )
                        ),
                        2,
                    )
                    yield gateway, machine_conn, worker
            finally:
                acceptor.close()

    def _join_late(self, monkeypatch, sshds: list[_Sshd]) -> None:
        """Hand asyncssh the worker's side only once the machine has spoken
        and its bytes have had time to land: they reach the machine's side
        with nobody joined to it yet."""
        opened = server.open_relay

        async def open_late(*args):
            worker_side = await opened(*args)
            await sshds[-1].spoke.wait()
            await asyncio.sleep(0.2)
            return worker_side

        monkeypatch.setattr(server, "open_relay", open_late)

    @pytest.mark.enable_socket
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("then_eof", "then_close"),
        [(False, False), (True, False), (True, True)],
        ids=["banner", "banner-eof", "banner-eof-close"],
    )
    async def test_what_the_machine_sends_before_the_join_reaches_the_worker(
        self, keys, monkeypatch, then_eof, then_close
    ):
        """Its close too: the worker's channel closes behind the banner
        rather than waiting out its login for a machine already gone."""
        sshds: list[_Sshd] = []

        def accept(orig_host: str, orig_port: int) -> _Sshd:
            sshds.append(_Sshd(then_eof, then_close))
            return sshds[-1]

        self._join_late(monkeypatch, sshds)
        async with self._relay(keys, accept) as (_gateway, _machine, worker):
            reader, writer = await worker.open_connection(TUNNEL, 22)
            if then_eof:
                got = await asyncio.wait_for(reader.read(), 2)
            else:
                got = await asyncio.wait_for(reader.readline(), 2)
            assert got == b"SSH-2.0-machine\r\n"
            if then_close:
                await asyncio.wait_for(writer.channel.wait_closed(), 2)
            writer.close()

    @pytest.mark.enable_socket
    @pytest.mark.asyncio
    async def test_a_machine_end_nobody_joins_is_let_go(self, keys, monkeypatch):
        """One gateway serves every user, so neither what a machine sends
        nor its channel is held for a worker's end that never opens."""
        monkeypatch.setattr(relay, "_JOIN_TIMEOUT_S", 0.1)
        sshds: list[_Sshd] = []

        def accept(orig_host: str, orig_port: int) -> _Sshd:
            sshds.append(_Sshd())
            return sshds[-1]

        opened = server.open_relay

        async def never_joined(*args):
            await opened(*args)
            raise asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, "gone")

        monkeypatch.setattr(server, "open_relay", never_joined)
        async with self._relay(keys, accept) as (_gateway, _machine, worker):
            with pytest.raises(asyncssh.ChannelOpenError):
                await worker.open_connection(TUNNEL, 22)
            await asyncio.wait_for(sshds[-1].lost.wait(), 2)

    @pytest.mark.enable_socket
    @pytest.mark.asyncio
    async def test_an_abandoned_open_is_closed_when_it_opens(self, keys, monkeypatch):
        """The worker's dial fails on the timeout, the machine's late answer
        opens a channel that is closed at once, and both connections stay up
        for the next dial."""
        monkeypatch.setattr(relay, "GATEWAY_CHANNEL_OPEN_TIMEOUT_S", 0.1)
        answer, sshds = asyncio.Event(), []

        async def accept(orig_host: str, orig_port: int) -> _Sshd:
            await answer.wait()
            sshds.append(_Sshd())
            return sshds[-1]

        async with self._relay(keys, accept) as (gateway, machine, worker):
            with pytest.raises(asyncssh.ChannelOpenError) as raised:
                await worker.open_connection(TUNNEL, 22)
            assert raised.value.reason == relay.GATEWAY_NO_ANSWER
            machine_end = gateway._forwards[TUNNEL][-1].conn
            assert gateway._abandoned.pending_for(machine_end)

            answer.set()
            await asyncio.wait_for(_until(lambda: sshds), 2)
            await asyncio.wait_for(sshds[0].lost.wait(), 2)
            assert not gateway._abandoned.pending_for(machine_end)
            assert not machine.is_closed() and not worker.is_closed()

            reader, writer = await worker.open_connection(TUNNEL, 22)
            assert await asyncio.wait_for(reader.readline(), 2) == (
                b"SSH-2.0-machine\r\n"
            )
            writer.close()


class TestSupersede:
    """A machine that paired again logs in with its old tunnel's key one last
    time and runs ``supersede``, and a dial to that tunnel then says the
    machine paired elsewhere instead of that it is not connected."""

    @pytest.fixture
    def machine(self, tunnels: _Tunnels):
        key = generate_client_key("machine")
        tunnels.tunnel_rows = {
            TUNNEL: {"tunnel_id": TUNNEL, "public_key": key.public_key}
        }
        return key

    @asynccontextmanager
    async def _machine_login(self, key):
        gateway = Gateway(object())  # type: ignore[arg-type]
        acceptor = await gateway._listen(
            asyncssh.generate_private_key("ssh-ed25519"),
            GatewayAddress("127.0.0.1", 0),
            dialer=False,
        )
        try:
            async with asyncssh.connect(
                "127.0.0.1",
                acceptor.get_port(),
                username=TUNNEL,
                client_keys=[asyncssh.import_private_key(key.private_key)],
                known_hosts=None,
                agent_path=None,
                config=None,
                connect_timeout=5,
            ) as conn:
                yield conn
        finally:
            acceptor.close()

    @pytest.mark.needs_host("loopback")
    @pytest.mark.asyncio
    @pytest.mark.enable_socket  # a loopback listener, nothing beyond it
    async def test_a_machine_says_its_tunnel_was_superseded(self, tunnels, machine):
        async with self._machine_login(machine) as conn:
            ran = await conn.run("supersede")

        assert ran.exit_status == 0
        assert tunnels.writes == [("superseded", TUNNEL)]

    @pytest.mark.needs_host("loopback")
    @pytest.mark.asyncio
    @pytest.mark.enable_socket
    async def test_a_machine_may_run_nothing_else(self, tunnels, machine):
        async with self._machine_login(machine) as conn:
            with pytest.raises(asyncssh.ChannelOpenError):
                await conn.run("supersede; id")

        assert tunnels.writes == []

    @pytest.mark.needs_host("loopback")
    @pytest.mark.asyncio
    @pytest.mark.enable_socket
    async def test_a_login_says_it_once(self, tunnels, machine):
        async with self._machine_login(machine) as conn:
            assert (await conn.run("supersede")).exit_status == 0
            with pytest.raises(asyncssh.ChannelOpenError):
                await conn.run("supersede")

        assert tunnels.writes == [("superseded", TUNNEL)]

    @pytest.mark.asyncio
    async def test_a_login_holding_a_forward_says_nothing_and_one_that_spoke_holds_none(
        self, tunnels, machine
    ):
        gateway = Gateway(object())  # type: ignore[arg-type]
        async with _serving(gateway):
            forwarding, _ = await TestWhatALoginMayHold._logged_in(gateway)
            assert await forwarding.server_requested("langalpha", 22)
            assert forwarding.session_requested() is False

            superseding, _ = await TestWhatALoginMayHold._logged_in(gateway)
            assert superseding.session_requested()
            assert superseding.server_requested("langalpha", 22) is False

    @pytest.mark.needs_host("loopback")
    @pytest.mark.asyncio
    @pytest.mark.enable_socket
    async def test_a_write_that_failed_answers_so(self, tunnels, machine):
        tunnels.supersede_fails = True
        async with self._machine_login(machine) as conn:
            ran = await conn.run("supersede")

        assert ran.exit_status == 1

    def test_the_workers_login_runs_nothing(self):
        login = server._Login(Gateway(object()), dialer=True, machines=True)  # type: ignore[arg-type]
        login._authed = True  # the dialer's login, which names no tunnel

        assert login.session_requested() is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "row,reason",
        [
            ({"state": "paired_elsewhere"}, "paired elsewhere"),
            ({"state": "down"}, "not connected"),
            ({"state": "unsettled"}, "starting"),
            (None, "not connected"),
        ],
        ids=["superseded", "down", "gateway-settling", "gone"],
    )
    async def test_a_dial_to_a_tunnel_with_none_up_says_why(self, tunnels, row, reason):
        if row is not None:
            tunnels.tunnel_rows = {TUNNEL: {"tunnel_id": TUNNEL, **row}}
        gateway = Gateway(object())  # type: ignore[arg-type]

        with pytest.raises(asyncssh.ChannelOpenError) as raised:
            await gateway.dial(_Conn(), TUNNEL, "127.0.0.1", 0)  # type: ignore[arg-type]

        assert raised.value.reason == reason

    @pytest.mark.asyncio
    async def test_a_dial_reads_why_while_logins_hold_every_lookup(
        self, tunnels, monkeypatch
    ):
        monkeypatch.setattr(server, "_DIAL_LOOKUP_TIMEOUT_S", 0.5)
        tunnels.tunnel_rows = {TUNNEL: {"tunnel_id": TUNNEL, "state": "paired_elsewhere"}}
        gateway = Gateway(object())  # type: ignore[arg-type]
        for _ in range(server._login_lookup_slots()):
            await gateway.login_lookups.acquire()

        with pytest.raises(asyncssh.ChannelOpenError) as raised:
            await gateway.dial(_Conn(), TUNNEL, "127.0.0.1", 0)  # type: ignore[arg-type]

        assert raised.value.reason == server.GATEWAY_PAIRED_ELSEWHERE

    @pytest.mark.asyncio
    async def test_a_dial_whose_read_fails_or_hangs_says_not_connected(
        self, tunnels, monkeypatch
    ):
        monkeypatch.setattr(server, "_DIAL_LOOKUP_TIMEOUT_S", 0.01)
        gateway = Gateway(object())  # type: ignore[arg-type]
        for answer in (ConnectionError("server closed the connection"), None):

            async def get_tunnel(tunnel_id: str, answer=answer) -> None:
                if answer is not None:
                    raise answer
                await asyncio.Event().wait()

            monkeypatch.setattr(tunnels, "get_tunnel", get_tunnel)
            with pytest.raises(asyncssh.ChannelOpenError) as raised:
                await gateway.dial(_Conn(), TUNNEL, "127.0.0.1", 0)  # type: ignore[arg-type]

            assert raised.value.reason == server.GATEWAY_NOT_CONNECTED


async def sessions_lost(sessions: list[_Session]) -> None:
    while not sessions:
        await asyncio.sleep(0.01)
    await sessions[0].lost.wait()


async def _until(condition) -> None:
    while not condition():
        await asyncio.sleep(0.01)


class TestTheHeldBytesAreCapped:
    def test_a_machine_end_that_sends_past_the_cap_is_closed(self, monkeypatch):
        monkeypatch.setattr(relay, "_MAX_HELD_BYTES", 8)
        machine = relay._MachineSide()
        machine.data_received(b"SSH-2.0")
        machine.data_received(b"-machine\r\n")

        channel = _Channel()
        worker = relay._WorkerSide(machine)
        worker.connection_made(channel)  # type: ignore[arg-type]
        assert channel.data == b"SSH-2.0"
        assert channel.closed


class TestEncryptionKeyAtStart:
    """The gateway decrypts the backend's columns, so it takes the backend's
    check of the key: the public fallback is refused on a multi-user server
    and warned about on a single-user one, whatever address it binds."""

    @pytest.fixture
    def started(self, monkeypatch):
        from src.config.encryption import KNOWN_FALLBACK_KEY

        monkeypatch.setenv("BYOK_ENCRYPTION_KEY", KNOWN_FALLBACK_KEY)
        monkeypatch.setenv("SSH_GATEWAY_LISTEN", "0.0.0.0:2022")
        monkeypatch.delenv("SSH_GATEWAY_DIAL_LISTEN", raising=False)
        monkeypatch.setattr(server, "configure_logging", lambda: None)
        monkeypatch.setattr(server, "_raise_open_file_limit", lambda: None)
        ran = []

        async def run(*_: object) -> int:
            ran.append(True)
            return 0

        monkeypatch.setattr(server, "_run", run)
        return ran

    def test_the_fallback_key_on_a_multi_user_server_exits_before_serving(
        self, started, monkeypatch, caplog
    ):
        from src.config import settings

        monkeypatch.setattr(settings, "HOST_MODE", "platform")

        with caplog.at_level(logging.ERROR, logger=server.__name__):
            with pytest.raises(SystemExit) as exited:
                server.main()

        assert exited.value.code == 1
        assert started == []
        assert "public default" in caplog.text

    def test_the_fallback_key_on_a_single_user_server_is_only_warned_about(
        self, started, monkeypatch, caplog
    ):
        from src.config import settings

        monkeypatch.setattr(settings, "HOST_MODE", "oss")

        with caplog.at_level(logging.WARNING, logger=server.__name__):
            with pytest.raises(SystemExit) as exited:
                server.main()

        assert exited.value.code == 0
        assert started == [True]
        assert "publicly known" in caplog.text
