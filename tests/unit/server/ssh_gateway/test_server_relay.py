"""The gateway relaying a machine's tunnel over real SSH connections."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import asyncssh
import pytest

from harness.core.sandbox.providers.ssh import generate_client_key
from src.server.ssh_gateway import relay, server
from src.server.services.ssh_tunnels import GatewayAddress
from src.server.ssh_gateway.server import Gateway


from tests.unit.server.ssh_gateway.gateway_fakes import (
    TUNNEL,
    KEX,
    _Tunnels,
    _Conn,
    _serving,
    _Session,
    _Speaker,
    _Channel,
    _Sshd,
    sessions_lost,
    _until,
)

# What each wait on an event may take before it counts as a hang: a bound,
# never part of what a test asserts, so a loaded machine reads alike.
_HANG_S = 10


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
                _until(lambda: channel.data == b"SSH-2.0-machine\r\n"), _HANG_S
            )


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
            acceptor = await gateway._listen(
                host_key, GatewayAddress("127.0.0.1", 0), KEX
            )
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
                        _HANG_S,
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
                got = await asyncio.wait_for(reader.read(), _HANG_S)
            else:
                got = await asyncio.wait_for(reader.readline(), _HANG_S)
            assert got == b"SSH-2.0-machine\r\n"
            if then_close:
                await asyncio.wait_for(writer.channel.wait_closed(), _HANG_S)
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
            await asyncio.wait_for(sshds[-1].lost.wait(), _HANG_S)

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
            await asyncio.wait_for(_until(lambda: sshds), _HANG_S)
            await asyncio.wait_for(sshds[0].lost.wait(), _HANG_S)
            assert not gateway._abandoned.pending_for(machine_end)
            assert not machine.is_closed() and not worker.is_closed()

            reader, writer = await worker.open_connection(TUNNEL, 22)
            assert await asyncio.wait_for(reader.readline(), _HANG_S) == (
                b"SSH-2.0-machine\r\n"
            )
            writer.close()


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
                host_key, GatewayAddress("127.0.0.1", 0), KEX, dialer=False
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
            await asyncio.wait_for(sessions_lost(sessions), _HANG_S)
            assert not conn.is_closed()
            assert TUNNEL in gateway._forwards
            assert not gateway._abandoned.pending_for(
                gateway._forwards[TUNNEL][-1].conn
            )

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

            await asyncio.wait_for(_until(lambda: TUNNEL not in gateway._forwards), _HANG_S)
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
