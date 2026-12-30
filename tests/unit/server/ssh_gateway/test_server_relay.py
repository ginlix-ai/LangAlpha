"""The gateway relaying a machine's tunnel over real SSH connections."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from unittest.mock import MagicMock

import asyncssh
import pytest

from harness.core.sandbox.providers.ssh import generate_client_key
from src.server.ssh_gateway import relay, server, uplink
from src.server.services.ssh_tunnels import GatewayAddress
from src.server.ssh_gateway.server import Gateway


from tests.unit.server.ssh_gateway.gateway_fakes import (
    TUNNEL,
    KEX,
    _TunnelsDb,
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


class _KeepaliveClock:
    """A connection's keepalive timer on a clock the test moves, every other
    timer left on the event loop's: an interval passes only when the test
    says so, never because a loaded machine stalled the loop.

    asyncssh arms the timer through its connection's loop (``call_later``),
    restarts it on every byte received and cancels it on close, so this
    stands in for that loop and hands everything else to the real one."""

    class _Timer:
        def __init__(self, when: float, callback) -> None:
            self.when = when
            self.callback = callback
            self.cancelled = False

        def cancel(self) -> None:
            self.cancelled = True

    def __init__(self, conn: asyncssh.SSHServerConnection, monkeypatch) -> None:
        self._conn = conn
        self._loop = conn._loop
        self._timers: list[_KeepaliveClock._Timer] = []
        self.now = 0.0
        self.fired = 0
        monkeypatch.setattr(conn, "_loop", self)
        conn._reset_keepalive_timer()  # off the loop's clock, onto this one

    def __getattr__(self, name: str):
        return getattr(self._loop, name)

    def call_later(self, delay, callback, *args, context=None):
        if callback != self._conn._keepalive_timer_callback:
            return self._loop.call_later(delay, callback, *args, context=context)
        self._timers.append(self._Timer(self.now + delay, callback))
        return self._timers[-1]

    def advance(self, seconds: float) -> None:
        """Move the clock on, firing each keepalive timer that falls due."""
        self.now += seconds
        while due := [t for t in self._timers if t.when <= self.now]:
            timer = min(due, key=lambda t: t.when)
            self._timers.remove(timer)
            if not timer.cancelled:
                self.fired += 1
                timer.callback()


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
            # The banner lands with nobody joined yet, held by the machine's end.
            await asyncio.wait_for(
                _until(lambda: worker_end._machine._held == b"SSH-2.0-machine\r\n"),
                _HANG_S,
            )
            channel = _Channel()
            worker_end.connection_made(channel)  # type: ignore[arg-type]
            await asyncio.wait_for(
                _until(lambda: channel.data == b"SSH-2.0-machine\r\n"), _HANG_S
            )


@pytest.mark.needs_host("loopback")
class TestDataHeldForASlowWorker:
    @pytest.mark.asyncio
    async def test_handing_it_over_does_not_read_as_a_fast_uplink(self):
        """asyncssh hands over everything a paused channel held in one call,
        and tops its window up as it goes: measured packet by packet, that
        call alone would grant the machine the full window again."""
        machine = relay._MachineSide(relay.Uplink())
        chan = asyncssh.SSHTCPChannel(
            MagicMock(), asyncio.get_running_loop(), None, "strict", uplink._MAX_WINDOW, 32768
        )
        chan._session = machine
        chan._send_state, chan._recv_paused = "open", False
        granted: list[int] = []
        chan.send_packet = lambda _kind, size: granted.append(int.from_bytes(size, "big"))  # type: ignore[method-assign, assignment]
        machine.connection_made(chan)
        machine._worker = MagicMock()
        chan._init_recv_window = uplink.MIN_WINDOW  # it went quiet meanwhile

        machine.pause_reading()
        for _ in range(64):
            chan._accept_data(bytes(uplink.MIN_WINDOW))
        assert (granted, len(chan._recv_buf)) == ([], 64)
        machine.resume_reading()
        assert not chan._recv_buf

        assert machine._uplink._budget <= 2 * uplink._START_BUDGET
        assert sum(granted) <= 2 * uplink.MIN_WINDOW
        # What lands from here on is measured as it lands.
        chan._accept_data(bytes(uplink.MIN_WINDOW))
        assert machine._uplink._arrived == uplink.MIN_WINDOW
        machine._join_due.cancel()


class TestARelayEndToEnd:
    """A worker's dial over real connections on loopback: the worker logs in
    as the dialer and opens a channel to the tunnel, the machine answers it
    through its ``-R`` forward. Pins the relay to asyncssh's real channel
    order, so an upgrade that changes it fails here rather than in a login."""

    @pytest.fixture
    def keys(self, tunnels: _TunnelsDb):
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
        """Hand asyncssh the worker's side only once what the machine sent
        has landed on the machine's side, with nobody joined to it yet: its
        banner, then its end of file, or its close when it sent one (a close
        right behind an end of file reaches the machine's side alone)."""
        opened = server.open_relay

        async def open_late(*args):
            worker_side = await opened(*args)
            sshd, machine_side = sshds[-1], worker_side._machine

            def landed() -> bool:
                if machine_side._held != b"SSH-2.0-machine\r\n":
                    return False
                if sshd.then_close:
                    return machine_side._released
                return machine_side._held_eof == sshd.then_eof

            await asyncio.wait_for(_until(landed), _HANG_S)
            return worker_side

        monkeypatch.setattr(server, "open_relay", open_late)

    @pytest.mark.enable_socket
    @pytest.mark.asyncio
    async def test_a_machine_is_granted_a_small_window_that_grows_as_its_data_lands(
        self, keys
    ):
        """What the machine may queue is the gateway's to say (``uplink``),
        through an asyncssh field with no public setter: an upgrade that
        stops reading it fails here."""
        granted: list[int] = []

        class _Bulk(asyncssh.SSHTCPSession):
            def connection_made(self, chan):
                self.chan = chan

                flush = chan._flush_send_buf

                def flushing():
                    granted.append(chan._send_window)
                    flush()

                chan._flush_send_buf = flushing

            def session_started(self):
                self.chan.write(bytes(8 * 1024 * 1024))

        async with self._relay(keys, lambda _host, _port: _Bulk()) as (
            _gateway,
            _machine,
            worker,
        ):
            reader, _writer = await worker.open_connection(TUNNEL, 22)
            assert granted[0] == uplink.MIN_WINDOW

            async def grown() -> None:
                while max(granted) <= 8 * uplink.MIN_WINDOW:
                    assert await reader.read(64 * 1024)

            await asyncio.wait_for(grown(), _HANG_S)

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
    def machine_key(self, tunnels: _TunnelsDb) -> asyncssh.SSHKey:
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
                    await asyncio.wait_for(
                        _until(
                            lambda: any(
                                f.ready for f in gateway._forwards.get(TUNNEL, ())
                            )
                        ),
                        _HANG_S,
                    )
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
        proof enough that it is there.

        On a clock the test moves, at the gateway's own interval and count:
        one interval of silence sends a keepalive the machine never answers,
        then the machine sends a little under an interval apart, each send
        landed before the clock moves on, for three times the interval x
        (count + 1) a silent machine is given."""
        interval = server.KEEPALIVE_INTERVAL_S

        async def accept(orig_host: str, orig_port: int) -> _Session:
            return _Session()

        async with self._tunnel(machine_key, accept) as (gateway, conn):
            machine_end = gateway._forwards[TUNNEL][-1].conn
            clock = _KeepaliveClock(machine_end, monkeypatch)
            conn._process_keepalive_at_openssh_dot_com_global_request = lambda packet: (
                None
            )
            landed = asyncio.Event()
            monkeypatch.setattr(
                machine_end._owner,
                "debug_msg_received",
                lambda msg, lang, always_display: landed.set(),
            )

            clock.advance(interval)
            assert clock.fired == 1  # a keepalive out, never to be answered

            for _ in range(3 * (server.KEEPALIVE_COUNT_MAX + 1)):
                landed.clear()
                conn.send_debug("busy")
                await asyncio.wait_for(landed.wait(), _HANG_S)
                clock.advance(interval * 0.9)
                assert clock.fired == 1  # what it sent restarted the interval
            assert TUNNEL in gateway._forwards
            assert not machine_end.is_closed() and not conn.is_closed()
