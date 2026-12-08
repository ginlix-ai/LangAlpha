"""A machine's control channel, held to the examples both sides' tests read.

``helper/contract/control-from-helper`` holds every message a helper sends
and ``control-from-gateway`` every one the gateway sends. Each helper message
must parse and land where it belongs, and each the gateway sends must have
the shape of one of its examples, so neither side can drift alone.
"""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path

import asyncssh
import pytest

from harness.core.sandbox.providers.ssh import generate_client_key
from src.server.services.ssh_tunnels import GatewayAddress
from src.server.ssh_gateway import control, endings, server
from src.server.ssh_gateway.endings import Ending
from src.server.ssh_gateway.server import Gateway
from tests.unit.server.ssh_gateway.gateway_fakes import (
    KEX,
    TUNNEL,
    _Session,
    _Tunnels,
    _serving,
    _until,
)

CONTRACT = Path(__file__).resolve().parents[4] / "helper" / "contract"


def _examples(name: str) -> list[dict]:
    return [
        json.loads(line)
        for line in (CONTRACT / name).read_text().splitlines()
        if line.strip()
    ]


FROM_HELPER = _examples("control-from-helper")
FROM_GATEWAY = _examples("control-from-gateway")
API = next(m["api"] for m in FROM_GATEWAY if "api" in m)


def _shape(message: dict) -> tuple:
    return message["type"], tuple(
        sorted((key, type(value).__name__) for key, value in message.items())
    )


class _Heard(_Tunnels):
    """The database as the gateway's control side uses it: the tunnel's row
    holds the owner's choices and asks, and what came back."""

    def __init__(self) -> None:
        super().__init__()
        self.said: list[list[dict]] = []
        self.keep_awake: bool | None = None
        self.ask: dict | None = None
        self.diagnostics: list[dict] = []

    async def record_control(self, tunnel_id: str, messages) -> None:
        assert tunnel_id == TUNNEL
        # How long each waited to be written, which the fold takes off a
        # run's start; kept apart so the messages compare as sent.
        assert all(m["waited_s"] >= 0 for m in messages)
        self.said.append([{k: v for k, v in m.items() if k != "waited_s"} for m in messages])

    async def tunnel_keep_awake(self, tunnel_id: str) -> bool | None:
        return self.keep_awake

    async def diagnostics_ask(self, tunnel_id: str) -> dict | None:
        return self.ask

    async def record_diagnostics(self, tunnel_id, ask_id, checks, log_tail) -> bool:
        if self.ask is None or self.ask["id"] != ask_id:
            return False
        self.diagnostics.append(
            {"id": ask_id, "checks": checks, "log_tail": log_tail if self.ask["logs"] else None}
        )
        self.ask = None
        return True


@pytest.fixture
def tunnels(monkeypatch: pytest.MonkeyPatch) -> _Heard:
    fake = _Heard()
    monkeypatch.setattr(server, "tunnels_db", fake)
    monkeypatch.setattr(control, "tunnels_db", fake)
    monkeypatch.setattr(control, "helper_api", lambda: None)
    return fake


@pytest.fixture
def machine(tunnels: _Heard) -> asyncssh.SSHKey:
    key = generate_client_key("machine")
    tunnels.tunnel_rows = {TUNNEL: {"tunnel_id": TUNNEL, "public_key": key.public_key}}
    return asyncssh.import_private_key(key.private_key)


@pytest.fixture
def events(monkeypatch: pytest.MonkeyPatch) -> list[dict]:
    seen: list[dict] = []
    monkeypatch.setattr(
        endings,
        "write_event",
        lambda stream, event, **fields: seen.append({"event": event, **fields}),
    )
    return seen


def _kick(gateway: Gateway, send: str) -> None:
    gateway.controls.kicked(json.dumps({"tunnel_id": TUNNEL, "send": send}))


class _Machine:
    """A machine's login with its forward up and its control channel open."""

    def __init__(self, conn, writer, reader) -> None:
        self.conn, self._writer, self._reader = conn, writer, reader

    def say(self, *messages: dict) -> None:
        self._writer.write(b"".join(control.encode(m) for m in messages))

    async def heard(self, n: int = 1) -> list[dict]:
        return [
            json.loads(await asyncio.wait_for(self._reader.readline(), 2))
            for _ in range(n)
        ]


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


async def _forwarding(gateway: Gateway, port: int, key: asyncssh.SSHKey):
    conn = await _login(port, key)
    await conn.create_server(lambda *_: _Session(), "langalpha", 22)
    await asyncio.wait_for(
        _until(lambda: any(f.ready for f in gateway._forwards.get(TUNNEL, ()))), 2
    )
    return conn


def _channel(gateway: Gateway) -> control.ControlSession | None:
    """The tunnel's control channel, once it is open."""
    session = gateway.controls.session_of(TUNNEL)
    return session if session is not None and session._open else None


@asynccontextmanager
async def _machine(key: asyncssh.SSHKey):
    async with _gateway() as (gateway, port):
        conn = await _forwarding(gateway, port, key)
        writer, reader, _ = await conn.open_session(
            subsystem=control.SUBSYSTEM, encoding=None
        )
        await asyncio.wait_for(_until(lambda: _channel(gateway) is not None), 2)
        try:
            yield gateway, _Machine(conn, writer, reader)
        finally:
            conn.close()


def test_every_helper_message_in_the_contract_parses_and_is_acted_on():
    """Both ways: what the contract says a helper sends, the gateway acts on,
    and what the gateway acts on has an example there."""
    for message in FROM_HELPER:
        assert control.parse(json.dumps(message).encode()) == message
    assert {m["type"] for m in FROM_HELPER} == control.HANDLED


def test_what_is_not_a_message_is_none():
    for line in (b"\xff\xfe", b"[1]", b'{"kind": "hello"}', b'{"type": 1}', b""):
        assert control.parse(line) is None


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_the_gateway_sends_every_message_of_the_contract_and_only_those(
    tunnels, machine, monkeypatch
):
    """Both ways: each message the gateway sends has the shape of one of
    ``control-from-gateway``'s lines, and each of those lines is one it sends."""
    of = lambda kind: [m for m in FROM_HELPER if m["type"] == kind]  # noqa: E731
    farewells = [m for m in FROM_HELPER if m["type"] in control.FAREWELLS]
    # One hello a channel: the second example is the next connect's.
    health = [
        m
        for m in FROM_HELPER
        if m["type"] in control.HEALTH_MESSAGES and m is not of("hello")[1]
    ]
    sent: list[dict] = []
    # The machine stays to hear the rest after its farewells.
    monkeypatch.setattr(control, "_TOLD_WAIT_S", 60)
    async with _machine(machine) as (gateway, box):
        # Settings: the API alone, the owner's choice alone, then both.
        monkeypatch.setattr(control, "helper_api", lambda: API)
        box.say(of("hello")[0])
        sent += await box.heard()
        monkeypatch.setattr(control, "helper_api", lambda: None)
        tunnels.keep_awake = True
        _kick(gateway, "settings")
        sent += await box.heard()
        monkeypatch.setattr(control, "helper_api", lambda: API)
        _kick(gateway, "settings")
        sent += await box.heard()

        box.say(*of("state"), *farewells)
        sent += await box.heard(len(farewells))  # an ack each

        for asked in [m for m in FROM_GATEWAY if m["type"] == "collect"]:
            tunnels.ask = {"id": asked["id"], "logs": asked["logs"]}
            _kick(gateway, "collect")
            heard = await box.heard()
            sent += heard
            box.say({**of("diagnostics")[0], "id": heard[0]["id"]})
            await asyncio.wait_for(_until(lambda: tunnels.ask is None), 2)
        await asyncio.wait_for(
            _until(lambda: sum(map(len, tunnels.said)) == len(health)), 2
        )

        gateway._drop(TUNNEL, "it was removed", Ending.REMOVED)
        sent += await box.heard()

    shapes = {_shape(m) for m in FROM_GATEWAY}
    assert all(_shape(m) in shapes for m in sent), sent
    assert {_shape(m) for m in sent} == shapes
    assert [m["of"] for m in sent if m["type"] == "ack"] == [m["type"] for m in farewells]
    assert [m for batch in tunnels.said for m in batch] == health
    with_logs, without = tunnels.diagnostics
    assert with_logs["log_tail"] == of("diagnostics")[0]["log_tail"]
    assert with_logs["checks"] == of("diagnostics")[0]["checks"]
    assert without["log_tail"] is None


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_a_hello_and_its_state_are_written_together(tunnels, machine):
    hello, state = FROM_HELPER[0], FROM_HELPER[2]
    async with _machine(machine) as (gateway, box):
        box.say(hello, state)
        await asyncio.wait_for(_until(lambda: tunnels.said), 2)
        await asyncio.sleep(0.05)

    assert tunnels.said == [[hello, state]]


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_a_channel_takes_one_hello_and_the_next_connect_its_own(tunnels, machine):
    first, second = [m for m in FROM_HELPER if m["type"] == "hello"]
    async with _machine(machine) as (gateway, box):
        box.say(first, second)
        await asyncio.wait_for(_until(lambda: tunnels.said), 2)
        await asyncio.sleep(0.05)
    async with _machine(machine) as (gateway, box):
        box.say(second)
        await asyncio.wait_for(_until(lambda: len(tunnels.said) == 2), 2)

    assert tunnels.said == [[first], [second]]


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_a_machine_that_said_farewell_and_stayed_is_closed_for_it(
    tunnels, machine, monkeypatch
):
    """Its link went before its close could: dials must stop going to it."""
    monkeypatch.setattr(control, "_TOLD_WAIT_S", 0.1)
    sleeping = next(m for m in FROM_HELPER if m["type"] == "sleeping")
    async with _machine(machine) as (gateway, box):
        box.say(sleeping)
        await box.heard()
        await asyncio.wait_for(_until(lambda: gateway._ready_forward(TUNNEL) is None), 2)


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_a_channel_past_its_rate_is_closed(tunnels, machine, monkeypatch):
    monkeypatch.setattr(control, "_LINES_BURST", 3)
    state = next(m for m in FROM_HELPER if m["type"] == "state")
    async with _machine(machine) as (gateway, box):
        box.say(*[state] * 4)
        await asyncio.wait_for(_until(lambda: gateway.controls.session_of(TUNNEL) is None or not gateway.controls.session_of(TUNNEL)._open), 2)

    assert tunnels.said == []


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_a_hello_is_told_the_api_before_the_owner_chose(
    tunnels, machine, monkeypatch
):
    """A helper paired before it kept the API learns it on its next connect."""
    monkeypatch.setattr(control, "helper_api", lambda: API)
    async with _machine(machine) as (gateway, box):
        box.say(FROM_HELPER[0])

        assert await box.heard() == [{"type": "settings", "api": API}]


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_no_settings_are_sent_with_nothing_to_tell(tunnels, machine):
    sleeping = {"type": "sleeping", "cause": "system sleep"}
    async with _machine(machine) as (gateway, box):
        box.say(FROM_HELPER[0])
        await asyncio.wait_for(_until(lambda: tunnels.said), 2)
        _kick(gateway, "settings")
        await asyncio.sleep(0.05)
        box.say(sleeping)

        assert await box.heard() == [{"type": "ack", "of": "sleeping"}]


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_diagnostics_nobody_asked_for_are_not_kept(tunnels, machine):
    diagnostics = FROM_HELPER[-1]
    async with _machine(machine) as (gateway, box):
        box.say(diagnostics)
        tunnels.ask = {"id": "another", "logs": True}
        box.say(diagnostics)
        await asyncio.sleep(0.1)

    assert tunnels.diagnostics == []


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_a_kick_with_nothing_asked_sends_nothing(tunnels, machine):
    async with _machine(machine) as (gateway, box):
        _kick(gateway, "collect")
        for payload in (
            json.dumps({"tunnel_id": TUNNEL, "send": "removed"}),
            json.dumps({"tunnel_id": TUNNEL}),
            "not json",
        ):
            gateway.controls.kicked(payload)
        await asyncio.sleep(0.05)
        box.say({"type": "sleeping", "cause": "system sleep"})

        assert await box.heard() == [{"type": "ack", "of": "sleeping"}]


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_one_control_channel_a_login_and_only_once_its_forward_is_up(
    tunnels, machine
):
    async with _gateway() as (gateway, port):
        async with await _login(port, machine) as early:
            with pytest.raises(asyncssh.ChannelOpenError):
                await early.open_session(subsystem=control.SUBSYSTEM)
        conn = await _forwarding(gateway, port, machine)
        async with conn:
            await conn.open_session(subsystem=control.SUBSYSTEM)
            with pytest.raises(asyncssh.ChannelOpenError):
                await conn.open_session(subsystem=control.SUBSYSTEM)
        conn = await _forwarding(gateway, port, machine)
        async with conn:
            # A session that asks for anything else uses the login's one.
            with pytest.raises(asyncssh.ChannelOpenError):
                await conn.run("id")
            with pytest.raises(asyncssh.ChannelOpenError):
                await conn.open_session(subsystem=control.SUBSYSTEM)


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_a_line_past_the_cap_ends_the_channel_and_keeps_the_tunnel(
    tunnels, machine
):
    async with _machine(machine) as (gateway, box):
        box._writer.write(b'{"type":"hello","pad":"' + b"a" * control.LINE_MAX + b'"}\n')
        assert await asyncio.wait_for(box._reader.read(), 2) == b""
        await asyncio.sleep(0.05)

        assert not box.conn.is_closed()
        assert TUNNEL in gateway._forwards
        assert _channel(gateway) is None


@pytest.mark.enable_socket
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "farewell,cause",
    [
        ({"type": "sleeping", "cause": "system sleep"}, "asleep"),
        ({"type": "stopping", "cause": "shutdown"}, "shut_down"),
        ({"type": "stopping", "cause": "uninstall"}, "removed"),
        # A cause this gateway does not know is acknowledged, and the close
        # reads as the machine's.
        ({"type": "stopping", "cause": "restart"}, Ending.MACHINE_CLOSED),
    ],
)
async def test_a_machine_that_said_why_it_went_is_the_disconnects_cause(
    tunnels, machine, events, farewell, cause
):
    async with _machine(machine) as (gateway, box):
        box.say(farewell)
        assert await box.heard() == [{"type": "ack", "of": farewell["type"]}]
        box.conn.close()
        await asyncio.wait_for(
            _until(lambda: any(e["event"] == "disconnected" for e in events)), 2
        )

    (ended,) = [e for e in events if e["event"] == "disconnected"]
    assert ended["cause"] == cause


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_a_machine_whose_tunnel_was_removed_is_told_before_it_is_closed(
    tunnels, machine, events
):
    """So its helper stops, rather than connect again to a tunnel that is gone."""
    async with _machine(machine) as (gateway, box):
        gateway._drop(TUNNEL, "it was removed", Ending.REMOVED)

        assert await box.heard() == [{"type": "removed"}]
        await asyncio.wait_for(
            _until(lambda: any(e["event"] == "disconnected" for e in events)), 2
        )

    (ended,) = [e for e in events if e["event"] == "disconnected"]
    assert ended["cause"] == Ending.REMOVED


def test_a_tunnel_with_no_channel_open_has_none_to_tell():
    assert Gateway(object()).controls.session_of(TUNNEL) is None  # type: ignore[arg-type]
