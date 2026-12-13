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
from src.server.ssh_gateway import control, endings
from src.server.ssh_gateway.endings import Ending
from src.server.ssh_gateway.login import Login
from src.server.ssh_gateway.server import Gateway
from tests.unit.server.ssh_gateway.gateway_fakes import (
    KEX,
    TUNNEL,
    _Session,
    _TunnelsDb,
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


class _HealthDb:
    """``database.ssh_tunnel_health`` as the control side uses it: the
    tunnel's row holds the owner's choices and asks, and what came back."""

    def __init__(self) -> None:
        self.said: list[list[dict]] = []
        self.keep_awake: bool | None = None
        self.ask: dict | None = None
        self.diagnostics: list[dict] = []
        # Writes of what a helper said that fail before one goes through.
        self.failing_writes = 0
        # Writes of diagnostics that fail before one goes through.
        self.failing_diagnostics = 0

    async def record_control(self, tunnel_id: str, messages) -> None:
        assert tunnel_id == TUNNEL
        if self.failing_writes:
            self.failing_writes -= 1
            raise ConnectionError("server closed the connection unexpectedly")
        # How long each waited to be written, which the fold takes off a
        # run's start; kept apart so the messages compare as sent.
        assert all(m["waited_s"] >= 0 for m in messages)
        self.said.append([{k: v for k, v in m.items() if k != "waited_s"} for m in messages])

    async def tunnel_keep_awake(self, tunnel_id: str) -> bool | None:
        return self.keep_awake

    async def control_requests(self, listening):
        await asyncio.Event().wait()
        yield ""  # pragma: no cover

    async def diagnostics_ask(self, tunnel_id: str) -> dict | None:
        return self.ask

    async def record_diagnostics(self, tunnel_id, ask_id, checks, log_tail) -> bool:
        if self.failing_diagnostics:
            self.failing_diagnostics -= 1
            raise ConnectionError("server closed the connection unexpectedly")
        if self.ask is None or self.ask["id"] != ask_id:
            return False
        self.diagnostics.append(
            {"id": ask_id, "checks": checks, "log_tail": log_tail if self.ask["logs"] else None}
        )
        self.ask = None
        return True


@pytest.fixture(autouse=True)
def health(monkeypatch: pytest.MonkeyPatch) -> _HealthDb:
    fake = _HealthDb()
    monkeypatch.setattr(control, "health_db", fake)
    monkeypatch.setattr(control, "helper_api", lambda: None)
    return fake


@pytest.fixture
def machine(tunnels: _TunnelsDb) -> asyncssh.SSHKey:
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
    assert {m["type"] for m in FROM_HELPER} == control.HEALTH_MESSAGES | {"diagnostics"}


def test_what_is_not_a_message_is_none():
    for line in (b"\xff\xfe", b"[1]", b'{"kind": "hello"}', b'{"type": 1}', b""):
        assert control.parse(line) is None


@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_the_gateway_sends_every_message_of_the_contract_and_only_those(
    tunnels, health, machine, monkeypatch
):
    """Both ways: each message the gateway sends has the shape of one of
    ``control-from-gateway``'s lines, and each of those lines is one it sends."""
    of = lambda kind: [m for m in FROM_HELPER if m["type"] == kind]  # noqa: E731
    farewells = [m for m in FROM_HELPER if m["type"] in control.FAREWELLS]
    # One hello a channel: the second example is the next connect's.
    of_health = [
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
        health.keep_awake = True
        _kick(gateway, "settings")
        sent += await box.heard()
        monkeypatch.setattr(control, "helper_api", lambda: API)
        _kick(gateway, "settings")
        sent += await box.heard()

        box.say(*of("state"), *farewells)
        sent += await box.heard(len(farewells))  # an ack each

        for asked in [m for m in FROM_GATEWAY if m["type"] == "collect"]:
            health.ask = {"id": asked["id"], "logs": asked["logs"]}
            _kick(gateway, "collect")
            heard = await box.heard()
            sent += heard
            box.say({**of("diagnostics")[0], "id": heard[0]["id"]})
            await asyncio.wait_for(_until(lambda: health.ask is None), 2)
        await asyncio.wait_for(
            _until(lambda: sum(map(len, health.said)) == len(of_health)), 2
        )

        gateway._drop(TUNNEL, "it was removed", Ending.REMOVED)
        sent += await box.heard()

    shapes = {_shape(m) for m in FROM_GATEWAY}
    assert all(_shape(m) in shapes for m in sent), sent
    assert {_shape(m) for m in sent} == shapes
    assert [m["of"] for m in sent if m["type"] == "ack"] == [m["type"] for m in farewells]
    assert [m for batch in health.said for m in batch] == of_health
    with_logs, without = health.diagnostics
    assert with_logs["log_tail"] == of("diagnostics")[0]["log_tail"]
    assert with_logs["checks"] == of("diagnostics")[0]["checks"]
    assert without["log_tail"] is None


@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_a_hello_and_its_state_are_written_together(tunnels, health, machine):
    hello, state = FROM_HELPER[0], FROM_HELPER[2]
    async with _machine(machine) as (gateway, box):
        box.say(hello, state)
        await asyncio.wait_for(_until(lambda: health.said), 2)
        await asyncio.sleep(0.05)

    assert health.said == [[hello, state]]


@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_a_hello_whose_write_failed_is_written_on_a_later_try(
    tunnels, health, machine, monkeypatch
):
    """A passing database error keeps what was said, and what came while it
    waited goes in the same write after it."""
    monkeypatch.setattr(control, "_SAID_RETRY_S", (0.05, 0.05))
    health.failing_writes = 2
    hello, state = FROM_HELPER[0], FROM_HELPER[2]
    async with _machine(machine) as (gateway, box):
        box.say(hello)
        await asyncio.sleep(0.02)
        box.say(state)
        await asyncio.wait_for(_until(lambda: health.said), 2)

    assert health.said == [[hello, state]]


@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_a_channel_takes_one_hello_and_the_next_connect_its_own(tunnels, health, machine):
    first, second = [m for m in FROM_HELPER if m["type"] == "hello"]
    async with _machine(machine) as (gateway, box):
        box.say(first, second)
        await asyncio.wait_for(_until(lambda: health.said), 2)
        await asyncio.sleep(0.05)
    async with _machine(machine) as (gateway, box):
        box.say(second)
        await asyncio.wait_for(_until(lambda: len(health.said) == 2), 2)

    assert health.said == [[first], [second]]


@pytest.mark.needs_host("loopback")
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


@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_a_channel_past_its_rate_is_closed(tunnels, health, machine, monkeypatch):
    monkeypatch.setattr(control, "_LINES_BURST", 3)
    state = next(m for m in FROM_HELPER if m["type"] == "state")
    async with _machine(machine) as (gateway, box):
        box.say(*[state] * 4)
        await asyncio.wait_for(_until(lambda: gateway.controls.session_of(TUNNEL) is None or not gateway.controls.session_of(TUNNEL)._open), 2)

    assert health.said == []


@pytest.mark.needs_host("loopback")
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


@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_no_settings_are_sent_with_nothing_to_tell(tunnels, health, machine):
    sleeping = {"type": "sleeping", "cause": "system sleep"}
    async with _machine(machine) as (gateway, box):
        box.say(FROM_HELPER[0])
        await asyncio.wait_for(_until(lambda: health.said), 2)
        _kick(gateway, "settings")
        await asyncio.sleep(0.05)
        box.say(sleeping)

        assert await box.heard() == [{"type": "ack", "of": "sleeping"}]


@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_diagnostics_nobody_asked_for_are_not_kept(tunnels, health, machine):
    diagnostics = FROM_HELPER[-1]
    async with _machine(machine) as (gateway, box):
        box.say(diagnostics)
        health.ask = {"id": "another", "logs": True}
        box.say(diagnostics)
        await asyncio.sleep(0.1)

    assert health.diagnostics == []


@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_a_choice_and_an_ask_whose_kicks_were_lost_reach_the_machine(
    tunnels, health, machine
):
    """What the owner chose while the listener was away is sent once it is
    back, as each kick would have sent it."""
    async with _machine(machine) as (gateway, box):
        health.keep_awake = True
        health.ask = {"id": "ask-1", "logs": False}
        gateway.controls.reconcile()

        heard = await box.heard(2)

    assert sorted(heard, key=lambda m: m["type"]) == [
        {"type": "collect", "id": "ask-1", "logs": False},
        {"type": "settings", "keep_awake": True},
    ]


@pytest.mark.asyncio
async def test_the_listener_rereads_the_rows_each_time_it_is_listening(
    health, monkeypatch
):
    """A listener that lost its connection rereads once it listens again,
    since a kick sent meanwhile is gone; never before its LISTEN is in place."""
    monkeypatch.setattr(control, "_LISTEN_RETRY_S", 0)
    subscribed = 0
    order: list[str] = []

    async def control_requests(listening):
        nonlocal subscribed
        subscribed += 1
        if subscribed == 1:
            raise ConnectionError("server closed the connection unexpectedly")
        order.append("listening")
        listening()
        if subscribed == 2:
            raise ConnectionError("server closed the connection unexpectedly")
        await asyncio.Event().wait()
        yield ""  # pragma: no cover

    health.control_requests = control_requests
    controls = control.Controls(
        login_of=lambda _: None,
        lock=lambda _: asyncio.Lock(),
        spawn=lambda coro: coro.close(),
        lookups=asyncio.Semaphore(1),
        session_of=lambda _: None,
        tunnels=lambda: order.append("reread") or (),
    )
    listener = asyncio.create_task(controls.listen())
    try:
        await asyncio.wait_for(_until(lambda: subscribed == 3), 2)
    finally:
        listener.cancel()

    assert order == ["listening", "reread", "listening", "reread"]


@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_diagnostics_whose_checks_do_not_parse_leave_the_next_kept(
    tunnels, health, machine
):
    """Checks that are not a list are read as none, and the tunnel is free
    for the next answer after them."""
    good = FROM_HELPER[-1]
    health.ask = {"id": good["id"], "logs": False}
    async with _machine(machine) as (gateway, box):
        box.say({**good, "checks": True})
        await asyncio.wait_for(_until(lambda: health.diagnostics), 2)
        health.ask = {"id": good["id"], "logs": False}
        box.say(good)
        await asyncio.wait_for(_until(lambda: len(health.diagnostics) == 2), 2)

    assert health.diagnostics[0]["checks"] == []
    assert health.diagnostics[1]["checks"]


@pytest.mark.asyncio
async def test_a_choice_changed_while_settings_are_read_is_sent_last(health):
    """A kick that comes while a channel's settings are read has them read
    again, and only what the last read found is sent."""
    reads = [asyncio.Event(), asyncio.Event()]
    answers = iter([True, False])
    started = 0

    async def tunnel_keep_awake(tunnel_id):
        nonlocal started
        started += 1
        await reads[started - 1].wait()
        return next(answers)

    health.tunnel_keep_awake = tunnel_keep_awake

    class _Session:
        tunnel_id = TUNNEL

        def __init__(self) -> None:
            self.sent: list[dict] = []

        def send(self, message: dict) -> bool:
            self.sent.append(message)
            return True

    session = _Session()
    tasks: set[asyncio.Task] = set()
    controls = control.Controls(
        login_of=lambda _: None,
        lock=lambda _: asyncio.Lock(),
        spawn=lambda coro: tasks.add(asyncio.ensure_future(coro)),
        lookups=asyncio.Semaphore(4),
        session_of=lambda _: session,
        tunnels=lambda: (TUNNEL,),
    )
    controls.kicked(json.dumps({"tunnel_id": TUNNEL, "send": "settings"}))
    await asyncio.wait_for(_until(lambda: started == 1), 2)
    controls.kicked(json.dumps({"tunnel_id": TUNNEL, "send": "settings"}))
    await asyncio.sleep(0)
    reads[0].set()
    await asyncio.wait_for(_until(lambda: started == 2), 2)
    reads[1].set()
    await asyncio.gather(*tasks)

    assert session.sent == [{"type": "settings", "keep_awake": False}]


class _Told:
    """A control channel as :class:`control.Controls` sends on it."""

    tunnel_id = TUNNEL

    def __init__(self) -> None:
        self.sent: list[dict] = []

    def send(self, message: dict) -> bool:
        self.sent.append(message)
        return True


def _controls(session_of) -> tuple[control.Controls, set[asyncio.Task]]:
    tasks: set[asyncio.Task] = set()
    controls = control.Controls(
        login_of=lambda _: None,
        lock=lambda _: asyncio.Lock(),
        spawn=lambda coro: tasks.add(asyncio.ensure_future(coro)),
        lookups=asyncio.Semaphore(4),
        session_of=session_of,
        tunnels=lambda: (TUNNEL,),
    )
    return controls, tasks


@pytest.mark.asyncio
async def test_a_kick_whose_read_failed_is_sent_once_a_later_read_succeeds(
    health, monkeypatch
):
    """A kick is taken once, so a passing database error must not leave the
    owner's choice or ask unsent while the channel stays open."""
    monkeypatch.setattr(control, "_READ_RETRY_S", (0.01, 0.01))
    failures = {"settings": 1, "collect": 1}

    async def tunnel_keep_awake(tunnel_id):
        if failures["settings"]:
            failures["settings"] -= 1
            raise ConnectionError("server closed the connection unexpectedly")
        return True

    async def diagnostics_ask(tunnel_id):
        if failures["collect"]:
            failures["collect"] -= 1
            raise TimeoutError()
        return {"id": "ask-1", "logs": True}

    health.tunnel_keep_awake = tunnel_keep_awake
    health.diagnostics_ask = diagnostics_ask
    session = _Told()
    controls, tasks = _controls(lambda _: session)

    for send in ("settings", "collect"):
        controls.kicked(json.dumps({"tunnel_id": TUNNEL, "send": send}))
    await asyncio.wait_for(asyncio.gather(*tasks), 2)

    assert sorted(session.sent, key=lambda m: m["type"]) == [
        {"type": "collect", "id": "ask-1", "logs": True},
        {"type": "settings", "keep_awake": True},
    ]


@pytest.mark.asyncio
async def test_a_read_that_keeps_failing_stops_once_the_channel_is_not_current(
    health, monkeypatch
):
    """Settings missing the owner's choice are never sent for a failed read,
    and the retries end with the channel they were for."""
    monkeypatch.setattr(control, "_READ_RETRY_S", (0.01,) * 50)
    session = _Told()
    current: dict = {"session": session}
    reads = 0

    async def tunnel_keep_awake(tunnel_id):
        nonlocal reads
        reads += 1
        if reads == 2:
            current["session"] = None
        raise ConnectionError("server closed the connection unexpectedly")

    health.tunnel_keep_awake = tunnel_keep_awake
    controls, tasks = _controls(lambda _: current["session"])

    controls.kicked(json.dumps({"tunnel_id": TUNNEL, "send": "settings"}))
    await asyncio.wait_for(asyncio.gather(*tasks), 2)

    assert reads == 2
    assert session.sent == []


@pytest.mark.asyncio
async def test_a_read_that_fails_past_its_pauses_keeps_trying_while_current(
    health, monkeypatch
):
    """The last pause repeats while the channel stays current, so a longer
    outage still ends with the owner's choice sent."""
    monkeypatch.setattr(control, "_READ_RETRY_S", (0.001,))
    failures = 10

    async def tunnel_keep_awake(tunnel_id):
        nonlocal failures
        if failures:
            failures -= 1
            raise ConnectionError("server closed the connection unexpectedly")
        return False

    health.tunnel_keep_awake = tunnel_keep_awake
    session = _Told()
    controls, tasks = _controls(lambda _: session)

    controls.kicked(json.dumps({"tunnel_id": TUNNEL, "send": "settings"}))
    await asyncio.wait_for(asyncio.gather(*tasks), 2)

    assert session.sent == [{"type": "settings", "keep_awake": False}]


class _Speaker:
    """A control channel as the queue of what was said reads it."""

    def __init__(self) -> None:
        self.tunnel_id = TUNNEL
        self.login = object()


async def _said_while_locked(health, dials_to_after):
    """An older login says goodbye while the tunnel's lock is held, as a
    newer login's connect holds it; then dials move as *dials_to_after* says,
    and the newer login, if any, says hello."""
    older, newer = _Speaker(), _Speaker()
    lock = asyncio.Lock()
    dials: dict = {"to": older.login}
    tasks: set[asyncio.Task] = set()
    controls = control.Controls(
        lock=lambda _: lock,
        spawn=lambda coro: tasks.add(asyncio.ensure_future(coro)),
        lookups=asyncio.Semaphore(4),
        session_of=lambda _: None,
        login_of=lambda _: dials["to"],
        tunnels=lambda: (TUNNEL,),
    )
    await lock.acquire()
    controls.said(older, {"type": "sleeping", "cause": "system sleep"})  # type: ignore[arg-type]
    await asyncio.sleep(0)
    dials["to"] = dials_to_after(newer)
    if dials["to"] is not None:
        controls.said(newer, FROM_HELPER[0])  # type: ignore[arg-type]
    lock.release()
    await asyncio.wait_for(asyncio.gather(*tasks), 2)


@pytest.mark.asyncio
async def test_a_farewell_queued_before_dials_moved_is_not_written(health):
    await _said_while_locked(health, lambda newer: newer.login)

    assert health.said == [[FROM_HELPER[0]]]


@pytest.mark.asyncio
async def test_a_farewell_written_after_its_login_closed_still_stands(health):
    """With no login left, what the last one said before it went is still
    the machine's word: an announced sleep skips the grace."""
    await _said_while_locked(health, lambda newer: None)

    assert health.said == [[{"type": "sleeping", "cause": "system sleep"}]]


@pytest.mark.needs_host("loopback")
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


@pytest.mark.needs_host("loopback")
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


@pytest.mark.needs_host("loopback")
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


@pytest.mark.needs_host("loopback")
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


@pytest.mark.needs_host("loopback")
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


async def _second_login(gateway: Gateway, port: int, key: asyncssh.SSHKey, first):
    """Another login of the tunnel, its forward up and its channel the one
    the tunnel is now told things on."""
    conn = await _login(port, key)
    await conn.create_server(lambda *_: _Session(), "langalpha", 22)
    await asyncio.wait_for(
        _until(lambda: sum(f.ready for f in gateway._forwards.get(TUNNEL, ())) == 2), 2
    )
    writer, reader, _ = await conn.open_session(subsystem=control.SUBSYSTEM, encoding=None)
    await asyncio.wait_for(
        _until(lambda: _channel(gateway) not in (None, first)), 2
    )
    return _Machine(conn, writer, reader)


@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_an_older_login_does_not_speak_for_the_machine(tunnels, health, machine):
    """Two logins of one tunnel overlap while a helper reconnects: the older
    one's farewell is heard and ends its own login, but the health stays
    what the login dials go to said."""
    hello = FROM_HELPER[0]
    async with _gateway() as (gateway, port):
        conn = await _forwarding(gateway, port, machine)
        writer, reader, _ = await conn.open_session(subsystem=control.SUBSYSTEM, encoding=None)
        await asyncio.wait_for(_until(lambda: _channel(gateway) is not None), 2)
        older, older_channel = _Machine(conn, writer, reader), _channel(gateway)
        older.say(hello)
        await asyncio.wait_for(_until(lambda: health.said), 2)

        newer = await _second_login(gateway, port, machine, older_channel)
        newer.say(hello)
        await asyncio.wait_for(_until(lambda: len(health.said) == 2), 2)
        older.say({"type": "sleeping", "cause": "system sleep"})

        assert await older.heard() == [{"type": "ack", "of": "sleeping"}]
        await asyncio.sleep(0.05)
        assert older_channel.login.ending.announced == "asleep"
        newer.conn.close()
        older.conn.close()

    assert health.said == [[hello], [hello]]


@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_dials_back_on_an_older_login_send_its_channel_what_it_missed(
    tunnels, health, machine
):
    """A newer login with no channel took the tunnel's kicks and lost them;
    once it drops, the older login dials return to is sent its settings."""
    async with _gateway() as (gateway, port):
        conn = await _forwarding(gateway, port, machine)
        writer, reader, _ = await conn.open_session(subsystem=control.SUBSYSTEM, encoding=None)
        await asyncio.wait_for(_until(lambda: _channel(gateway) is not None), 2)
        older = _Machine(conn, writer, reader)
        newer = await _login(port, machine)
        await newer.create_server(lambda *_: _Session(), "langalpha", 22)
        await asyncio.wait_for(
            _until(lambda: sum(f.ready for f in gateway._forwards.get(TUNNEL, ())) == 2), 2
        )
        assert _channel(gateway) is None
        health.keep_awake = True
        _kick(gateway, "settings")
        await asyncio.sleep(0.05)

        newer.close()

        assert await older.heard() == [{"type": "settings", "keep_awake": True}]
        conn.close()


@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_what_an_older_login_said_meanwhile_is_written_once_dials_return(
    tunnels, health, machine
):
    """A hello and state said on a login dials had left are written, as they
    were heard, once the newer login drops and dials come back to it."""
    hello, state = FROM_HELPER[0], FROM_HELPER[2]
    async with _gateway() as (gateway, port):
        conn = await _forwarding(gateway, port, machine)
        writer, reader, _ = await conn.open_session(subsystem=control.SUBSYSTEM, encoding=None)
        await asyncio.wait_for(_until(lambda: _channel(gateway) is not None), 2)
        older = _Machine(conn, writer, reader)
        newer = await _login(port, machine)
        await newer.create_server(lambda *_: _Session(), "langalpha", 22)
        await asyncio.wait_for(
            _until(lambda: sum(f.ready for f in gateway._forwards.get(TUNNEL, ())) == 2), 2
        )
        older.say(hello, state)
        await asyncio.sleep(0.05)
        assert health.said == []

        newer.close()
        await asyncio.wait_for(_until(lambda: health.said), 2)
        await asyncio.sleep(0.05)
        conn.close()

    assert health.said == [[hello, state]]


@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_a_login_dials_return_to_says_again_what_it_said_before(
    tunnels, health, machine
):
    """A newer login's connect cleared the health, and it dropped before it
    said hello: the login dials return to has its hello and state written
    again, though it said them before the newer one came."""
    hello, state = FROM_HELPER[0], FROM_HELPER[2]
    async with _gateway() as (gateway, port):
        conn = await _forwarding(gateway, port, machine)
        writer, reader, _ = await conn.open_session(subsystem=control.SUBSYSTEM, encoding=None)
        await asyncio.wait_for(_until(lambda: _channel(gateway) is not None), 2)
        older = _Machine(conn, writer, reader)
        older.say(hello, state)
        await asyncio.wait_for(_until(lambda: health.said), 2)
        newer = await _login(port, machine)
        await newer.create_server(lambda *_: _Session(), "langalpha", 22)
        await asyncio.wait_for(
            _until(lambda: sum(f.ready for f in gateway._forwards.get(TUNNEL, ())) == 2), 2
        )

        newer.close()
        await asyncio.wait_for(_until(lambda: len(health.said) == 2), 2)
        conn.close()

    assert health.said == [[hello, state], [hello, state]]


@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_diagnostics_whose_write_failed_are_asked_for_again(
    tunnels, health, machine, monkeypatch
):
    """The answer is gone and the ask still waits, so the machine is sent the
    ask again once the database may be back."""
    monkeypatch.setattr(control, "_DIAGNOSTICS_RETRY_S", 0.05)
    answer = FROM_HELPER[-1]
    health.ask = {"id": answer["id"], "logs": False}
    health.failing_diagnostics = 1
    async with _machine(machine) as (gateway, box):
        box.say(answer)

        assert await box.heard() == [{"type": "collect", "id": answer["id"], "logs": False}]


def test_a_tunnel_with_no_channel_open_has_none_to_tell():
    assert Gateway(object()).controls.session_of(TUNNEL) is None  # type: ignore[arg-type]


class _Chan:
    def __init__(self) -> None:
        self.closed = False

    def set_encoding(self, encoding: object) -> None:
        pass

    def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_what_arrives_after_a_hang_up_is_not_acted_on():
    """asyncssh may hand over a chunk it already read after the channel was
    closed: a machine cut off for a line too long must not get the next one
    written."""
    heard: list[dict] = []
    controls = Gateway(object()).controls  # type: ignore[arg-type]
    controls.said = lambda session, message: heard.append(message)  # type: ignore[method-assign]
    login = Login.for_tunnel(Gateway(object()), object(), TUNNEL)  # type: ignore[arg-type]
    session = control.ControlSession(controls, login)
    chan = _Chan()
    session.connection_made(chan)  # type: ignore[arg-type]
    session.session_started()
    state = next(m for m in FROM_HELPER if m["type"] == "state")

    session.data_received(b"x" * (control.LINE_MAX + 1) + b"\n", None)
    assert chan.closed
    session.data_received(control.encode(state), None)

    assert heard == []


def test_diagnostics_keep_only_checks_as_a_report_reads_them():
    """Read by the report's own check model: what is not a check is left out,
    and a word past its cap is cut rather than refused."""
    checks, log_tail = control.diagnostics(
        {
            "type": "diagnostics",
            "checks": [
                {"name": "tcp_gateway", "ok": False, "failure": "x" * 100},
                {"ok": True},
                "dns_gateway",
                {"name": "n" * 100, "ok": True},
            ],
            "log_tail": ["one", 2, "three"],
        }
    )

    assert checks == [
        {"name": "tcp_gateway", "ok": False, "failure": "x" * 64},
        {"name": "n" * 64, "ok": True, "failure": None},
    ]
    assert log_tail == ["one", "three"]
