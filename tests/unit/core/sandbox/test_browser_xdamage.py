"""The damage watch over its own X connection, against a server it cannot outlive."""

from __future__ import annotations

import socket
import struct
import threading
from types import SimpleNamespace

import pytest

from harness.core.sandbox.browser_runtime import xclient, xdamage

_DAMAGE, _NOTIFY = 150, 91
_ROOT, _ID_BASE = 0x1234, 0x200000


def _pad(n: int) -> int:
    return -n % 4


class _Server:
    """An X server on one end of a socket pair, the watch's connection on the
    other. It ends the connection after *cut_after* requests (0: before its
    handshake's answer)."""

    def __init__(
        self, *, damage: bool = True, refuse_create: bool = False, answer_sync: bool = True,
        notify_before_sync: bool = False, cut_after: int | None = None,
        hold_sync: threading.Event | None = None,
    ) -> None:
        self.client, self._end = socket.socketpair()
        self.damage, self.refuse_create, self.answer_sync = damage, refuse_create, answer_sync
        self.notify_before_sync, self.cut_after = notify_before_sync, cut_after
        self.hold_sync = hold_sync
        self.requests: list[tuple[int, int]] = []
        self.created: tuple[int, int, int] | None = None
        self._sequence = 0
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def notify(self) -> None:
        self._send(struct.pack("<BBH", _NOTIFY, 3, self._sequence) + b"\0" * 28)

    def end(self) -> None:
        # As the server's exit would: on Linux a close alone, while the
        # server's thread still reads the socket, sends the watch nothing.
        try:
            self._end.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self._end.close()

    def _send(self, data: bytes) -> None:
        with self._lock:
            self._end.sendall(data)

    def _read(self, size: int) -> bytes:
        data = b""
        while len(data) < size:
            chunk = self._end.recv(size - len(data))
            if not chunk:
                raise EOFError
            data += chunk
        return data

    def _reply(self, extra: bytes = b"") -> bytes:
        return struct.pack("<BBHI", 1, 0, self._sequence, 0) + extra + b"\0" * (24 - len(extra))

    def _run(self) -> None:
        try:
            _, _, _, name, data = struct.unpack("<BxHHHHxx", self._read(12))
            self._read(name + _pad(name) + data + _pad(data))
            if self.cut_after == 0:
                return self.end()
            body = struct.pack("<IIIIHHBBBBBBBB4x", 0, _ID_BASE, 0x1FFFFF, 0, 0, 65535, 1, 0, 0, 0, 32, 32, 8, 255)
            body += struct.pack("<I", _ROOT) + b"\0" * 36
            self._send(struct.pack("<BBHHH", 1, 0, 11, 0, len(body) // 4) + body)
            while True:
                opcode, minor, words = struct.unpack("<BBH", self._read(4))
                request = self._read(words * 4 - 4)
                self._sequence += 1
                self.requests.append((opcode, minor))
                if self.cut_after == self._sequence:
                    return self.end()
                self._answer(opcode, minor, request)
        except (EOFError, OSError):
            pass

    def _answer(self, opcode: int, minor: int, request: bytes) -> None:
        if opcode == 98:
            name = request[4 : 4 + struct.unpack_from("<H", request, 0)[0]]
            present = name == b"XTEST" or (name == b"DAMAGE" and self.damage)
            self._send(self._reply(bytes([present, _DAMAGE, _NOTIFY, 140])))
        elif (opcode, minor) == (_DAMAGE, 0):
            self._send(self._reply(struct.pack("<II", 1, 1)))
        elif (opcode, minor) == (_DAMAGE, 1):
            self.created = struct.unpack_from("<IIB", request, 0)
            if self.refuse_create:
                self._send(struct.pack("<BBH", 0, 14, self._sequence) + b"\0" * 28)
        elif opcode == 43:
            if self.hold_sync is not None:
                self.hold_sync.wait(5)
            if self.notify_before_sync:
                self.notify()
            if self.answer_sync:
                self._send(self._reply())


@pytest.fixture
def serve(monkeypatch):
    """Serve the watch's connection from a ``_Server`` made with these options."""
    servers: list[_Server] = []

    def make(**options) -> _Server:
        server = _Server(**options)
        server.client.settimeout(2.0)
        servers.append(server)
        monkeypatch.setattr(xclient, "_dial", lambda display: server.client)
        return server

    monkeypatch.setattr(xclient.screen, "cookie", lambda display, sock: b"\x01" * 16)
    yield make
    for server in servers:
        server.client.close()
        server.end()


@pytest.mark.parametrize("cut_after", [0, 1, 2, 3, 4])
def test_a_screen_ending_while_its_watch_opens_is_no_watch(serve, cut_after):
    """libX11 ends the whole process here, in requests XOpenDisplay makes of its
    own before its caller can ask otherwise: the bridge, and every stream in it."""
    serve(cut_after=cut_after)
    assert xdamage.Damage.open(":7") is None


def test_no_watch_on_a_screen_that_is_not_there(monkeypatch):
    def dial(display):
        raise FileNotFoundError(display)

    monkeypatch.setattr(xclient, "_dial", dial)
    assert xdamage.Damage.open(":7") is None


def test_no_watch_on_a_server_without_damage(serve):
    server = serve(damage=False)
    assert xdamage.Damage.open(":7") is None
    assert server.requests == [(98, 0)]


def test_no_watch_where_the_server_refuses_it(serve):
    """Its notices would never come, and the page would never be read again."""
    serve(refuse_create=True)
    assert xdamage.Damage.open(":7") is None


def test_the_watch_reports_the_root_s_damage_from_its_first_change(serve):
    server = serve()
    damage = xdamage.Damage.open(":7")
    assert damage is not None
    assert server.created == (_ID_BASE, _ROOT, 3)
    damage.close()


def test_the_screen_is_read_first_and_then_only_once_drawn_on(serve):
    server = serve()
    damage = xdamage.Damage.open(":7")
    assert damage is not None
    assert damage.wait(0.05) is True
    damage.clear()
    assert damage.wait(0.05) is False
    server.notify()
    assert damage.wait(2.0) is True
    damage.close()


def test_a_clear_is_taken_by_the_server_before_the_read(serve):
    """The read runs on a connection of its own: a draw the server took between
    it and a later subtract would be cleared without a notice. So the clear
    returns only once the server has answered the round trip behind it."""
    server = serve()
    damage = xdamage.Damage.open(":7")
    assert damage is not None
    server.hold_sync = threading.Event()
    sent = len(server.requests)
    clearing = threading.Thread(target=damage.clear)
    clearing.start()
    for _ in range(200):
        if len(server.requests) >= sent + 2:
            break
        clearing.join(0.01)
    assert server.requests[sent:] == [(_DAMAGE, 3), (43, 0)]
    clearing.join(0.1)
    assert clearing.is_alive()
    server.hold_sync.set()
    clearing.join(2.0)
    assert not clearing.is_alive()
    assert damage.wait(0) is False
    damage.close()


def test_a_notice_arriving_during_a_clear_counts(serve):
    """It may be of a draw made after the subtract."""
    serve(notify_before_sync=True)
    damage = xdamage.Damage.open(":7")
    assert damage is not None
    damage.clear()
    assert damage.wait(0) is True
    damage.close()


def test_a_server_too_slow_to_take_a_clear_leaves_the_screen_to_be_read(serve):
    server = serve()
    damage = xdamage.Damage.open(":7")
    assert damage is not None
    server.answer_sync = False
    server.client.settimeout(0.1)
    damage.clear()
    assert damage.wait(0) is True
    damage.close()


@pytest.mark.parametrize("call", ["wait", "clear"])
def test_a_screen_that_ends_is_gone(serve, call):
    server = serve()
    damage = xdamage.Damage.open(":7")
    assert damage is not None
    damage.clear()
    server.end()
    with pytest.raises(xdamage.Gone):
        damage.wait(2.0) if call == "wait" else damage.clear()
    damage.close()


class _Socket:
    """A socket that connects only at *listening*, recording what it was asked."""

    def __init__(self, asked: list[str], listening: set[str]) -> None:
        self.asked, self.listening, self.closed = asked, listening, False

    def settimeout(self, seconds: float) -> None:
        pass

    def connect(self, address: str) -> None:
        self.asked.append(address)
        if address not in self.listening:
            raise FileNotFoundError(address)

    def close(self) -> None:
        self.closed = True


def _sockets(monkeypatch, platform: str, made) -> None:
    monkeypatch.setattr(xclient, "sys", SimpleNamespace(platform=platform))
    monkeypatch.setattr(
        xclient,
        "socket",
        SimpleNamespace(AF_UNIX=socket.AF_UNIX, SOCK_STREAM=socket.SOCK_STREAM, socket=lambda family, kind: made()),
    )


@pytest.mark.parametrize(
    ("platform", "listening", "asked"),
    [
        # An X server not run as root may have no file where /tmp/.X11-unix is
        # not its own; on Linux it listens on the abstract name either way.
        ("linux", {"\0/tmp/.X11-unix/X7"}, ["\0/tmp/.X11-unix/X7"]),
        ("linux", {"/tmp/.X11-unix/X7"}, ["\0/tmp/.X11-unix/X7", "/tmp/.X11-unix/X7"]),
        ("darwin", {"/tmp/.X11-unix/X7"}, ["/tmp/.X11-unix/X7"]),
    ],
)
def test_the_screen_is_dialed_as_libxcb_dials_it(monkeypatch, platform, listening, asked):
    tried: list[str] = []
    _sockets(monkeypatch, platform, lambda: _Socket(tried, listening))
    assert not xclient._dial(":7.0").closed
    assert tried == asked


def test_a_screen_with_no_socket_fails_the_dial(monkeypatch):
    _sockets(monkeypatch, "linux", lambda: _Socket([], set()))
    with pytest.raises(FileNotFoundError):
        xclient._dial(":7")
