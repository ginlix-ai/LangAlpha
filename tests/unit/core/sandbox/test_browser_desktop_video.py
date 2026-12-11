"""The feed of a browser the desktop app hosts: the app encodes the tab it
shows and serves it on its gate (``desktop/src/browserHost/video.js``), and the
feed dials that for the video hub, whose handling of it is in
``test_browser_video``. None of it needs the app, PyAV or X: the gate is a
small WebSocket server here."""

from __future__ import annotations

import asyncio
import json

import pytest

from harness.core.sandbox.browser_runtime.desktop_video import DesktopFeed
from harness.core.sandbox.browser_runtime.protocol import VIDEO_HEADER, VIDEO_KEY
from harness.core.sandbox.browser_runtime.websocket import BINARY, CLOSE, TEXT, Closed, accept_key, frame, read_message

_GATE = "ws://127.0.0.1:{port}/devtools/browser/" + "k" * 43
_SPS = b"\x00\x00\x00\x01\x67\x42\x00\x32\x00\x00\x00\x01\x68\x00\x00\x00\x01\x65"
_VIDEO = {"type": "video", "codec": "avc1.420032", "width": 2560, "height": 1600, "pageWidth": 1280, "pageHeight": 800}


class _Gate:
    """The app's gate, serving the video path: what it sends, and what it hears."""

    def __init__(self, send: list[tuple[int, bytes]], hold_open: bool = True) -> None:
        self.send = send
        self.hold_open = hold_open
        self.paths: list[str] = []
        self.heard: list[dict] = []
        self.closed = asyncio.Event()
        self.server: asyncio.AbstractServer | None = None

    async def start(self) -> str:
        self.server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        return _GATE.format(port=self.server.sockets[0].getsockname()[1])

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        head = (await reader.readuntil(b"\r\n\r\n")).decode()
        self.paths.append(head.split(" ")[1])
        key = next(line.split(":", 1)[1].strip() for line in head.split("\r\n") if line.lower().startswith("sec-websocket-key"))
        writer.write(
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
            b"Sec-WebSocket-Accept: " + accept_key(key.encode()) + b"\r\n\r\n"
        )
        for opcode, data in self.send:
            writer.write(frame(opcode, data, mask=False))
        if not self.hold_open:
            writer.close()
            return
        try:
            while True:
                _, data = await read_message(reader, writer, limit=1 << 16, mask=False)
                self.heard.append(json.loads(data))
        except Closed:
            self.closed.set()
        finally:
            writer.close()

    async def stop(self) -> None:
        assert self.server is not None
        self.server.close()


def _unit(key: bool, at_us: int, data: bytes) -> tuple[int, bytes]:
    return BINARY, VIDEO_HEADER.pack(VIDEO_KEY if key else 0, at_us) + data


def _text(message: dict) -> tuple[int, bytes]:
    return TEXT, json.dumps(message).encode()


class _Heard:
    def __init__(self) -> None:
        self.formats: list[dict] = []
        self.units: list[tuple[bool, bytes]] = []
        self.fronts: list[str | None] = []
        self.failed = 0
        self.made: DesktopFeed | None = None

    def feed(self, url: str, kbps: int = 6000) -> DesktopFeed:
        self.made = DesktopFeed(
            url, kbps, self.formats.append, lambda key, unit: self.units.append((key, unit)), self._fail, self._front
        )
        return self.made

    def _front(self) -> None:
        assert self.made is not None
        self.fronts.append(self.made.captured)

    def _fail(self) -> None:
        self.failed += 1


async def _until(check, timeout: float = 2.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not check():
        assert asyncio.get_running_loop().time() < deadline, "timed out"
        await asyncio.sleep(0.01)


@pytest.mark.enable_socket  # a gate on loopback, nothing beyond it
def test_the_feed_hands_on_the_tab_the_app_captures_its_encodings_and_its_units():
    key, delta = _unit(True, 7, _SPS), _unit(False, 8, b"\x00\x00\x00\x01\x41\x9a")

    async def run() -> tuple[_Gate, _Heard]:
        gate = _Gate(
            [
                _text({"type": "front", "targetId": "A"}),
                # The same tab again is no change to hand on.
                _text({"type": "front", "targetId": "A"}),
                _text(_VIDEO),
                key,
                delta,
                _text({"type": "front", "targetId": None}),
            ]
        )
        url = await gate.start()
        heard = _Heard()
        feed = heard.feed(url, 16000)
        feed.start()
        await _until(lambda: len(heard.fronts) == 2)
        feed.want_key()
        await _until(lambda: gate.heard)
        feed.stop()
        await _until(gate.closed.is_set)
        await gate.stop()
        return gate, heard

    gate, heard = asyncio.run(run())
    assert gate.paths == ["/devtools/browser/" + "k" * 43 + "/video?kbps=16000"]
    assert heard.fronts == ["A", None]
    assert heard.formats == [_VIDEO]
    # Each unit goes on as the wire carries it.
    assert heard.units == [(True, key[1]), (False, delta[1])]
    assert gate.heard == [{"type": "keyframe"}]
    # Stopped by the hub, which knows: not a failure.
    assert heard.failed == 0


@pytest.mark.parametrize(
    "sent",
    [
        # Where the Mac has no hardware encoder, or the tab cannot be captured.
        [_text({"type": "unavailable"}), (CLOSE, b"\x03\xe8")],
        # The app quit.
        [],
    ],
    ids=["unavailable", "gone"],
)
@pytest.mark.enable_socket  # a gate on loopback, nothing beyond it
def test_a_feed_the_app_ends_fails_once(sent):
    async def run() -> _Heard:
        gate = _Gate(sent, hold_open=False)
        url = await gate.start()
        heard = _Heard()
        heard.feed(url).start()
        await _until(lambda: heard.failed)
        await asyncio.sleep(0.05)
        await gate.stop()
        return heard

    assert asyncio.run(run()).failed == 1


@pytest.mark.enable_socket  # a gate on loopback, nothing beyond it
def test_a_feed_with_no_gate_to_dial_fails():
    async def run() -> _Heard:
        heard = _Heard()
        # Nothing listens on port 1.
        heard.feed(_GATE.format(port=1)).start()
        await _until(lambda: heard.failed)
        return heard

    assert asyncio.run(run()).failed == 1


@pytest.mark.parametrize(
    "message",
    [
        {**_VIDEO, "codec": None},
        {**_VIDEO, "codec": "vp8"},
        {**_VIDEO, "width": 0},
        {**_VIDEO, "width": "2560"},
        {**_VIDEO, "width": True},
        {key: value for key, value in _VIDEO.items() if key != "pageHeight"},
    ],
    ids=["no codec", "another codec", "zero", "a string", "a bool", "no page height"],
)
def test_an_encoding_the_feed_cannot_read_is_not_handed_on(message):
    heard = _Heard()
    feed = heard.feed(_GATE.format(port=1))
    assert feed._heard(json.dumps(message).encode()) is True
    assert heard.formats == []
