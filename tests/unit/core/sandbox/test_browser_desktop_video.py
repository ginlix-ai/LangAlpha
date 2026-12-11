"""The video of a browser the desktop app hosts: the app encodes the tab it
shows and serves it on its gate (``desktop/src/browserHost/video.js``); the
feed dials that and the hub sends it on. None of it needs the app, PyAV or X:
the gate is a small WebSocket server here."""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from harness.core.sandbox.browser_runtime import desktop_host, video
from harness.core.sandbox.browser_runtime.desktop_video import DesktopFeed, Encoding, address
from harness.core.sandbox.browser_runtime.launch import Launch
from harness.core.sandbox.browser_runtime.protocol import VIDEO_HEADER, VIDEO_KEY
from harness.core.sandbox.browser_runtime.websocket import BINARY, CLOSE, TEXT, Closed, accept_key, frame, read_message

_GATE = "ws://127.0.0.1:{port}/devtools/browser/" + "k" * 43
_IN_APP = Launch("", "standard", attach=_GATE.format(port=1))
_SPS = b"\x00\x00\x00\x01\x67\x42\x00\x32\x00\x00\x00\x01\x68\x00\x00\x00\x01\x65"


# -- when it can be watched -----------------------------------------------------------


def test_a_browser_the_app_hosts_is_watched_as_video_where_its_gate_serves_it(monkeypatch):
    """Neither PyAV nor a screen of the runtime's is needed: the app encodes."""
    monkeypatch.setattr(video, "encoder_installed", Mock(side_effect=AssertionError("asked for PyAV")))
    asked: list[str] = []
    monkeypatch.setattr(desktop_host, "serves_video", lambda url: asked.append(url) or True)
    assert video.available(_IN_APP) is True
    monkeypatch.setattr(desktop_host, "serves_video", lambda url: False)
    assert video.available(_IN_APP) is False
    assert asked == [_IN_APP.attach]


@pytest.mark.parametrize(
    ("pyav", "app", "serves"),
    [(True, None, True), (False, "/Applications/LangAlpha.app", True), (False, None, False)],
)
def test_a_bridge_serves_video_with_pyav_or_an_app_that_encodes(monkeypatch, pyav, app, serves):
    monkeypatch.setattr(video, "encoder_installed", lambda: pyav)
    assert video.encodes_here(SimpleNamespace(desktop_app=app)) is serves  # type: ignore[arg-type]


def test_the_video_path_is_the_gate_s_own_with_the_bitrate():
    assert address("ws://127.0.0.1:5/devtools/browser/t", 6000) == "ws://127.0.0.1:5/devtools/browser/t/video?kbps=6000"


# -- the feed ---------------------------------------------------------------------------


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
        self.units: list[tuple[bool, int, bytes]] = []
        self.fronts: list[str | None] = []
        self.encodings: list[Encoding] = []
        self.failed = 0

    def feed(self, url: str, kbps: int = 6000) -> DesktopFeed:
        return DesktopFeed(
            url,
            kbps,
            lambda key, at, data: self.units.append((key, at, data)),
            self._fail,
            self.fronts.append,
            self.encodings.append,
        )

    def _fail(self) -> None:
        self.failed += 1


async def _until(check, timeout: float = 2.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not check():
        assert asyncio.get_running_loop().time() < deadline, "timed out"
        await asyncio.sleep(0.01)


@pytest.mark.enable_socket  # a gate on loopback, nothing beyond it
def test_the_feed_hands_on_the_tab_the_app_captures_its_encoding_and_its_units():
    async def run() -> tuple[_Gate, _Heard]:
        gate = _Gate(
            [
                _text({"type": "front", "targetId": "A"}),
                _text({"type": "video", "codec": "avc1.420032", "width": 2560, "height": 1600, "pageWidth": 1280, "pageHeight": 800, "targetId": "A"}),
                _unit(True, 7, _SPS),
                _unit(False, 8, b"\x00\x00\x00\x01\x41\x9a"),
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
    assert heard.encodings == [Encoding("A", 2560, 1600, (1280, 800))]
    assert heard.units == [(True, 7, _SPS), (False, 8, b"\x00\x00\x00\x01\x41\x9a")]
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
        {"type": "video", "width": 2560, "height": 1600, "pageWidth": 1280, "pageHeight": 800},
        {"type": "video", "targetId": "A", "width": 0, "height": 1600, "pageWidth": 1280, "pageHeight": 800},
        {"type": "video", "targetId": "A", "width": "2560", "height": 1600, "pageWidth": 1280, "pageHeight": 800},
        {"type": "video", "targetId": "A", "width": True, "height": 1600, "pageWidth": 1280, "pageHeight": 800},
    ],
    ids=["no tab", "zero", "a string", "a bool"],
)
def test_an_encoding_the_feed_cannot_read_is_not_handed_on(message):
    heard = _Heard()
    feed = heard.feed(_GATE.format(port=1))
    assert feed._heard(json.dumps(message).encode()) is True
    assert heard.encodings == []


# -- the hub ------------------------------------------------------------------------------


class _Writer:
    def __init__(self) -> None:
        self.written: list[bytes] = []
        self.transport = SimpleNamespace(is_closing=lambda: False, get_write_buffer_size=lambda: 0)

    def write(self, data: bytes) -> None:
        self.written.append(data)

    def close(self) -> None:
        pass


def _messages(writer: _Writer) -> list[tuple[int, bytes]]:
    out = []
    for data in writer.written:
        size, at = data[1] & 0x7F, 2
        if size == 126:
            size, at = int.from_bytes(data[2:4]), 4
        elif size == 127:
            size, at = int.from_bytes(data[2:10]), 10
        out.append((data[0] & 0x0F, data[at : at + size]))
    return out


def _texts(writer: _Writer) -> list[dict]:
    return [json.loads(data) for opcode, data in _messages(writer) if opcode == TEXT]


class _Feed:
    """What the hub drives in place of the app's own feed."""

    made: list[_Feed] = []

    def __init__(self, gate, kbps, on_unit, on_failed, on_front, on_encoding) -> None:
        self.gate, self.kbps = gate, kbps
        self.on_unit, self.on_failed, self.on_front, self.on_encoding = on_unit, on_failed, on_front, on_encoding
        self.started = self.stopped = False
        self.keys = 0
        _Feed.made.append(self)

    def start(self) -> None:
        self.started = True

    def stop(self) -> None:
        self.stopped = True

    def want_key(self) -> None:
        self.keys += 1


@pytest.fixture
def feeds(monkeypatch):
    _Feed.made = []
    monkeypatch.setattr(video, "DesktopFeed", _Feed)
    return _Feed.made


def _app_hub(*viewers: video._Viewer) -> video._AppHub:
    hub = video._AppHub(_IN_APP, cdp=Mock())
    hub.tabs["A"] = video._Tab("A", "https://a.example/", "A", session="sA", visible=True, page=(1280, 800))
    hub.tabs["B"] = video._Tab("B", "https://b.example/", "B", session="sB", visible=True, page=(1280, 800), order=2)
    hub.viewers.update(viewers)
    return hub


def test_the_app_s_capture_starts_for_the_first_viewer_and_names_the_tab_shown(feeds):
    """Every tab of the app's reports itself visible, parked or not: the tab
    shown is the one the app says it captures, not the one shown last."""
    viewer = video._Viewer(_Writer())

    async def run() -> video._AppHub:
        hub = _app_hub(viewer)
        await hub._place_now()
        feeds[0].on_front("A")
        await asyncio.sleep(0)
        return hub

    hub = asyncio.run(run())
    (feed,) = feeds
    assert feed.started and feed.gate == _IN_APP.attach and feed.kbps == _IN_APP.stream.video_kbps
    assert hub.shown == "A"
    tabs = [m for m in _texts(viewer.writer) if m["type"] == "tabs"][-1]["tabs"]
    assert [(tab["targetId"], tab["active"]) for tab in tabs] == [("A", True), ("B", False)]


def test_the_app_s_units_go_out_announced_with_its_encoding_s_size(feeds):
    viewer = video._Viewer(_Writer())

    async def run() -> None:
        hub = _app_hub(viewer)
        await hub._place_now()
        feed = feeds[0]
        feed.on_front("A")
        feed.on_encoding(Encoding("A", 2560, 1600, (1280, 800)))
        feed.on_unit(True, 7, _SPS)
        feed.on_unit(False, 8, b"\x00\x00\x00\x01\x41")
        # A new encoding, a resize say, is announced at its own first keyframe.
        feed.on_encoding(Encoding("A", 2000, 1400, (1000, 700)))
        feed.on_unit(False, 9, b"\x00\x00\x00\x01\x41")
        feed.on_unit(True, 10, _SPS)
        await asyncio.sleep(0)

    asyncio.run(run())
    sent = [(opcode, data) for opcode, data in _messages(viewer.writer) if opcode == BINARY or json.loads(data)["type"] == "video"]
    videos = [json.loads(data) for opcode, data in sent if opcode == TEXT]
    assert videos == [
        {"type": "video", "codec": "avc1.420032", "width": 2560, "height": 1600, "pageWidth": 1280, "pageHeight": 800},
        {"type": "video", "codec": "avc1.420032", "width": 2000, "height": 1400, "pageWidth": 1000, "pageHeight": 700},
    ]
    units = [VIDEO_HEADER.unpack_from(data) for opcode, data in sent if opcode == BINARY]
    # The delta between the second encoding's announcement and its keyframe is skipped.
    assert units == [(VIDEO_KEY, 7), (0, 8), (VIDEO_KEY, 10)]


def test_a_viewer_s_input_goes_to_the_tab_the_app_shows_over_devtools(feeds):
    """No screen to click on: a click goes as the engine's stream sends it,
    to the tab the video shows."""
    viewer = video._Viewer(_Writer())

    async def run() -> video._AppHub:
        hub = _app_hub(viewer)
        await hub._place_now()
        feeds[0].on_front("B")
        hub.heard(viewer, json.dumps({"type": "input_mouse", "eventType": "mousePressed", "x": 200, "y": 150, "button": "left", "clickCount": 1}).encode())
        return hub

    hub = asyncio.run(run())
    hub.cdp.send.assert_called_once()  # type: ignore[union-attr]
    (method, params), kwargs = hub.cdp.send.call_args  # type: ignore[union-attr]
    assert method == "Input.dispatchMouseEvent" and (params["x"], params["y"], params["type"]) == (200, 150, "mousePressed")
    assert kwargs == {"session": "sB"}
    assert hub.presser is None


def test_a_keyframe_a_viewer_asks_for_is_asked_of_the_app(feeds):
    viewer = video._Viewer(_Writer())

    async def run() -> None:
        hub = _app_hub(viewer)
        await hub._place_now()
        hub.heard(viewer, b'{"type":"keyframe"}')

    asyncio.run(run())
    assert feeds[0].keys == 1


def test_the_app_s_capture_ends_with_the_last_viewer(feeds):
    viewer = video._Viewer(_Writer())

    async def run() -> None:
        hub = _app_hub(viewer)
        await hub._place_now()
        hub.left(viewer)
        await asyncio.sleep(0)

    asyncio.run(run())
    assert feeds[0].stopped


def test_viewers_go_to_the_frames_when_the_app_cannot_send_the_tab(feeds):
    viewer = video._Viewer(_Writer())

    async def run() -> None:
        hub = _app_hub(viewer)
        await hub._place_now()
        feeds[0].on_failed()
        await asyncio.sleep(0)

    asyncio.run(run())
    assert {"type": "unavailable"} in _texts(viewer.writer)
    assert feeds[0].stopped


def test_viewers_go_to_the_frames_when_the_app_shows_no_tab_for_long(feeds, monkeypatch):
    viewer = video._Viewer(_Writer())
    clock = [100.0]
    monkeypatch.setattr(video.time, "monotonic", lambda: clock[0])

    async def run() -> None:
        hub = _app_hub(viewer)
        await hub._place_now()
        feeds[0].on_front(None)
        await hub._place_now()
        clock[0] += video._UNPLACED_S - 0.1
        await hub._place_now()
        assert {"type": "unavailable"} not in _texts(viewer.writer)
        clock[0] += 0.1
        await hub._place_now()

    asyncio.run(run())
    assert {"type": "unavailable"} in _texts(viewer.writer)


def test_a_tab_the_app_names_before_devtools_tells_of_it_is_shown_once_it_does(feeds):
    viewer = video._Viewer(_Writer())

    async def run() -> video._AppHub:
        hub = _app_hub(viewer)
        hub.looked = True
        await hub._place_now()
        feeds[0].on_front("C")
        assert hub.shown is None
        hub._event("Target.targetCreated", {"targetInfo": {"targetId": "C", "type": "page", "url": "about:blank"}}, None)
        await asyncio.sleep(0)
        return hub

    assert asyncio.run(run()).shown == "C"


def test_a_hub_follows_another_app_run_s_browser_anew():
    """Two runs of the app draw at the same quality on no screen of the
    runtime's: only the gate tells their browsers apart."""
    hub = video._AppHub(_IN_APP)
    assert hub._reads(_IN_APP)
    assert not hub._reads(Launch("", "standard", attach=_GATE.format(port=2)))
