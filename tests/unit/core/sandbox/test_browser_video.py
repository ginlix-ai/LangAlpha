"""The page as H.264 video: when a browser can be watched so, what a viewer's
input becomes, what the wire carries, and the screen the video is read off.
None of it needs an X server, PyAV or Chrome."""

from __future__ import annotations

import asyncio
import dataclasses
import io
import json
import os
import stat
import struct
import threading
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from harness.core.sandbox.browser_runtime import desktop_host, encoder, protocol, quality, screen, screen_video, video
from harness.core.sandbox.browser_runtime.cdp import CdpError
from harness.core.sandbox.browser_runtime.launch import Launch
from harness.core.sandbox.browser_runtime.screen_video import ScreenSource
from harness.core.sandbox.browser_runtime.websocket import BINARY, CLOSE, TEXT

_ON_SCREEN = Launch("", "standard", screen=True, display=":7")
_IN_APP = Launch("", "standard", attach="ws://127.0.0.1:1/devtools/browser/" + "k" * 43)


@pytest.fixture
def state(tmp_path, monkeypatch):
    monkeypatch.setattr(protocol, "_STATE_ROOT", tmp_path)
    directory = tmp_path / protocol.STATE_DIR
    directory.mkdir()
    return directory


# -- when a browser can be watched as video ------------------------------------


def test_a_browser_drawn_on_the_runtime_s_screen_can_be_watched_as_video(monkeypatch):
    monkeypatch.setattr(video, "encoder_installed", lambda: True)
    assert video.available(_ON_SCREEN) is True


@pytest.mark.parametrize(
    "launched",
    [
        None,
        # The engine's own screen, a window on the person's screen and the
        # desktop app's tabs: none is drawn where the encoder reads.
        dataclasses.replace(_ON_SCREEN, display=""),
    ],
    ids=["none", "no display"],
)
def test_a_browser_off_the_runtime_s_screen_cannot_be_watched_as_video(monkeypatch, launched):
    monkeypatch.setattr(video, "encoder_installed", lambda: True)
    assert video.available(launched) is False


def test_a_browser_the_app_hosts_is_watched_as_video_where_its_gate_serves_it(monkeypatch):
    """Neither PyAV nor a screen of the runtime's is needed: the app encodes."""
    monkeypatch.setattr(video, "encoder_installed", Mock(side_effect=AssertionError("asked for PyAV")))
    monkeypatch.setattr(desktop_host, "serves_video", lambda url: url == _IN_APP.attach)
    assert video.available(_IN_APP) is True
    assert video.available(dataclasses.replace(_IN_APP, attach=_IN_APP.attach + "x")) is False


def test_no_video_without_the_encoder(monkeypatch):
    monkeypatch.setattr(video, "encoder_installed", lambda: False)
    assert video.available(_ON_SCREEN) is False


@pytest.mark.parametrize("found", [lambda name: None, Mock(side_effect=ValueError), Mock(side_effect=ImportError)])
def test_an_encoder_that_cannot_be_found_is_not_installed(monkeypatch, found):
    monkeypatch.setattr(video.importlib.util, "find_spec", found)
    assert video.encoder_installed() is False


# -- a viewer's input ------------------------------------------------------------


def test_a_mouse_event_becomes_the_call_the_engine_s_stream_makes():
    message = {
        "type": "input_mouse",
        "eventType": "mousePressed",
        "x": 10.5,
        "y": 20,
        "button": "left",
        "clickCount": 1,
        "modifiers": 2,
    }
    assert video._input("input_mouse", message) == (
        "Input.dispatchMouseEvent",
        {
            "type": "mousePressed",
            "x": 10.5,
            "y": 20,
            "button": "left",
            "clickCount": 1,
            "deltaX": 0,
            "deltaY": 0,
            "modifiers": 2,
        },
    )


def test_a_mouse_event_s_odd_fields_take_their_defaults():
    method, params = video._input(
        "input_mouse", {"eventType": 3, "x": True, "y": "5", "button": None, "deltaY": -120}
    )
    assert method == "Input.dispatchMouseEvent"
    assert params == {
        "type": "mouseMoved",
        "x": 0,
        "y": 0,
        "button": "none",
        "clickCount": 0,
        "deltaX": 0,
        "deltaY": -120,
        "modifiers": 0,
    }


def test_a_key_event_leaves_out_the_strings_it_was_not_given():
    """Chrome refuses a whole key event with a null in it."""
    method, params = video._input(
        "input_keyboard",
        {"eventType": "keyDown", "key": "a", "code": None, "windowsVirtualKeyCode": 65, "modifiers": 0},
    )
    assert method == "Input.dispatchKeyEvent"
    assert params == {"type": "keyDown", "windowsVirtualKeyCode": 65, "modifiers": 0, "key": "a"}
    _, typed = video._input("input_keyboard", {"eventType": "char", "text": "é", "key": "é", "code": "KeyE"})
    assert typed["text"] == "é" and typed["code"] == "KeyE"


def test_a_touch_event_carries_its_points_and_only_a_list_of_them():
    points = [{"x": 1, "y": 2}]
    assert video._input("input_touch", {"eventType": "touchMove", "touchPoints": points}) == (
        "Input.dispatchTouchEvent",
        {"type": "touchMove", "touchPoints": points, "modifiers": 0},
    )
    _, params = video._input("input_touch", {"touchPoints": "nope"})
    assert params == {"type": "touchStart", "touchPoints": [], "modifiers": 0}


@pytest.mark.parametrize("kind", ["keyframe", "input_other", None, 1])
def test_anything_but_input_reaches_no_tab(kind):
    assert video._input(kind, {"type": kind}) is None


class _Pointer:
    def __init__(self) -> None:
        self.done: list[tuple] = []

    def move(self, x: int, y: int) -> None:
        self.done.append(("move", x, y))

    def button(self, name: str, pressed: bool, modifiers: int = 0) -> None:
        self.done.append(("button", name, pressed, modifiers))

    def close(self) -> None:
        pass


def _pointing_hub(pointer: object) -> tuple[video._Hub, Mock]:
    """A hub showing a 1280 by 800 page at twice its size, 286 pixels down the screen."""
    cdp = Mock()
    hub = video._Hub(_ON_SCREEN, cdp=cdp)
    hub.source.region = encoder.Region(0, 286, 2560, 1600, (1280, 800))
    hub.tabs["t"] = video.Tab("t", session="s", visible=True, page=(1280, 800))
    hub.shown = "t"
    hub.source.mouse._pointer = pointer  # type: ignore[assignment]
    hub.viewers.add(_SOMEONE)
    return hub, cdp


def _mouse(event: str, x: float, y: float, **more) -> bytes:
    return json.dumps({"type": "input_mouse", "eventType": event, "x": x, "y": y, **more}).encode()


def test_the_pointer_clicks_on_the_screen_where_the_page_is_drawn():
    """A click reaches what Chrome draws over the page, a prompt or a list,
    which input over DevTools never does."""
    pointer = _Pointer()
    hub, cdp = _pointing_hub(pointer)
    hub.heard(_SOMEONE, _mouse("mouseMoved", 10, 20))
    hub.heard(_SOMEONE, _mouse("mousePressed", 640.5, 400, button="left", modifiers=2))
    hub.heard(_SOMEONE, _mouse("mouseReleased", 5000, -3, button="left"))
    assert pointer.done == [
        ("move", 20, 326),
        ("move", 1281, 1086),
        ("button", "left", True, 2),
        # Kept on the page's area, wherever the viewer let go.
        ("move", 2558, 286),
        ("button", "left", False, 0),
    ]
    cdp.send.assert_not_called()


def test_the_wheel_and_keys_still_go_to_the_tab_over_devtools():
    pointer = _Pointer()
    hub, cdp = _pointing_hub(pointer)
    hub.heard(_SOMEONE, _mouse("mouseWheel", 10, 20, deltaY=37))
    hub.heard(_SOMEONE, json.dumps({"type": "input_keyboard", "eventType": "keyDown", "key": "a"}).encode())
    assert pointer.done == []
    assert [call.args[0] for call in cdp.send.call_args_list] == ["Input.dispatchMouseEvent", "Input.dispatchKeyEvent"]
    assert cdp.send.call_args_list[0].args[1]["deltaY"] == 37


def test_without_a_pointer_the_mouse_goes_over_devtools_and_is_not_asked_again(monkeypatch):
    tries = []

    def refused(display: str):
        tries.append(display)
        raise screen_video.xinput.XInputError("no XTEST")

    monkeypatch.setattr(screen_video.xinput, "Pointer", refused)
    hub, cdp = _pointing_hub(None)
    hub.heard(_SOMEONE, _mouse("mousePressed", 10, 20, button="left"))
    hub.heard(_SOMEONE, _mouse("mouseReleased", 10, 20, button="left"))
    assert tries == [":7"]
    assert [call.args[1]["type"] for call in cdp.send.call_args_list] == ["mousePressed", "mouseReleased"]


def test_a_pointer_that_stops_hands_the_mouse_back_to_devtools():
    class Broken(_Pointer):
        def move(self, x: int, y: int) -> None:
            raise screen_video.xinput.XInputError("closed")

    hub, cdp = _pointing_hub(Broken())
    hub.heard(_SOMEONE, _mouse("mouseMoved", 10, 20))
    hub.heard(_SOMEONE, _mouse("mouseMoved", 11, 20))
    assert hub.source.mouse._pointer is None and hub.source.mouse._failed
    assert cdp.send.call_count == 2


def _received(server, size: int) -> bytes:
    """*size* bytes from the X server's end, failing rather than waiting on ones never sent."""
    server.settimeout(2.0)
    sent = b""
    while len(sent) < size:
        chunk = server.recv(size - len(sent))
        assert chunk, f"the connection closed after {len(sent)} of {size} bytes"
        sent += chunk
    return sent


def test_the_pointer_sends_xtest_fake_input_holding_the_modifiers(state):
    import socket as socket_module

    from harness.core.sandbox.browser_runtime import xinput

    ours, server = socket_module.socketpair()
    pointer = object.__new__(xinput.Pointer)
    pointer._sock, pointer._opcode, pointer._root = ours, 140, 0x1234
    ours.setblocking(False)
    pointer.move(300, 40)
    pointer.button("right", True, modifiers=8 | 2)
    pointer.button("nope", True)
    sent = _received(server, 6 * 36)
    requests = [struct.unpack("<BBHBBHIIIIhhIHBB", sent[at : at + 36]) for at in range(0, len(sent), 36)]
    assert [(r[0], r[1], r[2]) for r in requests] == [(140, 2, 9)] * 6
    # Motion to the root's (300, 40); Control and Shift down around the
    # right button's press, and up in reverse.
    assert [(r[3], r[4], r[7], r[10], r[11]) for r in requests] == [
        (6, 0, 0x1234, 300, 40),
        (2, 37, 0, 0, 0),
        (2, 50, 0, 0, 0),
        (4, 3, 0, 0, 0),
        (3, 50, 0, 0, 0),
        (3, 37, 0, 0, 0),
    ]
    ours.close()
    server.close()


def test_the_pointer_logs_in_with_the_screen_s_own_cookie(state):
    screen._write_cookie()
    record = (state / "xauth").read_bytes()
    assert screen.cookie() == record[-16:]


# -- the codec a decoder is configured with ---------------------------------------


@pytest.mark.parametrize(
    ("unit", "codec"),
    [
        (b"\x00\x00\x00\x01\x67\x42\xc0\x33\xab\xcd", "avc1.42C033"),
        (b"\x00\x00\x01\x67\x64\x00\x28\x00", "avc1.640028"),
        # The SPS behind an access unit delimiter, as an encoder may lead with.
        (b"\x00\x00\x00\x01\x09\xf0\x00\x00\x00\x01\x67\x4d\x40\x1f\xff", "avc1.4D401F"),
        # nal_ref_idc 1 rather than 3.
        (b"\x00\x00\x00\x01\x27\x42\xe0\x1e", "avc1.42E01E"),
    ],
)
def test_the_codec_is_the_profile_and_level_of_the_keyframe_s_sps(unit: bytes, codec: str):
    assert encoder.codec(unit) == codec


@pytest.mark.parametrize("unit", [b"", b"\x00\x00\x00\x01\x65\x88\x84", b"\x00\x00\x00\x01\x67\x42\xc0"])
def test_a_keyframe_with_no_whole_sps_gets_the_encoder_s_baseline_codec(unit: bytes):
    assert encoder.codec(unit) == "avc1.42E033"


# -- the wire ------------------------------------------------------------------------


class _Writer:
    """A viewer's link, holding *buffered* bytes it has not sent."""

    def __init__(self, buffered: int = 0) -> None:
        self.written: list[bytes] = []
        self.buffered = buffered
        self.transport = SimpleNamespace(
            is_closing=lambda: False, get_write_buffer_size=lambda: self.buffered
        )

    def write(self, data: bytes) -> None:
        self.written.append(data)

    def close(self) -> None:
        pass


_SOMEONE = video._Viewer(_Writer())


def test_a_refused_viewer_s_link_is_closed_even_when_its_drain_is_cancelled():
    closed = []

    class _Stuck(_Writer):
        async def drain(self) -> None:
            await asyncio.Event().wait()

        def close(self) -> None:
            closed.append(True)

    async def run() -> None:
        task = asyncio.create_task(video._refuse(_Stuck()))  # type: ignore[arg-type]
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(run())
    assert closed == [True]


def _message(data: bytes) -> tuple[int, bytes]:
    """The opcode and payload of one whole unmasked frame."""
    opcode, size = data[0] & 0x0F, data[1] & 0x7F
    at = 2
    if size == 126:
        size, at = struct.unpack("!H", data[2:4])[0], 4
    elif size == 127:
        size, at = struct.unpack("!Q", data[2:10])[0], 10
    assert len(data) == at + size
    return opcode, data[at:]


def _texts(viewer: video._Viewer) -> list[dict]:
    return [json.loads(payload) for opcode, payload in map(_message, viewer.writer.written) if opcode == TEXT]


def _units(viewer: video._Viewer) -> list[bytes]:
    return [payload for opcode, payload in map(_message, viewer.writer.written) if opcode == BINARY]


_SPS = b"\x00\x00\x00\x01\x67\x42\xc0\x33"
_VIDEO = {"type": "video", "codec": "avc1.42C033", "width": 1280, "height": 800, "pageWidth": 1280, "pageHeight": 800}


def _unit(key: bool, data: bytes = b"\x00\x00\x00\x01\x41delta") -> bytes:
    """A unit as the wire carries it, which its source makes."""
    return protocol.VIDEO_HEADER.pack(protocol.VIDEO_KEY if key else 0, 7) + data


class _Encoder:
    def __init__(self) -> None:
        self.keys_wanted = 0
        self.stopped = False

    def want_key(self) -> None:
        self.keys_wanted += 1

    def stop(self) -> None:
        self.stopped = True


def _hub(*viewers: video._Viewer) -> tuple[video._Hub, encoder.Encoder]:
    """A hub encoding a 1280 by 800 page off the screen, its encoding
    announced, and the encoder it runs."""
    running = _Encoder()
    hub = video._Hub(_ON_SCREEN, announced=_VIDEO)
    hub.source.region = encoder.Region(0, 286, 1280, 800, (1280, 800))  # type: ignore[attr-defined]
    hub.source.encoder = running  # type: ignore[attr-defined]
    hub.viewers.update(viewers)
    return hub, running  # type: ignore[return-value]


def test_the_stream_beats_while_a_page_at_rest_sends_nothing(monkeypatch):
    """A viewer tells a quiet page from a link that died with no close only by these."""
    viewer = video._Viewer(_Writer())
    hub, _ = _hub(viewer)
    monkeypatch.setattr(video, "VIDEO_BEAT_S", 0)

    async def run() -> None:
        task = asyncio.create_task(hub._beat())
        for _ in range(3):
            await asyncio.sleep(0)
        task.cancel()

    asyncio.run(run())
    sent = [_message(data) for data in viewer.writer.written]
    assert sent and all(message == (TEXT, b'{"type": "beat"}') for message in sent)


def test_a_unit_goes_out_as_its_source_made_it():
    viewer = video._Viewer(_Writer())
    hub, _ = _hub(viewer)
    key, delta = _unit(True, _SPS + b"k" * 300), _unit(False)
    hub._unit(True, key)
    hub._unit(False, delta)
    assert [_message(data) for data in viewer.writer.written] == [(BINARY, key), (BINARY, delta)]


def test_an_encoding_is_announced_and_viewers_start_again_from_its_keyframe():
    """The viewer configures its decoder from it, and maps input from the
    page's CSS size; the deltas of the encoding before mean nothing to it."""
    viewer = video._Viewer(_Writer())
    hub, _ = _hub(viewer)
    hub._unit(True, _unit(True))
    announced = {**_VIDEO, "width": 2560, "height": 1600}
    hub._format(announced)
    hub._unit(False, _unit(False))
    hub._unit(True, _unit(True))
    assert _texts(viewer) == [announced] and hub.announced == announced
    assert [unit[0] for unit in _units(viewer)] == [protocol.VIDEO_KEY, protocol.VIDEO_KEY]
    # One joining later is told it first.
    late = video._Viewer(_Writer())

    async def join() -> None:
        hub._greet(late)

    asyncio.run(join())
    assert _texts(late)[1:] == [announced]


def test_no_unit_goes_out_before_an_encoding_is_announced():
    viewer = video._Viewer(_Writer())
    hub, _ = _hub(viewer)
    hub.announced = None
    hub._unit(True, _unit(True))
    assert viewer.writer.written == []


def test_a_viewer_gets_no_delta_before_a_keyframe():
    """A delta means nothing to a decoder that has no picture to apply it to."""
    viewer = video._Viewer(_Writer())
    hub, _ = _hub(viewer)
    hub._unit(False, _unit(False))
    assert viewer.writer.written == []
    hub._unit(True, _unit(True))
    hub._unit(False, _unit(False))
    assert [unit[0] for unit in _units(viewer)] == [protocol.VIDEO_KEY, 0]


def test_a_viewer_whose_link_is_backed_up_is_skipped_until_a_keyframe():
    async def watched() -> video._Viewer:
        behind = video._Viewer(_Draining(buffered=video._BACKLOG + 1))
        hub, _ = _hub(behind)
        hub._unit(True, _unit(True))
        await hub.stop()
        return behind

    behind = asyncio.run(watched())
    assert _units(behind) == []
    assert behind.needs_key is True


def test_an_encoding_is_announced_with_its_codec_and_sizes():
    region = encoder.Region(0, 286, 2560, 1600, (1280, 800))
    made = encoder.Encoder(":7", region, 30, 1000, Mock(), Mock(), Mock())
    assert made._format(_SPS) == {**_VIDEO, "width": 2560, "height": 1600}


def test_nothing_an_encoder_hands_on_reaches_its_hub_once_it_is_stopped():
    """Not even a unit encoded before the stop: a tab shown, hidden and shown
    again is read anew, from its next keyframe."""
    heard: list = []
    region = encoder.Region(0, 286, 1280, 800, (1280, 800))
    made = encoder.Encoder(":7", region, 30, 1000, heard.append, lambda key, unit: heard.append(unit), lambda: heard.append("failed"))

    async def run() -> None:
        made._loop = asyncio.get_running_loop()
        made._hand(made._on_unit, True, b"before")
        await asyncio.sleep(0)
        made._hand(made._on_unit, True, b"after")
        made._hand(made._on_failed)
        made.stop()
        await asyncio.sleep(0)

    asyncio.run(run())
    assert heard == [b"before"]


def test_viewers_arriving_together_share_one_hub(monkeypatch):
    """Each would otherwise start a hub of its own, and read the screen twice."""
    started: list[video._Hub] = []

    async def start(hub: video._Hub, deadline: float) -> bool:
        started.append(hub)
        await asyncio.sleep(0)
        hub.cdp = SimpleNamespace(closed=asyncio.Event())  # type: ignore[assignment]
        return True

    async def arrive() -> list[video._Hub | None]:
        return await asyncio.gather(*(video._Hub.joined(video._Viewer(_Writer()), _ON_SCREEN) for _ in range(2)))

    monkeypatch.setattr(video._Hub, "_start", start)
    monkeypatch.setattr(video, "_hub", None)
    monkeypatch.setattr(video, "_joining", asyncio.Lock())
    first, second = asyncio.run(arrive())
    assert first is second and len(started) == 1
    assert first is not None and len(first.viewers) == 2


def test_a_viewer_with_a_launch_since_replaced_leaves_the_hub_for_the_new_one_running(monkeypatch):
    """Those watching the browser started since would lose their stream for
    a hub that could never start."""
    watching = video._Viewer(_Writer())
    hub, encoding = _hub(watching)
    hub.cdp = SimpleNamespace(closed=asyncio.Event())  # type: ignore[assignment]
    stop = Mock(side_effect=AssertionError("stopped"))
    monkeypatch.setattr(hub, "stop", stop)
    monkeypatch.setattr(video._Hub, "_start", Mock(side_effect=AssertionError("started")))
    monkeypatch.setattr(video.launch, "current", lambda: _ON_SCREEN)
    monkeypatch.setattr(video, "_hub", hub)
    monkeypatch.setattr(video, "_joining", asyncio.Lock())
    late = video._Viewer(_Writer())
    obsolete = dataclasses.replace(_ON_SCREEN, display=":8")
    assert asyncio.run(video._Hub.joined(late, obsolete)) is None
    assert video._hub is hub and hub.viewers == {watching} and not encoding.stopped


def test_a_viewer_of_the_browser_started_since_replaces_the_hub_of_the_old_one(monkeypatch):
    old, _ = _hub(video._Viewer(_Writer()))
    old.cdp = SimpleNamespace(closed=asyncio.Event())  # type: ignore[assignment]
    stopped: list[bool] = []

    async def stop() -> None:
        stopped.append(True)

    async def start(hub: video._Hub, deadline: float) -> bool:
        hub.cdp = SimpleNamespace(closed=asyncio.Event())  # type: ignore[assignment]
        return True

    started = dataclasses.replace(_ON_SCREEN, display=":8")
    monkeypatch.setattr(old, "stop", stop)
    monkeypatch.setattr(video._Hub, "_start", start)
    monkeypatch.setattr(video.launch, "current", lambda: started)
    monkeypatch.setattr(video, "_hub", old)
    monkeypatch.setattr(video, "_joining", asyncio.Lock())
    viewer = video._Viewer(_Writer())
    hub = asyncio.run(video._Hub.joined(viewer, started))
    assert stopped == [True] and hub is video._hub and hub is not old
    assert hub is not None and hub.launched == started and hub.viewers == {viewer}


def _in(seconds: float) -> float:
    """A deadline *seconds* from now."""
    return time.monotonic() + seconds


def _starting(
    monkeypatch,
    addresses: list[str | None],
    *,
    live: bool = True,
    launched: Launch = _ON_SCREEN,
    dials: list[Exception] | None = None,
):
    """A hub about to start on a browser whose DevTools address reads as each
    of *addresses* in turn, then as the last, and whose first dials fail as
    *dials* says; the DevTools it connects to, and the addresses dialed."""
    reads = iter(addresses)
    failures = iter(dials or [])
    connected: list[str] = []
    devtools = SimpleNamespace(call=AsyncMock(return_value={}), close=AsyncMock(), closed=asyncio.Event())

    async def connect(address, on_event):
        connected.append(address)
        failure = next(failures, None)
        if failure is not None:
            raise failure
        return devtools

    monkeypatch.setattr(video, "_DEVTOOLS_POLL_S", 0)
    monkeypatch.setattr(video.care, "look", lambda: SimpleNamespace(live=lambda: live))
    monkeypatch.setattr(video.tabs, "devtools_address", lambda seen: next(reads, addresses[-1]))
    monkeypatch.setattr(video.launch, "current", lambda: launched)
    monkeypatch.setattr(video.Cdp, "connect", connect)
    hub = video._Hub(_ON_SCREEN)
    monkeypatch.setattr(hub.source, "start", Mock())
    monkeypatch.setattr(hub, "_spawn", lambda work: work.close())
    return hub, devtools, connected


def test_a_browser_up_before_its_devtools_is_followed_once_they_open(monkeypatch):
    """The view offers video as soon as Chrome runs behind the engine's
    stream, a moment before Chrome writes its DevTools port; a viewer
    refused then would watch the frames for its whole watch."""
    hub, devtools, connected = _starting(monkeypatch, [None, None, "ws://127.0.0.1:9/devtools/browser/a"])
    assert asyncio.run(hub._start(_in(60))) is True
    assert connected == ["ws://127.0.0.1:9/devtools/browser/a"] and hub.cdp is devtools
    hub.source.start.assert_called_once()  # type: ignore[attr-defined]


def test_a_port_file_nothing_answers_on_is_read_again(monkeypatch):
    """The one a Chrome before this one left, until this one writes its own."""
    stale, fresh = "ws://127.0.0.1:8/devtools/browser/a", "ws://127.0.0.1:9/devtools/browser/b"
    hub, devtools, connected = _starting(monkeypatch, [stale, fresh], dials=[ConnectionRefusedError()])
    assert asyncio.run(hub._start(_in(60))) is True
    assert connected == [stale, fresh] and hub.cdp is devtools


def test_devtools_that_refuse_the_hub_are_not_asked_again(monkeypatch):
    """An answer is the browser's, and asking again would only hold the viewer."""
    hub, _, connected = _starting(monkeypatch, ["ws://127.0.0.1:9/devtools/browser/a"], dials=[CdpError("refused")])
    assert asyncio.run(asyncio.wait_for(hub._start(_in(60)), 5)) is False
    assert len(connected) == 1 and hub.cdp is None


def test_a_dial_that_hangs_ends_with_the_wait(monkeypatch):
    """A port that takes the connection and never answers the upgrade would
    otherwise hold the viewer for the dial's own time past the wait."""
    hub, _, _ = _starting(monkeypatch, ["ws://127.0.0.1:9/devtools/browser/a"])

    async def hang(address, on_event):
        await asyncio.sleep(60)

    monkeypatch.setattr(video.Cdp, "connect", hang)
    assert asyncio.run(asyncio.wait_for(hub._start(_in(0.2)), 5)) is False
    assert hub.cdp is None


def test_devtools_that_fail_to_list_the_tabs_are_not_dialed_again(monkeypatch):
    """Chrome announces the tabs before it answers, so a hub dialing again
    would hold tabs it heard of on the closed connection, never attached."""
    hub, devtools, connected = _starting(monkeypatch, ["ws://127.0.0.1:9/devtools/browser/a"])
    devtools.call.side_effect = CdpError("closed")
    assert asyncio.run(hub._start(_in(60))) is False
    assert len(connected) == 1 and not hub.looked


def test_a_browser_that_closes_while_its_devtools_are_awaited_is_not_waited_for(monkeypatch):
    hub, _, connected = _starting(monkeypatch, [None], live=False)
    assert asyncio.run(asyncio.wait_for(hub._start(_in(60)), 5)) is False
    assert connected == [] and hub.cdp is None


def test_devtools_that_never_open_are_waited_for_no_longer_than_the_wait(monkeypatch):
    hub, _, connected = _starting(monkeypatch, [None])
    assert asyncio.run(asyncio.wait_for(hub._start(_in(0.05)), 5)) is False
    assert connected == []


def test_a_browser_started_on_another_screen_since_is_not_waited_for(monkeypatch):
    """Its DevTools answering would not put it on the screen this hub reads."""
    moved = dataclasses.replace(_ON_SCREEN, display=":8")
    hub, _, connected = _starting(monkeypatch, ["ws://127.0.0.1:9/devtools/browser/a"], launched=moved)
    assert asyncio.run(asyncio.wait_for(hub._start(_in(60)), 5)) is False
    assert connected == []

def test_a_viewer_queued_behind_a_start_that_failed_waits_no_longer_than_its_own_wait(monkeypatch):
    """The wait runs from the viewer's arrival: one behind a start that waited
    in vain would otherwise wait as long again, past its page's own patience."""
    hub, _, _ = _starting(monkeypatch, [None])
    monkeypatch.setattr(video, "_DEVTOOLS_WAIT_S", 0.3)
    monkeypatch.setattr(video, "_hub", None)
    monkeypatch.setattr(video, "_joining", asyncio.Lock())

    async def arrive() -> float:
        started = time.monotonic()
        joined = await asyncio.gather(*(video._Hub.joined(video._Viewer(_Writer()), _ON_SCREEN) for _ in range(3)))
        assert joined == [None, None, None]
        return time.monotonic() - started

    assert asyncio.run(asyncio.wait_for(arrive(), 5)) < 0.6


# -- the page's place on the screen ------------------------------------------------


class _Cdp:
    def __init__(self, bounds: dict | None) -> None:
        self.bounds = bounds

    async def call(self, method, params=None, session=None, timeout=None):
        assert method == "Browser.getWindowForTarget"
        if self.bounds is None:
            raise CdpError("No window")
        return {"bounds": self.bounds}


def _source(launched: Launch = _ON_SCREEN) -> ScreenSource:
    return ScreenSource(launched, Mock(), Mock(), Mock())


def _placed(monkeypatch, launched: Launch, page, bounds, on=(3200, 2400)) -> encoder.Region | None:
    monkeypatch.setattr(screen, "current", lambda: screen.Screen(":7", 1, *on) if on else None)
    return asyncio.run(_source(launched).locate(_Cdp(bounds), video.Tab("T", page=page)))  # type: ignore[arg-type]


def test_the_page_is_read_from_below_the_window_s_toolbar_at_the_launch_s_scale(monkeypatch):
    retina = dataclasses.replace(_ON_SCREEN, quality="retina")
    region = _placed(monkeypatch, retina, (1280, 800), {"left": 0, "top": 0, "width": 1280, "height": 943})
    assert region == encoder.Region(0, 286, 2560, 1600, (1280, 800))


def test_an_odd_page_is_read_in_whole_pixel_pairs(monkeypatch):
    """4:2:0 video is drawn in pairs of pixels."""
    region = _placed(monkeypatch, _ON_SCREEN, (1281, 801), {"left": 3, "top": 0, "width": 1281, "height": 944})
    assert region == encoder.Region(3, 143, 1280, 800, (1281, 801))


@pytest.mark.parametrize(
    ("page", "bounds", "on"),
    [
        # Past the screen's edge, where it would be cut off.
        ((1280, 800), {"left": 2000, "top": 0, "width": 1280, "height": 943}, (3200, 2400)),
        ((1280, 800), {"left": -10, "top": 0, "width": 1280, "height": 943}, (3200, 2400)),
        ((1280, 800), {"left": 0, "top": 0, "width": 1280, "height": 943}, (1024, 768)),
        # No screen, no window, or a page that has not said its size.
        ((1280, 800), {"left": 0, "top": 0, "width": 1280, "height": 943}, None),
        ((1280, 800), None, (3200, 2400)),
        (None, {"left": 0, "top": 0, "width": 1280, "height": 943}, (3200, 2400)),
        ((1280, 800), {"left": 0}, (3200, 2400)),
        # A window the page does not fill: resizing, or a page the agent
        # sized apart from it, as a device it emulates.
        ((390, 844), {"left": 0, "top": 0, "width": 1280, "height": 943}, (3200, 2400)),
        ((1280, 800), {"left": 0, "top": 0, "width": 1280, "height": 790}, (3200, 2400)),
        ((1280, 800), {"left": 0, "top": 0, "width": 1280, "height": 1001}, (3200, 2400)),
    ],
)
def test_a_page_not_whole_on_the_screen_has_no_region(monkeypatch, page, bounds, on):
    assert _placed(monkeypatch, _ON_SCREEN, page, bounds, on) is None


def test_a_page_is_not_measured_against_a_larger_screen_started_since(monkeypatch):
    """The browser stays on its own screen, whose size the record no longer names."""
    off = dataclasses.replace(_ON_SCREEN, display=":6")
    assert _placed(monkeypatch, off, (1280, 800), {"left": 500, "top": 0, "width": 1280, "height": 943}) is None


@pytest.mark.parametrize(("cpus", "fps"), [(1.0, 30), (protocol.RETINA_BY_DEFAULT - 0.5, 30), (protocol.RETINA_BY_DEFAULT, 60)])
def test_the_frame_rate_follows_the_cpus_that_encode_it(monkeypatch, cpus, fps):
    monkeypatch.setattr(quality, "cpus", lambda: cpus)
    assert _source()._fps() == fps


# -- the screen ----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("page", "scale", "size"),
    [
        ((1280, 800), 1, (1280, 1008)),
        ((1600, 1000), 1, (1600, 1200)),
        ((1600, 1000), 2, (3200, 2400)),
        ((1281, 801), 1, (1296, 1008)),
    ],
)
def test_a_screen_holds_the_page_and_chrome_s_toolbar_in_blocks_of_16(page, scale, size):
    width, height = screen.size_for(page, scale)
    assert (width, height) == size
    assert width >= page[0] * scale and height >= (page[1] + screen._CHROME_PX) * scale


def _running(monkeypatch, found: screen.Screen | None) -> list:
    """Stand *found* in as the running screen; what is ended and started lands
    in the list returned."""
    done: list = []
    monkeypatch.setattr(screen, "read_record", lambda name, cls: found if cls is screen.Screen else None)
    monkeypatch.setattr(screen, "_alive", lambda pid: pid != 66)
    monkeypatch.setattr(screen, "end", Mock(side_effect=AssertionError("ended")))
    monkeypatch.setattr(screen, "_start", lambda w, h, retired: done.append(("start", w, h, retired)) or ":9")
    return done


@pytest.mark.parametrize("asked", [(1600, 1200), (2000, 1500)])
def test_a_running_screen_at_least_as_big_is_kept(monkeypatch, asked):
    done = _running(monkeypatch, screen.Screen(":3", 10, 2000, 1500))
    assert screen.ensure(*asked) == ":3"
    assert done == []


@pytest.mark.parametrize("asked", [(2048, 1200), (1600, 1600)])
def test_a_smaller_screen_is_retired_for_a_larger_one_not_ended(monkeypatch, asked):
    """A browser still closing may draw on it, and a viewer's reader be on it."""
    done = _running(monkeypatch, screen.Screen(":3", 10, 2000, 1500, retired="7"))
    assert screen.ensure(*asked) == ":9"
    assert done == [("start", *asked, "7 10")]


def test_a_screen_whose_server_is_gone_is_replaced_and_not_retired(monkeypatch):
    done = _running(monkeypatch, screen.Screen(":3", 66, 2000, 1500, retired="7"))
    assert screen.ensure(1280, 1008) == ":9"
    assert done == [("start", 1280, 1008, "7")]


def test_a_screen_is_started_where_none_runs(monkeypatch):
    done = _running(monkeypatch, None)
    assert screen.ensure(1280, 1008) == ":9"
    assert done == [("start", 1280, 1008, "")]


class _Server:
    def __init__(self) -> None:
        self.pid = 4321
        self.killed = False

    def kill(self) -> None:
        self.killed = True


def _spawning(monkeypatch, written: bytes) -> dict:
    """An X server that writes *written* to its display fd and stays up."""
    spawned: dict = {}

    def popen(argv, **kwargs):
        (fd,) = kwargs["pass_fds"]
        if written:
            os.write(fd, written)
        spawned.update(argv=argv, server=_Server(), **kwargs)
        return spawned["server"]

    monkeypatch.setattr(screen, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(screen.subprocess, "Popen", popen)
    return spawned


def test_a_screen_starts_where_its_server_names_its_display_and_takes_only_its_cookie(state, monkeypatch):
    spawned = _spawning(monkeypatch, b"42\n")
    assert screen._start(1600, 1200, "") == ":42"
    argv = spawned["argv"]
    assert argv[0] == protocol.VIRTUAL_SCREEN
    assert argv[argv.index("-screen") + 2] == "1600x1200x24"
    assert argv[argv.index("-auth") + 1] == screen.auth_file()
    assert argv[argv.index("-nolisten") + 1] == "tcp"
    assert protocol.read_record(screen._RECORD, screen.Screen) == screen.Screen(":42", 4321, 1600, 1200)
    cookie = state / screen._AUTH
    assert stat.S_IMODE(cookie.stat().st_mode) == 0o600
    # One MIT-MAGIC-COOKIE-1 record for any display.
    record = cookie.read_bytes()
    assert record[:2] == b"\xff\xff" and b"MIT-MAGIC-COOKIE-1" in record


def test_every_screen_takes_the_one_cookie_until_the_screen_ends(state, monkeypatch):
    """Clients of a smaller screen still running read the auth file whenever
    they connect, so a larger screen, started or not, must not change it."""
    _spawning(monkeypatch, b"42\n")
    assert screen._start(1280, 1008, "") == ":42"
    first = screen.cookie()
    # A larger one that does not come up leaves the running one its cookie.
    _spawning(monkeypatch, b"")
    monkeypatch.setattr(screen, "_START_S", 0.05)
    assert screen._start(1600, 1200, "4321") is None
    assert screen.cookie() == first
    # One that does takes the same.
    _spawning(monkeypatch, b"43\n")
    assert screen._start(1600, 1200, "4321") == ":43"
    assert screen.cookie() == first
    # The next screen after the last ends gets a cookie of its own.
    monkeypatch.setattr(screen, "_alive", lambda pid: False)
    screen.end()
    _spawning(monkeypatch, b"44\n")
    assert screen._start(1280, 1008, "") == ":44"
    assert screen.cookie() != first


def test_the_auth_file_is_never_left_empty_or_half_written(state, monkeypatch):
    """An X server that reads an empty authority file takes any local client."""
    _spawning(monkeypatch, b"42\n")
    real = os.fdopen

    class _Full:
        def __init__(self, f) -> None:
            self.f = f

        def __enter__(self):
            return self

        def __exit__(self, *exc) -> None:
            self.f.close()

        def write(self, data: bytes) -> int:
            self.f.write(data[:3])
            raise OSError("no space left on device")

    monkeypatch.setattr(screen.os, "fdopen", lambda fd, mode: _Full(real(fd, mode)))
    assert screen._start(1600, 1200, "") is None
    assert list(state.iterdir()) == []


@pytest.mark.parametrize("written", [b"", b"not a number\n"])
def test_a_server_that_names_no_display_is_ended_and_no_screen_kept(state, monkeypatch, written):
    spawned = _spawning(monkeypatch, written)
    monkeypatch.setattr(screen, "_START_S", 0.05)
    assert screen._start(1600, 1200, "") is None
    assert spawned["server"].killed
    assert protocol.read_record(screen._RECORD, screen.Screen) is None


def test_a_server_whose_record_cannot_be_kept_is_ended(state, monkeypatch):
    """One no record names is one ``end`` could never stop."""
    spawned = _spawning(monkeypatch, b"42\n")
    real = screen.write_record

    def write_record(name, record):
        if name == screen._RECORD:
            raise OSError("no space left on device")
        real(name, record)

    monkeypatch.setattr(screen, "write_record", write_record)
    assert screen._start(1600, 1200, "") is None
    assert spawned["server"].killed


def test_no_screen_starts_where_there_is_no_x_server(state, monkeypatch):
    monkeypatch.setattr(screen, "which", lambda name: None)
    monkeypatch.setattr(screen.subprocess, "Popen", Mock(side_effect=AssertionError("spawned")))
    assert screen._start(1600, 1200, "") is None


def test_ending_the_screen_stops_its_server_and_takes_its_cookie(state, monkeypatch):
    protocol.write_record(screen._RECORD, screen.Screen(":42", 4321, 1600, 1200, retired="55 66"))
    protocol.write_state(screen._AUTH, "cookie")
    # The screens it replaced go with it, but for one already gone.
    monkeypatch.setattr(screen, "_alive", lambda pid: pid != 66)
    killed = []
    monkeypatch.setattr(screen.os, "kill", lambda pid, sig: killed.append((pid, sig)))
    screen.end()
    assert killed == [(4321, screen.signal.SIGTERM), (55, screen.signal.SIGTERM)]
    assert not (state / screen._RECORD).exists() and not (state / screen._AUTH).exists()


def test_a_screen_whose_server_is_gone_is_not_current_and_not_killed(state, monkeypatch):
    """Its pid may be another process's by now."""
    protocol.write_record(screen._RECORD, screen.Screen(":42", 4321, 1600, 1200))
    monkeypatch.setattr(screen, "_alive", lambda pid: False)
    monkeypatch.setattr(screen.os, "kill", Mock(side_effect=AssertionError("killed")))
    assert screen.current() is None
    screen.end()
    assert not (state / screen._RECORD).exists()


@pytest.mark.parametrize(
    ("argv", "alive"),
    [
        (lambda auth: [b"/usr/bin/Xvfb", b"-displayfd", b"5", b"-auth", auth], True),
        (lambda auth: [b"Xvfb", b"-auth", auth], True),
        # A pid reused: another program, or another runtime's screen.
        (lambda auth: [b"/usr/bin/python3", b"-auth", auth], False),
        (lambda auth: [b"/usr/bin/Xvfb", b"-auth", b"/elsewhere/xauth"], False),
    ],
)
def test_only_the_runtime_s_own_server_is_its_screen(state, monkeypatch, argv, alive):
    cmdline = b"\0".join(argv(screen.auth_file().encode())) + b"\0"

    def opened(path, mode="r"):
        assert path == "/proc/4321/cmdline"
        return io.BytesIO(cmdline)

    monkeypatch.setattr(screen, "open", opened, raising=False)
    assert screen._alive(4321) is alive


# -- what review found -------------------------------------------------------------------


def test_a_number_that_is_not_finite_takes_its_default():
    """JSON as Python reads it holds NaN and Infinity, which reach no event."""
    _, params = video._input("input_mouse", json.loads('{"x": NaN, "y": Infinity, "deltaY": -Infinity}'))
    assert (params["x"], params["y"], params["deltaY"]) == (0, 0, 0)


@pytest.mark.parametrize("button", ["right", "middle"])
def test_buttons_but_the_left_go_to_the_page_over_devtools(button):
    """Chrome's own menu, and a middle click's paste, are not the page's."""
    pointer = _Pointer()
    hub, cdp = _pointing_hub(pointer)
    hub.heard(_SOMEONE, _mouse("mousePressed", 10, 20, button=button))
    assert pointer.done == []
    assert cdp.send.call_args.args[1]["button"] == button


def test_a_viewer_leaving_lets_go_of_a_button_it_held(monkeypatch):
    pointer = _Pointer()
    hub, _ = _pointing_hub(pointer)
    stay, leave = video._Viewer(_Writer()), video._Viewer(_Writer())
    hub.viewers.update({stay, leave})
    hub.heard(leave, _mouse("mousePressed", 10, 20, button="left"))
    assert hub.source.mouse.pressing
    hub.left(leave)
    assert pointer.done[-1] == ("button", "left", False, 0)
    assert not hub.source.mouse.pressing


def test_another_viewer_leaving_keeps_the_drag_of_the_one_pressing():
    """Only the viewer that pressed the screen's button lets go of it by going."""
    pointer = _Pointer()
    hub, _ = _pointing_hub(pointer)
    pressing, watching, staying = (video._Viewer(_Writer()) for _ in range(3))
    hub.viewers.update({pressing, watching, staying})
    hub.heard(pressing, _mouse("mousePressed", 10, 20, button="left"))
    hub.heard(watching, _mouse("mouseMoved", 11, 20))
    hub.left(watching)
    assert hub.source.mouse.pressing and ("button", "left", False, 0) not in pointer.done
    hub.heard(pressing, _mouse("mouseReleased", 10, 20, button="left"))
    assert hub.source.presser is None
    hub.left(pressing)
    assert pointer.done[-1] == ("button", "left", False, 0)


def test_input_read_from_a_viewer_sent_to_the_frames_is_dropped():
    """Its link is closed, but a message already read from it still reaches the hub."""
    pointer = _Pointer()
    hub, cdp = _pointing_hub(pointer)
    gone = video._Viewer(_Writer())
    hub.heard(gone, _mouse("mousePressed", 10, 20, button="left"))
    hub.heard(gone, _mouse("mouseWheel", 10, 20, deltaY=37))
    assert pointer.done == [] and not hub.source.mouse.pressing and hub.source.presses == 0
    cdp.send.assert_not_called()


def test_a_button_is_let_go_once_no_one_holds_the_page(monkeypatch):
    """A hand-back lets go through the engine, which never reaches the screen."""
    pointer = _Pointer()
    hub, _ = _pointing_hub(pointer)
    hub.heard(_SOMEONE, _mouse("mousePressed", 10, 20, button="left"))
    monkeypatch.setattr(screen_video.hold, "held", lambda: False)
    asyncio.run(hub.source._let_go_unheld())  # type: ignore[attr-defined]
    assert pointer.done[-1] == ("button", "left", False, 0)


def test_a_press_made_while_the_lease_was_read_is_not_let_go(monkeypatch):
    """No one held the page when the check began; whoever pressed since took it."""
    pointer = _Pointer()
    hub, _ = _pointing_hub(pointer)
    hub.heard(_SOMEONE, _mouse("mousePressed", 10, 20, button="left"))

    def held() -> bool:
        hub.heard(_SOMEONE, _mouse("mouseReleased", 10, 20, button="left"))
        hub.heard(_SOMEONE, _mouse("mousePressed", 30, 20, button="left"))
        return False

    monkeypatch.setattr(screen_video.hold, "held", held)
    asyncio.run(hub.source._let_go_unheld())  # type: ignore[attr-defined]
    assert hub.source.mouse.pressing and pointer.done[-1] == ("button", "left", True, 0)


def test_a_keyframe_asked_for_too_soon_comes_once_the_wait_passes(monkeypatch):
    """A page at rest sends no frame that would ask again."""
    clock = [100.0]
    # The module's own clock: asyncio's runs on the real one.
    monkeypatch.setattr(video, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(video, "_KEY_AGAIN_S", 0.05)

    async def asked() -> int:
        hub, encoding = _hub(video._Viewer(_Writer()))
        hub._ask_key()
        hub._ask_key()
        assert encoding.keys_wanted == 1 and hub.key_due is not None
        clock[0] += 0.05
        await asyncio.sleep(0.1)
        return encoding.keys_wanted

    assert asyncio.run(asked()) == 2


class _Draining(_Writer):
    def __init__(self, buffered: int) -> None:
        super().__init__(buffered)
        self.drained = asyncio.Event()

    async def drain(self) -> None:
        await self.drained.wait()


def test_a_viewer_that_fell_behind_is_sent_a_keyframe_once_its_link_drains():
    async def watched() -> list[int]:
        behind = video._Viewer(_Draining(buffered=video._BACKLOG + 1))
        hub, encoding = _hub(behind)
        hub._unit(True, _unit(True))
        hub._unit(False, _unit(False))
        assert behind.catching_up and encoding.keys_wanted == 0
        assert _units(behind) == []
        behind.writer.buffered = 0
        behind.writer.drained.set()
        await asyncio.gather(*hub.tasks)
        assert not behind.catching_up and encoding.keys_wanted == 1
        # The keyframe it asked for reaches the viewer, and the picture goes on from it.
        hub._unit(False, _unit(False))
        hub._unit(True, _unit(True))
        hub._unit(False, _unit(False))
        return [unit[0] for unit in _units(behind)]

    assert asyncio.run(watched()) == [protocol.VIDEO_KEY, 0]


def _placing(monkeypatch, places: list) -> tuple[video._Hub, encoder.Encoder, list, list]:
    """A hub showing one tab, whose place on the screen is each of *places* in turn."""
    viewer = video._Viewer(_Writer())
    hub, encoding = _hub(viewer)
    hub.tabs["t"] = video.Tab("t", visible=True, page=(1280, 800))
    hub.shown = "t"
    clock = [0.0]
    monkeypatch.setattr(video, "time", SimpleNamespace(monotonic=lambda: clock[0]))

    async def region(cdp, tab):
        return places.pop(0)

    refused: list = []
    monkeypatch.setattr(hub.source, "locate", region)
    monkeypatch.setattr(hub, "_refuse_all", lambda: refused.append(clock[0]))
    return hub, encoding, refused, clock


def test_viewers_sent_to_the_frames_are_told_and_closed_though_the_hub_stops(monkeypatch):
    """stop() cancels the hub's tasks, a refusal not yet run among them."""
    closed: list[bool] = []

    class _Closing(_Writer):
        def close(self) -> None:
            closed.append(True)

    viewers = [video._Viewer(_Closing()) for _ in range(2)]
    hub, _ = _hub(*viewers)
    monkeypatch.setattr(hub.source.mouse, "close", lambda: None)

    async def run() -> None:
        # A stop already on its way, as the browser's end sends one, runs
        # before anything the refusal queues.
        hub._spawn(hub.stop())
        hub._refuse_all()
        for _ in range(3):
            await asyncio.sleep(0)

    asyncio.run(run())
    for viewer in viewers:
        sent = [_message(data) for data in viewer.writer.written]
        assert sent and sent[0][0] == TEXT and json.loads(sent[0][1]) == {"type": "unavailable"}
        assert sent[-1][0] == CLOSE
    assert closed == [True, True] and hub.viewers == set()


def test_a_tab_unplaced_for_a_moment_keeps_its_encoding(monkeypatch):
    """A window moving or resizing, or a call that failed, says nothing yet."""
    hub, encoding, refused, clock = _placing(monkeypatch, [None, None, hub_region := encoder.Region(0, 286, 1280, 800, (1280, 800))])
    asyncio.run(hub._place_now())
    clock[0] = video._UNPLACED_S - 0.1
    asyncio.run(hub._place_now())
    assert hub.source.encoder is encoding and refused == []
    asyncio.run(hub._place_now())
    assert hub.source.region == hub_region and hub.unplaced_since is None


def test_a_tab_unplaced_for_long_sends_its_viewers_to_the_frames(monkeypatch):
    """A page that never fills its window, or stays past the screen's edge,
    is never whole in the video. A hub that never placed it counts too, or
    its viewers would wait on no picture."""
    hub, _, refused, clock = _placing(monkeypatch, [None, None])
    hub.source.region, hub.source.encoder = None, None
    asyncio.run(hub._place_now())
    clock[0] = video._UNPLACED_S
    asyncio.run(hub._place_now())
    assert refused == [video._UNPLACED_S]


def test_no_tab_shown_for_long_sends_the_viewers_to_the_frames(monkeypatch):
    """The only tab hidden, or a new one whose page never reported: a viewer
    would otherwise sit on the last picture for good."""
    hub, encoding, refused, clock = _placing(monkeypatch, [])
    hub.tabs["t"].visible, hub.shown = False, None
    asyncio.run(hub._place_now())
    clock[0] = video._UNPLACED_S - 0.1
    asyncio.run(hub._place_now())
    # A moment with none, as between one tab and the next, keeps the encoding.
    assert hub.source.encoder is encoding and refused == []
    clock[0] = video._UNPLACED_S
    asyncio.run(hub._place_now())
    assert refused == [video._UNPLACED_S]


def test_a_place_for_a_tab_no_longer_shown_is_dropped(monkeypatch):
    """Another tab shown while the first one's window was asked for: its region
    would put the pointer's clicks on the page no longer shown."""
    hub, encoding, refused, _ = _placing(monkeypatch, [])
    shown_region = hub.source.region
    hub.tabs["u"] = video.Tab("u", visible=True, page=(1024, 768))
    monkeypatch.setattr(screen_video, "Encoder", Mock(side_effect=AssertionError("encoded")))

    async def region(cdp, tab):
        # The other tab is shown meanwhile, and a place queued for it.
        hub.shown = "u"
        return encoder.Region(0, 300, 1280, 800, (1280, 800))

    monkeypatch.setattr(hub.source, "locate", region)
    asyncio.run(hub._place_now())
    assert hub.source.region == shown_region and hub.source.encoder is encoding and not encoding.stopped
    assert refused == [] and hub.unplaced_since is None


def test_a_place_for_a_page_resized_while_its_window_was_asked_for_is_dropped(monkeypatch):
    """The toolbar the window's bounds and the new page size imply is not the
    window's: the place the resize queued reads both anew."""
    hub, encoding, refused, _ = _placing(monkeypatch, [])
    shown_region = hub.source.region
    tab = hub.tabs[hub.shown]
    monkeypatch.setattr(screen_video, "Encoder", Mock(side_effect=AssertionError("encoded")))

    async def region(cdp, asked):
        tab.page = (tab.page[0], tab.page[1] - 40)
        tab.reports += 1
        return encoder.Region(0, 326, 1280, 760, tab.page)

    monkeypatch.setattr(hub.source, "locate", region)
    asyncio.run(hub._place_now())
    assert hub.source.region == shown_region and hub.source.encoder is encoding and not encoding.stopped
    assert refused == [] and hub.unplaced_since is None


def test_a_place_read_off_a_window_that_resized_and_came_back_is_dropped(monkeypatch):
    """The page reports the same size it started at, but the bounds were read
    off the window between: its toolbar would be another layout's."""
    hub, encoding, refused, _ = _placing(monkeypatch, [])
    shown_region = hub.source.region
    tab = hub.tabs[hub.shown]
    monkeypatch.setattr(screen_video, "Encoder", Mock(side_effect=AssertionError("encoded")))

    async def region(cdp, asked):
        start = tab.page
        tab.page, tab.reports = (start[0], start[1] - 40), tab.reports + 1
        tab.page, tab.reports = start, tab.reports + 1
        return encoder.Region(0, 246, 1280, 800, start)

    monkeypatch.setattr(hub.source, "locate", region)
    asyncio.run(hub._place_now())
    assert hub.source.region == shown_region and hub.source.encoder is encoding and not encoding.stopped
    assert refused == [] and hub.unplaced_since is None


def _following(monkeypatch) -> tuple[video._Hub, video._Viewer]:
    """A hub that has looked at the browser, showing Bing in tab "B", whose
    places on the screen are not taken."""
    viewer = video._Viewer(_Writer())
    hub, _ = _hub(viewer)
    monkeypatch.setattr(hub, "_spawn", lambda work: work.close())
    hub.looked = True
    hub.tabs["B"] = video.Tab("B", "https://www.bing.com/search?q=x", visible=True, page=(1280, 800), order=1, reports=1)
    hub.order = 1
    hub._reshow()
    viewer.writer.written.clear()
    return hub, viewer


def _told_tabs(viewer: video._Viewer) -> list[list[dict]]:
    texts = [json.loads(payload) for opcode, payload in map(_message, viewer.writer.written) if opcode == TEXT]
    return [message["tabs"] for message in texts if message["type"] == "tabs"]


def _active(tabs: list[dict]) -> dict | None:
    return next((tab for tab in tabs if tab["active"]), None)


def _report(hub: video._Hub, target: str, state: str) -> None:
    hub.sessions[f"s-{target}"] = target
    hub._event("Runtime.bindingCalled", {"name": video._BINDING, "payload": json.dumps([state, 1280, 800])}, f"s-{target}")


def test_a_tab_a_click_opens_is_shown_loading_before_its_page_commits(monkeypatch):
    """Chrome hides the tab it showed at once, but the new one reports only once
    a far site answers: until then the view names it, on no page yet."""
    hub, viewer = _following(monkeypatch)
    hub._event("Target.targetCreated", {"targetInfo": {"targetId": "N", "type": "page", "url": ""}}, None)
    # Its opener's address, or a redirect's, is not the page it is going to.
    hub._event("Target.targetInfoChanged", {"targetInfo": {"targetId": "N", "type": "page", "url": "https://www.bing.com/ck/a"}}, None)
    _report(hub, "B", "hidden")
    assert hub.shown == "N"
    assert _active(_told_tabs(viewer)[-1]) == {"targetId": "N", "url": "", "title": "", "active": True, "loading": True}
    hub._event("Target.targetInfoChanged", {"targetInfo": {"targetId": "N", "type": "page", "url": "https://www.rednote.com/"}}, None)
    _report(hub, "N", "visible")
    assert _active(_told_tabs(viewer)[-1]) == {
        "targetId": "N", "url": "https://www.rednote.com/", "title": "", "active": True, "loading": False,
    }


def test_the_tabs_keep_their_places_as_the_person_switches_between_them(monkeypatch):
    """Listed in the order shown, the tab under the person's pointer would
    change at every switch."""
    hub, viewer = _following(monkeypatch)
    hub._event("Target.targetCreated", {"targetInfo": {"targetId": "N", "type": "page", "url": ""}}, None)
    for shown, hidden in (("N", "B"), ("B", "N"), ("N", "B")):
        _report(hub, hidden, "hidden")
        _report(hub, shown, "visible")
        assert hub.shown == shown
        assert [tab["targetId"] for tab in _told_tabs(viewer)[-1]] == ["B", "N"]


def test_a_tab_out_of_sight_that_names_itself_anew_is_told(monkeypatch):
    """Every tab's title is in the row of tabs, so a page behind the one shown
    that retitles itself after it loads (a count of unread mail) is told too."""
    hub, viewer = _following(monkeypatch)
    hub._event("Target.targetCreated", {"targetInfo": {"targetId": "N", "type": "page", "url": "https://n.example/"}}, None)
    _report(hub, "N", "hidden")
    hub._event("Target.targetInfoChanged", {"targetInfo": {"targetId": "N", "type": "page", "url": "https://n.example/", "title": "Inbox (3)"}}, None)
    assert [tab["title"] for tab in _told_tabs(viewer)[-1] if tab["targetId"] == "N"] == ["Inbox (3)"]


def test_a_tab_opened_behind_the_one_shown_is_not_shown(monkeypatch):
    """A ctrl-click: the tab shown never hides."""
    hub, viewer = _following(monkeypatch)
    hub._event("Target.targetCreated", {"targetInfo": {"targetId": "N", "type": "page", "url": ""}}, None)
    assert hub.shown == "B" and _told_tabs(viewer) == []


def test_tabs_open_when_the_hub_starts_are_not_new_ones_loading(monkeypatch):
    """Each is announced as if it opened, and has its page already: a view that
    comes up would flash a blank address and a load on it."""
    hub, _ = _hub()
    monkeypatch.setattr(hub, "_spawn", lambda work: work.close())
    hub._event("Target.targetCreated", {"targetInfo": {"targetId": "A", "type": "page", "url": "https://a.example/"}}, None)
    assert hub._front() is None and hub._tabs_message()["tabs"][0]["loading"] is False


def test_a_new_tab_that_cannot_be_attached_is_not_shown(monkeypatch):
    hub, _ = _following(monkeypatch)

    async def failing(*args, **kwargs):
        raise CdpError("No target with given id found")

    hub.cdp = SimpleNamespace(call=failing)  # type: ignore[assignment]
    hub._event("Target.targetCreated", {"targetInfo": {"targetId": "N", "type": "page", "url": ""}}, None)
    asyncio.run(hub._attach(hub.tabs["N"]))
    _report(hub, "B", "hidden")
    assert hub.shown is None


def test_a_new_tab_whose_page_has_not_committed_stays_opening_past_the_call_s_wait(monkeypatch):
    """Page.enable waits for the commit; the commit arms the tab later."""
    hub, _ = _following(monkeypatch)

    async def call(method, params=None, session=None, timeout=None):
        if method == "Target.attachToTarget":
            return {"sessionId": "s-N"}
        raise CdpError(f"{method} did not answer")

    hub.cdp = SimpleNamespace(call=call)  # type: ignore[assignment]
    hub._event("Target.targetCreated", {"targetInfo": {"targetId": "N", "type": "page", "url": ""}}, None)
    asyncio.run(hub._attach(hub.tabs["N"]))
    _report(hub, "B", "hidden")
    assert hub.shown == "N"


def test_a_new_tab_that_never_commits_stops_opening(monkeypatch):
    """A link to a download leaves its tab on no page for good: it is shown,
    spinning, only for as long as a far site would take."""
    hub, _ = _following(monkeypatch)
    monkeypatch.setattr(video, "_OPENING_MAX_S", 0)
    hub._event("Target.targetCreated", {"targetInfo": {"targetId": "N", "type": "page", "url": ""}}, None)
    _report(hub, "B", "hidden")
    assert hub.shown == "N"
    asyncio.run(hub._give_up_opening(hub.tabs["N"]))
    assert hub.shown is None and not hub.tabs["N"].opening


def test_the_shown_tab_loads_as_its_main_frame_does(monkeypatch):
    """A link followed in the same tab leaves the last picture up until the next
    page draws; a frame inside it loading is not the page loading."""
    hub, viewer = _following(monkeypatch)
    hub.sessions["s-B"] = "B"
    hub._event("Page.frameStartedLoading", {"frameId": "B"}, "s-B")
    assert _active(_told_tabs(viewer)[-1])["loading"] is True
    hub._event("Page.frameStoppedLoading", {"frameId": "B"}, "s-B")
    hub._event("Page.frameStartedLoading", {"frameId": "an-iframe"}, "s-B")
    assert [_active(tabs)["loading"] for tabs in _told_tabs(viewer)] == [True, False]


def test_a_new_tab_is_placed_where_the_shown_one_was_at_its_size(monkeypatch):
    """The same window: the encoding goes on, rather than the view going to the
    frames for a tab that has no size of its own yet."""
    monkeypatch.setattr(screen, "current", lambda: screen.Screen(":7", 1, 3200, 2400))
    region = encoder.Region(0, 143, 1280, 800, (1280, 800))
    source = _source()
    source.region = region
    cdp = _Cdp({"left": 0, "top": 0, "width": 1280, "height": 943})
    assert asyncio.run(source.locate(cdp, video.Tab("N", opening=True))) == region  # type: ignore[arg-type]
    assert asyncio.run(source.locate(cdp, video.Tab("N"))) is None  # type: ignore[arg-type]


# -- a browser the desktop app hosts -----------------------------------------------


def _app_hub(*viewers: video._Viewer) -> video._Hub:
    """A hub of the app's browser, with two tabs that both report themselves
    visible, as every tab of the app's paints."""
    hub = video._Hub(_IN_APP, cdp=Mock(close=AsyncMock()))
    hub.tabs["A"] = video.Tab("A", "https://a.example/", "A", session="sA", visible=True, page=(1280, 800))
    hub.tabs["B"] = video.Tab("B", "https://b.example/", "B", session="sB", visible=True, page=(1280, 800), order=2)
    hub.viewers.update(viewers)
    return hub


def _app_says(hub: video._Hub, message: dict) -> None:
    """A text message of the app's, as its feed reads it off the gate."""
    assert hub.source._heard(json.dumps(message).encode())  # type: ignore[attr-defined]


def test_the_tab_shown_is_the_one_the_app_captures():
    """Not the one shown last: every tab of the app's reports itself visible,
    parked or not."""
    viewer = video._Viewer(_Writer())

    async def run() -> video._Hub:
        hub = _app_hub(viewer)
        _app_says(hub, {"type": "front", "targetId": "A"})
        return hub

    hub = asyncio.run(run())
    assert hub.shown == "A"
    assert [(tab["targetId"], tab["active"]) for tab in _told_tabs(viewer)[-1]] == [("A", True), ("B", False)]


def test_the_app_s_encodings_are_announced_as_it_made_them():
    """A new encoding, a resize say, starts its viewers again from its own keyframe."""
    viewer = video._Viewer(_Writer())
    first = {"type": "video", "codec": "avc1.420032", "width": 2560, "height": 1600, "pageWidth": 1280, "pageHeight": 800}
    second = {**first, "width": 2000, "height": 1400, "pageWidth": 1000, "pageHeight": 700}

    async def run() -> None:
        hub = _app_hub(viewer)
        _app_says(hub, first)
        hub._unit(True, _unit(True, _SPS))
        hub._unit(False, _unit(False))
        _app_says(hub, second)
        hub._unit(False, _unit(False))
        hub._unit(True, _unit(True, _SPS))

    asyncio.run(run())
    assert [message for message in _texts(viewer) if message["type"] == "video"] == [first, second]
    assert [unit[0] for unit in _units(viewer)] == [protocol.VIDEO_KEY, 0, protocol.VIDEO_KEY]


def test_a_viewer_s_input_goes_to_the_tab_the_app_shows_over_devtools():
    """No screen to click on: a click goes as the engine's stream sends it,
    to the tab the video shows."""
    viewer = video._Viewer(_Writer())

    async def run() -> video._Hub:
        hub = _app_hub(viewer)
        _app_says(hub, {"type": "front", "targetId": "B"})
        hub.heard(viewer, _mouse("mousePressed", 200, 150, button="left", clickCount=1))
        return hub

    hub = asyncio.run(run())
    hub.cdp.send.assert_called_once()  # type: ignore[union-attr]
    (method, params), kwargs = hub.cdp.send.call_args  # type: ignore[union-attr]
    assert method == "Input.dispatchMouseEvent" and (params["x"], params["y"], params["type"]) == (200, 150, "mousePressed")
    assert kwargs == {"session": "sB"}


def test_a_keyframe_a_viewer_asks_for_is_asked_of_the_app():
    viewer = video._Viewer(_Writer())
    hub = _app_hub(viewer)
    hub.source.want_key = Mock()  # type: ignore[method-assign]
    hub.heard(viewer, b'{"type":"keyframe"}')
    hub.source.want_key.assert_called_once()


def test_the_app_s_capture_ends_with_the_last_viewer():
    viewer = video._Viewer(_Writer())

    async def run() -> video._Hub:
        hub = _app_hub(viewer)
        hub.left(viewer)
        await asyncio.sleep(0)
        return hub

    assert asyncio.run(run()).source._stopped  # type: ignore[attr-defined]


def test_viewers_go_to_the_frames_when_the_app_cannot_send_the_tab():
    viewer = video._Viewer(_Writer())

    async def run() -> video._Hub:
        hub = _app_hub(viewer)
        assert hub.source._heard(b'{"type":"unavailable"}') is False  # type: ignore[attr-defined]
        hub.source._on_failed()  # type: ignore[attr-defined]
        await asyncio.sleep(0)
        return hub

    hub = asyncio.run(run())
    assert {"type": "unavailable"} in _texts(viewer)
    assert hub.source._stopped  # type: ignore[attr-defined]


def test_viewers_go_to_the_frames_when_the_app_shows_no_tab_for_long(monkeypatch):
    viewer = video._Viewer(_Writer())
    clock = [100.0]
    monkeypatch.setattr(video, "time", SimpleNamespace(monotonic=lambda: clock[0]))

    async def run() -> None:
        hub = _app_hub(viewer)
        _app_says(hub, {"type": "front", "targetId": None})
        await hub._place_now()
        clock[0] += video._UNPLACED_S - 0.1
        await hub._place_now()
        assert {"type": "unavailable"} not in _texts(viewer)
        clock[0] += 0.1
        await hub._place_now()

    asyncio.run(run())
    assert {"type": "unavailable"} in _texts(viewer)


def test_a_tab_the_app_names_before_devtools_tells_of_it_is_shown_once_it_does():
    viewer = video._Viewer(_Writer())

    async def run() -> video._Hub:
        hub = _app_hub(viewer)
        hub.looked = True
        _app_says(hub, {"type": "front", "targetId": "C"})
        assert hub.shown is None
        hub._event("Target.targetCreated", {"targetInfo": {"targetId": "C", "type": "page", "url": "about:blank"}}, None)
        return hub

    assert asyncio.run(run()).shown == "C"


def test_a_tab_of_the_app_s_stops_opening_once_its_page_commits():
    """The app says which tab shows, so no world listens in its pages: its
    commit answers Page.enable, or comes as a navigation."""
    calls: list[str] = []

    async def call(method, params=None, session=None, timeout=None):
        calls.append(method)
        return {"sessionId": "sN"} if method == "Target.attachToTarget" else {}

    async def run() -> video._Hub:
        hub = _app_hub()
        spawned = []
        hub._spawn = spawned.append  # type: ignore[method-assign]
        hub.cdp = SimpleNamespace(call=call)  # type: ignore[assignment]
        hub.looked = True
        hub._event("Target.targetCreated", {"targetInfo": {"targetId": "N", "type": "page", "url": ""}}, None)
        assert hub.tabs["N"].opening
        await hub._attach(hub.tabs["N"])
        assert not hub.tabs["N"].opening
        hub.tabs["N"].opening = True
        hub._event("Page.frameNavigated", {"frame": {"id": "N"}}, "sN")
        for work in spawned:
            work.close()
        return hub

    hub = asyncio.run(run())
    assert not hub.tabs["N"].opening
    assert calls == ["Target.attachToTarget", "Page.enable"]


def test_a_hub_follows_no_browser_started_on_another_screen_since_its_launch_was_read(monkeypatch):
    """Its DevTools would be the new browser's, and its screen the old one's:
    clicks on a screen no page is drawn on, keys reaching the page."""
    started = [_ON_SCREEN]

    def devtools_address(seen):
        # The new browser starts as its DevTools address is read.
        started[0] = dataclasses.replace(_ON_SCREEN, display=":8")
        return "ws://127.0.0.1:9222/devtools/browser/x"

    monkeypatch.setattr(video.care, "look", lambda: object())
    monkeypatch.setattr(video.tabs, "devtools_address", devtools_address)
    monkeypatch.setattr(video.launch, "current", lambda: started[0])
    connect = Mock(side_effect=AssertionError("connected"))
    monkeypatch.setattr(video.Cdp, "connect", connect)
    assert asyncio.run(video._Hub(_ON_SCREEN)._start(_in(60))) is False
    connect.assert_not_called()


def test_a_hub_is_kept_for_a_launch_that_reads_the_same_screen(monkeypatch):
    """A launch record changes with what the browser does, as its user agent;
    only its screen and stream change what is read off it."""
    hub = video._Hub(_ON_SCREEN)
    assert hub._reads(dataclasses.replace(_ON_SCREEN, user_agent="Mozilla/5.0 other"))
    assert not hub._reads(dataclasses.replace(_ON_SCREEN, display=":8"))
    assert not hub._reads(dataclasses.replace(_ON_SCREEN, quality="retina"))


def test_the_pointer_s_connection_blocks_up_to_a_timeout(monkeypatch):
    """What lets a request wait for a busy server, below."""
    from harness.core.sandbox.browser_runtime import xclient, xinput

    made = []

    class _Socket:
        def __init__(self, *args) -> None:
            self.timeout: float | None = 0.0
            made.append(self)

        def settimeout(self, timeout) -> None:
            self.timeout = timeout

        def setblocking(self, flag) -> None:
            self.timeout = None if flag else 0.0

        def connect(self, address) -> None:
            pass

    monkeypatch.setattr(xclient.socket, "socket", _Socket)
    monkeypatch.setattr(xinput.Pointer, "_setup", lambda self, cookie: 0x1234)
    monkeypatch.setattr(xinput.Pointer, "_extension", lambda self, name: (140, 0))
    monkeypatch.setattr(xclient.screen, "cookie", lambda: b"\0" * 16)
    xinput.Pointer(":7")
    assert [sock.timeout for sock in made] == [2.0]


def test_the_pointer_waits_for_a_busy_server_rather_than_give_up():
    """Its requests block up to the socket's timeout; only a closed connection ends it."""
    import socket as socket_module

    from harness.core.sandbox.browser_runtime import xinput

    ours, server = socket_module.socketpair()
    pointer = object.__new__(xinput.Pointer)
    pointer._sock, pointer._opcode, pointer._root = ours, 140, 0x1234
    ours.setblocking(False)
    filled = 0
    try:
        while True:
            filled += ours.send(b"\0" * 4096)
    except BlockingIOError:
        pass
    ours.settimeout(2.0)
    server.sendall(b"\0" * 32)  # an error the server sent, drained unread
    read: list[bytes] = []
    # The server reads only after the request has had to wait for room.
    reader = threading.Timer(0.3, lambda: read.append(_received(server, filled + 36)))
    reader.start()
    pointer.move(1, 2)
    reader.join()
    assert len(read[0]) == filled + 36
    server.close()
    with pytest.raises(xinput.XInputError):
        pointer.move(1, 2)
    ours.close()


# -- framing a viewer cannot bend ------------------------------------------------------


class _Pongs:
    def __init__(self) -> None:
        self.written: list[bytes] = []
        self.drains = 0

    def write(self, data: bytes) -> None:
        self.written.append(data)

    async def drain(self) -> None:
        self.drains += 1


def _read(raw: bytes, *, limit: int = 1 << 20) -> tuple[tuple[int, bytes] | Exception, _Pongs]:
    """What the server end makes of *raw* from a viewer: a message, or the error."""
    from harness.core.sandbox.browser_runtime import websocket

    async def read():
        reader = asyncio.StreamReader()
        reader.feed_data(raw)
        reader.feed_eof()
        try:
            return await websocket.read_message(reader, pongs, limit=limit, mask=False)  # type: ignore[arg-type]
        except websocket.Closed as e:
            return e

    pongs = _Pongs()
    return asyncio.run(read()), pongs


def _viewer_frame(first: int, payload: bytes, *, masked: bool = True) -> bytes:
    key = b"\x01\x02\x03\x04"
    body = bytes(b ^ key[i % 4] for i, b in enumerate(payload)) if masked else payload
    return bytes([first, (0x80 if masked else 0) | len(payload)]) + (key if masked else b"") + body


def test_a_viewer_s_fragments_join_into_one_message():
    got, _ = _read(_viewer_frame(TEXT, b"ab") + _viewer_frame(0x0, b"") + _viewer_frame(0x80, b"c"))
    assert got == (TEXT, b"abc")


@pytest.mark.parametrize(
    "raw",
    [
        # Unmasked, from a viewer.
        _viewer_frame(0x80 | TEXT, b"x", masked=False),
        # A reserved bit, and an opcode RFC 6455 leaves undefined.
        _viewer_frame(0x80 | 0x40 | TEXT, b"x"),
        _viewer_frame(0x80 | 0x3, b"x"),
        # A message started inside another.
        _viewer_frame(TEXT, b"a") + _viewer_frame(0x80 | TEXT, b"b"),
        # A continuation of nothing.
        _viewer_frame(0x80, b"a"),
    ],
)
def test_a_frame_a_parser_could_read_two_ways_breaks_the_connection(raw):
    from harness.core.sandbox.browser_runtime import websocket

    got, _ = _read(raw)
    assert isinstance(got, websocket.Closed)


def test_a_control_frame_in_pieces_breaks_the_connection_unanswered():
    """A ping not marked final, followed by a message read whole: a parser that
    took the ping would answer it and go on to the message."""
    from harness.core.sandbox.browser_runtime import websocket

    got, pongs = _read(_viewer_frame(0x9, b"x") + _viewer_frame(0x80 | TEXT, b"y"))
    assert isinstance(got, websocket.Closed) and str(got) == "malformed control frame"
    assert pongs.written == []


def test_a_control_frame_longer_than_125_bytes_breaks_the_connection_unanswered():
    """Followed by a message read whole, so the end of the bytes cannot pass for the refusal."""
    from harness.core.sandbox.browser_runtime import websocket

    ping = bytes([0x80 | 0x9, 0x80 | 126]) + struct.pack("!H", 126) + b"\0" * 4 + b"\0" * 126
    got, pongs = _read(ping + _viewer_frame(0x80 | TEXT, b"y"))
    assert isinstance(got, websocket.Closed) and str(got) == "malformed control frame"
    assert pongs.written == []


def test_a_message_of_endless_empty_fragments_breaks_the_connection():
    """Empty fragments add nothing to its size, but each is kept."""
    from harness.core.sandbox.browser_runtime import websocket

    raw = _viewer_frame(TEXT, b"") + _viewer_frame(0x0, b"") * (websocket._MAX_FRAGMENTS + 1)
    got, _ = _read(raw, limit=1)
    assert isinstance(got, websocket.Closed) and str(got) == "message too large"


def test_a_ping_is_answered_and_waits_for_the_answer_to_go():
    """A viewer that pings and never reads waits on its link, not in memory."""
    got, pongs = _read(_viewer_frame(0x80 | 0x9, b"hi") + _viewer_frame(0x80 | TEXT, b"x"))
    assert got == (TEXT, b"x")
    assert pongs.written == [bytes([0x80 | 0xA, 2]) + b"hi"] and pongs.drains == 1
