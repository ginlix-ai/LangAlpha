"""The engine's stream let a few frames ahead of the viewer's acks: how many the
window lets out on a fast link and a slow one, and what the relay carries
between a viewer and the engine. No engine or browser is needed."""

from __future__ import annotations

import asyncio
import json
import socket
import statistics

import pytest

from harness.core.sandbox.browser_runtime import pacing, protocol, relay
from harness.core.sandbox.browser_runtime.websocket import TEXT, Closed, frame, read_message


class _Clock:
    def __init__(self) -> None:
        self._now = 0.0

    @property
    def now(self) -> float:
        return self._now

    @now.setter
    def now(self, now: float) -> None:
        assert now >= self._now, "simulated time went backward"
        self._now = now

    def __call__(self) -> float:
        return self._now


class _Writer:
    """What one side was sent: each message's seq, and when."""

    def __init__(self, clock: _Clock) -> None:
        self.clock = clock
        self.sent: list[tuple[float, int]] = []

    def write(self, raw: bytes) -> None:
        # Small test messages: one byte of opcode, one of length (masked or not).
        length = raw[1] & 0x7F
        assert length < 126
        payload = raw[-length:]
        if raw[1] & 0x80:
            payload = _unmask(payload, raw[2:6])
        self.sent.append((self.clock.now, json.loads(payload)["seq"]))


def _unmask(payload: bytes, key: bytes) -> bytes:
    return bytes(b ^ key[i % 4] for i, b in enumerate(payload))


@pytest.fixture
def clock(monkeypatch):
    clock = _Clock()
    monkeypatch.setattr(pacing.time, "monotonic", clock)
    return clock


def _window(clock: _Clock) -> tuple[pacing._Window, _Writer, _Writer]:
    viewer, engine = _Writer(clock), _Writer(clock)
    return pacing._Window(viewer, engine), viewer, engine


def _frame(seq: int) -> bytes:
    return json.dumps({"type": "frame", "seq": seq}).encode()


def _watch(clock: _Clock, *, fps: float, seconds: float, latency: float, per_frame: float = 0.0):
    """Chrome drawing *fps* frames a second for *seconds*, each sent once the
    engine is acked for the one before, to a viewer behind a link that takes
    *per_frame* to carry one, one after another, and *latency* more each way
    round. Returns the window, each frame's (sent, acked) times and the most
    frames that were ever out at once."""
    window, viewer, engine = _window(clock)
    seen = 0
    due: list[tuple[float, int]] = []
    link_free = 0.0
    drawn = 0.0
    # The engine sends a frame only once acked for the one before.
    waiting = False
    times: dict[int, list[float]] = {}
    seq = 0
    peak = 0
    while True:
        next_ack = min(due)[0] if due else float("inf")
        next_draw = drawn if not waiting else float("inf")
        # A frame drawn while the engine waited on an ack goes when the ack
        # comes, not back at the time it was drawn.
        clock.now = max(clock.now, min(next_ack, next_draw))
        if clock.now > seconds:
            break
        if next_ack <= next_draw:
            _, acked = min(due)
            due.remove(min(due))
            times[acked].append(clock.now)
            window.acked(acked)
        else:
            seq += 1
            waiting = True
            window.framed(seq, _frame(seq))
            drawn = clock.now + 1 / fps
        for when, shown in viewer.sent[seen:]:
            link_free = max(link_free, when) + per_frame
            due.append((link_free + latency, shown))
            times[shown] = [when]
        seen = len(viewer.sent)
        peak = max(peak, len(window._out))
        if engine.sent and engine.sent[-1][1] == seq:
            waiting = False
    return window, [t for t in times.values() if len(t) == 2], peak


# -- the window ---------------------------------------------------------------


@pytest.mark.parametrize(
    ("query", "paced"),
    [("pacing=ack&maxFps=30", True), ("maxFps=30", False), ("pacing=ackx", False), ("", False)],
)
def test_a_viewer_asks_for_pacing_in_the_stream_s_query(query, paced):
    target = f"{protocol.PATH_PREFIX}tok?{query}" if query else f"{protocol.PATH_PREFIX}tok"
    head = f"GET {target} HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\n\r\n".encode()
    asked, _ = relay.read_upgrade(head, "tok")
    assert asked is not None and asked.paced is paced


def test_the_first_frame_goes_alone_and_the_next_waits_for_its_ack(clock):
    window, viewer, engine = _window(clock)
    window.framed(1, _frame(1))
    window.framed(2, _frame(2))
    # Sent on, and the engine acked for it, so it draws the next.
    assert [seq for _, seq in viewer.sent] == [1]
    assert [seq for _, seq in engine.sent] == [1]
    clock.now = 0.1
    window.acked(1)
    # The frame held back goes once there is room, and only then is the
    # engine acked for it.
    assert [seq for _, seq in viewer.sent] == [1, 2]
    assert [seq for _, seq in engine.sent] == [1, 2]


def test_an_ack_settles_every_frame_before_it(clock):
    window, viewer, _ = _window(clock)
    clock.now = 0.0
    window.framed(1, _frame(1))
    clock.now = 0.05
    window.acked(1)
    # A window grown on a link that carries three a round trip.
    window._size = 3
    window.framed(2, _frame(2))
    window.framed(3, _frame(3))
    assert [seq for _, seq in viewer.sent] == [1, 2, 3]
    # The ack for 2 was lost: the one for 3 frees both. It comes in the same
    # tick of the clock as they went, as it can over loopback.
    window.acked(3)
    assert not window._out


def test_a_held_frame_replaced_by_a_newer_one_is_acked_to_the_engine(clock):
    """The engine waits on each frame's ack, and the viewer never sees this one."""
    window, viewer, engine = _window(clock)
    window.framed(1, _frame(1))
    window.framed(2, _frame(2))
    window.framed(3, _frame(3))
    assert [seq for _, seq in engine.sent] == [1, 2]
    clock.now = 0.1
    window.acked(1)
    assert [seq for _, seq in viewer.sent] == [1, 3]
    assert [seq for _, seq in engine.sent] == [1, 2, 3]


def test_a_screencast_numbered_from_the_start_again_starts_a_new_window(clock):
    """Frames still out from the last one would never be acked, and hold every
    new frame back."""
    window, viewer, _ = _window(clock)
    window.framed(7, _frame(7))
    window.framed(1, _frame(1))
    assert [seq for _, seq in viewer.sent] == [7, 1]
    clock.now = 0.1
    window.acked(1)
    window.framed(2, _frame(2))
    assert [seq for _, seq in viewer.sent] == [7, 1, 2]


def test_frames_far_away_on_a_fast_link_all_reach_the_viewer(clock):
    # 100 ms away, one frame at a time shows ten a second. Let ahead, every
    # frame Chrome draws gets there.
    _, trips, _ = _watch(clock, fps=30, seconds=6, latency=0.1)
    late = [sent for sent, _ in trips if sent > 1]
    assert len(late) / 5 > 27
    assert statistics.median(acked - sent for sent, acked in trips if sent > 1) < 0.12


def test_a_slow_link_is_not_filled_past_what_it_carries(clock):
    # A link that carries ten frames a second: more in flight only waits in it.
    window, trips, _ = _watch(clock, fps=30, seconds=8, latency=0.05, per_frame=0.1)
    late = [(sent, acked) for sent, acked in trips if sent > 2]
    assert 8 <= len(late) / 6 <= 10.5
    # A full window of eight would keep each frame most of a second in the link.
    assert statistics.median(acked - sent for sent, acked in late) < 0.4
    assert window.size(clock.now) <= 3


def test_a_page_drawn_slower_than_the_link_carries_needs_no_more_room(clock):
    # Five frames a second, each acked within a tenth: none waits for room.
    window, trips, peak = _watch(clock, fps=5, seconds=6, latency=0.1)
    assert peak == 1
    assert window._size == 1
    assert len([sent for sent, _ in trips if sent > 1]) / 5 >= 4.5


def test_with_no_frame_alone_lately_one_goes_alone_to_time_the_link(clock):
    window, _, _ = _watch(clock, fps=30, seconds=3, latency=0.1)
    assert window.size(clock.now) > 1
    clock.now += pacing._ALONE_S + 1
    assert window.size(clock.now) == 1


def test_the_window_never_passes_its_most(clock):
    # Half a second away at 60 frames a second the link holds thirty, and the
    # window gets to its most within a few seconds.
    _, _, peak = _watch(clock, fps=60, seconds=5, latency=0.5)
    assert peak == pacing.MAX_WINDOW


# -- the relay ----------------------------------------------------------------


async def _pair() -> tuple[tuple[asyncio.StreamReader, asyncio.StreamWriter], ...]:
    near, far = socket.socketpair()
    return await asyncio.open_connection(sock=near), await asyncio.open_connection(sock=far)


async def _relayed(answer: bytes):
    (viewer_side, viewer), (engine_side, engine) = await _pair(), await _pair()
    task = asyncio.ensure_future(pacing.relay(*viewer_side, *engine_side))
    engine[1].write(answer)
    head = await asyncio.wait_for(viewer[0].readuntil(b"\r\n\r\n"), 2)
    return task, viewer, engine, head


async def _next(side, *, mask: bool) -> dict:
    opcode, data = await asyncio.wait_for(read_message(*side, limit=1 << 20, mask=mask), 2)
    assert opcode == TEXT
    return json.loads(data)


def _send(side, message: dict, *, mask: bool) -> None:
    side[1].write(frame(TEXT, json.dumps(message).encode(), mask=mask))


@pytest.mark.asyncio
async def test_the_relay_paces_frames_and_carries_everything_else():
    task, viewer, engine, head = await _relayed(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n")
    assert head.startswith(b"HTTP/1.1 101")

    _send(engine, {"type": "frame", "seq": 1, "data": "a"}, mask=False)
    _send(engine, {"type": "tabs", "tabs": []}, mask=False)
    assert (await _next(viewer, mask=True))["seq"] == 1
    # The engine is acked at once, by the bridge.
    assert await _next(engine, mask=False) == {"type": "ack", "seq": 1}
    assert (await _next(viewer, mask=True))["type"] == "tabs"

    _send(engine, {"type": "frame", "seq": 2, "data": "b"}, mask=False)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(read_message(*viewer, limit=1 << 20, mask=True), 0.2)
    # The viewer's ack ends at the bridge and lets the held frame go.
    _send(viewer, {"type": "ack", "seq": 1}, mask=True)
    assert (await _next(viewer, mask=True))["seq"] == 2
    assert await _next(engine, mask=False) == {"type": "ack", "seq": 2}

    # Input goes on to the engine as it came.
    click = {"type": "input_mouse", "eventType": "mousePressed", "x": 3, "y": 4}
    _send(viewer, click, mask=True)
    assert await _next(engine, mask=False) == click

    viewer[1].close()
    await asyncio.wait_for(task, 2)
    with pytest.raises(Closed):
        await _next(engine, mask=False)


@pytest.mark.asyncio
async def test_an_engine_that_refuses_the_upgrade_is_answered_and_closed():
    task, viewer, _, head = await _relayed(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
    await asyncio.wait_for(task, 2)
    assert head.startswith(b"HTTP/1.1 403")
    assert await asyncio.wait_for(viewer[0].read(), 2) == b""


@pytest.mark.asyncio
async def test_an_engine_that_never_answers_the_upgrade_is_closed_with_the_viewer(monkeypatch):
    """Nothing reads the viewer while the relay waits on the engine, so without a
    deadline both sockets would outlast a viewer that gave up."""
    monkeypatch.setattr(pacing, "_UPGRADE_S", 0.1)
    (viewer_side, viewer), (engine_side, engine) = await _pair(), await _pair()
    task = asyncio.ensure_future(pacing.relay(*viewer_side, *engine_side))
    await asyncio.wait_for(task, 2)
    assert await asyncio.wait_for(viewer[0].read(), 2) == b""
    assert await asyncio.wait_for(engine[0].read(), 2) == b""


def test_the_engine_s_tab_list_carries_the_tabs_closed_for_room():
    """So a viewer on the frames hears of them as one on the video does."""
    said = lambda: {"closedForRoom": 2}  # noqa: E731
    tabs_message = json.dumps({"type": "tabs", "tabs": [{"targetId": "A", "active": True}]}).encode()
    assert json.loads(pacing._with(tabs_message, said)) == {
        "type": "tabs", "tabs": [{"targetId": "A", "active": True}], "closedForRoom": 2,
    }
    # Anything else goes as the engine sent it.
    for other in (b'{"type":"status","tabs":"x"}', b'{"type":"tabs"', b'["tabs"]', b'{"type":"url"}'):
        assert pacing._with(other, said) == other
