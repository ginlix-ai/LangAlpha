"""The engine's stream with a few frames let ahead of the viewer's acks.

Paced by acks, the engine sends a frame only once the viewer acks the one
before, so a viewer a long way off sees one frame a round trip, however fast
its link: a few a second from across an ocean. Unpaced, it sends every frame
Chrome draws, which fills the buffers of every hop on a slow link and shows the
viewer what happened seconds ago. Here the bridge, beside the engine, acks it at
once while fewer frames than the window wait on the viewer's acks, and holds the
next one back, unacked, until the viewer acks one, so the engine draws no frame
no one will see.

The window moves a frame a round trip, as TCP Vegas moves its own: the
quickest round trip in the last one, against the quickest with nothing ahead,
says how many frames sit in the link's buffers. With none it grows, if a frame
had to wait for room; with more than one it shrinks, since there they only show
the viewer an older page. Only a frame sent alone times the link with nothing
ahead, so where none went alone lately the next one does. The viewer is
unchanged, acking each frame it shows.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections import deque
from collections.abc import Callable

from .websocket import BINARY, TEXT, Closed, frame, read_message

# Frames on their way to the viewer, not yet acked: the most a round trip
# carries, whatever the link.
MAX_WINDOW = 8
# How long a round trip with nothing ahead is trusted: a link's path changes.
_ALONE_S = 5.0
# Frames waiting in the link's buffers below which the window grows and above
# which it shrinks.
_GROW_BELOW = 0.4
_SHRINK_ABOVE = 1.0
_ENGINE_LIMIT = 64 * 1024 * 1024
# How long the engine has to answer the upgrade. Nothing reads the viewer
# meanwhile, so an engine that never answers would hold both sockets open long
# after the viewer gave up.
_UPGRADE_S = 5.0
_VIEWER_LIMIT = 1024 * 1024


class _Window:
    def __init__(self, viewer: asyncio.StreamWriter, engine: asyncio.StreamWriter) -> None:
        self._viewer = viewer
        self._engine = engine
        self._reset()

    def _reset(self) -> None:
        # Frames sent and not acked: their seq, when they went, and whether
        # they went alone, the only ones whose round trip waited behind none.
        self._out: deque[tuple[int, float, bool]] = deque()
        # The frame held back while the window is full: its seq and message.
        self._held: tuple[int, bytes] | None = None
        self._size = 1
        # Round trips of frames sent alone lately, and when each was acked.
        self._alone: deque[tuple[float, float]] = deque()
        # This round trip: it ends with the ack for the frame last sent when it
        # began, and keeps its quickest round trip and whether one waited.
        self._last_sent = 0
        self._ends_at = 0
        self._quickest = float("inf")
        self._waited = False

    def size(self, now: float) -> int:
        """How many frames may be out at once."""
        while self._alone and self._alone[0][0] < now - _ALONE_S:
            self._alone.popleft()
        # None alone lately: one goes alone to time the link again.
        return self._size if self._alone else 1

    def framed(self, seq: int, data: bytes) -> None:
        now = time.monotonic()
        if seq <= self._last_sent:
            # The engine numbers a new screencast from the start again, whose
            # acks would never reach the frames still out from the last.
            self._reset()
        if len(self._out) < self.size(now):
            self._send(seq, data, now)
            return
        if self._held is not None:
            # A newer frame replaces it, and the engine, which waits on each
            # frame's ack, is told this one was seen.
            self._engine.write(frame(TEXT, _ack(self._held[0]), mask=True))
        self._held = (seq, data)
        self._waited = True

    def acked(self, seq: int) -> None:
        now = time.monotonic()
        # Every frame up to it: one acked after another was lost.
        while self._out and self._out[0][0] <= seq:
            _, sent, alone = self._out.popleft()
            self._quickest = min(self._quickest, now - sent)
            if alone:
                self._alone.append((now, now - sent))
        if seq >= self._ends_at:
            self._resize()
        if self._held is not None and len(self._out) < self.size(now):
            held, self._held = self._held, None
            self._send(*held, now)

    def _resize(self) -> None:
        if self._alone and self._quickest < float("inf"):
            unqueued = min(rtt for _, rtt in self._alone)
            # A round trip inside one tick of the clock queued nothing.
            queued = self._size * (self._quickest - unqueued) / self._quickest if self._quickest else 0.0
            if queued > _SHRINK_ABOVE:
                self._size = max(1, self._size - 1)
            elif queued < _GROW_BELOW and self._waited:
                self._size = min(MAX_WINDOW, self._size + 1)
        self._ends_at = self._last_sent
        self._quickest = float("inf")
        self._waited = False

    def _send(self, seq: int, data: bytes, now: float) -> None:
        self._out.append((seq, now, not self._out))
        self._last_sent = seq
        self._viewer.write(frame(TEXT, data, mask=False))
        self._engine.write(frame(TEXT, _ack(seq), mask=True))


def _with(data: bytes, tabs_said: Callable[[], dict[str, object]]) -> bytes:
    """*data* with what *tabs_said* adds, where it is the engine's list of tabs."""
    if b'"tabs"' not in data:
        return data
    try:
        message = json.loads(data)
    except ValueError:
        return data
    if not isinstance(message, dict) or message.get("type") != "tabs":
        return data
    return json.dumps({**message, **tabs_said()}).encode()


async def relay(
    viewer_reader: asyncio.StreamReader,
    viewer_writer: asyncio.StreamWriter,
    engine_reader: asyncio.StreamReader,
    engine_writer: asyncio.StreamWriter,
    tabs_said: Callable[[], dict[str, object]] | None = None,
) -> None:
    """Relay an upgrade already sent to the engine: its answer, then frames
    through the window and everything else as it comes, the engine's list of
    tabs with what *tabs_said* adds to it."""
    try:
        answer = await asyncio.wait_for(engine_reader.readuntil(b"\r\n\r\n"), _UPGRADE_S)
    except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, asyncio.TimeoutError, OSError):
        viewer_writer.close()
        engine_writer.close()
        return
    except asyncio.CancelledError:
        viewer_writer.close()
        engine_writer.close()
        raise
    viewer_writer.write(answer)
    if b" 101 " not in answer.split(b"\r\n", 1)[0]:
        viewer_writer.close()
        engine_writer.close()
        return
    window = _Window(viewer_writer, engine_writer)

    async def from_engine() -> None:
        while True:
            opcode, data = await read_message(engine_reader, engine_writer, limit=_ENGINE_LIMIT, mask=True)
            seq = _seq(data, "frame") if opcode == TEXT else None
            if seq is None:
                if tabs_said is not None and opcode == TEXT:
                    data = _with(data, tabs_said)
                viewer_writer.write(frame(opcode, data, mask=False))
            else:
                window.framed(seq, data)
            await viewer_writer.drain()

    async def from_viewer() -> None:
        while True:
            opcode, data = await read_message(viewer_reader, viewer_writer, limit=_VIEWER_LIMIT, mask=False)
            seq = _seq(data, "ack") if opcode == TEXT else None
            if seq is not None:
                window.acked(seq)
            elif opcode in (TEXT, BINARY):
                engine_writer.write(frame(opcode, data, mask=True))
            await engine_writer.drain()

    tasks = [asyncio.ensure_future(from_engine()), asyncio.ensure_future(from_viewer())]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in tasks:
            task.cancel()
        for task in tasks:
            try:
                await task
            except (asyncio.CancelledError, Closed, OSError):
                pass
        viewer_writer.close()
        engine_writer.close()


def _ack(seq: int) -> bytes:
    return json.dumps({"type": "ack", "seq": seq}).encode()


def _seq(data: bytes, kind: str) -> int | None:
    try:
        message = json.loads(data)
    except ValueError:
        return None
    if not isinstance(message, dict) or message.get("type") != kind:
        return None
    seq = message.get("seq")
    return seq if isinstance(seq, int) and not isinstance(seq, bool) else None
