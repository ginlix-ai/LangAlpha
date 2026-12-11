"""The desktop app's tab as video, which the app encodes itself.

Where the desktop app hosts the browser (``desktop_host``) there is no screen
of the runtime's to read and often no PyAV: the app captures the tab it shows
with Chromium's own tab capture and encodes it on the Mac's hardware encoder
(``desktop/src/browserHost/video.js``), at a tenth of a core where the JPEG
screencast takes most of one. Its gate serves that at its token's path with
``VIDEO_PATH`` added, for one consumer, and captures only while one is
connected. The feed is that consumer, and the video hub's source for such a
browser (``video.Source``): the app names the tab it captures, which is the
tab shown, since every tab of the app's paints and reports itself visible,
parked or not; and with no screen to click on, every input goes to that tab
over DevTools.

Text messages are ``front`` (the tab now captured, or null) as soon as it
changes, ``video`` (its codec, an encoding's size in pixels and the page's in
CSS pixels) before each encoding's first unit, and ``unavailable`` when the app
cannot encode the tab, as where the Mac has no hardware encoder. The units come
as the wire carries them (``protocol.VIDEO_HEADER``), and go on untouched.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
from collections.abc import Callable
from typing import TYPE_CHECKING

from .protocol import VIDEO_HEADER, VIDEO_KEY
from .websocket import BINARY, TEXT, Closed, dial, frame, read_message

if TYPE_CHECKING:
    from .cdp import Cdp
    from .video import Tab

_log = logging.getLogger(__name__)

#: Added to the gate's own address (``Launch.attach``).
VIDEO_PATH = "/video"
_DIAL_S = 5.0
# A unit of a large page's keyframe runs to a few hundred KB.
_MESSAGE_LIMIT = 16 * 1024 * 1024
# H.264's profile, constraints and level, as a decoder is configured with.
_CODEC = re.compile(r"avc1\.[0-9A-Fa-f]{6}")
_SIZES = ("width", "height", "pageWidth", "pageHeight")


def address(gate: str, kbps: int) -> str:
    """The video at the gate *gate*, at *kbps*."""
    return f"{gate}{VIDEO_PATH}?kbps={int(kbps)}"


class DesktopFeed:
    """The app's video of the tab it shows. Every callback runs on the event
    loop that started the feed, and none once it is stopped: *on_format* with
    each encoding's ``video`` message, *on_unit* with each unit and whether it
    is a keyframe, *on_front* as soon as the tab captured changes, and
    *on_failed* once, when the app cannot send the tab or the connection ends
    while the feed runs."""

    reports_pages = False

    def __init__(
        self,
        gate: str,
        kbps: int,
        on_format: Callable[[dict], None],
        on_unit: Callable[[bool, bytes], None],
        on_failed: Callable[[], None],
        on_front: Callable[[], None],
    ) -> None:
        self._url = address(gate, kbps)
        self._on_format = on_format
        self._on_unit = on_unit
        self._on_failed = on_failed
        self._on_front = on_front
        # The tab the app captures, as it last said.
        self.captured: str | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._task: asyncio.Task | None = None
        self._stopped = False
        # A keyframe asked for before the connection is up: the first unit of
        # every encoding is one anyway.
        self._key_due = False

    def start(self) -> None:
        self._task = asyncio.get_running_loop().create_task(self._run())

    def stop(self) -> None:
        """Close the connection, which ends the app's capture."""
        self._stopped = True
        if self._task is not None:
            self._task.cancel()
        if self._writer is not None:
            self._writer.close()

    def want_key(self) -> None:
        if self._writer is None:
            self._key_due = True
            return
        self._send({"type": "keyframe"})

    def front(self, tabs: dict[str, Tab]) -> Tab | None:
        return tabs.get(self.captured or "")

    async def locate(self, cdp: Cdp | None, tab: Tab) -> Tab:
        """Every tab the app captures is whole in its video."""
        return tab

    def encode(self, place: object) -> None:
        """The app captures the tab it shows by itself."""

    def point(self, viewer: object, method: str, params: dict) -> bool:
        return False

    def left(self, viewer: object) -> None:
        pass

    def _send(self, message: dict) -> None:
        if self._writer is not None and not self._writer.is_closing():
            self._writer.write(frame(TEXT, json.dumps(message).encode(), mask=True))

    async def _run(self) -> None:
        try:
            reader, self._writer = await dial(self._url, _DIAL_S)
            if self._key_due:
                self.want_key()
            while not self._stopped:
                opcode, data = await read_message(
                    reader, self._writer, limit=_MESSAGE_LIMIT, mask=True
                )
                if opcode == BINARY:
                    if len(data) > VIDEO_HEADER.size:
                        self._on_unit(bool(data[0] & VIDEO_KEY), data)
                elif opcode == TEXT and not self._heard(data):
                    break
        except (Closed, OSError, asyncio.TimeoutError) as e:
            _log.debug("video: the app's feed ended: %s", e)
        finally:
            if self._writer is not None:
                self._writer.close()
        if not self._stopped:
            self._stopped = True
            self._on_failed()

    def _heard(self, data: bytes) -> bool:
        """Act on one of the app's text messages; False for one that ends the feed."""
        try:
            message = json.loads(data)
        except ValueError:
            return True
        if not isinstance(message, dict):
            return True
        kind = message.get("type")
        if kind == "unavailable":
            return False
        if kind == "front":
            target = message.get("targetId")
            captured = target if isinstance(target, str) and target else None
            if captured != self.captured:
                self.captured = captured
                self._on_front()
        elif kind == "video":
            announced = _format(message)
            if announced is not None:
                self._on_format(announced)
        return True


def _format(message: dict) -> dict | None:
    """The ``video`` message a viewer is sent for the app's, or None for one
    that names no codec or size a decoder takes."""
    codec = message.get("codec")
    sizes = [message.get(name) for name in _SIZES]
    if not isinstance(codec, str) or not _CODEC.fullmatch(codec):
        return None
    if not all(type(n) is int and 0 < n < 100_000 for n in sizes):
        return None
    return {"type": "video", "codec": codec, **dict(zip(_SIZES, sizes))}
