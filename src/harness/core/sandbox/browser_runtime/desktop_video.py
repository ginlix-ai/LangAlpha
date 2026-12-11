"""The desktop app's tab as video, which the app encodes itself.

Where the desktop app hosts the browser (``desktop_host``) there is no screen
of the runtime's to read and often no PyAV: the app captures the tab it shows
with Chromium's own tab capture and encodes it on the Mac's hardware encoder
(``desktop/src/browserHost/video.js``), at a tenth of a core where the JPEG
screencast takes most of one. Its gate serves that at its token's path with
``VIDEO_PATH`` added, for one consumer, and captures only while one is
connected. The feed is that consumer, for the video hub (``video``), which
drives it as it drives ``encoder.Encoder``: ``start``, ``stop`` and
``want_key``, with each unit and a failure handed back; it also hands back
which tab the app captures and each new encoding's size, which the hub reads
off the screen for a browser of its own.

The units come in the wire's own format (``protocol.VIDEO_HEADER``). Text
messages are ``front`` (the tab now captured, or null), ``video`` (an
encoding's size in pixels, the page's size in CSS pixels and the tab) before
its first unit, and ``unavailable`` when the app cannot encode the tab, as
where the Mac has no hardware encoder.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass

from .protocol import VIDEO_HEADER, VIDEO_KEY
from .websocket import BINARY, TEXT, Closed, dial, frame, read_message

_log = logging.getLogger(__name__)

#: Added to the gate's own address (``Launch.attach``).
VIDEO_PATH = "/video"
_DIAL_S = 5.0
# A unit of a large page's keyframe runs to a few hundred KB.
_MESSAGE_LIMIT = 16 * 1024 * 1024


@dataclass(frozen=True)
class Encoding:
    """One encoding of the app's: the tab, its size in pixels and the page's in CSS pixels."""

    target: str
    width: int
    height: int
    page: tuple[int, int]


def address(gate: str, kbps: int) -> str:
    """The video at the gate *gate*, at *kbps*."""
    return f"{gate}{VIDEO_PATH}?kbps={int(kbps)}"


class DesktopFeed:
    """The app's video of the tab it shows. Every callback runs on the event
    loop that started the feed: *on_unit* with each unit (whether it is a
    keyframe, its capture time in microseconds, the unit), *on_front* with the
    tab captured (None for none) as soon as it changes, *on_encoding* before
    each encoding's first unit, and *on_failed* once, when the app cannot send
    the tab or the connection ends while the feed runs."""

    def __init__(
        self,
        gate: str,
        kbps: int,
        on_unit: Callable[[bool, int, bytes], None],
        on_failed: Callable[[], None],
        on_front: Callable[[str | None], None],
        on_encoding: Callable[[Encoding], None],
    ) -> None:
        self._url = address(gate, kbps)
        self._on_unit = on_unit
        self._on_failed = on_failed
        self._on_front = on_front
        self._on_encoding = on_encoding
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

    def _send(self, message: dict) -> None:
        if self._writer is not None and not self._writer.is_closing():
            self._writer.write(frame(TEXT, json.dumps(message).encode(), mask=True))

    async def _run(self) -> None:
        try:
            reader, self._writer = await dial(self._url, _DIAL_S)
            if self._key_due:
                self.want_key()
            while not self._stopped:
                opcode, data = await read_message(reader, self._writer, limit=_MESSAGE_LIMIT, mask=True)
                if opcode == BINARY:
                    self._unit(data)
                elif opcode == TEXT and not self._heard(data):
                    break
        except asyncio.CancelledError:
            raise
        except (Closed, OSError, asyncio.TimeoutError) as e:
            _log.debug("video: the app's feed ended: %s", e)
        finally:
            if self._writer is not None:
                self._writer.close()
        if not self._stopped:
            self._stopped = True
            self._on_failed()

    def _unit(self, data: bytes) -> None:
        if len(data) <= VIDEO_HEADER.size:
            return
        flags, at_us = VIDEO_HEADER.unpack_from(data)
        self._on_unit(bool(flags & VIDEO_KEY), at_us, data[VIDEO_HEADER.size :])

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
            self._on_front(target if isinstance(target, str) and target else None)
        elif kind == "video":
            encoding = _encoding(message)
            if encoding is not None:
                self._on_encoding(encoding)
        return True


def _encoding(message: dict) -> Encoding | None:
    try:
        target = message["targetId"]
        sizes = [message[name] for name in ("width", "height", "pageWidth", "pageHeight")]
    except KeyError:
        return None
    if not isinstance(target, str) or not all(type(n) is int and 0 < n < 100_000 for n in sizes):
        return None
    width, height, page_width, page_height = sizes
    return Encoding(target, width, height, (page_width, page_height))
