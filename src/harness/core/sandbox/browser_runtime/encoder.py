"""The encoder behind the video (``video``): one region of an X screen read
and encoded as H.264, on a thread of its own, only once something on the screen
has been drawn (``xdamage``)."""

from __future__ import annotations

import logging
import os
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from fractions import Fraction

from . import quality, screen, xdamage

_log = logging.getLogger(__name__)

# How long the encoder waits on a screen at rest before looking again for a
# keyframe asked for or a stop.
_IDLE_CHECK_S = 0.1
# The encoding thread's niceness: Linux takes it per thread.
_NICE = 10


@dataclass(frozen=True)
class Region:
    """The page's area on the screen, in screen pixels, and its size in CSS pixels."""

    x: int
    y: int
    width: int
    height: int
    page: tuple[int, int]

    def to_screen(self, x: float, y: float) -> tuple[int, int]:
        """The screen pixel under the page's CSS point (*x*, *y*), kept on the
        page's area wherever the point falls."""
        width, height = self.page
        return (
            self.x + round(min(max(x, 0), width - 1) * self.width / width),
            self.y + round(min(max(y, 0), height - 1) * self.height / height),
        )


def codec(keyframe: bytes) -> str:
    """The codec string a decoder is configured with, from the profile and
    level in the keyframe's sequence parameter set."""
    for start in (b"\x00\x00\x01\x67", b"\x00\x00\x01\x27"):
        at = keyframe.find(start)
        if at >= 0 and len(keyframe) >= at + 7:
            return "avc1." + keyframe[at + 4 : at + 7].hex().upper()
    return "avc1.42E033"


class Encoder:
    """Reads *region* of the screen at *display* and encodes each frame that
    changed, on a thread of its own: the capture blocks between frames, and
    the encode holds no lock the event loop needs."""

    def __init__(
        self,
        display: str,
        region: Region,
        fps: int,
        kbps: int,
        on_unit: Callable[[bool, int, bytes], None],
        on_failed: Callable[[], None],
    ) -> None:
        self._display = display
        self._region = region
        self._fps = fps
        self._kbps = kbps
        self._on_unit = on_unit
        self._on_failed = on_failed
        self._stopped = threading.Event()
        self._key = threading.Event()
        self._key.set()
        self._thread = threading.Thread(target=self._run, name="video-encoder", daemon=True)

    def start(self) -> None:
        # The screen takes only clients holding its cookie (``screen``). Set
        # here, on the loop's thread, since a thread writing the environment
        # races every other reading it.
        os.environ["XAUTHORITY"] = screen.auth_file()
        self._thread.start()

    def stop(self) -> None:
        self._stopped.set()

    def want_key(self) -> None:
        self._key.set()

    def _run(self) -> None:
        try:
            self._encode()
        except xdamage.Gone:
            if not self._stopped.is_set():
                _log.warning("video: the screen at %s ended", self._display)
                self._on_failed()
        except Exception:
            if not self._stopped.is_set():
                _log.exception("video: encoding %s failed", self._region)
                self._on_failed()

    def _encode(self) -> None:
        import av
        from av.video.frame import PictureType

        # The agent's commands share these CPUs, and come first.
        try:
            os.setpriority(os.PRIO_PROCESS, threading.get_native_id(), _NICE)
        except (AttributeError, OSError):
            pass
        region = self._region
        source = av.open(
            f"{self._display}+{region.x},{region.y}",
            format="x11grab",
            options={
                "video_size": f"{region.width}x{region.height}",
                "framerate": str(self._fps),
                "draw_mouse": "0",
            },
        )
        damage: xdamage.Damage | None = None
        try:
            encoder = av.CodecContext.create("libx264", "w")
            encoder.width, encoder.height = region.width, region.height
            encoder.pix_fmt = "yuv420p"
            encoder.time_base = Fraction(1, 1_000_000)
            encoder.framerate = Fraction(self._fps, 1)
            # A keyframe only when a viewer needs one: each is many times a
            # delta's size, and the link is TCP, which loses nothing.
            encoder.gop_size = self._fps * 600
            encoder.options = {
                "preset": "ultrafast",
                "tune": "zerolatency",
                "profile": "baseline",
                "crf": "23",
                "maxrate": f"{self._kbps}k",
                "bufsize": f"{self._kbps // 2}k",
                "forced-idr": "1",
                "x264-params": "repeat-headers=1:scenecut=0",
                # x264 takes a thread per CPU it sees, all of the machine's
                # in a container; half the computer's leaves the agent room.
                "threads": str(max(1, int(quality.cpus()) // 2)),
            }
            packets = source.demux(source.streams.video[0])
            damage = xdamage.Damage.open(self._display)
            if damage is None:
                _log.info("video: no damage notices on %s, so reading every frame", self._display)
            interval = 1 / self._fps
            due = 0.0
            last = b""
            while not self._stopped.is_set():
                # A page at rest is read again only once something is drawn on
                # the screen, or a viewer asks for a keyframe.
                if damage is not None and not self._key.is_set() and not damage.wait(_IDLE_CHECK_S):
                    continue
                # The capture paces itself on a clock a rest leaves behind, from
                # which it would read back to back until it caught up.
                now = time.monotonic()
                if due > now:
                    time.sleep(due - now)
                    now = due
                due = now + interval
                if damage is not None:
                    damage.clear()
                packet = next(packets, None)
                if packet is None or self._stopped.is_set():
                    return
                captured = bytes(packet)
                if not captured:
                    continue
                key = self._key.is_set()
                # A page at rest draws the same frame again and again.
                if captured == last and not key:
                    continue
                last = captured
                at_us = time.monotonic_ns() // 1000
                for picture in packet.decode():
                    image = picture.reformat(format="yuv420p")
                    image.pts = at_us
                    image.time_base = encoder.time_base
                    # The capture marks every raw frame a whole picture, which
                    # the encoder would take as a keyframe asked for.
                    image.pict_type = PictureType.I if key else PictureType.NONE
                    if key:
                        self._key.clear()
                    for unit in encoder.encode(image):
                        if self._stopped.is_set():
                            return
                        self._on_unit(bool(unit.is_keyframe), at_us, bytes(unit))
        finally:
            if damage is not None:
                damage.close()
            source.close()
