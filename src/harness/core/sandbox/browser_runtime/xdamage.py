"""When anything on an X screen has been drawn, from its DAMAGE extension.

The video's encoder reads the screen only after something is drawn, so a page
at rest costs neither a capture nor the comparison that would find it unchanged
(``video``). Over a connection of its own (``xclient``), never libX11's, which
ends the process when the screen ends under it.
"""

from __future__ import annotations

import struct

from . import screen
from .xclient import XClient, XError

_QUERY_VERSION, _CREATE, _SUBTRACT = 0, 1, 3
_GET_INPUT_FOCUS = 43
# DamageReportNonEmpty: one notice when the damage goes from none to some.
_REPORT_NON_EMPTY = 3
_ERROR, _REPLY, _GENERIC_EVENT = 0, 1, 35


class Gone(Exception):
    """The connection to the screen broke: the screen ended."""


class Damage(XClient):
    """Whether the screen has been drawn on since the last ``clear``."""

    def __init__(self, display: str) -> None:
        super().__init__(display, b"DAMAGE")
        self._pending = b""
        # Until it is cleared, and whenever a notice may have been missed.
        self._drawn = True
        # The server refused a request of this watch's: its notices may never
        # come, so everything counts as drawn.
        self._refused = False
        self._damage = self._id_base
        try:
            self._request(struct.pack("<BBHII", self._opcode, _QUERY_VERSION, 3, 1, 1))
            if self._read(32)[0] != _REPLY:
                raise XError("the X server refused DAMAGE's version")
            self._request(
                struct.pack("<BBHIIB3x", self._opcode, _CREATE, 4, self._damage, self._root, _REPORT_NON_EMPTY)
            )
            if not self._sync() or self._refused:
                raise XError("the X server refused the damage watch")
        except (OSError, Gone, struct.error) as e:
            self.close()
            raise XError(str(e)) from e
        except XError:
            self.close()
            raise

    @classmethod
    def open(cls, display: str) -> Damage | None:
        """Watching *display*, or None where it cannot be watched: the frames
        are then read at every tick, as before."""
        try:
            return cls(display)
        except XError:
            return None

    def wait(self, timeout_s: float) -> bool:
        """Whether anything was drawn since the last ``clear``, waiting up to
        *timeout_s* for it. Raises ``Gone`` once the screen has ended."""
        if self._drawn or self._refused:
            return True
        try:
            if screen.readable(self._sock.fileno(), timeout_s):
                self._receive()
        except OSError as e:
            raise Gone from e
        return self._drawn or self._refused

    def clear(self) -> None:
        """Forget what was drawn so far: call it before reading the screen, so
        anything drawn during the read is noticed for the next one."""
        self._drawn = False
        try:
            self._request(struct.pack("<BBHIII", self._opcode, _SUBTRACT, 4, self._damage, 0, 0))
            # Applied before the read starts, which runs on a connection of its
            # own: a draw the server took between that read and a later
            # subtract would be cleared without a notice, damage being already
            # there. Read anyway where the server is too slow to say.
            if not self._sync():
                self._drawn = True
        except OSError as e:
            raise Gone from e

    def _sync(self) -> bool:
        """Wait for the server to have taken every request sent so far; False
        where it does not answer within the socket's timeout."""
        self._request(struct.pack("<BxH", _GET_INPUT_FOCUS, 1))
        asked = self._sequence & 0xFFFF
        while True:
            try:
                replies = self._receive()
            except TimeoutError:
                return False
            if asked in replies:
                return True

    def _receive(self) -> list[int]:
        """Take what the server sent; the sequence numbers of its replies.
        Raises ``Gone`` when it closed the connection."""
        data = self._sock.recv(65536)
        if not data:
            raise Gone
        self._pending += data
        replies = []
        while len(self._pending) >= 32:
            kind = self._pending[0] & 0x7F
            size = 32
            if kind in (_REPLY, _GENERIC_EVENT):
                size += 4 * struct.unpack_from("<I", self._pending, 4)[0]
            if len(self._pending) < size:
                break
            packet, self._pending = self._pending[:size], self._pending[size:]
            sequence = struct.unpack_from("<H", packet, 2)[0]
            if kind == _REPLY:
                replies.append(sequence)
            elif kind == _ERROR:
                self._refused = True
            elif kind == self._first_event:
                # DamageNotify, the only event asked for.
                self._drawn = True
        return replies

