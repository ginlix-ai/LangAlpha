"""One connection to the runtime's X screen, speaking the protocol itself.

libX11 ends the process when a connection it holds breaks, and ``XOpenDisplay``
makes requests of its own before its caller can ask otherwise, so a screen that
ends while one opens takes the whole bridge with it. The bridge outlives any one
screen, so it holds no Xlib connection: a broken one here is an ``XError`` its
caller handles. The few requests the pointer and the damage watch make are
simple enough to write out.
"""

from __future__ import annotations

import socket
import struct
import sys

from . import screen

_QUERY_EXTENSION = 98
# Blocking, up to this: a server busy for a moment answers late rather than
# lose the connection for good.
TIMEOUT_S = 2.0


class XError(Exception):
    pass


def _dial(display: str) -> socket.socket:
    """The display's socket: on Linux first the abstract one every X server
    there also listens on, as libxcb dials, since a server not run as root
    makes no file where the folder for it is not its own to write."""
    number = display.lstrip(":").split(".", 1)[0]
    path = f"/tmp/.X11-unix/X{number}"
    addresses = ["\0" + path, path] if sys.platform.startswith("linux") else [path]
    failed = OSError(f"no socket for {display}")
    for address in addresses:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(TIMEOUT_S)
        try:
            sock.connect(address)
        except OSError as e:
            sock.close()
            failed = e
            continue
        return sock
    raise failed


class XClient:
    """Connected to *display* with the screen's cookie, and to its extension
    *extension*: its major opcode in ``_opcode``, its first event in ``_first_event``."""

    def __init__(self, display: str, extension: bytes) -> None:
        try:
            self._sock = _dial(display)
        except OSError as e:
            raise XError(str(e)) from e
        # Requests sent: a reply carries the low 16 bits of its request's.
        self._sequence = 0
        try:
            self._root = self._setup(screen.cookie(display, self._sock))
            self._opcode, self._first_event = self._extension(extension)
        except (OSError, ValueError, struct.error) as e:
            self._sock.close()
            raise XError(str(e)) from e
        except XError:
            self._sock.close()
            raise

    def close(self) -> None:
        self._sock.close()

    def _request(self, data: bytes) -> None:
        self._sock.sendall(data)
        self._sequence += 1

    def _setup(self, cookie: bytes) -> int:
        """The connection's handshake; the first screen's root window."""
        name = screen.COOKIE_NAME + b"\0" * _pad(len(screen.COOKIE_NAME))
        self._sock.sendall(
            struct.pack("<BxHHHHxx", ord("l"), 11, 0, len(screen.COOKIE_NAME), len(cookie))
            + name + cookie + b"\0" * _pad(len(cookie))
        )
        status, _, _, _, words = struct.unpack("<BBHHH", self._read(8))
        body = self._read(words * 4)
        if status != 1:
            raise XError("the X server refused the connection")
        # Resource ids this client may name its own objects with.
        self._id_base = struct.unpack_from("<I", body, 4)[0]
        vendor_len, _, _, formats = struct.unpack_from("<HHBB", body, 16)
        screens = 32 + vendor_len + _pad(vendor_len) + 8 * formats
        return struct.unpack_from("<I", body, screens)[0]

    def _extension(self, name: bytes) -> tuple[int, int]:
        """*name*'s major opcode and first event; the first request, so
        nothing else can arrive ahead of its reply."""
        padded = name + b"\0" * _pad(len(name))
        self._request(struct.pack("<BxHHxx", _QUERY_EXTENSION, 2 + len(padded) // 4, len(name)) + padded)
        reply = self._read(32)
        if reply[0] != 1 or not reply[8]:
            raise XError(f"no {name.decode()} on this X server")
        return reply[9], reply[10]

    def _read(self, size: int) -> bytes:
        data = b""
        while len(data) < size:
            chunk = self._sock.recv(size - len(data))
            if not chunk:
                raise XError("the X server closed the connection")
            data += chunk
        return data


def _pad(n: int) -> int:
    return -n % 4
