"""The virtual screen a browser on one of its own draws on (``window.on_own_screen``).

The engine would start one per Chrome at 1280 by 720, smaller than the window,
whose page a viewer's panel makes as large as 1600 by 1000 (``fit``), and twice
that drawn retina; Chrome draws the rest of the window where nothing can read it.
The video (``video``) reads the page off the screen, so the runtime starts the
screen itself, large enough for the largest window its launch allows, and the
engine, given one, starts none.

Private as the engine's is: an X server takes any local client without an
authority record, so this one takes only clients holding the cookie in a file
only this user can read, which reaches Chrome through the engine's environment.
"""

from __future__ import annotations

import os
import secrets
import select
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from shutil import which

from .protocol import VIRTUAL_SCREEN, read_record, state_file, write_record

_RECORD = "screen"
_LEGACY_AUTH = "xauth"
_AUTH = "xauth.clients"
_SERVER_AUTH = "xauth.server."
COOKIE_NAME = b"MIT-MAGIC-COOKIE-1"
# Above the page: Chrome's own toolbar, drawn or not (``launch._TOOLBAR_PX``),
# with room left for a bar it shows over the page.
_CHROME_PX = 200
_START_S = 5.0


@dataclass(frozen=True)
class Screen:
    """The runtime's screen: its X display, the server's pid, and its size in
    pixels, with the space-separated pids of the smaller screens it replaced."""

    display: str
    pid: int
    width: int
    height: int
    retired: str = ""

    def fits(self, width: int, height: int) -> bool:
        return self.width >= width and self.height >= height


def size_for(page: tuple[int, int], scale: int) -> tuple[int, int]:
    """A screen that holds a window whose page is *page* CSS pixels at *scale*,
    in whole blocks of 16 pixels."""
    width, height = page[0] * scale, (page[1] + _CHROME_PX) * scale
    return -(-width // 16) * 16, -(-height // 16) * 16


def auth_file(display: str = "") -> str:
    # Older servers reload the wildcard on reset. Keep their file intact
    # and separate from the numbered keys, even across multiple resizes.
    legacy = state_file(_LEGACY_AUTH)
    if display and legacy.exists() and _number(display) not in _cookies():
        pid = _display_pid(int(_number(display)), time.monotonic() + 0.3)
        if pid and _server_auth(pid) == _LEGACY_AUTH:
            return str(legacy)
    return str(state_file(_AUTH))


def _number(display: str) -> bytes:
    return display.lstrip(":").split(".", 1)[0].encode()


def current() -> Screen | None:
    """The runtime's screen while its server runs, else None."""
    found = read_record(_RECORD, Screen)
    return found if found is not None and _alive(found.pid) else None


@dataclass(frozen=True)
class FailedScreen:
    environment: str
    retry: int


def _environment() -> str:
    # WSLg can mount this directory read-only even with Xvfb installed.
    parts = []
    for path in (which(VIRTUAL_SCREEN), "/tmp/.X11-unix"):
        try:
            st = os.stat(path) if path else None
            parts.append((st.st_dev, st.st_ino, st.st_mode, os.access(path, os.W_OK)) if st else None)
        except OSError:
            parts.append(None)
    return repr(parts)


def unavailable() -> bool:
    failure = read_record("screen-failure", FailedScreen)
    return bool(failure and time.time() < failure.retry and failure.environment == _environment())


def ensure(width: int, height: int) -> str | None:
    """The display of a running screen at least *width* by *height*, started
    when there is none, or None where none can start: no X server here, or one
    that did not come up. A smaller one is left running, retired, and ends
    with the screen that replaced it: a browser still closing may draw on it,
    and a viewer's reader be connected to it."""
    found = read_record(_RECORD, Screen)
    alive = found is not None and _alive(found.pid)
    if found is not None and alive and found.fits(width, height):
        return found.display
    retired = found.retired.split() if found is not None else []
    if found is not None and alive:
        retired.append(str(found.pid))
    if unavailable():
        return None
    display = _start(width, height, " ".join(retired))
    if not display:
        # A transient failure must not disable the screen indefinitely.
        write_record("screen-failure", FailedScreen(_environment(), int(time.time()) + 300))
    return display


def end() -> None:
    """End the runtime's screen, and any it replaced, if they run."""
    found = read_record(_RECORD, Screen)
    if found is not None:
        for pid in [found.pid, *map(int, found.retired.split())]:
            if _alive(pid):
                try:
                    os.kill(pid, signal.SIGTERM)
                except OSError:
                    pass
    state_file(_RECORD).unlink(missing_ok=True)
    state_file(_AUTH).unlink(missing_ok=True)
    state_file(_LEGACY_AUTH).unlink(missing_ok=True)
    for path in state_file(_AUTH).parent.glob(_SERVER_AUTH + "*"):
        path.unlink(missing_ok=True)


def _start(width: int, height: int, retired: str) -> str | None:
    if which(VIRTUAL_SCREEN) is None:
        return None
    # WSLg can mount the socket directory read-only. Automatic selection
    # then scans unusable paths, but an explicit display can listen on the
    # Linux abstract socket alone. Let Xvfb arbitrate collisions.
    explicit = os.path.isdir("/tmp/.X11-unix") and not os.access(
        "/tmp/.X11-unix", os.W_OK
    )
    if explicit and not sys.platform.startswith("linux"):
        return None
    deadline = time.monotonic() + _START_S
    for _ in range(3 if explicit else 1):
        requested = 1000 + secrets.randbelow(9000) if explicit else None
        try:
            display = _launch(width, height, retired, requested, deadline)
        except OSError:
            return None
        if display or time.monotonic() >= deadline:
            return display
    return None


def capture_owner(display: str) -> int | None:
    """The recorded Xvfb while it owns the display's Linux socket."""
    found = current()
    if found is None or found.display != display:
        return None
    if not _owns_socket(int(_number(display)), found.pid, time.monotonic() + 0.3):
        return None
    return found.pid


def _owns_socket(number: int, pid: int, deadline: float) -> bool:
    # Check admission here. Our X clients check their actual socket again.
    return _display_pid(number, deadline) == pid


def _display_pid(number: int, deadline: float) -> int | None:
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(max(0, deadline - time.monotonic()))
            sock.connect(f"\0/tmp/.X11-unix/X{number}")
            return _peer_pid(sock)
    except OSError:
        return None


def _peer_pid(sock: socket.socket) -> int:
    peer = sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("iII"))
    pid, uid, _ = struct.unpack("iII", peer)
    if pid <= 0 or uid != os.geteuid():
        raise OSError("unexpected X server owner")
    return pid


def _launch(
    width: int, height: int, retired: str, requested: int | None, deadline: float
) -> str | None:
    # Xvfb accepts every cookie in its -auth file, regardless of the
    # display number. Never give a server the clients' multi-display file.
    key = os.urandom(16)
    auth = state_file(_SERVER_AUTH + secrets.token_hex(12))
    _write_auth(auth, _entry(b"", key))
    kept = False
    server = None
    try:
        server = _spawn(width, height, requested, auth)
        assert server.stdout is not None
        with server.stdout as pipe:
            number = _read_display(pipe.fileno(), deadline)
        if number is None:
            return None
        if requested is not None and (
            number != requested or not _owns_socket(requested, server.pid, deadline)
        ):
            return None
        display = f":{number}"
        _publish(number, key, retired)
        write_record(_RECORD, Screen(display, server.pid, width, height, retired))
        kept = True
        return display
    finally:
        if not kept:
            if server is not None:
                server.terminate()
                try:
                    server.wait(timeout=max(0, min(1, deadline - time.monotonic())))
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()
            auth.unlink(missing_ok=True)


def _spawn(width: int, height: int, requested: int | None, auth: Path) -> subprocess.Popen:
    # Use stdout for Xvfb's readiness pipe, just as the helper probe does.
    return subprocess.Popen(
        [
            VIRTUAL_SCREEN,
            *([f":{requested}", "-nolisten", "unix"] if requested is not None else []),
            "-displayfd", "1",
            "-screen", "0", f"{width}x{height}x24",
            # Keep the screen between clients so a reset cannot drop the next one.
            "-noreset",
            "-nolisten", "tcp",
            "-auth", str(auth),
        ],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
        cwd="/",
    )


def readable(fd: int, timeout_s: float) -> bool:
    """The browser bridge can have descriptors above select()'s limit."""
    poller = select.poll()
    poller.register(fd, select.POLLIN)
    return bool(poller.poll(max(0, timeout_s) * 1000))


def _read_display(fd: int, deadline: float) -> int | None:
    written = b""
    while len(written) < 16:
        left = deadline - time.monotonic()
        if left <= 0 or not readable(fd, left):
            return None
        chunk = os.read(fd, 16 - len(written))
        if not chunk:
            return None
        written += chunk
        if written.endswith(b"\n"):
            return int(written[:-1]) if written[:-1].isdigit() else None
    return None


def cookie(display: str, sock: socket.socket) -> bytes:
    """Authenticate the connected socket before sending any X11 credentials."""
    number = _number(display)
    if sys.platform.startswith("linux"):
        pid = _peer_pid(sock)
        found = read_record(_RECORD, Screen)
        auth = _server_auth(pid)
        if found is None or not auth or not (
            (pid == found.pid and _number(found.display) == number) or str(pid) in found.retired.split()
        ):
            raise OSError("display no longer belongs to the runtime")
        # The connected server identifies its own key, even for retired
        # legacy servers whose -displayfd left only a PID in the record.
        key = _cookies(auth).get(b"")
    else:
        key = _cookies().get(number)
    if not key:
        raise ValueError("no cookie for the screen")
    return key


def _cookies(name: str = _AUTH) -> dict[bytes, bytes]:
    try:
        data = state_file(name).read_bytes()
    except FileNotFoundError:
        return {}
    keys = {}
    at = 0
    try:
        while at < len(data):
            at += 2
            fields = []
            for _ in range(4):
                (length,) = struct.unpack_from("!H", data, at)
                at += 2
                fields.append(data[at : at + length])
                at += length
            if fields[2] == COOKIE_NAME and len(fields[3]) == 16:
                keys[fields[1]] = fields[3]
    except struct.error:
        pass
    return keys


def _entry(number: bytes, key: bytes) -> bytes:
    # FamilyWild matches the local host. The display number selects the key.
    return struct.pack("!HH", 0xFFFF, 0) + b"".join(
        struct.pack("!H", len(field)) + field for field in (number, COOKIE_NAME, key)
    )


def _publish(number: int, key: bytes, retired: str) -> None:
    # Native clients (Chrome and PyAV) look up the number on each connection.
    # A cookie sent after a server exits must be useless on any other screen.
    keys = _cookies() if retired else {}
    keys[str(number).encode()] = key
    _write_auth(state_file(_AUTH), b"".join(_entry(n, k) for n, k in keys.items()))


def _write_auth(path: Path, record: bytes) -> None:
    """Never expose a partial file. An X server without a key accepts any local client."""
    path.parent.mkdir(parents=True, exist_ok=True)
    # Readable by this user alone, as the auth file is.
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=f".{_AUTH}.")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(record)
        os.replace(temporary, path)
    except BaseException:
        os.unlink(temporary)
        raise


def _alive(pid: int) -> bool:
    """Whether *pid* is still one of this runtime's screens, not a pid reused."""
    return _server_auth(pid) is not None


def _server_auth(pid: int) -> str | None:
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            argv = f.read().split(b"\0")
    except OSError:
        return None
    if not argv or os.path.basename(argv[0]) != VIRTUAL_SCREEN.encode():
        return None
    prefix = os.fsencode(state_file(_SERVER_AUTH))
    for option, path in zip(argv, argv[1:]):
        if option == b"-auth":
            if path == os.fsencode(state_file(_LEGACY_AUTH)):  # A screen started before per-server keys.
                return _LEGACY_AUTH
            suffix = path.removeprefix(prefix)
            if path.startswith(prefix) and len(suffix) == 24 and all(c in b"0123456789abcdef" for c in suffix):
                return _SERVER_AUTH + suffix.decode()
    return None
