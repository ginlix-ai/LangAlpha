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
from shutil import which

from .protocol import VIRTUAL_SCREEN, read_record, state_file, write_record

_RECORD = "screen"
_AUTH = "xauth"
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


def size_for(page: tuple[int, int], scale: int) -> tuple[int, int]:
    """A screen that holds a window whose page is *page* CSS pixels at *scale*,
    in whole blocks of 16 pixels."""
    width, height = page[0] * scale, (page[1] + _CHROME_PX) * scale
    return -(-width // 16) * 16, -(-height // 16) * 16


def auth_file() -> str:
    return str(state_file(_AUTH))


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
    if found is not None and alive and found.width >= width and found.height >= height:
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


def _start(width: int, height: int, retired: str) -> str | None:
    if which(VIRTUAL_SCREEN) is None:
        return None
    try:
        _keep_cookie()
    except OSError:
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


def _owns_socket(number: int, pid: int, deadline: float) -> bool:
    # Never send the cookie to another server that won the display number.
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(max(0, deadline - time.monotonic()))
            sock.connect(f"\0/tmp/.X11-unix/X{number}")
            peer = sock.getsockopt(
                socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("iII")
            )
            return struct.unpack("iII", peer)[0] == pid
    except OSError:
        return False


def _launch(
    width: int, height: int, retired: str, requested: int | None, deadline: float
) -> str | None:
    # Use stdout for Xvfb's readiness pipe, just as the helper probe does.
    server = subprocess.Popen(
        [
            VIRTUAL_SCREEN,
            *([f":{requested}", "-nolisten", "unix"] if requested is not None else []),
            "-displayfd", "1",
            "-screen", "0", f"{width}x{height}x24",
            # Keep the screen between clients so a reset cannot drop the next one.
            "-noreset",
            "-nolisten", "tcp",
            "-auth", auth_file(),
        ],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
        cwd="/",
    )
    kept = False
    try:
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
        write_record(_RECORD, Screen(display, server.pid, width, height, retired))
        kept = True
        return display
    finally:
        # A failed attempt must never leave an untracked server.
        if not kept:
            server.terminate()
            try:
                server.wait(timeout=max(0, min(1, deadline - time.monotonic())))
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()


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


def cookie() -> bytes:
    """The screen's cookie, as ``_keep_cookie`` left it, for a client that
    speaks X itself (``xinput``) rather than through libX11, which reads it."""
    data = state_file(_AUTH).read_bytes()
    at = 0
    try:
        while at < len(data):
            at += 2
            fields = []
            for _ in range(4):
                (length,) = struct.unpack_from("!H", data, at)
                fields.append(data[at + 2 : at + 2 + length])
                at += 2 + length
            if fields[2] == COOKIE_NAME and fields[3]:
                return fields[3]
    except struct.error:
        pass
    raise ValueError("no cookie for the screen")


def _keep_cookie() -> None:
    """Keep the cookie the auth file holds, minting one only where it holds
    none. Every screen of this runtime takes the one cookie: a screen reads
    the file at its start, and its clients read it whenever they connect, so a
    new cookie would lock them out of a smaller screen still running, retired
    or left by a larger one that failed to start."""
    try:
        cookie()
    except (OSError, ValueError):
        _write_cookie()


def _write_cookie() -> None:
    """One MIT-MAGIC-COOKIE-1 record for any display (FamilyWild), as the
    engine writes for its own: the display is known only once the server runs.
    Written whole beside the auth file and moved over it, since an X server
    that reads an empty authority file takes any local client."""
    name, cookie = COOKIE_NAME, os.urandom(16)
    record = (
        struct.pack("!HHH", 0xFFFF, 0, 0)
        + struct.pack("!H", len(name)) + name
        + struct.pack("!H", len(cookie)) + cookie
    )
    path = state_file(_AUTH)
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
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            argv = f.read().split(b"\0")
    except OSError:
        return False
    return bool(argv) and os.path.basename(argv[0]) == VIRTUAL_SCREEN.encode() and auth_file().encode() in argv
