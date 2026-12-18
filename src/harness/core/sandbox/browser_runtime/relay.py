"""How a viewer reaches the browser's live stream, from inside the computer.

The stream server binds loopback with no option to change that and refuses any
Origin that is not its own machine, so nothing outside the computer can open it.
This listens where a preview port can be reached and relays a WebSocket upgrade
with the Origin removed. That check is what stops any web page a person has open
from driving a browser it can reach, so it is replaced rather than dropped: the
path must name a token made when the bridge starts, which only the server reads
off this machine and hands to the computer's owner. A preview capability or
signed URL guards the way here as well, but not every computer has one, and a
published Docker port answers anything on its host. A viewer pacing the stream
by its acks is let a few frames ahead of them (``pacing``).

The bridge ends once the stream has been gone long enough that a restart is not
what it is watching, so it stops with the browser however the browser ended.
While it runs it also keeps the stream on the tab the browser shows (``tabs``),
and serves the same page as video (``video``) on the token's path with
``VIDEO_SUFFIX`` added.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import secrets
import time
from dataclasses import dataclass

from . import care, daemon, host, install, pacing, proxy_wire, screen, tabs, video
from .protocol import (
    PATH_PREFIX,
    TOKEN_FILE,
    VIDEO_SUFFIX,
    locked,
    state_file,
    write_state,
)

_LOG = "bridge.log"
_SERVING = "bridge-serving.lock"
# What the running bridge serves video for: its token's digest. A bridge runs
# as long as its browser, so it can be older than the files beside it (a paused
# computer resumes with its processes), and one from before the video records
# nothing here, which keeps a status read from newer files from offering video
# that bridge would refuse; so does one whose Python had no PyAV when it
# started, which it keeps until it ends, unless the desktop app may host its
# browser and encode it (``video.encodes_here``).
_VIDEO_FILE = "bridge-video"
_HEAD_LIMIT = 16 * 1024
_HEAD_TIMEOUT_S = 5.0
_DIAL_TIMEOUT_S = 3.0
# Only these reach the stream. The rest are for the hops before this one, and
# include the provider's traffic credential.
_FORWARDED = frozenset(
    {
        b"host",
        b"connection",
        b"upgrade",
        b"sec-websocket-key",
        b"sec-websocket-version",
        b"sec-websocket-extensions",
        b"sec-websocket-protocol",
    }
)
# Only these of a viewer's query reach the stream, which reads its settings there.
_STREAM_SETTINGS = frozenset({b"pacing", b"maxFps"})


def ensure(wait_s: float = 0.0) -> bool:
    """Whether the bridge is up, starting it when it is not."""
    return daemon.ensure("serve", host.current().bridge_port, _LOG, wait_s, "--per-screen-auth")


def start_after_legacy() -> None:
    daemon.detach("serve", "--per-screen-auth", "--wait-for-port", log=_LOG)


def screen_ready(wait_s: float = 2.0) -> bool:
    """Under admission, wait for the bridge that will reap a new Xvfb.
    Its token can outlive a failed start. Only the running loop holds the
    lock, and admission serializes callers checking it."""
    deadline = time.monotonic() + wait_s
    while True:
        with locked(_SERVING, wait=False) as taken:
            if not taken:
                return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.05)


def serves_video(token: str) -> bool:
    """Whether the bridge that made *token* serves the video."""
    try:
        return state_file(_VIDEO_FILE).read_text().strip() == _mark(token)
    except OSError:
        return False


def _mark(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


@dataclass(frozen=True)
class Upgrade:
    """A viewer's upgrade: to the video (``video``) or the engine's stream, the
    query its stream settings ride in, the request's HTTP version, the header
    lines kept for the stream, and its ``Sec-WebSocket-Key``."""

    video: bool
    query: bytes
    version: bytes
    kept: list[bytes]
    key: bytes

    @property
    def settings(self) -> list[bytes]:
        """The query's stream settings. On some providers the signed preview
        credential rides in the query too, so nothing else goes on."""
        return [pair for pair in self.query.split(b"&") if pair.partition(b"=")[0] in _STREAM_SETTINGS]

    @property
    def paced(self) -> bool:
        """Whether the viewer acks each frame before the next (``pacing``)."""
        return b"pacing=ack" in self.settings

    def stream_head(self) -> bytes:
        """The upgrade to send the engine's stream: the request line's target
        loses its token and keeps only the stream's settings, and only the
        headers an upgrade needs go on."""
        query = b"&".join(self.settings)
        target = b"/" + (b"?" + query if query else b"")
        return b"\r\n".join([b"GET " + target + b" " + self.version, *self.kept]) + b"\r\n\r\n"


def read_upgrade(head: bytes, token: str) -> tuple[Upgrade | None, bytes]:
    """The upgrade *head* asks for, or None and the status to answer with. A
    head a parser could read two ways is refused rather than guessed at."""
    lines = daemon.split_head(head)
    if lines is None:
        return None, b"400 Bad Request"
    parts = lines[0].split(b" ")
    if len(parts) != 3 or parts[0] != b"GET":
        return None, b"400 Bad Request"
    path, _, query = parts[1].partition(b"?")
    expected = (PATH_PREFIX + token).encode()
    video = hmac.compare_digest(path, expected + VIDEO_SUFFIX.encode())
    if not (video or hmac.compare_digest(path, expected)):
        return None, b"403 Forbidden"
    kept = []
    upgrade = False
    hosts = 0
    key = b""
    for line in lines[1:]:
        name, colon, value = line.partition(b":")
        if not colon or not name or name != name.strip() or line[:1] in (b" ", b"\t"):
            return None, b"400 Bad Request"
        name = name.lower()
        if name == b"host":
            hosts += 1
        if name == b"upgrade" and value.strip().lower() == b"websocket":
            upgrade = True
        if name == b"sec-websocket-key":
            key = value.strip()
        if name in _FORWARDED:
            kept.append(line)
    if hosts != 1:
        return None, b"400 Bad Request"
    if not upgrade:
        return None, b"426 Upgrade Required"
    if video and not key:
        return None, b"400 Bad Request"
    return Upgrade(video, query, parts[2], kept, key), b""


def serve(*, replacing: bool = False) -> int:
    h = host.current()
    deadline = time.monotonic() + 1 if replacing else 0
    listener = daemon.bind(h.bridge_address, h.bridge_port, 64)
    # The old bridge can disappear from /proc before its last thread
    # releases the port. Ordinary racing starts still give way at once.
    while listener is None and time.monotonic() < deadline:
        time.sleep(0.05)
        listener = daemon.bind(h.bridge_address, h.bridge_port, 64)
    if listener is None:
        # One is already up, whose token this must not overwrite.
        return 0
    # Written by the one that listens, never by a start that lost the race.
    token = secrets.token_urlsafe(32)
    # Before the token, so a status that reads the token finds this too.
    write_state(_VIDEO_FILE, _mark(token) if video.encodes_here(h) else "")
    write_state(TOKEN_FILE, token)
    # The stream it relays shows the tab a page opens only once a command runs.
    tabs.start()
    # Each browser's start tries the video again once it is due, as a setup
    # runs only once for a sandbox the server keeps.
    install.start_video()

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), _HEAD_TIMEOUT_S)
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, asyncio.TimeoutError, OSError):
            await proxy_wire.answer(writer, b"400 Bad Request")
            return
        asked, refusal = read_upgrade(head, token)
        if asked is None:
            await proxy_wire.answer(writer, refusal)
            return
        if asked.video:
            await video.serve(reader, writer, asked.key)
            return
        try:
            up_reader, up_writer = await asyncio.wait_for(
                asyncio.open_connection("127.0.0.1", h.stream_port, limit=_HEAD_LIMIT),
                _DIAL_TIMEOUT_S,
            )
        except (OSError, asyncio.TimeoutError):
            # The browser is restarting or has gone: a viewer reconnects.
            await proxy_wire.answer(writer, b"502 Bad Gateway")
            return
        up_writer.write(asked.stream_head())
        if asked.paced:
            # The tabs closed for room, which the video hub says as well.
            await pacing.relay(reader, writer, up_reader, up_writer, lambda: {"closedForRoom": tabs.closed_for_room()})
            return
        await asyncio.gather(proxy_wire.pipe(reader, up_writer), proxy_wire.pipe(up_reader, writer))

    async def tick(up: bool) -> None:
        care.tend(up)

    asyncio.run(
        daemon.serve_while_stream(
            listener, handle, _HEAD_LIMIT, tick, serving_lock=_SERVING
        )
    )
    # The stream has gone with the browser, and the screen it drew on goes too:
    # the next browser's launch starts one again (``screen``). Under the gate's
    # lock, where no command is choosing a launch on it, and not while one
    # already admitted may be starting a browser there.
    with care.admitted() as seen:
        if not seen.browser_up() and not seen.busy():
            screen.end()
    return 0
