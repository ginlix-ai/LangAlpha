"""A machine's control channel: the ``langalpha-control`` subsystem its helper
runs once on its tunnel's login, after the forward, beside it.

Both sides write one JSON object per line. The messages are fixed by example
in ``helper/contract/control-from-helper`` and ``control-from-gateway``; a type
the reader does not know is ignored, so either side can add one first.

What the helper says is written to its tunnel's row; what the gateway sends
it is built from that row, whether on a hello or because a worker changed
the row and kicked the gateway (``ssh_tunnel_health.KICKS``), so the row is the one
place a choice or an ask lives.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable, Coroutine
from typing import TYPE_CHECKING, Any, Optional

import asyncssh

from src.server.contracts import tunnel_health
from src.server.database import ssh_tunnel_health as health_db
from src.server.database.ssh_tunnel_health import KICK_COLLECT, KICK_SETTINGS
from src.server.services.ssh_tunnels import helper_api

if TYPE_CHECKING:
    from src.server.ssh_gateway.server import _Forward, _Login

logger = logging.getLogger(__name__)

SUBSYSTEM = "langalpha-control"
# A line past this ends the channel; nothing the helper sends nears it.
LINE_MAX = 64 * 1024
# What a helper says of itself, folded into its tunnel's stored health.
HEALTH_MESSAGES = frozenset({"hello", "state", "sleeping", "stopping"})
# What a helper says just before it closes the tunnel on purpose, which the
# gateway acknowledges so the helper closes knowing it was heard.
FAREWELLS = frozenset({"sleeping", "stopping"})
# Every type a helper sends that the gateway acts on.
HANDLED = HEALTH_MESSAGES | {"diagnostics"}
# Of diagnostics, what is kept: the helper's checks and its log lines.
_CHECKS_MAX = 32
_LOG_LINES_MAX = 200
_LOG_LINE_MAX = 1000
# A machine causes these reads and writes, so they take the machines' share
# of the pool, and no longer than a login may.
_ROW_TIMEOUT_S = 10
# How long a login told it was removed stays open for that to leave.
_TOLD_WAIT_S = 2
# A helper sends a few lines a minute; a channel past this rate, after a
# burst, is closed, since every line may cost the gateway a write.
_LINES_PER_S = 10
_LINES_BURST = 20
# What a tunnel said that waits on a slow write; past this the oldest goes,
# the newest saying most of where the machine stands.
_SAID_MAX = 32
# A worker's ask that cannot reach the gateway's listener is lost; the
# listener connects again after this.
_LISTEN_RETRY_S = 5


def _aged(said: list[tuple[float, dict]]) -> list[dict]:
    """What was said, each with how long it waited to be written
    (``waited_s``), so the fold puts a run's start where it was heard."""
    now = asyncio.get_running_loop().time()
    return [{**message, "waited_s": max(0.0, now - at)} for at, message in said]


def parse(line: bytes) -> Optional[dict[str, Any]]:
    """One line as a message, or None for one that is not: not JSON, not an
    object, or with no string ``type``."""
    try:
        message = json.loads(line)
    except ValueError:
        return None
    if not isinstance(message, dict) or not isinstance(message.get("type"), str):
        return None
    return message


def encode(message: dict[str, Any]) -> bytes:
    return (json.dumps(message, separators=(",", ":")) + "\n").encode()


def diagnostics(message: dict[str, Any]) -> tuple[list[dict[str, Any]], Optional[list[str]]]:
    """A ``diagnostics`` message's checks, each a fixed name, ``ok`` and a
    fixed failure kind, and its log lines, capped; whether the lines are
    kept is the ask's (``ssh_tunnel_health.record_diagnostics``)."""
    checks = []
    for check in message.get("checks") or ():
        if not isinstance(check, dict) or not isinstance(check.get("name"), str):
            continue
        failure = check.get("failure")
        checks.append(
            {
                "name": check["name"][:64],
                "ok": check.get("ok") is True,
                "failure": failure[:64] if isinstance(failure, str) else None,
            }
        )
    log_tail = None
    if isinstance(message.get("log_tail"), list):
        log_tail = [
            line[:_LOG_LINE_MAX]
            for line in message["log_tail"][-_LOG_LINES_MAX:]
            if isinstance(line, str)
        ]
    return checks[:_CHECKS_MAX], log_tail


class Controls:
    """The machines' control channels, as the gateway holds them.

    Built with what it shares with the gateway: the per-tunnel lock its
    liveness writes take, its task set, the machines' share of the pool, and
    the forward dials go to, whose login's channel is the one a tunnel is
    told things on.
    """

    def __init__(
        self,
        *,
        lock: Callable[[str], asyncio.Lock],
        spawn: Callable[[Coroutine[Any, Any, None]], None],
        lookups: asyncio.Semaphore,
        ready_forward: Callable[[str], Optional[_Forward]],
        close: Callable[[_Login], None],
    ) -> None:
        self._lock = lock
        self._spawn = spawn
        self._lookups = lookups
        self._ready_forward = ready_forward
        self._close = close
        # What each tunnel's helper said that is not written yet, with when it
        # came; a tunnel is listed while its write is under way, which takes
        # it all in one.
        self._said: dict[str, list[tuple[float, dict]]] = {}
        # Tunnels with diagnostics being written; another meanwhile is dropped.
        self._diagnosing: set[str] = set()

    def session_of(self, tunnel_id: str) -> Optional[ControlSession]:
        """The control channel of the login dials go to: the newest forward's."""
        fwd = self._ready_forward(tunnel_id)
        return fwd.login.control if fwd is not None else None

    # -- What a helper says ------------------------------------------------------

    def said(self, tunnel_id: str, message: dict) -> None:
        """Keep what a tunnel's helper said of itself as its stored health.

        Written under the tunnel's lock, after its connect, and what arrives
        while a write is under way goes in the next one together: a hello and
        its state come in the same breath, and two writes on two pooled
        connections may land in either order.
        """
        heard = (asyncio.get_running_loop().time(), message)
        said = self._said.get(tunnel_id)
        if said is not None:
            said.append(heard)
            del said[:-_SAID_MAX]
            return
        self._said[tunnel_id] = [heard]
        self._spawn(self._write_said(tunnel_id))

    async def _write_said(self, tunnel_id: str) -> None:
        async with self._lock(tunnel_id):
            while said := self._said.get(tunnel_id):
                self._said[tunnel_id] = []
                try:
                    # Bounded and under the pool's share, since every machine
                    # says hello at once after a restart and this holds the
                    # tunnel's lock its liveness writes also take.
                    async with asyncio.timeout(_ROW_TIMEOUT_S), self._lookups:
                        await health_db.record_control(tunnel_id, _aged(said))
                except Exception as e:
                    logger.warning("Could not record what tunnel %s said: %r", tunnel_id, e)
            self._said.pop(tunnel_id, None)

    def hello(self, session: ControlSession) -> None:
        """Send a machine that said hello its settings, and its owner's ask
        for diagnostics if one waits: a kick that found no channel is lost."""
        self._spawn(self._send_settings(session.tunnel_id, session))
        self._spawn(self._send_collect(session.tunnel_id, session))

    def leaving(self, session: ControlSession, login: _Login) -> None:
        """A machine was told its farewell was heard, and closes its tunnel
        now; one whose close never comes, its link gone first, is closed for
        it, so dials stop going to a machine that is asleep."""
        self._spawn(session.close_when_gone(lambda: self._close(login)))

    def diagnostics_received(self, tunnel_id: str, message: dict) -> None:
        ask_id = message.get("id")
        if not isinstance(ask_id, str) or tunnel_id in self._diagnosing:
            logger.info("Tunnel %s sent diagnostics nobody is waiting on", tunnel_id)
            return
        self._diagnosing.add(tunnel_id)
        self._spawn(self._write_diagnostics(tunnel_id, ask_id, message))

    async def _write_diagnostics(self, tunnel_id: str, ask_id: str, message: dict) -> None:
        """Keep diagnostics that answer the tunnel's ask; any other is
        dropped, so log lines are kept only when its owner asked."""
        checks, log_tail = diagnostics(message)
        try:
            async with asyncio.timeout(_ROW_TIMEOUT_S), self._lookups:
                kept = await health_db.record_diagnostics(tunnel_id, ask_id, checks, log_tail)
        except Exception as e:
            logger.warning("Could not record tunnel %s diagnostics: %r", tunnel_id, e)
            return
        finally:
            self._diagnosing.discard(tunnel_id)
        if not kept:
            logger.info("Tunnel %s sent diagnostics nobody asked for", tunnel_id)

    # -- What the gateway sends ----------------------------------------------------

    async def _settings(self, tunnel_id: str) -> Optional[dict]:
        """The ``settings`` a machine is sent, from its tunnel's row, and
        where the deployment's API is; None with nothing to tell."""
        settings: dict = {"type": "settings"}
        if api := helper_api():
            settings["api"] = api
        try:
            async with asyncio.timeout(_ROW_TIMEOUT_S), self._lookups:
                keep_awake = await health_db.tunnel_keep_awake(tunnel_id)
        except Exception as e:
            logger.warning("Could not read the settings of tunnel %s: %r", tunnel_id, e)
            keep_awake = None
        if keep_awake is not None:
            settings["keep_awake"] = keep_awake
        return settings if len(settings) > 1 else None

    async def _send_settings(
        self, tunnel_id: str, session: Optional[ControlSession] = None
    ) -> None:
        settings = await self._settings(tunnel_id)
        session = session or self.session_of(tunnel_id)
        if settings is not None and session is not None:
            session.send(settings)

    async def _send_collect(
        self, tunnel_id: str, session: Optional[ControlSession] = None
    ) -> None:
        session = session or self.session_of(tunnel_id)
        if session is None:
            logger.info("Tunnel %s was asked for diagnostics with no control channel", tunnel_id)
            return
        try:
            async with asyncio.timeout(_ROW_TIMEOUT_S), self._lookups:
                ask = await health_db.diagnostics_ask(tunnel_id)
        except Exception as e:
            logger.warning("Could not read tunnel %s's ask for diagnostics: %r", tunnel_id, e)
            return
        if ask is not None:
            session.send({"type": "collect", "id": ask["id"], "logs": ask["logs"]})

    def kicked(self, payload: str) -> None:
        """A worker's kick, as its NOTIFY carried it: send the tunnel's
        machine its settings, or its owner's ask for diagnostics."""
        try:
            kick = json.loads(payload)
            tunnel_id, send = str(kick["tunnel_id"]), kick["send"]
        except (ValueError, KeyError, TypeError):
            logger.warning("Ignored an unreadable control request")
            return
        if send == KICK_SETTINGS:
            self._spawn(self._send_settings(tunnel_id))
        elif send == KICK_COLLECT:
            self._spawn(self._send_collect(tunnel_id))
        else:
            logger.warning("Ignored a control request to send %r", send)

    async def listen(self) -> None:
        """Take the workers' kicks: they NOTIFY, and this process, which
        holds every machine's connection, sends what the row now says. A
        listener that loses its connection connects again; a kick meanwhile
        is lost, and the machine gets its settings at its next hello."""
        while True:
            try:
                async for payload in health_db.control_requests():
                    self.kicked(payload)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning("The control listener lost its connection: %r", e)
            await asyncio.sleep(_LISTEN_RETRY_S)


class ControlSession(asyncssh.SSHServerSession):
    """One machine login's control channel.

    What the helper says of itself goes to :class:`Controls`, which writes it
    as the tunnel's health, and why it is going to its login, which ends with
    that cause; what the gateway sends reaches the helper through :meth:`send`.
    """

    def __init__(self, controls: Controls, login: _Login) -> None:
        self._controls = controls
        self._login = login
        self.tunnel_id = login.tunnel_id
        self._chan: asyncssh.SSHServerChannel | None = None
        self._buffer = b""
        self._open = False
        # Set once the channel is gone, which a removed machine's close waits on.
        self.closed = asyncio.Event()
        self._greeted = False
        # A token bucket of lines: full at the start, refilled with time.
        self._tokens = float(_LINES_BURST)
        self._counted_at = asyncio.get_running_loop().time()

    def connection_made(self, chan: asyncssh.SSHServerChannel) -> None:
        self._chan = chan
        # Bytes, not text: asyncssh fails the whole connection, forward and
        # all, on a byte that does not decode.
        chan.set_encoding(None)

    def pty_requested(self, *args: Any) -> bool:
        return False

    def shell_requested(self) -> bool:
        return False

    def exec_requested(self, command: str) -> bool:
        return False

    def subsystem_requested(self, subsystem: str) -> bool:
        return subsystem == SUBSYSTEM

    def session_started(self) -> None:
        self._open = True

    def data_received(self, data: bytes, datatype: Any) -> None:
        self._buffer += data
        *lines, self._buffer = self._buffer.split(b"\n")
        if len(self._buffer) > LINE_MAX or any(len(line) > LINE_MAX for line in lines):
            logger.info("Closing the control channel of tunnel %s: a line too long", self.tunnel_id)
            assert self._chan is not None
            self._open = False
            self._chan.close()
            return
        lines = [line for line in lines if line.strip()]
        if lines and not self._within_rate(len(lines)):
            logger.info("Closing the control channel of tunnel %s: too many lines", self.tunnel_id)
            assert self._chan is not None
            self._open = False
            self._chan.close()
            return
        for line in lines:
            self._receive(line)

    def _within_rate(self, count: int) -> bool:
        now = asyncio.get_running_loop().time()
        elapsed, self._counted_at = now - self._counted_at, now
        self._tokens = min(float(_LINES_BURST), self._tokens + elapsed * _LINES_PER_S) - count
        return self._tokens >= 0

    def _receive(self, line: bytes) -> None:
        message = parse(line)
        if message is None:
            logger.info("Tunnel %s sent an unreadable control line", self.tunnel_id)
            return
        kind = message["type"]
        if kind == "hello":
            if self._greeted:
                logger.info("Tunnel %s said hello twice on one channel", self.tunnel_id)
                return
            self._greeted = True
        if kind in HEALTH_MESSAGES:
            self._controls.said(self.tunnel_id, message)
        if kind == "hello":
            self._controls.hello(self)
        elif kind in FAREWELLS:
            self._login.announced = tunnel_health.announced(message) or self._login.announced
            if self.send({"type": "ack", "of": kind}):
                self._controls.leaving(self, self._login)
        elif kind == "diagnostics":
            self._controls.diagnostics_received(self.tunnel_id, message)

    def send(self, message: dict[str, Any]) -> bool:
        """Write *message*; False when the channel can take nothing more.

        Never raises: the gateway's heartbeat sends ``removed`` on its way to
        closing a login, and a channel the machine half closed would end it.
        """
        if self._chan is None or not self._open:
            return False
        try:
            self._chan.write(encode(message))
        except Exception as e:
            self._open = False
            logger.info("Control channel of tunnel %s took no more: %r", self.tunnel_id, e)
            return False
        return True

    async def close_when_gone(self, close: Callable[[], None]) -> None:
        """Call *close* once the channel is gone, as a told helper closes it,
        or after a short wait: closing the login aborts its transport with
        whatever it still holds, ``removed`` included."""
        try:
            async with asyncio.timeout(_TOLD_WAIT_S):
                await self.closed.wait()
        except TimeoutError:
            pass
        close()

    def eof_received(self) -> bool:
        # Returning False closes the channel, so nothing more is written to it.
        self._open = False
        return False

    def connection_lost(self, exc: Optional[Exception]) -> None:
        self._open = False
        self.closed.set()
