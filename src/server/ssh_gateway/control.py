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
from collections.abc import Awaitable, Callable, Coroutine, Iterable
from typing import TYPE_CHECKING, Any, Optional

import asyncssh
from pydantic import ValidationError

from src.server.contracts import tunnel_health
from src.server.database import ssh_tunnel_health as health_db
from src.server.database.ssh_tunnel_health import KICK_COLLECT, KICK_SETTINGS
from src.server.models.computer_ssh import ComputerSSHCheck
from src.server.services.ssh_tunnels import helper_api

if TYPE_CHECKING:
    from src.server.ssh_gateway.login import Login

logger = logging.getLogger(__name__)

SUBSYSTEM = "langalpha-control"
# A line past this ends the channel; nothing the helper sends nears it.
LINE_MAX = 64 * 1024
# What a helper says of itself, folded into its tunnel's stored health.
HEALTH_MESSAGES = frozenset({"hello", "state", "sleeping", "stopping"})
# What a helper says just before it closes the tunnel on purpose, which the
# gateway acknowledges so the helper closes knowing it was heard.
FAREWELLS = frozenset({"sleeping", "stopping"})
# What each login keeps of its helper's word, in the order it is written
# again when dials come back to that login; its farewell only ends it.
_KEPT = ("hello", "state")
# How long after a failed write of a machine's diagnostics it is asked again.
_DIAGNOSTICS_RETRY_S = 10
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
# The pauses before a failed write of what a helper said is tried again.
_SAID_RETRY_S = (1, 2, 4, 8, 16)
# The pauses before a failed read of what a machine is sent is tried again,
# the last repeated for as long as the channel it is for stays current.
_READ_RETRY_S = (1, 2, 4, 8, 16, 30)
# What a read that gave up returns, which no row's answer is.
_UNREAD: Any = object()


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
    """A ``diagnostics`` message's checks, as a report's are read, one that
    is not a check left out, and its log lines, capped; whether the lines
    are kept is the ask's (``ssh_tunnel_health.record_diagnostics``)."""
    checks = []
    sent = message.get("checks")
    for item in sent if isinstance(sent, list) else ():
        try:
            checks.append(ComputerSSHCheck.model_validate(item).model_dump())
        except ValidationError:
            continue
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
    which channel a tunnel is told things on (``session_of``): that of the
    login its dials go to, that login (``login_of``), and the tunnels it
    holds a login of (``tunnels``).
    """

    def __init__(
        self,
        *,
        lock: Callable[[str], asyncio.Lock],
        spawn: Callable[[Coroutine[Any, Any, None]], None],
        lookups: asyncio.Semaphore,
        session_of: Callable[[str], Optional[ControlSession]],
        login_of: Callable[[str], Optional[Login]],
        tunnels: Callable[[], Iterable[str]],
    ) -> None:
        self._lock = lock
        self._spawn = spawn
        self._lookups = lookups
        self.session_of = session_of
        self._login_of = login_of
        self._tunnels = tunnels
        # What each tunnel's helper said that is not written yet, with when it
        # came; a tunnel is listed while its write is under way, which takes
        # it all in one.
        self._said: dict[str, list[tuple[float, dict, ControlSession]]] = {}
        # Tunnels with diagnostics being written; another meanwhile is dropped.
        self._diagnosing: set[str] = set()
        # Channels with settings being read, and whether a kick came meanwhile.
        self._settling: dict[ControlSession, bool] = {}

    # -- What a helper says ------------------------------------------------------

    def said(
        self, session: ControlSession, message: dict, heard_at: Optional[float] = None
    ) -> None:
        """Keep what a tunnel's helper said of itself as its stored health.

        Written under the tunnel's lock, after its connect, and what arrives
        while a write is under way goes in the next one together: a hello and
        its state come in the same breath, and two writes on two pooled
        connections may land in either order. ``heard_at`` is when it was
        heard, on the loop's clock, for what was held back until now.
        """
        tunnel_id = session.tunnel_id
        if heard_at is None:
            heard_at = asyncio.get_running_loop().time()
        heard = (heard_at, message, session)
        said = self._said.get(tunnel_id)
        if said is not None:
            said.append(heard)
            del said[:-_SAID_MAX]
            return
        self._said[tunnel_id] = [heard]
        self._spawn(self._write_said(tunnel_id))

    async def _write_said(self, tunnel_id: str) -> None:
        """Write what the tunnel's helper said. A write that fails is kept,
        ahead of what came since, and tried again after a pause with the
        lock let go, while the tunnel still has a control channel: a hello
        lost to a passing database error would leave a current helper read
        as out of date until it next said anything."""
        for pause in (*_SAID_RETRY_S, None):
            async with self._lock(tunnel_id):
                failed = await self._write_said_now(tunnel_id)
                if failed is None:
                    self._said.pop(tunnel_id, None)
                    return
            if pause is None or self.session_of(tunnel_id) is None:
                logger.warning("Could not record what tunnel %s said: %r", tunnel_id, failed)
                self._said.pop(tunnel_id, None)
                return
            logger.info("Could not record what tunnel %s said yet: %r", tunnel_id, failed)
            await asyncio.sleep(pause)

    async def _write_said_now(self, tunnel_id: str) -> Optional[Exception]:
        """Write what is waiting, under the tunnel's lock; the error a write
        failed with, its messages put back first, or None."""
        while said := self._said.get(tunnel_id):
            self._said[tunnel_id] = []
            # Only the login dials go to speaks for the machine, and with no
            # login left what the last one said before it went still stands:
            # what another login said before dials moved is not written.
            dials_to = self._login_of(tunnel_id)
            spoken = [(at, m) for at, m, s in said if dials_to is None or s.login is dials_to]
            if not spoken:
                continue
            try:
                # Bounded and under the pool's share, since every machine
                # says hello at once after a restart and this holds the
                # tunnel's lock its liveness writes also take.
                async with asyncio.timeout(_ROW_TIMEOUT_S), self._lookups:
                    await health_db.record_control(tunnel_id, _aged(spoken))
            except Exception as e:
                self._said[tunnel_id] = (said + self._said[tunnel_id])[-_SAID_MAX:]
                return e
        return None

    def hello(self, session: ControlSession) -> None:
        """Send a machine that said hello its settings, and its owner's ask
        for diagnostics if one waits: a kick that found no channel is lost."""
        self._spawn(self._send_settings(session))
        self._spawn(self._send_collect(session))

    def leaving(self, session: ControlSession) -> None:
        """A machine was told its farewell was heard, and closes its tunnel
        now; one whose close never comes, its link gone first, is closed for
        it, so dials stop going to a machine that is asleep. What it
        announced is the close's cause."""
        self._spawn(session.close_when_gone(lambda: session.login.close(None)))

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
        try:
            checks, log_tail = diagnostics(message)
            async with asyncio.timeout(_ROW_TIMEOUT_S), self._lookups:
                kept = await health_db.record_diagnostics(tunnel_id, ask_id, checks, log_tail)
        except Exception as e:
            logger.warning("Could not record tunnel %s diagnostics: %r", tunnel_id, e)
            # The ask is still waiting and the answer is gone, so the machine
            # is asked again once the database may have come back.
            self._spawn(self._collect_again(tunnel_id))
            return
        finally:
            self._diagnosing.discard(tunnel_id)
        if not kept:
            logger.info("Tunnel %s sent diagnostics nobody asked for", tunnel_id)

    async def _collect_again(self, tunnel_id: str) -> None:
        await asyncio.sleep(_DIAGNOSTICS_RETRY_S)
        session = self.session_of(tunnel_id)
        if session is not None:
            await self._send_collect(session)

    # -- What the gateway sends ----------------------------------------------------

    async def _read(
        self, session: ControlSession, what: str, read: Callable[[str], Awaitable[Any]]
    ) -> Any:
        """*read* of the row of *session*'s tunnel, or ``_UNREAD`` once
        *session* is no longer the channel its tunnel is told things on. A
        failed read is tried again after a pause, for as long as it is: a
        kick is taken once, so a read lost to a database error would leave
        the owner's choice or ask unsent until the machine next said hello."""
        tunnel_id = session.tunnel_id
        tries = 0
        while True:
            try:
                async with asyncio.timeout(_ROW_TIMEOUT_S), self._lookups:
                    return await read(tunnel_id)
            except Exception as e:
                failed = e
            if self.session_of(tunnel_id) is not session:
                logger.warning("Could not read tunnel %s's %s: %r", tunnel_id, what, failed)
                return _UNREAD
            pause = _READ_RETRY_S[min(tries, len(_READ_RETRY_S) - 1)]
            tries += 1
            log = logger.warning if tries == len(_READ_RETRY_S) else logger.info
            log("Could not read tunnel %s's %s yet: %r", tunnel_id, what, failed)
            await asyncio.sleep(pause)

    async def _settings(self, session: ControlSession) -> Optional[dict]:
        """The ``settings`` a machine is sent, from its tunnel's row, and
        where the deployment's API is; None with nothing to tell, and
        ``_UNREAD`` when the row could not be read, since settings without
        the owner's choice would read to the helper as no choice."""
        keep_awake = await self._read(session, "settings", health_db.tunnel_keep_awake)
        if keep_awake is _UNREAD:
            return _UNREAD
        settings: dict = {"type": "settings"}
        if api := helper_api():
            settings["api"] = api
        if keep_awake is not None:
            settings["keep_awake"] = keep_awake
        return settings if len(settings) > 1 else None

    async def _send_settings(self, session: ControlSession) -> None:
        """Send a channel its settings, one read at a time: two reads in
        flight could send in either order and leave the machine on the older
        choice, so a kick during a read only has it read again."""
        if session in self._settling:
            self._settling[session] = True
            return
        self._settling[session] = False
        try:
            while True:
                settings = await self._settings(session)
                if not self._settling[session]:
                    break
                self._settling[session] = False
        finally:
            del self._settling[session]
        if settings is not None and settings is not _UNREAD:
            session.send(settings)

    async def _send_collect(self, session: ControlSession) -> None:
        ask = await self._read(session, "ask for diagnostics", health_db.diagnostics_ask)
        if ask is not None and ask is not _UNREAD:
            session.send({"type": "collect", "id": ask["id"], "logs": ask["logs"]})

    def kicked(self, payload: str) -> None:
        """A worker's kick, as its NOTIFY carried it: send the tunnel's
        machine its settings, or its owner's ask for diagnostics.

        Sent on the channel of the login dials go to now. A login that comes
        up while the row is read is sent both at its own hello, so the kick
        need not follow it there.
        """
        try:
            kick = json.loads(payload)
            tunnel_id, send = str(kick["tunnel_id"]), kick["send"]
        except (ValueError, KeyError, TypeError):
            logger.warning("Ignored an unreadable control request")
            return
        if send not in (KICK_SETTINGS, KICK_COLLECT):
            logger.warning("Ignored a control request to send %r", send)
            return
        session = self.session_of(tunnel_id)
        if session is None:
            logger.info("Tunnel %s was kicked with no control channel", tunnel_id)
        elif send == KICK_SETTINGS:
            self._spawn(self._send_settings(session))
        else:
            self._spawn(self._send_collect(session))

    def reconcile(self) -> None:
        """Send every machine with a control channel what a kick would: its
        settings and its owner's ask for diagnostics, as the rows now say.
        A machine with nothing to be told is sent nothing, and one whose ask
        it already has answers it once: the second answer finds no ask."""
        for tunnel_id in list(self._tunnels()):
            self.reconcile_tunnel(tunnel_id)

    def reconcile_tunnel(self, tunnel_id: str) -> None:
        """Send one tunnel's machine what :meth:`reconcile` sends each."""
        session = self.session_of(tunnel_id)
        if session is not None:
            self._spawn(self._send_settings(session))
            self._spawn(self._send_collect(session))

    def took_over(self, tunnel_id: str) -> None:
        """Dials to the tunnel came back to an older login whose channel is
        open: the newer login's connect cleared what this one's helper said,
        and a kick sent to the newer one is lost with it, so its word is
        written again, as heard, and it is sent what a kick would."""
        session = self.session_of(tunnel_id)
        if session is not None:
            session.speak_kept()
        self.reconcile_tunnel(tunnel_id)

    async def listen(self) -> None:
        """Take the workers' kicks: they NOTIFY, and this process, which
        holds every machine's connection, sends what the row now says. A
        listener that loses its connection connects again, and once it is
        listening rereads every connected machine's row, since a kick sent
        while it was away is lost."""
        while True:
            try:
                async for payload in health_db.control_requests(listening=self.reconcile):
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

    def __init__(self, controls: Controls, login: Login) -> None:
        self._controls = controls
        self.login = login
        self.tunnel_id = login.tunnel_id
        self._chan: asyncssh.SSHServerChannel | None = None
        self._buffer = b""
        self._open = False
        # Set once the channel is gone, which a removed machine's close waits on.
        self.closed = asyncio.Event()
        self._greeted = False
        # The latest hello and state its helper said, with when each was
        # heard: written again when dials come back to this login, since a
        # helper says its state again only when it changes.
        self._kept: dict[str, tuple[float, dict]] = {}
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
        if not self._open:
            # Hung up on: what the machine had in flight is not acted on.
            return
        self._buffer += data
        *lines, self._buffer = self._buffer.split(b"\n")
        if len(self._buffer) > LINE_MAX or any(len(line) > LINE_MAX for line in lines):
            self._hang_up("a line too long")
            return
        lines = [line for line in lines if line.strip()]
        if lines and not self._within_rate(len(lines)):
            self._hang_up("too many lines")
            return
        for line in lines:
            self._receive(line)

    def _hang_up(self, why: str) -> None:
        logger.info("Closing the control channel of tunnel %s: %s", self.tunnel_id, why)
        assert self._chan is not None
        self._open = False
        self._buffer = b""
        self._chan.close()

    def speak_kept(self) -> None:
        """Write this login's latest hello and state again, as heard, the
        hello first: when they were heard is where a run's start falls, so a
        run is not counted twice."""
        for kind in _KEPT:
            if (held := self._kept.get(kind)) is not None:
                self._controls.said(self, held[1], heard_at=held[0])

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
            # A tunnel may have overlapping logins, and only the one dials go
            # to speaks for the machine: an older login's farewell would
            # otherwise overwrite the newer one's connected health.
            if kind in _KEPT:
                self._kept[kind] = (asyncio.get_running_loop().time(), message)
            if self._controls.session_of(self.tunnel_id) is self:
                self._controls.said(self, message)
            else:
                logger.info(
                    "Tunnel %s said %s on a login dials no longer go to",
                    self.tunnel_id,
                    kind,
                )
        if kind == "hello":
            self._controls.hello(self)
        elif kind in FAREWELLS:
            self.login.ending.announce(tunnel_health.announced(message))
            if self.send({"type": "ack", "of": kind}):
                self._controls.leaving(self)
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
