"""A machine's control channel: the ``langalpha-control`` subsystem its helper
runs once on its tunnel's login, after the forward, beside it.

Both sides write one JSON object per line. The messages are fixed by example
in ``helper/contract/control-from-helper`` and ``control-from-gateway``; a type
the reader does not know is ignored, so either side can add one first.

What the helper says is written to its tunnel's row; what the gateway sends
it is built from that row, whether on a hello or because a worker changed
the row and kicked the gateway (``ssh_tunnel_health.KICKS``), so the row is the one
place a choice or an ask lives.

A tunnel may hold overlapping logins, and its row's health is always the
whole word of one of them: the login dials go to, or with none up the last
one they went to. Each login keeps its helper's latest word, and the row is
rewritten from it whenever that word changes, dials move, or a connect
clears the row, so no edge between two logins leaves another's word, or
none, standing.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone
from collections.abc import Awaitable, Callable, Coroutine, Iterable
from typing import TYPE_CHECKING, Any, Optional
from uuid import uuid4

import asyncssh
from pydantic import ValidationError

from src.config.settings import ssh_gateway_wss_offer
from src.server.contracts import tunnel_health
from src.server.database import helper_inventory
from src.server.database import ssh_tunnel_health as health_db
from src.server.database.ssh_tunnel_health import KICKS, KICK_INVENTORY, KICK_SETTINGS
from src.server.models.computer_ssh import ComputerSSHCheck, SystemDependencies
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
# A login's word, as it is written: its helper's latest of each, in this
# order, a farewell standing for either.
_WORD = ("hello", "state", "farewell")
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
# A worker's ask that cannot reach the gateway's listener is lost; the
# listener connects again after this.
_LISTEN_RETRY_S = 5
# The pauses before a failed read or write of a tunnel's row is tried again,
# the last repeated for as long as the tunnel is held; a write for a tunnel
# no longer held gets each once.
_RETRY_S = (1, 2, 4, 8, 16, 30)
# What a read that gave up returns, which no row's answer is.
_UNREAD: Any = object()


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
    holds a forward of (``tunnels``).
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
        # Whose word each tunnel's row holds: the channel of the login dials
        # go to, kept once none is up, None for a login with no channel.
        self._standing: dict[str, Optional[ControlSession]] = {}
        # What the row was last written with (``ControlSession.word_key``),
        # None once a connect cleared it; and the tunnels being written.
        self._written: dict[str, Any] = {}
        self._writing: set[str] = set()
        # Diagnostics being written, by tunnel and ask; the same again
        # meanwhile is dropped.
        self._diagnosing: set[tuple[str, str]] = set()
        # Channels with settings being read, and whether a kick came meanwhile.
        self._settling: dict[ControlSession, bool] = {}

    # -- What a helper says ------------------------------------------------------

    def _standing_of(self, tunnel_id: str) -> Optional[ControlSession]:
        login = self._login_of(tunnel_id)
        if login is not None:
            self._standing[tunnel_id] = login.control
        return self._standing.get(tunnel_id)

    def sync(self, tunnel_id: str) -> None:
        """Write the tunnel's row anew if it does not hold the word of the
        login that speaks for the machine; called when a helper says
        something, when dials move, and after a connect clears the row."""
        session = self._standing_of(tunnel_id)
        if tunnel_id in self._writing:
            return
        wanted = session.word_key() if session is not None else None
        if wanted != self._written.get(tunnel_id):
            self._writing.add(tunnel_id)
            self._spawn(self._write(tunnel_id))
        elif tunnel_id not in self._tunnels() and not self._lock(tunnel_id).locked():
            # Nothing is up, none is connecting, and the last word is
            # written: nothing is kept. A connect in flight holds the lock,
            # and may yet clear the row, which the last word then outlives.
            self._standing.pop(tunnel_id, None)
            self._written.pop(tunnel_id, None)

    def connected(self, tunnel_id: str, *, cleared: bool = True) -> None:
        """A connect cleared the tunnel's row, under its lock, so the word
        that speaks now is written again. One whose write failed may have
        cleared it or not (``cleared`` False): the word is written again as
        the same login's, so a row left as it was keeps its since."""
        if cleared:
            self._written.pop(tunnel_id, None)
        elif (written := self._written.get(tunnel_id)) is not None:
            self._written[tunnel_id] = (written[0], 0)
        self.sync(tunnel_id)

    async def _write(self, tunnel_id: str) -> None:
        """Write the row until it holds the standing word, under the
        tunnel's lock, its connect and liveness writes also taking it. A
        failed write is tried again after a pause with the lock let go: a
        hello lost to a passing database error would leave a current helper
        read as out of date until it next said anything."""
        tries = 0
        try:
            while True:
                async with self._lock(tunnel_id):
                    failed = await self._write_now(tunnel_id)
                if failed is None:
                    break
                if self._login_of(tunnel_id) is None and tries >= len(_RETRY_S):
                    logger.warning("Could not record what tunnel %s said: %r", tunnel_id, failed)
                    self._standing.pop(tunnel_id, None)
                    self._written.pop(tunnel_id, None)
                    return
                pause = _RETRY_S[min(tries, len(_RETRY_S) - 1)]
                tries += 1
                log = logger.warning if tries == len(_RETRY_S) else logger.info
                log("Could not record what tunnel %s said yet: %r", tunnel_id, failed)
                await asyncio.sleep(pause)
        finally:
            self._writing.discard(tunnel_id)
        # Nothing it wrote is left to do; with nothing up, this lets it go.
        self.sync(tunnel_id)

    async def _write_now(self, tunnel_id: str) -> Optional[Exception]:
        """Write the standing word until the row holds it; the error a write
        failed with, or None."""
        while True:
            session = self._standing_of(tunnel_id)
            wanted = session.word_key() if session is not None else None
            written = self._written.get(tunnel_id)
            if wanted == written:
                return None
            try:
                # Bounded and under the pool's share, since every machine
                # says hello at once after a restart and this holds the
                # tunnel's lock its liveness writes also take.
                async with asyncio.timeout(_ROW_TIMEOUT_S), self._lookups:
                    await health_db.record_control(
                        tunnel_id,
                        session.word() if session is not None else [],
                        continues=written is not None and written[0] is session,
                        held=self._login_of(tunnel_id) is not None,
                    )
            except Exception as e:
                return e
            self._written[tunnel_id] = wanted

    def hello(self, session: ControlSession) -> None:
        """Reconcile settings and pending probes after a missed kick."""
        self._spawn(self._send_settings(session))
        self._spawn(self._send_collect(session))
        if session.inventory_capable:
            self._spawn(self._send_inventory(session))

    def leaving(self, session: ControlSession) -> None:
        """A machine was told its farewell was heard, and closes its tunnel
        now; one whose close never comes, its link gone first, is closed for
        it, so dials stop going to a machine that is asleep. What it
        announced is the close's cause."""
        self._spawn(session.close_when_gone(lambda: session.login.close(None)))

    def diagnostics_received(self, tunnel_id: str, message: dict) -> None:
        ask_id = message.get("id")
        if not isinstance(ask_id, str) or (tunnel_id, ask_id) in self._diagnosing:
            logger.info("Tunnel %s sent diagnostics nobody is waiting on", tunnel_id)
            return
        self._diagnosing.add((tunnel_id, ask_id))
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
            self._diagnosing.discard((tunnel_id, ask_id))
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
        *session* is closed or no longer the channel its tunnel is told
        things on. A failed read is tried again after a pause, for as long as
        it is: a kick is taken once, so a read lost to a database error would
        leave the owner's choice or ask unsent until the machine next said hello."""
        tunnel_id = session.tunnel_id
        tries = 0
        while True:
            try:
                async with asyncio.timeout(_ROW_TIMEOUT_S), self._lookups:
                    return await read(tunnel_id)
            except Exception as e:
                failed = e
            if not session.is_open or self.session_of(tunnel_id) is not session:
                logger.warning("Could not read tunnel %s's %s: %r", tunnel_id, what, failed)
                return _UNREAD
            pause = _RETRY_S[min(tries, len(_RETRY_S) - 1)]
            tries += 1
            log = logger.warning if tries == len(_RETRY_S) else logger.info
            log("Could not read tunnel %s's %s yet: %r", tunnel_id, what, failed)
            await asyncio.sleep(pause)

    async def _settings(self, session: ControlSession) -> Optional[dict]:
        """The ``settings`` a machine is sent, from its tunnel's row, where
        the deployment's API is and the WebSocket route it offers, which a
        machine paired before the offer learns only here; None with nothing to
        tell, and ``_UNREAD`` when the row could not be read, since settings
        without the owner's choice would read to the helper as no choice."""
        keep_awake = await self._read(session, "settings", health_db.tunnel_keep_awake)
        if keep_awake is _UNREAD:
            return _UNREAD
        settings: dict = {"type": "settings"}
        if api := helper_api():
            settings["api"] = api
        if wss := ssh_gateway_wss_offer():
            settings.update([wss])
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

    async def _send_inventory(self, session: ControlSession) -> None:
        if not session.inventory_capable:
            return
        # Serialize reads so a slow reconciliation cannot supersede a newer kick.
        async with session.inventory_lock:
            ask = await self._read(session, "inventory", helper_inventory.pending)
        pending = session.inventory_request
        if (
            not isinstance(ask, str)
            or (pending and pending[0] == ask)
            or self.session_of(session.tunnel_id) is not session
        ):
            return
        # A database generation is predictable and shared across logins.
        # Challenge each delivery separately so a saved signature cannot replay.
        challenge = str(uuid4())
        if session.send({"type": KICK_INVENTORY, "id": challenge}):
            session.inventory_request = (ask, challenge)

    def inventory_received(self, session: ControlSession, message: dict) -> None:
        pending = session.inventory_request
        if not pending or message.get("id") != pending[1]:
            return
        ask, challenge = pending
        # If dials move back to this login, reconciliation can ask it again.
        session.inventory_request = None
        if self.session_of(session.tunnel_id) is not session:
            return
        body, signature = message.get("report"), message.get("signature")
        report = {}
        if isinstance(body, str) and isinstance(signature, str):
            try:
                SystemDependencies.model_validate_json(body, strict=True)
                report = {"id": challenge, "report": body, "signature": signature}
            except ValidationError:
                logger.warning("Invalid inventory from tunnel %s", session.tunnel_id)
        self._spawn(self._record_inventory(session, ask, report))

    async def _record_inventory(
        self, session: ControlSession, ask: str, report: dict
    ) -> None:
        def is_current() -> bool:
            return self.session_of(session.tunnel_id) is session

        # Retry a transient write once. The row rejects an expired, superseded
        # or already completed generation, even after an ambiguous commit.
        for delay in (0, _RETRY_S[0]):
            if delay:
                await asyncio.sleep(delay)
            try:
                async with asyncio.timeout(_ROW_TIMEOUT_S), self._lookups:
                    if is_current():
                        await helper_inventory.complete(
                            session.tunnel_id, ask, report, is_current=is_current
                        )
                return
            except Exception:
                logger.warning(
                    "Could not store inventory for tunnel %s",
                    session.tunnel_id,
                    exc_info=True,
                )

    def kicked(self, payload: str) -> None:
        """A worker's kick, as its NOTIFY carried it: send the tunnel's
        machine its settings or a pending request.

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
        if not isinstance(send, str) or send not in KICKS:
            logger.warning("Ignored a control request to send %r", send)
            return
        session = self.session_of(tunnel_id)
        if session is None:
            logger.info("Tunnel %s was kicked with no control channel", tunnel_id)
        elif send == KICK_INVENTORY:
            self._spawn(self._send_inventory(session))
        elif send == KICK_SETTINGS:
            self._spawn(self._send_settings(session))
        else:
            self._spawn(self._send_collect(session))

    def reconcile(self) -> None:
        """Send every machine with a control channel what a kick would: its
        settings and pending requests, as the rows now say.
        A machine with nothing to be told is sent nothing, and one whose ask
        it already has answers it once: the second answer finds no ask."""
        for tunnel_id in list(self._tunnels()):
            self.reconcile_tunnel(tunnel_id)

    def reconcile_tunnel(self, tunnel_id: str) -> None:
        """Send one tunnel's machine what :meth:`reconcile` sends each."""
        session = self.session_of(tunnel_id)
        if session is not None:
            self.hello(session)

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

    What the helper says of itself is kept here as its word, which
    :class:`Controls` writes as the tunnel's health while this login speaks
    for the machine, and why it is going to its login, which ends with that
    cause; what the gateway sends reaches the helper through :meth:`send`.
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
        self.inventory_capable = False
        self.inventory_lock = asyncio.Lock()
        self.inventory_request: tuple[str, str] | None = None
        # Its helper's latest hello, state and farewell, each with when it
        # was heard (``_WORD``), and how many it has said: written whole, so
        # this login's word never mixes with another's.
        self._word: dict[str, dict] = {}
        self._said = 0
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

    def _stop_sending(self) -> None:
        self._open = False
        if self.inventory_capable:
            self.inventory_capable = False
            self.inventory_request = None
            # Let the same connection's forward close first on a full teardown.
            asyncio.get_running_loop().call_soon(self._withdraw_inventory)

    def _withdraw_inventory(self) -> None:
        if self.login.forward is None:
            return
        # The forward survived. Let the usual health writer select the login.
        self._word["hello"].pop("inventory_v1", None)
        self._said += 1
        self._controls.sync(self.tunnel_id)

    def _hang_up(self, why: str) -> None:
        logger.info("Closing the control channel of tunnel %s: %s", self.tunnel_id, why)
        assert self._chan is not None
        self._stop_sending()
        self._buffer = b""
        self._chan.close()

    @property
    def is_open(self) -> bool:
        return self._open

    def word(self) -> list[dict]:
        """What its helper said of itself, as the tunnel's health is folded
        from it: each with when it was heard (``heard_at``), where a run's
        start falls however late the write."""
        return [self._word[kind] for kind in _WORD if kind in self._word]

    def word_key(self) -> Any:
        """What tells one word of this login's from another; None before it
        says anything."""
        return (self, self._said) if self._said else None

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
            self.inventory_capable = (
                message.get("inventory_v1") is True and message.get("os") == "linux"
            )
        if kind in HEALTH_MESSAGES:
            heard = {**message, "heard_at": datetime.now(timezone.utc)}
            self._word["farewell" if kind in FAREWELLS else kind] = heard
            self._said += 1
            self._controls.sync(self.tunnel_id)
        if kind == "hello":
            self._controls.hello(self)
        elif kind in FAREWELLS:
            self.login.ending.announce(tunnel_health.announced(message))
            if self.send({"type": "ack", "of": kind}):
                self._controls.leaving(self)
        elif kind == KICK_INVENTORY:
            self._controls.inventory_received(self, message)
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
            self._stop_sending()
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
        self._stop_sending()
        return False

    def connection_lost(self, exc: Optional[Exception]) -> None:
        self._stop_sending()
        self.closed.set()
