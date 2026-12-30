"""Reaching an SSH machine: the addresses the server may dial, the tunnel
gateway for machines it cannot, and one login that trusts only the pinned key.

Every connect is the server's own decision. Nothing on the server's host
vouches for a machine or for the server (``_NO_LOCAL_TRUST``), so a key or
config file there never changes what a computer can reach.
"""

from __future__ import annotations

import asyncio
import errno
import ipaddress
import logging
import socket
import time
import weakref
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, assert_never

import asyncssh
import structlog

from harness.core.sandbox.browser_runtime.protocol import METADATA_HOSTS
from harness.core.sandbox.providers._ssh_algorithms import (
    CLIENT_ALGORITHMS,
    HOST_KEY_ALGS,
    negotiated,
)
from harness.core.sandbox.log_context import context_without_computer
from harness.core.sandbox.providers._ssh_connect_errors import (
    Handshake,
    connect_error,
    reason,
    server_version,
)
from harness.core.sandbox.providers.ssh_errors import (
    GATEWAY_HELPER_MARK,
    GATEWAY_NO_ANSWER,
    GATEWAY_NOT_CONNECTED,
    GATEWAY_PAIRED_ELSEWHERE,
    GATEWAY_STARTING,
    SSHConnectError,
    SSHMachineBusy,
    TunnelAway,
    TunnelAwayReason,
)
from src.config.product import get_product
from src.utils.egress_guard import is_public_address as _egress_public
from src.utils.egress_guard import never_listed
from src.utils.refusals import refused

logger = structlog.get_logger(__name__)

# asyncssh logs every connection and channel it opens at INFO; one line per
# command is noise in a server log. An explicit level set by the deployment is
# left alone.
if logging.getLogger("asyncssh").level == logging.NOTSET:
    logging.getLogger("asyncssh").setLevel(logging.WARNING)

# Refused or reset before the handshake finished: a busy sshd drops new
# connections past MaxStartups, and a retry a moment later gets in.
_CONNECT_RETRY_DELAYS_S = (0.5, 1.5)

# No agent, ssh config, CA store or login but the key handed over: what this
# host holds must never decide what a connection trusts or offers.
_NO_LOCAL_TRUST: dict[str, Any] = {
    "agent_path": None,
    "agent_forwarding": False,
    "config": None,
    "x509_trusted_certs": None,
    "password_auth": False,
    "kbdint_auth": False,
    "gss_auth": False,
    "host_based_auth": False,
}

def _log_negotiated(conn: asyncssh.SSHClientConnection, via: str) -> None:
    """One line per connection on how it is protected, a warning when its key
    exchange is not post-quantum: what was recorded under it can be decrypted
    later by whoever kept the traffic. The server's version names the machines
    whose SSH server needs an update (OpenSSH 9.9 or later)."""
    found = negotiated(conn, peer="server")
    fields = {
        "via": via,
        "kex": found.kex or "unknown",
        "cipher": found.cipher,
        "server_version": found.peer_version,
    }
    if found.post_quantum:
        logger.info("SSH connection made", **fields)
    else:
        logger.warning(
            "SSH connection made without a post-quantum key exchange", **fields
        )


@dataclass(frozen=True)
class SSHTarget:
    """One login on one machine, and how hard to try reaching it.

    ``host_key`` is the pinned OpenSSH line; None only for a probe's first
    contact, which accepts whatever key the machine presents and reports it.
    A probe of a machine that reported its own keys passes them all, one per
    line, and the one it presents is the one pinned.

    ``tunnel`` names the tunnel of a machine that connects out to the
    deployment's gateway rather than being dialed. ``host`` is then only the
    machine's name, and ``port`` its sshd's port on the machine itself.
    """

    host: str
    port: int
    username: str
    host_key: str | None
    key_owner: str
    connect_timeout: float = 10
    # As OpenSSH's ServerAliveCountMax: a machine silent for interval x count
    # seconds is given up on.
    keepalive_interval: float = 15
    keepalive_count_max: int = 3
    # Off, only public addresses are dialed (see ``dial_addresses``).
    allow_private: bool = False
    tunnel: str | None = None

    @property
    def pool_key(self) -> tuple[str, int, str, str | None, str, bool, str | None]:
        # A different pinned key, key owner or address policy is a different
        # trust decision, so it never shares a connection made under the old one.
        return (
            self.host,
            self.port,
            self.username,
            self.host_key,
            self.key_owner,
            self.allow_private,
            self.tunnel,
        )

    @property
    def label(self) -> str:
        return f"{self.username}@{self.host}"


# -- Addresses ------------------------------------------------------------------

# These carry an IPv4 address in their last 32 bits, which a translator on the
# server's network would reach: NAT64's well-known prefix, SIIT's
# IPv4-translated form, and the deprecated IPv4-compatible one (::a.b.c.d).
_CARRY_IPV4 = tuple(
    ipaddress.ip_network(prefix)
    for prefix in ("64:ff9b::/96", "::ffff:0:0:0/96", "::/96")
)


_IP = ipaddress.IPv4Address | ipaddress.IPv6Address


def _metadata_addresses() -> frozenset[_IP]:
    found = set()
    for host in METADATA_HOSTS:
        try:
            found.add(ipaddress.ip_address(host))
        except ValueError:
            continue  # a name, which resolves to link-local
    return frozenset(found)


# The cloud metadata services written as addresses. Those on link-local are
# refused with the rest of it; the others (AWS's IPv6 one, Alibaba's) are not
# link-local, and are refused by address.
_METADATA_ADDRESSES = _metadata_addresses()


def _carried(ip: _IP) -> _IP:
    """The address a connection to *ip* reaches: an IPv6 form that carries an
    IPv4 address reaches that address."""
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped is not None:
            return ip.ipv4_mapped
        if any(ip in prefix for prefix in _CARRY_IPV4):
            return ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)
    return ip


def is_public_address(address: str) -> bool:
    """Whether *address* is one the server may dial without allowing private ones.

    An IPv6 form that carries an IPv4 address is judged by that address, and
    multicast never passes, though Python counts some of it as global. Nor do
    the ranges the egress guard holds non-global (site-local, SRv6 SIDs).
    """
    ip = _carried(ipaddress.ip_address(address))
    return ip.is_global and not ip.is_multicast and _egress_public(ip)


def is_never_dialed(address: str) -> bool:
    """Whether *address* is one the server never dials, private ones allowed or not.

    Link-local is where a cloud's metadata service answers, with the
    credentials of the host the server runs on, so it is refused at any
    port, as are the metadata services' other addresses, any IPv6 form that
    carries one of them, and addresses no machine is at (unspecified, which
    reaches the server itself, and multicast).
    """
    raw = ipaddress.ip_address(address)
    ip = _carried(raw)
    return (
        never_listed(raw)
        or never_listed(ip)
        or ip in _METADATA_ADDRESSES
        or ip.is_unspecified
        or ip.is_multicast
    )


async def dial_addresses(
    host: str, port: int, *, allow_private: bool, timeout: float = 10
) -> list[str]:
    """The addresses to connect to for *host*, every one of them public.

    The server dials the machine from its own network, so a private, loopback
    or link-local address would reach the server's neighbours rather than a
    machine the user brought. A name is resolved here, on every connect, and
    only the addresses that passed are dialed, so a name pointed somewhere
    else later is caught at the next connect. ``allow_private`` passes private
    and loopback addresses too, but never one :func:`is_never_dialed` refuses.

    Raises:
        SSHConnectError: ``unreachable`` when the name does not resolve,
            ``timeout`` when resolving takes longer than *timeout*, and
            ``private_address`` when any address it resolves to is not public,
            or with ``allow_private``, is one never dialed.
    """
    name = host.strip().strip("[]").rstrip(".")
    try:
        addresses = [str(ipaddress.ip_address(name))]
    except ValueError:
        try:
            async with asyncio.timeout(timeout):
                infos = await asyncio.get_running_loop().getaddrinfo(
                    name, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP
                )
        except TimeoutError:
            raise SSHConnectError(
                "timeout", f"Looking up {host} took longer than {int(timeout)} seconds."
            ) from None
        except OSError:
            raise SSHConnectError(
                "unreachable",
                f"{host} could not be found. Check the name, or enter the "
                "machine's IP address.",
            ) from None
        addresses = list(dict.fromkeys(str(info[4][0]) for info in infos))
        if not addresses:
            raise SSHConnectError("unreachable", f"{host} could not be found.")
    # Every address must pass: a name that maps to one public and one private
    # address is an attack shape, not a configuration.
    what = "is" if addresses == [name] else "points to"
    if allow_private:
        if any(is_never_dialed(a) for a in addresses):
            refused(
                logger,
                "ssh.address",
                "SSH connection to %s refused: it resolves to %s, which holds a "
                "link-local or cloud metadata address, never dialed even with "
                "sandbox.ssh.allow_private_addresses on",
                host,
                ", ".join(addresses[:6]),
                key=host,
            )
            raise SSHConnectError(
                "private_address",
                f"{host} {what} a link-local or cloud metadata address, which "
                "this server never connects to.",
            )
        return addresses
    if not all(is_public_address(a) for a in addresses):
        refused(
            logger,
            "ssh.address",
            "SSH connection to %s refused: it resolves to %s, not every one a "
            "public address; sandbox.ssh.allow_private_addresses allows private "
            "ones",
            host,
            ", ".join(addresses[:6]),
            key=host,
        )
        raise SSHConnectError(
            "private_address",
            f"{host} {what} a private or local address. This server connects "
            "only to machines at a public address.",
        )
    return addresses


# -- The tunnel gateway -------------------------------------------------------

# The login the server's workers use at the gateway, which may only open
# connections to machines; a machine logs in as its tunnel's id.
GATEWAY_DIALER = "dial"
# How long the gateway waits for a machine to answer a channel open before it
# answers GATEWAY_NO_ANSWER.
GATEWAY_CHANNEL_OPEN_TIMEOUT_S = 15
# A tunneled login's whole connect: past the gateway's wait, so the gateway's
# own answer arrives rather than the worker giving up first, with room for the
# handshake's round trips over a slow link.
TUNNELED_CONNECT_TIMEOUT_S = GATEWAY_CHANNEL_OPEN_TIMEOUT_S + 15
_GATEWAY_CONNECT_TIMEOUT_S = 10
_GATEWAY_DOWN = (
    "The tunnel that machines connect through is not answering right now. "
    "Try again in a moment."
)


@dataclass(frozen=True)
class GatewayAccess:
    """How this process reaches the deployment's tunnel gateway."""

    host: str
    port: int
    host_key: str  # the gateway's public host key line, the one pinned
    dialer_key: str  # OpenSSH private key text of the dialer login


GatewayLoader = Callable[[], Awaitable[GatewayAccess]]

# Set once per worker by the server, like the client key loader.
_gateway_loader: GatewayLoader | None = None


def set_gateway_loader(loader: GatewayLoader | None) -> None:
    """Register how this worker learns the gateway's address and keys."""
    global _gateway_loader
    _gateway_loader = loader


class _Gateway:
    """This loop's one connection to the gateway, carrying every tunneled dial.

    Each machine reached through it is a channel on the connection, so a
    hundred tunneled computers cost the gateway one login per worker.
    """

    def __init__(self) -> None:
        self._conn: asyncssh.SSHClientConnection | None = None
        self._dialing: asyncio.Future[asyncssh.SSHClientConnection] | None = None
        self._silent_until = 0.0

    async def connection(self) -> asyncssh.SSHClientConnection:
        """The open connection, or one dial shared by every caller waiting.

        Shared, failure included: when the gateway connection drops, every
        tunneled call in flight asks at once, and a gateway that does not
        answer should cost them one connect timeout, not one each in turn.
        A dial that timed out answers for one more connect timeout, so the
        retries above it fail at once rather than each wait as long again.
        """
        conn = self._conn
        if conn is not None and not conn.is_closed():
            return conn
        if self._dialing is None:
            if time.monotonic() < self._silent_until:
                raise SSHConnectError("gateway_unreachable", _GATEWAY_DOWN)
            # Every tunneled computer's, so named for none.
            self._dialing = asyncio.get_running_loop().create_task(
                self._dial(), context=context_without_computer()
            )
            self._dialing.add_done_callback(self._dialed)
        return await asyncio.shield(self._dialing)

    def _dialed(self, dialing: asyncio.Future[asyncssh.SSHClientConnection]) -> None:
        self._dialing = None
        if dialing.cancelled():
            return
        exc = dialing.exception()
        if exc is None:
            self._conn = dialing.result()
        elif isinstance(exc.__cause__, TimeoutError):
            # Not a refusal, which a gateway restarting answers for a second
            # or so before it is back.
            self._silent_until = time.monotonic() + _GATEWAY_CONNECT_TIMEOUT_S

    def drop(self, conn: asyncssh.SSHClientConnection) -> None:
        if self._conn is conn:
            self._conn = None
        conn.abort()

    @staticmethod
    async def _dial() -> asyncssh.SSHClientConnection:
        loader = _gateway_loader
        if loader is None:
            raise SSHConnectError(
                "gateway_unreachable",
                "This machine connects through a tunnel, and this server has "
                "no tunnel gateway configured.",
            )
        access = await loader()
        try:
            host_key = asyncssh.import_public_key(access.host_key)
            conn = await asyncssh.connect(
                access.host,
                access.port,
                username=GATEWAY_DIALER,
                known_hosts=([host_key], [], []),
                server_host_key_algs=_pinned_host_key_algs(
                    [host_key], where=f"the tunnel gateway {access.host}:{access.port}"
                ),
                client_keys=[asyncssh.import_private_key(access.dialer_key)],
                **_NO_LOCAL_TRUST,
                **CLIENT_ALGORITHMS,
                connect_timeout=_GATEWAY_CONNECT_TIMEOUT_S,
                keepalive_interval=15,
                keepalive_count_max=2,
            )
        except (OSError, asyncssh.Error, TimeoutError) as e:
            # The address and the reason are the operator's; the machine's
            # owner is told only that the tunnel is down.
            logger.warning(
                "Could not reach the tunnel gateway",
                address=f"{access.host}:{access.port}",
                error=(
                    f"no answer within {_GATEWAY_CONNECT_TIMEOUT_S}s"
                    if isinstance(e, TimeoutError)
                    else reason(e)
                ),
            )
            raise SSHConnectError("gateway_unreachable", _GATEWAY_DOWN) from e
        _log_negotiated(conn, "gateway")
        return conn


_gateways: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _Gateway] = (
    weakref.WeakKeyDictionary()
)


def _gateway() -> _Gateway:
    """The running loop's gateway connection. Connections never cross event loops."""
    loop = asyncio.get_running_loop()
    found = _gateways.get(loop)
    if found is None:
        found = _gateways[loop] = _Gateway()
    return found


def _busy(target: SSHTarget) -> SSHMachineBusy:
    return SSHMachineBusy(
        f"{target.host or 'The machine'} did not answer in time. It may be "
        "asleep or on a slow network.",
    )


def _when(since: datetime) -> str:
    # A timestamptz comes back in the session's zone, so it is turned to UTC
    # before it is labelled so; a naive one is already UTC.
    if since.tzinfo is None:
        since = since.replace(tzinfo=timezone.utc)
    since = since.astimezone(timezone.utc)
    return f"{since:%H:%M} UTC on {since:%b} {since.day}"


def _away_sentence(name: str | None, away: TunnelAway) -> str:
    """The owner's sentence for a machine whose helper said why it is away,
    or that has said nothing for a while. ``name`` is the machine's, or None
    for one known by no name of its own."""
    subject, named = (name, name) if name else ("The machine", "the machine")
    product = get_product().name
    at = f" at {_when(away.since)}" if away.since else ""
    since = f" since {_when(away.since)}" if away.since else ""
    # The app's helper is not on the Mac's PATH and needs its folder named, so
    # its owner is sent to the checks the app already shows.
    checks = (
        "Its checks are in the computer's details."
        if away.helper
        else "Run langalpha-helper doctor there."
    )
    match away.reason:
        case TunnelAwayReason.ASLEEP:
            return f"{subject} has been asleep{since}. It reconnects when it wakes."
        case TunnelAwayReason.SHUT_DOWN:
            return f"{subject} shut down{at}. It reconnects when it starts again."
        case TunnelAwayReason.STOPPED:
            # A Mac's shutdown says this too: macOS tells the helper nothing
            # of why it is stopped, so the sentence holds for either.
            return (
                f"{subject} went offline{at}: its {product} helper stopped. It "
                "reconnects when the helper starts again; a Mac that restarted "
                "starts it once someone logs in."
            )
        case TunnelAwayReason.UPDATING:
            return f"{subject} is updating its {product} helper and reconnects in a moment."
        case TunnelAwayReason.REMOVED:
            return (
                f"{product}'s helper was removed from {named}{at}. Reconnect it "
                "from the computer's details to add it back."
            )
        case TunnelAwayReason.BLOCKED:
            return (
                f"{subject} is on but cannot reach {product}'s connection server, so its "
                f"network may block it. {checks}"
            )
        case TunnelAwayReason.FAILING:
            return f"{subject} is on, but its connection to {product} keeps failing. {checks}"
        case TunnelAwayReason.SILENT:
            if away.helper:
                look = (
                    f"If it is on, check that {product} is still installed there with "
                    "Remote control on, or, on Linux, reconnect it from the computer's details."
                )
            else:
                look = "If it is on, check that it has internet; it reconnects by itself."
            return f"No word from {named}{since}. It may be off or offline. {look}"
        case _:
            assert_never(away.reason)


def _away_of(reason: str) -> TunnelAway | None:
    """Why the gateway said the tunnel is down, from its refusal; None for
    the bare refusal, a reason this worker does not know, or one that does
    not parse, which all read as not connected."""
    words = reason[len(GATEWAY_NOT_CONNECTED) :].split()
    helper = len(words) == 3 and words[2] == GATEWAY_HELPER_MARK
    if len(words) != 2 and not helper:
        return None
    try:
        away = TunnelAwayReason(words[0])
    except ValueError:
        return None
    since = None
    if words[1].isdigit():
        since = datetime.fromtimestamp(int(words[1]), timezone.utc)
    return TunnelAway(reason=away, since=since, helper=helper)


def not_connected_error(
    name: str | None = None,
    *,
    computer_id: str | None = None,
    away: TunnelAway | None = None,
) -> SSHConnectError:
    """What a dial through the gateway gets for a machine whose tunnel is down,
    worded for why when ``away`` says; ``name`` as for :func:`_away_sentence`."""
    if away is not None:
        sentence = _away_sentence(name, away)
    else:
        sentence = (
            f"{name or 'The machine'} is not connected. It connects by itself "
            "whenever it is on and online, so check that it is awake and has "
            "internet."
        )
    return SSHConnectError("not_connected", sentence, computer_id=computer_id, away=away)


def _tunnel_error(target: SSHTarget, exc: asyncssh.ChannelOpenError) -> SSHConnectError:
    name = target.host or "The machine"
    if exc.reason == GATEWAY_PAIRED_ELSEWHERE:
        return SSHConnectError(
            "paired_elsewhere",
            f"{name} is now connected to another {get_product().name} account or server. "
            "Reconnect it to use it here.",
        )
    if exc.reason == GATEWAY_NOT_CONNECTED or exc.reason.startswith(
        GATEWAY_NOT_CONNECTED + " "
    ):
        return not_connected_error(target.host or None, away=_away_of(exc.reason))
    if exc.reason == GATEWAY_NO_ANSWER:
        return _busy(target)
    if exc.reason == GATEWAY_STARTING:
        return SSHConnectError("gateway_unreachable", _GATEWAY_DOWN)
    # The machine's own end refused the open: its sshd is off or turned the
    # connection away. It answered, so it is not away, and its owner fixes it.
    return SSHConnectError(
        "refused",
        f"{name} is connected, but its SSH server did not take the connection "
        f"({exc.reason or 'refused'}). On a Mac, check that Remote Login is on "
        "in System Settings, General, Sharing.",
    )


async def _through_gateway(
    target: SSHTarget, options: dict[str, Any]
) -> asyncssh.SSHClientConnection:
    """Log in to the machine's own sshd over a channel through the gateway.

    The gateway only relays bytes: the handshake, the pinned host key and the
    owner's key are between this process and the machine. A gateway
    connection that died while idle is found out by the channel it fails to
    open, and dialed again once; one that closes under that dial too is a
    gateway not answering, never the machine refusing.
    """
    gateway = _gateway()
    closed: BaseException | None = None
    for _ in range(2):
        conn = await gateway.connection()
        handshake = Handshake()
        try:
            machine = await asyncssh.connect(
                target.tunnel or "",
                target.port,
                tunnel=conn,
                client_factory=lambda: handshake,
                **options,
            )
        except (OSError, asyncssh.Error, TimeoutError) as e:
            # A connection that is closing refuses new channels a loop turn
            # before it reads as closed.
            await asyncio.sleep(0)
            if conn.is_closed():
                # Including a ChannelOpenError: asyncssh answers a channel
                # asked of a connection already gone with one.
                gateway.drop(conn)
                closed = e
                continue
            if isinstance(e, asyncssh.ChannelOpenError):
                raise _tunnel_error(target, e) from e
            if isinstance(e, TimeoutError):
                # The gateway answers every open itself within
                # GATEWAY_CHANNEL_OPEN_TIMEOUT_S, a machine that does not
                # answer included (GATEWAY_NO_ANSWER), so a dial that ran out
                # the clock was held up between this process and the gateway,
                # or in a handshake the machine did answer. Neither says the
                # machine is away.
                raise SSHConnectError("gateway_unreachable", _GATEWAY_DOWN) from e
            raise connect_error(
                target, e, handshake, options["client_keys"][0]
            ) from e
        _log_negotiated(machine, "tunnel")
        return machine
    raise SSHConnectError("gateway_unreachable", _GATEWAY_DOWN) from closed


# -- Connecting -----------------------------------------------------------------


def _pinned_host_key_algs(
    keys: list[asyncssh.SSHKey], *, where: str = ""
) -> list[str]:
    """The pinned keys' algorithms in first contact's order of preference.

    asyncssh would take them in the order the keys are listed, so a machine
    pinned by all its keys would be held to whichever its pairing read first.
    Only those first contact accepts: a pinned RSA key is asked for its SHA-2
    signatures, never ``ssh-rsa``.

    Raises:
        SSHConnectError: ``unsupported`` when no pinned key can sign with one
            of them, as a DSA key cannot.
    """
    offered = {alg.decode() for key in keys for alg in key.sig_algorithms}
    preferred = [alg for alg in HOST_KEY_ALGS if alg in offered]
    if not preferred:
        refused(
            logger,
            "ssh.host_key_algorithm",
            "SSH connection to %s refused: its pinned host key (%s) signs with "
            "none of the host key algorithms this server allows [%s] "
            "(harness/core/sandbox/providers/_ssh_algorithms.py)",
            where or "a machine",
            ", ".join(sorted({key.get_algorithm() for key in keys})),
            ", ".join(HOST_KEY_ALGS),
            key=where or None,
        )
        raise SSHConnectError(
            "unsupported",
            "The machine's pinned host key is of a kind too weak to trust "
            f"({', '.join(sorted({key.get_algorithm() for key in keys}))}). Give "
            "its SSH server an Ed25519 key, then reconnect the computer to it.",
        )
    return preferred


def _retryable_connect(exc: BaseException) -> bool:
    if isinstance(exc, (asyncssh.PermissionDenied, asyncssh.HostKeyNotVerifiable)):
        return False
    return isinstance(exc, (ConnectionResetError, asyncssh.ConnectionLost))


def _try_next_address(exc: BaseException) -> bool:
    """Whether another of the machine's addresses may connect where this did not.

    A timeout counts: as with OpenSSH's ConnectTimeout, each address gets its
    own, so an IPv6 route that drops packets does not hide a working IPv4 one.
    """
    return isinstance(exc, (ConnectionRefusedError, TimeoutError)) or (
        isinstance(exc, OSError)
        and exc.errno
        in (errno.EHOSTUNREACH, errno.ENETUNREACH, errno.EADDRNOTAVAIL, errno.ETIMEDOUT)
    )


async def connect(target: SSHTarget, private_key: str) -> asyncssh.SSHClientConnection:
    """Open and authenticate one connection, trusting only the pinned host key.

    Nothing on this host is consulted: no ssh config, no known_hosts, no
    agent, no default keys. The machine's next address is tried when one is
    refused, has no route or does not answer in time, a reset connect is
    retried briefly, and an auth or host key failure never is. A target with
    a tunnel is reached through the gateway instead of being dialed.

    Raises:
        SSHConnectError: The connection could not be made, or the machine's
            address is not one ``dial_addresses`` allows.
        ValueError: ``private_key`` or ``target.host_key`` is not a key.
    """
    try:
        client_key = asyncssh.import_private_key(private_key)
        known_hosts = (
            (
                [
                    asyncssh.import_public_key(line)
                    for line in target.host_key.splitlines()
                    if line.strip()
                ],
                [],
                [],
            )
            if target.host_key
            else None
        )
    except (asyncssh.KeyImportError, ValueError) as e:
        raise ValueError(f"Invalid SSH key: {e}") from None
    options: dict[str, Any] = {
        **_NO_LOCAL_TRUST,
        **CLIENT_ALGORITHMS,
        "username": target.username,
        "known_hosts": known_hosts,
        "client_keys": [client_key],
        "connect_timeout": target.connect_timeout,
        "server_host_key_algs": (
            _pinned_host_key_algs(
                known_hosts[0], where=f"{target.host} port {target.port}"
            )
            if known_hosts
            else list(HOST_KEY_ALGS)
        ),
        "keepalive_interval": target.keepalive_interval,
        # asyncssh drops the connection on the tick after count_max unanswered
        # ones, one interval later than OpenSSH does for the same number.
        "keepalive_count_max": max(1, target.keepalive_count_max - 1),
    }
    if target.tunnel:
        options["connect_timeout"] = max(
            target.connect_timeout, TUNNELED_CONNECT_TIMEOUT_S
        )
        return await _through_gateway(target, options)
    addresses = await dial_addresses(
        target.host,
        target.port,
        allow_private=target.allow_private,
        timeout=target.connect_timeout,
    )
    delays = iter(_CONNECT_RETRY_DELAYS_S)
    index = 0
    while True:
        handshake = Handshake()
        try:
            conn = await asyncssh.connect(
                addresses[index],
                target.port,
                client_factory=lambda: handshake,
                **options,
            )
        except (OSError, asyncssh.Error, TimeoutError) as e:
            if index + 1 < len(addresses) and _try_next_address(e):
                index += 1
                continue
            failure = connect_error(target, e, handshake, client_key)
            # A reset that was the server refusing every host key type we
            # asked for would only be refused again.
            retry = _retryable_connect(e) and failure.code == "unreachable"
            delay = next(delays, None) if retry else None
            if delay is None:
                raise failure from e
            await asyncio.sleep(delay)
        else:
            _log_negotiated(conn, "direct")
            return conn


# How LangAlpha's helper identifies itself in the SSH handshake. A machine it
# answers for runs no sshd, and keeps the deployment's key in the helper's own
# folder rather than in ~/.ssh/authorized_keys.
HELPER_ID_PREFIX = "SSH-2.0-LangAlphaHelper_"


def answered_by_helper(conn: asyncssh.SSHClientConnection) -> bool:
    """Whether LangAlpha's helper, rather than an sshd, answered the handshake."""
    return server_version(conn).startswith(HELPER_ID_PREFIX)


def host_key_line(conn: asyncssh.SSHClientConnection) -> tuple[str, str]:
    """The key the machine presented, as an OpenSSH line, and its fingerprint."""
    key = conn.get_server_host_key()
    if key is None:  # pragma: no cover - set by every completed handshake
        raise SSHConnectError("unreachable", "The machine presented no host key.")
    line = key.export_public_key("openssh").decode().strip()
    return line, key.get_fingerprint("sha256")


def public_key_of(private_key: str) -> str:
    """The OpenSSH public line of ``private_key``.

    Raises:
        ValueError: ``private_key`` is not a key.
    """
    try:
        key = asyncssh.import_private_key(private_key)
    except (asyncssh.KeyImportError, ValueError) as e:
        raise ValueError(f"Invalid SSH key: {e}") from None
    return key.export_public_key("openssh").decode().strip()
