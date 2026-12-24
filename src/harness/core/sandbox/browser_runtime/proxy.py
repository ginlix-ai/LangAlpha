"""Where every request the browser makes goes first, so what it may reach is
decided by the address it would connect to rather than by the text of its URL.

Chrome's URL blocklist matches host text and stops only navigations: a page
reaches the same port through another spelling of loopback, the machine's own
address, a name that resolves to it or rebinds to it, or a no-cors fetch or
WebSocket from its own script. Here each request's host is resolved once,
every address it resolves to is checked, and the connection goes to an address
that was checked, never to a second lookup. Chrome sends everything here,
loopback included, which it would otherwise send direct.

Refused: the machine's own service ports at any address that is the machine,
and link-local and cloud metadata at any port, which a person's own machine
may be a cloud VM with. On a cloud computer the default gateway and the Docker
host are too, being what it runs on. The rest of loopback stays open, where the
person's own apps run, and on their own machine so does their network, as other
agents' browsers leave both.
"""

from __future__ import annotations

import asyncio
import ipaddress
import socket
import struct
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Union

from . import daemon, host, proxy_wire
from .host import Host
from .protocol import DOCKER_HOSTS, METADATA_HOSTS
from .proxy_wire import Request, closing, parse_head  # noqa: F401  # its tests read the wire here

IPAddress = Union[ipaddress.IPv4Address, ipaddress.IPv6Address]

_LOG = "proxy.log"
# Chrome opens sockets ahead of use and may leave one quiet for a while.
_IDLE_S = 60.0
_RESOLVE_TIMEOUT_S = 10.0
_PLACES_TTL_S = 30.0
# What a start waits for the proxy to listen before letting the command go on.
_UP_S = 3.0


def _metadata_addresses() -> tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...]:
    # The names among them resolve to link-local addresses, refused already.
    found = []
    for name in METADATA_HOSTS:
        try:
            found.append(ipaddress.ip_network(name))
        except ValueError:
            continue
    return tuple(found)


_ANYWHERE = (
    ipaddress.ip_network("169.254.0.0/16"),
    ipaddress.ip_network("fe80::/10"),
    *_metadata_addresses(),
)
_THIS_NETWORK = ipaddress.ip_network("0.0.0.0/8")

_FIB_TRIE = Path("/proc/net/fib_trie")
_IF_INET6 = Path("/proc/net/if_inet6")
_ROUTE = Path("/proc/net/route")
_IPV6_ROUTE = Path("/proc/net/ipv6_route")


def plain(address: IPAddress) -> IPAddress:
    """The address a connection to *address* reaches: an IPv4-mapped
    (``::ffff:a.b.c.d``) or IPv4-compatible (``::a.b.c.d``) one is that IPv4."""
    if isinstance(address, ipaddress.IPv6Address):
        if address.ipv4_mapped is not None:
            return address.ipv4_mapped
        packed = address.packed
        if packed[:12] == bytes(12) and int(address) > 1:
            return ipaddress.IPv4Address(packed[12:])
    return address


def _address(text: str) -> IPAddress:
    return plain(ipaddress.ip_address(text.split("%", 1)[0]))


@dataclass(frozen=True)
class Places:
    """The addresses that are this machine, those of what it runs on, and the
    ports on it the browser must not reach."""

    own: frozenset[IPAddress] = frozenset()
    hosts: frozenset[IPAddress] = frozenset()
    ports: frozenset[int] = Host().service_ports


def refused(address: IPAddress, port: int, places: Places) -> bool:
    address = plain(address)
    if address in places.hosts or any(address in network for network in _ANYWHERE):
        return True
    this_machine = (
        address.is_loopback
        or address.is_unspecified
        or address in places.own
        or (address.version == 4 and address in _THIS_NETWORK)
    )
    return this_machine and port in places.ports


def _own_addresses() -> set[IPAddress]:
    found: set[IPAddress] = set()
    try:
        # A /32 marked LOCAL under the address it follows is one of ours.
        last = ""
        for line in _FIB_TRIE.read_text().splitlines():
            text = line.strip()
            if text.startswith("|--"):
                last = text[3:].strip()
            elif text.startswith("/32 host LOCAL") and last:
                found.add(_address(last))
    except (OSError, ValueError):
        pass
    try:
        for line in _IF_INET6.read_text().splitlines():
            found.add(plain(ipaddress.IPv6Address(bytes.fromhex(line.split()[0]))))
    except (OSError, ValueError, IndexError):
        pass
    try:
        for *_, sockaddr in socket.getaddrinfo(socket.gethostname(), None, type=socket.SOCK_STREAM):
            found.add(_address(sockaddr[0]))
    except (OSError, ValueError):
        pass
    # The address a connection out would leave from, where /proc says nothing.
    for family, probe in ((socket.AF_INET, "192.0.2.1"), (socket.AF_INET6, "2001:db8::1")):
        try:
            with socket.socket(family, socket.SOCK_DGRAM) as s:
                s.connect((probe, 9))
                found.add(_address(s.getsockname()[0]))
        except (OSError, ValueError):
            pass
    return found


def _host_addresses() -> set[IPAddress]:
    """The default gateway's addresses and the Docker host's."""
    found: set[IPAddress] = set()
    try:
        for line in _ROUTE.read_text().splitlines()[1:]:
            fields = line.split()
            if len(fields) > 2 and fields[1] == "00000000" and int(fields[2], 16):
                found.add(ipaddress.IPv4Address(struct.pack("<I", int(fields[2], 16))))
    except (OSError, ValueError):
        pass
    try:
        for line in _IPV6_ROUTE.read_text().splitlines():
            fields = line.split()
            if len(fields) > 4 and fields[0] == "0" * 32 and fields[1] == "00" and int(fields[4], 16):
                found.add(plain(ipaddress.IPv6Address(bytes.fromhex(fields[4]))))
    except (OSError, ValueError):
        pass
    for name in DOCKER_HOSTS:
        try:
            for *_, sockaddr in socket.getaddrinfo(name, None, type=socket.SOCK_STREAM):
                found.add(_address(sockaddr[0]))
        except (OSError, ValueError):
            pass
    return found


def read_places() -> Places:
    h = host.current()
    # A person's own machine runs on nothing of ours: its gateway is their router.
    hosts = frozenset() if h.own else frozenset(_host_addresses())
    return Places(frozenset(_own_addresses()), hosts, h.service_ports)


class Proxy:
    def __init__(self, places: Places) -> None:
        self.places = places
        self.read_at = time.monotonic()

    async def refresh(self) -> None:
        if time.monotonic() - self.read_at < _PLACES_TTL_S:
            return
        self.read_at = time.monotonic()
        self.places = await asyncio.get_running_loop().run_in_executor(None, read_places)

    async def addresses(self, host: str, port: int) -> list[str] | bytes:
        """The addresses to dial for *host*, or the status to refuse with.
        One refused address refuses the name, so a name cannot point at both."""
        try:
            infos = await asyncio.wait_for(
                asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM),
                _RESOLVE_TIMEOUT_S,
            )
        except (OSError, asyncio.TimeoutError, UnicodeError):
            return b"502 Bad Gateway"
        found: list[str] = []
        for *_, sockaddr in infos:
            try:
                address = ipaddress.ip_address(sockaddr[0].split("%", 1)[0])
            except ValueError:
                return b"403 Forbidden"
            if refused(address, port, self.places):
                return b"403 Forbidden"
            if sockaddr[0] not in found:
                found.append(sockaddr[0])
        return found or b"502 Bad Gateway"

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await proxy_wire.forward(reader, writer, self.connect, idle_s=_IDLE_S)

    async def connect(self, host: str, port: int) -> proxy_wire.Streams | bytes:
        """A connection to *host* at an address checked here, or the status to refuse with."""
        await self.refresh()
        addresses = await self.addresses(host, port)
        if isinstance(addresses, bytes):
            return addresses
        try:
            return await proxy_wire.dial(addresses, port)
        except (OSError, asyncio.TimeoutError):
            return b"502 Bad Gateway"


def ensure() -> bool:
    """Whether the proxy is up, starting it and waiting a moment when it is not.
    A browser that starts without it reaches nothing, which is the safe way to fail."""
    return daemon.ensure("proxy", host.current().proxy_port, _LOG, _UP_S)


def serve() -> int:
    listener = daemon.bind("127.0.0.1", host.current().proxy_port, 256)
    if listener is None:
        return 0

    async def main() -> None:
        proxy = Proxy(await asyncio.get_running_loop().run_in_executor(None, read_places))

        async def tick(up: bool) -> None:
            await proxy.refresh()

        await daemon.serve_while_stream(listener, proxy.handle, proxy_wire.HEAD_LIMIT, tick)

    asyncio.run(main())
    return 0

