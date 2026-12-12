"""Resolution-time SSRF guard for host-originated egress to user-configured URLs.

``validate_remote_url`` (models/mcp_server.py) is the static write-time policy;
it documents DNS rebinding as an accepted residual because the sandbox is the
caller. Host-side egress (OAuth discovery/DCR/token hops, the egress relay's
vendor dial) has no such excuse: this module resolves the host itself, rejects
any non-global address, and pins the connection to a validated IP — the URL is
rewritten to the IP while TLS SNI and the Host header keep the original
hostname, so a rebinding resolver cannot swap the target between check and
connect.
"""

from __future__ import annotations

import asyncio
import functools
import ipaddress
import logging
import socket
from collections.abc import Mapping
from concurrent.futures import Executor
from dataclasses import dataclass
from urllib.parse import urlsplit, urlunsplit

from src.utils.refusals import refused

logger = logging.getLogger(__name__)

__all__ = [
    "NEVER_LISTED",
    "EgressBlockedError",
    "EgressResolutionError",
    "MCP_PROTOCOL_HEADERS",
    "METADATA_ADDRESSES",
    "PinnedTarget",
    "RESERVED_HEADERS",
    "RESERVED_REQUEST_HEADERS",
    "pin_public_url",
    "resolve_public_ips",
    "resolve_public_ips_sync",
    "strip_configured_headers",
    "strip_reserved_headers",
]

# Headers no caller may supply: framing and hop-by-hop fields belong to the
# client that frames the request, and ``Host`` is the pin itself. A dict is
# case-sensitive where HTTP is not, so a lowercase ``host`` from a config row
# would ride alongside the pinned one and put two on the wire.
RESERVED_REQUEST_HEADERS = frozenset({
    "host",
    "content-length",
    "transfer-encoding",
    "connection",
    "te",
    "upgrade",
    "expect",
    "content-encoding",
})


# Names the MCP protocol owns, on top of the framing ones. Whoever negotiated
# the session frames these, never configuration: a row spelling the version
# desyncs the wire header from the body ``_meta`` it has to match, and one
# spelling a session id forges a session the server never issued.
MCP_PROTOCOL_HEADERS = frozenset({
    "mcp-protocol-version",
    "mcp-method",
    "mcp-name",
    "mcp-session-id",
})

# What a user-configured header map may never carry. The host probe, the egress
# relay and the sandbox runtime each merge a row's headers into a request they
# framed themselves, so all three drop exactly this set. Split any of them and
# the same row probes green on one path and fails on another.
RESERVED_HEADERS = RESERVED_REQUEST_HEADERS | MCP_PROTOCOL_HEADERS


def strip_reserved_headers(headers: Mapping[str, str] | None) -> dict[str, str]:
    """Drop every :data:`RESERVED_REQUEST_HEADERS` key, matched case-folded.

    The transport's own strip, for a map it is about to re-frame. A caller
    holding a *configured* map wants :func:`strip_configured_headers` instead:
    the protocol names this one keeps are ones the transport itself is
    entitled to send.
    """
    return {
        k: v
        for k, v in (headers or {}).items()
        if k.lower() not in RESERVED_REQUEST_HEADERS
    }


def strip_configured_headers(headers: Mapping[str, str] | None) -> dict[str, str]:
    """Drop every :data:`RESERVED_HEADERS` key, matched case-folded."""
    return {
        k: v
        for k, v in (headers or {}).items()
        if k.lower() not in RESERVED_HEADERS
    }


class EgressBlockedError(ValueError):
    """The target host failed egress policy (scheme, resolution, or IP range)."""


class EgressResolutionError(EgressBlockedError):
    """The host resolved to nothing. Unlike a range refusal this can be a
    resolver hiccup, so a caller that retries connection errors may retry it."""


@dataclass(frozen=True)
class PinnedTarget:
    """A URL rewritten to a validated IP, plus what the transport must restore.

    ``url`` carries the IP in the netloc; ``host`` is the original hostname used
    as the TLS ``sni_hostname`` extension so certificate verification still runs
    against the real name. ``authority`` is what the caller must send as the
    ``Host`` header — the hostname plus a non-default port (bracketed for IPv6),
    since a server routing or validating the full authority rejects a bare host.
    """

    url: str
    host: str
    ip: str
    authority: str

    def pinned_kwargs(
        self, headers: Mapping[str, str] | None = None
    ) -> tuple[str, dict[str, str], dict[str, str]]:
        """The (url, headers, extensions) triple that keeps the pin intact.

        Every caller must apply all three together — sending the pinned URL
        without the restored Host/SNI reaches the right IP under the wrong
        name, and sending the original URL re-resolves the hostname.
        """
        sent = strip_reserved_headers(headers)
        sent["Host"] = self.authority
        return self.url, sent, {"sni_hostname": self.host}


# IPv6 ranges that carry an IPv4 address in their last 32 bits, which is where
# a connection to them goes: the NAT64 well-known prefix (a NAT64 gateway on
# the server's network translates it to that IPv4 address there), the
# deprecated IPv4-compatible form, and the IPv4-mapped form a dual-stack socket
# dials as IPv4. ``is_global`` passes the first two whatever they carry.
_EMBEDS_IPV4 = (
    ipaddress.IPv6Network("64:ff9b::/96"),
    ipaddress.IPv6Network("::/96"),
    ipaddress.IPv6Network("::ffff:0:0/96"),
)

# Blocks that are not globally reachable but that ``is_global`` passes on
# Python 3.13 and 3.14 alike, found by checking every IANA special-purpose
# registry entry marked not globally reachable, and the multicast ranges,
# block by block against both. Python's lists trail the registries, so recheck
# on a new registry entry or Python. Local-use NAT64 is listed although both
# refuse it, since that refusal is a recent Python fix.
_NOT_GLOBAL = (
    ipaddress.IPv4Network("192.88.99.0/24"),  # 6to4 relay anycast, deprecated; 6a44 relay (RFC 6751)
    ipaddress.IPv4Network("224.0.0.0/4"),  # multicast
    ipaddress.IPv6Network("64:ff9b:1::/48"),  # local-use NAT64 (RFC 8215)
    ipaddress.IPv6Network("100:0:0:1::/64"),  # dummy prefix (RFC 9780)
    ipaddress.IPv6Network("5f00::/16"),  # SRv6 SIDs (RFC 9602)
    ipaddress.IPv6Network("fec0::/10"),  # site-local, deprecated but still routed where configured
    ipaddress.IPv6Network("ff00::/8"),  # multicast
)


#: Where no listed network ever reaches: link-local, where cloud metadata
#: answers. An operator's list admits private addresses, and one too wide
#: (``10.0.0.0/8`` on a cloud whose metadata the route table puts in reach,
#: or a typo) must still never hand a relayed credential to it.
NEVER_LISTED = (
    ipaddress.IPv4Network("169.254.0.0/16"),
    ipaddress.IPv6Network("fe80::/10"),
)

#: Cloud metadata services that answer outside link-local: AWS's IPv6 one,
#: Google's IPv6 one and Alibaba's. A list may hold the network around one (a
#: VPC's ULA range, CGNAT), so these are refused by address, not by the list.
METADATA_ADDRESSES = frozenset({
    ipaddress.IPv6Address("fd00:ec2::254"),
    ipaddress.IPv6Address("fd20:ce::254"),
    ipaddress.IPv4Address("100.100.100.200"),
})

Network = ipaddress.IPv4Network | ipaddress.IPv6Network
Address = ipaddress.IPv4Address | ipaddress.IPv6Address


def _embedded_ipv4(ip: Address) -> ipaddress.IPv4Address | None:
    if ip.version == 6 and any(ip in net for net in _EMBEDS_IPV4):
        return ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)
    return None


#: IPv6 ranges that carry an IPv4 address elsewhere than their last 32 bits,
#: or under a prefix of the network's own choosing: 6to4 (bits 16-48), Teredo
#: (its server's and its client's), and local-use NAT64, which a network may
#: map anywhere. A list reaching into one could carry link-local past the
#: floor, so none may be listed.
_CARRIES_IPV4 = (
    ipaddress.IPv6Network("2002::/16"),
    ipaddress.IPv6Network("2001::/32"),
    ipaddress.IPv6Network("64:ff9b:1::/48"),
)


def _carried_ipv4(ip: Address) -> list[ipaddress.IPv4Address]:
    if ip.version != 6:
        return []
    carried = [_embedded_ipv4(ip), ip.sixtofour]
    if ip.teredo is not None:
        carried.extend(ip.teredo)
    return [v4 for v4 in carried if v4 is not None]


def never_listed(ip: Address) -> bool:
    """Whether ``ip`` is in :data:`NEVER_LISTED` or :data:`METADATA_ADDRESSES`,
    or carries an address that is. A scope id does not change which address
    it is."""
    ip = type(ip)(int(ip))
    if ip in METADATA_ADDRESSES or any(ip in net for net in NEVER_LISTED):
        return True
    return any(never_listed(v4) for v4 in _carried_ipv4(ip))


def overlaps_never_listed(network: Network) -> bool:
    """Whether a network an operator lists reaches into :data:`NEVER_LISTED`,
    including through the IPv6 forms that carry an IPv4 address."""
    floor: list[Network] = [*NEVER_LISTED, *_CARRIES_IPV4]
    for v4 in (n for n in NEVER_LISTED if n.version == 4):
        for prefix in _EMBEDS_IPV4:
            floor.append(
                ipaddress.IPv6Network(
                    (int(prefix.network_address) | int(v4.network_address), 96 + v4.prefixlen)
                )
            )
    return any(network.version == net.version and network.overlaps(net) for net in floor)


def _listed(ip: Address, networks: tuple[Network, ...]) -> bool:
    return any(ip.version == net.version and ip in net for net in networks)


def is_public_address(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    # is_global covers private/loopback/link-local/reserved/unspecified AND
    # CGNAT; the write-time validator stops there, this adds _NOT_GLOBAL.
    if any(ip in net for net in _NOT_GLOBAL):
        return False
    if ip.version == 6 and any(ip in net for net in _EMBEDS_IPV4):
        embedded = ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)
        return ip.is_global and is_public_address(embedded)
    return ip.is_global


async def resolve_public_ips(
    host: str,
    *,
    port: int = 443,
    allow_non_global: bool = False,
    allowed_networks: tuple[Network, ...] = (),
    executor: Executor | None = None,
) -> list[str]:
    """Resolve ``host`` and return its addresses, rejecting non-global ones.

    The lookup blocks a thread of ``executor``, the loop's default when None.

    Every resolved address must pass — a name that maps to one public and one
    private address is an attack shape, not a configuration.

    ``allowed_networks`` are networks the operator listed: every address may
    then instead be inside one of them, though never in
    :data:`NEVER_LISTED` or :data:`METADATA_ADDRESSES`. A name resolving
    partly inside them and partly outside is refused, as a public and private
    mix is.
    """
    candidate = _candidate(host)
    literal = _literal_ips(host, candidate, allow_non_global, allowed_networks)
    if literal is not None:
        return literal

    loop = asyncio.get_running_loop()
    try:
        infos = await loop.run_in_executor(
            executor,
            functools.partial(
                socket.getaddrinfo,
                candidate,
                port,
                type=socket.SOCK_STREAM,
                proto=socket.IPPROTO_TCP,
            ),
        )
    # A name IDNA cannot encode (a label over 63 bytes, an empty one) fails
    # before any lookup, as UnicodeError, and resolves to nothing all the same.
    except (OSError, UnicodeError) as exc:
        raise EgressResolutionError(f"egress to {host!r} is blocked: DNS resolution failed") from exc
    return _checked_ips(host, infos, allow_non_global, allowed_networks)


def resolve_public_ips_sync(
    host: str,
    *,
    port: int = 443,
    allow_non_global: bool = False,
    allowed_networks: tuple[Network, ...] = (),
) -> list[str]:
    """:func:`resolve_public_ips` for a caller already off the event loop (a
    synchronous HTTP transport), so one policy covers both client shapes."""
    candidate = _candidate(host)
    literal = _literal_ips(host, candidate, allow_non_global, allowed_networks)
    if literal is not None:
        return literal
    try:
        infos = socket.getaddrinfo(
            candidate, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP
        )
    except (OSError, UnicodeError) as exc:
        raise EgressResolutionError(f"egress to {host!r} is blocked: DNS resolution failed") from exc
    return _checked_ips(host, infos, allow_non_global, allowed_networks)


def _candidate(host: str) -> str:
    return host.lower().rstrip(".").strip("[]")


def _refuse_scope(host: str, address: str) -> None:
    """No public destination is named with an IPv6 scope id, which sets an
    address apart from its unscoped self wherever the two are compared."""
    if "%" in address:
        refused(
            logger,
            "egress.destination",
            "refused egress to %r: an address with a scope id",
            host,
            key=host,
        )
        raise EgressBlockedError(f"egress to {host!r} is blocked: an address with a scope id")


def _literal_ips(
    host: str,
    candidate: str,
    allow_non_global: bool,
    allowed_networks: tuple[Network, ...] = (),
) -> list[str] | None:
    try:
        literal = ipaddress.ip_address(candidate)
    except ValueError:
        return None
    _refuse_scope(host, str(literal))
    _admitted(host, [literal], allow_non_global, allowed_networks, "is")
    return [str(literal)]


def _checked_ips(
    host: str, infos, allow_non_global: bool, allowed_networks: tuple[Network, ...] = ()
) -> list[str]:
    addrs: list[Address] = []
    for _family, _type, _proto, _canon, sockaddr in infos:
        _refuse_scope(host, str(sockaddr[0]))
        addr = ipaddress.ip_address(sockaddr[0])
        if addr not in addrs:
            addrs.append(addr)
    if not addrs:
        raise EgressResolutionError(f"egress to {host!r} is blocked: no addresses resolved")
    _admitted(host, addrs, allow_non_global, allowed_networks, "resolves to")
    return [str(addr) for addr in addrs]


def _admitted(
    host: str,
    addrs: list[Address],
    allow_non_global: bool,
    allowed_networks: tuple[Network, ...],
    verb: str,
) -> None:
    """Refuse ``addrs`` unless every one passes, and all on the same side of
    the operator's list."""
    if allowed_networks and any(never_listed(addr) for addr in addrs):
        refused(
            logger,
            "egress.destination",
            "refused egress to %r: it %s a link-local or metadata address, which no listed network admits",
            host,
            verb,
            key=host,
        )
        raise EgressBlockedError(
            f"egress to {host!r} is blocked: {verb} a link-local or metadata address"
        )
    listed = [_listed(addr, allowed_networks) for addr in addrs]
    if any(listed) and not all(listed):
        raise EgressBlockedError(
            f"egress to {host!r} is blocked: {verb} addresses partly outside the listed networks"
        )
    if all(listed):
        return
    if not allow_non_global and not all(is_public_address(addr) for addr in addrs):
        raise EgressBlockedError(
            f"egress to {host!r} is blocked: {verb} a non-global address"
            if verb == "resolves to"
            else f"egress to {host!r} is blocked: non-global address"
        )


async def pin_public_url(
    url: str,
    *,
    allow_non_global: bool = False,
    require_https: bool = True,
    allowed_networks: tuple[Network, ...] = (),
) -> PinnedTarget:
    """Validate ``url`` and return it pinned to one validated resolved IP.

    Callers send the request with ``PinnedTarget.pinned_kwargs()``, which
    carries the pinned URL, the restored Host authority and the SNI extension.

    ``allowed_networks`` admit the addresses inside them (see
    :func:`resolve_public_ips`), and with ``require_https`` plain http only
    when every address the name resolves to is inside one: off the operator's
    networks a credential never travels in the clear.
    """
    try:
        parts = urlsplit(url)
    except ValueError as e:
        # The url is third-party in every caller (a manifest field, a
        # handshake icon, an upstream Location), so unparseable is an ordinary
        # input, not a fault. ``http://[bad`` raises here rather than
        # returning something to reject.
        raise EgressBlockedError(f"egress url is not parseable: {e}") from e
    if require_https and parts.scheme != "https" and not allowed_networks:
        raise EgressBlockedError("egress requires https")
    if parts.scheme not in ("https", "http"):
        raise EgressBlockedError(f"egress scheme {parts.scheme!r} is not allowed")
    if parts.username or parts.password:
        raise EgressBlockedError("egress url must not contain userinfo credentials")
    host = parts.hostname
    if not host:
        raise EgressBlockedError("egress url must include a host")

    default_port = 443 if parts.scheme == "https" else 80
    try:
        port = parts.port or default_port
    except ValueError as e:
        # ``parts.port`` parses lazily, so a port that is out of range or not
        # a number survives urlsplit and raises on this read instead.
        raise EgressBlockedError(f"egress url has an unusable port: {e}") from e
    if allowed_networks:
        ips = await resolve_public_ips(
            host, port=port, allow_non_global=allow_non_global,
            allowed_networks=allowed_networks,
        )
    else:
        ips = await resolve_public_ips(host, port=port, allow_non_global=allow_non_global)
    if (
        require_https
        and parts.scheme != "https"
        and not all(_listed(ipaddress.ip_address(a), allowed_networks) for a in ips)
    ):
        raise EgressBlockedError("egress requires https outside the listed networks")
    ip = ips[0]

    ip_netloc = f"[{ip}]" if ":" in ip else ip
    if parts.port is not None:
        ip_netloc = f"{ip_netloc}:{parts.port}"
    pinned = urlunsplit((parts.scheme, ip_netloc, parts.path, parts.query, ""))
    # The Host authority keeps the original hostname (bracketed for IPv6) and
    # carries a non-default port; SNI/cert verification still use the bare host.
    host_netloc = f"[{host}]" if ":" in host else host
    authority = (
        f"{host_netloc}:{parts.port}"
        if parts.port is not None and parts.port != default_port
        else host_netloc
    )
    return PinnedTarget(url=pinned, host=host, ip=ip, authority=authority)
