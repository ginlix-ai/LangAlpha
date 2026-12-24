"""SSRF egress guard for the in-house fetch layer.

The extractors and sitemap fetcher run in the backend process, so a request
they make originates from a host that can reach internal services and the
cloud metadata endpoint. ``_validate_url`` guards the *initial* URL, but httpx
follows redirects transparently — a public page can 3xx to ``127.0.0.1`` or
``169.254.169.254`` and slip past that one check.

:class:`GuardedAsyncTransport` re-validates the resolved address on *every*
hop httpx makes (initial request and each redirect), and connects to the
address it checked rather than the hostname, so a second DNS answer naming a
private address (rebinding) is never dialed.

Scope: httpx clients only. The crawler's scrapling tiers (curl_cffi tier 1 and
the browser tiers) do their own DNS and redirect handling below Python, so
they reach the network through ``src/tools/web/inhouse/egress_proxy.py``
instead, which holds every connection they open to the same public-only
policy and dials the address it checked.
"""

import asyncio
import ipaddress
import logging
import socket
import zlib
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from urllib.parse import urlsplit

import httpx
from httpx._decoders import SUPPORTED_DECODERS

from src.utils.egress_guard import is_public_address
from src.utils.host_pools import HostPoolTransport
from src.utils.refusals import refused

logger = logging.getLogger(__name__)


class BlockedAddressError(httpx.RequestError):
    """A request target resolved to a private/reserved address."""


class UnresolvableHost(BlockedAddressError):
    """A request target's hostname did not resolve."""


def _ip_is_blocked(ip: str) -> bool:
    """Whether ``ip`` is outside the public internet, judged as the server's
    own egress judges it: anything not globally reachable, including the
    shared address space (100.64.0.0/10, where some clouds serve their
    metadata), and an IPv6 address carrying an IPv4 one by that IPv4 address."""
    return not is_public_address(ipaddress.ip_address(ip))


def _resolve(host: str) -> list[str]:
    """Resolve a host to its addresses; a raw-IP host resolves to itself."""
    try:
        ipaddress.ip_address(host)
        return [host]
    except ValueError:
        return [info[4][0] for info in socket.getaddrinfo(host, None)]


class GuardedAsyncTransport(httpx.AsyncBaseTransport):
    """httpx transport that blocks requests resolving to private/reserved IPs.

    httpx invokes the transport once per hop, so validating here covers the
    initial request and every redirect target uniformly.

    Sends through one connection pool per hostname: dialed by address, a
    single pool would know a connection by that address alone, so a later
    request for another hostname on it would ride a TLS session whose
    certificate named the first. Takes ``httpx.AsyncHTTPTransport``'s
    arguments.
    """

    def __init__(self, **kwargs) -> None:
        self._pools = HostPoolTransport(**kwargs)

    async def aclose(self) -> None:
        await self._pools.aclose()

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host
        if not host or host == "localhost":
            refused(
                logger, "egress.destination", "refused a fetch from %r: not a public host", host, key=host
            )
            raise BlockedAddressError(f"Blocked host: {host!r}", request=request)
        # The lookup counts against the connect timeout, as it does when
        # httpcore resolves a name itself.
        connect_timeout = (request.extensions.get("timeout") or {}).get("connect")
        try:
            async with asyncio.timeout(connect_timeout):
                addresses = await asyncio.to_thread(_resolve, host)
        except socket.gaierror as exc:
            raise UnresolvableHost(f"DNS resolution failed for {host!r}", request=request) from exc
        except TimeoutError:
            raise httpx.ConnectTimeout(
                f"DNS resolution for {host!r} took over {connect_timeout}s", request=request
            ) from None
        for ip in addresses:
            if _ip_is_blocked(ip):
                refused(
                    logger,
                    "egress.destination",
                    "refused a fetch or redirect to %r: it resolves to the non-public address %s",
                    host,
                    ip,
                    key=host,
                )
                raise BlockedAddressError(
                    f"Blocked private/reserved address {ip} for host {host!r}",
                    request=request,
                )
        # Dialed by the addresses just checked, in order, the next one only
        # when a connection fails, as a dial by hostname would: handed the
        # hostname, httpcore would resolve it again, and that answer could
        # name a private host. The Host header and the TLS name stay the
        # hostname's.
        extensions = dict(request.extensions)
        if request.url.scheme == "https":
            extensions["sni_hostname"] = host
        *earlier, last = dict.fromkeys(addresses)
        for ip in earlier:
            try:
                return await self._pools.handle_async_request(
                    self._pinned(request, ip, extensions)
                )
            except (httpx.ConnectError, httpx.ConnectTimeout):
                continue
        return await self._pools.handle_async_request(
            self._pinned(request, last, extensions)
        )

    @staticmethod
    def _pinned(request: httpx.Request, ip: str, extensions: dict) -> httpx.Request:
        return httpx.Request(
            request.method,
            request.url.copy_with(host=ip),
            headers=request.headers,
            stream=request.stream,
            extensions=extensions,
        )


class UnexpectedStatus(Exception):
    """A capped fetch answered with a status other than 200, which it carries."""

    def __init__(self, status_code: int) -> None:
        super().__init__(status_code)
        self.status_code = status_code


class OverCap(Exception):
    """A capped fetch passed its cap, which it carries."""

    def __init__(self, limit: int) -> None:
        super().__init__(limit)
        self.limit = limit


class UnexpectedEncoding(Exception):
    """A capped fetch was answered compressed, which it carries."""

    def __init__(self, encoding: str) -> None:
        super().__init__(encoding)
        self.encoding = encoding


#: The longest a capped fetch may take in all. httpx's timeout bounds each
#: read, so a server sending a byte at a time could hold one for hours.
FETCH_DEADLINE = 30.0

#: The most redirects a capped fetch follows, httpx's own default.
MAX_REDIRECTS = 20

#: Content codings that compress: those httpx would decode, and the rest of
#: HTTP's registered ones. A coding outside them (some servers label a plain
#: body ``base64``) leaves the body as sent, so it is read like ``identity``.
_COMPRESSED = (frozenset(SUPPORTED_DECODERS) - {"identity"}) | {
    "gzip", "x-gzip", "deflate", "br", "zstd", "compress", "x-compress"
}


#: The header a capped read is asked with, so an answer that comes
#: compressed anyway can be refused rather than decoded.
IDENTITY_ENCODING = {"Accept-Encoding": "identity"}


def compressed_coding(response: httpx.Response) -> str | None:
    """``response``'s Content-Encoding when a coding in it compresses, else
    None. A decoder expands each chunk whole, with no bound, before a cap on
    the decoded body could see it: a few kilobytes of gzip or zstd can
    inflate to gigabytes."""
    codings = response.headers.get_list("content-encoding", split_commas=True)
    if any(c.strip().lower() in _COMPRESSED for c in codings):
        return response.headers["content-encoding"]
    return None


#: The one coding ``plain_chunks`` inflates, in steps of this many bytes.
_GZIP = frozenset({"gzip", "x-gzip"})
_INFLATE_STEP = 64 * 1024


def gzip_only(response: httpx.Response) -> bool:
    """Whether ``response`` is compressed with gzip and nothing else: the one
    compressed answer ``plain_chunks`` reads."""
    codings = [
        c.strip().lower()
        for c in response.headers.get_list("content-encoding", split_commas=True)
    ]
    codings = [c for c in codings if c and c != "identity"]
    return len(codings) == 1 and codings[0] in _GZIP


async def plain_chunks(
    response: httpx.Response, step: int = _INFLATE_STEP
) -> AsyncIterator[bytes]:
    """``response``'s body decoded, for a stream that is passed on as it
    arrives. An uncompressed answer is yielded as sent. A ``gzip_only`` one is
    inflated here at most ``step`` bytes at a time, so a caller counting what
    it has passed on stops a small body that inflates without end; httpx's own
    decoder would expand each chunk whole first. Any other compressed answer
    is the caller's to refuse before reading.

    Raises:
        httpx.DecodingError: When a gzip body does not inflate, or ends
            inside a member.
    """
    if compressed_coding(response) is None:
        async for chunk in response.aiter_bytes():
            yield chunk
        return
    inflate = zlib.decompressobj(16 + zlib.MAX_WBITS)
    fed = False
    async for chunk in response.aiter_raw():
        data = chunk
        fed = fed or bool(data)
        while data:
            if inflate.eof:
                # A gzip body may be several members back to back: the bytes
                # after one member's end begin the next.
                inflate = zlib.decompressobj(16 + zlib.MAX_WBITS)
            try:
                out = inflate.decompress(data, step)
            except zlib.error as e:
                raise httpx.DecodingError(str(e)) from e
            if out:
                yield out
            data = inflate.unused_data if inflate.eof else inflate.unconsumed_tail
    if fed and not inflate.eof:
        raise httpx.DecodingError("gzip body ended inside a member")


def _response_host(response: httpx.Response) -> str:
    """The host ``response`` came from, for a log line, or ``?``."""
    try:
        return response.request.url.host or "?"
    except RuntimeError:
        return "?"


async def read_uncompressed(response: httpx.Response, cap: Callable[[bytes], int]) -> bytes:
    """``response``'s body as sent, stopped as soon as it passes ``cap`` of
    what has arrived. Every coding httpx would decode is refused first, so
    no decoder runs on what is read.

    Raises:
        UnexpectedEncoding: When the answer is compressed.
        OverCap: When the body passes the cap.
    """
    host = _response_host(response)
    coding = compressed_coding(response)
    if coding is not None:
        refused(
            logger,
            "fetch.compressed",
            "refused the answer from %r: it came compressed (%.40r) though asked uncompressed",
            host,
            coding,
            key=host,
        )
        raise UnexpectedEncoding(coding)
    body = bytearray()
    async for chunk in response.aiter_bytes():
        body.extend(chunk)
        limit = cap(body)
        if len(body) > limit:
            refused(
                logger,
                "fetch.over_cap",
                "stopped reading the answer from %r: it passed the %d-byte cap",
                host,
                limit,
                key=host,
            )
            raise OverCap(limit)
    return bytes(body)


@asynccontextmanager
async def final_response(
    client: httpx.AsyncClient, request: httpx.Request
) -> AsyncIterator[httpx.Response]:
    """The answer to ``request`` once its redirects are followed, streamed
    with its body unread, and closed on leaving. Each redirect goes back
    through ``client``'s transport, and its body is never read: httpx's own
    following reads and decodes each one whole.

    Raises:
        httpx.TooManyRedirects: Past ``MAX_REDIRECTS``.
    """
    for _ in range(MAX_REDIRECTS + 1):
        response = await client.send(request, stream=True, follow_redirects=False)
        if response.next_request is None:
            try:
                yield response
            finally:
                await response.aclose()
            return
        request = response.next_request
        await response.aclose()
    raise httpx.TooManyRedirects(f"more than {MAX_REDIRECTS} redirects", request=request)


def fetch_host(url: str) -> str:
    """The host of ``url``, for a log line: a full URL can carry a signed query."""
    try:
        return urlsplit(url).hostname or "?"
    except ValueError:
        return "?"


async def fetch_capped(
    url: str,
    cap: Callable[[bytes], int],
    *,
    user_agent: str | None = None,
    connect_timeout: float | None = None,
) -> bytes:
    """The body at ``url``, fetched through :class:`GuardedAsyncTransport` and
    stopped as soon as it passes ``cap`` of what has arrived, sent with
    ``user_agent`` when given, else httpx's own. Each connection attempt may
    take ``connect_timeout`` when given, else the whole deadline.

    Streamed, so the cap fires mid-transfer: a Content-Length header is only a
    claim until the bytes arrive. Asked uncompressed, and refused when
    compressed anyway, since a decoder expands a chunk with no bound before
    the cap could see it: a few kilobytes of gzip or zstd can inflate to
    gigabytes. Redirects are followed here rather than by httpx, which reads
    and decodes each redirect's whole body first; here it is never read.

    Raises:
        UnexpectedStatus: When the answer is not a 200.
        UnexpectedEncoding: When the answer is compressed anyway.
        OverCap: When the body passes the cap.
        BlockedAddressError, httpx.TimeoutException, httpx.RequestError: As
            httpx raises them, a timeout also past ``FETCH_DEADLINE`` in all.
    """
    try:
        async with asyncio.timeout(FETCH_DEADLINE):
            return await _fetch_capped(url, cap, user_agent, connect_timeout)
    except TimeoutError:
        raise httpx.ReadTimeout(f"no whole answer within {FETCH_DEADLINE:.0f}s") from None


async def _fetch_capped(
    url: str, cap: Callable[[bytes], int], user_agent: str | None, connect_timeout: float | None
) -> bytes:
    headers = dict(IDENTITY_ENCODING)
    if user_agent is not None:
        headers["User-Agent"] = user_agent
    async with httpx.AsyncClient(
        transport=GuardedAsyncTransport(),
        timeout=httpx.Timeout(FETCH_DEADLINE, connect=connect_timeout or FETCH_DEADLINE),
        headers=headers,
    ) as client:
        async with final_response(client, client.build_request("GET", url)) as response:
            if response.status_code != 200:
                raise UnexpectedStatus(response.status_code)
            return await read_uncompressed(response, cap)
