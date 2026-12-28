"""The crawler's egress proxy, and the engines and tiers that go through it.

Every server here listens on loopback. ``public.test`` stands for a public
host: the proxy's resolver is replaced so that name alone maps to loopback,
and the real policy judges every other name. The name resolves nowhere else,
so a proxy that dialed by name rather than by the address it checked would
fail to connect.
"""

import asyncio
import contextlib
import os
import socket
import sys
from unittest.mock import AsyncMock, patch

import pytest

from mcp_servers import _browser
from src.tools.web.inhouse import egress_proxy as proxy_module
from src.tools.web.inhouse.egress_proxy import egress_proxy
from src.tools.web.inhouse.safe_wrapper import SafeCrawlerWrapper
from src.tools.web.inhouse.scrapling_crawler import ScraplingCrawler
from src.utils.egress_guard import EgressBlockedError, resolve_public_ips

# Loopback listeners, and lookups of loopback names and literals, nothing beyond.
pytestmark = pytest.mark.enable_socket

_PUBLIC = "public.test"
# What each wait on an event may take before it counts as a hang: a bound,
# never part of what a test asserts, so a loaded machine reads alike.
_HANG_S = 10


async def _until(condition) -> None:
    async with asyncio.timeout(_HANG_S):
        while not condition():
            await asyncio.sleep(0.01)


@pytest.fixture
def public_test(monkeypatch):
    """``public.test`` resolves to loopback; every lookup is recorded."""
    looked_up: list[str] = []

    async def resolve(host, **kwargs):
        looked_up.append(host)
        if host == _PUBLIC:
            return ["127.0.0.1"]
        return await resolve_public_ips(host, **kwargs)

    monkeypatch.setattr(proxy_module, "resolve_public_ips", resolve)
    return looked_up


class _Server:
    """A loopback server that records each request head and answers ``reply``."""

    def __init__(self, reply: bytes = b"") -> None:
        self.reply = reply
        self.heads: list[bytes] = []
        self.port = 0
        self._server = None

    async def __aenter__(self):
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc):
        self._server.close()
        self._server.close_clients()
        await self._server.wait_closed()

    async def _handle(self, reader, writer):
        try:
            self.heads.append(await reader.readuntil(b"\r\n\r\n"))
            writer.write(self.reply)
            await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()


class _KeptAlive(_Server):
    """A loopback server that answers every request on a connection and keeps
    it open, whatever the request asked."""

    async def _handle(self, reader, writer):
        try:
            while True:
                self.heads.append(await reader.readuntil(b"\r\n\r\n"))
                writer.write(self.reply)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()


async def _ask(proxy_url: str, head: bytes) -> tuple[asyncio.StreamReader, asyncio.StreamWriter, bytes]:
    port = int(proxy_url.rsplit(":", 1)[1])
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(head)
    await writer.drain()
    status = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
    return reader, writer, status


# --- The proxy -----------------------------------------------------------------


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
@pytest.mark.parametrize("host", ["127.0.0.1", "localhost", "[::1]", "2130706433"])
async def test_a_tunnel_to_loopback_is_refused_and_never_dialed(host, monkeypatch, caplog):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    async with _Server() as internal, egress_proxy() as proxy:
        _, writer, status = await _ask(
            proxy.url, f"CONNECT {host}:{internal.port} HTTP/1.1\r\n\r\n".encode()
        )
        writer.close()
    assert status.startswith(b"HTTP/1.1 403")
    assert proxy.refusal is not None and "blocked" in str(proxy.refusal)
    assert internal.heads == []
    assert any(r.getMessage().startswith("[guard:egress.destination]") for r in caplog.records)


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_a_name_resolving_to_a_private_address_is_refused(monkeypatch):
    def getaddrinfo(host, port, **kwargs):
        return [(2, 1, 6, "", ("10.0.0.5", port))]

    monkeypatch.setattr("src.utils.egress_guard.socket.getaddrinfo", getaddrinfo)
    async with egress_proxy() as proxy:
        _, writer, status = await _ask(proxy.url, b"CONNECT intranet.example:443 HTTP/1.1\r\n\r\n")
        writer.close()
    assert status.startswith(b"HTTP/1.1 403")
    assert proxy.refusal is not None and "non-global" in str(proxy.refusal)


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_a_plain_http_request_to_metadata_is_refused():
    async with egress_proxy() as proxy:
        _, writer, status = await _ask(
            proxy.url,
            b"GET http://169.254.169.254/latest/meta-data/ HTTP/1.1\r\nHost: 169.254.169.254\r\n\r\n",
        )
        writer.close()
    assert status.startswith(b"HTTP/1.1 403")


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "head",
    [
        b"GET https://public.test/ HTTP/1.1\r\n\r\n",  # https reaches a proxy only as CONNECT
        b"GET /relative HTTP/1.1\r\n\r\n",
        b"CONNECT public.test HTTP/1.1\r\n\r\n",  # no port
        b"CONNECT public.test:99999 HTTP/1.1\r\n\r\n",
        b"nonsense\r\n\r\n",
    ],
)
async def test_what_is_not_a_proxy_request_is_refused_unresolved(public_test, head):
    async with egress_proxy() as proxy:
        _, writer, status = await _ask(proxy.url, head)
        writer.close()
    assert status.startswith(b"HTTP/1.1 400")
    assert public_test == []


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_a_tunnel_reaches_the_address_it_checked(public_test):
    async with _Server(reply=b"tunnelled") as origin, egress_proxy() as proxy:
        reader, writer, status = await _ask(
            proxy.url, f"CONNECT {_PUBLIC}:{origin.port} HTTP/1.1\r\n\r\n".encode()
        )
        writer.write(b"PING / HTTP/1.1\r\n\r\n")
        await writer.drain()
        answer = await asyncio.wait_for(reader.read(), 5)
        writer.close()
    assert status.startswith(b"HTTP/1.1 200")
    assert answer == b"tunnelled"
    assert origin.heads == [b"PING / HTTP/1.1\r\n\r\n"]
    assert public_test == [_PUBLIC]


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_plain_http_goes_out_in_origin_form_for_one_request(public_test):
    reply = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
    async with _Server(reply=reply) as origin, egress_proxy() as proxy:
        reader, writer, status = await _ask(
            proxy.url,
            (
                f"GET http://{_PUBLIC}:{origin.port}/a?b=1 HTTP/1.1\r\n"
                f"Host: {_PUBLIC}:{origin.port}\r\n"
                "Proxy-Connection: keep-alive\r\nConnection: keep-alive\r\n\r\n"
            ).encode(),
        )
        body = await asyncio.wait_for(reader.read(), 5)
        writer.close()
    assert status.startswith(b"HTTP/1.1 200")
    assert body == b"ok"
    (head,) = origin.heads
    lines = head.split(b"\r\n")
    assert lines[0] == b"GET /a?b=1 HTTP/1.1"
    assert b"Connection: close" in lines
    assert not any(line.lower().startswith(b"proxy-connection") for line in lines)
    assert b"Connection: keep-alive" not in lines


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_a_plain_http_connection_carries_one_request_though_the_origin_keeps_it(public_test):
    """An origin that ignores the request's ``close`` would leave the client's
    connection reusable, and its next request, naming another host, would
    ride it to the host already checked. The answer tells the client to close."""
    pytest.importorskip("curl_cffi")
    from curl_cffi.requests import AsyncSession

    reply = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok"
    async with _KeptAlive(reply) as checked, _KeptAlive(reply) as other, egress_proxy() as proxy:
        async with AsyncSession(trust_env=False) as session:
            for origin in (checked, other):
                response = await session.get(
                    f"http://{_PUBLIC}:{origin.port}/", proxy=proxy.url, timeout=5
                )
                assert response.status_code == 200
                assert response.headers["connection"] == "close"
    assert len(checked.heads) == 1
    assert len(other.heads) == 1


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_leaving_the_block_closes_a_tunnel_still_open(public_test):
    async with _Server() as origin:
        async with egress_proxy() as proxy:
            reader, writer, _ = await _ask(
                proxy.url, f"CONNECT {_PUBLIC}:{origin.port} HTTP/1.1\r\n\r\n".encode()
            )
        assert await asyncio.wait_for(reader.read(), 5) == b""
        writer.close()


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_leaving_the_block_does_not_wait_on_a_client_that_stopped_reading(public_test):
    """A tunnel still streaming to a client that reads no more: the proxy's
    buffer to it is full when the block ends, and a graceful close would wait
    for it to be read."""

    async def origin(reader, writer):
        try:
            await reader.readuntil(b"\r\n\r\n")
            while True:
                writer.write(b"x" * 65536)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError, RuntimeError):
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(origin, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    client = socket.socket()
    client.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    client.setblocking(False)

    def stalled(proxy) -> bool:
        """The proxy's writes to the client wait on a drain: the kernel's
        buffers to it are full, its transport paused them past the high-water
        mark, and nothing read brings them back under the low one."""
        for writer in proxy._writers:
            if writer.get_extra_info("peername") == client.getsockname():
                return writer._protocol._paused
        return False

    async def stall_then_leave():
        async with egress_proxy() as proxy:
            await asyncio.get_running_loop().sock_connect(
                client, ("127.0.0.1", int(proxy.url.rsplit(":", 1)[1]))
            )
            client.send(f"CONNECT {_PUBLIC}:{port} HTTP/1.1\r\n\r\nGO\r\n\r\n".encode())
            await _until(lambda: stalled(proxy))

    try:
        await asyncio.wait_for(stall_then_leave(), 2 * _HANG_S)
    finally:
        client.close()
        server.close()


def _open_fds() -> set[tuple[int, int, int]]:
    """Each open descriptor with what it refers to, so a number freed and
    taken again by something new counts as new."""
    held = set()
    for name in os.listdir("/dev/fd") if os.path.isdir("/dev/fd") else ():
        with contextlib.suppress(OSError):  # the listing's own, closed by now
            st = os.fstat(int(name))
            held.add((int(name), st.st_dev, st.st_ino))
    return held


@pytest.mark.skipif(sys.platform == "win32", reason="no uvloop")
@pytest.mark.needs_host("loopback")
def test_on_uvloop_the_proxy_carries_a_fetch_and_closes_a_tunnel_mid_transfer(public_test):
    """The server runs on uvloop, whose ``Server`` is not asyncio's (it has no
    ``close_clients``): a request and a tunnel go through, the block ends while
    the tunnel is still streaming, and nothing the proxy opened outlives it."""
    uvloop = pytest.importorskip("uvloop")

    async def run() -> None:
        streaming = asyncio.Event()
        origin_closed: list[None] = []  # one per connection, once its socket is

        async def origin(reader, writer):
            try:
                head = await reader.readuntil(b"\r\n\r\n")
                if head.startswith(b"GET "):
                    writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                    await writer.drain()
                    return
                while True:  # a download that never ends
                    writer.write(b"x" * 65536)
                    await writer.drain()
                    streaming.set()
                    await asyncio.sleep(0.01)
            # uvloop raises RuntimeError for a write to a transport already closed.
            except (asyncio.IncompleteReadError, ConnectionError, RuntimeError):
                pass
            finally:
                writer.close()
                with contextlib.suppress(Exception):
                    await writer.wait_closed()
                origin_closed.append(None)

        server = await asyncio.start_server(origin, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        # libuv opens a descriptor it keeps for good at its first accept.
        _, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.close()
        await asyncio.wait_for(writer.wait_closed(), _HANG_S)
        await _until(lambda: len(origin_closed) == 1)
        tasks_before = asyncio.all_tasks()
        fds_before = _open_fds()

        async def fetch_then_leave():
            async with egress_proxy() as proxy:
                reader, writer, status = await _ask(
                    proxy.url,
                    f"GET http://{_PUBLIC}:{port}/ HTTP/1.1\r\nHost: {_PUBLIC}\r\n\r\n".encode(),
                )
                assert status.startswith(b"HTTP/1.1 200")
                assert await asyncio.wait_for(reader.read(), 5) == b"ok"
                writer.close()
                await asyncio.wait_for(writer.wait_closed(), _HANG_S)

                reader, writer, status = await _ask(
                    proxy.url, f"CONNECT {_PUBLIC}:{port} HTTP/1.1\r\n\r\n".encode()
                )
                assert status.startswith(b"HTTP/1.1 200")
                writer.write(b"STREAM / HTTP/1.1\r\n\r\n")
                await writer.drain()
                await asyncio.wait_for(streaming.wait(), 5)
                assert await reader.read(65536)
            return proxy, reader, writer

        proxy, reader, writer = await asyncio.wait_for(fetch_then_leave(), 10)
        # The client's side of the tunnel ends, and so does the proxy's
        # connection to the origin.
        while await asyncio.wait_for(reader.read(65536), 5):
            pass
        writer.close()
        await asyncio.wait_for(writer.wait_closed(), _HANG_S)
        await _until(lambda: len(origin_closed) == 3)  # the probe, the fetch, the tunnel
        # The proxy cancels a tunnel's two directions on its way out without
        # waiting for them to finish.
        await _until(lambda: all(t.done() for t in asyncio.all_tasks() - tasks_before))

        assert not proxy._connections
        assert [t for t in asyncio.all_tasks() - tasks_before if not t.done()] == []
        # Only what is new: a thread an earlier test left may close descriptors
        # of its own in the meantime, as a rate limiter's does on its timer.
        assert _open_fds() - fds_before == set()
        server.close()

    uvloop.run(run())


# --- The engines through it -----------------------------------------------------


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_curl_does_not_follow_a_redirect_inward(public_test):
    """A public page answering 302 to a loopback service: curl follows it
    through the proxy, which refuses the hop, and the service is never asked."""
    pytest.importorskip("curl_cffi")
    async with _Server(reply=b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nSECRET") as internal:
        redirect = (
            f"HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{internal.port}/secret\r\n"
            "Content-Length: 0\r\n\r\n"
        ).encode()
        async with _Server(reply=redirect) as origin, egress_proxy() as proxy:
            _, html, status = await _browser.fetch_fast(
                f"http://{_PUBLIC}:{origin.port}/", timeout_s=5, proxy=proxy.url
            )
    assert internal.heads == []
    assert "SECRET" not in html
    assert status == 403
    assert proxy.refusal is not None


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_curl_ignores_the_environments_proxy_bypass(monkeypatch, public_test):
    """``no_proxy`` would have curl dial a listed host directly, past the gate."""
    pytest.importorskip("curl_cffi")
    monkeypatch.setenv("no_proxy", "*")
    monkeypatch.setenv("NO_PROXY", "*")
    async with _Server(reply=b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nSECRET") as internal:
        async with egress_proxy() as proxy:
            _, html, status = await _browser.fetch_fast(
                f"http://127.0.0.1:{internal.port}/", timeout_s=5, proxy=proxy.url
            )
    assert internal.heads == []
    assert status == 403


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_a_proxied_fetch_retries_a_failed_attempt(monkeypatch):
    """The fast tier tries three times, as scrapling's own fetcher does."""
    pytest.importorskip("curl_cffi")
    monkeypatch.setattr(_browser, "_RETRY_DELAY_S", 0)
    attempts: list[bytes] = []

    async def flaky_proxy(reader, writer):
        attempts.append(await reader.readuntil(b"\r\n\r\n"))
        if len(attempts) < 3:
            writer.close()  # an empty reply, which curl raises
            return
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(flaky_proxy, "127.0.0.1", 0)
    async with server:
        port = server.sockets[0].getsockname()[1]
        _, html, status = await _browser.fetch_fast(
            "http://public.test/", timeout_s=5, proxy=f"http://127.0.0.1:{port}"
        )
    assert (status, html) == (200, "ok")
    assert len(attempts) == 3



async def _answering_proxy(head: bytes, body: bytes, attempts: list[bytes]):
    """A proxy that answers every request itself, with ``head`` and ``body``."""

    async def answer(reader, writer):
        attempts.append(await reader.readuntil(b"\r\n\r\n"))
        writer.write(
            head + b"Content-Length: %d\r\nConnection: close\r\n\r\n" % len(body) + body
        )
        await writer.drain()
        writer.close()

    return await asyncio.start_server(answer, "127.0.0.1", 0)


def _gzipped(body: bytes, layers: int) -> bytes:
    import gzip

    for _ in range(layers):
        body = gzip.compress(body)
    return body


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
@pytest.mark.parametrize("layers", [1, 2])
async def test_a_page_inflating_past_the_cap_is_cut_off_unretried(monkeypatch, layers):
    """Chrome's Accept-Encoding is part of the impersonation, so curl inflates
    what it is sent; it is stopped as soon as the page passes the cap."""
    pytest.importorskip("curl_cffi")
    monkeypatch.setattr(_browser, "_MAX_PAGE_BYTES", 64 * 1024)
    monkeypatch.setattr(_browser, "_RETRY_DELAY_S", 0)
    body = _gzipped(b"<html>" + b" " * (8 * 1024 * 1024), layers)
    assert len(body) < 64 * 1024
    coding = ", ".join(["gzip"] * layers).encode()
    attempts: list[bytes] = []
    server = await _answering_proxy(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Encoding: "
        + coding
        + b"\r\n",
        body,
        attempts,
    )
    async with server:
        port = server.sockets[0].getsockname()[1]
        with pytest.raises(_browser.PageTooLarge):
            await _browser.fetch_fast(
                "http://public.test/", timeout_s=5, proxy=f"http://127.0.0.1:{port}"
            )
    assert len(attempts) == 1


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_a_page_received_past_the_cap_is_cut_off(monkeypatch):
    pytest.importorskip("curl_cffi")
    monkeypatch.setattr(_browser, "_MAX_PAGE_BYTES", 1024)
    attempts: list[bytes] = []
    server = await _answering_proxy(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\n", b"x" * 4096, attempts
    )
    async with server:
        port = server.sockets[0].getsockname()[1]
        with pytest.raises(_browser.PageTooLarge):
            await _browser.fetch_fast(
                "http://public.test/", timeout_s=5, proxy=f"http://127.0.0.1:{port}"
            )
    assert len(attempts) == 1


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_a_compressed_page_under_the_cap_is_read_inflated():
    pytest.importorskip("curl_cffi")
    attempts: list[bytes] = []
    server = await _answering_proxy(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Encoding: gzip\r\n",
        _gzipped(b"<p>hello</p>", 1),
        attempts,
    )
    async with server:
        port = server.sockets[0].getsockname()[1]
        _, html, status = await _browser.fetch_fast(
            "http://public.test/", timeout_s=5, proxy=f"http://127.0.0.1:{port}"
        )
    assert (status, html) == (200, "<p>hello</p>")


@pytest.mark.asyncio
async def test_a_page_too_large_for_tier1_falls_through_to_the_browser(monkeypatch, caplog):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    crawler = ScraplingCrawler()
    html = (
        "<html><head><title>Big</title></head><body>"
        + "<p>words here</p>" * 200
        + "</body></html>"
    )
    with (
        patch(
            "src.tools.web.inhouse.scrapling_crawler.pin_public_url",
            new_callable=AsyncMock,
        ),
        patch(
            "src.tools.web.inhouse.scrapling_crawler.fetch_fast",
            new_callable=AsyncMock,
            side_effect=_browser.PageTooLarge("the page passed 1 bytes"),
        ),
        patch.object(
            crawler,
            "_tier2_fetch",
            new_callable=AsyncMock,
            return_value=(None, html, 200),
        ) as t2,
    ):
        output = await crawler.crawl_with_metadata("https://example.com/big")
    t2.assert_awaited_once()
    assert output.failure_kind is None
    assert "words here" in output.markdown
    assert any(r.getMessage().startswith("[guard:crawler.page_over_cap]") for r in caplog.records)

def test_a_proxied_browser_session_sends_everything_through_the_proxy():
    pytest.importorskip("scrapling")
    proxy = "http://127.0.0.1:12345"
    for mode in ("browser", "stealth"):
        session = _browser.make_session(mode, timeout_ms=1000, proxy=proxy)
        assert session._context_options["proxy"]["server"] == proxy
        args = session._browser_options["args"]
        assert "--force-webrtc-ip-handling-policy=disable_non_proxied_udp" in args
        # Chromium reads a policy only as that switch's value.
        assert "--force-webrtc-ip-handling-policy" not in args
        assert not [a for a in args if a.startswith("--webrtc-ip-handling-policy")]


def test_an_unproxied_browser_session_is_left_as_it_was():
    pytest.importorskip("scrapling")
    session = _browser.make_session("browser", timeout_ms=1000)
    assert not session._context_options.get("proxy")
    assert not [a for a in session._browser_options["args"] if "webrtc" in a]


# --- The crawler's tiers ---------------------------------------------------------


@pytest.mark.asyncio
async def test_a_url_resolving_inward_spawns_no_engine(monkeypatch, caplog):
    monkeypatch.setattr("src.utils.refusals._seen", {})

    def getaddrinfo(host, port, **kwargs):
        return [(2, 1, 6, "", ("10.0.0.5", port))]

    monkeypatch.setattr("src.utils.egress_guard.socket.getaddrinfo", getaddrinfo)
    crawler = ScraplingCrawler()
    with (
        patch("src.tools.web.inhouse.scrapling_crawler.fetch_fast", new_callable=AsyncMock) as fast,
        patch.object(crawler, "_tier2_fetch", new_callable=AsyncMock) as t2,
        patch.object(crawler, "_tier3_fetch", new_callable=AsyncMock) as t3,
    ):
        with pytest.raises(EgressBlockedError):
            await crawler.crawl_with_metadata("https://intranet.example/admin")
    fast.assert_not_awaited()
    t2.assert_not_awaited()
    t3.assert_not_awaited()
    (line,) = [r.getMessage() for r in caplog.records if r.getMessage().startswith("[guard:egress.destination]")]
    assert "intranet.example" in line and "/admin" not in line


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_a_redirect_inward_at_tier1_spawns_no_browser(public_test):
    pytest.importorskip("curl_cffi")
    crawler = ScraplingCrawler()
    async with _Server(reply=b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nSECRET") as internal:
        redirect = (
            f"HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{internal.port}/secret\r\n"
            "Content-Length: 0\r\n\r\n"
        ).encode()
        async with _Server(reply=redirect) as origin:
            with (
                # public.test is public by the fixture; the tier's own
                # up-front check would otherwise look it up for real.
                patch("src.tools.web.inhouse.scrapling_crawler.pin_public_url", new_callable=AsyncMock),
                patch.object(crawler, "_tier2_fetch", new_callable=AsyncMock) as t2,
                patch.object(crawler, "_tier3_fetch", new_callable=AsyncMock) as t3,
            ):
                with pytest.raises(EgressBlockedError):
                    await crawler.crawl_with_metadata(f"http://{_PUBLIC}:{origin.port}/")
    assert internal.heads == []
    t2.assert_not_awaited()
    t3.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_unresolvable_host_reads_as_unreachable(monkeypatch):
    import socket

    def getaddrinfo(host, port, **kwargs):
        raise socket.gaierror("Name or service not known")

    monkeypatch.setattr("src.utils.egress_guard.socket.getaddrinfo", getaddrinfo)
    crawler = ScraplingCrawler()
    with (
        patch.object(crawler, "_tier2_fetch", new_callable=AsyncMock) as t2,
        patch.object(crawler, "_tier3_fetch", new_callable=AsyncMock) as t3,
    ):
        output = await crawler.crawl_with_metadata("https://nonexistent.invalid/")
    assert output.failure_kind == "infra_error"
    t2.assert_not_awaited()
    t3.assert_not_awaited()


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
@pytest.mark.parametrize("tier", ["_tier2_fetch", "_tier3_fetch"])
async def test_every_browser_tier_launches_behind_the_proxy(tier):
    crawler = ScraplingCrawler()
    seen: list[str | None] = []

    def make_session(mode, **kwargs):
        seen.append(kwargs.get("proxy"))
        return object()

    with (
        patch("src.tools.web.inhouse.scrapling_crawler.make_session", side_effect=make_session),
        patch.object(crawler, "_fetch_with_session", new_callable=AsyncMock, return_value=(None, "", 200)),
    ):
        if tier == "_tier3_fetch":
            await crawler._tier3_fetch("https://example.com", solve_cloudflare=False)
        else:
            await crawler._tier2_fetch("https://example.com")
    (proxy,) = seen
    assert proxy is not None and proxy.startswith("http://127.0.0.1:")


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
@pytest.mark.parametrize("scheme", ["http", "https"])
async def test_a_host_refusing_the_connection_still_skips_the_browsers(public_test, scheme):
    """Behind the proxy curl never sees the refusal itself, only the proxy's
    502; it still reads as an unreachable host, as a direct dial's did."""
    pytest.importorskip("curl_cffi")
    import socket

    crawler = ScraplingCrawler()
    with (
        # Held for the whole fetch, or another test's server could take the port
        # and answer. Held by a connection: macOS drops a dial to a port that is
        # only bound, where Linux refuses it, and both refuse this one.
        socket.create_server(("127.0.0.1", 0)) as peer,
        socket.create_connection(peer.getsockname()) as closed,
        patch("src.tools.web.inhouse.scrapling_crawler.pin_public_url", new_callable=AsyncMock),
        patch.object(crawler, "_tier2_fetch", new_callable=AsyncMock) as t2,
        patch.object(crawler, "_tier3_fetch", new_callable=AsyncMock) as t3,
    ):
        closed_port = closed.getsockname()[1]
        output = await crawler.crawl_with_metadata(f"{scheme}://{_PUBLIC}:{closed_port}/")
    assert output.failure_kind == "infra_error"
    t2.assert_not_awaited()
    t3.assert_not_awaited()


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
@pytest.mark.parametrize("tier", ["_tier2_fetch", "_tier3_fetch"])
async def test_a_redirect_inward_in_a_browser_tier_is_a_refusal_not_a_block(public_test, tier):
    """With Tier 1 unavailable, a browser shows the proxy's refusal of a
    plain-http hop as a 403 page. It surfaces as the refusal, and the host is
    never cached as one that blocks scrapers."""
    crawler = ScraplingCrawler()
    wrapper = SafeCrawlerWrapper()
    wrapper._crawler = crawler

    async with _Server(reply=b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nSECRET") as internal:

        def make_session(mode, **kwargs):
            return kwargs["proxy"]

        async def browser(proxy_url, url, **kwargs):
            """A browser following the public page's redirect inward."""
            _, writer, head = await _ask(
                proxy_url,
                f"GET http://127.0.0.1:{internal.port}/secret HTTP/1.1\r\nHost: x\r\n\r\n".encode(),
            )
            writer.close()
            return None, "", int(head.split(b" ", 2)[1])

        other = "_tier3_fetch" if tier == "_tier2_fetch" else "_tier2_fetch"
        with (
            patch.object(crawler, "_tier1_fetch", new_callable=AsyncMock, side_effect=ImportError),
            patch.object(crawler, other, new_callable=AsyncMock, return_value=(None, "", 403)),
            patch("src.tools.web.inhouse.scrapling_crawler.make_session", side_effect=make_session),
            patch.object(crawler, "_fetch_with_session", side_effect=browser),
        ):
            with pytest.raises(EgressBlockedError):
                await crawler.crawl_with_metadata(f"https://{_PUBLIC}/")
            for _ in range(2):  # the block cache's threshold
                result = await wrapper.crawl(f"https://{_PUBLIC}/")
                assert result.error_type != "blocked"
    assert internal.heads == []
    assert wrapper._blocked_hosts == {}


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_a_refused_subresource_leaves_a_blocked_page_to_the_stealth_tier(public_test):
    """A 403 the site served, on a page with a subresource at a private
    address, is still the site's 403: the browser tier escalates to stealth,
    which can get past it, rather than surfacing the subresource's refusal."""
    crawler = ScraplingCrawler()
    site_403 = "<html><body><h1>Forbidden</h1><iframe src='http://127.0.0.1/'></iframe></body></html>"

    async with _Server(reply=b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nSECRET") as internal:

        def make_session(mode, **kwargs):
            return kwargs["proxy"]

        async def browser(proxy_url, url, **kwargs):
            """The site's 403 page, loading an iframe from a private address."""
            _, writer, _ = await _ask(
                proxy_url,
                f"GET http://127.0.0.1:{internal.port}/frame HTTP/1.1\r\nHost: x\r\n\r\n".encode(),
            )
            writer.close()
            return type("Page", (), {"url": url})(), site_403, 403

        with (
            patch.object(crawler, "_tier1_fetch", new_callable=AsyncMock, side_effect=ImportError),
            patch("src.tools.web.inhouse.scrapling_crawler.make_session", side_effect=make_session),
            patch.object(crawler, "_fetch_with_session", side_effect=browser),
            patch.object(
                crawler, "_tier3_fetch", new_callable=AsyncMock,
                return_value=(None, "<html><body>" + "content " * 50 + "</body></html>", 200),
            ) as t3,
        ):
            output = await crawler.crawl_with_metadata(f"https://{_PUBLIC}/")
    t3.assert_awaited_once()
    assert output.failure_kind is None and "content" in output.markdown
    assert internal.heads == []


@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_a_navigation_refused_after_load_is_still_a_refusal(public_test):
    """A page that loads and then navigates inward ends on the browser's own
    error page for the proxy's 403: that is the refusal, not a site's block."""
    crawler = ScraplingCrawler()

    async with _Server(reply=b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nSECRET") as internal:

        def make_session(mode, **kwargs):
            return kwargs["proxy"]

        async def browser(proxy_url, url, **kwargs):
            _, writer, head = await _ask(
                proxy_url,
                f"GET http://127.0.0.1:{internal.port}/next HTTP/1.1\r\nHost: x\r\n\r\n".encode(),
            )
            writer.close()
            error_page = type("Page", (), {"url": "chrome-error://chromewebdata/"})()
            return error_page, "<html><body>This site can't be reached</body></html>", int(head.split(b" ", 2)[1])

        with (
            patch.object(crawler, "_tier1_fetch", new_callable=AsyncMock, side_effect=ImportError),
            patch("src.tools.web.inhouse.scrapling_crawler.make_session", side_effect=make_session),
            patch.object(crawler, "_fetch_with_session", side_effect=browser),
            patch.object(crawler, "_tier3_fetch", new_callable=AsyncMock) as t3,
        ):
            with pytest.raises(EgressBlockedError):
                await crawler.crawl_with_metadata(f"https://{_PUBLIC}/")
    t3.assert_not_awaited()
    assert internal.heads == []
