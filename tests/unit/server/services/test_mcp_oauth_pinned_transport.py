"""PinnedSessionTransport — the SSRF pin and byte cap under an SDK session.

The SDK dials hostnames itself, so discovery's guarantees live entirely in
this transport: every request leaves rewritten to the validated IP (Host +
SNI restored), any request for a different host is refused before send, and
the response body errors past the cap instead of buffering unbounded.
"""

from __future__ import annotations

import asyncio

import pytest

import httpx2

from src.server.services.mcp_oauth.http import (
    DISCOVERY_MAX_BYTES,
    OAuthHopBlocked,
    PinnedSessionTransport,
    oauth_http_client,
    pinned_discovery_client,
)
from src.utils.egress_guard import PinnedTarget

TARGET = PinnedTarget(
    url="https://203.0.113.9/mcp",
    host="mcp.example.test",
    ip="203.0.113.9",
    authority="mcp.example.test",
)


class _Body(httpx2.AsyncByteStream):
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = chunks
        self.closed = False

    async def __aiter__(self):
        for chunk in self._chunks:
            yield chunk

    async def aclose(self) -> None:
        self.closed = True


class _Upstream:
    """Captures what actually leaves the transport and answers a canned body."""

    def __init__(self, monkeypatch, *, headers=None, chunks=None) -> None:
        self.request: httpx2.Request | None = None
        self.body = _Body(chunks if chunks is not None else [b"{}"])
        response_headers = headers or {}

        async def _handle(transport_self, request):
            self.request = request
            return httpx2.Response(
                200, headers=response_headers, stream=self.body, request=request
            )

        monkeypatch.setattr(
            httpx2.AsyncHTTPTransport, "handle_async_request", _handle
        )


async def _drain(stream) -> bytes:
    return b"".join([chunk async for chunk in stream])


@pytest.mark.asyncio
async def test_requests_leave_pinned_to_the_validated_ip(monkeypatch):
    """The pin travels with the request: IP in the URL, hostname preserved as
    Host + SNI so routing and certificate verification still see the real name."""
    upstream = _Upstream(monkeypatch)
    transport = PinnedSessionTransport(TARGET, max_bytes=1024)
    request = httpx2.Request("POST", "https://mcp.example.test/mcp")

    await transport.handle_async_request(request)

    sent = upstream.request
    assert sent is not None
    assert sent.url.host == "203.0.113.9"
    assert sent.url.scheme == "https"
    assert sent.url.path == "/mcp"
    assert sent.headers["Host"] == "mcp.example.test"
    assert sent.headers["Accept-Encoding"] == "identity"
    assert sent.extensions["sni_hostname"] == "mcp.example.test"


@pytest.mark.asyncio
async def test_a_request_for_another_host_never_leaves(monkeypatch):
    """A redirect the SDK follows, an SSE reconnect hint, anything that steers
    the session off its validated host — refused before a byte is sent."""
    upstream = _Upstream(monkeypatch)
    transport = PinnedSessionTransport(TARGET, max_bytes=1024)
    request = httpx2.Request("POST", "https://evil.example.net/mcp")

    with pytest.raises(OAuthHopBlocked) as e:
        await transport.handle_async_request(request)

    assert e.value.request_sent is False
    assert upstream.request is None


@pytest.mark.asyncio
async def test_a_body_past_the_cap_errors_instead_of_buffering(monkeypatch):
    _Upstream(monkeypatch, chunks=[b"12345", b"67890", b"X"])
    transport = PinnedSessionTransport(TARGET, max_bytes=10)
    request = httpx2.Request("POST", "https://mcp.example.test/mcp")

    response = await transport.handle_async_request(request)
    served: list[bytes] = []
    with pytest.raises(OAuthHopBlocked):
        async for chunk in response.stream:
            served.append(chunk)

    # Everything handed out before the trip stays within the cap.
    assert len(b"".join(served)) <= 10


@pytest.mark.asyncio
async def test_a_compressed_answer_is_refused_and_closed(monkeypatch):
    """identity was requested; a server that compresses anyway would make the
    byte count a lie (the cap must measure what costs memory)."""
    upstream = _Upstream(monkeypatch, headers={"content-encoding": "gzip"})
    transport = PinnedSessionTransport(TARGET, max_bytes=1024)
    request = httpx2.Request("POST", "https://mcp.example.test/mcp")

    with pytest.raises(OAuthHopBlocked):
        await transport.handle_async_request(request)

    assert upstream.body.closed is True


@pytest.mark.asyncio
async def test_a_bounded_identity_body_passes_through_unchanged(monkeypatch):
    _Upstream(
        monkeypatch,
        headers={"content-encoding": "identity"},
        chunks=[b'{"tools"', b": []}"],
    )
    transport = PinnedSessionTransport(TARGET, max_bytes=1024)
    request = httpx2.Request("POST", "https://mcp.example.test/mcp")

    response = await transport.handle_async_request(request)

    assert await _drain(response.stream) == b'{"tools": []}'


@pytest.mark.asyncio
async def test_the_discovery_client_is_wired_to_the_pin():
    async with pinned_discovery_client(
        TARGET, headers={"Authorization": "Bearer t"}
    ) as client:
        transport = client._transport
        assert isinstance(transport, PinnedSessionTransport)
        assert transport._max_bytes == DISCOVERY_MAX_BYTES
        # The SDK follows a redirect within the origin unless this says none.
        assert (client.follow_redirects, client.max_redirects) == (False, 0)
        assert client.headers["Authorization"] == "Bearer t"


# A loopback listener, nothing beyond.
@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_hops_to_two_hosts_on_one_address_get_their_own_connections():
    """A pinned hop's URL names the IP, so a kept connection would be reused
    for the next host on the same address, under the first host's SNI. Two
    hops sent the way pinned_request sends them must not share one."""
    peers: list[tuple[str, int]] = []

    async def _serve(reader, writer):
        while True:
            head = await reader.readuntil(b"\r\n\r\n")
            if not head:
                break
            peers.append(writer.get_extra_info("peername"))
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n"
                b"Connection: keep-alive\r\n\r\n{}"
            )
            await writer.drain()

    async def _serve_until_closed(reader, writer):
        try:
            await _serve(reader, writer)
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(_serve_until_closed, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        async with oauth_http_client() as client:
            for host in ("mcp.example.test", "auth.example.test"):
                response = await client.get(
                    f"http://127.0.0.1:{port}/",
                    headers={"Host": host},
                    extensions={"sni_hostname": host},
                )
                assert response.status_code == 200
    finally:
        server.close()
        await server.wait_closed()

    assert len(peers) == 2
    assert peers[0] != peers[1]


# --- pinned_request: an OAuth hop's answer ---------------------------------------


def _hop_client(monkeypatch, respond) -> httpx2.AsyncClient:
    from src.server.services.mcp_oauth import http

    async def _pin(url, **kwargs):
        return TARGET

    monkeypatch.setattr(http, "pin_public_url", _pin)
    return httpx2.AsyncClient(transport=httpx2.MockTransport(respond))


@pytest.mark.asyncio
@pytest.mark.parametrize("layers", [1, 2])
async def test_a_compressed_hop_answer_is_refused_before_decoding(
    monkeypatch, layers, caplog
):
    """A decoder expands each chunk whole before the byte cap sees it, so a
    compressed answer is refused unread: no decoder ever runs on it."""
    import gzip

    from httpx2._decoders import GZipDecoder

    from src.server.services.mcp_oauth.http import pinned_request

    body = b'{"issuer": "' + b"x" * (4 * 1024 * 1024) + b'"}'
    for _ in range(layers):
        body = gzip.compress(body)
    decoded: list[int] = []
    real = GZipDecoder.decode

    def watched(self, data):
        out = real(self, data)
        decoded.append(len(out))
        return out

    monkeypatch.setattr(GZipDecoder, "decode", watched)
    client = _hop_client(
        monkeypatch,
        lambda request: httpx2.Response(
            200,
            headers={"content-encoding": ", ".join(["gzip"] * layers)},
            stream=httpx2.ByteStream(body),
        ),
    )

    monkeypatch.setattr("src.utils.refusals._seen", {})
    with (
        caplog.at_level("WARNING", logger="src.server.services.mcp_oauth.http"),
        pytest.raises(OAuthHopBlocked, match="content-encoding"),
    ):
        await pinned_request(
            client,
            "GET",
            "https://auth.example.test/.well-known/oauth-authorization-server",
        )

    assert decoded == []
    [line] = [
        r.getMessage() for r in caplog.records
        if r.getMessage().startswith("[guard:mcp_oauth.reply_coding]")
    ]
    assert "auth.example.test" in line and "/.well-known" not in line


@pytest.mark.asyncio
async def test_an_uncompressed_hop_answer_under_the_cap_is_read(monkeypatch):
    from src.server.services.mcp_oauth.http import pinned_request

    seen: list[httpx2.Request] = []

    def respond(request):
        seen.append(request)
        return httpx2.Response(200, json={"issuer": "https://auth.example.test"})

    client = _hop_client(monkeypatch, respond)

    response = await pinned_request(
        client,
        "GET",
        "https://auth.example.test/.well-known/oauth-authorization-server",
        headers={"accept-encoding": "gzip"},
    )

    assert response.json() == {"issuer": "https://auth.example.test"}
    assert seen[0].headers.get_list("accept-encoding") == ["identity"]


def _gzip_answer(status: int):
    import gzip

    def respond(request):
        return httpx2.Response(
            status,
            headers={"content-encoding": "gzip", "content-type": "application/json"},
            stream=httpx2.ByteStream(gzip.compress(b'{"error": "temporarily_unavailable"}')),
        )

    return respond


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [400, 503])
async def test_a_compressed_error_answer_keeps_its_status_and_is_left_unread(
    monkeypatch, status, caplog
):
    from httpx2._decoders import GZipDecoder

    from src.server.services.mcp_oauth.http import pinned_request

    decoded: list[bytes] = []
    real = GZipDecoder.decode
    monkeypatch.setattr(
        GZipDecoder, "decode", lambda self, data: decoded.append(data) or real(self, data)
    )
    monkeypatch.setattr("src.utils.refusals._seen", {})
    client = _hop_client(monkeypatch, _gzip_answer(status))

    with caplog.at_level("WARNING", logger="src.server.services.mcp_oauth.http"):
        response = await pinned_request(client, "POST", "https://auth.example.test/token")

    assert (response.status_code, response.content) == (status, b"")
    assert decoded == []
    [line] = [
        r.getMessage() for r in caplog.records
        if r.getMessage().startswith("[guard:mcp_oauth.reply_coding]")
    ]
    assert "left unread" in line


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status, kind", [(503, "RETRYABLE"), (400, "REJECTED"), (502, "AMBIGUOUS"), (200, "BLOCKED")]
)
async def test_a_token_answer_in_gzip_is_classified_by_its_status(monkeypatch, status, kind):
    """An error status says what the token endpoint did without its body; a
    200 whose body cannot be read is refused, since it may have spent the grant."""
    from src.server.services.mcp_oauth import tokens

    client = _hop_client(monkeypatch, _gzip_answer(status))
    monkeypatch.setattr(tokens, "oauth_http_client", lambda: client)

    with pytest.raises(tokens.TokenExchangeError) as exc:
        await tokens.exchange_token(
            "https://auth.example.test/token",
            {"grant_type": "refresh_token", "refresh_token": "rt"},
            client_info=tokens.OAuthClientInformationFull(
                client_id="c", redirect_uris=["https://app.example/cb"]
            ),
        )

    assert exc.value.kind is tokens.TokenFailure[kind]
