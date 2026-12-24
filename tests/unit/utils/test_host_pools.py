"""Pinned clients keep one connection pool per hostname.

A pinned request names the validated IP in its URL and the hostname only in
``Host`` and the TLS ``sni_hostname``. These run every pinned client against
one loopback TLS server that answers two hostnames with a certificate each,
picked by SNI, and refuses a request whose ``Host`` is not the name its
connection's TLS session was opened for (as a CDN does). Each hostname must
get a handshake of its own under its own SNI, and a hostname asked twice must
reuse its connection.
"""

from __future__ import annotations

import asyncio
import datetime
import json
import ssl
from unittest.mock import patch

import httpx
import httpx2
import pytest
import pytest_asyncio
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from src.utils import guarded_fetch
from src.utils.egress_guard import PinnedTarget
from src.utils.host_pools import HostPoolTransport, HostPoolTransport2

A, B = "a.example.test", "b.example.test"

pytestmark = [pytest.mark.needs_host("loopback"), pytest.mark.enable_socket]


def _cert(subject: str, issuer_key, issuer_name, key, *, ca: bool):
    now = datetime.datetime.now(datetime.UTC)
    builder = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, subject)]))
        .issuer_name(
            issuer_name or x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, subject)])
        )
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(hours=1))
        .add_extension(x509.BasicConstraints(ca=ca, path_length=None), critical=True)
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False
        )
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(issuer_key.public_key()),
            critical=False,
        )
    )
    if ca:
        builder = builder.add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
    else:
        builder = builder.add_extension(
            x509.SubjectAlternativeName([x509.DNSName(subject)]), critical=False
        )
    return builder.sign(issuer_key, hashes.SHA256())


@pytest.fixture(scope="module")
def pki(tmp_path_factory):
    """A CA and one leaf per hostname: (client context, {name: (cert, key) paths})."""
    root = tmp_path_factory.mktemp("pki")
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca = _cert("host-pools test CA", ca_key, None, ca_key, ca=True)
    leaves = {}
    for name in (A, B):
        key = ec.generate_private_key(ec.SECP256R1())
        cert = _cert(name, ca_key, ca.subject, key, ca=False)
        (root / f"{name}.pem").write_bytes(
            cert.public_bytes(serialization.Encoding.PEM)
        )
        (root / f"{name}.key").write_bytes(
            key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            )
        )
        leaves[name] = (str(root / f"{name}.pem"), str(root / f"{name}.key"))
    client = ssl.create_default_context(
        cadata=ca.public_bytes(serialization.Encoding.PEM).decode()
    )
    return client, leaves


class _Server:
    """Two hostnames on one address, a certificate each chosen by SNI."""

    def __init__(self, leaves) -> None:
        self.handshakes: list[str] = []
        self.misdirected = 0
        self._names: dict[int, str] = {}
        self._contexts = {}
        for name, (cert, key) in leaves.items():
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(cert, key)
            self._contexts[name] = ctx
            self._names[id(ctx)] = name
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.context.load_cert_chain(*leaves[A])
        self.context.sni_callback = self._pick

    def _pick(self, ssl_object, server_name, _ctx):
        ctx = self._contexts.get(server_name)
        if ctx is None:
            return ssl.ALERT_DESCRIPTION_UNRECOGNIZED_NAME
        ssl_object.context = ctx
        return None

    async def serve(self, reader, writer):
        name = self._names[id(writer.get_extra_info("ssl_object").context)]
        self.handshakes.append(name)
        connection = len(self.handshakes)
        try:
            while head := await reader.readuntil(b"\r\n\r\n"):
                lines = head.decode().split("\r\n")
                headers = dict(
                    (k.strip().lower(), v.strip())
                    for k, v in (
                        line.split(":", 1) for line in lines[1:] if ":" in line
                    )
                )
                if length := int(headers.get("content-length", 0)):
                    await reader.readexactly(length)
                host = headers.get("host", "").rsplit(":", 1)[0]
                if host == name:
                    status, body = "200 OK", {"sni": name, "connection": connection}
                else:
                    self.misdirected += 1
                    status, body = (
                        "421 Misdirected Request",
                        {"sni": name, "host": host},
                    )
                raw = json.dumps(body).encode()
                writer.write(
                    f"HTTP/1.1 {status}\r\nContent-Type: application/json\r\n"
                    f"Content-Length: {len(raw)}\r\n\r\n".encode()
                    + raw
                )
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()


@pytest_asyncio.fixture
async def server(pki):
    _client, leaves = pki
    srv = _Server(leaves)
    listener = await asyncio.start_server(srv.serve, "127.0.0.1", 0, ssl=srv.context)
    srv.port = listener.sockets[0].getsockname()[1]
    try:
        yield srv
    finally:
        listener.close()
        await listener.wait_closed()


def _target(server, name: str) -> PinnedTarget:
    return PinnedTarget(
        url=f"https://127.0.0.1:{server.port}/mcp",
        host=name,
        ip="127.0.0.1",
        authority=f"{name}:{server.port}",
    )


@pytest.fixture
def trust_test_ca(pki, monkeypatch):
    """Every client built from here on verifies against the test CA."""
    client_ctx, _ = pki
    for module in (
        httpx,
        httpx._transports.default,
        httpx2,
        httpx2._transports.default,
    ):
        monkeypatch.setattr(module, "create_ssl_context", lambda **_: client_ctx)


async def _relay_sends(server, names):
    from src.server.services.egress import relay

    relay._client = None
    client = relay.get_relay_client()
    answers = []
    try:
        for name in names:
            url, headers, extensions = _target(server, name).pinned_kwargs()
            response = await client.post(url, headers=headers, extensions=extensions)
            answers.append((response.status_code, response.json()))
    finally:
        await relay.close_relay_client()
    return answers


@pytest.mark.asyncio
async def test_the_relay_opens_a_session_per_vendor_hostname(server, trust_test_ca):
    answers = await _relay_sends(server, [A, B, A, B])

    assert server.handshakes == [A, B]
    assert server.misdirected == 0
    assert [(status, body["sni"]) for status, body in answers] == [
        (200, A),
        (200, B),
        (200, A),
        (200, B),
    ]
    # Each hostname's second call reused its own connection.
    assert answers[0][1]["connection"] == answers[2][1]["connection"]
    assert answers[1][1]["connection"] == answers[3][1]["connection"]


@pytest.mark.asyncio
async def test_the_relay_reuses_a_hostname_s_connection(server, trust_test_ca):
    answers = await _relay_sends(server, [A, A, A])

    assert server.handshakes == [A]
    assert {body["connection"] for _, body in answers} == {1}


async def _oauth_hops(server, names):
    from src.server.services.mcp_oauth import http as oauth_http

    async def pin(url, **_):
        return _target(server, httpx2.URL(url).host)

    answers = []
    with patch.object(oauth_http, "pin_public_url", pin):
        async with oauth_http.oauth_http_client() as client:
            for name in names:
                response = await oauth_http.pinned_request(
                    client,
                    "GET",
                    f"https://{name}/.well-known/oauth-authorization-server",
                )
                answers.append((response.status_code, json.loads(response.content)))
    return answers


@pytest.mark.asyncio
async def test_oauth_hops_to_two_hostnames_on_one_address_each_get_a_session(
    server, trust_test_ca
):
    answers = await _oauth_hops(server, [A, B, A])

    assert server.handshakes == [A, B]
    assert server.misdirected == 0
    assert [(status, body["sni"]) for status, body in answers] == [
        (200, A),
        (200, B),
        (200, A),
    ]


@pytest.mark.asyncio
async def test_oauth_hops_to_one_hostname_share_a_connection(server, trust_test_ca):
    await _oauth_hops(server, [A, A])

    assert server.handshakes == [A]


async def _guarded_gets(server, names):
    answers = []
    with (
        patch.object(guarded_fetch, "_resolve", return_value=["127.0.0.1"]),
        patch.object(guarded_fetch, "_ip_is_blocked", return_value=False),
    ):
        async with httpx.AsyncClient(
            transport=guarded_fetch.GuardedAsyncTransport()
        ) as client:
            for name in names:
                response = await client.get(f"https://{name}:{server.port}/")
                answers.append((response.status_code, response.json()))
    return answers


@pytest.mark.asyncio
async def test_guarded_fetches_to_two_hostnames_each_get_a_session(
    server, trust_test_ca
):
    answers = await _guarded_gets(server, [A, B, B, A])

    assert server.handshakes == [A, B]
    assert [(status, body["sni"]) for status, body in answers] == [
        (200, A),
        (200, B),
        (200, B),
        (200, A),
    ]


@pytest.mark.asyncio
async def test_guarded_fetches_to_one_hostname_share_a_connection(
    server, trust_test_ca
):
    await _guarded_gets(server, [A, A])

    assert server.handshakes == [A]


@pytest.mark.asyncio
async def test_past_its_cap_an_idle_hostname_s_pool_is_closed(server, pki):
    client_ctx, _ = pki
    async with httpx.AsyncClient(
        transport=HostPoolTransport(verify=client_ctx, max_hosts=1)
    ) as client:
        for name in (A, B, A):
            url, headers, extensions = _target(server, name).pinned_kwargs()
            assert (
                await client.get(url, headers=headers, extensions=extensions)
            ).status_code == 200
        assert len(client._transport._pools) == 1

    # A's pool was closed for B, so A's second request opened a new session.
    assert server.handshakes == [A, B, A]


@pytest.mark.asyncio
async def test_a_pool_with_a_response_open_is_never_closed(server, pki):
    client_ctx, _ = pki
    transport = HostPoolTransport2(verify=client_ctx, max_hosts=1)
    async with httpx2.AsyncClient(transport=transport) as client:
        url, headers, extensions = _target(server, A).pinned_kwargs()
        held = await client.send(
            client.build_request("GET", url, headers=headers, extensions=extensions),
            stream=True,
        )
        url, headers, extensions = _target(server, B).pinned_kwargs()
        assert (
            await client.get(url, headers=headers, extensions=extensions)
        ).status_code == 200
        # Past the cap, B's pool is the one closed once its response closes.
        assert [tls_name for tls_name, _ in transport._pools] == [A]
        assert json.loads(await held.aread())["sni"] == A
        await held.aclose()


@pytest.mark.asyncio
async def test_a_pool_idle_past_its_keepalive_expiry_is_closed(server, pki):
    client_ctx, _ = pki
    transport = HostPoolTransport(
        verify=client_ctx, limits=httpx.Limits(keepalive_expiry=0.1)
    )
    async with httpx.AsyncClient(transport=transport) as client:
        url, headers, extensions = _target(server, A).pinned_kwargs()
        assert (
            await client.get(url, headers=headers, extensions=extensions)
        ).status_code == 200
        [pool] = transport._pools.values()
        await asyncio.sleep(0.3)

        # No other request came: the pool and its socket were closed anyway,
        # the socket by a task of its own, awaited here (the bound only stops
        # a hang).
        assert len(transport._pools) == 0
        await asyncio.wait_for(asyncio.gather(*transport._closing), 10)
        assert pool.transport._pool.connections == []
        assert (
            await client.get(url, headers=headers, extensions=extensions)
        ).status_code == 200

    assert server.handshakes == [A, A]


@pytest.mark.asyncio
async def test_a_pool_with_a_response_open_outlives_its_keepalive_expiry(server, pki):
    client_ctx, _ = pki
    transport = HostPoolTransport2(
        verify=client_ctx, limits=httpx2.Limits(keepalive_expiry=0.1)
    )
    async with httpx2.AsyncClient(transport=transport) as client:
        url, headers, extensions = _target(server, A).pinned_kwargs()
        held = await client.send(
            client.build_request("GET", url, headers=headers, extensions=extensions),
            stream=True,
        )
        await asyncio.sleep(0.3)
        assert len(transport._pools) == 1
        assert json.loads(await held.aread())["sni"] == A
        await held.aclose()
        await asyncio.sleep(0.3)
        assert len(transport._pools) == 0
