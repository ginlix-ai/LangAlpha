"""Image URL validation reaches public addresses only.

``validate_image_url`` fetches URLs a search result named, from the backend,
so a loopback or private target must be refused before anything is sent,
whichever way the address is spelled.
"""

import gzip
import io
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import pytest
from PIL import Image

from src.tools.utils import validation_utils
from src.tools.utils.validation_utils import validate_image_url


def _png() -> bytes:
    out = io.BytesIO()
    Image.new("RGB", (2, 2)).save(out, format="PNG")
    return out.getvalue()


PNG = _png()


class _ImageHandler(BaseHTTPRequestHandler):
    def _answer(self, body: bytes) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "image/png")
        self.send_header("Content-Length", str(len(PNG)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def do_HEAD(self) -> None:  # noqa: N802
        self._answer(b"")

    def do_GET(self) -> None:  # noqa: N802
        self._answer(PNG)

    def log_message(self, *args) -> None:
        pass


class _DualStackServer(ThreadingHTTPServer):
    """Records every connection it accepts, a TLS attempt on its plain port too."""

    address_family = socket.AF_INET6
    connections = 0

    def verify_request(self, request, client_address) -> bool:
        type(self).connections += 1
        return True

    def server_bind(self) -> None:
        self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        super().server_bind()


def _ipv6_loopback() -> bool:
    try:
        with socket.socket(socket.AF_INET6) as s:
            s.bind(("::1", 0))
        return True
    except OSError:
        return False


@pytest.fixture
def image_server():
    _DualStackServer.connections = 0
    server = _DualStackServer(("::", 0), _ImageHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_address[1]
    finally:
        server.shutdown()
        server.server_close()


@pytest.mark.enable_socket
@pytest.mark.skipif(not _ipv6_loopback(), reason="no IPv6 loopback")
@pytest.mark.asyncio
@pytest.mark.parametrize("strict", [True, False])
@pytest.mark.parametrize(
    "host", ["127.0.0.1", "[::1]", "[::ffff:127.0.0.1]", "[0:0:0:0:0:ffff:7f00:1]"]
)
async def test_loopback_image_url_is_refused_unsent(image_server, host, strict):
    url = f"http://{host}:{image_server}/i.png"
    assert await validate_image_url(url, timeout=2, strict=strict) is None
    assert _DualStackServer.connections == 0


# --- What is read of an answer ---------------------------------------------------


def _serving(monkeypatch, respond):
    monkeypatch.setattr(
        validation_utils,
        "_image_client",
        lambda timeout: httpx.AsyncClient(transport=httpx.MockTransport(respond)),
    )


@pytest.mark.asyncio
async def test_an_uncompressed_image_under_the_cap_is_validated(monkeypatch):
    seen: list[httpx.Request] = []

    def respond(request):
        seen.append(request)
        return httpx.Response(200, headers={"content-type": "image/png"}, content=PNG)

    _serving(monkeypatch, respond)

    assert await validation_utils._check_url_downloadable(
        "https://cdn.example/i.png", 2, retry=False
    )
    assert seen[0].headers["accept-encoding"] == "identity"


@pytest.mark.asyncio
@pytest.mark.parametrize("layers", [1, 2])
async def test_a_compressed_image_is_refused_before_decoding(monkeypatch, layers):
    """Decoding a chunk is unbounded, so a compressed body is never decoded:
    nothing larger than what was sent is ever handed to the image check."""
    body = PNG + b"\0" * (1024 * 1024)
    for _ in range(layers):
        body = gzip.compress(body)
    _serving(
        monkeypatch,
        lambda request: httpx.Response(
            200,
            headers={
                "content-type": "image/png",
                "content-encoding": ", ".join(["gzip"] * layers),
            },
            stream=httpx.ByteStream(body),
        ),
    )
    opened: list[int] = []
    real_open = validation_utils.Image.open
    monkeypatch.setattr(
        validation_utils.Image,
        "open",
        lambda fp: opened.append(len(fp.getvalue())) or real_open(fp),
    )

    assert not await validation_utils._check_url_downloadable(
        "https://cdn.example/i.png", 2, retry=False
    )
    assert opened == []


@pytest.mark.asyncio
async def test_an_image_past_the_cap_is_refused(monkeypatch):
    monkeypatch.setattr(validation_utils, "_MAX_IMAGE_BYTES", len(PNG) - 1)
    _serving(
        monkeypatch,
        lambda request: httpx.Response(
            200, headers={"content-type": "image/png"}, stream=httpx.ByteStream(PNG)
        ),
    )

    assert not await validation_utils._check_url_downloadable(
        "https://cdn.example/i.png", 2, retry=False
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("strict", [True, False])
async def test_a_redirect_body_is_never_read(monkeypatch, strict):
    """httpx's own following reads and decodes a redirect's whole body."""
    read: list[str] = []

    class Body(httpx.AsyncByteStream):
        async def __aiter__(self):
            read.append("redirect")
            yield b"x" * 1024

    def respond(request):
        if request.url.path == "/old.png":
            return httpx.Response(
                302,
                headers={"location": "/i.png", "content-encoding": "gzip"},
                stream=Body(),
            )
        return httpx.Response(200, headers={"content-type": "image/png"}, content=PNG)

    _serving(monkeypatch, respond)

    assert await validate_image_url(
        "https://cdn.example/old.png", timeout=2, strict=strict
    )
    assert read == []


@pytest.mark.asyncio
async def test_a_head_answer_is_judged_by_its_headers_alone(monkeypatch):
    read: list[str] = []

    class Body(httpx.AsyncByteStream):
        async def __aiter__(self):
            read.append("body")
            yield b"x" * 1024

    _serving(
        monkeypatch,
        lambda request: httpx.Response(
            200,
            headers={"content-type": "image/png", "content-encoding": "gzip"},
            stream=Body(),
        ),
    )

    assert await validate_image_url(
        "https://cdn.example/i.png", timeout=2, strict=False
    )
    assert read == []
