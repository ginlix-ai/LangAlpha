"""Image URL validation reaches public addresses only.

``validate_image_url`` fetches URLs a search result named, from the backend,
so a loopback or private target must be refused before anything is sent,
whichever way the address is spelled.
"""

import io
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from PIL import Image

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
