"""The app's GZip compresses a large answer off the event loop, and leaves its bytes alone."""

import gzip
import threading
import time

import anyio
import pytest
from starlette.middleware.gzip import GZipResponder

from src.server.app import middleware as middleware_mod

LARGE = b'{"close": 101.25}' * 8000


async def _get(chunks, *, accept=b"gzip", content_type=b"application/json"):
    async def app(scope, receive, send):
        headers = [(b"content-type", content_type)]
        await send({"type": "http.response.start", "status": 200, "headers": headers})
        for at, body in enumerate(chunks, 1):
            await send({"type": "http.response.body", "body": body, "more_body": at < len(chunks)})

    sent = []

    async def send(message):
        sent.append(message)

    scope = {"type": "http", "path": "/api/v1/bars", "headers": [(b"accept-encoding", accept)]}
    await middleware_mod._SelectiveGZip(app, minimum_size=1000)(scope, None, send)
    return dict(sent[0]["headers"]), b"".join(m["body"] for m in sent[1:])


@pytest.fixture
def threads(monkeypatch):
    used = []
    pack = GZipResponder.apply_compression

    def spy(self, body, *, more_body):
        used.append(threading.current_thread() is threading.main_thread())
        return pack(self, body, more_body=more_body)

    monkeypatch.setattr(GZipResponder, "apply_compression", spy)
    return used


@pytest.mark.asyncio
@pytest.mark.parametrize("body, on_loop", [(LARGE, False), (LARGE[:2000], True)])
async def test_only_a_large_body_is_handed_to_a_thread(threads, body, on_loop):
    headers, packed = await _get([body])

    assert threads == [on_loop]
    assert gzip.decompress(packed) == body
    assert headers[b"content-length"] == str(len(packed)).encode()


@pytest.mark.asyncio
async def test_a_streamed_answer_mixing_sizes_unpacks_to_what_was_sent(threads):
    _, packed = await _get([LARGE, b"small", LARGE, b""])

    assert threads == [False, True, False, True]
    assert gzip.decompress(packed) == LARGE + b"small" + LARGE


@pytest.mark.asyncio
async def test_an_event_stream_and_a_client_without_gzip_get_the_plain_bytes(threads):
    headers, body = await _get([LARGE], content_type=b"text/event-stream")
    assert body == LARGE and b"content-encoding" not in headers

    headers, body = await _get([LARGE], accept=b"identity")
    assert body == LARGE and headers[b"vary"] == b"Accept-Encoding"
    assert threads == []


@pytest.mark.asyncio
async def test_a_client_that_leaves_waits_for_the_thread_using_the_file(monkeypatch):
    done = []
    pack = GZipResponder.apply_compression

    def slow(self, body, *, more_body):
        time.sleep(0.2)
        done.append(pack(self, body, more_body=more_body))
        return done[-1]

    monkeypatch.setattr(GZipResponder, "apply_compression", slow)
    with anyio.move_on_after(0.05) as left:
        await _get([LARGE])

    assert left.cancel_called
    assert gzip.decompress(done[0]) == LARGE
