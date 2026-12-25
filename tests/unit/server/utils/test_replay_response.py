"""Stored history is compressed by its own response: the app's GZip leaves
``text/event-stream`` alone so that live streams arrive frame by frame."""

import zlib

import pytest
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from httpx import ASGITransport, AsyncClient
from starlette.middleware.gzip import GZipMiddleware

from src.server.utils.replay_response import replay_response

FRAMES = [f"id: {i}\nevent: message_chunk\ndata: {{\"content\": \"é{i % 7}\"}}\n\n" for i in range(9000)]
BODY = "".join(FRAMES)


async def _frames():
    for frame in FRAMES:
        yield frame


def _app() -> FastAPI:
    app = FastAPI()
    app.add_middleware(GZipMiddleware, minimum_size=500)

    @app.get("/replay")
    async def replay(request: Request):
        return replay_response(request, _frames(), source="private", headers={"X-Replay-Source": "checkpoint"})

    @app.get("/live")
    async def live():
        return StreamingResponse(_frames(), media_type="text/event-stream")

    return app


async def _raw(path: str, encoding: str):
    async with AsyncClient(transport=ASGITransport(app=_app()), base_url="http://test") as client:
        async with client.stream("GET", path, headers={"Accept-Encoding": encoding}) as resp:
            return resp.headers, b"".join([chunk async for chunk in resp.aiter_raw()])


@pytest.mark.asyncio
@pytest.mark.parametrize("encoding", ["gzip, br", "br;q=1.0, gzip;q=0.5"])
async def test_history_is_gzipped_once_for_a_client_that_takes_it(encoding):
    headers, body = await _raw("/replay", encoding)
    assert headers["content-encoding"] == "gzip"
    assert headers["content-type"].startswith("text/event-stream")
    assert headers["vary"] == "Accept-Encoding"
    assert headers["x-replay-source"] == "checkpoint"
    assert len(body) < len(BODY.encode()) / 5
    assert zlib.decompress(body, wbits=31).decode() == BODY


@pytest.mark.asyncio
@pytest.mark.parametrize("encoding", ["identity", "gzip;q=0, identity", "br, GZIP; q=0.0"])
async def test_history_is_plain_for_a_client_that_does_not(encoding):
    headers, body = await _raw("/replay", encoding)
    assert "content-encoding" not in headers
    assert body.decode() == BODY


@pytest.mark.asyncio
async def test_a_live_stream_is_left_alone():
    headers, body = await _raw("/live", "gzip")
    assert "content-encoding" not in headers
    assert body.decode() == BODY


@pytest.mark.asyncio
async def test_each_block_decodes_as_it_lands():
    request = Request({"type": "http", "headers": [(b"accept-encoding", b"gzip")]})
    chunks = [c async for c in replay_response(request, _frames(), source="private").body_iterator]
    decoder = zlib.decompressobj(31)
    assert len(chunks) > 3
    assert len(decoder.decompress(chunks[0])) >= 64 * 1024
