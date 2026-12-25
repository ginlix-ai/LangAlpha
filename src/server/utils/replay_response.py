"""The response a thread's stored history replays through."""

from __future__ import annotations

import asyncio
import re
import zlib
from collections.abc import AsyncIterator, Mapping

from fastapi import Request
from fastapi.responses import StreamingResponse

from src.observability import observe_replay_stream

_BLOCK_BYTES = 64 * 1024
# Past 6 a replay costs several times the CPU for about a percent of its size.
_GZIP_LEVEL = 6
_GZIP_WBITS = 16 + zlib.MAX_WBITS


async def _in_blocks(frames: AsyncIterator[str], *, gzip: bool) -> AsyncIterator[bytes]:
    """The frames joined into blocks, each decodable as it lands: thousands of
    small frames would each cost a write, and a flush that undoes most of the
    compression."""
    packer = zlib.compressobj(_GZIP_LEVEL, zlib.DEFLATED, _GZIP_WBITS) if gzip else None
    block = bytearray()

    async def take() -> bytes:
        data = bytes(block)
        block.clear()
        if packer is None:
            return data
        # Off the loop: a send that never waits would otherwise hold every
        # other request on this worker while a long history compresses.
        return await asyncio.to_thread(
            lambda: packer.compress(data) + packer.flush(zlib.Z_SYNC_FLUSH)
        )

    async for frame in frames:
        block += frame.encode()
        if len(block) >= _BLOCK_BYTES:
            yield await take()
    if block:
        yield await take()
    if packer is not None:
        yield packer.flush()


def _takes_gzip(accept_encoding: str) -> bool:
    """Whether the header names gzip and does not refuse it (``gzip;q=0``)."""
    for coding in accept_encoding.lower().split(","):
        name, _, params = coding.partition(";")
        if name.strip() == "gzip":
            return re.fullmatch(r"\s*q\s*=\s*0(\.0*)?\s*", params) is None
    return False


def replay_response(
    request: Request,
    frames: AsyncIterator[str],
    *,
    source: str,
    headers: Mapping[str, str] | None = None,
) -> StreamingResponse:
    """Stored history as SSE, compressed here because the app's GZip leaves
    ``text/event-stream`` alone, as a live stream needs, so without a proxy
    that compresses it history goes out whole. It is
    already finished, so it can wait for a block to fill. Never use it for a
    stream that waits on a run."""
    gzip = _takes_gzip(request.headers.get("accept-encoding", ""))
    return StreamingResponse(
        # Observed inside the blocks: it counts frames, and bytes uncompressed.
        _in_blocks(observe_replay_stream(frames, source=source), gzip=gzip),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Vary": "Accept-Encoding",
            **({"Content-Encoding": "gzip"} if gzip else {}),
            **(headers or {}),
        },
    )
