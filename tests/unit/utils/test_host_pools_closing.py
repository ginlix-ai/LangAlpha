"""When :class:`HostPoolTransport` closes the pools it takes out.

Each pool's transport is a stand-in whose close takes a moment, so these need
no socket: a pool past the cap is trimmed once its last response closes, a
trimmed pool finishes closing however the request that trimmed it ends, and
the transport's own close waits for every pool it took out.
"""

from __future__ import annotations

import asyncio

import httpx
import pytest

from src.utils.host_pools import HostPoolTransport

CLOSE_TAKES = 0.2


class _Body(httpx.AsyncByteStream):
    """A body read off the wire, as a real pool's is: closing it releases
    its pool."""

    async def __aiter__(self):
        yield b"{}"


class _Stub(httpx.AsyncBaseTransport):
    """One pool's transport: answers every request, closes slowly."""

    reply_after = 0.0

    def __init__(self, **_kwargs) -> None:
        self.closed = False

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if self.reply_after:
            await asyncio.sleep(self.reply_after)
        return httpx.Response(200, stream=_Body())

    async def aclose(self) -> None:
        await asyncio.sleep(CLOSE_TAKES)
        self.closed = True


@pytest.fixture(autouse=True)
def _stub_pools(monkeypatch):
    monkeypatch.setattr(httpx, "AsyncHTTPTransport", _Stub)


def _pool(transport: HostPoolTransport, host: str) -> _Stub:
    return transport._pools[(host, host)].transport


@pytest.mark.asyncio
async def test_pools_kept_past_the_cap_for_open_responses_are_trimmed_as_they_close():
    transport = HostPoolTransport(max_hosts=1)
    async with httpx.AsyncClient(transport=transport) as client:
        held_a = await client.send(client.build_request("GET", "http://a.test/"), stream=True)
        held_b = await client.send(client.build_request("GET", "http://b.test/"), stream=True)
        assert len(transport._pools) == 2

        await held_a.aclose()
        await held_b.aclose()

        assert len(transport._pools) == 1


@pytest.mark.asyncio
async def test_a_trimmed_pool_finishes_closing_when_the_request_that_trimmed_it_is_cancelled(
    monkeypatch,
):
    transport = HostPoolTransport(max_hosts=1)
    async with httpx.AsyncClient(transport=transport) as client:
        await client.get("http://a.test/")
        trimmed = _pool(transport, "a.test")

        # B's request trims A, then is cancelled while A's close is underway.
        monkeypatch.setattr(_Stub, "reply_after", 1.0)
        request = asyncio.ensure_future(client.get("http://b.test/"))
        await asyncio.sleep(CLOSE_TAKES / 4)
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request

    assert trimmed.closed


@pytest.mark.asyncio
async def test_closing_the_transport_waits_for_a_pool_its_expiry_took_out():
    transport = HostPoolTransport(limits=httpx.Limits(keepalive_expiry=0.01))
    client = httpx.AsyncClient(transport=transport)
    await client.get("http://a.test/")
    expired = _pool(transport, "a.test")
    await asyncio.sleep(0.05)
    assert transport._pools == {}

    await client.aclose()

    assert expired.closed
