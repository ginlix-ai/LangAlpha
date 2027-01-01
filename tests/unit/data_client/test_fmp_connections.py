"""A client opened for one request sends on the connection the last one left."""

from __future__ import annotations

import asyncio

import httpx
import pytest

from src.data_client.fmp import fmp_client
from src.data_client.fmp.fmp_client import FMPClient, FMPRequestError


@pytest.fixture(autouse=True)
def direct(monkeypatch):
    for name in ("http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)
    fmp_client._shared_transport.cache_clear()
    yield
    fmp_client._shared_transport.cache_clear()


@pytest.mark.enable_socket
@pytest.mark.asyncio
@pytest.mark.parametrize("shared, opened", [(True, 1), (False, 3)])
async def test_requests_in_a_row_share_a_connection_and_keep_their_own_key(monkeypatch, shared, opened):
    keys: list[str] = []
    connections = 0

    async def serve(reader, writer):
        nonlocal connections
        connections += 1
        try:
            while head := (await reader.readuntil(b"\r\n\r\n")).decode():
                keys.append(head.split("apikey: ")[1].split("\r\n")[0])
                writer.write(b'HTTP/1.1 200 OK\r\ncontent-length: 19\r\n\r\n[{"symbol":"AAPL"}]')
        except asyncio.IncompleteReadError:
            pass
        writer.close()

    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    monkeypatch.setattr(FMPClient, "STABLE_BASE", f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}")
    for key in ("a", "b", "c"):
        async with FMPClient(api_key=key, shared_connections=shared) as client:
            assert await client.get_batch_quotes(["AAPL"]) == [{"symbol": "AAPL"}]
    server.close()
    assert (connections, keys) == (opened, ["a", "b", "c"])


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_a_retry_opens_a_connection_when_every_kept_one_is_dead(monkeypatch):
    opened, dead = 0, False

    async def serve(reader, writer):
        nonlocal opened
        opened += 1
        old = not dead
        try:
            while await reader.readuntil(b"\r\n\r\n"):
                if dead and old:
                    break
                await asyncio.sleep(0.05)
                writer.write(b'HTTP/1.1 200 OK\r\ncontent-length: 19\r\n\r\n[{"symbol":"AAPL"}]')
        except asyncio.IncompleteReadError:
            pass
        writer.close()

    async def quotes(at_once):
        async with FMPClient(api_key="k", shared_connections=True) as client:
            return await asyncio.gather(*[client.get_batch_quotes(["AAPL"]) for _ in range(at_once)])

    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    monkeypatch.setattr(FMPClient, "STABLE_BASE", f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}")
    monkeypatch.setattr(fmp_client, "_BACKOFF_S", 0)
    await quotes(12)
    dead = True
    assert await quotes(3) == [[{"symbol": "AAPL"}]] * 3
    assert 12 < opened <= 15
    server.close()


@pytest.mark.asyncio
async def test_a_proxy_set_while_running_is_used_and_let_go_with_it(monkeypatch):
    async def through_a_proxy() -> bool:
        async with FMPClient(api_key="k", shared_connections=True) as client:
            return bool((await client._get_client())._mounts)

    assert not await through_a_proxy()
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:3128")
    assert await through_a_proxy()
    monkeypatch.delenv("HTTPS_PROXY")
    assert not await through_a_proxy()


@pytest.mark.asyncio
async def test_a_client_of_its_own_is_kept_through_a_failed_try(monkeypatch):
    """Dropped for another, it would be left open."""
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:3128")
    monkeypatch.setattr(fmp_client, "_BACKOFF_S", 0)
    async with FMPClient(api_key="k", shared_connections=True) as client:
        own = await client._get_client()

        async def drop(*_args, **_kwargs):
            raise httpx.ReadError("reset")

        monkeypatch.setattr(own, "get", drop)
        with pytest.raises(FMPRequestError):
            await client.get_batch_quotes(["AAPL"])
        assert client._client is own
    assert own.is_closed
