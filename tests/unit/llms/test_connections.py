"""Models built one after another send on the connections the last one left."""

from __future__ import annotations

import asyncio
import json
import socket
from concurrent.futures import ThreadPoolExecutor

import pytest

from src.llms import connections
from src.llms.llm import create_llm_from_custom
from src.utils.shared_pool import SharedTransport2

pytestmark = pytest.mark.enable_socket

PROXIES = ("http_proxy", "https_proxy", "all_proxy", "openai_proxy", "anthropic_proxy", "langsmith_gateway")


@pytest.fixture(autouse=True)
def direct(monkeypatch):
    for name in PROXIES:
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)
    monkeypatch.setattr(connections, "_shared", SharedTransport2(max_idle=100, dead_after=30))


class Provider:
    """A Chat Completions and Messages endpoint that counts its connections."""

    def __init__(self) -> None:
        self.opened = 0
        self.cookies: list[bool] = []
        self.hang_up = False
        self.drop_reused = False

    async def __aenter__(self):
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self.url = f"http://127.0.0.1:{self._server.sockets[0].getsockname()[1]}"
        return self

    async def __aexit__(self, *_):
        self._server.close()

    async def _serve(self, reader, writer):
        self.opened += 1
        answered = False
        try:
            while head := (await reader.readuntil(b"\r\n\r\n")).decode().lower():
                size = int(head.split("content-length:")[1].split("\r\n")[0])
                await reader.readexactly(size)
                if answered and self.drop_reused:
                    break
                answered = True
                self.cookies.append("\r\ncookie:" in head)
                body = self._answer("/messages" in head.split("\r\n")[0])
                writer.write(
                    b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nset-cookie: who=me\r\n"
                    b"content-length: %d\r\n\r\n%s" % (len(body), body)
                )
                await writer.drain()
                if self.hang_up:
                    break
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        writer.close()

    @staticmethod
    def _answer(anthropic: bool) -> bytes:
        if anthropic:
            events = [
                {"type": "message_start", "message": {
                    "id": "m", "type": "message", "role": "assistant", "model": "x", "content": [],
                    "stop_reason": None, "stop_sequence": None, "usage": {"input_tokens": 1, "output_tokens": 1}}},
                {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
                {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "hi"}},
                {"type": "content_block_stop", "index": 0},
                {"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                 "usage": {"output_tokens": 1}},
                {"type": "message_stop"},
            ]
            return "".join(f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events).encode()
        chunk = {"id": "c", "object": "chat.completion.chunk", "created": 1, "model": "x"}
        deltas = [({"role": "assistant", "content": "hi"}, None), ({}, "stop")]
        return b"".join(
            b"data: %s\n\n" % json.dumps(
                {**chunk, "choices": [{"index": 0, "delta": delta, "finish_reason": reason}]}
            ).encode()
            for delta, reason in deltas
        ) + b"data: [DONE]\n\n"


def _model(provider: str, url: str, **parameters):
    config = {"name": "m", "model_id": "x", "provider": provider, "parameters": parameters}
    return create_llm_from_custom(config, api_key="sk-test", base_url=url)


async def _ask(model) -> str:
    return "".join([chunk.text async for chunk in model.astream("hi")])


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["cerebras", "z-ai", "anthropic"])
async def test_a_new_model_reuses_the_connection_the_last_one_left(kind):
    async with Provider() as provider:
        for _ in range(3):
            assert await _ask(_model(kind, provider.url)) == "hi"
    assert provider.opened == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["cerebras", "z-ai", "anthropic"])
async def test_a_cookie_one_model_was_given_is_not_sent_by_the_next(kind):
    async with Provider() as provider:
        for _ in range(2):
            await _ask(_model(kind, provider.url))
    assert provider.cookies == [False, False]


@pytest.mark.asyncio
async def test_a_connection_the_provider_closed_is_replaced():
    async with Provider() as provider:
        provider.hang_up = True
        for _ in range(3):
            assert await _ask(_model("cerebras", provider.url, max_retries=0)) == "hi"
            await asyncio.sleep(0.05)
    assert provider.opened == 3


@pytest.mark.asyncio
async def test_closing_one_models_client_leaves_the_others_sending():
    async with Provider() as provider:
        first, second = (_model("cerebras", provider.url) for _ in range(2))
        await _ask(first)
        await first.root_async_client.close()
        assert await _ask(second) == "hi"
    assert provider.opened == 1


@pytest.mark.asyncio
async def test_a_connection_closed_as_a_request_goes_out_on_it_is_retried():
    async with Provider() as provider:
        await asyncio.gather(*[_ask(_model("cerebras", provider.url)) for _ in range(2)])
        provider.drop_reused = True
        assert await _ask(_model("cerebras", provider.url)) == "hi"


@pytest.mark.skipif(not hasattr(socket, "TCP_USER_TIMEOUT"), reason="Linux names it")
@pytest.mark.asyncio
async def test_a_connection_the_network_dropped_is_given_up_long_before_the_read_timeout():
    async with Provider() as provider:
        await _ask(_model("cerebras", provider.url))
        [pool] = connections._shared._pools.values()
        sock = pool._pool.connections[0]._connection._network_stream.get_extra_info("socket")
        assert sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_USER_TIMEOUT) == 30_000
        # The probes end a quiet connection too, so several have to fit before that.
        idle, every = (sock.getsockopt(socket.IPPROTO_TCP, o) for o in (socket.TCP_KEEPIDLE, socket.TCP_KEEPINTVL))
        assert idle + 3 * every < 30


def test_a_model_used_in_a_second_event_loop_opens_its_own():
    async def once():
        async with Provider() as provider:
            return await _ask(_model("cerebras", provider.url)), provider.opened

    assert [asyncio.run(once()) for _ in range(3)] == [("hi", 1)] * 3
    assert len(connections._shared._pools) == 1  # a closed loop's connections go with it


def test_event_loops_in_threads_of_their_own_each_get_an_answer():
    async def once():
        async with Provider() as provider:
            return await _ask(_model("cerebras", provider.url))

    with ThreadPoolExecutor(8) as threads:
        assert list(threads.map(lambda _: asyncio.run(once()), range(40))) == ["hi"] * 40


@pytest.mark.parametrize("name, value", [
    ("HTTPS_PROXY", "http://127.0.0.1:3128"),
    ("OPENAI_PROXY", "http://127.0.0.1:3128"),
    ("LANGCHAIN_OPENAI_TCP_KEEPALIVE", "0"),
])
def test_an_environment_that_says_how_to_connect_keeps_the_sdks_own_client(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    model = _model("openai", "https://gateway.test/v1")
    assert model.root_async_client._client._transport is not connections._shared


@pytest.mark.parametrize("own", [
    {"openai_proxy": "http://127.0.0.1:3128"},
    {"http_socket_options": ()},
    {"require_finish_signal": None},
    {"model_kwargs": {"http_async_client": None}},
    {"stream_usage": None},
])
def test_a_connection_set_up_in_the_parameters_keeps_the_sdks_own_client(own):
    model = _model("openai", "https://gateway.test/v1", **own)
    assert model.root_async_client._client._transport is not connections._shared


def test_an_endpoint_left_to_langchain_is_left_whole():
    params = {"base_url": None, "model_kwargs": {"openai_api_base": "https://gateway.test/v1"}}
    connections.share_connections(params, "openai")
    assert "http_async_client" not in params


@pytest.mark.parametrize("url, required", [(None, True), ("https://gateway.test/v1", False)])
def test_openais_own_api_still_has_to_end_its_stream(monkeypatch, url, required):
    """ChatOpenAI drops the check for a client it did not build."""
    from langchain_openai import ChatOpenAI

    for name in ("OPENAI_BASE_URL", "OPENAI_API_BASE"):
        monkeypatch.delenv(name, raising=False)
    named = {"base_url": url} if url else {}
    params = {"model": "x", "api_key": "sk-test", **named}
    plain = ChatOpenAI(**params)
    connections.share_connections(params, "openai")
    shared = ChatOpenAI(**params)
    assert shared.http_async_client is not None
    assert shared._requires_finish_signal() is plain._requires_finish_signal() is required
