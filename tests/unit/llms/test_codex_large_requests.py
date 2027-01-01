"""A large request on a ChatGPT sign-in goes out as zstd, and again uncompressed
where the backend refuses it so, read off the requests the HTTP transport is handed."""

import json

import httpx2
import openai
import pytest
import zstandard
from langchain_core.messages import HumanMessage

from src.llms.extension.codex import COMPRESS_FROM_BYTES, ChatCodexOpenAI, _ZstdTransport

BARE = {"detail": "Bad Request"}
LARGE = "x" * COMPRESS_FROM_BYTES


class _Backend:
    """Answers each request in turn with the next of ``answers`` (status, body, headers)."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.sent: list[tuple[httpx2.Headers, bytes]] = []

    def __call__(self, request: httpx2.Request) -> httpx2.Response:
        self.sent.append((request.headers, request.read()))
        status, body, *headers = self.answers.pop(0)
        return httpx2.Response(status, json=body, headers=headers[0] if headers else None)

    async def answer(self, request: httpx2.Request) -> httpx2.Response:
        await request.aread()
        return self(request)


async def _send(backend: _Backend, text: str, sync: bool, retries: int = 0) -> openai.APIStatusError:
    model = ChatCodexOpenAI(
        model="gpt-6.2-sol", api_key="fake", base_url="https://chatgpt.example/codex", max_retries=retries,
        use_responses_api=True, streaming=True,
        http_client=openai.DefaultHttpxClient(transport=httpx2.MockTransport(backend)),
        http_async_client=openai.DefaultAsyncHttpxClient(transport=httpx2.MockTransport(backend.answer)),
    )
    with pytest.raises(openai.APIStatusError) as raised:
        if sync:
            model.invoke([HumanMessage(content=text)])
        else:
            await model.ainvoke([HumanMessage(content=text)])
    return raised.value


both = pytest.mark.parametrize("sync", [True, False])


@pytest.mark.asyncio
@both
async def test_a_large_request_is_compressed_whole(sync):
    backend = _Backend((500, {}))
    await _send(backend, LARGE, sync)

    [(headers, body)] = backend.sent
    assert headers["content-encoding"] == "zstd"
    assert int(headers["content-length"]) == len(body) < COMPRESS_FROM_BYTES
    assert LARGE in json.dumps(json.loads(zstandard.ZstdDecompressor().decompress(body))["input"])


@pytest.mark.asyncio
@both
async def test_an_ordinary_request_goes_out_as_it_was(sync):
    backend = _Backend((400, BARE))
    await _send(backend, "hello", sync)

    [(headers, body)] = backend.sent
    assert "content-encoding" not in headers
    assert json.loads(body)["model"] == "gpt-6.2-sol"


@pytest.mark.asyncio
@both
async def test_a_bare_refusal_of_the_compressed_form_is_sent_again_uncompressed(sync):
    """Its second answer is the one the caller gets, whatever it is."""
    backend = _Backend((400, BARE), (429, {"error": {"type": "usage_limit_reached"}}))
    assert (await _send(backend, LARGE, sync)).status_code == 429

    [(_, packed), (headers, body)] = backend.sent
    assert "content-encoding" not in headers
    assert int(headers["content-length"]) == len(body)
    assert body == zstandard.ZstdDecompressor().decompress(packed)


@pytest.mark.asyncio
@both
async def test_a_refusal_that_says_why_is_not_sent_again(sync):
    backend = _Backend((400, {"error": {"code": "invalid_prompt", "message": "Refused."}}))
    assert "Refused." in str(await _send(backend, LARGE, sync))
    assert len(backend.sent) == 1


@pytest.mark.asyncio
@both
async def test_a_retry_goes_out_uncompressed(sync):
    """A body the backend refuses compressed is uploaded so once, not once per retry."""
    again = (429, {"error": {"message": "Slow down."}}, {"retry-after-ms": "1"})
    backend = _Backend((400, BARE), again, again)
    await _send(backend, LARGE, sync, retries=1)
    assert ["content-encoding" in headers for headers, _ in backend.sent] == [True, False, False]


def test_models_sharing_a_client_wrap_its_transport_once():
    a, b = (ChatCodexOpenAI(model="gpt-6.2-sol", api_key="fake") for _ in range(2))
    for sdk in (a.root_client, b.root_client, b.root_async_client):
        assert isinstance(sdk._client._transport, _ZstdTransport)
        assert not isinstance(sdk._client._transport.inner, _ZstdTransport)
