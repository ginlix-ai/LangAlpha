"""ChatOpenAI subclass for Codex store=false backends.

System messages go out as developer messages, the shape codex-rs sends, and every
request carries the first-party client's headers. Cross-turn reasoning continuity
relies on ``include: ["reasoning.encrypted_content"]``; langchain-openai (>=1.3.4)
drops unpersisted ids under store=false and keeps encrypted reasoning items itself,
so no request-side id stripping is done here. A large request goes out compressed,
as codex-rs sends it.
"""

import logging
from typing import Self

import httpx2
import zstandard
from langchain_openai import ChatOpenAI
from pydantic import model_validator

from src.llms.codex_wire import CODEX_PROVIDER

logger = logging.getLogger(__name__)

CODEX_ORIGINATOR = "codex_cli_rs"


def codex_client_version() -> str:
    """The Codex CLI version this server presents itself as.

    One value, ``client_version`` on ``codex-oauth`` in providers.json, for the
    request path and the model list: the backend gates which models an account
    sees on it (each model names a minimum: 0.164.0 hid GPT-6.2, which needs
    0.166.0), so the two must never disagree and the value must keep up with
    the newest model shipped.
    """
    from src.llms.llm import LLM

    return LLM.get_model_config().get_provider_info(CODEX_PROVIDER)["client_version"]


def codex_identity_headers() -> dict[str, str]:
    """The first-party client identity the codex backend requires.

    Without an originator naming a known client and a User-Agent carrying the
    matching ``<originator>/`` prefix, newer models 404 "Model not found".
    """
    return {"originator": CODEX_ORIGINATOR, "User-Agent": f"{CODEX_ORIGINATOR}/{codex_client_version()}"}


# Header spellings the first-party codex clients send the session in: codex-rs
# session-id/thread-id, opencode/hermes session_id.
_SESSION_HEADERS = ("session-id", "thread-id", "session_id")

# Fields the codex backend leaves out of a Responses stream on request, as
# codex-rs asks for them (``build_responses_headers``, ``with_default_stream_exclusions``):
# the tool list echoed on created, in_progress and completed, per-item usage,
# sequence numbers on text deltas, and the ciphertext on a reasoning item's
# ``added``, which langchain-openai discards for the complete one on ``done``.
# Nothing reads any of them, and on a short turn they are most of the download.
# api.openai.com ignores both headers.
_STREAM_EXCLUSIONS = {
    "x-codex-exclude": "tools,usage.attribution",
    "x-codex-exclude-stream-fields": "delta.sequence_number,reasoning.added.encrypted_content",
}


def codex_request_headers(pinned: dict[str, str], session_id: str | None) -> dict[str, str]:
    """The headers codex-rs sends, under the ones a model's config pins.

    A pin wins over a default of the same name in any case, so the two never
    contradict each other on the wire. The session headers are the cache
    affinity: the backend routes its prompt cache by them, not by
    ``prompt_cache_key`` (wire-tested ~3x fewer warm-chain misses).
    """
    defaults = {**codex_identity_headers(), **_STREAM_EXCLUSIONS}
    if session_id:
        defaults |= dict.fromkeys(_SESSION_HEADERS, session_id)
    taken = {name.lower() for name in pinned}
    return {**{name: value for name, value in defaults.items() if name.lower() not in taken}, **pinned}


# Bodies from this size on are compressed, for the upload they save. A smaller
# one has little to save and would still risk the refusal below.
COMPRESS_FROM_BYTES = 512 * 1024


class _ZstdTransport(httpx2.BaseTransport, httpx2.AsyncBaseTransport):
    """Sends a large JSON body as zstd (codex-rs, ``Compression::Zstd``), and
    again as it was where the backend refuses the compressed form.

    It answers a bare 400 to a valid zstd body with a very compressible stretch
    in it (openai/codex#61489, #60594), and takes the same JSON uncompressed.
    The resend belongs here, under the SDK: above it a 400 is the request's own
    fault, and is answered by stripping the thread's reasoning.
    """

    def __init__(self, inner):
        self.inner = inner

    def handle_request(self, request: httpx2.Request) -> httpx2.Response:
        if (packed := _compressed(request)) is None:
            return self.inner.handle_request(request)
        response = self.inner.handle_request(packed)
        if response.status_code == 400:
            response.read()
            if _refused_compressed(response, request, packed):
                response.close()
                return self.inner.handle_request(request)
        return response

    async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
        if (packed := _compressed(request)) is None:
            return await self.inner.handle_async_request(request)
        response = await self.inner.handle_async_request(packed)
        if response.status_code == 400:
            await response.aread()
            if _refused_compressed(response, request, packed):
                await response.aclose()
                return await self.inner.handle_async_request(request)
        return response

    def close(self) -> None:
        self.inner.close()

    async def aclose(self) -> None:
        await self.inner.aclose()


def _compressed(request: httpx2.Request) -> httpx2.Request | None:
    """``request`` with its body as zstd, or None for one to send as it is: a
    retry of the SDK's among them, or each would upload a refused body twice."""
    if request.method != "POST" or "content-encoding" in request.headers:
        return None
    if request.headers.get("x-stainless-retry-count", "0") != "0":
        return None
    body = request.content
    if len(body) < COMPRESS_FROM_BYTES:
        return None
    packed = zstandard.ZstdCompressor().compress(body)
    headers = request.headers.copy()
    headers["content-encoding"] = "zstd"
    headers["content-length"] = str(len(packed))
    return httpx2.Request(request.method, request.url, headers=headers, content=packed, extensions=request.extensions)


def _refused_compressed(response: httpx2.Response, request: httpx2.Request, packed: httpx2.Request) -> bool:
    """Whether the 400 is the backend's bare one, which names nothing wrong
    with the request; one that does would meet the same answer again."""
    try:
        bare = response.json() == {"detail": "Bad Request"}
    except ValueError:
        return False
    if bare:
        logger.warning(
            "[codex] compressed request refused, sent again uncompressed: %d bytes, %d as zstd",
            len(request.content), len(packed.content),
        )
    return bare


class ChatCodexOpenAI(ChatOpenAI):
    """ChatOpenAI for Codex store=false backends.

    Encrypted reasoning items are replayed as-is for cross-turn continuity
    (langchain-openai handles store=false id dropping).
    """

    @model_validator(mode="after")
    def _compress_large_requests(self) -> Self:
        """Put around the transports langchain-openai built, not on a client of
        our own, which would lose its keepalive and timeout tuning. Models share
        its sync client, so each transport is wrapped once."""
        def wrap(transport):
            return transport if transport is None or isinstance(transport, _ZstdTransport) else _ZstdTransport(transport)

        for sdk in (self.root_client, self.root_async_client):
            if sdk:
                client = sdk._client
                client._transport = wrap(client._transport)
                # A proxy from the environment has a transport of its own.
                client._mounts = {pattern: wrap(mounted) for pattern, mounted in client._mounts.items()}
        return self

    def _get_request_payload(self, input_, *, stop=None, **kwargs):
        """Send each system message as a developer message where it stands.

        Developer is what codex-rs sends, so it is the shape this backend is
        built for; it refused ``role:"system"`` before and accepts it today only
        unannounced. Never the top-level ``instructions`` field: GPT-6.2 leaves
        it out of the cached prefix (7-33% warm hits against 95%).
        """
        payload = super()._get_request_payload(input_, stop=stop, **kwargs)
        for item in payload.get("input") or ():
            if isinstance(item, dict) and item.get("role") == "system":
                item["role"] = "developer"
        return payload


class ChatGPTPlan(ChatOpenAI):
    """Official Sign in with ChatGPT. The host supplies auth and keeps the session."""

    @model_validator(mode="after")
    def _stateless_history(self) -> Self:
        # Chaining would discard messages before the most recent response ID.
        self.use_previous_response_id = False
        return self

    def _get_request_payload(self, input_, *, stop=None, **kwargs):
        # LangChain needs this before it serializes reasoning and message IDs.
        kwargs["store"] = False
        payload = super()._get_request_payload(input_, stop=stop, **kwargs)
        for key in (
            "background", "conversation", "max_output_tokens", "max_tool_calls", "metadata",
            "moderation", "multi_agent", "prompt", "prompt_cache_retention", "safety_identifier",
            "temperature", "top_logprobs", "top_p", "truncation", "user", "previous_response_id",
        ):
            payload.pop(key, None)
        payload["stream"] = True
        for item in payload["input"]:
            if item.get("role") == "system":
                item["role"] = "developer"
        tools = payload.pop("tools", [])
        if tools:
            payload["input"].insert(0, {"role": "developer", "type": "additional_tools", "tools": tools})
        return payload
