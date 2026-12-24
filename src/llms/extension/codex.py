"""ChatOpenAI subclass for Codex store=false backends.

System messages go out as developer messages, the shape codex-rs sends, and every
request carries the first-party client's headers. Cross-turn reasoning continuity
relies on ``include: ["reasoning.encrypted_content"]``; langchain-openai (>=1.3.4)
drops unpersisted ids under store=false and keeps encrypted reasoning items itself,
so no request-side id stripping is done here.
"""

from langchain_openai import ChatOpenAI

CODEX_ORIGINATOR = "codex_cli_rs"
CODEX_PROVIDER = "codex-oauth"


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


class ChatCodexOpenAI(ChatOpenAI):
    """ChatOpenAI for Codex store=false backends.

    Encrypted reasoning items are replayed as-is for cross-turn continuity
    (langchain-openai handles store=false id dropping).
    """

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
