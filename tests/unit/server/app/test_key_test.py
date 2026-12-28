"""
Tests for the key test endpoint models and helpers (src/server/app/api_keys.py).

Covers TestApiKeyRequest Pydantic validation and the _sanitize_error helper.
No HTTP calls — tests the validation model and utility function directly.
"""

import pytest
from pydantic import ValidationError


# ---------------------------------------------------------------------------
# TestApiKeyRequest validation
# ---------------------------------------------------------------------------


def test_valid_provider_and_key():
    """Valid provider and key format passes validation."""
    from src.server.app.api_keys import TestApiKeyRequest

    req = TestApiKeyRequest(provider="anthropic", api_key="sk-" + "a" * 20)
    assert req.provider == "anthropic"
    assert req.api_key == "sk-" + "a" * 20


def test_empty_key_allowed():
    """Empty key is allowed for local providers (lm-studio, vllm, ollama)."""
    from src.server.app.api_keys import TestApiKeyRequest

    req = TestApiKeyRequest(provider="lm-studio", api_key="")
    assert req.api_key == ""


def test_key_too_long():
    """Key longer than 4096 chars raises validation error."""
    from src.server.app.api_keys import TestApiKeyRequest

    with pytest.raises(ValidationError) as exc_info:
        TestApiKeyRequest(provider="openai", api_key="k" * 4097)

    errors = exc_info.value.errors()
    assert any("4096" in str(e["msg"]) for e in errors)


def test_non_ascii_key():
    """Non-ASCII key raises validation error."""
    from src.server.app.api_keys import TestApiKeyRequest

    with pytest.raises(ValidationError) as exc_info:
        TestApiKeyRequest(provider="openai", api_key="sk-" + "\u00e9" * 20)

    errors = exc_info.value.errors()
    assert any("ASCII" in str(e["msg"]) for e in errors)


# ---------------------------------------------------------------------------
# _sanitize_error
# ---------------------------------------------------------------------------


def test_sanitize_error_redacts_key_fragments():
    """_sanitize_error strips API key fragments from error messages."""
    from src.server.services.llm.key_probe import sanitize_error as _sanitize_error

    msg = "Invalid API key: sk-ant-api03-abcdefghijklmn for account"
    sanitized = _sanitize_error(msg)
    assert "sk-ant-api03-abcdefghijklmn" not in sanitized
    assert "[REDACTED]" in sanitized
    # Non-key text should remain
    assert "Invalid API key:" in sanitized
    assert "for account" in sanitized


def test_sanitize_error_leaves_safe_messages():
    """_sanitize_error leaves messages without key fragments untouched."""
    from src.server.services.llm.key_probe import sanitize_error as _sanitize_error

    msg = "Connection refused: timeout after 5s"
    assert _sanitize_error(msg) == msg


# ---------------------------------------------------------------------------
# check_key: the model a key is tried with
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("provider", ["z-ai-coding", "minimax-coding"])
async def test_a_plan_with_no_rows_of_its_own_is_tried_with_its_brands_model(monkeypatch, provider):
    # A coding plan serves its brand's models; trying it with another lab's
    # model reads as a refused key when the key is fine.
    from src.llms.llm import LLM
    from src.server.services.llm import key_probe

    mc = LLM.get_model_config()
    brand_models = mc.manifest["models"].get(mc.get_parent_provider(provider)) or []
    if mc.manifest["models"].get(provider) or not brand_models:
        pytest.skip("the manifest no longer has this plan without rows of its own")
    tried = []

    async def probe(api_key, model, info, base_url, timeout, *, transport=None):
        tried.append(model)
        return {"models_found": 0, "model": model}

    monkeypatch.setitem(key_probe._SDK_TEST_DISPATCH, "openai", (probe, "fallback-model"))
    result = await key_probe.check_key(provider, {"sdk": "openai"}, "sk-test", None)

    assert result["success"] is True
    assert tried == [brand_models[0]["id"]]


@pytest.mark.asyncio
async def test_a_refusal_never_echoes_the_tested_key_whatever_its_shape(monkeypatch):
    # A custom endpoint may echo a key no known prefix matches.
    import httpx

    from src.server.services.llm import key_probe

    key = "plainTokenWithNoKnownPrefix123"

    async def probe(api_key, model, info, base_url, timeout, *, transport=None):
        request = httpx.Request("GET", "https://gateway.example/v1/models")
        raise httpx.HTTPStatusError(
            "refused", request=request,
            response=httpx.Response(401, json={"error": f"Bearer {api_key} is not valid"}, request=request),
        )

    monkeypatch.setitem(key_probe._SDK_TEST_DISPATCH, "openai", (probe, "some-model"))
    result = await key_probe.check_key("custom-gateway", {"sdk": "openai"}, key, "https://gateway.example/v1")

    assert result["success"] is False
    assert key not in result["error"]
    assert "[REDACTED]" in result["error"]


# ---------------------------------------------------------------------------
# The one-token call's answer is read as sent
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("coding", ["gzip", "gzip, gzip", "zstd"])
async def test_a_compressed_answer_is_kept_to_its_status_unread(coding):
    # Decoding a chunk is unbounded and runs before the byte cap sees it, so
    # a compressed refusal is never decoded: only its status is kept.
    import gzip

    import httpx

    from src.server.services.llm import key_probe

    body = b'{"error": "' + b"x" * (1024 * 1024) + b'"}'
    for _ in coding.split(","):
        body = gzip.compress(body)
    transport = httpx.MockTransport(
        lambda request: httpx.Response(
            401, headers={"content-encoding": coding}, stream=httpx.ByteStream(body)
        )
    )

    resp = await key_probe._send(
        "POST", "https://gateway.example/v1/chat/completions", 5.0, transport
    )

    assert resp.status_code == 401
    assert resp.content == b""


@pytest.mark.asyncio
async def test_an_uncompressed_answer_is_read_and_asked_for_as_such():
    import httpx

    from src.server.services.llm import key_probe

    seen: list[httpx.Request] = []

    def respond(request):
        seen.append(request)
        return httpx.Response(401, json={"error": {"message": "bad key"}})

    resp = await key_probe._send(
        "POST",
        "https://gateway.example/v1/chat/completions",
        5.0,
        httpx.MockTransport(respond),
    )

    assert resp.status_code == 401
    assert resp.json() == {"error": {"message": "bad key"}}
    assert seen[0].headers["accept-encoding"] == "identity"


@pytest.mark.asyncio
@pytest.mark.parametrize("on_plan", [True, False])
async def test_a_plans_key_is_told_from_its_vendors_other_keys(on_plan):
    """Both kinds of Fireworks key list the same models, so a Nexus key is
    checked on the one model only that plan answers."""
    import json

    import httpx

    from src.llms.llm import LLM
    from src.server.services.llm.key_probe import check_key

    asked = []

    def respond(request):
        asked.append((request.url.path, json.loads(request.content)["model"]))
        if on_plan:
            return httpx.Response(200, json={"content": []})
        return httpx.Response(403, json={"error": {"message": "Only available on the plan."}})

    info = LLM.get_model_config().get_provider_info("fireworks-nexus")
    result = await check_key("fireworks-nexus", info, "k", None, transport=httpx.MockTransport(respond))

    assert asked == [("/inference/v1/messages", "auto")]
    assert result["success"] is on_plan
    assert on_plan or result["error"] == "Only available on the plan."
