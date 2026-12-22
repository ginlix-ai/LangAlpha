"""A client on a user's key carries nothing the SDK read from the server's environment.

Each SDK fills a base URL, an organization and project, extra headers or a
backend from environment variables when its constructor is not given one. On
the deployment's own client that is configuration; on a user's, which may point
at the user's own host, it would send the deployment's credentials and
identifiers there. Nothing here touches the network: the headers asserted are
the ones the built SDK client puts on every request.
"""

from __future__ import annotations

import json

import httpx2
import pytest
from langchain_core.exceptions import IncompleteStreamError

from src.llms.llm import create_llm, create_llm_from_custom

USER_KEY = "user-key-placeholder"
USER_HOST = "https://user-host.example"

OPERATOR_ENV = {
    "ANTHROPIC_API_KEY": "op-anthropic-key",
    "ANTHROPIC_AUTH_TOKEN": "op-anthropic-bearer",
    "ANTHROPIC_BASE_URL": "https://operator-anthropic.internal",
    "ANTHROPIC_API_URL": "https://operator-anthropic-api.internal",
    "ANTHROPIC_CUSTOM_HEADERS": "X-Op-Secret: op-anthropic-header\nAuthorization: Bearer op-header-token",
    "OPENAI_API_KEY": "op-openai-key",
    "OPENAI_ADMIN_KEY": "op-openai-admin-key",
    "OPENAI_ORG_ID": "org-operator",
    "OPENAI_ORGANIZATION": "org-operator-legacy",
    "OPENAI_PROJECT_ID": "proj-operator",
    "OPENAI_BASE_URL": "https://operator-openai.internal/v1",
    "OPENAI_API_BASE": "https://operator-openai-api.internal/v1",
    "OPENAI_CUSTOM_HEADERS": "X-Op-Secret: op-openai-header",
    "GOOGLE_API_KEY": "op-google-key",
    "GEMINI_API_KEY": "op-gemini-key",
    "GOOGLE_GEMINI_BASE_URL": "https://operator-gemini.internal",
}

#: Values the server's environment holds, none of which a user's client may send.
OPERATOR_VALUES = frozenset(
    {
        "op-anthropic-key",
        "op-anthropic-bearer",
        "op-anthropic-header",
        "Bearer op-header-token",
        "Bearer op-anthropic-bearer",
        "op-openai-key",
        "Bearer op-openai-key",
        "Bearer op-openai-admin-key",
        "org-operator",
        "org-operator-legacy",
        "proj-operator",
        "op-openai-header",
        "op-google-key",
        "op-gemini-key",
    }
)

_CLEARED = (
    "LANGSMITH_GATEWAY",
    "LANGSMITH_GATEWAY_API_KEY",
    "GOOGLE_GENAI_USE_VERTEXAI",
    "GOOGLE_GENAI_USE_ENTERPRISE",
    "GOOGLE_CLOUD_PROJECT",
    "GOOGLE_CLOUD_LOCATION",
    "ANTHROPIC_PROXY",
    "OPENAI_PROXY",
)


@pytest.fixture(autouse=True)
def operator_env(monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    for name in _CLEARED:
        monkeypatch.delenv(name, raising=False)
    for name, value in OPERATOR_ENV.items():
        monkeypatch.setenv(name, value)


def _sent_headers(sdk_client) -> dict[str, str]:
    """The headers every request of a stainless SDK client carries (Omit dropped)."""
    headers = {**sdk_client.auth_headers, **sdk_client.default_headers}
    return {k: v for k, v in headers.items() if isinstance(v, str)}


def _guard_lines(caplog, guard: str) -> list[str]:
    lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith(f"[guard:{guard}]")]
    for line in lines:
        assert not any(value in line for value in OPERATOR_VALUES), line
    return lines


def _assert_clean(headers: dict[str, str]) -> None:
    leaked = {k: v for k, v in headers.items() if v in OPERATOR_VALUES}
    assert not leaked, f"server environment reached a user's client: {leaked}"
    assert "X-Op-Secret" not in headers


# -- Anthropic ------------------------------------------------------------------


@pytest.mark.parametrize("base_url", [None, USER_HOST])
def test_anthropic_user_key_sends_only_the_users_key(base_url, caplog):
    llm = create_llm("claude-fable-5-2", api_key=USER_KEY, base_url=base_url)
    assert any("ANTHROPIC_CUSTOM_HEADERS (" in line for line in _guard_lines(caplog, "llm.env_withheld"))
    expected = USER_HOST if base_url else "https://api.anthropic.com"
    for sdk_client in (llm._client, llm._async_client):
        headers = _sent_headers(sdk_client)
        _assert_clean(headers)
        assert headers["X-Api-Key"] == USER_KEY
        assert "Authorization" not in headers
        assert str(sdk_client.base_url).rstrip("/") == expected


def test_anthropic_user_key_ignores_a_langsmith_gateway(monkeypatch):
    monkeypatch.delenv("ANTHROPIC_API_URL")
    monkeypatch.delenv("ANTHROPIC_BASE_URL")
    monkeypatch.setenv("LANGSMITH_GATEWAY", "https://gateway.internal")
    llm = create_llm("claude-fable-5-2", api_key=USER_KEY)
    assert llm.anthropic_api_url == "https://api.anthropic.com"


def test_anthropic_explicit_header_of_the_same_name_is_kept():
    llm = create_llm(
        "claude-fable-5-2",
        api_key=USER_KEY,
        base_url=USER_HOST,
        default_headers={"X-Op-Secret": "users-own-value"},
    )
    assert _sent_headers(llm._async_client)["X-Op-Secret"] == "users-own-value"


def test_anthropic_clients_held_to_egress_are_cleaned_too():
    llm = create_llm(
        "claude-fable-5-2",
        api_key=USER_KEY,
        base_url=USER_HOST,
        egress_transport=lambda _family: httpx2.MockTransport(lambda request: httpx2.Response(500)),
    )
    for sdk_client in (llm._client, llm._async_client):
        _assert_clean(_sent_headers(sdk_client))


def test_anthropic_copies_keep_the_cleaned_clients():
    llm = create_llm("claude-fable-5-2", api_key=USER_KEY, base_url=USER_HOST)
    _assert_clean(_sent_headers(llm.model_copy()._async_client))


def test_subscription_token_reaches_both_clients():
    """Each of ChatAnthropicOAuth's two clients reads ``_client_params``; the
    second read must still find the user's token, not fall to
    ``ANTHROPIC_AUTH_TOKEN``."""
    llm = create_llm("claude-fable-5-2-oauth", api_key=USER_KEY)
    for sdk_client in (llm._async_client, llm._client):
        headers = _sent_headers(sdk_client)
        _assert_clean(headers)
        assert headers["Authorization"] == f"Bearer {USER_KEY}"
        assert "X-Api-Key" not in headers


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "model, credential",
    [
        ("claude-fable-5-2", ("x-api-key", USER_KEY)),
        ("claude-fable-5-2-oauth", ("authorization", f"Bearer {USER_KEY}")),
    ],
)
async def test_a_cut_claude_stream_is_refused_under_a_key_and_a_subscription(model, credential):
    """LangChain refuses one only for a client whose construction is its own."""
    events = [
        {"type": "message_start", "message": {
            "id": "msg_1", "type": "message", "role": "assistant", "model": "m", "content": [],
            "stop_reason": None, "stop_sequence": None, "usage": {"input_tokens": 1, "output_tokens": 1}}},
        {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
        {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "half an"}},
    ]
    stream = "".join(f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events)
    sent = []

    def answer(request):
        sent.append(request)
        return httpx2.Response(200, headers={"content-type": "text/event-stream"}, text=stream)

    llm = create_llm(model, api_key=USER_KEY, egress_transport=lambda _family: httpx2.MockTransport(answer))
    with pytest.raises(IncompleteStreamError):
        await llm.ainvoke("hi")
    signed = {k: v for k, v in sent[0].headers.items() if k in ("x-api-key", "authorization")}
    assert signed == dict([credential])


# -- OpenAI SDK family ------------------------------------------------------------


@pytest.mark.parametrize(
    "model",
    ["gpt-6.1-terra", "gpt-6.1-terra-oauth", "glm-5.3", "qwen4-max"],
)
def test_openai_family_user_key_sends_no_operator_identity(model, caplog):
    llm = create_llm(model, api_key=USER_KEY, base_url=USER_HOST)
    (line,) = _guard_lines(caplog, "llm.env_withheld")
    for name in ("OPENAI_ORG_ID", "OPENAI_PROJECT_ID", "OPENAI_ADMIN_KEY", "OPENAI_CUSTOM_HEADERS (X-Op-Secret)"):
        assert name in line
    for sdk_client in (llm.root_client, llm.root_async_client):
        headers = _sent_headers(sdk_client)
        _assert_clean(headers)
        assert headers["Authorization"] == f"Bearer {USER_KEY}"
        assert "OpenAI-Organization" not in headers
        assert "OpenAI-Project" not in headers
        assert sdk_client.admin_api_key is None
        assert str(sdk_client.base_url).rstrip("/") == USER_HOST


def test_openai_user_key_with_no_host_goes_to_openai(caplog):
    llm = create_llm("gpt-6.1-terra", api_key=USER_KEY, base_url=None)
    assert str(llm.root_async_client.base_url).rstrip("/") == "https://api.openai.com/v1"
    assert any(
        "OPENAI_API_BASE, OPENAI_BASE_URL" in line for line in _guard_lines(caplog, "llm.env_withheld")
    )


@pytest.mark.parametrize(
    "parameters",
    [
        {"base_url": None, "openai_api_base": USER_HOST},
        {"base_url": "", "openai_api_base": USER_HOST},
        {"base_url": None, "model_kwargs": {"openai_api_base": USER_HOST}},
    ],
)
def test_openai_user_key_given_both_endpoint_names_keeps_the_host_one_names(parameters):
    llm = create_llm_from_custom(
        {"model_id": "gpt-6.1-terra", "provider": "openai", "parameters": parameters},
        api_key=USER_KEY,
    )
    assert str(llm.root_async_client.base_url).rstrip("/") == USER_HOST


def test_openai_organization_the_user_set_is_kept():
    llm = create_llm_from_custom(
        {"model_id": "gpt-6.1-terra", "provider": "openai", "parameters": {"organization": "org-user"}},
        api_key=USER_KEY,
        base_url=USER_HOST,
    )
    assert _sent_headers(llm.root_async_client)["OpenAI-Organization"] == "org-user"


def test_deployment_key_still_reads_the_environment():
    """Only a client on a user's credential is isolated: the deployment's own
    client is configured by its environment."""
    llm = create_llm("gpt-6.1-terra")
    headers = _sent_headers(llm.root_async_client)
    assert headers["Authorization"] == "Bearer op-openai-key"
    assert headers["OpenAI-Organization"] == "org-operator"


# -- Gemini -----------------------------------------------------------------------


def test_gemini_user_key_with_no_host_goes_to_google():
    llm = create_llm("gemini-4-carbon", api_key=USER_KEY)
    api_client = llm.client._api_client
    assert not api_client.vertexai
    assert api_client.api_key == USER_KEY
    assert api_client._http_options.base_url == "https://generativelanguage.googleapis.com/"
    assert api_client._http_options.headers["x-goog-api-key"] == USER_KEY


@pytest.mark.parametrize(
    "parameters",
    [
        {"client_options": {"api_endpoint": None}},
        {"client_options": {"api_endpoint": ""}},
        {"model_kwargs": {"client_options": {"api_endpoint": None}}},
        {"base_url": {"api_endpoint": None}},
    ],
)
def test_gemini_user_key_with_an_endpoint_mapping_naming_no_host_goes_to_google(parameters):
    llm = create_llm_from_custom(
        {"model_id": "gemini-4-carbon", "provider": "gemini", "parameters": parameters},
        api_key=USER_KEY,
    )
    assert llm.client._api_client._http_options.base_url == "https://generativelanguage.googleapis.com/"


@pytest.mark.parametrize(
    "parameters",
    [
        # One alias names the host, the other is present and names none.
        {"client_options": {"api_endpoint": USER_HOST}, "base_url": ""},
        {"base_url": USER_HOST, "client_options": {"api_endpoint": None}},
        {"client_options": {"api_endpoint": None}, "model_kwargs": {"base_url": USER_HOST}},
        {"client_options": {"api_endpoint": USER_HOST}, "model_kwargs": {"base_url": None}},
    ],
)
def test_gemini_user_key_given_both_endpoint_aliases_keeps_the_host_one_names(parameters):
    llm = create_llm_from_custom(
        {"model_id": "gemini-4-carbon", "provider": "gemini", "parameters": parameters},
        api_key=USER_KEY,
    )
    assert llm.client._api_client._http_options.base_url == USER_HOST


def test_gemini_user_key_keeps_the_endpoint_its_mapping_names():
    llm = create_llm_from_custom(
        {
            "model_id": "gemini-4-carbon",
            "provider": "gemini",
            "parameters": {"client_options": {"api_endpoint": USER_HOST}},
        },
        api_key=USER_KEY,
    )
    assert llm.client._api_client._http_options.base_url == USER_HOST


@pytest.mark.parametrize("flag", ["GOOGLE_GENAI_USE_VERTEXAI", "GOOGLE_GENAI_USE_ENTERPRISE"])
def test_gemini_user_key_is_refused_when_the_server_selects_vertex(monkeypatch, caplog, flag):
    """On Vertex the SDK would sign with the server's GOOGLE_API_KEY or its
    application-default credentials, whatever host the user named."""
    monkeypatch.setenv(flag, "true")
    with pytest.raises(ValueError, match="Vertex AI"):
        create_llm("gemini-4-carbon", api_key=USER_KEY, base_url=USER_HOST)
    assert _guard_lines(caplog, "llm.user_key_vertex")


@pytest.mark.parametrize("parameters", [{"vertexai": True}, {"model_kwargs": {"vertexai": True}}])
def test_gemini_user_key_cannot_ask_for_vertex(parameters, caplog):
    with pytest.raises(ValueError, match="Vertex AI"):
        create_llm_from_custom(
            {"model_id": "gemini-4-carbon", "provider": "gemini", "parameters": parameters},
            api_key=USER_KEY,
            base_url=USER_HOST,
        )
    assert _guard_lines(caplog, "llm.user_key_vertex")


# -- OpenRouter -------------------------------------------------------------------


def test_openrouter_user_key_with_no_host_goes_to_openrouter(monkeypatch, caplog):
    monkeypatch.setenv("OPENROUTER_API_BASE", "https://operator-openrouter.internal/api/v1")
    llm = create_llm_from_custom(
        {"model_id": "vendor/model", "provider": "openrouter", "parameters": {}},
        api_key=USER_KEY,
        base_url=None,
    )
    assert llm.openrouter_api_base == "https://openrouter.ai/api/v1"
    (line,) = _guard_lines(caplog, "llm.env_withheld")
    assert "OPENROUTER_API_BASE" in line


def test_openrouter_user_key_keeps_the_host_it_names(monkeypatch):
    monkeypatch.setenv("OPENROUTER_API_BASE", "https://operator-openrouter.internal/api/v1")
    llm = create_llm_from_custom(
        {"model_id": "vendor/model", "provider": "openrouter", "parameters": {}},
        api_key=USER_KEY,
        base_url=USER_HOST,
    )
    assert llm.openrouter_api_base == USER_HOST


def test_openrouter_deployment_key_still_reads_the_environment(monkeypatch):
    monkeypatch.setenv("OPENROUTER_API_KEY", "op-openrouter-key")
    monkeypatch.setenv("OPENROUTER_API_BASE", "https://operator-openrouter.internal/api/v1")
    llm = create_llm_from_custom(
        {"model_id": "vendor/model", "provider": "openrouter", "parameters": {}},
        base_url=None,
    )
    assert llm.openrouter_api_base == "https://operator-openrouter.internal/api/v1"
