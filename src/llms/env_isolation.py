"""Keeping a client built on a user's credential clear of the server's environment.

Every provider SDK fills what its constructor is not given from environment
variables: a base URL, an organization and project, extra headers, a backend.
For a client on the deployment's own key that is configuration. For one on a
user's key or sign-in, which may point at a host the user chose, it would send
the deployment's identifiers and headers along with the user's request, send
the user's key wherever the deployment points its own clients, or, for Gemini,
sign with the deployment's Google credentials. A client on a user's key stays
on the Gemini API and never signs with the deployment's credentials.

What a constructor argument can pin (a base URL, Gemini's backend),
``pin_params`` pins in the constructor's kwargs. What the SDK reads regardless
(``OPENAI_CUSTOM_HEADERS``, ``ANTHROPIC_CUSTOM_HEADERS``, an organization or
project left unset), ``isolate_client`` takes back off the built SDK client.
"""

from __future__ import annotations

import os
from collections.abc import Iterable, Mapping
from typing import Any

# Each SDK's own default, given explicitly so no environment variable or
# gateway setting can replace it.
ANTHROPIC_DEFAULT_BASE_URL = "https://api.anthropic.com"
GEMINI_DEFAULT_BASE_URL = "https://generativelanguage.googleapis.com/"
OPENAI_DEFAULT_BASE_URL = "https://api.openai.com/v1"


def _param_value(params: Mapping | None, *keys: str) -> Any:
    """The first set value any level of ``params`` gives one of ``keys``."""
    from .llm import param_levels  # llm imports this module at load

    for _prefix, level in param_levels(params):
        for key in keys:
            if level.get(key):
                return level[key]
    return None


def pin_params(family: str, params: dict, model: str) -> None:
    """Pin, in the constructor kwargs of a client on a user's key, what its SDK
    would otherwise take from the environment. A host the user named, at either
    level of ``params``, is kept.
    """
    from .llm import param_levels  # llm imports this module at load

    if family == "openai":
        # Not OPENAI_API_BASE / OPENAI_BASE_URL.
        if not _param_value(params, "base_url", "openai_api_base"):
            params["base_url"] = OPENAI_DEFAULT_BASE_URL
    elif family == "anthropic":
        # Not ANTHROPIC_API_URL / ANTHROPIC_BASE_URL or a LangSmith gateway.
        if not _param_value(params, "base_url", "anthropic_api_url"):
            params["base_url"] = ANTHROPIC_DEFAULT_BASE_URL
    elif family == "gemini":
        # Kept on the Gemini API, so a user's key never signs with the
        # server's key or application-default credentials. Left to choose,
        # langchain-google-genai moves onto Vertex AI when
        # ``GOOGLE_GENAI_USE_VERTEXAI`` is set, or when the parameters ask for
        # Vertex, so a user's key never runs there.
        if _param_value(params, "vertexai", "credentials"):
            raise ValueError(
                f"Model '{model}' cannot run on Vertex AI with a "
                "user's key: remove vertexai and credentials from its parameters."
            )
        if not any("vertexai" in level for _prefix, level in param_levels(params)):
            params["vertexai"] = False
        # Not GOOGLE_GEMINI_BASE_URL or a LangSmith gateway. A mapping (in
        # ``client_options``, or ``base_url`` given as one) names its host as
        # ``api_endpoint``, and one that names none is replaced by the pin.
        endpoint = _param_value(params, "base_url", "client_options")
        if isinstance(endpoint, Mapping):
            endpoint = endpoint.get("api_endpoint")
        if not endpoint:
            params.pop("client_options", None)
            nested = params.get("model_kwargs")
            if isinstance(nested, Mapping):
                params["model_kwargs"] = {
                    k: v for k, v in nested.items() if k not in ("base_url", "client_options")
                }
            params["base_url"] = GEMINI_DEFAULT_BASE_URL
    else:
        raise ValueError(f"No environment pins for SDK family {family!r}")


def isolate_client(sdk: str, client: Any, parameters: Mapping | None, model: str) -> None:
    """Take what the SDK filled from the server's environment off a built
    client on a user's own key or sign-in. ``parameters`` are the model's own.
    """
    if sdk in ("openai", "codex", "dashscope", "deepseek", "glm", "qwq"):
        isolate_openai_clients(client, _param_value(parameters, "organization", "openai_organization"))
    elif sdk == "anthropic":
        isolate_anthropic_clients(client)
    elif sdk == "gemini":
        check_gemini_client(client, model)


def _env_header_names(var: str) -> list[str]:
    """The header names ``var`` adds, parsed the way the OpenAI and Anthropic
    SDKs parse it (one ``Name: value`` per line)."""
    raw = os.environ.get(var)
    if raw is None:
        return []
    return [line[: line.find(":")].strip() for line in raw.split("\n") if ":" in line]


def _drop_env_headers(sdk_client: Any, var: str, explicit: Iterable[str]) -> None:
    """Remove the headers ``var`` merged into ``sdk_client``.

    The SDK merges the given headers over the parsed ones by exact name, so a
    name that was also given explicitly holds the given value and stays.
    """
    keep = set(explicit)
    headers = sdk_client._custom_headers
    for name in _env_header_names(var):
        if name not in keep:
            headers.pop(name, None)


def isolate_openai_clients(llm: Any, organization: str | None) -> None:
    """Take the environment's organization, project and extra headers off an
    OpenAI-SDK chat model's clients.

    ``organization`` is the one the model's own parameters name, if any: the
    LangChain wrappers fall back to ``OPENAI_ORG_ID`` for an empty one, so it
    cannot be blanked through the constructor.
    """
    explicit = list(getattr(llm, "default_headers", None) or {})
    for sdk_client in (getattr(llm, "root_client", None), getattr(llm, "root_async_client", None)):
        if sdk_client is None:
            continue
        sdk_client.organization = organization or None
        sdk_client.project = None
        # Sent only to admin endpoints, which a chat model never calls.
        sdk_client.admin_api_key = None
        _drop_env_headers(sdk_client, "OPENAI_CUSTOM_HEADERS", explicit)
        if hasattr(sdk_client, "_ambient_authorizations"):
            sdk_client._ambient_authorizations = frozenset()


def isolate_anthropic_clients(llm: Any) -> None:
    """Take ``ANTHROPIC_CUSTOM_HEADERS`` off a ChatAnthropic's SDK clients.

    ChatAnthropic builds them lazily; reading them here builds and caches them,
    so the cleaned pair is the one every call uses.
    """
    explicit = list(llm._client_params.get("default_headers") or {})
    for name in ("_client", "_async_client"):
        _drop_env_headers(getattr(llm, name), "ANTHROPIC_CUSTOM_HEADERS", explicit)


def check_gemini_client(llm: Any, model: str) -> None:
    """Refuse a Gemini client on a user's key that the SDK put on Vertex AI.

    LangChain is told ``vertexai=False``, but builds google-genai's client
    without it, and that client reads ``GOOGLE_GENAI_USE_VERTEXAI`` and
    ``GOOGLE_GENAI_USE_ENTERPRISE`` again on its own.
    """
    api_client = getattr(getattr(llm, "client", None), "_api_client", None)
    if api_client is not None and api_client.vertexai:
        raise ValueError(
            f"Model '{model}' cannot run on a user's Gemini key while the server "
            "environment puts Gemini clients on Vertex AI "
            "(GOOGLE_GENAI_USE_VERTEXAI or GOOGLE_GENAI_USE_ENTERPRISE)."
        )
