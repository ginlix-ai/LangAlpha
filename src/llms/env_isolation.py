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

import logging
import os
from collections.abc import Iterable, Mapping
from typing import Any

from src.utils.refusals import refused

logger = logging.getLogger(__name__)

# Each SDK's own default, given explicitly so no environment variable or
# gateway setting can replace it.
ANTHROPIC_DEFAULT_BASE_URL = "https://api.anthropic.com"
GEMINI_DEFAULT_BASE_URL = "https://generativelanguage.googleapis.com/"
OPENAI_DEFAULT_BASE_URL = "https://api.openai.com/v1"
OPENROUTER_DEFAULT_BASE_URL = "https://openrouter.ai/api/v1"


#: The environment variables each family's base-URL pin stands in for.
_BASE_URL_ENV = {
    "openai": ("OPENAI_BASE_URL", "OPENAI_API_BASE"),
    "anthropic": ("ANTHROPIC_BASE_URL", "ANTHROPIC_API_URL", "LANGSMITH_GATEWAY"),
    "gemini": ("GOOGLE_GEMINI_BASE_URL", "LANGSMITH_GATEWAY"),
    "openrouter": ("OPENROUTER_API_BASE",),
}


def _base_url_env(family: str) -> list[str]:
    """Those of ``family``'s base-URL variables the server's environment sets."""
    return [name for name in _BASE_URL_ENV[family] if os.environ.get(name)]


def _report_withheld(model: str, names: Iterable[str]) -> None:
    """Log which of the server's settings a client on a user's key goes without."""
    names = sorted(set(names))
    if names:
        refused(
            logger,
            "llm.env_withheld",
            "a client on a user's own key (model %s) does not use the server's %s",
            model,
            ", ".join(names),
            key=",".join(names),
        )


def _param_value(params: Mapping | None, *keys: str) -> Any:
    """The first set value any level of ``params`` gives one of ``keys``."""
    from .llm import param_levels  # llm imports this module at load

    for _prefix, level in param_levels(params):
        for key in keys:
            if level.get(key):
                return level[key]
    return None


def _one_endpoint(
    params: dict, names: tuple[str, ...], default: str, model: str, family: str
) -> None:
    """Give the client one endpoint argument, ``base_url``: the first host
    any of ``names`` gives at either level of ``params`` (a mapping names it
    as ``api_endpoint``), else ``default``. Given two names for one field, a
    client may take the one that names none, and then reads the environment.
    """
    from .llm import param_levels  # llm imports this module at load

    endpoint = None
    for _prefix, level in param_levels(params):
        for key in names:
            value = level.get(key)
            if isinstance(value, Mapping):
                value = value.get("api_endpoint")
            if not endpoint and isinstance(value, str) and value:
                endpoint = value
    for key in names:
        params.pop(key, None)
    nested = params.get("model_kwargs")
    if isinstance(nested, Mapping):
        params["model_kwargs"] = {k: v for k, v in nested.items() if k not in names}
    params["base_url"] = endpoint or default
    if not endpoint:
        _report_withheld(model, _base_url_env(family))


def pin_params(family: str, params: dict, model: str) -> None:
    """Pin, in the constructor kwargs of a client on a user's key, what its SDK
    would otherwise take from the environment. A host the user named, at either
    level of ``params``, is kept.
    """
    from .llm import param_levels  # llm imports this module at load

    if family == "openai":
        # Not OPENAI_API_BASE / OPENAI_BASE_URL. ``openai_api_base`` is the
        # field ``base_url`` is an alias of.
        _one_endpoint(params, ("base_url", "openai_api_base"), OPENAI_DEFAULT_BASE_URL, model, family)
    elif family == "anthropic":
        # Not ANTHROPIC_API_URL / ANTHROPIC_BASE_URL or a LangSmith gateway.
        if not _param_value(params, "base_url", "anthropic_api_url"):
            params["base_url"] = ANTHROPIC_DEFAULT_BASE_URL
            _report_withheld(model, _base_url_env(family))
    elif family == "gemini":
        # Kept on the Gemini API, so a user's key never signs with the
        # server's key or application-default credentials. Left to choose,
        # langchain-google-genai moves onto Vertex AI when
        # ``GOOGLE_GENAI_USE_VERTEXAI`` is set, or when the parameters ask for
        # Vertex, so a user's key never runs there.
        if _param_value(params, "vertexai", "credentials"):
            refused(
                logger,
                "llm.user_key_vertex",
                "refused model %s on a user's Gemini key: its parameters ask for Vertex AI "
                "(vertexai or credentials)",
                model,
                key=model,
            )
            raise ValueError(
                f"Model '{model}' cannot run on Vertex AI with a "
                "user's key: remove vertexai and credentials from its parameters."
            )
        if not any("vertexai" in level for _prefix, level in param_levels(params)):
            params["vertexai"] = False
        # Not GOOGLE_GEMINI_BASE_URL or a LangSmith gateway. ``client_options``
        # is an alias of ``base_url``, and either may be a mapping naming its
        # host as ``api_endpoint``.
        _one_endpoint(params, ("base_url", "client_options"), GEMINI_DEFAULT_BASE_URL, model, family)
    elif family == "openrouter":
        # Not OPENROUTER_API_BASE. Read after the client's own aliases are
        # folded into ``base_url`` (``ChatOpenRouterClient.factory_kwargs``).
        if not _param_value(params, "base_url"):
            params["base_url"] = OPENROUTER_DEFAULT_BASE_URL
            _report_withheld(model, _base_url_env(family))
    else:
        raise ValueError(f"No environment pins for SDK family {family!r}")


def isolate_client(sdk: str, client: Any, parameters: Mapping | None, model: str) -> None:
    """Take what the SDK filled from the server's environment off a built
    client on a user's own key or sign-in. ``parameters`` are the model's own.
    """
    if sdk in ("openai", "codex", "dashscope", "deepseek", "glm", "qwq"):
        _report_withheld(
            model,
            isolate_openai_clients(
                client, _param_value(parameters, "organization", "openai_organization")
            ),
        )
    elif sdk == "anthropic":
        _report_withheld(model, isolate_anthropic_clients(client))
    elif sdk == "gemini":
        check_gemini_client(client, model)


def _env_header_names(var: str) -> list[str]:
    """The header names ``var`` adds, parsed the way the OpenAI and Anthropic
    SDKs parse it (one ``Name: value`` per line)."""
    raw = os.environ.get(var)
    if raw is None:
        return []
    return [line[: line.find(":")].strip() for line in raw.split("\n") if ":" in line]


def _drop_env_headers(sdk_client: Any, var: str, explicit: Iterable[str]) -> list[str]:
    """Remove the headers ``var`` merged into ``sdk_client``, and return a
    note naming those removed.

    The SDK merges the given headers over the parsed ones by exact name, so a
    name that was also given explicitly holds the given value and stays.
    """
    keep = set(explicit)
    headers = sdk_client._custom_headers
    dropped = []
    for name in _env_header_names(var):
        if name not in keep and name in headers:
            headers.pop(name, None)
            dropped.append(name)
    return [f"{var} ({', '.join(dropped)})"] if dropped else []


def isolate_openai_clients(llm: Any, organization: str | None) -> list[str]:
    """Take the environment's organization, project and extra headers off an
    OpenAI-SDK chat model's clients, and return the names of what was taken.

    ``organization`` is the one the model's own parameters name, if any: the
    LangChain wrappers fall back to ``OPENAI_ORG_ID`` for an empty one, so it
    cannot be blanked through the constructor.
    """
    explicit = list(getattr(llm, "default_headers", None) or {})
    withheld: list[str] = []
    for sdk_client in (getattr(llm, "root_client", None), getattr(llm, "root_async_client", None)):
        if sdk_client is None:
            continue
        if sdk_client.organization and sdk_client.organization != (organization or None):
            withheld.append("organization (OPENAI_ORG_ID)")
        if sdk_client.project:
            withheld.append("OPENAI_PROJECT_ID")
        if sdk_client.admin_api_key:
            withheld.append("OPENAI_ADMIN_KEY")
        sdk_client.organization = organization or None
        sdk_client.project = None
        # Sent only to admin endpoints, which a chat model never calls.
        sdk_client.admin_api_key = None
        withheld += _drop_env_headers(sdk_client, "OPENAI_CUSTOM_HEADERS", explicit)
        if hasattr(sdk_client, "_ambient_authorizations"):
            if sdk_client._ambient_authorizations:
                withheld.append("OPENAI_CUSTOM_HEADERS (Authorization)")
            sdk_client._ambient_authorizations = frozenset()
    return withheld


def isolate_anthropic_clients(llm: Any) -> list[str]:
    """Take ``ANTHROPIC_CUSTOM_HEADERS`` off a ChatAnthropic's SDK clients,
    and return a note naming the headers taken.

    ChatAnthropic builds them lazily; reading them here builds and caches them,
    so the cleaned pair is the one every call uses.
    """
    explicit = list(llm._client_params.get("default_headers") or {})
    withheld: list[str] = []
    for name in ("_client", "_async_client"):
        withheld += _drop_env_headers(getattr(llm, name), "ANTHROPIC_CUSTOM_HEADERS", explicit)
    return withheld


def check_gemini_client(llm: Any, model: str) -> None:
    """Refuse a Gemini client on a user's key that the SDK put on Vertex AI.

    LangChain is told ``vertexai=False``, but builds google-genai's client
    without it, and that client reads ``GOOGLE_GENAI_USE_VERTEXAI`` and
    ``GOOGLE_GENAI_USE_ENTERPRISE`` again on its own.
    """
    api_client = getattr(getattr(llm, "client", None), "_api_client", None)
    if api_client is not None and api_client.vertexai:
        refused(
            logger,
            "llm.user_key_vertex",
            "refused model %s on a user's Gemini key: GOOGLE_GENAI_USE_VERTEXAI or "
            "GOOGLE_GENAI_USE_ENTERPRISE puts Gemini clients on Vertex AI",
            model,
            key=model,
        )
        raise ValueError(
            f"Model '{model}' cannot run on a user's Gemini key while the server "
            "environment puts Gemini clients on Vertex AI "
            "(GOOGLE_GENAI_USE_VERTEXAI or GOOGLE_GENAI_USE_ENTERPRISE)."
        )
