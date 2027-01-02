"""An OAuth client the user registered at the vendor themselves.

Some authorization servers take only clients registered in advance: they offer
neither a metadata document nor Dynamic Client Registration, so nothing here
can register for the user. Google's and Snowflake's MCP servers are such. The
user makes the client there and gives its id and secret to the sign-in, which
stores them with the connection as it stores a registration, the secret in its
encrypted column.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

from mcp.shared.auth import OAuthClientInformationFull, OAuthMetadata
from pydantic import BaseModel, ConfigDict, Field, field_validator

# RFC 6749 appendix A: ids and secrets are visible ASCII and space, a scope
# token anything visible but a quote and a backslash.
_VISIBLE = re.compile(r"[\x20-\x7e]+")
_SCOPE = re.compile(r"[\x21\x23-\x5b\x5d-\x7e]+( [\x21\x23-\x5b\x5d-\x7e]+)*")

_GOOGLE_ISSUER = "https://accounts.google.com"
_SNOWFLAKE_ROLE = "session:role:"
_DRIVE_SCOPES = "https://www.googleapis.com/auth/drive"


class OwnClient(BaseModel):
    """What the user copied from the vendor. ``scope`` narrows what the
    sign-in asks for; None asks for what the server advertises.
    ``token_endpoint`` is the address the form said the secret goes to, which a
    start holds the server to."""

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    client_id: str = Field(min_length=1, max_length=512)
    client_secret: str | None = Field(default=None, max_length=2048)
    scope: str | None = Field(default=None, max_length=2048)
    token_endpoint: str = ""

    @field_validator("client_id", "client_secret", "scope", mode="before")
    @classmethod
    def _trim(cls, value: Any) -> Any:
        return value.strip() if isinstance(value, str) else value

    @field_validator("client_secret", "scope")
    @classmethod
    def _blank_is_none(cls, value: str | None) -> str | None:
        return value or None

    @field_validator("client_id", "client_secret")
    @classmethod
    def _printable(cls, value: str | None) -> str | None:
        if value is not None and not _VISIBLE.fullmatch(value):
            raise ValueError("must be plain text on one line")
        return value

    @field_validator("scope")
    @classmethod
    def _scope_tokens(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = " ".join(value.split())
        if not _SCOPE.fullmatch(value):
            raise ValueError("must be scopes separated by spaces")
        return value


class OwnClientInfo(OAuthClientInformationFull):
    """The client as a connection stores it. ``user_provided`` tells it from a
    registration this app made, which a later connect may replace."""

    user_provided: bool = True


def is_own_client(client_info: dict[str, Any] | None) -> bool:
    return bool((client_info or {}).get("user_provided"))


def client_info_for(
    own: OwnClient, as_metadata: OAuthMetadata, redirect_uri: str
) -> OwnClientInfo:
    """``own`` in the shape of a registration, authenticating at the token
    endpoint the way the server says it takes (RFC 8414: basic when it says
    nothing)."""
    if own.client_secret is None:
        method = "none"
    else:
        offered = as_metadata.token_endpoint_auth_methods_supported
        method = (
            "client_secret_post"
            if offered and "client_secret_basic" not in offered
            else "client_secret_basic"
        )
    return OwnClientInfo.model_validate(
        {
            "client_id": own.client_id,
            "client_secret": own.client_secret,
            "redirect_uris": [redirect_uri],
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "token_endpoint_auth_method": method,
            "scope": own.scope,
        }
    )


def scope_to_ask(
    typed: str | None, advertised: str | None, as_metadata: OAuthMetadata
) -> str | None:
    """The scope a sign-in with the user's client asks for: what they typed,
    else what the server advertises, with the one that yields a refresh token.

    The SDK adds ``offline_access`` where it is offered, though only to the
    scopes it picks itself. Snowflake's own authorization server names it
    ``refresh_token`` and does not advertise it, and takes one role: where it
    advertises several, none is asked for, which signs in with the user's
    default one.
    """
    scope = typed or advertised or ""
    if _at(str(as_metadata.token_endpoint), "snowflakecomputing.com"):
        renews = "refresh_token"
        roles = [s for s in scope.split() if s.startswith(_SNOWFLAKE_ROLE)]
        if not typed and len(roles) > 1:
            scope = " ".join(s for s in scope.split() if s not in roles)
    elif scope and "offline_access" in (as_metadata.scopes_supported or []):
        renews = "offline_access"
    else:
        return scope or None
    return scope if renews in scope.split() else f"{scope} {renews}".strip()


def authorize_extras(as_metadata: OAuthMetadata) -> dict[str, str]:
    """Parameters an authorization server needs before it issues a refresh
    token. Google reads neither the grant type nor a scope for it, and sends
    one again only when consent is asked again."""
    if str(as_metadata.issuer).rstrip("/") == _GOOGLE_ISSUER:
        return {"access_type": "offline", "prompt": "consent"}
    return {}


def revoking_spares_other_clients(revocation_endpoint: str) -> bool:
    """Whether revoking one client's grant there leaves the user's other
    clients signed in. Google ends every client of the same project."""
    return not _at(revocation_endpoint, "googleapis.com")


@dataclass(frozen=True)
class ClientGuide:
    """What the form asking for a client can say about one vendor. ``scope``
    is filled in there, for a server that advertises more than reading needs."""

    vendor: str
    docs_url: str
    scope: str | None = None


_GOOGLE_DOCS = "https://docs.cloud.google.com/mcp/set-up-authentication-mcp-servers"

_GUIDES: tuple[tuple[str, ClientGuide], ...] = (
    (
        # It advertises full control of the user's Drive, deletes included.
        "drivemcp.googleapis.com",
        ClientGuide(
            "Google Drive",
            "https://developers.google.com/workspace/drive/api/guides/configure-mcp-server",
            f"{_DRIVE_SCOPES}.readonly {_DRIVE_SCOPES}.file",
        ),
    ),
    (
        "bigquery.googleapis.com",
        ClientGuide(
            "BigQuery", "https://docs.cloud.google.com/bigquery/docs/use-bigquery-mcp"
        ),
    ),
    ("googleapis.com", ClientGuide("Google", _GOOGLE_DOCS)),
    (
        "snowflakecomputing.com",
        ClientGuide(
            "Snowflake",
            "https://docs.snowflake.com/en/user-guide/snowflake-cortex/cortex-agents-mcp",
        ),
    ),
)


def _at(url: str, domain: str) -> bool:
    try:
        host = (urlsplit(url).hostname or "").rstrip(".")
    except ValueError:
        return False
    return host == domain or host.endswith(f".{domain}")


def guide_for(server_url: str) -> ClientGuide | None:
    return next((g for domain, g in _GUIDES if _at(server_url, domain)), None)


def lists_before_sign_in(server_url: str) -> bool:
    """Whether the server lists its tools to anyone and asks for a sign-in only
    once one is called, so a listing that worked says nothing about access.

    By host, because the wire does not tell it from a server whose sign-in is
    optional: both list openly and both publish OAuth metadata.
    """
    return _at(server_url, "googleapis.com")
