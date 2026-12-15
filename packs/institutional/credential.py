"""The credentials the egress relay sends the pack's remote servers: the
Bloomberg bridge's shared bearer token, and a J.P. Morgan DataQuery access
token minted from the deployment's OAuth client.

Kinds rather than configured headers so the connectors are optional: with a
setting unset, ``missing`` names it and the server is turned off at startup
with that one line, where a header naming an unset variable fails discovery
as an error and reports the backend degraded. The DataQuery client secret
stays in the backend: only the short-lived token it buys reaches the relay's
request, never a computer.

The functions read the environment where they run, as a kind's functions
read their settings: the pack's declaration is read where the pack does not
run too.
"""

from __future__ import annotations

import os
import time

import httpx

from src.server.pack_api.relay import (
    Credential,
    CredentialKind,
    RelayError,
    RelayRejection,
)

URL_ENV = "BLOOMBERG_MCP_URL"
TOKEN_ENV = "BLOOMBERG_MCP_TOKEN"


def _token() -> str | None:
    token = os.getenv(TOKEN_ENV, "").strip()
    return token or None


def _missing() -> str | None:
    unset = [name for name in (URL_ENV, TOKEN_ENV) if not os.getenv(name, "").strip()]
    return f"{' and '.join(unset)} not set" if unset else None


async def _credential_for(caller: object) -> Credential:
    token = _token()
    if token is None:
        raise RelayRejection(
            503,
            RelayError.SERVER_UNCONFIGURED,
            "the Bloomberg bridge is not set up here",
        )
    return Credential(headers={"authorization": f"Bearer {token}"})


async def _discovery_headers() -> Credential:
    # The bridge has one token for everyone, so it lists its tools under it.
    return await _credential_for(None)


BLOOMBERG_BRIDGE = CredentialKind(
    sets=frozenset({"authorization"}),
    credential_for=_credential_for,
    missing=_missing,
    discovery_headers=_discovery_headers,
)


JPM_CLIENT_ID_ENV = "JPM_DATAQUERY_CLIENT_ID"
JPM_CLIENT_SECRET_ENV = "JPM_DATAQUERY_CLIENT_SECRET"
#: J.P. Morgan's token endpoint and the DataQuery API's audience, as their
#: own SDK (dataquery-sdk) sets them; the audience is overridable for a
#: client J.P. Morgan provisioned another one for.
JPM_TOKEN_URL = "https://authe.jpmorgan.com/as/token.oauth2"
JPM_AUD_ENV = "JPM_DATAQUERY_AUD"
JPM_DEFAULT_AUD = "JPMC:URI:RS-06785-DataQueryExternalApi-PROD"
#: Renew a token this long before J.P. Morgan's expiry.
_RENEW_EARLY_S = 300

# One token per process and client: every worker mints its own, which is a
# token request each per hour, and a wrong cache costs one refused call.
_jpm_token: tuple[str, float, str] | None = None  # (client id, renew at, header)


def _jpm_client() -> tuple[str, str] | None:
    pair = (os.getenv(JPM_CLIENT_ID_ENV, "").strip(), os.getenv(JPM_CLIENT_SECRET_ENV, "").strip())
    return pair if all(pair) else None


def _jpm_missing() -> str | None:
    unset = [name for name in (JPM_CLIENT_ID_ENV, JPM_CLIENT_SECRET_ENV) if not os.getenv(name, "").strip()]
    return f"{' and '.join(unset)} not set" if unset else None


async def _jpm_header() -> str:
    global _jpm_token
    client = _jpm_client()
    if client is None:
        raise RelayRejection(503, RelayError.SERVER_UNCONFIGURED, "J.P. Morgan DataQuery is not set up here")
    client_id, secret = client
    if _jpm_token is not None and _jpm_token[0] == client_id and time.monotonic() < _jpm_token[1]:
        return _jpm_token[2]
    data = {
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": secret,
        "aud": os.getenv(JPM_AUD_ENV, "").strip() or JPM_DEFAULT_AUD,
    }
    try:
        async with httpx.AsyncClient(timeout=30) as http:
            reply = await http.post(JPM_TOKEN_URL, data=data, headers={"Accept": "application/json"})
    except httpx.HTTPError as e:
        raise RelayRejection(
            503, RelayError.CREDENTIAL_UNAVAILABLE, "J.P. Morgan's sign-in did not answer", retry_after=30
        ) from e
    if reply.status_code in (400, 401, 403):
        raise RelayRejection(
            503, RelayError.SERVER_UNCONFIGURED, "J.P. Morgan refused this deployment's DataQuery client credentials"
        )
    if reply.status_code != 200:
        raise RelayRejection(
            503, RelayError.CREDENTIAL_UNAVAILABLE, "J.P. Morgan's sign-in failed; try again shortly", retry_after=30
        )
    body = reply.json()
    header = f"Bearer {body['access_token']}"
    lifetime = float(body.get("expires_in") or 3600)
    _jpm_token = (client_id, time.monotonic() + max(lifetime - _RENEW_EARLY_S, 60), header)
    return header


async def _jpm_credential_for(caller: object) -> Credential:
    return Credential(headers={"authorization": await _jpm_header()})


async def _jpm_discovery_headers() -> Credential:
    # One client for the deployment, so its tools are listed under its token.
    return await _jpm_credential_for(None)


JPM_DATAQUERY = CredentialKind(
    sets=frozenset({"authorization"}),
    credential_for=_jpm_credential_for,
    missing=_jpm_missing,
    discovery_headers=_jpm_discovery_headers,
)
