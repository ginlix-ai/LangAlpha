"""RFC 7009 token revocation at the authorization server: on disconnect, and of
the tokens a reconnect replaced.

Best effort and bounded: the disconnect has already dropped our copy of the
tokens by the time this runs, so a server that is slow, down, or advertises no
``revocation_endpoint`` costs the user nothing but a grant that lives on at the
vendor until it expires, which is where every disconnect left it before.

The request goes out like every other OAuth hop (``http.pinned_request``): the
endpoint must be public HTTPS, the address is pinned, redirects are refused.
It also must share its origin with the stored token endpoint, the one place
that already receives the refresh token and the client's secret; a revocation
endpoint anywhere else is skipped with a warning.
The response is read for its status alone; RFC 7009 answers 200 for a token
the server did not know, so nothing in the body changes what we do.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

import httpx2

from src.server.database.mcp_oauth import RefreshBundle
from src.server.services import connector_families
from src.server.services.mcp_oauth.http import oauth_http_client, pinned_request
from src.server.services.mcp_oauth.own_client import revoking_spares_other_clients
from src.server.services.mcp_oauth.tokens import (
    ExchangedToken,
    registered_client,
    token_request_auth,
)
from src.utils.hosts import canonical_host
from src.utils.refusals import refused

if TYPE_CHECKING:
    from src.server.services.mcp_oauth.connect import ConnectState

logger = logging.getLogger(__name__)

# The whole revocation, both tokens together: a disconnect waits for it.
REVOKE_DEADLINE_SECONDS = 5.0
REVOKE_TIMEOUT = httpx2.Timeout(5.0, connect=3.0)


async def revoke_at_server(bundle: RefreshBundle, *, keep: Iterable[str | None] = ()) -> None:
    """Ask the authorization server to revoke a connection's tokens, less any
    in ``keep``. Never raises.

    Not where that would sign the user out of their other connections there
    (``revoking_spares_other_clients``): they end the access at the vendor.

    The refresh token is the one that matters: revoking it ends the grant (RFC
    7009 §2.1 has the server drop the access tokens of the same grant too, where
    it can). The access token is sent as well, since a server that cannot tie it
    to the refresh token would otherwise leave it live until it expires.
    """
    kept = set(keep)
    endpoint = bundle.as_metadata.get("revocation_endpoint")
    tokens = [
        (token, hint)
        for token, hint in (
            (bundle.refresh_token, "refresh_token"),
            (bundle.access_token, "access_token"),
        )
        if token and token not in kept
    ]
    if not endpoint or not tokens or not bundle.client_info.get("client_id"):
        return
    endpoint = str(endpoint)
    if not revoking_spares_other_clients(endpoint):
        return
    host = urlsplit(endpoint).hostname
    token_endpoint = bundle.as_metadata.get("token_endpoint")
    if not token_endpoint or not _same_origin(endpoint, str(token_endpoint)):
        # The revocation request carries the refresh token and the client's
        # secret, which until now only the token endpoint has been sent. An
        # endpoint at another origin is one the metadata chose and nothing has
        # vouched for, so the tokens are left to expire there instead. Hosts
        # only: a URL can carry a credential in its query.
        refused(
            logger, "mcp_oauth.revocation_origin",
            "[mcp_oauth] not revoking at %s: the revocation endpoint is not at "
            "the token endpoint's origin (%s)",
            host,
            _host_of(str(token_endpoint)) if token_endpoint else None,
            key=host,
        )
        return
    client = registered_client(bundle.client_info, bundle.client_secret)
    try:
        async with asyncio.timeout(REVOKE_DEADLINE_SECONDS):
            async with oauth_http_client() as http:
                http.timeout = REVOKE_TIMEOUT
                outcomes = await asyncio.gather(
                    *(
                        _revoke_one(http, endpoint, client, token, hint)
                        for token, hint in tokens
                    ),
                    return_exceptions=True,
                )
    except Exception as e:
        # TimeoutError included. The type only: a hop error can quote the URL.
        logger.info(
            "[mcp_oauth] revocation at %s did not finish: %s", host, type(e).__name__
        )
        return
    for (_, hint), outcome in zip(tokens, outcomes):
        if isinstance(outcome, BaseException):
            logger.info(
                "[mcp_oauth] revoking the %s at %s failed: %s",
                hint, host, type(outcome).__name__,
            )
        elif outcome != 200:
            logger.info(
                "[mcp_oauth] revoking the %s at %s answered %s", hint, host, outcome
            )


async def revoke_replaced(
    replaced: RefreshBundle | None, record: ConnectState, token: ExchangedToken
) -> None:
    """Revoke at the vendor the tokens a reconnect just replaced, where that
    cannot reach the grant that replaced them.

    Only when the old tokens were issued to another client, or by another
    issuer. Some authorization servers answer a revocation by ending every
    grant of that client for that user, so revoking a token the same client
    held at the same issuer can take the new connection down with it; those
    are left to expire, as every reconnect left them before. A re-registered
    client, or a row that moved to another server, is a different client and
    revoking its old grant touches nothing of the new one.

    Never for a vendor that allows one connected platform per account: it
    dropped the old grant the moment the new one landed. And never a token the
    row still holds: the write keeps the old refresh token when the exchange
    returned none for the same client, and a token equal to a new one is the
    new one.
    """
    if replaced is None:
        return
    if any(
        (vendor := connector_families.preset_for_url(url)) and vendor.exclusive_connection
        for url in (record.server_url, replaced.server_url)
    ):
        return
    same_client = replaced.as_metadata.get("issuer") == record.issuer and (
        replaced.client_info.get("client_id") == record.client_info.get("client_id")
    )
    if same_client:
        return
    await revoke_at_server(replaced, keep=(token.refresh_token, token.access_token))


# So an endpoint that names its default port has the origin of one that omits it.
_DEFAULT_PORTS = {"http": 80, "https": 443}


def _origin(url: str) -> tuple[str, str | None, int | None]:
    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    return (
        scheme,
        canonical_host(parts.hostname),
        parts.port or _DEFAULT_PORTS.get(scheme),
    )


def _same_origin(a: str, b: str) -> bool:
    """Whether two endpoints share scheme, host and port. A host that names
    nothing, or a malformed port, shares no origin with anything."""
    try:
        first, second = _origin(a), _origin(b)
    except ValueError:
        return False
    return first[1] is not None and first == second


def _host_of(url: str) -> str | None:
    try:
        return urlsplit(url).hostname
    except ValueError:
        return None


async def _revoke_one(
    http: httpx2.AsyncClient, endpoint: str, client, token: str, hint: str
) -> int:
    """One RFC 7009 request, authenticated the way the token endpoint is."""
    data, headers = token_request_auth(
        client, {"token": token, "token_type_hint": hint, "client_id": client.client_id}
    )
    response = await pinned_request(http, "POST", endpoint, headers=headers, data=data)
    return response.status_code
