"""The OAuth 2.1 authorization server in front of the Exness tools.

An MCP client (LangAlpha) registers itself (RFC 7591), sends the person to
``/authorize``, and gets back a code it trades for tokens, as at any vendor's
MCP server. The one step of our own is in the middle: ``authorize`` sends the
person to the connect page (``connect_page.py``), where they paste the API key
they made in the Exness Personal Area. The key is checked against Exness there,
stored encrypted, and the code that comes back names that connection, so a
token is one person's one trading account and nothing else.
"""

from __future__ import annotations

from pydantic import AnyUrl

from mcp.server.auth.provider import (
    AccessToken,
    AuthorizationCode,
    AuthorizationParams,
    RefreshToken,
    TokenError,
    construct_redirect_uri,
)
from mcp.shared.auth import OAuthClientInformationFull, OAuthToken

from brokers.exness_mcp.store import Store, new_secret

#: How long the person has to finish the connect page.
PENDING_TTL_S = 15 * 60
CODE_TTL_S = 5 * 60
ACCESS_TTL_S = 60 * 60
REFRESH_TTL_S = 90 * 24 * 60 * 60
SCOPE = "exness.trading"


class ExnessAuthProvider:
    """``OAuthAuthorizationServerProvider`` over :class:`Store`."""

    def __init__(self, store: Store, issuer_url: str):
        self.store = store
        self.issuer_url = issuer_url.rstrip("/")

    # --- clients -----------------------------------------------------------

    async def get_client(self, client_id: str) -> OAuthClientInformationFull | None:
        info = self.store.get_client(client_id)
        return OAuthClientInformationFull.model_validate(info) if info else None

    async def register_client(self, client_info: OAuthClientInformationFull) -> None:
        self.store.put_client(client_info.client_id, client_info.model_dump(mode="json"))

    # --- the authorize step ----------------------------------------------------

    async def authorize(
        self, client: OAuthClientInformationFull, params: AuthorizationParams
    ) -> str:
        self.store.sweep()
        pending_id = self.store.put_pending(
            client.client_id,
            {
                "state": params.state,
                "scopes": params.scopes or [SCOPE],
                "code_challenge": params.code_challenge,
                "redirect_uri": str(params.redirect_uri),
                "redirect_uri_provided_explicitly": params.redirect_uri_provided_explicitly,
                "resource": params.resource,
                "client_name": client.client_name or "",
            },
            PENDING_TTL_S,
        )
        return f"{self.issuer_url}/connect?request={pending_id}"

    def complete(self, pending_id: str, connection_id: str) -> str | None:
        """The redirect back to the client once the connect page saved a connection."""
        found = self.store.get_pending(pending_id)
        if found is None:
            return None
        client_id, params = found
        code = new_secret()
        self.store.put_code(code, client_id, connection_id, params, CODE_TTL_S)
        self.store.drop_pending(pending_id)
        return construct_redirect_uri(params["redirect_uri"], code=code, state=params.get("state"))

    def denied(self, pending_id: str) -> str | None:
        """The redirect back to the client when the person cancels."""
        found = self.store.get_pending(pending_id)
        if found is None:
            return None
        _, params = found
        self.store.drop_pending(pending_id)
        return construct_redirect_uri(
            params["redirect_uri"],
            error="access_denied",
            error_description="The person cancelled connecting Exness",
            state=params.get("state"),
        )

    # --- codes and tokens ------------------------------------------------------

    async def load_authorization_code(
        self, client: OAuthClientInformationFull, authorization_code: str
    ) -> AuthorizationCode | None:
        found = self.store.get_code(authorization_code)
        if found is None:
            return None
        client_id, connection_id, params, expires = found
        if client_id != client.client_id:
            return None
        return AuthorizationCode(
            code=authorization_code,
            scopes=params.get("scopes") or [SCOPE],
            expires_at=expires,
            client_id=client_id,
            code_challenge=params["code_challenge"],
            redirect_uri=AnyUrl(params["redirect_uri"]),
            redirect_uri_provided_explicitly=bool(params.get("redirect_uri_provided_explicitly")),
            resource=params.get("resource"),
            subject=connection_id,
        )

    def _issue(
        self, client_id: str, connection_id: str, scopes: list[str], resource: str | None
    ) -> OAuthToken:
        access, refresh = new_secret(), new_secret()
        self.store.put_token(
            access,
            kind="access",
            client_id=client_id,
            connection_id=connection_id,
            scopes=scopes,
            resource=resource,
            ttl_s=ACCESS_TTL_S,
        )
        self.store.put_token(
            refresh,
            kind="refresh",
            client_id=client_id,
            connection_id=connection_id,
            scopes=scopes,
            resource=resource,
            ttl_s=REFRESH_TTL_S,
        )
        return OAuthToken(
            access_token=access,
            expires_in=ACCESS_TTL_S,
            scope=" ".join(scopes),
            refresh_token=refresh,
        )

    async def exchange_authorization_code(
        self, client: OAuthClientInformationFull, authorization_code: AuthorizationCode
    ) -> OAuthToken:
        if self.store.get_code(authorization_code.code) is None:
            raise TokenError(error="invalid_grant", error_description="code already used")
        self.store.drop_code(authorization_code.code)
        if self.store.get_connection(authorization_code.subject or "") is None:
            raise TokenError(error="invalid_grant", error_description="connection is gone")
        return self._issue(
            client.client_id,
            authorization_code.subject or "",
            authorization_code.scopes,
            authorization_code.resource,
        )

    async def load_refresh_token(
        self, client: OAuthClientInformationFull, refresh_token: str
    ) -> RefreshToken | None:
        row = self.store.get_token(refresh_token, "refresh")
        if row is None or row.client_id != client.client_id:
            return None
        return RefreshToken(
            token=refresh_token,
            client_id=row.client_id,
            scopes=row.scopes,
            expires_at=int(row.expires) if row.expires else None,
            subject=row.connection_id,
        )

    async def exchange_refresh_token(
        self,
        client: OAuthClientInformationFull,
        refresh_token: RefreshToken,
        scopes: list[str],
    ) -> OAuthToken:
        row = self.store.get_token(refresh_token.token, "refresh")
        if row is None or self.store.get_connection(row.connection_id) is None:
            raise TokenError(error="invalid_grant", error_description="refresh token is gone")
        self.store.drop_token(refresh_token.token)
        granted = [s for s in (scopes or row.scopes) if s in row.scopes] or row.scopes
        return self._issue(client.client_id, row.connection_id, granted, row.resource)

    async def load_access_token(self, token: str) -> AccessToken | None:
        row = self.store.get_token(token, "access")
        if row is None:
            return None
        return AccessToken(
            token=token,
            client_id=row.client_id,
            scopes=row.scopes,
            expires_at=int(row.expires) if row.expires else None,
            resource=row.resource,
            subject=row.connection_id,
        )

    async def revoke_token(self, token: AccessToken | RefreshToken) -> None:
        # Revoking either token disconnects: the credentials are dropped with
        # every token on the connection, which is what "disconnect" in the app
        # should mean for a stored API key.
        connection_id = getattr(token, "subject", None)
        if connection_id:
            self.store.drop_connection(connection_id)
        else:
            self.store.drop_token(token.token)

