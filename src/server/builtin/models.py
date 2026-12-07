"""Models: the user's own keys and model choices, and their connections to
model providers by OAuth."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.api_keys import router as api_keys_router
    from src.server.app.oauth import router as oauth_router

    return HttpPart(
        routers=(
            api_keys_router,  # /api/v1/users/me/api-keys + /api/v1/models - BYOK & model config
            oauth_router,  # /api/v1/oauth/* - OAuth provider connections (Codex)
        ),
    )


PACK = Pack(name="server.models", server=ServerPart(http=_http))
