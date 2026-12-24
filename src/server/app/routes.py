"""The server's routers, included in the order their routes match: the
server's own parts' (``src.server.builtin``), then each pack's, then the web
app for a request none matched."""

from fastapi import FastAPI

from src.packs import HttpPart, ServerPart
from src.server.app.errors import install_oauth_refusal_handler
from src.server.app.web_dist import serve_web_dist


def include_routers(
    app: FastAPI, builtin: tuple[ServerPart, ...], packs: tuple[ServerPart, ...]
) -> tuple[HttpPart, ...]:
    """Include every part's routers, the packs' after the server's own, and
    return every part's routes."""
    https = _include(app, builtin)
    # The answer to the refusal the OAuth routes raise.
    install_oauth_refusal_handler(app)

    # After the server's own routes, so no pack's route answers a request one
    # of those matches.
    https += _include(app, packs)

    # Last, and only ever reached by a request no route above matched.
    serve_web_dist(app)
    return https


def _include(app: FastAPI, parts: tuple[ServerPart, ...]) -> tuple[HttpPart, ...]:
    """Include each part's routers in order and return the parts' routes."""
    https = tuple(part.http() for part in parts if part.http is not None)
    for http in https:
        for router in http.routers:
            app.include_router(router)
    return https
