"""What every sign-in's routes answer with: a refusal, and the provider's code
exchange read by whether asking again can help. Shared by the OAuth routes and
Claude Code's token flows (``services.claude_code``).
"""

import httpx
from fastapi import HTTPException

from src.server.services.oauth_protocol import upstream_error_code


class OAuthRefusal(HTTPException):
    """A failure from a sign-in's routes: ``detail`` the sentence, ``error`` its
    ``{code, message, retryable}``, where ``retryable`` says whether asking
    again (the same poll, the same pasted code) can succeed or the user has to
    start over. Provider text never reaches the client, only its code.

    The code rides beside ``detail`` rather than in it because pages loaded
    before it existed render ``detail`` as text; ``app/errors.py`` writes the body.
    """

    def __init__(self, status_code: int, code: str, message: str, **extra):
        super().__init__(status_code=status_code, detail=message)
        self.error = {"code": code, "message": message, **extra}


def require_cache():
    # Where a sign-in's pending state lives.
    from src.utils.cache.redis_cache import get_cache_client

    cache = get_cache_client()
    if not cache.enabled or not cache.client:
        raise OAuthRefusal(
            503, "redis_unavailable",
            "Connecting an account is unavailable right now. Try again shortly.",
            retryable=True,
        )
    return cache


def exchange_failure(upstream: str, e: Exception) -> OAuthRefusal:
    """The token exchange's failure, by whether trying again can help."""
    if isinstance(e, httpx.HTTPStatusError):
        status = e.response.status_code
        if status != 429 and status < 500:
            return OAuthRefusal(
                400, "exchange_failed", f"{upstream} did not accept the authorization. Start again.",
                retryable=False, upstream_code=upstream_error_code(e.response),
            )
    if isinstance(e, (httpx.HTTPStatusError, httpx.TransportError, TimeoutError)):
        return OAuthRefusal(
            502, "upstream_unavailable", f"{upstream} could not be reached. Try again.",
            retryable=True,
        )
    return OAuthRefusal(
        502, "exchange_failed", f"{upstream} sent an unexpected answer. Start again.",
        retryable=False,
    )
