"""
WebSocket authentication helper.

Extracts and verifies Supabase JWTs from WebSocket handshake parameters
(``?token=`` query param or ``Authorization`` header).  Reuses the same
``_decode_token`` logic as the HTTP Bearer flow in ``jwt_bearer.py``.

When auth is disabled (``SUPABASE_URL`` unset), returns the local-dev
user ID without requiring a token — same behaviour as HTTP endpoints.
"""

import logging

from fastapi import WebSocket, WebSocketException, status

from src.config.settings import HOST_MODE, LOCAL_DEV_USER_ID
from src.server.auth import owner_requests
from src.server.auth.jwt_bearer import AuthInfo, _decode_token
from src.server.services.account import ACCOUNT_SUSPENDED, AccountSuspended, admit

logger = logging.getLogger(__name__)


async def authenticate_websocket(websocket: WebSocket) -> AuthInfo:
    """Verify a Supabase JWT from a WebSocket handshake.

    Call **before** ``websocket.accept()``.  Returns the token's
    ``AuthInfo``: the ``user_id`` (Supabase ``sub`` claim) and the session's
    ``expires_at``, or the local identity with no expiry in OSS mode.

    Token sources (checked in order):
    1. ``Authorization: Bearer <token>`` header
    2. ``?token=<token>`` query parameter

    On auth failure the socket is closed with code **1008** (Policy
    Violation) and a ``WebSocketException`` is raised so the caller's
    handler exits cleanly.
    """
    if HOST_MODE == "oss":
        if not owner_requests.is_owner(websocket.scope):
            owner_requests.note_refusal(websocket.scope)
            reason = owner_requests.refusal()
            await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason=reason)
            raise WebSocketException(code=status.WS_1008_POLICY_VIOLATION, reason=reason)
        return AuthInfo(user_id=LOCAL_DEV_USER_ID)

    # 1. Try Authorization header
    token: str | None = None
    auth_header = websocket.headers.get("authorization", "")
    if auth_header.lower().startswith("bearer "):
        token = auth_header[7:].strip()

    # 2. Fall back to ?token= query param
    if not token:
        token = websocket.query_params.get("token")

    if not token:
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Missing auth token")
        raise WebSocketException(code=status.WS_1008_POLICY_VIOLATION, reason="Missing auth token")

    try:
        auth_info = await _decode_token(token)
    except Exception as exc:
        logger.warning("WS auth failed: %s", exc)
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Invalid or expired token")
        raise WebSocketException(
            code=status.WS_1008_POLICY_VIOLATION, reason="Invalid or expired token"
        ) from exc
    try:
        await admit(auth_info.user_id)
    except AccountSuspended:
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason=ACCOUNT_SUSPENDED)
        raise WebSocketException(
            code=status.WS_1008_POLICY_VIOLATION, reason=ACCOUNT_SUSPENDED
        ) from None
    return auth_info
