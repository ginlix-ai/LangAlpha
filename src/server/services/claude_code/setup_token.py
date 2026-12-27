"""Signing in for a setup token: the grant ``claude setup-token`` asks for, and
the sign-in waiting for the code Claude's page shows.

The grant is OAuth's PKCE authorization code flow with a hosted callback page:
the user approves there, copies the ``code#state`` it shows and pastes it here.
It asks for inference alone, on the CLI's authorize host, for a year.

- PKCE is S256 with a random state: the callback page shows the state in the
  code the user pastes, so it must not be the verifier.
- The authorize URL carries ``code=true``, and the token endpoint takes JSON,
  not form-urlencoded.
"""

import base64
import hashlib
import json
import logging
import secrets
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, urlencode, urlparse

import httpx

from src.server.services.oauth_protocol import upstream_error_code
from src.server.services.oauth_signin import OAuthRefusal, require_cache

logger = logging.getLogger(__name__)

CLIENT_ID = "9d1c250a-e61b-44d9-88ed-5944d1962f5e"
AUTHORIZE_URL = "https://claude.com/cai/oauth/authorize"
TOKEN_URL = "https://platform.claude.com/v1/oauth/token"
REDIRECT_URI = "https://platform.claude.com/oauth/code/callback"
SCOPE = "user:inference"
#: The lifetime asked for: a year.
LIFETIME_S = 31_536_000
#: Shorter than this and the grant is not the one asked for: the token would
#: lapse long before the user is told to sign in again.
MIN_LIFETIME_S = 360 * 86_400
#: How long a sign-in waits for its code.
SIGN_IN_TTL_S = 600


def authorize() -> tuple[str, str, str]:
    """A sign-in: its authorize URL, and the verifier and state to keep
    server-side. The params and their order are the CLI's."""
    verifier = secrets.token_urlsafe(32)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    state = secrets.token_urlsafe(32)
    params = {
        "code": "true",
        "client_id": CLIENT_ID,
        "response_type": "code",
        "redirect_uri": REDIRECT_URI,
        "scope": SCOPE,
        "code_challenge": challenge,
        "code_challenge_method": "S256",
        "state": state,
    }
    return f"{AUTHORIZE_URL}?{urlencode(params)}", verifier, state


def parse_callback_input(raw: str) -> tuple[str, str]:
    """Parse various callback input formats into (code, state).

    Supported formats:
    - Full URL: https://platform.claude.com/oauth/code/callback?code=X&state=Y
    - code#state
    - code=X&state=Y

    Returns:
        (code, state)

    Raises:
        ValueError: If input cannot be parsed.
    """
    raw = raw.strip()
    if not raw:
        raise ValueError("Empty callback input")

    # Try as full URL with query params
    if raw.startswith("http"):
        parsed = urlparse(raw)
        qs = parse_qs(parsed.query)
        code = qs.get("code", [None])[0]
        state = qs.get("state", [None])[0]
        if code and state:
            return code, state
        # Try fragment
        frag_qs = parse_qs(parsed.fragment)
        code = code or frag_qs.get("code", [None])[0]
        state = state or frag_qs.get("state", [None])[0]
        if code and state:
            return code, state

    # Try code#state format
    if "#" in raw:
        parts = raw.split("#", 1)
        if len(parts) == 2 and parts[0] and parts[1]:
            return parts[0].strip(), parts[1].strip()

    # Try code=X&state=Y query string format
    if "code=" in raw and "state=" in raw:
        qs = parse_qs(raw)
        code = qs.get("code", [None])[0]
        state = qs.get("state", [None])[0]
        if code and state:
            return code, state

    raise ValueError(
        "Could not parse callback input. "
        "Expected full URL, code#state, or code=X&state=Y format."
    )


async def _token_request(body: dict) -> dict:
    async with httpx.AsyncClient(timeout=30.0) as client:
        resp = await client.post(TOKEN_URL, json={**body, "client_id": CLIENT_ID})
    if resp.status_code >= 400:
        # The code only: the body is provider text that may quote the grant.
        logger.error(
            f"[claude_code] setup token exchange failed: status={resp.status_code} "
            f"code={upstream_error_code(resp)}"
        )
    resp.raise_for_status()
    return resp.json()


class UnexpectedGrant(ValueError):
    """The token endpoint answered a setup-token exchange with some other grant."""


@dataclass(frozen=True)
class SetupToken:
    """A minted setup token and what the UI and logs know it by: its uuid,
    never the token. The grant's refresh token is dropped, as
    ``claude setup-token`` drops it: the user signs in again after a year."""

    access_token: str = field(repr=False)
    expires_at: datetime
    token_uuid: str
    email: str | None


async def mint(code: str, state: str, code_verifier: str) -> SetupToken:
    """Exchange a setup-token sign-in's code, as the CLI does: a year asked
    for, and no scope, which the authorize step fixed."""
    data = await _token_request({
        "grant_type": "authorization_code",
        "code": code,
        "state": state,
        "redirect_uri": REDIRECT_URI,
        "code_verifier": code_verifier,
        "expires_in": LIFETIME_S,
    })
    lifetime, token, account = data.get("expires_in"), data.get("access_token"), data.get("account") or {}
    if (
        data.get("scope") != SCOPE or not isinstance(lifetime, int) or lifetime < MIN_LIFETIME_S
        or not isinstance(token, str) or not token or not isinstance(account, dict)
    ):
        raise UnexpectedGrant(
            f"scope={data.get('scope')!r} expires_in={lifetime!r} "
            f"access_token={type(token).__name__} account={type(account).__name__}"
        )
    email = account.get("email_address")
    return SetupToken(
        access_token=token,
        expires_at=datetime.now(timezone.utc) + timedelta(seconds=lifetime),
        token_uuid=str(data.get("token_uuid") or ""),
        email=email if isinstance(email, str) else None,
    )


class PendingSignIn:
    """A sign-in waiting for the code Claude's page shows, kept in Redis under
    ``key``: its verifier and state, and once a paste of its code saved, a
    marker naming that state, which answers a second paste of it.

    The kept pair is the sign-in's id: starting again writes a new one, and a
    save claims (compare-and-delete) the pair it read, so the approval of a
    sign-in the user restarted cannot land.
    """

    def __init__(self, key: str) -> None:
        self.cache = require_cache()
        self.key = key

    @staticmethod
    def expired() -> OAuthRefusal:
        return OAuthRefusal(
            400, "no_pending_flow", "This sign-in has expired or was already used. Start again.",
            retryable=False,
        )

    async def start(self) -> dict:
        """Keep a new sign-in, replacing any pending one, and return its
        authorize URL. Once the pair expires a pasted code has nothing to
        match, so the page counts down to the same moment."""
        authorize_url, verifier, state = authorize()
        await self.cache.client.set(self.key, json.dumps({"verifier": verifier, "state": state}), ex=SIGN_IN_TTL_S)
        expires_at = datetime.now(timezone.utc) + timedelta(seconds=SIGN_IN_TTL_S)
        return {"authorize_url": authorize_url, "expires_at": expires_at.isoformat()}

    async def read(self) -> tuple[str, str, str]:
        """The pending pair as kept (what ``claim`` compares), its verifier and its state."""
        raw = await self.cache.client.get(self.key)
        if raw is None:
            raise PendingSignIn.expired()
        raw = raw.decode() if isinstance(raw, bytes) else raw
        flow = json.loads(raw)
        return raw, flow["verifier"], flow["state"]

    @staticmethod
    def code(callback_input: str, state: str) -> str:
        """The code in a paste from Claude's callback page, once its state names this sign-in."""
        try:
            code, pasted_state = parse_callback_input(callback_input)
        except ValueError:
            raise OAuthRefusal(
                400, "invalid_callback_input",
                "That doesn't look like the code from Claude's page. Paste the whole code.", retryable=True,
            )
        if not secrets.compare_digest(pasted_state.encode(errors="surrogatepass"), state.encode()):
            raise OAuthRefusal(
                400, "state_mismatch", "That code belongs to a different sign-in. Start again.",
                retryable=False,
            )
        return code

    async def claim(self, raw: str) -> bool:
        """End the sign-in ``read`` returned; False when a newer one replaced it."""
        return await self.cache.claim(self.key, raw)

    async def mark_saved(self, state: str, ttl: int) -> None:
        await self.cache.client.set(f"{self.key}:saved", state, ex=ttl)

    async def saved(self, callback_input: str) -> bool:
        """Whether a paste just ahead of this one saved the sign-in it is for.

        Read from the marker, which names its sign-in by its state, rather
        than from the stored connection: on a reconnect whose save failed the
        old connection still stands, and it is not this one.
        """
        try:
            _, state = parse_callback_input(callback_input)
        except ValueError:
            return False
        saved = await self.cache.client.get(f"{self.key}:saved")
        return (saved.decode() if isinstance(saved, bytes) else saved) == state
