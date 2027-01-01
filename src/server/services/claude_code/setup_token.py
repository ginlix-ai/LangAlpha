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

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import math
import secrets
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING
from urllib.parse import parse_qs, urlencode, urlparse

import httpx
from redis.exceptions import RedisError

from src.llms.claude_code import is_token_text
from src.server.services.claude_code.hosted import local_execution
from src.server.services.oauth_signin import OAuthRefusal, require_cache

if TYPE_CHECKING:
    from harness.agent.claude_code.shell_link import ShellLink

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
#: Includes opening the channel and starting Python on a remote computer.
MINT_S = 30
TOKEN_MAX_CHARS = 1024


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


@dataclass(frozen=True)
class ExchangeTarget:
    """A ready link and, on a shared SSH login, which computer's runtime to use."""

    link: ShellLink
    ssh_id: str | None = None
    computer_id: str | None = None


class ExchangeIncomplete(httpx.TransportError):
    """The computer may have spent the code, but no complete answer arrived."""


class ExchangeRuntimeError(httpx.TransportError):
    """The computer lacks the interpreter or HTTPX. No request was made."""


# One line in each direction. An error body can quote the request, so
# only the status and cooldown leave the computer on refusal. A full line
# is authoritative even if the provider loses the process exit status.
_EXCHANGE = """
import asyncio, json, signal, sys
try:
    import httpx
except ImportError:
    sys.exit(78)

async def exchange():
    body = json.loads(sys.stdin.buffer.readline())
    async with httpx.AsyncClient(timeout=15) as client:
        async with client.stream("POST", sys.argv[1], json=body) as response:
            status = response.status_code
            retry = response.headers.get("Retry-After") if status == 429 else None
            grant = None
            if response.is_success:
                data = bytearray()
                async for chunk in response.aiter_bytes():
                    data.extend(chunk)
                    if len(data) > 65536:
                        sys.exit(1)
                grant = json.loads(data)
                if isinstance(grant, dict):
                    grant.pop("refresh_token", None)
            print("langalpha-grant", json.dumps([status, retry, grant]), flush=True)

signal.alarm(20)
try:
    asyncio.run(exchange())
except (httpx.ConnectError, httpx.ConnectTimeout, httpx.ProxyError):
    sys.exit(75)
"""


def _grant_response(frame: bytearray) -> httpx.Response:
    status, retry, grant = json.loads(frame)
    if not isinstance(status, int) or not 200 <= status < 600:
        raise ValueError
    headers = {"Retry-After": retry} if status == 429 and isinstance(retry, str) and retry.isascii() else {}
    content = json.dumps(grant).encode() if status < 300 else b""
    return httpx.Response(status, headers=headers, content=content, request=httpx.Request("POST", TOKEN_URL))


async def _remote_request(target: ExchangeTarget, body: dict) -> httpx.Response:
    """Exchange once. Only stdin carries the code and verifier."""
    from harness.agent.claude_code.machine_token import STREAM_BOOT, exchange_command

    command = exchange_command(_EXCHANGE, TOKEN_URL, ssh_id=target.ssh_id)
    # Some providers lose the exit status even when stdout arrives intact.
    # Have the shell frame failures too, including a missing interpreter.
    command = f"({command}) || echo langalpha-grant $?"
    sent = False
    try:
        async with asyncio.timeout(MINT_S), target.link.cli_hold(5) as hold:
            process = await hold.start(STREAM_BOOT)
            try:
                process.stdin.write(command.encode() + b"\n" + json.dumps(body).encode() + b"\n")
                sent = True
                await process.stdin.drain()
                out = bytearray()
                while chunk := await process.stdout.read(16384):
                    out.extend(chunk)
                    if len(out) > 65536:
                        raise ValueError
                    # A login shell can print a banner before the frame.
                    _, marker, frame = out.partition(b"langalpha-grant ")
                    if marker and b"\n" in frame:
                        reply = frame.partition(b"\n")[0]
                        if reply.isdigit():
                            exit_code = int(reply)
                            break
                        return _grant_response(reply)
                else:
                    raise ExchangeIncomplete("No complete exchange frame")
            finally:
                process.close()
    except Exception as exc:
        # A transport exception can include the input or the reply.
        logger.warning("[claude_code] exchange on computer_id=%s failed: %s", target.computer_id, type(exc).__name__)
        failure = ExchangeIncomplete if sent else httpx.TransportError
        raise failure("Claude sign-in on the computer failed") from None
    reason = {75: "connect", 78: "httpx", 126: "python", 127: "python"}.get(exit_code, "incomplete")
    logger.warning("[claude_code] exchange on computer_id=%s failed: %s", target.computer_id, reason)
    if exit_code in (126, 127, 78):
        raise ExchangeRuntimeError("Python or HTTPX unavailable")
    if exit_code == 75:
        raise httpx.ConnectError("Claude could not be reached")
    raise ExchangeIncomplete("Claude sign-in ended without a reply")


async def _token_request(body: dict, *, target: ExchangeTarget | None) -> dict:
    body = {**body, "client_id": CLIENT_ID}
    if target is not None:
        resp = await _remote_request(target, body)
    elif local_execution():
        try:
            async with asyncio.timeout(MINT_S), httpx.AsyncClient(timeout=15) as client:
                resp = await client.post(TOKEN_URL, json=body)
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout, httpx.ProxyError):
            raise
        except (httpx.TransportError, TimeoutError):
            # Claude may have accepted the code before the response was lost.
            raise ExchangeIncomplete("Claude sign-in ended without a reply") from None
    else:
        raise httpx.TransportError("Claude sign-in needs a computer")
    if resp.is_error:
        logger.warning("[claude_code] setup token exchange failed: status=%s", resp.status_code)
    resp.raise_for_status()
    data = resp.json()
    if not isinstance(data, dict):
        raise UnexpectedGrant
    return data


class UnexpectedGrant(ValueError):
    """The token endpoint answered a setup-token exchange with some other grant."""


@dataclass(frozen=True)
class SetupToken:
    """A minted setup token. The grant's refresh token is dropped, as
    ``claude setup-token`` drops it: the user signs in again after a year."""

    access_token: str = field(repr=False)
    expires_at: datetime
    token_uuid: str
    email: str | None


async def mint(code: str, state: str, code_verifier: str, *, target: ExchangeTarget | None) -> SetupToken:
    """Exchange a setup-token sign-in's code, as the CLI does: a year asked
    for, and no scope, which the authorize step fixed."""
    data = await _token_request({
        "grant_type": "authorization_code",
        "code": code,
        "state": state,
        "redirect_uri": REDIRECT_URI,
        "code_verifier": code_verifier,
        "expires_in": LIFETIME_S,
    }, target=target)
    lifetime, token, account = data.get("expires_in"), data.get("access_token"), data.get("account") or {}
    if (
        data.get("scope") != SCOPE or not isinstance(lifetime, int) or lifetime < MIN_LIFETIME_S
        or not isinstance(token, str) or not is_token_text(token) or len(token) > TOKEN_MAX_CHARS or not isinstance(account, dict)
    ):
        raise UnexpectedGrant
    email = account.get("email_address")
    return SetupToken(
        access_token=token,
        expires_at=datetime.now(timezone.utc) + timedelta(seconds=min(lifetime, LIFETIME_S)),
        token_uuid=str(data.get("token_uuid") or ""),
        email=email if isinstance(email, str) else None,
    )


def _retry_seconds(value: str | None) -> int:
    """Retry-After is a delay or an HTTP date. Without a usable delay,
    wait a minute rather than immediately spending another attempt."""
    if value:
        try:
            if value.isascii() and value.isdecimal():
                seconds = int(value)
            else:
                when = parsedate_to_datetime(value)
                if when.tzinfo is None:
                    when = when.replace(tzinfo=timezone.utc)
                seconds = math.ceil((when - datetime.now(timezone.utc)).total_seconds())
            if 0 < seconds <= 2**31 - 1:
                return seconds
        except (TypeError, ValueError, OverflowError):
            pass
    return 60


def _rate_limited(seconds: int) -> OAuthRefusal:
    refusal = OAuthRefusal(
        429, "sign_in_rate_limited", "Claude is limiting sign-ins. Wait before trying again.", retryable=True,
    )
    refusal.headers = {"Retry-After": str(seconds)}
    return refusal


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
        self.cooldown = f"{key}:cooldown"

    async def require_ready(self) -> None:
        """A new sign-in cannot shorten the wait or extend the old code's life."""
        try:
            remaining = await self.cache.client.pttl(self.cooldown)
        except RedisError:
            raise OAuthRefusal(
                503, "redis_unavailable", "Signing in is unavailable right now. Try again shortly.", retryable=True,
            ) from None
        if remaining > 0:
            raise _rate_limited(math.ceil(remaining / 1000))

    async def rate_limited(self, response: httpx.Response) -> OAuthRefusal:
        seconds = _retry_seconds(response.headers.get("Retry-After"))
        # A failed write must not hide the provider's cooldown from the client.
        if not await self.cache.set(self.cooldown, 1, ttl=seconds):
            logger.warning("[claude_code] could not save the sign-in cooldown")
        return _rate_limited(seconds)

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
        await self.require_ready()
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
