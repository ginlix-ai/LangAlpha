"""Relay JWT: the only credential a sandbox holds.

Minted host-side at turn-start, written into the sandbox at 0600, and accepted
exclusively by the egress relay route — deliberately NOT the app's user auth
(OSS mode authenticates without a bearer, so reusing that dependency would
leave the relay open). The JWT authenticates the sandbox; authorization is a
per-request grant lookup, so revocation never waits on expiry.

Verified under the key derived from the relay secret for this use alone and
under the secret itself; signed with the secret itself unless the deployment
has moved to the derived key (``relay_keys.relay_jwt_signing_key``).
"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass

import jwt

from src.llms.reasoning import PERSISTENT_TURN_S
from src.server.services.egress.relay_keys import (
    RelaySecretError,
    relay_jwt_key,
    relay_jwt_signing_key,
)

__all__ = [
    "MintedJwt",
    "RelayClaims",
    "RelayJwtError",
    "identity_claim",
    "mint_relay_jwt",
    "validate_relay_jwt",
]

ISSUER = "langalpha"
AUDIENCE = "langalpha-egress-relay"
ALGORITHM = "HS256"  # fixed single-entry allowlist — never taken from the header
# Minted at session acquisition and re-minted only when the acquire-time check
# finds the token under the threshold — so the credential life a turn can rely
# on is the THRESHOLD (a warm acquire keeps anything above it), and the
# threshold must cover the longest turn (a persistent turn's day, past the
# config.yaml workflow_timeout=21600 cap) with margin or a long turn loses
# egress mid-run. TTL minus threshold is only the remint cadence. Long tokens
# are free here: revocation is a per-request grant lookup, never expiry.
DEFAULT_TTL_SECONDS = 32 * 60 * 60
LEEWAY_SECONDS = 30
REMINT_THRESHOLD_SECONDS = PERSISTENT_TURN_S + 30 * 60  # longest turn + bringup/skew margin

_REQUIRED_CLAIMS = ["iss", "aud", "sub", "workspace_id", "iat", "nbf", "exp", "jti"]

# The two machine-identity claims. Either, both, or neither may be present: a
# token carries `computer_id` once its session knows the computer, `sandbox_id`
# for the pre-computer shape, and neither for a host caller with no machine at
# all (a session whose sandbox is not yet provisioned).
#
# Neither is authorized against -- authorization is the per-request grant lookup
# keyed by `workspace_id` -- so a token that names no machine is not a weaker
# credential, only a less informative audit record. What IS refused is an empty
# string: the sandbox-less callers used to mint `sandbox_id=""` and the
# validator rejected it, so they issued a credential they could not use.
_IDENTITY_CLAIMS = ("sandbox_id", "computer_id")


class RelayJwtError(Exception):
    """The presented token failed validation (never says why to the caller)."""


# Who is presenting the token. The relay applies one more refusal to a
# sandbox than to the host: a tool bound directly to the model is not callable
# from code, or the middleware gating the direct call could be walked around
# by hand-writing the JSON-RPC in ``ExecuteCode``. A token with no claim is
# read as the sandbox, so every credential minted before the claim existed
# keeps the stricter reading.
CALLER_SANDBOX = "sandbox"
CALLER_HOST = "host"
_CALLERS = frozenset({CALLER_SANDBOX, CALLER_HOST})

# Whose share of a grant's budget a request spends (``limits.acquire_slot``).
# A page the agent wrote polls for as long as it is open, so its calls are
# counted apart: however it loops, the agent's own calls and orders on the same
# connection keep their whole budget. A token that names no lane is the agent's.
LANE_PAGE = "page"
_LANES = frozenset({LANE_PAGE})


@dataclass(frozen=True)
class PageBudget:
    """The page a paid call is for and the most the user lets it spend in a
    day. Signed into the token, so nothing that only presents one can name
    another page or raise the limit."""

    #: What the page's calls carry in the ledger (``page_paid.page_tag``).
    tag: str
    #: In our credits, over the last 24 hours.
    limit: int


@dataclass(frozen=True)
class RelayClaims:
    user_id: str
    workspace_id: str
    sandbox_id: str | None
    jti: str
    expires_at: int
    caller: str = CALLER_SANDBOX
    computer_id: str | None = None
    lane: str | None = None
    page: PageBudget | None = None

    @property
    def identity(self) -> str | None:
        """Which machine presented the token, preferring the computer id.

        For audit only. A host caller with no machine has neither claim, which
        is why this can be None.
        """
        return self.computer_id or self.sandbox_id


@dataclass(frozen=True)
class MintedJwt:
    """A freshly minted token with the expiry it was encoded with — callers
    schedule the remint off ``expires_at`` rather than recomputing it."""

    token: str
    expires_at: int


def identity_claim(value: object) -> str | None:
    """Normalize a machine identity into a claim: a non-empty string, or absent.

    Lenient on purpose, because the value comes from whatever the call site has
    in hand -- a sandbox that may not be provisioned yet, a session that may not
    name a computer. "No identity" is a valid claim shape; the empty string is
    the one the validator refuses, so it can no longer be minted.
    """
    return value if isinstance(value, str) and value else None


def mint_relay_jwt(
    secret: str,
    *,
    user_id: str,
    workspace_id: str,
    sandbox_id: str | None = None,
    computer_id: str | None = None,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    caller: str = CALLER_SANDBOX,
    lane: str | None = None,
    page: PageBudget | None = None,
) -> MintedJwt:
    """Raises ``RelaySecretError`` when the secret is too short to sign with."""
    if caller not in _CALLERS:
        raise ValueError(f"unknown relay caller {caller!r}")
    if lane is not None and lane not in _LANES:
        raise ValueError(f"unknown relay lane {lane!r}")
    key = relay_jwt_signing_key(secret)
    now = int(time.time())
    expires_at = now + ttl_seconds
    payload = {
        "iss": ISSUER,
        "aud": AUDIENCE,
        "sub": user_id,
        "workspace_id": workspace_id,
        "caller": caller,
        "iat": now,
        "nbf": now,
        "exp": expires_at,
        "jti": uuid.uuid4().hex,
    }
    if lane is not None:
        payload["lane"] = lane
    if page is not None:
        payload["page"] = {"tag": page.tag, "limit": page.limit}
    for name, value in (("sandbox_id", sandbox_id), ("computer_id", computer_id)):
        claim = identity_claim(value)
        if claim is not None:
            payload[name] = claim
    token = jwt.encode(payload, key, algorithm=ALGORITHM)
    return MintedJwt(token=token, expires_at=expires_at)


def _decode(token: str, key: str | bytes) -> dict:
    return jwt.decode(
        token,
        key,
        algorithms=[ALGORITHM],
        issuer=ISSUER,
        audience=AUDIENCE,
        leeway=LEEWAY_SECONDS,
        options={"require": _REQUIRED_CLAIMS},
    )


def validate_relay_jwt(secret: str, token: str) -> RelayClaims:
    """Raises ``RelayJwtError`` for any token it does not accept, and for
    every token when the secret is too short to verify with.

    A token whose signature fails under the derived key is tried once more
    under the secret itself, which this build signs with by default and every
    earlier build signs with: a sandbox holds its token for up to its TTL and
    calls whichever replica answers. The fallback can go once every build
    signs with the derived key (``EGRESS_RELAY_JWT_SIGNING``) and
    ``DEFAULT_TTL_SECONDS`` has passed.
    """
    try:
        key = relay_jwt_key(secret)
    except RelaySecretError as exc:
        raise RelayJwtError("invalid relay token") from exc
    try:
        try:
            payload = _decode(token, key)
        except jwt.InvalidSignatureError:
            payload = _decode(token, secret)
    except jwt.PyJWTError as exc:
        raise RelayJwtError("invalid relay token") from exc
    for claim in ("sub", "workspace_id", "jti"):
        if not isinstance(payload.get(claim), str) or not payload[claim]:
            raise RelayJwtError("invalid relay token")
    identities: dict[str, str | None] = {}
    for claim in _IDENTITY_CLAIMS:
        value = payload.get(claim)
        if value is None:
            identities[claim] = None
        elif isinstance(value, str) and value:
            identities[claim] = value
        else:
            raise RelayJwtError("invalid relay token")
    caller = payload.get("caller", CALLER_SANDBOX)
    if caller not in _CALLERS:
        raise RelayJwtError("invalid relay token")
    lane = payload.get("lane")
    if lane is not None and lane not in _LANES:
        raise RelayJwtError("invalid relay token")
    page = payload.get("page")
    if page is not None and not (
        isinstance(page, dict) and isinstance(page.get("tag"), str) and isinstance(page.get("limit"), int)
    ):
        raise RelayJwtError("invalid relay token")
    return RelayClaims(
        user_id=payload["sub"],
        workspace_id=payload["workspace_id"],
        sandbox_id=identities["sandbox_id"],
        jti=payload["jti"],
        expires_at=int(payload["exp"]),
        caller=caller,
        computer_id=identities["computer_id"],
        lane=lane,
        page=PageBudget(page["tag"], page["limit"]) if page is not None else None,
    )


def needs_remint(claims_expires_at: int, *, now: float | None = None) -> bool:
    return (claims_expires_at - (now if now is not None else time.time())) < REMINT_THRESHOLD_SECONDS
