"""
OAuth Router: connect subscription providers (ChatGPT Codex, Grok).

- POST   /api/v1/oauth/{codex,grok}/device/initiate   Start a device code flow
- POST   /api/v1/oauth/{codex,grok}/device/poll       Poll for the user's approval
- GET    /api/v1/oauth/{codex,grok}/status            Connection status
- GET    /api/v1/oauth/{codex,grok}/usage             How much of the plan is used
- DELETE /api/v1/oauth/{codex,grok}                   Disconnect (delete tokens)
"""

import asyncio
import json
import logging
import secrets
from datetime import datetime, timedelta, timezone
from uuid import UUID

from fastapi import APIRouter, HTTPException

from src.server.database.oauth_tokens import connection_change, delete_oauth_tokens, get_oauth_connection, get_oauth_snapshot
from src.server.models.chatgpt_relay import Change as ChatGPTRelayChange
from src.server.models.oauth import OAuthStatus
from src.server.models.plan_use import SubscriptionUsage
from src.config import settings
from src.server.services import chatgpt_relay, codex_oauth, grok_oauth
from src.server.services.oauth_health import connection_changed, store_tokens
from src.server.services.oauth_protocol import (
    SLOW_DOWN_STEP,
    DeviceFlow,
    DeviceFlowUnavailable,
    DevicePollFailed,
    DeviceUpstreamUnavailable,
    TokenSet,
)
from src.server.services import activity
from src.server.services.activity import Action
from src.server.services.policy import OWN_SUBSCRIPTIONS
from src.server.services.account import require_policy
from src.server.services.oauth_signin import OAuthRefusal, exchange_failure, require_cache
from src.server.services.subscription_usage import UsageUnavailable, subscription_usage
from src.server.utils.api import CurrentUserId
from src.utils.cache.throttle import throttle

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/oauth", tags=["OAuth"])


_SAVE_DEADLINE_S = 10


async def _save(cache, key: str, raw, user_id: str, provider: str, tokens: TokenSet) -> bool:
    """Store a new connection if the sign-in that produced it is still the
    pending one; False when a newer sign-in replaced it.

    The pending key is claimed (compare-and-delete on the value this request
    read) before the tokens are stored, so a sign-in the user restarted,
    perhaps for another account, cannot be overwritten by the approval of the
    one it replaced. The claim ends the sign-in whether or not the save lands:
    the provider already spent the authorization, so only a new one helps.
    """
    try:
        # Bounded so the caller's lease outlasts it (the poll's 60 seconds
        # plus this stay under its 75): a save stalled on the pool or the lock
        # past the lease would leave the approved flow to a second poll.
        async with asyncio.timeout(_SAVE_DEADLINE_S), connection_change(user_id, provider) as conn:
            if not await cache.claim(key, raw):
                return False
            await store_tokens(user_id, provider, tokens, conn=conn)
    except Exception:
        logger.exception(f"[oauth] Saving {provider} tokens failed for user_id={user_id}")
        raise OAuthRefusal(500, "save_failed", "The account could not be saved. Start again.", retryable=False)
    await connection_changed(user_id)
    activity.record(
        user_id, Action.MODEL_SIGN_IN_CONNECTED, resource=("model_provider", provider),
        detail={"provider": provider},
    )
    return True


# ─── Device code flow ────────────────────────────────────────────────────────

#: Every subscription signs in this way, under the name its routes go by.
_DEVICE_FLOWS = {"codex": codex_oauth.DEVICE_FLOW, "grok": grok_oauth.DEVICE_FLOW}


def _device_flow(key: str) -> DeviceFlow:
    if key not in _DEVICE_FLOWS:
        raise HTTPException(status_code=404, detail="Not Found")
    return _DEVICE_FLOWS[key]


# One poll at a time per user, across workers: two overlapping polls would
# both see the approval and exchange the single-use authorization code twice,
# or ask inside the interval, which the provider answers slow_down. The lease
# outlasts the poll's own deadline.
_POLL_LOCK_TTL_MS = 75_000
# The provider requests (device token, then the Codex code exchange) are
# bounded per phase only, so a slow trickle could hold one past any lease. The
# whole exchange gets one deadline instead, short of it.
_POLL_DEADLINE_S = 60
# Polls closer together than the interval are answered ``pending`` without
# asking the provider; a second's slack keeps a client polling on time from
# losing every other poll to jitter.
_POLL_SLACK_S = 1.0


def _poll_result(status: str, **extra) -> dict:
    # ``pending`` stays for clients that predate ``status``.
    return {"status": status, "pending": status == "pending", **extra}


@router.post("/{key}/device/initiate")
async def device_initiate(key: str, user_id: CurrentUserId):
    """Start the device code flow: ``{user_code, verification_url,
    verification_url_has_code, interval, expires_at}``, where
    ``verification_url_has_code`` says the page already carries the code. Poll
    every ``interval`` seconds until ``status`` is no longer ``pending``."""
    flow = _device_flow(key)
    (await require_policy(user_id)).require(OWN_SUBSCRIPTIONS, "Connecting a model sign-in")
    return await _device_initiate(flow, user_id)


@router.post("/{key}/device/poll")
async def device_poll(key: str, user_id: CurrentUserId):
    """Poll for device authorization. ``status`` is ``pending`` (poll again
    after ``interval``), ``success`` ({success: true, email, plan_type,
    account_id}), ``denied`` or ``expired`` (``code`` says whether the code
    expired or no flow is pending); the last two mean start again. A retryable
    error (``upstream_unavailable``) means poll again."""
    flow = _device_flow(key)
    (await require_policy(user_id)).require(OWN_SUBSCRIPTIONS, "Connecting a model sign-in")
    return await _device_poll(flow, user_id)


# Each start asks the provider for a code from the deployment's one address,
# so a user looping on it would get every user's sign-in throttled there.
_INITIATES_PER_MINUTE = 5
# The code request is bounded per phase only, so a slow trickle could hold the
# request open indefinitely; the whole request gets one deadline.
_INITIATE_DEADLINE_S = 30


async def _device_initiate(flow: DeviceFlow, user_id: str) -> dict:
    cache = require_cache()
    if not await throttle(f"oauth_device_init:{flow.provider}:{user_id}", _INITIATES_PER_MINUTE, 60):
        # Worded as the provider being busy, which asking again shortly fixes.
        raise OAuthRefusal(
            429, "upstream_unavailable", "Too many sign-in attempts. Try again in a minute.",
            retryable=True,
        )
    try:
        async with asyncio.timeout(_INITIATE_DEADLINE_S):
            device = await flow.request()
    except DeviceFlowUnavailable:
        raise OAuthRefusal(
            502, "device_flow_unavailable", f"{flow.upstream} is not offering device sign-in right now.",
            retryable=False,
        )
    except Exception as e:
        logger.error(f"[oauth] {flow.provider} device code request failed: {type(e).__name__}")
        raise OAuthRefusal(
            502, "upstream_unavailable", f"Could not get a sign-in code from {flow.upstream}. Try again.",
            retryable=True,
        )

    expires_at = device.expires_at.isoformat()
    ttl = int((device.expires_at - datetime.now(timezone.utc)).total_seconds())
    # ``flow_id`` tells this sign-in from the one it replaces, whose state may
    # otherwise match byte for byte.
    state = {
        **device.state, "expires_at": expires_at, "interval": device.interval,
        "next_poll_at": 0, "flow_id": secrets.token_hex(8),
    }
    await cache.client.set(f"{flow.redis_key}:{user_id}", json.dumps(state), ex=max(1, ttl))
    logger.info(f"[oauth] {flow.provider} device code initiated for user_id={user_id}")
    return {
        "user_code": device.user_code,
        "verification_url": device.verification_url,
        "verification_url_has_code": device.url_has_code,
        "interval": device.interval,
        "expires_at": expires_at,
    }


async def _device_poll(flow: DeviceFlow, user_id: str) -> dict:
    cache = require_cache()
    lock_key = f"{flow.redis_key}:poll:{user_id}"
    lock_token = secrets.token_hex(16)
    acquired = await cache.acquire_lock(lock_key, lock_token, _POLL_LOCK_TTL_MS)
    if acquired is False:
        return _poll_result("pending")
    if acquired is None:
        # Redis failed to answer: without the lock two polls could both spend
        # the approval, so this one waits for the next.
        raise OAuthRefusal(
            503, "redis_unavailable",
            "Connecting an account is unavailable right now. Try again shortly.",
            retryable=True,
        )
    try:
        return await _poll_once(cache, flow, user_id)
    finally:
        await cache.release_lock(lock_key, lock_token)


def _deadline(state: dict) -> datetime:
    # A sign-in an older worker started has no deadline of its own; its Redis
    # key, which expires with the code, ends it instead.
    raw = state.get("expires_at")
    if raw:
        return datetime.fromisoformat(raw)
    return datetime.now(timezone.utc) + timedelta(minutes=15)


async def _poll_once(cache, flow: DeviceFlow, user_id: str) -> dict:
    key = f"{flow.redis_key}:{user_id}"
    raw = await cache.client.get(key)
    if not raw:
        return _poll_result("expired", code="no_pending_flow")

    state = json.loads(raw)
    now = datetime.now(timezone.utc).timestamp()
    if now < state.get("next_poll_at", 0) - _POLL_SLACK_S:
        return _poll_result("pending")
    # Every write below is conditioned on ``raw``, the state this poll read:
    # starting again rewrites the key while this request may still be
    # waiting on the provider, and the new sign-in must be left alone.

    try:
        async with asyncio.timeout(_POLL_DEADLINE_S):
            result = await flow.poll(state, _deadline(state))
    except (DeviceUpstreamUnavailable, TimeoutError) as e:
        logger.warning(
            f"[oauth] {flow.provider} device poll unavailable for user_id={user_id}: {type(e).__name__} {e}"
        )
        raise OAuthRefusal(
            502, "upstream_unavailable", f"{flow.upstream} could not be reached. Still waiting.",
            retryable=True,
        )
    except DevicePollFailed as e:
        logger.error(f"[oauth] {flow.provider} device poll refused for user_id={user_id}: {e}")
        await cache.claim(key, raw)
        raise OAuthRefusal(
            502, "device_poll_failed", f"{flow.upstream} ended this sign-in. Start again.",
            retryable=False, upstream_code=e.code,
        )
    except Exception as e:
        # The approval came back but could not be turned into tokens.
        logger.error(
            f"[oauth] {flow.provider} device token exchange failed for user_id={user_id}: "
            f"{type(e).__name__}"
        )
        failure = exchange_failure(flow.upstream, e)
        if not failure.error["retryable"]:
            await cache.claim(key, raw)
        raise failure

    if result.status == "pending":
        interval = int(state.get("interval", 5))
        if result.code == "slow_down":
            interval += SLOW_DOWN_STEP
        state.update(interval=interval, next_poll_at=now + interval)
        await cache.swap(key, raw, json.dumps(state))
        return _poll_result("pending")
    if result.status in ("denied", "expired"):
        await cache.claim(key, raw)
        logger.info(
            f"[oauth] {flow.provider} device flow {result.status} for user_id={user_id} "
            f"(upstream code={result.code})"
        )
        code = "access_denied" if result.status == "denied" else "device_code_expired"
        return _poll_result(result.status, code=code)

    tokens = result.tokens
    if not await _save(cache, key, raw, user_id, flow.provider, tokens):
        return _poll_result("expired", code="no_pending_flow")
    logger.info(f"[oauth] {flow.provider} connected for user_id={user_id} plan={tokens.plan_type}")
    return _poll_result(
        "success", success=True,
        email=tokens.email, plan_type=tokens.plan_type, account_id=tokens.account_id,
    )


# ─── Status and disconnect ───────────────────────────────────────────────────

@router.get("/{key}/status", response_model=OAuthStatus)
async def oauth_status(key: str, user_id: CurrentUserId) -> OAuthStatus:
    """The connection's status, read without decrypting its tokens."""
    provider = _device_flow(key).provider
    row, revision = await get_oauth_snapshot(user_id, provider)
    status = OAuthStatus.from_row(row, provider)
    status.relay_revision = revision
    status.relay_enabled = key == "codex" and settings.chatgpt_relay_enabled()
    if status.computer_id and not status.relay_enabled:
        status.state = "disconnected"
    return status


@router.post("/codex/relay")
async def change_chatgpt_computer(user_id: CurrentUserId, change: ChatGPTRelayChange):
    if change.action in ("prepare", "select"):
        (await require_policy(user_id)).require(OWN_SUBSCRIPTIONS, "Connecting a model sign-in")
    return await chatgpt_relay.manage(user_id, change)


@router.delete("/codex/relay")
async def use_chatgpt_server(
    user_id: CurrentUserId, computer_id: UUID, account_id: str, expected_revision: str | None = None,
):
    """Restore the server route without signing out on the machine."""
    await chatgpt_relay.use_server(user_id, computer_id, account_id, expected_revision)
    return {"success": True}


@router.get("/{key}/usage", response_model=SubscriptionUsage | None)
async def oauth_usage(key: str, user_id: CurrentUserId) -> SubscriptionUsage | None:
    """How much of the plan is used and when each window resets, asked of the
    provider at no cost to the plan. Null where there is none to read
    (``subscription_usage``); 502 ``usage_unavailable`` where the provider did
    not answer, so a client keeps the reading it has."""
    flow = _device_flow(key)
    try:
        if local := await chatgpt_relay.selected(user_id, flow.provider):
            if local.method == "official":
                return None
            return await subscription_usage(user_id, flow.provider, relay=local)
        return await subscription_usage(user_id, flow.provider)
    except UsageUnavailable:
        raise OAuthRefusal(
            502, "usage_unavailable", f"{flow.upstream} did not say how much of the plan is used. Try again shortly.",
            retryable=True,
        )


@router.delete("/{key}")
async def oauth_disconnect(key: str, user_id: CurrentUserId):
    """Delete the stored tokens, and first any sign-in still pending: its save
    claims the flow before writing (``_save``), so with the flow gone an
    approval arriving after the disconnect cannot bring the connection back,
    and one already saving finishes before this deletes."""
    flow = _device_flow(key)
    from src.utils.cache.redis_cache import get_cache_client

    cache = get_cache_client()
    async with connection_change(user_id, flow.provider) as conn:
        if flow.provider == codex_oauth.CODEX_PROVIDER:
            current = await get_oauth_connection(user_id, flow.provider, conn=conn, include_disabled=True)
            if current and current.get("computer_id"):
                raise OAuthRefusal(409, "computer_in_use", "Switch to the server before removing the server sign-in.")
        if cache.enabled and cache.client:
            await cache.client.delete(f"{flow.redis_key}:{user_id}")
        await delete_oauth_tokens(user_id, flow.provider, conn=conn)
    await connection_changed(user_id)
    activity.record(
        user_id, Action.MODEL_SIGN_IN_DISCONNECTED, resource=("model_provider", flow.provider),
        detail={"provider": flow.provider},
    )
    logger.info(f"[oauth] {flow.provider} disconnected for user_id={user_id}")
    return {"success": True}
