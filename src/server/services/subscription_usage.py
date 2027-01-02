"""How much of a connected subscription's plan is used, for the usage meter.

Read from the provider when a surface shows it, and kept in Redis for a short
while, so several tabs, workers or openings of the model picker make one call.
"""

import logging

from src.server.models.plan_use import SubscriptionUsage
from src.server.services import chatgpt_relay
from src.server.services.oauth_health import OAuthReauthRequired, valid_token
from src.server.services.oauth_protocol import OAuthPlanNoApiAccess
from src.server.services.oauth_providers import SUBSCRIPTIONS
from src.utils.cache.redis_cache import get_cache_client

logger = logging.getLogger(__name__)

#: How long an answer is served again, a failed read included: long enough
#: that opening the picker twice costs one call, short enough that the meter
#: moves after a turn.
FRESH_S = 30

_FAILED = {"failed": True}


class UsageUnavailable(Exception):
    """The provider could not be asked, or its answer not read, right now."""


def _key(user_id: str, provider: str, account_id: str) -> str:
    # By account, so a reconnect to another one never shows the last one's use.
    return f"subscription_usage:{user_id}:{provider}:{account_id}"


async def subscription_usage(
    user_id: str, provider: str, *, relay: chatgpt_relay.Selection | None = None,
) -> SubscriptionUsage | None:
    """The plan's use now. None where there is none to read: a provider that
    reports none, no connection, or one waiting to be signed in again."""
    read = SUBSCRIPTIONS[provider].read_usage
    if read is None:
        return None
    if relay:
        account_id = relay.account_id
        key = _key(user_id, provider, f"{relay.method}:{relay.computer_id}:{account_id}")
    else:
        try:
            tokens = await valid_token(user_id, provider)
        except (OAuthReauthRequired, OAuthPlanNoApiAccess):
            return None
        except Exception as e:
            raise UsageUnavailable(type(e).__name__) from e
        if tokens is None:
            return None
        account_id = tokens.account_id
        key = _key(user_id, provider, account_id)

    cache = get_cache_client()
    if kept := await cache.get(key):
        if kept == _FAILED:
            raise UsageUnavailable("failed a moment ago")
        return SubscriptionUsage.model_validate(kept)
    try:
        reading = await chatgpt_relay.usage(user_id, relay) if relay else await read(tokens)
    except Exception as e:
        # The status or error type only: an httpx error's text can carry the URL
        # and headers it was sent with.
        status = getattr(getattr(e, "response", None), "status_code", None)
        logger.warning(f"[oauth] {provider} usage unread for user_id={user_id}: {status or type(e).__name__}")
        # An answer another reader got meanwhile stands.
        if (kept := await cache.get(key)) and kept != _FAILED:
            return SubscriptionUsage.model_validate(kept)
        await cache.set(key, _FAILED, ttl=FRESH_S)
        raise UsageUnavailable(type(e).__name__) from e
    usage = SubscriptionUsage(**reading.model_dump(), account_id=account_id)
    await cache.set(key, usage.model_dump(mode="json"), ttl=FRESH_S)
    return usage
