"""The dedicated Redis pool for long-lived pub/sub subscriptions.

Each subscriber holds a connection for its whole life, so they share a pool of
their own beside the cache pool, as stream readers do (``stream_pool``).
"""

from __future__ import annotations

import asyncio
import logging
from typing import Optional

import redis.asyncio as redis
from redis.asyncio.connection import ConnectionPool

from src.config.settings import (
    get_redis_pubsub_max_connections,
    get_redis_socket_connect_timeout,
)
from src.utils.cache.redis_cache import RedisCacheClient, get_cache_client

logger = logging.getLogger(__name__)

# Dedicated connection pool for long-lived status subscriptions. Each /events
# SSE stream (up to 600s) and each cross-worker start wait (up to 300s) holds a
# connection for the subscription's lifetime. Isolating them in their own pool
# keeps a burst of warming workspaces from exhausting the shared cache pool and
# degrading unrelated cache/SSE-buffer ops. Publishes stay on the shared cache
# client (they're sub-millisecond and don't hold a connection).
_pubsub_client: Optional[redis.Redis] = None
_pubsub_pool: Optional[ConnectionPool] = None
_pubsub_init_lock = asyncio.Lock()
# Monotonic deadline before which a failed pool build is not re-attempted, so a
# broken URL doesn't cost a rebuild on every subscribe.
_pubsub_retry_after = 0.0
_POOL_RETRY_COOLDOWN_S = 30.0


async def pubsub_client(cache: RedisCacheClient) -> Optional[redis.Redis]:
    """Return the dedicated pubsub client, or None when its pool can't be built.

    Deliberately does NOT fall back to the shared cache client. ``from_url``
    only parses the URL (it never connects), so the only way construction
    fails is a URL the shared client could not have used either. Falling back
    would silently move every long-lived subscription (600s ``/events`` streams
    and every cross-worker start wait) onto the pool this isolation exists to
    protect, for the life of the process and with no signal that it happened.
    """
    global _pubsub_client, _pubsub_pool, _pubsub_retry_after
    if _pubsub_client is not None:
        return _pubsub_client
    loop = asyncio.get_running_loop()
    if loop.time() < _pubsub_retry_after:
        return None
    async with _pubsub_init_lock:
        if _pubsub_client is not None:
            return _pubsub_client
        if loop.time() < _pubsub_retry_after:
            return None
        try:
            # socket_connect_timeout only: connect is bounded by nature, and
            # redis-py wraps both the AUTH handshake read and pool disconnect in
            # it: unset, a Redis that accepts TCP but never answers parks a
            # subscriber on the OS SYN timeout (~75-130s). socket_timeout stays
            # unset because subscribers park on blocking reads; every reader
            # here passes its own explicit get_message(timeout=...).
            _pubsub_pool = ConnectionPool.from_url(
                cache.url,
                max_connections=get_redis_pubsub_max_connections(),
                socket_connect_timeout=get_redis_socket_connect_timeout(),
                decode_responses=False,
                health_check_interval=30,
            )
            _pubsub_client = redis.Redis(connection_pool=_pubsub_pool)
        except Exception as exc:
            logger.warning(
                "Failed to init dedicated pubsub pool; status pub/sub is "
                "unavailable for the next %.0fs (callers fall back to polling): %s",
                _POOL_RETRY_COOLDOWN_S,
                exc,
            )
            _pubsub_retry_after = loop.time() + _POOL_RETRY_COOLDOWN_S
            return None
    return _pubsub_client


async def get_shared_pubsub_client() -> Optional[redis.Redis]:
    """Public accessor for the dedicated pubsub client so other long-lived
    subscribers (e.g. the turn-cancel nudge listener) share the isolated
    pool instead of holding connections from the general cache pool.
    Returns None when Redis is disabled.
    """
    cache = get_cache_client()
    if not cache.enabled or not cache.client:
        return None
    return await pubsub_client(cache)


def peek_status_pubsub_pool() -> Optional[ConnectionPool]:
    """The pubsub pool if one exists, without building it (metrics callbacks)."""
    return _pubsub_pool


async def close_status_pubsub_pool() -> None:
    """Tear down the dedicated pubsub pool on shutdown. Best-effort."""
    global _pubsub_client, _pubsub_pool, _pubsub_retry_after
    client, _pubsub_client = _pubsub_client, None
    pool, _pubsub_pool = _pubsub_pool, None
    # Clear the cooldown so a restart can re-attempt the dedicated pool.
    _pubsub_retry_after = 0.0
    if client is not None:
        try:
            await client.aclose()
        except Exception:
            pass
    if pool is not None:
        try:
            await pool.disconnect()
        except Exception:
            pass
