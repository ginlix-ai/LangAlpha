"""The shared cache every worker reads."""

from src.utils.cache.redis_cache import get_cache_client as get_cache_client

__all__ = ["get_cache_client"]
