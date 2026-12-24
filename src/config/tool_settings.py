"""
Tool-specific configuration access module.

This module provides configuration helpers for tools (crawler, sitemap, search, etc.)
that read from agent_config.yaml via the shared YAML cache.
"""

import logging
from typing import Any

from src.config.core import load_agent_config

logger = logging.getLogger(__name__)

_get_agent_config_dict = load_agent_config


def _get_tool_config(key_path: str, default: Any = None) -> Any:
    """
    Get tool configuration from agent_config.yaml.

    Args:
        key_path: Dot-separated key path (e.g., 'crawler.max_concurrent_crawls')
        default: Default value if key not found

    Returns:
        Configuration value or default
    """
    agent_config = _get_agent_config_dict()
    keys = key_path.split('.')
    value = agent_config

    for key in keys:
        if isinstance(value, dict) and key in value:
            value = value[key]
        else:
            return default

    return value


# =============================================================================
# Search Configuration
# =============================================================================

def get_search_api(default: str = "tavily") -> str:
    """The deployment's default search engine; a per-user preference overrides it.
    A null or empty ``search_api`` is the default, as the agent runtime reads it."""
    return str(_get_tool_config('search_api') or default)


def get_search_depth(default: str = "standard") -> str:
    """The deployment's default search depth, the level its default engine runs
    at when a preference does not set one."""
    return str(_get_tool_config('search_depth') or default)


# =============================================================================
# Crawler Configuration
# =============================================================================

def get_crawler_http_concurrency(default: int = 20) -> int:
    """Concurrent Tier-1 (curl_cffi) calls. Cheap; cap is high."""
    # Honor legacy max_concurrent_crawls if set, so existing deployments don't break.
    legacy = _get_tool_config('crawler.max_concurrent_crawls')
    if legacy is not None:
        return int(legacy)
    return int(_get_tool_config('crawler.http_concurrency', default))


def get_crawler_browser_concurrency(default: int = 6) -> int:
    """Concurrent Tier-2/3 (Chromium/Camoufox) calls. RAM-bounded."""
    explicit = _get_tool_config('crawler.browser_concurrency')
    if explicit is not None:
        return int(explicit)
    # Fall back to legacy `max_concurrent_crawls` so a low-RAM deployment that
    # set it as a global cap (e.g. 2) doesn't silently spawn up to `default`
    # browsers post-upgrade. Capped at `default` so HTTP-tuned legacy values
    # (e.g. 50) don't translate to 50 Camoufox processes.
    legacy = _get_tool_config('crawler.max_concurrent_crawls')
    if legacy is not None:
        return min(int(legacy), default)
    return default


def get_crawler_page_timeout(default: int = 60000) -> int:
    """Get crawler page timeout in milliseconds."""
    return int(_get_tool_config('crawler.page_timeout', default))


def get_crawler_circuit_failure_threshold(default: int = 5) -> int:
    """Get circuit breaker failure threshold."""
    return int(_get_tool_config('crawler.circuit_breaker.failure_threshold', default))


def get_crawler_circuit_recovery_timeout(default: int = 60) -> int:
    """Get circuit breaker recovery timeout in seconds."""
    return int(_get_tool_config('crawler.circuit_breaker.recovery_timeout', default))


def get_crawler_circuit_success_threshold(default: int = 2) -> int:
    """Get circuit breaker success threshold for closing."""
    return int(_get_tool_config('crawler.circuit_breaker.success_threshold', default))


def get_crawler_queue_max_size(default: int = 100) -> int:
    """Get maximum crawler queue size (admission-control counter)."""
    return int(_get_tool_config('crawler.queue.max_size', default))


def get_crawler_backend(default: str = "scrapling") -> str:
    """Get the crawler backend to use (default: 'scrapling')."""
    return str(_get_tool_config('crawler.backend', default))


def get_crawl_provider(default: str = "firecrawl") -> str:
    """Read crawl_provider from agent_config.yaml; defaults to firecrawl."""
    provider = _get_tool_config('crawl_provider')
    if isinstance(provider, str) and provider:
        return provider
    return default


# =============================================================================
# Sitemap Configuration
# =============================================================================

def is_sitemap_enabled() -> bool:
    """Check if sitemap fetching is enabled."""
    return bool(_get_tool_config('web_fetch.sitemap_enabled', True))


def get_sitemap_max_urls(default: int = 100) -> int:
    """Get maximum URLs to fetch from sitemap."""
    return int(_get_tool_config('web_fetch.sitemap_max_urls', default))


def get_sitemap_max_examples(default: int = 3) -> int:
    """Get maximum example URLs per path prefix in sitemap summary."""
    return int(_get_tool_config('web_fetch.sitemap_max_examples', default))


def get_sitemap_timeout(default: int = 10) -> int:
    """Get sitemap fetch timeout in seconds."""
    return int(_get_tool_config('web_fetch.sitemap_timeout', default))
