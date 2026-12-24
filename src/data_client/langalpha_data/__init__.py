"""LangAlpha Data REST client package.

Provides :class:`LangAlphaDataClient` for fetching aggregates from the
LangAlpha Data market data proxy service.
"""

from __future__ import annotations

import asyncio
from typing import Optional

from .client import LangAlphaDataClient
from .mcp_client import DAILY_INTERVALS, LangAlphaDataMCPClient, split_date_time

__all__ = [
    "DAILY_INTERVALS",
    "LangAlphaDataClient",
    "LangAlphaDataMCPClient",
    "close_langalpha_data_client",
    "close_langalpha_data_mcp_client",
    "get_langalpha_data_client",
    "get_langalpha_data_mcp_client",
    "split_date_time",
]

# -- Host-side singleton (service-token auth) --------------------------------

_client: Optional[LangAlphaDataClient] = None
_lock = asyncio.Lock()


async def get_langalpha_data_client() -> LangAlphaDataClient:
    """Get or create a singleton :class:`LangAlphaDataClient`."""
    global _client
    async with _lock:
        if _client is None:
            from src.config.settings import LANGALPHA_DATA_URL

            service_token = __import__("os").getenv("INTERNAL_SERVICE_TOKEN", "")
            _client = LangAlphaDataClient(base_url=LANGALPHA_DATA_URL, service_token=service_token)
        return _client


async def close_langalpha_data_client() -> None:
    """Close the singleton client (call on shutdown)."""
    global _client
    async with _lock:
        if _client is not None:
            await _client.close()
            _client = None


# -- Sandbox-side singleton (OAuth token-file auth) --------------------------

_mcp_client: Optional[LangAlphaDataMCPClient] = None


def get_langalpha_data_mcp_client() -> LangAlphaDataMCPClient:
    """Get or create a singleton :class:`LangAlphaDataMCPClient`."""
    global _mcp_client
    if _mcp_client is None:
        _mcp_client = LangAlphaDataMCPClient()
    return _mcp_client


async def close_langalpha_data_mcp_client() -> None:
    """Close the singleton MCP client (call on shutdown)."""
    global _mcp_client
    if _mcp_client is not None:
        await _mcp_client.close()
        _mcp_client = None
