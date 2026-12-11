"""OHLCV cache services (daily + intraday) with envelope metadata and delta refresh.

The services are resolved on first use, so importing one module of the
package (``_ohlcv_envelope``, say) loads neither service, and a module the
services import may import that one in turn.
"""

from importlib import import_module
from typing import Any

_EXPORTS = {
    "DailyCacheService": "daily_cache_service",
    "DailyFetchResult": "daily_cache_service",
    "IntradayCacheService": "intraday_cache_service",
    "IntradayFetchResult": "intraday_cache_service",
}

__all__ = list(_EXPORTS)


def __getattr__(name: str) -> Any:
    if name not in _EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    return getattr(import_module(f"{__name__}.{_EXPORTS[name]}"), name)
