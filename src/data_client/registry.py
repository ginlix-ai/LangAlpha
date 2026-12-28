"""Provider singletons and source registry.

Builds market-data, news, and financial-data provider singletons from
config + credentials.  All three use double-checked locking via
``asyncio.Lock`` to avoid redundant initialization.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import os
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .base import (
    FinancialDataSource,
    MarketDataSource,
    MarketIntelSource,
    NewsDataSource,
)
from .financial_data_provider import FinancialDataProvider

if TYPE_CHECKING:
    from market_protocol.routing import Ruleset

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Availability checks
# ---------------------------------------------------------------------------


def _langalpha_data_available() -> bool:
    from src.config.settings import LANGALPHA_DATA_URL

    return bool(LANGALPHA_DATA_URL)


def _fmp_available() -> bool:
    return bool(os.getenv("FMP_API_KEY"))


def _yfinance_available() -> bool:
    try:
        import yfinance  # noqa: F401

        return True
    except ImportError:
        return False


def _tickertick_available() -> bool:
    return True  # free, keyless API


# ---------------------------------------------------------------------------
# Async source constructors
# ---------------------------------------------------------------------------


async def _build_langalpha_data_source() -> MarketDataSource:
    from .langalpha_data import get_langalpha_data_client
    from .langalpha_data.data_source import LangAlphaDataSource

    client = await get_langalpha_data_client()
    return LangAlphaDataSource(client)


async def _build_fmp_source() -> MarketDataSource:
    from .fmp.data_source import FMPDataSource

    return FMPDataSource()


async def _build_tushare_source() -> MarketDataSource:
    # CN bars and quotes come from LangAlpha Data. The entry keeps the ``tushare``
    # name because that is still the publisher.
    from .langalpha_data import get_langalpha_data_client
    from .langalpha_data.cn_source import LangAlphaDataCnSource

    return LangAlphaDataCnSource(await get_langalpha_data_client())


async def _build_langalpha_data_bars_source(markets: frozenset[str]) -> MarketDataSource:
    from .langalpha_data import get_langalpha_data_client
    from .langalpha_data.bars_source import LangAlphaDataBarsSource

    return LangAlphaDataBarsSource(await get_langalpha_data_client(), markets=markets)


async def _build_langalpha_data_news_source() -> NewsDataSource:
    from .langalpha_data import get_langalpha_data_client
    from .langalpha_data.news_source import LangAlphaDataNewsSource

    client = await get_langalpha_data_client()
    return LangAlphaDataNewsSource(client)


async def _build_fmp_news_source() -> NewsDataSource:
    from .fmp.news_source import FMPNewsSource

    return FMPNewsSource()


async def _build_yfinance_source() -> MarketDataSource:
    from .yfinance.data_source import YFinanceDataSource

    return YFinanceDataSource()


async def _build_yfinance_news_source() -> NewsDataSource:
    from .yfinance.news_source import YFinanceNewsSource

    return YFinanceNewsSource()


async def _build_tickertick_news_source() -> NewsDataSource:
    from .tickertick.news_source import TickerTickNewsSource

    return TickerTickNewsSource()


async def _build_tushare_news_source() -> NewsDataSource:
    from .langalpha_data import get_langalpha_data_client
    from .langalpha_data.cn_financial import LangAlphaDataCnNewsSource

    return LangAlphaDataCnNewsSource(await get_langalpha_data_client())


# ---------------------------------------------------------------------------
# Source registries — map config name → (availability_check, async_constructor)
# ---------------------------------------------------------------------------

_SOURCE_REGISTRY: dict[str, tuple[Any, Any]] = {
    "langalpha-data": (_langalpha_data_available, _build_langalpha_data_source),
    "tushare": (_langalpha_data_available, _build_tushare_source),
    "fmp": (_fmp_available, _build_fmp_source),
    "yfinance": (_yfinance_available, _build_yfinance_source),
}

# Sources built for the markets their chain entries name, which they refuse
# to answer outside of: a routing cell can reach a source for any market.
_MARKET_SCOPED_SOURCE_REGISTRY: dict[str, tuple[Any, Any]] = {
    "langalpha-data-bars": (_langalpha_data_available, _build_langalpha_data_bars_source),
}


def _entry_scope(cfg: dict) -> list[str]:
    """The markets a chain entry serves: every one, unless it names them."""
    return cfg.get("markets", ["all"])


def _entry_markets(provider_configs: list[dict], name: str) -> frozenset[str]:
    """Every market the chain entries named *name* serve, of any kind: the
    markets a routing cell may promote them to (``ProviderEntry.scope``)."""
    return frozenset(
        market
        for cfg in provider_configs if cfg["name"] == name
        for markets in (
            _entry_scope(cfg), cfg.get("intraday_markets"), cfg.get("daily_markets"),
            cfg.get("snapshot_markets"),
        )
        for market in (markets or [])
    )


def protocol_bars_markets() -> dict[str, frozenset[str]]:
    """Per capability (``daily``, ``intraday``), the venue markets the chain
    reads from langalpha-data-bars first.

    A market counts where the first available entry covering it for that
    capability is langalpha-data-bars, as the chain orders it when no
    routing ruleset has a cell for the request. ``all`` and ``non-us`` are
    spelled out as the venue markets they cover.
    """
    from market_protocol import venue_markets

    from src.config.settings import get_market_data_providers

    from .market_data_provider import market_matches

    entries = get_market_data_providers()
    built = [
        cfg for cfg in entries
        if (registered := _registered(cfg["name"], entries)) and registered[0]()
    ]

    def first(capability: str, market: str) -> str | None:
        for cfg in built:
            override = cfg.get(f"{capability}_markets")
            if market_matches(set(_entry_scope(cfg) if override is None else override), market):
                return cfg["name"]
        return None

    return {
        capability: frozenset(
            m for m in venue_markets() if first(capability, m) == "langalpha-data-bars"
        )
        for capability in ("daily", "intraday")
    }


def _registered(name: str, provider_configs: list[dict]) -> tuple[Any, Any] | None:
    """``(available, build)`` for the source a chain entry names; a
    market-scoped source is built for the markets its entries name."""
    if (scoped := _MARKET_SCOPED_SOURCE_REGISTRY.get(name)):
        available, build = scoped
        return available, functools.partial(build, _entry_markets(provider_configs, name))
    return _SOURCE_REGISTRY.get(name)


@dataclass(frozen=True)
class NewsGate:
    """Who may target a news source by name: a feature flag plus a locale prefix."""

    feature: str
    locale: str


@dataclass(frozen=True)
class NewsSourceSpec:
    """A named news source, and what a caller targeting it by name may do.

    ``owns_article`` marks a source outside the default chain that can resolve
    an article id it may have issued; ``gate`` marks one whose feed is served
    only to eligible users (everyone else gets the chain). ``markets`` marks one
    that covers only those markets' tickers (see ``get_ticker_news_source``).
    """

    available: Callable[[], bool]
    build: Callable[[], Awaitable[NewsDataSource]]
    owns_article: Callable[[str], bool] | None = None
    gate: NewsGate | None = None
    markets: frozenset[str] | None = None


def _any_article(_: str) -> bool:
    return True


_NEWS_SOURCE_REGISTRY: dict[str, NewsSourceSpec] = {
    "langalpha-data": NewsSourceSpec(_langalpha_data_available, _build_langalpha_data_news_source),
    "fmp": NewsSourceSpec(_fmp_available, _build_fmp_news_source),
    "yfinance": NewsSourceSpec(_yfinance_available, _build_yfinance_news_source),
    "tickertick": NewsSourceSpec(
        _tickertick_available, _build_tickertick_news_source, owns_article=_any_article,
        markets=frozenset({"us"}),
    ),
    # CN market news — targeted via ?provider=tushare (bypass path, like
    # tickertick); deliberately NOT in the default news_data.providers chain.
    # Its article ids are ``ts-`` content hashes, so no other id costs a
    # fetch of its whole window.
    "tushare": NewsSourceSpec(
        _langalpha_data_available,
        _build_tushare_news_source,
        owns_article=lambda article_id: article_id.startswith("ts-"),
        gate=NewsGate(feature="a_share_pack", locale="zh"),
    ),
}


def news_gate(name: str | None) -> NewsGate | None:
    """The eligibility gate on targeting news source *name*, if it has one."""
    spec = _NEWS_SOURCE_REGISTRY.get(name or "")
    return spec.gate if spec else None


def news_source_available(name: str) -> bool:
    """Whether news source *name* can be built here, as ``get_news_source`` would."""
    spec = _NEWS_SOURCE_REGISTRY.get(name)
    return spec is not None and spec.available()


def news_article_owners(article_id: str) -> list[str]:
    """Named sources to ask for *article_id* after the default chain misses."""
    return [
        name for name, spec in _NEWS_SOURCE_REGISTRY.items()
        if spec.owns_article is not None and spec.owns_article(article_id)
    ]

# ---------------------------------------------------------------------------
# Market data provider factory
# ---------------------------------------------------------------------------


RULESET_PATH_ENV = "DATA_ROUTING_RULESET"


def default_ruleset_path() -> Path:
    """``$DATA_ROUTING_RULESET``, else ``data_routing.yaml`` in the working directory.

    Deployment configuration, like ``.env``: generated per deployment against
    its own tokens, so it is not committed.
    """
    override = os.environ.get(RULESET_PATH_ENV)
    return Path(override) if override else Path.cwd() / "data_routing.yaml"


def refuse_renamed_providers(ruleset: Ruleset, path: Path) -> None:
    """Fail on a ruleset that names a provider a release renamed.

    Its verdicts under that name would match no configured provider, so the
    cells would route as if it were never measured.
    """
    from src.config.models import RENAMED_PROVIDERS

    named = {p.name for cell in ruleset.cells for p in cell.providers} | set(ruleset.providers)
    if renamed := sorted(named & RENAMED_PROVIDERS.keys()):
        raise ValueError(
            f"{path} names {', '.join(renamed)}, renamed "
            f"{', '.join(RENAMED_PROVIDERS[n] for n in renamed)}. Replace the name in "
            "the file; its verdicts still hold under the new name."
        )


def read_routing_ruleset() -> tuple[Path, Ruleset | None]:
    """This deployment's ruleset file and the ruleset in it, or None when it has
    none; refused when it names a provider a release renamed.

    The lifespan reads it once at boot, so that refusal stops the boot rather
    than the first market-data read.
    """
    from market_protocol.routing import load_ruleset

    path = default_ruleset_path()
    ruleset = load_ruleset(path)
    if ruleset is not None:
        refuse_renamed_providers(ruleset, path)
    return path, ruleset


def _load_routing_table():
    """The generated routing ruleset, or ``None`` when this deployment has none.

    Absence is the normal case (the file is produced by the entitlement probe
    against a deployment's own tokens), but which routing is live should be
    readable from the log, so the fallback says so once per process.
    """
    from market_protocol.routing import RoutingTable

    path, ruleset = read_routing_ruleset()
    if ruleset is None:
        logger.info(
            "market_data.routing.no_ruleset | path=%s using the static market_data "
            "chain from config.yaml", path,
        )
        return None
    logger.info(
        "market_data.routing.loaded | cells=%s generated_at=%s",
        len(ruleset.cells),
        ruleset.generated_at.isoformat(),
    )
    return RoutingTable(ruleset)


_market_data_provider: MarketDataSource | None = None
_market_data_provider_lock = asyncio.Lock()


async def get_market_data_provider() -> MarketDataSource:
    """Return the active :class:`MarketDataSource` singleton.

    Builds an ordered chain from ``market_data.providers`` in config.yaml.
    Each provider that passes its availability check is included.
    When multiple sources are available, requests are routed by market
    region with automatic fallback.
    """
    global _market_data_provider
    if _market_data_provider is not None:
        return _market_data_provider

    async with _market_data_provider_lock:
        if _market_data_provider is not None:
            return _market_data_provider

        from src.config.settings import get_market_data_providers
        from .market_data_provider import MarketDataProvider, ProviderEntry

        provider_configs = get_market_data_providers()
        entries: list[ProviderEntry] = []
        sources_by_name: dict[str, Any] = {}

        for cfg in provider_configs:
            name = cfg["name"]
            markets = set(_entry_scope(cfg))
            reg = _registered(name, provider_configs)
            if reg and reg[0]():  # availability check
                # A provider may appear multiple times (per-capability chain
                # positions) — all its entries share one source instance.
                if name not in sources_by_name:
                    sources_by_name[name] = await reg[1]()
                entries.append(ProviderEntry(
                    name=name,
                    source=sources_by_name[name],
                    markets=markets,
                    intraday_markets=(
                        set(cfg["intraday_markets"]) if cfg.get("intraday_markets") is not None else None
                    ),
                    daily_markets=(
                        set(cfg["daily_markets"]) if cfg.get("daily_markets") is not None else None
                    ),
                    snapshot_markets=(
                        set(cfg["snapshot_markets"]) if cfg.get("snapshot_markets") is not None else None
                    ),
                ))
                logger.debug(
                    "market_data.source.registered | name=%s markets=%s", name, markets
                )
            else:
                logger.debug("market_data.source.skipped | name=%s (unavailable)", name)

        if not entries:
            raise RuntimeError(
                "No market data source available — check config and credentials"
            )

        from .langalpha_data.directory import fill_quote_names

        _market_data_provider = MarketDataProvider(
            entries, routing=_load_routing_table(), name_rows=fill_quote_names,
        )

        return _market_data_provider


# Backward-compatible alias
get_price_provider = get_market_data_provider

# ---------------------------------------------------------------------------
# News data provider factory
# ---------------------------------------------------------------------------

_news_data_provider = None
_news_data_provider_lock = asyncio.Lock()


async def get_news_data_provider():
    """Return the active :class:`NewsDataProvider` singleton.

    Builds an ordered chain from ``news_data.providers`` in config.yaml.
    """
    global _news_data_provider
    if _news_data_provider is not None:
        return _news_data_provider

    async with _news_data_provider_lock:
        if _news_data_provider is not None:
            return _news_data_provider

        from src.config.settings import get_news_data_providers
        from .news_data_provider import NewsDataProvider, NewsEntry

        provider_configs = get_news_data_providers()
        entries: list[NewsEntry] = []

        for cfg in provider_configs:
            name = cfg["name"]
            reg = _NEWS_SOURCE_REGISTRY.get(name)
            if reg and reg.available():  # availability check
                source = await reg.build()
                entries.append(NewsEntry(name, source, frozenset(_entry_scope(cfg))))
                logger.debug("news_data.source.registered | name=%s", name)
            else:
                logger.debug("news_data.source.skipped | name=%s (unavailable)", name)

        if not entries:
            raise RuntimeError(
                "No news data source available — check config and credentials"
            )

        _news_data_provider = NewsDataProvider(entries)
        return _news_data_provider


# ---------------------------------------------------------------------------
# Named single-source access (for providers targeted directly, e.g. TickerTick)
# ---------------------------------------------------------------------------

_news_sources: dict[str, NewsDataSource] = {}
_news_sources_lock = asyncio.Lock()


async def get_news_source(name: str) -> NewsDataSource:
    """Return a single named :class:`NewsDataSource`, bypassing the fallback chain.

    Used when a caller wants a specific provider (e.g. ``tickertick`` for the
    dashboard's curated feed) rather than the configured fallback order.
    """
    cached = _news_sources.get(name)
    if cached is not None:
        return cached

    async with _news_sources_lock:
        cached = _news_sources.get(name)
        if cached is not None:
            return cached

        reg = _NEWS_SOURCE_REGISTRY.get(name)
        if not reg or not reg.available():
            raise ValueError(f"News source '{name}' is not available")

        source = await reg.build()
        _news_sources[name] = source
        return source


async def get_ticker_news_source(name: str) -> NewsDataSource:
    """News source *name* for a request that names tickers.

    A source that covers only some markets answers the rest with nothing, so
    the default chain takes those tickers (and its own, should it fail).
    """
    source = await get_news_source(name)
    markets = _NEWS_SOURCE_REGISTRY[name].markets
    if markets is None:
        return source
    from .news_data_provider import NewsDataProvider, NewsEntry

    try:
        chain = await get_news_data_provider()
    except RuntimeError:
        logger.debug("news_data.no_chain | %s answers alone", name)
        chain = NewsDataProvider([])
    return chain.led_by(NewsEntry(name, source, markets))


# ---------------------------------------------------------------------------
# Financial data provider factory
# ---------------------------------------------------------------------------

_financial_data_provider: FinancialDataProvider | None = None
_financial_data_provider_lock = asyncio.Lock()


async def get_financial_data_provider() -> FinancialDataProvider:
    """Return the active :class:`FinancialDataProvider` singleton.

    Builds the composite from available backends:
    - :class:`FMPFinancialSource` if ``FMP_API_KEY`` is set.
    - :class:`LangAlphaDataMarketIntelSource` if ``LANGALPHA_DATA_URL`` is configured.
    """
    global _financial_data_provider
    if _financial_data_provider is not None:
        return _financial_data_provider

    async with _financial_data_provider_lock:
        if _financial_data_provider is not None:
            return _financial_data_provider

        financial: FinancialDataSource | None = None
        financial_name: str | None = None
        intel: MarketIntelSource | None = None

        if _fmp_available():
            from .fmp import get_fmp_client
            from .fmp.financial_source import FMPFinancialSource

            fmp_client = await get_fmp_client()
            financial, financial_name = FMPFinancialSource(fmp_client), "fmp"
            logger.debug(
                "financial_data.source.registered | name=fmp (FinancialDataSource)"
            )
        elif _yfinance_available():
            from .yfinance.financial_source import YFinanceFinancialSource

            financial, financial_name = YFinanceFinancialSource(), "yfinance"
            logger.debug(
                "financial_data.source.registered | name=yfinance (FinancialDataSource)"
            )

        if _langalpha_data_available():
            from .langalpha_data import get_langalpha_data_client
            from .langalpha_data.market_intel_source import LangAlphaDataMarketIntelSource

            client = await get_langalpha_data_client()
            intel = LangAlphaDataMarketIntelSource(client)
            logger.debug(
                "financial_data.source.registered | name=langalpha-data (MarketIntelSource)"
            )

        if _langalpha_data_available():
            # CN fundamentals come from LangAlpha Data (vendor: Tushare).
            from .financial_data_provider import (
                MarketRoute,
                RoutedFinancialSource,
                RoutedMarketIntelSource,
            )
            from .langalpha_data import get_langalpha_data_client
            from .langalpha_data.cn_financial import (
                LangAlphaDataCnFinancialSource,
                LangAlphaDataCnIntelSource,
                has_cjk,
                is_cn_option,
                screens_cn,
            )
            from .langalpha_data.directory import attach_names

            client = await get_langalpha_data_client()
            financial = RoutedFinancialSource(
                default=financial,
                by_market={"cn": MarketRoute(
                    LangAlphaDataCnFinancialSource(client), screens=screens_cn, claims_query=has_cjk,
                    name="tushare",
                )},
                name_rows=functools.partial(attach_names, local="nameLocal", english="nameEn"),
                default_name=financial_name,
            )
            intel = RoutedMarketIntelSource(
                default=intel,
                by_market={"cn": MarketRoute(
                    LangAlphaDataCnIntelSource(client), claims_option=is_cn_option, name="tushare",
                )},
                default_name="langalpha-data",
            )
            logger.debug(
                "financial_data.source.registered | name=langalpha-data (cn routing)"
            )

        _financial_data_provider = FinancialDataProvider(
            financial=financial, intel=intel
        )
        return _financial_data_provider


async def reset_data_providers() -> None:
    """Forget the chains built so far, for a change in which sources have keys.

    Each under its own lock, so a build that started under the old environment
    finishes and is then dropped rather than stored after the reset. The next
    caller rebuilds from the current environment; one holding a chain finishes
    its call on it.
    """
    global _market_data_provider, _news_data_provider, _financial_data_provider
    async with _market_data_provider_lock:
        _market_data_provider = None
    async with _news_data_provider_lock:
        _news_data_provider = None
    async with _financial_data_provider_lock:
        _financial_data_provider = None
    async with _news_sources_lock:
        _news_sources.clear()
