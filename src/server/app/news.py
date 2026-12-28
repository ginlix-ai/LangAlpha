"""News feed endpoint (general + ticker-filtered sections)."""

from __future__ import annotations

import asyncio
import logging
import re
import uuid
from collections.abc import Awaitable, Callable
from datetime import date, datetime, timezone
from typing import Literal

from fastapi import APIRouter, HTTPException, Query, Request

from src.data_client.registry import (
    NewsGate,
    news_article_owners,
    news_gate,
    news_source_available,
)
from src.server.models.news import (
    NewsArticle,
    NewsArticleCompact,
    NewsCompactResponse,
    NewsPublisher,
)
from src.server.services.cache.news_cache_service import NewsCacheService, news_cache_key
from src.server.dependencies.principal import DataReadUserId
from src.utils.cache.throttle import throttle
from src.utils.refusals import refused

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/news", tags=["News"])

_DATE_FILTER_DESCRIPTION = (
    "ISO 8601 date filter. Providers that cannot filter by time scan a bounded "
    "range; an empty page with a next_cursor means keep paging."
)

_cache = NewsCacheService()

# Some providers make one upstream call per ticker, so a request names at most
# this many: the app bridge asks for 20, and a dashboard feed lists one
# portfolio's or watchlist's symbols.
_MAX_TICKERS = 50
# Exchange suffixes (0700.HK), share classes (BRK-B), indices (^GSPC) and
# futures/FX (ES=F). A symbol of any other shape (BTC/USD, an option contract)
# never reaches a provider: it is left out, and the rest of the list is served.
_TICKER_RE = re.compile(r"^\^?[A-Z0-9][A-Z0-9.:=&-]{0,19}$")
# Cursors are opaque provider tokens (an article id, a base64 page token).
_CURSOR_PATTERN = r"^[A-Za-z0-9._~:=+/%-]+$"
# Requests the shared cache cannot answer, per user per minute. The web app
# polls a cached feed once a minute and pages by cursor as the reader scrolls.
_UNCACHED_PER_MINUTE = 60
_ROUTE = "/api/v1/news"


def _parse_tickers(raw: str | None, *, user_id: str | None = None) -> list[str] | None:
    """The distinct, upper-cased tickers of a comma-separated list a feed can serve.

    ``None`` when the request names no ticker (the general feed). A list that
    names tickers can come back empty: a portfolio holds instruments no news
    feed covers, and one such holding must not cost the others their news.
    """
    if not raw:
        return None
    tickers = list(dict.fromkeys(t.strip().upper() for t in raw.split(",") if t.strip()))
    if not tickers:
        return None
    if len(tickers) > _MAX_TICKERS:
        refused(
            logger, "news.ticker_cap",
            "%s refused %d tickers for user %s: the cap is %d a request",
            _ROUTE, len(tickers), user_id, _MAX_TICKERS, key=user_id,
        )
        raise HTTPException(status_code=422, detail=f"At most {_MAX_TICKERS} tickers per request")
    served = [t for t in tickers if _TICKER_RE.match(t)]
    if len(served) < len(tickers):
        left_out = [t[:24] for t in tickers if not _TICKER_RE.match(t)]
        refused(
            logger, "news.ticker_filter",
            "%s left out %d of %d tickers for user %s, of a shape no feed is asked for: %s",
            _ROUTE, len(left_out), len(tickers), user_id, left_out[:5], key=user_id,
        )
    return served


def _parse_instant(name: str, value: str | None) -> str | None:
    """An ISO 8601 date kept as ``YYYY-MM-DD``, or a date-time as ``T`` form
    with its fractional seconds: UTC ``...Z`` when it names a zone, and still
    zone-less when it does not, since each provider reads a zone-less
    boundary in its own way."""
    if value is None:
        return None
    try:
        # A date alone parses as one; anything with a time does not, whatever
        # stands between the two (``T``, ``t`` or a space).
        return date.fromisoformat(value).isoformat()
    except ValueError:
        pass
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise HTTPException(
            status_code=422, detail=f"{name} must be an ISO 8601 date or date-time"
        ) from None
    timespec = "microseconds" if parsed.microsecond else "seconds"
    if parsed.tzinfo is None:
        return parsed.isoformat(timespec=timespec)
    try:
        utc = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    except OverflowError:
        # Within a day of year 1 or 9999, an offset carries it out of range.
        raise HTTPException(
            status_code=422, detail=f"{name} must be an ISO 8601 date or date-time"
        ) from None
    return utc.isoformat(timespec=timespec) + "Z"


# Cache-stampede protection has two layers so it holds up under many workers:
#
#  1. In-process single-flight (`_inflight`): collapses a burst of concurrent
#     misses *within one worker/event loop* to a single participant.
#  2. Distributed refresh lock (`_get_news_data`): collapses across workers and
#     replicas sharing Redis — exactly one worker fetches a given cold key; the
#     rest wait for it to fill the cache, then read it.
#
# News is public and globally cached (key = provider+tickers+limit, no user),
# so without this a hot key's TTL expiry would fan out to one upstream fetch per
# concurrent request. Cursor (paginated) requests are unique and skip both.
_inflight: dict[str, "asyncio.Future[dict]"] = {}

# Leader holds the refresh lock at most this long — set to cover the upstream
# request timeout so a slow-but-alive fetch can't have its lock expire and let a
# second worker double-fetch. It's only an auto-release safety net for a crashed
# leader; live followers never wait this long (see _FOLLOWER_MAX_WAIT).
_LOCK_TTL_MS = 30_000
# A follower (lost the lock race) polls the cache this often, up to this long,
# for the leader's result before giving up and fetching directly. Bounds tail
# latency if the leader is slow or died mid-fetch.
_FOLLOWER_POLL_INTERVAL = 0.05
_FOLLOWER_MAX_WAIT = 3.0


async def _single_flight(key: str, fetch: Callable[[], Awaitable[dict]]) -> dict:
    """Run *fetch* once per *key*, sharing its result with overlapping callers.

    The shared task is awaited through ``asyncio.shield`` so a caller that gets
    cancelled (e.g. client disconnect) can't cancel the in-flight fetch and fail
    every other waiter or leave the cache cold. Cleanup is tied to the task
    finishing (done-callback), not to any single awaiter's lifecycle.
    """
    task = _inflight.get(key)
    if task is None:
        task = asyncio.ensure_future(fetch())
        _inflight[key] = task
        task.add_done_callback(lambda t: _inflight.pop(key, None))
    return await asyncio.shield(task)


async def _get_news_data(
    ticker_list: list[str] | None,
    limit: int,
    provider: str | None,
    fetch: Callable[[], Awaitable[dict]],
) -> dict:
    """Cross-worker single-flight for one (provider, tickers, limit) cold key.

    The lock winner (leader) fetches upstream and populates the cache; everyone
    else waits for the cache to fill. Degrades safely: if Redis is unusable the
    caller fetches directly, and if the leader stalls/dies a follower falls back
    to its own fetch rather than blocking.
    """
    # Lock keys live outside the ``news:*`` keyspace: their value is a bare
    # token, not JSON.
    lock_key = "newslock:" + news_cache_key(ticker_list, limit, provider)
    token = uuid.uuid4().hex
    acquired = await _cache.acquire_lock(lock_key, token, _LOCK_TTL_MS)

    if acquired is None:
        # Redis unavailable — no coordination possible, just fetch.
        return await fetch()

    if acquired:
        try:
            return await fetch()  # fetch() also populates the cache
        finally:
            await _cache.release_lock(lock_key, token)

    # Another worker is fetching — wait for it to fill the cache.
    #
    # A wall-clock deadline, not a sum of sleeps: the poll read itself can now
    # queue for a cache connection, and counting only the sleeps let a 3s bound
    # run for minutes on a request that still has the fetch ahead of it.
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _FOLLOWER_MAX_WAIT
    while loop.time() < deadline:
        await asyncio.sleep(_FOLLOWER_POLL_INTERVAL)
        cached = await _cache.get(tickers=ticker_list, limit=limit, provider=provider)
        if cached is not None:
            return cached

    # Leader too slow or gone — fall back to a direct fetch.
    return await fetch()


def _first_accept_language(header: str | None) -> str:
    """First language tag of an Accept-Language header, quality params stripped."""
    if not header:
        return ""
    return header.split(",")[0].split(";")[0].strip()


async def _eligible(gate: NewsGate, user_id: str, accept_language: str | None = None) -> bool:
    """A gated feed: the gate's feature enabled AND a locale with its prefix.

    ``users.locale`` is left null at signup and only ever written by the
    Settings dropdown, so a null column means "unknown", not "some other
    language", so the request's Accept-Language stands in for it. The feed is
    public data; the gate keeps the provider contract truthful (server-side,
    not just widget-side). Any lookup failure means ineligible.
    """
    from src.server.database.user import get_user
    from src.server.services.features import user_feature_enabled

    try:
        enabled, user = await asyncio.gather(
            user_feature_enabled(user_id, gate.feature), get_user(user_id)
        )
        if not enabled:
            return False
        locale = str((user or {}).get("locale") or "")
        if not locale:
            locale = _first_accept_language(accept_language)
        return locale.lower().startswith(gate.locale)
    except Exception:  # noqa: BLE001
        logger.warning("news.eligibility_check_failed | feature=%s", gate.feature, exc_info=True)
        return False


def _compact(article: dict) -> NewsArticleCompact | None:
    """Convert a full article dict to a compact model. Returns None for invalid articles."""
    title = article.get("title")
    if not title:
        return None
    sentiments = article.get("sentiments")
    article_id = article.get("id")
    source = article.get("source")
    if not article_id or not source:
        return None
    return NewsArticleCompact(
        id=article_id,
        title=title,
        published_at=article.get("published_at", ""),
        image_url=article.get("image_url"),
        article_url=article.get("article_url"),
        source=NewsPublisher(**source),
        tickers=article.get("tickers", []),
        has_sentiment=bool(sentiments and len(sentiments) > 0),
        author=article.get("author"),
        description=article.get("description"),
        keywords=article.get("keywords", []),
        sentiments=sentiments,
    )


@router.get("", response_model=NewsCompactResponse)
async def get_news(
    request: Request,
    user_id: DataReadUserId,
    tickers: str | None = Query(
        None,
        max_length=2048,
        description=f"Comma-separated ticker symbols, at most {_MAX_TICKERS}",
    ),
    limit: int = Query(20, ge=1, le=100),
    cursor: str | None = Query(
        None, max_length=512, pattern=_CURSOR_PATTERN, description="Pagination cursor"
    ),
    published_after: str | None = Query(
        None, max_length=40, description=_DATE_FILTER_DESCRIPTION
    ),
    published_before: str | None = Query(
        None, max_length=40, description=_DATE_FILTER_DESCRIPTION
    ),
    order: Literal["asc", "desc"] | None = Query(None, description="Sort order"),
    sort: Literal["published_utc"] | None = Query(None, description="Sort field"),
    provider: str | None = Query(
        None,
        max_length=32,
        pattern=r"^[a-z0-9_-]+$",
        description=(
            "Target a specific news provider (e.g. 'tickertick'). For one that covers only "
            "some markets, a ticker request with no cursor, date or sort falls back to the "
            "default chain, if one is configured, for the other tickers, or for all of "
            "them should it fail."
        ),
    ),
) -> NewsCompactResponse:
    ticker_list = _parse_tickers(tickers, user_id=user_id)
    published_after = _parse_instant("published_after", published_after)
    published_before = _parse_instant("published_before", published_before)
    if ticker_list is not None and not ticker_list:
        # Every named symbol is one no feed covers. That is an empty feed, not
        # the general one.
        return NewsCompactResponse(results=[], count=0)

    # A gated feed downgrades to the default chain HERE, before any cache/lock
    # key is derived, so a fallback response can never be cached under the
    # gated feed's key. That covers a server that cannot build the feed too:
    # the client asks for it on eligibility alone.
    gate = news_gate(provider)
    if gate is not None and (
        not news_source_available(provider)
        or not await _eligible(gate, user_id, request.headers.get("accept-language"))
    ):
        provider = None

    # Cursors and date/sort filters make a request unique, but the cache and
    # single-flight/lock keys only carry (provider, tickers, limit). Sharing
    # them would serve wrong (filter-blind) results and let a filtered cold-miss
    # poison the global feed, so these requests bypass the shared path entirely.
    bypass_cache = bool(
        cursor or published_after or published_before or order or sort
    )

    async def _fetch_from_provider() -> dict:
        if provider:
            from src.data_client import get_news_source, get_ticker_news_source

            # A cursor or a time window is one source's own, so those requests
            # stay with the source they name.
            named = get_ticker_news_source if ticker_list and not bypass_cache else get_news_source
            try:
                source = await named(provider)
            except ValueError as e:
                # Unknown/unavailable provider is a client error, not a 500.
                raise HTTPException(
                    status_code=400, detail=f"News source '{provider}' is not available"
                ) from e
        else:
            from src.data_client import get_news_data_provider

            source = await get_news_data_provider()

        try:
            data = await source.get_news(
                tickers=ticker_list,
                limit=limit,
                cursor=cursor,
                published_after=published_after,
                published_before=published_before,
                order=order,
                sort=sort,
                user_id=user_id,
            )
        except HTTPException:
            raise
        except Exception as e:  # noqa: BLE001
            # An upstream refusal (rate limit, outage) is not a server fault;
            # the client retries on its next poll, so say "unavailable".
            logger.warning("news.upstream_failed | provider=%s error=%s", provider, e)
            raise HTTPException(
                status_code=503, detail="News provider temporarily unavailable"
            ) from e
        # Populate cache (stores full articles internally).
        if not bypass_cache:
            await _cache.set(data, tickers=ticker_list, limit=limit, provider=provider)
        return data

    async def _check_uncached_budget() -> None:
        if not await throttle(f"news_uncached:{user_id}", _UNCACHED_PER_MINUTE, 60):
            refused(
                logger, "news.uncached_rate",
                "%s answered 429 to user %s: past %d uncached requests a minute",
                _ROUTE, user_id, _UNCACHED_PER_MINUTE, key=user_id,
            )
            raise HTTPException(
                status_code=429,
                detail="Too many news requests. Please wait a minute.",
                headers={"Retry-After": "60"},
            )

    # Cursor / filtered requests go straight to the provider — no cache read,
    # no cache write, no single-flight or distributed lock.
    if bypass_cache:
        await _check_uncached_budget()
        data = await _fetch_from_provider()
    else:
        cached = await _cache.get(tickers=ticker_list, limit=limit, provider=provider)
        if cached is not None:
            data = cached
        else:
            await _check_uncached_budget()
            # Cache miss: collapse identical concurrent misses into one upstream
            # fetch — in-process first, then across workers via the Redis lock.
            sf_key = news_cache_key(ticker_list, limit, provider)
            data = await _single_flight(
                sf_key,
                lambda: _get_news_data(
                    ticker_list, limit, provider, _fetch_from_provider
                ),
            )

    # Slice to the requested limit: the warm buffer the poller maintains can hold
    # more than one page (max_items > limit), so honor the contract on read.
    articles = data["results"][:limit]
    results = [c for a in articles if (c := _compact(a)) is not None]
    return NewsCompactResponse(
        results=results,
        count=len(results),
        next_cursor=data.get("next_cursor"),
    )


@router.get("/{article_id}", response_model=NewsArticle)
async def get_news_article(article_id: str, request: Request, user_id: DataReadUserId):
    not_found = HTTPException(status_code=404, detail="Article not found")

    # An id a gated source claims is that feed's content, and ids travel in
    # shared links. Refuse before any read, exactly as an unknown id, so the
    # gate never confirms that the id exists.
    owners = news_article_owners(article_id)
    accept_language = request.headers.get("accept-language")
    for name in owners:
        gate = news_gate(name)
        if gate is not None and not await _eligible(gate, user_id, accept_language):
            raise not_found

    # Fast path: check cache
    cached = await _cache.get_article_by_id(article_id)
    if cached:
        return NewsArticle(**cached)

    # Slow path: fetch from provider chain
    from src.data_client import get_news_data_provider

    provider = await get_news_data_provider()
    article = await provider.get_news_article(article_id, user_id=user_id)
    if article:
        return NewsArticle(**article)

    # Directly-targeted providers (not in the chain) that may have issued this id.
    for name in owners:
        try:
            from src.data_client import get_news_source

            source = await get_news_source(name)
            article = await source.get_news_article(article_id, user_id=user_id)
            if article:
                return NewsArticle(**article)
        except Exception:
            logger.debug("news.%s.article_lookup_failed", name, exc_info=True)

    raise not_found
