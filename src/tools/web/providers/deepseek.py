"""DeepSeek provider: web search (/v1/tools/search) and page fetch (/v1/tools/fetch).

API docs: https://api-docs.deepseek.com/guides/search/ — bearer auth with the
same key as DeepSeek's models (DEEPSEEK_API_KEY). Both endpoints bill only a
call that returns something: an empty search or a failed fetch is free.

Search has no filter fields: dates, sites and language ride in the query as
the operators the API documents (``after:``/``before:`` inclusive, on
Beijing dates; ``site:`` joined with OR, host/path accepted; ``-site:``;
``lang:``). ``localization`` takes an IP, not a country, so country goes
unfiltered; there is no news vertical.
"""

import asyncio
import os
import re
from dataclasses import replace
from datetime import datetime
from typing import Any, Dict, List, Optional

import httpx

from src.tools.web.providers._shared import (
    CN_TZ,
    empty_content_error,
    error_from_httpx,
    error_response,
    is_empty_markdown,
    iso_date,
    missing_key_error,
    provider_key,
    request_json,
    result_list,
    search_json,
    site_operators,
    time_range_to_start_date,
)
from src.tools.web.types import (
    FetchRequest,
    FetchResponse,
    FetchResult,
    SearchRequest,
    SearchResponse,
    SearchResult,
    WebError,
    WebErrorType,
)

_BASE_URL = "https://api.deepseek.com/v1/tools"
_SEARCH_TIMEOUT = 30.0
_FETCH_TIMEOUT = 60.0

# The API caps count here.
_COUNT_MAX = 50

# Each result's ``summary`` is the page's query-relevant passages, documented
# as 600-800 chars but 1.5-4.5k in a live probe (28k for ten results); the
# search service clips each. ``need_content`` (the whole page, 125k for ten)
# costs the same but is far past any budget.

# The API returns a page once per passage it matched, as ``url#1``, ``url#2``.
_PASSAGE_FRAGMENT = re.compile(r"#\d+$")

# The API's dates are Beijing midnight written in UTC (16:00Z the day before),
# and its date operators read Beijing dates (``CN_TZ``).

# /fetch is one URL per call, so its 4xx statuses are about that URL, not our
# account: 400 is a URL it will not take, 404 a page it got nothing usable
# from (dead, blocked by the site, an unsupported type), 504 the site being
# slow. The in-house crawler may still get them, so each stays retryable, and
# none counts against the breaker. 401/402/5xx keep the shared mapping.
_FETCH_STATUS_OVERRIDES = {
    400: WebErrorType.UNSUPPORTED_URL,
    404: WebErrorType.EMPTY,
    504: WebErrorType.TIMEOUT,
}


def _fetch_error(e: httpx.HTTPError) -> WebError:
    """Classify a failed /fetch call.

    A fetch 429 is DeepSeek's per-domain limit as often as the account's, and
    its body does not say which, so it never counts against the breaker: one
    busy site must not shut DeepSeek off for every URL. The URL still falls
    back in-house, and an account limit clears within the second.
    """
    error = error_from_httpx(e, status_overrides=_FETCH_STATUS_OVERRIDES)
    if error.http_status == 429:
        return replace(error, provider_fault=False)
    return error


def _local_date(value: Any) -> Optional[str]:
    """An API date in Beijing time: the bare date when it is Beijing midnight."""
    if not isinstance(value, str) or not value:
        return None
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        return None
    return iso_date(moment.astimezone(CN_TZ) if moment.tzinfo else moment)


def _search_query(req: SearchRequest) -> str:
    """The query with the request's filters as DeepSeek operators."""
    parts = [req.query]
    start = req.start_date or time_range_to_start_date(req.time_range, fmt="%Y-%m-%d", tz=CN_TZ)
    if start:
        parts.append(f"after:{start}")
    if req.end_date:
        parts.append(f"before:{req.end_date}")
    sites = site_operators(req.include_domains, req.exclude_domains)
    if sites:
        parts.append(sites)
    if req.language:
        parts.append(f"lang:{req.language}")
    return " ".join(parts)


class DeepSeekSearchAdapter:
    name = "deepseek"
    supports = frozenset({
        "time_range", "start_date", "end_date",
        "include_domains", "exclude_domains", "language",
    })
    finest_window = "d"
    date_zone = CN_TZ

    async def search(self, req: SearchRequest, native_params: Dict[str, Any]) -> SearchResponse:
        payload = {"query": _search_query(req), "count": max(1, min(req.max_results, _COUNT_MAX))}
        data = await search_json(
            "POST", f"{_BASE_URL}/search", provider="DeepSeek", timeout=_SEARCH_TIMEOUT,
            json_body=payload,
            headers={"Authorization": f"Bearer {provider_key(self.name)}"},
        )
        # One result per page: the first (best-ranked) passage stands for it.
        pages: Dict[str, Dict[str, Any]] = {}
        for item in result_list(data, "results", provider="DeepSeek"):
            url = _PASSAGE_FRAGMENT.sub("", item.get("url") or "")
            pages.setdefault(url, item)
        results = tuple(
            SearchResult(
                title=item.get("title") or "",
                url=url,
                content=item.get("summary") or item.get("snippet") or "",
                published_date=_local_date(item.get("date")),
                favicon=item.get("site_icon"),
                source=item.get("site_name"),
            )
            for url, item in pages.items()
        )
        return SearchResponse(
            results=results,
            provider=self.name,
            # DeepSeek charges only for a search that returns results.
            billed=bool(results),
        )


search_adapter = DeepSeekSearchAdapter()


class DeepSeekAPI:
    """Raw-httpx client for /fetch. Key is read lazily so a missing
    DEEPSEEK_API_KEY surfaces as a per-call error, not a build crash."""

    def __init__(self, api_key: Optional[str] = None):
        self.api_key = api_key or os.getenv("DEEPSEEK_API_KEY")
        if not self.api_key:
            raise ValueError("DEEPSEEK_API_KEY not found in environment variables")
        self.headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }

    async def fetch(self, url: str) -> Dict[str, Any]:
        """POST /fetch — one page as markdown."""
        return await request_json(
            "POST", f"{_BASE_URL}/fetch", provider="DeepSeek",
            headers=self.headers, json_body={"url": url}, timeout=_FETCH_TIMEOUT,
        )


class DeepSeekFetchAdapter:
    """FetchAdapter over DeepSeek /fetch (one URL per call)."""

    name = "deepseek"

    async def _fetch_one(self, api: DeepSeekAPI, url: str) -> FetchResult:
        try:
            data = await api.fetch(url)
        except httpx.HTTPError as e:
            return FetchResult(url=url, error=_fetch_error(e))
        markdown = data.get("content") or ""
        if is_empty_markdown(markdown):
            return FetchResult(url=url, error=empty_content_error())
        return FetchResult(url=url, title=data.get("title") or None, markdown=markdown)

    async def fetch(self, req: FetchRequest, native_params: Dict[str, Any]) -> FetchResponse:
        try:
            api = DeepSeekAPI()
        except ValueError as e:
            return error_response(req.urls, missing_key_error(str(e)), self.name)
        results: List[FetchResult] = await asyncio.gather(
            *(self._fetch_one(api, u) for u in req.urls)
        )
        return FetchResponse(results=list(results), provider=self.name)
