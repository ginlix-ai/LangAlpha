"""Bocha provider (博查): web search strongest on Chinese-language and China-market content.

API docs: https://docs.bocha.cn — bearer auth (BOCHA_API_KEY). Two endpoints:

- AI Search (``/v1/ai-search``, ¥0.060 a call) serves by default. In a live
  comparison it ranked far better than Web Search on English queries and on
  recency (Web Search answered English finance queries with stale or
  Chinese-language pages), and it adds structured cards (a live A-share
  quote, an FX rate) the model reads. It takes a freshness bucket and
  ``include`` but no date range (a date there returns nothing) and no
  ``exclude``.
- Web Search (``/v1/web-search``, ¥0.036 a call) serves a request with a date
  bound, which it applies natively.

Both take sites as bare hosts and neither reads ``site:`` / ``-site:`` in the
query, so the search service enforces excluded sites and site paths on what
comes back; when it will, a larger page of results is asked for (a call
costs the same whatever ``count``). Neither has a news vertical or filters by
country or language.

Both endpoints bill at the manifest's single price, which is AI Search's, so
a date-bound call served by Web Search is billed above its list price.
"""

import json
from typing import Any, Dict, List, Tuple
from urllib.parse import urlsplit

from src.tools.web.providers._shared import (
    CN_TZ,
    clip_error,
    iso_date,
    provider_key,
    result_list,
    search_json,
    today,
)
from src.tools.web.types import (
    SearchRequest,
    SearchResponse,
    SearchResult,
    WebError,
    WebErrorType,
    WebToolError,
)

_BASE_URL = "https://api.bocha.cn/v1"
_TIMEOUT = 30.0
_COUNT_MAX = 50

# No hour: the search service asks for the last day instead.
_FRESHNESS = {"d": "oneDay", "w": "oneWeek", "m": "oneMonth", "y": "oneYear"}

# Bocha reads dates in Beijing time; an open-ended range ("2026-01-01..")
# is silently ignored, so both ends are always spelled out.
_EARLIEST = "1990-01-01"

# AI Search message types that are not cards.
_NON_CARD = frozenset({"webpage", "image", "video"})

# Bocha answers an exhausted balance with 403, not 402.
_STATUS_OVERRIDES = {403: WebErrorType.BUDGET_EXCEEDED}


def _hosts(domains: Tuple[str, ...]) -> str:
    """Bocha's site list: hosts only (it takes no path), ``|``-separated."""
    return "|".join(dict.fromkeys(d.split("/", 1)[0] for d in domains))


def _clean_url(url: str) -> str:
    """Drop the userinfo Bocha sometimes leaves in a URL (``https://lij@stcn.com/...``,
    seen live); the page is at the bare host."""
    parts = urlsplit(url)
    if "@" not in parts.netloc:
        return url
    return parts._replace(netloc=parts.netloc.rpartition("@")[2]).geturl()


def _date_range(req: SearchRequest) -> str:
    return f"{req.start_date or _EARLIEST}..{req.end_date or today(CN_TZ)}"


class BochaSearchAdapter:
    name = "bocha"
    supports = frozenset({
        "time_range", "start_date", "end_date", "include_domains", "exclude_domains",
    })
    finest_window = "d"
    date_zone = CN_TZ

    async def search(self, req: SearchRequest, native_params: Dict[str, Any]) -> SearchResponse:
        web = bool(req.start_date or req.end_date)
        # The service drops what the vendor's site filter cannot (any
        # exclusion on AI Search, a path), so ask for more to keep enough.
        filtered = bool(req.exclude_domains) or any("/" in d for d in req.include_domains)
        count = req.max_results * 3 if filtered else req.max_results
        payload: Dict[str, Any] = {"query": req.query, "count": min(count, _COUNT_MAX)}
        if req.include_domains:
            payload["include"] = _hosts(req.include_domains)
        if web:
            payload.update(freshness=_date_range(req), summary=True)
            # A host/path exclusion must not widen to its whole host.
            hosts = tuple(d for d in req.exclude_domains if "/" not in d)
            if hosts:
                payload["exclude"] = _hosts(hosts)
        else:
            payload.update(answer=False, stream=False)
            if req.time_range:
                payload["freshness"] = _FRESHNESS[req.time_range]

        endpoint = "web-search" if web else "ai-search"
        data = await _call(endpoint, payload)
        if web:
            pages = result_list(data, "data", "webPages", "value", provider="Bocha")
            cards: List[Tuple[str, List[Dict[str, Any]]]] = []
        else:
            pages, cards = _ai_messages(result_list(data, "messages", provider="Bocha"))

        results = tuple(
            SearchResult(
                title=p.get("name") or "",
                url=_clean_url(p.get("url") or ""),
                content=p.get("summary") or p.get("snippet") or "",
                published_date=iso_date(p.get("datePublished")),
                favicon=p.get("siteIcon") or None,
                source=p.get("siteName") or None,
            )
            for p in pages
        )
        extras = tuple(
            {
                "type": "card",
                "kind": kind,
                "title": item.get("name") or "",
                "url": _clean_url(item.get("url") or ""),
                "content": item.get("summary") or "",
            }
            for kind, items in cards
            for item in items
        )
        return SearchResponse(
            results=results,
            provider=self.name,
            search_type=endpoint,
            extras=extras,
            ui={"log_id": data.get("log_id")},
        )


async def _call(endpoint: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    data = await search_json(
        "POST", f"{_BASE_URL}/{endpoint}", provider="Bocha", timeout=_TIMEOUT,
        json_body=payload, status_overrides=_STATUS_OVERRIDES,
        headers={"Authorization": f"Bearer {provider_key('bocha')}"},
    )
    code = data.get("code")
    if code not in (None, 200, "200"):
        raise WebToolError(WebError(
            type=WebErrorType.PROVIDER_ERROR,
            message=clip_error(f"Bocha error {code}: {data.get('msg') or data.get('message') or ''}"),
            retryable=True,
        ))
    return data


def _ai_messages(
    messages: List[Dict[str, Any]],
) -> Tuple[List[Dict[str, Any]], List[Tuple[str, List[Dict[str, Any]]]]]:
    """AI Search's message list as (pages, cards).

    Each message's ``content`` is a JSON string. A v2 card is a list of
    page-shaped items whose ``summary`` is the card's data as markdown. A
    ``webpage`` message without a readable page list is the provider's
    failure, not "no results"; a response with no such message is cards only.
    """
    pages: List[Dict[str, Any]] = []
    cards: List[Tuple[str, List[Dict[str, Any]]]] = []
    for message in messages:
        kind = message.get("content_type") or ""
        try:
            content = json.loads(message.get("content") or "null")
        except (TypeError, json.JSONDecodeError):
            content = None
        if kind == "webpage":
            pages = result_list(content, "value", provider="Bocha")
        elif kind not in _NON_CARD and isinstance(content, list) and content:
            cards.append((kind, [c for c in content if isinstance(c, dict)]))
    return pages, cards


search_adapter = BochaSearchAdapter()
