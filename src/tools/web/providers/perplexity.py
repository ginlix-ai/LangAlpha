"""Perplexity provider: ranked web results with query-relevant page extracts (/search).

API docs: https://docs.perplexity.ai/api-reference/search-post — auth via
``Authorization: Bearer`` (PERPLEXITY_API_KEY). Billed per successful request,
empty results included; refused and rate-limited requests are free.
"""

from datetime import date
from typing import Any, Dict, List

from src.tools.web.providers._shared import (
    iso_date,
    provider_key,
    result_list,
    search_json,
)
from src.tools.web.types import SearchRequest, SearchResponse, SearchResult

_URL = "https://api.perplexity.ai/search"
_TIMEOUT = 30.0

# The API's cap for web/fast search.
_MAX_RESULTS = 20

# Extract length per result. The default ran ~2k chars a result in a live
# probe (a filing press release alone ~8-9k); 512 tokens kept ten results near
# 12k chars, but a long query still reached ~19k, so the search service also
# clips each result. Neither changes the price.
_MAX_TOKENS_PER_PAGE = 512

_RECENCY = {"h": "hour", "d": "day", "w": "week", "m": "month", "y": "year"}


def _api_date(iso: str) -> str:
    """YYYY-MM-DD -> MM/DD/YYYY, the only date form the API accepts."""
    return date.fromisoformat(iso).strftime("%m/%d/%Y")


class PerplexitySearchAdapter:
    name = "perplexity"
    # No topic: Perplexity has no news vertical on /search.
    supports = frozenset({
        "time_range", "start_date", "end_date",
        "include_domains", "exclude_domains", "country", "language",
    })
    finest_window = "h"
    date_zone = None

    async def search(self, req: SearchRequest, native_params: Dict[str, Any]) -> SearchResponse:
        search_type = native_params.get("search_type", "web")
        payload: Dict[str, Any] = {
            "query": req.query,
            "search_type": search_type,
            "max_results": min(req.max_results, _MAX_RESULTS),
            "max_tokens_per_page": _MAX_TOKENS_PER_PAGE,
        }
        # The service has already cleared time_range when a date is set; the
        # API refuses the two together.
        if req.time_range:
            payload["search_recency_filter"] = _RECENCY[req.time_range]
        if req.start_date:
            payload["search_after_date_filter"] = _api_date(req.start_date)
        if req.end_date:
            payload["search_before_date_filter"] = _api_date(req.end_date)
        domains: List[str] = [*req.include_domains, *(f"-{d}" for d in req.exclude_domains)]
        if domains:
            payload["search_domain_filter"] = domains
        if req.country:
            payload["country"] = req.country
        if req.language:
            payload["search_language_filter"] = [req.language]

        data = await search_json(
            "POST", _URL, provider="Perplexity", timeout=_TIMEOUT, json_body=payload,
            headers={
                "Authorization": f"Bearer {provider_key(self.name)}",
                "X-Pplx-Integration": "langalpha",
            },
        )
        results = tuple(
            SearchResult(
                title=item.get("title") or "",
                url=item.get("url") or "",
                content=item.get("snippet") or "",
                published_date=iso_date(item.get("date")),
            )
            for item in result_list(data, "results", provider="Perplexity")
        )
        return SearchResponse(
            results=results,
            provider=self.name,
            search_type=search_type,
            ui={"search_id": data.get("id")},
        )


search_adapter = PerplexitySearchAdapter()
