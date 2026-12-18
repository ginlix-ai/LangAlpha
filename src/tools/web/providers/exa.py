"""Exa provider: semantic web search (/search) and batch fetch (/contents).

API docs: https://exa.ai/docs — auth via ``x-api-key`` (EXA_API_KEY). Search
bills per request by type (``costDollars`` on the response says what it cost);
highlights ride inside that price, page summaries would not.
"""

import os
import time
from datetime import timezone
from typing import Any, Dict, List, Optional

import httpx

from src.tools.web.providers._shared import (
    assemble_results,
    empty_content_error,
    error_from_httpx,
    error_response,
    iso_date,
    missing_key_error,
    provider_key,
    report_or_empty,
    request_json,
    result_list,
    search_json,
    texts,
    time_range_to_start_date,
)
from src.tools.web.types import (
    FetchRequest,
    FetchResponse,
    FetchResult,
    ResearchCitation,
    ResearchRequest,
    ResearchResult,
    SearchRequest,
    SearchResponse,
    SearchResult,
    WebError,
    WebErrorType,
    WebToolError,
)

_BASE_URL = "https://api.exa.ai"
_TIMEOUT = 30.0
# Deep search runs the provider's agentic loop synchronously (deep-reasoning
# takes up to ~50s per docs); give the single HTTP call generous headroom.
_RESEARCH_TIMEOUT = 180.0

# Exa /contents statuses[].error.tag → normalized taxonomy.
_CONTENTS_ERROR_TAGS = {
    "CRAWL_NOT_FOUND": WebErrorType.NOT_FOUND,
    "CRAWL_TIMEOUT": WebErrorType.TIMEOUT,
    "CRAWL_LIVECRAWL_TIMEOUT": WebErrorType.TIMEOUT,
    # Exa reports a target's own 403 as CRAWL_HTTP_403; this tag is Exa unable
    # or unwilling to reach the source at all (reddit, facebook), which the
    # in-house crawler often still can.
    "SOURCE_NOT_AVAILABLE": WebErrorType.REFUSED,
    "CRAWL_UNKNOWN_ERROR": WebErrorType.PROVIDER_ERROR,
}

# Highlight budget for a fetch: what the deprecated ``numSentences: 5`` it
# replaces maps to (Exa counts ~1333 characters a sentence).
_FETCH_HIGHLIGHT_CHARS = 6665

# The cache-age cap /contents takes, in hours.
_MAX_AGE_HOURS_CAP = 720


def _max_age_hours(max_age_seconds: Optional[int]) -> Optional[int]:
    """FetchRequest's cache age as Exa's ``maxAgeHours``: 0 fetches live, -1
    reads the cache only. A positive age rounds down to whole hours, so less
    than an hour asks for a live page rather than an older one."""
    if max_age_seconds is None:
        return None
    if max_age_seconds < 0:
        return -1
    return min(max_age_seconds // 3600, _MAX_AGE_HOURS_CAP)


class ExaAPI:
    """Raw-httpx Exa client. Key is read lazily so a missing EXA_API_KEY
    surfaces as a per-call error, not a build crash."""

    def __init__(self, api_key: Optional[str] = None):
        self.api_key = api_key or os.getenv("EXA_API_KEY")
        if not self.api_key:
            raise ValueError("EXA_API_KEY not found in environment variables")
        self.headers = {"x-api-key": self.api_key, "Content-Type": "application/json"}

    async def _post(
        self, path: str, payload: Dict[str, Any], timeout: Optional[float] = None
    ) -> Dict[str, Any]:
        return await request_json(
            "POST", f"{_BASE_URL}{path}", provider="Exa",
            headers=self.headers, json_body=payload, timeout=timeout or _TIMEOUT,
        )

    async def contents(
        self,
        urls: List[str],
        objective: Optional[str] = None,
        mode: str = "excerpts",
        max_age_seconds: Optional[int] = None,
    ) -> Dict[str, Any]:
        """POST /contents — batch page content with per-URL error statuses."""
        payload: Dict[str, Any] = {"urls": urls}
        if mode in ("full", "both"):
            payload["text"] = True
        if objective:
            payload["highlights"] = {"maxCharacters": _FETCH_HIGHLIGHT_CHARS, "query": objective}
            payload["summary"] = {"query": objective}
        elif mode == "excerpts":
            payload["highlights"] = {"maxCharacters": _FETCH_HIGHLIGHT_CHARS}
        max_age_hours = _max_age_hours(max_age_seconds)
        if max_age_hours is not None:
            payload["maxAgeHours"] = max_age_hours
        return await self._post("/contents", payload)

    async def research(
        self,
        query: str,
        search_type: str = "deep",
        output_schema: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """POST /search with a deep type — a synchronous research run.

        Exa only synthesizes (``output.content`` + ``output.grounding``) when
        an outputSchema is present — without one, deep search returns plain
        results. A default single-field report schema fills that gap.
        """
        payload: Dict[str, Any] = {
            "query": query,
            "type": search_type,
            "outputSchema": output_schema or _DEFAULT_REPORT_SCHEMA,
        }
        return await self._post("/search", payload, timeout=_RESEARCH_TIMEOUT)


# Applied when the caller passes no output_schema: a single markdown report
# field, unwrapped back to a plain string by the adapter.
_DEFAULT_REPORT_SCHEMA = {
    "type": "object",
    "properties": {
        "report": {
            "type": "string",
            "description": "Comprehensive markdown report answering the query, "
            "with specific figures, dates, and sources.",
        }
    },
    "required": ["report"],
}


class ExaResearchAdapter:
    """ResearchAdapter over Exa deep search (sync; type from native_params)."""

    name = "exa"

    async def research(
        self, req: ResearchRequest, native_params: Dict[str, Any]
    ) -> ResearchResult:
        try:
            api = ExaAPI()
        except ValueError as e:
            raise WebToolError(missing_key_error(str(e)))

        start_time = time.time()
        try:
            data = await api.research(
                query=req.query,
                search_type=native_params.get("search_type", "deep"),
                output_schema=req.output_schema,
            )
        except httpx.HTTPError as e:
            raise WebToolError(error_from_httpx(e))
        response_time = time.time() - start_time

        output = data.get("output") or {}
        content = output.get("content")
        # Without a caller schema Exa returns a {"report": ...} object; pull the
        # field out before the shared string/JSON unwrap.
        if req.output_schema is None and isinstance(content, dict):
            content = content.get("report") or ""
        report = report_or_empty(content, "Exa")

        # grounding[] carries per-field citations with confidence; fall back
        # to the plain results[] source list when it's absent.
        citations = []
        for grounding_item in output.get("grounding") or []:
            confidence = grounding_item.get("confidence")
            for cite in grounding_item.get("citations") or []:
                if cite.get("url"):
                    citations.append(
                        ResearchCitation(
                            url=cite["url"],
                            title=cite.get("title"),
                            confidence=confidence,
                        )
                    )
        if not citations:
            citations = [
                ResearchCitation(
                    url=item.get("url", ""),
                    title=item.get("title"),
                    excerpts=tuple(item.get("highlights") or []),
                )
                for item in data.get("results", [])
                if item.get("url")
            ]

        return ResearchResult(
            provider=self.name,
            report=report,
            citations=citations,
            request_id=data.get("requestId"),
            model=data.get("resolvedSearchType") or native_params.get("search_type"),
            response_time=round(response_time, 2),
            usage={
                "cost_dollars": data.get("costDollars"),
                "num_searches": data.get("numSearches"),
            },
        )


class ExaFetchAdapter:
    """FetchAdapter over Exa /contents (batch ≤ 100)."""

    name = "exa"

    async def fetch(self, req: FetchRequest, native_params: Dict[str, Any]) -> FetchResponse:
        try:
            api = ExaAPI()
        except ValueError as e:
            return error_response(req.urls, missing_key_error(str(e)), self.name)
        try:
            data = await api.contents(
                urls=req.urls,
                objective=req.objective,
                mode=req.mode,
                max_age_seconds=req.max_age_seconds,
            )
        except httpx.HTTPError as e:
            return error_response(req.urls, error_from_httpx(e), self.name)

        by_url: Dict[str, FetchResult] = {}
        for item in data.get("results", []):
            url = item.get("id") or item.get("url", "")
            if not (
                (item.get("text") or "").strip()
                or item.get("highlights")
                or item.get("summary")
            ):
                by_url[url] = FetchResult(url=url, error=empty_content_error())
                continue
            by_url[url] = FetchResult(
                url=url,
                final_url=item.get("url"),
                title=item.get("title"),
                markdown=item.get("text"),
                excerpts=tuple(item.get("highlights") or []),
                summary=item.get("summary"),
                published_date=item.get("publishedDate"),
                author=item.get("author"),
            )
        for status in data.get("statuses", []):
            url = status.get("id", "")
            if status.get("status") == "error" and url not in by_url:
                tag = (status.get("error") or {}).get("tag", "")
                etype = _CONTENTS_ERROR_TAGS.get(tag, WebErrorType.PROVIDER_ERROR)
                by_url[url] = FetchResult(
                    url=url,
                    error=WebError(
                        type=etype,
                        message=f"Exa contents error: {tag or 'unknown'}",
                        http_status=(status.get("error") or {}).get("httpStatusCode"),
                        native_kind=tag.lower() or None,
                    ),
                )

        return assemble_results(req.urls, by_url, self.name)


# --- search -------------------------------------------------------------------

# Highlight characters per result. Exa pools the budget over the result set
# (maxCharacters x numResults, measured live), so ten results stay under ~12k
# characters; its unbounded default ran 7-11k on the probe battery.
_HIGHLIGHT_CHARS = 1200

# Every result past ten is billed on top of the request, which the
# manifest's flat price per search does not cover.
_MAX_RESULTS = 10


def _iso_bound(day: str, end: bool = False) -> str:
    return f"{day}T23:59:59.999Z" if end else f"{day}T00:00:00.000Z"


def _objective(req: SearchRequest) -> Optional[str]:
    """Ranking guidance for what Exa has no filter for, in its ``objective``.

    ``userLocation`` alone barely moved results in live probes (GB and IN
    queries still ranked US pages first); naming the country here ranked that
    country's pages first, at no extra cost. Language is steered the same way,
    which ranks pages in it first but does not exclude the rest.
    """
    parts = []
    if req.country:
        parts.append(f"Rank first results from or about the country with ISO 3166 code {req.country}.")
    if req.language:
        parts.append(f"Rank first pages written in the language with ISO 639-1 code {req.language}.")
    return " ".join(parts) or None


class ExaSearchAdapter:
    name = "exa"
    # Language is steered (see _objective) but not filtered, so it stays
    # reported as not applied.
    supports = frozenset({
        "topic", "time_range", "start_date", "end_date",
        "include_domains", "exclude_domains", "country",
    })
    finest_window = "h"
    date_zone = timezone.utc

    async def search(self, req: SearchRequest, native_params: Dict[str, Any]) -> SearchResponse:
        search_type = native_params.get("search_type", "auto")
        payload: Dict[str, Any] = {
            "query": req.query,
            "type": search_type,
            "numResults": min(req.max_results, _MAX_RESULTS),
            "contents": {"highlights": {"maxCharacters": _HIGHLIGHT_CHARS}},
        }
        if req.topic == "news":
            payload["category"] = "news"
        # The service has already cleared time_range when a date is set.
        start = _iso_bound(req.start_date) if req.start_date else time_range_to_start_date(
            req.time_range, fmt="%Y-%m-%dT%H:%M:%S.000Z"
        )
        if start:
            payload["startPublishedDate"] = start
        if req.end_date:
            payload["endPublishedDate"] = _iso_bound(req.end_date, end=True)
        if req.include_domains:
            payload["includeDomains"] = list(req.include_domains)
        if req.exclude_domains:
            payload["excludeDomains"] = list(req.exclude_domains)
        if req.country:
            payload["userLocation"] = req.country
        objective = _objective(req)
        if objective:
            payload["objective"] = objective

        data = await search_json(
            "POST", f"{_BASE_URL}/search", provider="Exa", timeout=_TIMEOUT, json_body=payload,
            headers={"x-api-key": provider_key(self.name)},
        )
        results = tuple(
            SearchResult(
                title=item.get("title") or "",
                url=item.get("url") or "",
                excerpts=texts(item.get("highlights")),
                published_date=iso_date(item.get("publishedDate")),
                author=item.get("author") or None,
                favicon=item.get("favicon"),
            )
            for item in result_list(data, "results", provider="Exa")
        )
        return SearchResponse(
            results=results,
            provider=self.name,
            search_type=data.get("resolvedSearchType") or search_type,
            ui={"cost_dollars": data.get("costDollars"), "request_id": data.get("requestId")},
        )


search_adapter = ExaSearchAdapter()
