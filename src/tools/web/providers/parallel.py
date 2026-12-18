"""Parallel provider: objective-guided web search (/v1/search), batch
extract (/v1/extract), and deep research via the Task API (/v1/tasks/runs).

API docs: https://docs.parallel.ai — auth via ``x-api-key`` (PARALLEL_API_KEY).
Search/extract return relevance-ranked markdown excerpts per URL. Search bills
per request by mode (turbo/fast $1, basic/advanced $5 per 1k, ten results
included); excerpt length does not change the price.
"""

import os
import re
import time
from typing import Any, Dict, List, Optional, Tuple

import httpx

from src.tools.web.providers._shared import (
    assemble_results,
    clip_error,
    empty_content_error,
    error_from_httpx,
    error_response,
    iso_date,
    missing_key_error,
    poll_until_terminal,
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

_BASE_URL = "https://api.parallel.ai"
_TIMEOUT = 60.0

# /v1/extract errors[].error_type → normalized taxonomy. HTTP-status-bearing
# errors are refined by _refine_extract_error below.
_EXTRACT_ERROR_TYPES = {
    "fetch_error": WebErrorType.PROVIDER_ERROR,
    "timeout": WebErrorType.TIMEOUT,
    "unsupported_url": WebErrorType.UNSUPPORTED_URL,
}


def _refine_extract_error(error_type: str, http_status: Optional[int]) -> WebErrorType:
    if http_status == 404:
        return WebErrorType.NOT_FOUND
    if http_status in (401, 402, 403):
        return WebErrorType.PAYWALL
    if http_status == 429:
        return WebErrorType.RATE_LIMITED
    return _EXTRACT_ERROR_TYPES.get(error_type, WebErrorType.PROVIDER_ERROR)


class ParallelAPI:
    """Raw-httpx Parallel client. Key is read lazily so a missing
    PARALLEL_API_KEY surfaces as a per-call error, not a build crash."""

    def __init__(self, api_key: Optional[str] = None):
        self.api_key = api_key or os.getenv("PARALLEL_API_KEY")
        if not self.api_key:
            raise ValueError("PARALLEL_API_KEY not found in environment variables")
        self.headers = {"x-api-key": self.api_key, "Content-Type": "application/json"}

    async def _post(self, path: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        return await request_json(
            "POST", f"{_BASE_URL}{path}", provider="Parallel",
            headers=self.headers, json_body=payload, timeout=_TIMEOUT,
        )

    async def extract(
        self,
        urls: List[str],
        objective: Optional[str] = None,
        mode: str = "excerpts",
        max_age_seconds: Optional[int] = None,
    ) -> Dict[str, Any]:
        """POST /v1/extract — batch ≤ 20 URLs, per-URL errors[]."""
        advanced: Dict[str, Any] = {}
        if mode in ("full", "both"):
            advanced["full_content"] = True
        # Parallel's fetch_policy floor is 600s; 0 means "force fresh" which
        # maps to the minimum allowed cache age.
        if max_age_seconds is not None and max_age_seconds >= 0:
            advanced["fetch_policy"] = {"max_age_seconds": max(max_age_seconds, 600)}
        payload: Dict[str, Any] = {"urls": urls}
        if objective:
            payload["objective"] = objective
        if advanced:
            payload["advanced_settings"] = advanced
        return await self._post("/v1/extract", payload)

    async def _get(self, path: str) -> Dict[str, Any]:
        return await request_json(
            "GET", f"{_BASE_URL}{path}", provider="Parallel",
            headers=self.headers, timeout=_TIMEOUT,
        )

    async def create_task_run(
        self,
        input_text: str,
        processor: str,
        output_schema: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """POST /v1/tasks/runs — start an async research run, returns run_id.

        Without a caller schema the task_spec requests plain text so
        ``output.content`` comes back as a markdown string, not an
        auto-wrapped JSON object.
        """
        if output_schema:
            spec: Dict[str, Any] = {"type": "json", "json_schema": output_schema}
        else:
            spec = {
                "type": "text",
                "description": "Comprehensive markdown report answering the "
                "input, with specific figures, dates, and sources.",
            }
        payload: Dict[str, Any] = {
            "input": input_text,
            "processor": processor,
            "task_spec": {"output_schema": spec},
        }
        return await self._post("/v1/tasks/runs", payload)

    async def get_task_run(self, run_id: str) -> Dict[str, Any]:
        """GET /v1/tasks/runs/{id} — run status."""
        return await self._get(f"/v1/tasks/runs/{run_id}")

    async def get_task_result(self, run_id: str) -> Dict[str, Any]:
        """GET /v1/tasks/runs/{id}/result — output + basis for a completed run."""
        return await self._get(f"/v1/tasks/runs/{run_id}/result")


class ParallelResearchAdapter:
    """ResearchAdapter over the Parallel Task API (async; processor from
    native_params). Polls the run until terminal, then reads /result."""

    name = "parallel"

    async def research(
        self, req: ResearchRequest, native_params: Dict[str, Any]
    ) -> ResearchResult:
        try:
            api = ParallelAPI()
        except ValueError as e:
            raise WebToolError(missing_key_error(str(e)))

        processor = native_params.get("processor", "base")
        start_time = time.time()
        try:
            run = await api.create_task_run(
                input_text=req.query,
                processor=processor,
                output_schema=req.output_schema,
            )
            run_id = run.get("run_id")
            if not run_id:
                raise WebToolError(
                    WebError(
                        type=WebErrorType.PROVIDER_ERROR,
                        message=f"Parallel task run returned no run_id: {clip_error(str(run))}",
                    )
                )

            async def refresh() -> Tuple[str, Dict[str, Any]]:
                r = await api.get_task_run(run_id)
                return r.get("status", ""), r

            status, run = await poll_until_terminal(
                refresh,
                status=run.get("status", "queued"),
                data=run,
                max_wait_seconds=req.max_wait_seconds,
                poll_interval=req.poll_interval,
                provider=f"Parallel task run {run_id}",
            )

            if status != "completed":
                raise WebToolError(
                    WebError(
                        type=WebErrorType.PROVIDER_ERROR,
                        message=f"Parallel task run {run_id} ended '{status}': "
                        f"{clip_error(str(run.get('error') or ''))}",
                    )
                )
            data = await api.get_task_result(run_id)
        except httpx.HTTPError as e:
            raise WebToolError(error_from_httpx(e))
        response_time = time.time() - start_time

        output = data.get("output") or {}
        content = output.get("content")
        # Auto-generated task specs wrap text in {"output": "..."}; unwrap.
        if isinstance(content, dict) and len(content) == 1 and isinstance(content.get("output"), str):
            content = content["output"]
        report = report_or_empty(content, "Parallel")

        # basis[] carries per-field citations with excerpts and confidence.
        citations = []
        for basis_item in output.get("basis") or []:
            confidence = basis_item.get("confidence")
            for cite in basis_item.get("citations") or []:
                if cite.get("url"):
                    citations.append(
                        ResearchCitation(
                            url=cite["url"],
                            title=cite.get("title"),
                            excerpts=tuple(cite.get("excerpts") or []),
                            confidence=confidence,
                        )
                    )

        run_info = data.get("run") or run
        return ResearchResult(
            provider=self.name,
            report=report,
            citations=citations,
            request_id=run_info.get("run_id"),
            model=run_info.get("processor") or processor,
            response_time=round(response_time, 2),
            usage={"processor": run_info.get("processor") or processor},
        )


class ParallelFetchAdapter:
    """FetchAdapter over Parallel /v1/extract (batch ≤ 20)."""

    name = "parallel"

    async def fetch(self, req: FetchRequest, native_params: Dict[str, Any]) -> FetchResponse:
        try:
            api = ParallelAPI()
        except ValueError as e:
            return error_response(req.urls, missing_key_error(str(e)), self.name)
        try:
            data = await api.extract(
                urls=req.urls,
                objective=req.objective,
                mode=req.mode,
                max_age_seconds=req.max_age_seconds,
            )
        except httpx.HTTPError as e:
            return error_response(req.urls, error_from_httpx(e), self.name)

        by_url: Dict[str, FetchResult] = {}
        for item in data.get("results", []):
            url = item.get("url", "")
            if not ((item.get("full_content") or "").strip() or item.get("excerpts")):
                by_url[url] = FetchResult(url=url, error=empty_content_error())
                continue
            by_url[url] = FetchResult(
                url=url,
                title=item.get("title"),
                markdown=item.get("full_content"),
                excerpts=tuple(item.get("excerpts") or []),
                published_date=item.get("publish_date"),
            )
        for err_item in data.get("errors", []):
            url = err_item.get("url", "")
            if url not in by_url:
                error_type = err_item.get("error_type", "")
                http_status = err_item.get("http_status_code")
                by_url[url] = FetchResult(
                    url=url,
                    error=WebError(
                        type=_refine_extract_error(error_type, http_status),
                        message=f"Parallel extract error: {error_type or 'unknown'}",
                        http_status=http_status,
                    ),
                )

        return assemble_results(req.urls, by_url, self.name)


# --- search -------------------------------------------------------------------

# Excerpt characters per requested result, sent as ``max_chars_total``: ten
# results stay near 12k characters, the budget the other engines are held to.
_CHARS_PER_RESULT = 1200

# Each result past ten is billed on top of the request, which the manifest's
# flat price per search does not cover.
_MAX_RESULTS = 10

# advanced_settings.location takes only these (docs, Advanced Search
# Settings); any other code is dropped with a warning.
_LOCATIONS = frozenset({
    "AR", "AU", "AT", "BE", "BR", "CA", "CL", "CN", "DK", "FI", "FR", "DE", "GR",
    "HK", "IN", "ID", "IT", "JP", "MY", "MX", "NL", "NZ", "NO", "PH", "PL", "PT",
    "RU", "SA", "ZA", "KR", "ES", "SE", "CH", "TW", "TR", "GB", "US",
})

# turbo serves English and Japanese queries only, and no path-prefix domain
# filters; fast, at the same price, serves the rest.
_TURBO_LANGUAGES = frozenset({"en", "ja"})
_KANA = re.compile(r"[\u3040-\u30ff]")
_HAN = re.compile(r"[\u3400-\u9fff]")
# Latin, CJK punctuation and full-width forms, kana and Han: what an English
# or Japanese query is written in.
_TURBO_SCRIPT = re.compile(r"[\u0000-\u024f\u2000-\u206f\u3000-\u30ff\u3400-\u9fff\uff00-\uffef]")


def _turbo_serves(req: SearchRequest) -> bool:
    if req.language and req.language not in _TURBO_LANGUAGES:
        return False
    if any("/" in d for d in (*req.include_domains, *req.exclude_domains)):
        return False
    if not all(_TURBO_SCRIPT.match(c) for c in req.query):
        return False
    # Han with no kana may be Chinese unless the request says Japanese; fast
    # costs the same, so the doubt goes its way.
    return req.language == "ja" or not _HAN.search(req.query) or bool(_KANA.search(req.query))


def _objective(req: SearchRequest) -> Optional[str]:
    """The query as Parallel's ``objective`` with the asks it has no filter
    for, which it reads as ranking guidance; None when there are none, since
    the docs say not to send the query as both objective and only query."""
    parts = []
    if req.topic == "news":
        parts.append("Prefer news coverage.")
    if req.end_date:
        parts.append(f"Only pages published on or before {req.end_date}.")
    if req.country and req.country not in _LOCATIONS:
        parts.append(f"Prefer results from or about the country with ISO 3166 code {req.country}.")
    if req.language:
        parts.append(f"Prefer pages written in the language with ISO 639-1 code {req.language}.")
    return " ".join([req.query, *parts]) if parts else None


class ParallelSearchAdapter:
    name = "parallel"
    # No news vertical and no language filter; both are steered in the
    # objective. The API has no upper date bound: it is steered there too,
    # and the search service drops results dated past it.
    supports = frozenset({
        "time_range", "start_date", "end_date",
        "include_domains", "exclude_domains", "country",
    })
    finest_window = "d"
    date_zone = None

    async def search(self, req: SearchRequest, native_params: Dict[str, Any]) -> SearchResponse:
        mode = native_params.get("mode", "fast")
        if mode == "turbo" and not _turbo_serves(req):
            mode = "fast"
        max_results = min(req.max_results, _MAX_RESULTS)
        advanced: Dict[str, Any] = {"max_results": max_results}
        source_policy: Dict[str, Any] = {}
        if req.include_domains:
            source_policy["include_domains"] = list(req.include_domains)
        if req.exclude_domains:
            source_policy["exclude_domains"] = list(req.exclude_domains)
        # The service has already cleared time_range when a date is set.
        after = req.start_date or time_range_to_start_date(req.time_range, fmt="%Y-%m-%d")
        if after:
            source_policy["after_date"] = after
        if source_policy:
            advanced["source_policy"] = source_policy
        if req.country in _LOCATIONS:
            advanced["location"] = req.country.lower()
        payload: Dict[str, Any] = {
            "search_queries": [req.query],
            "mode": mode,
            "max_chars_total": _CHARS_PER_RESULT * max_results,
            "advanced_settings": advanced,
        }
        objective = _objective(req)
        if objective:
            payload["objective"] = objective

        data = await search_json(
            "POST", f"{_BASE_URL}/v1/search", provider="Parallel", timeout=_TIMEOUT,
            json_body=payload, headers={"x-api-key": provider_key(self.name)},
        )
        results = tuple(
            SearchResult(
                title=item.get("title") or "",
                url=item.get("url") or "",
                excerpts=texts(item.get("excerpts")),
                published_date=iso_date(item.get("publish_date")),
            )
            for item in result_list(data, "results", provider="Parallel")
        )
        warnings = [w.get("message") or "" for w in data.get("warnings") or []]
        country_dropped = req.country and (
            req.country not in _LOCATIONS or any("location" in w.lower() for w in warnings)
        )
        return SearchResponse(
            results=results,
            provider=self.name,
            search_type=mode,
            ignored=("country",) if country_dropped else (),
            ui={
                "usage": data.get("usage"),
                "search_id": data.get("search_id"),
                **({"warnings": warnings} if warnings else {}),
            },
        )


search_adapter = ParallelSearchAdapter()
