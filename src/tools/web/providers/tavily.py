"""Tavily provider: web search (/search), fetch (/extract, batch ≤ 20) and
deep research (/research, async poll).

API docs: https://docs.tavily.com — auth via ``Authorization: Bearer``
(TAVILY_API_KEY). Search bills per request by depth: ultra-fast, fast and
basic one credit, advanced two. Fetch returns raw page markdown only (no
objective support, so extraction happens through the llm policy).
"""

import logging
import os
import time
from typing import Any, Dict, Tuple

import httpx

from src.tools.web.providers._shared import (
    assemble_results,
    clip_error,
    empty_content_error,
    error_from_httpx,
    error_response,
    is_empty_markdown,
    iso_date,
    missing_key_error,
    poll_until_terminal,
    provider_key,
    report_or_empty,
    request_json,
    result_list,
    search_json,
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

logger = logging.getLogger(__name__)

_BASE_URL = "https://api.tavily.com"
_TIMEOUT = 60.0


class TavilyFetchAdapter:
    """FetchAdapter over Tavily POST /extract."""

    name = "tavily"

    async def fetch(self, req: FetchRequest, native_params: Dict[str, Any]) -> FetchResponse:
        api_key = os.getenv("TAVILY_API_KEY")
        if not api_key:
            err = missing_key_error("TAVILY_API_KEY not found in environment variables")
            return error_response(req.urls, err, self.name)

        payload = {
            "urls": req.urls,
            "extract_depth": native_params.get("extract_depth", "basic"),
            "format": "markdown",
        }
        try:
            data = await request_json(
                "POST",
                f"{_BASE_URL}/extract",
                provider="Tavily",
                headers={
                    "Authorization": f"Bearer {api_key}",
                    "Content-Type": "application/json",
                },
                json_body=payload,
                timeout=_TIMEOUT,
            )
        except httpx.HTTPError as e:
            return error_response(req.urls, error_from_httpx(e), self.name)

        by_url: Dict[str, FetchResult] = {}
        for item in data.get("results", []):
            url = item.get("url", "")
            markdown = item.get("raw_content") or ""
            if is_empty_markdown(markdown):
                by_url[url] = FetchResult(url=url, error=empty_content_error())
            else:
                by_url[url] = FetchResult(url=url, markdown=markdown)
        for failed in data.get("failed_results", []):
            url = failed.get("url", "")
            if url not in by_url:
                by_url[url] = FetchResult(
                    url=url,
                    error=WebError(
                        type=WebErrorType.PROVIDER_ERROR,
                        message=clip_error(str(failed.get("error") or "extract failed")),
                    ),
                )

        return assemble_results(req.urls, by_url, self.name)


class TavilyResearchAdapter:
    """ResearchAdapter over Tavily POST /research (async; model from
    native_params). Polls GET /research/{request_id} until terminal."""

    name = "tavily"

    async def research(
        self, req: ResearchRequest, native_params: Dict[str, Any]
    ) -> ResearchResult:
        api_key = os.getenv("TAVILY_API_KEY")
        if not api_key:
            raise WebToolError(
                missing_key_error("TAVILY_API_KEY not found in environment variables")
            )
        headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        }
        payload: Dict[str, Any] = {
            "input": req.query,
            "model": native_params.get("model", "mini"),
        }
        if req.output_schema:
            payload["output_schema"] = req.output_schema

        start_time = time.time()
        try:
            data = await request_json(
                "POST",
                f"{_BASE_URL}/research",
                provider="Tavily",
                headers=headers,
                json_body=payload,
                timeout=_TIMEOUT,
            )
            request_id = data.get("request_id")
            if not request_id:
                raise WebToolError(
                    WebError(
                        type=WebErrorType.PROVIDER_ERROR,
                        message=f"Tavily research returned no request_id: "
                        f"{clip_error(str(data))}",
                    )
                )

            async def refresh() -> Tuple[str, Dict[str, Any]]:
                poll = await request_json(
                    "GET",
                    f"{_BASE_URL}/research/{request_id}",
                    provider="Tavily",
                    headers=headers,
                    timeout=_TIMEOUT,
                )
                return poll.get("status", ""), poll

            status, data = await poll_until_terminal(
                refresh,
                status=data.get("status", "pending"),
                data=data,
                max_wait_seconds=req.max_wait_seconds,
                poll_interval=req.poll_interval,
                provider=f"Tavily research {request_id}",
            )
        except httpx.HTTPError as e:
            raise WebToolError(error_from_httpx(e))
        response_time = time.time() - start_time

        if status != "completed":
            raise WebToolError(
                WebError(
                    type=WebErrorType.PROVIDER_ERROR,
                    message=f"Tavily research {request_id} ended '{status}': "
                    f"{clip_error(str(data.get('error') or ''))}",
                )
            )

        content = data.get("output") or data.get("content") or data.get("answer")
        report = report_or_empty(content, "Tavily")

        citations = [
            ResearchCitation(
                url=src.get("url", ""),
                title=src.get("title"),
            )
            for src in data.get("sources") or data.get("citations") or []
            if isinstance(src, dict) and src.get("url")
        ]

        return ResearchResult(
            provider=self.name,
            report=report,
            citations=citations,
            request_id=request_id,
            model=data.get("model") or payload["model"],
            response_time=round(response_time, 2),
            usage=data.get("usage"),
        )


# --- search -------------------------------------------------------------------

# The API's cap.
_MAX_RESULTS = 20

# Extract chunks per page, for about 1k chars a result (ten near 10k in a
# live probe). Basic and fast chunks run ~500 chars and keep the default
# three; advanced's run ~800, so two. Ultra-fast returns one summary a page
# and takes no chunk count.
_CHUNKS_PER_SOURCE = {"basic": 3, "fast": 3, "advanced": 2}

# The depths that take ``country``; fast and ultra-fast refuse it with a 400.
_COUNTRY_DEPTHS = frozenset({"basic", "advanced"})

# Tavily windows are a day or longer: the search service asks for the last
# day instead of the last hour.
_TIME_RANGE = {"d": "day", "w": "week", "m": "month", "y": "year"}

# ISO 3166-1 alpha-2 -> the country names the API accepts (its documented
# enum; a code outside it is refused with a 400, so it is reported ignored).
_COUNTRY_NAMES = {
    "AF": "afghanistan", "AL": "albania", "DZ": "algeria", "AD": "andorra",
    "AO": "angola", "AR": "argentina", "AM": "armenia", "AU": "australia",
    "AT": "austria", "AZ": "azerbaijan", "BS": "bahamas", "BH": "bahrain",
    "BD": "bangladesh", "BB": "barbados", "BY": "belarus", "BE": "belgium",
    "BZ": "belize", "BJ": "benin", "BT": "bhutan", "BO": "bolivia",
    "BA": "bosnia and herzegovina", "BW": "botswana", "BR": "brazil",
    "BN": "brunei", "BG": "bulgaria", "BF": "burkina faso", "BI": "burundi",
    "KH": "cambodia", "CM": "cameroon", "CA": "canada", "CV": "cape verde",
    "CF": "central african republic", "TD": "chad", "CL": "chile", "CN": "china",
    "CO": "colombia", "KM": "comoros", "CG": "congo", "CR": "costa rica",
    "HR": "croatia", "CU": "cuba", "CY": "cyprus", "CZ": "czech republic",
    "DK": "denmark", "DJ": "djibouti", "DO": "dominican republic", "EC": "ecuador",
    "EG": "egypt", "SV": "el salvador", "GQ": "equatorial guinea", "ER": "eritrea",
    "EE": "estonia", "ET": "ethiopia", "FJ": "fiji", "FI": "finland", "FR": "france",
    "GA": "gabon", "GM": "gambia", "GE": "georgia", "DE": "germany", "GH": "ghana",
    "GR": "greece", "GT": "guatemala", "GN": "guinea", "HT": "haiti", "HN": "honduras",
    "HU": "hungary", "IS": "iceland", "IN": "india", "ID": "indonesia", "IR": "iran",
    "IQ": "iraq", "IE": "ireland", "IL": "israel", "IT": "italy", "JM": "jamaica",
    "JP": "japan", "JO": "jordan", "KZ": "kazakhstan", "KE": "kenya", "KW": "kuwait",
    "KG": "kyrgyzstan", "LV": "latvia", "LB": "lebanon", "LS": "lesotho",
    "LR": "liberia", "LY": "libya", "LI": "liechtenstein", "LT": "lithuania",
    "LU": "luxembourg", "MG": "madagascar", "MW": "malawi", "MY": "malaysia",
    "MV": "maldives", "ML": "mali", "MT": "malta", "MR": "mauritania",
    "MU": "mauritius", "MX": "mexico", "MD": "moldova", "MC": "monaco",
    "MN": "mongolia", "ME": "montenegro", "MA": "morocco", "MZ": "mozambique",
    "MM": "myanmar", "NA": "namibia", "NP": "nepal", "NL": "netherlands",
    "NZ": "new zealand", "NI": "nicaragua", "NE": "niger", "NG": "nigeria",
    "KP": "north korea", "MK": "north macedonia", "NO": "norway", "OM": "oman",
    "PK": "pakistan", "PA": "panama", "PG": "papua new guinea", "PY": "paraguay",
    "PE": "peru", "PH": "philippines", "PL": "poland", "PT": "portugal",
    "QA": "qatar", "RO": "romania", "RU": "russia", "RW": "rwanda",
    "SA": "saudi arabia", "SN": "senegal", "RS": "serbia", "SG": "singapore",
    "SK": "slovakia", "SI": "slovenia", "SO": "somalia", "ZA": "south africa",
    "KR": "south korea", "SS": "south sudan", "ES": "spain", "LK": "sri lanka",
    "SD": "sudan", "SE": "sweden", "CH": "switzerland", "SY": "syria",
    "TW": "taiwan", "TJ": "tajikistan", "TZ": "tanzania", "TH": "thailand",
    "TG": "togo", "TT": "trinidad and tobago", "TN": "tunisia", "TR": "turkey",
    "TM": "turkmenistan", "UG": "uganda", "UA": "ukraine",
    "AE": "united arab emirates", "GB": "united kingdom", "US": "united states",
    "UY": "uruguay", "UZ": "uzbekistan", "VE": "venezuela", "VN": "vietnam",
    "YE": "yemen", "ZM": "zambia", "ZW": "zimbabwe",
}


class TavilySearchAdapter:
    name = "tavily"
    supports = frozenset({
        "topic", "time_range", "start_date", "end_date",
        "include_domains", "exclude_domains", "country", "language",
    })
    finest_window = "d"
    date_zone = None

    async def search(self, req: SearchRequest, native_params: Dict[str, Any]) -> SearchResponse:
        depth = native_params.get("search_depth", "basic")
        ignored = []
        payload: Dict[str, Any] = {
            "query": req.query,
            "search_depth": depth,
            "topic": req.topic,
            "max_results": min(req.max_results, _MAX_RESULTS),
            # Off by default on general search, so the agent never saw a date.
            "include_published_date": True,
            "include_favicon": True,
        }
        if depth in _CHUNKS_PER_SOURCE:
            payload["chunks_per_source"] = _CHUNKS_PER_SOURCE[depth]
        # The service has already cleared time_range when a date is set.
        if req.time_range:
            payload["time_range"] = _TIME_RANGE[req.time_range]
        if req.start_date:
            payload["start_date"] = req.start_date
        if req.end_date:
            payload["end_date"] = req.end_date
        if req.time_range or req.start_date or req.end_date:
            # Undated pages pass a date window by default; drop them.
            payload["filter_by_published_date"] = True
        if req.include_domains:
            payload["include_domains"] = list(req.include_domains)
        if req.exclude_domains:
            payload["exclude_domains"] = list(req.exclude_domains)
        if req.country:
            name = _COUNTRY_NAMES.get(req.country)
            # Country boosts general search only, at the slower depths.
            if name and req.topic == "general" and depth in _COUNTRY_DEPTHS:
                payload["country"] = name
            else:
                ignored.append("country")
        if req.language:
            payload["language"] = req.language
            payload["filter_by_language"] = True

        data = await search_json(
            "POST", f"{_BASE_URL}/search", provider="Tavily", timeout=_TIMEOUT,
            json_body=payload,
            headers={"Authorization": f"Bearer {provider_key(self.name)}"},
        )
        results = tuple(
            SearchResult(
                title=item.get("title") or "",
                url=item.get("url") or "",
                content=item.get("content") or "",
                published_date=iso_date(item.get("published_date")),
                favicon=item.get("favicon"),
            )
            for item in result_list(data, "results", provider="Tavily")
        )
        return SearchResponse(
            results=results,
            provider=self.name,
            search_type=depth,
            ignored=tuple(ignored),
            ui={"request_id": data.get("request_id")},
        )


search_adapter = TavilySearchAdapter()
