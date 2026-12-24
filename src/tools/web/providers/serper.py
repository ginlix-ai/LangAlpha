"""Serper provider: Google Search results via serper.dev.

API docs: https://serper.dev — auth via ``X-API-KEY`` (SERPER_API_KEY). One
credit a request on /search and /news alike, ten results a page (a larger
``num`` still returns ten).

Google's snippets are ~150 chars a result and /news returns none, so this is
the lightest engine on context. It takes no language filter: ``hl`` is the
interface language (it reorders nothing in a live probe and localizes the
dates), and ``lr`` is ignored.
"""

import re
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

from src.tools.web.providers._shared import (
    now_in,
    on_sites,
    provider_key,
    result_list,
    search_json,
    site_operators,
)
from src.tools.web.types import (
    SearchRequest,
    SearchResponse,
    SearchResult,
    WebErrorType,
    WebToolError,
)

_BASE_URL = "https://google.serper.dev"
_TIMEOUT = 30.0
_MAX_RESULTS = 10

_QDR = {"h": "qdr:h", "d": "qdr:d", "w": "qdr:w", "m": "qdr:m", "y": "qdr:y"}

# Google's relative dates, as "<n> <unit> ago". Minutes and hours are kept to
# the minute, days to the day; weeks and longer are rounded by Google ("1 week
# ago" is 7-13 days), so those stay as Google wrote them.
_RELATIVE = re.compile(r"^(\d+)\s+(minute|min|hour|day)s?\s+ago$", re.IGNORECASE)
_ABSOLUTE_FORMATS = ("%b %d, %Y", "%d %b %Y", "%B %d, %Y", "%d %B %Y", "%Y/%m/%d")


def _favicon_url(url: str) -> str:
    """Google's favicon service URL for a page's domain."""
    domain = (urlparse(url).hostname or "").removeprefix("www.")
    return f"https://www.google.com/s2/favicons?domain={domain}&sz=32" if domain else ""


def _date(value: Any, now: Optional[datetime] = None) -> Optional[str]:
    """Google's date string as an ISO timestamp for minutes and hours ago,
    YYYY-MM-DD where it is exact to the day; a coarser relative date ("2
    weeks ago") is kept as Google wrote it."""
    if not value or not isinstance(value, str):
        return None
    text = value.strip()
    for fmt in _ABSOLUTE_FORMATS:
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            continue
    match = _RELATIVE.match(text)
    if not match:
        return text
    n, unit = int(match.group(1)), match.group(2).lower()
    moment = now or now_in(timezone.utc)
    if unit == "day":
        return (moment - timedelta(days=n)).date().isoformat()
    delta = timedelta(hours=n) if unit == "hour" else timedelta(minutes=n)
    return (moment - delta).replace(second=0, microsecond=0).isoformat()


def _google_date(iso: str) -> str:
    """YYYY-MM-DD -> M/D/YYYY, the form Google's custom date range reads."""
    d = date.fromisoformat(iso)
    return f"{d.month}/{d.day}/{d.year}"


def _tbs(req: SearchRequest) -> Optional[str]:
    if req.start_date or req.end_date:
        parts = ["cdr:1"]
        if req.start_date:
            parts.append(f"cd_min:{_google_date(req.start_date)}")
        if req.end_date:
            parts.append(f"cd_max:{_google_date(req.end_date)}")
        return ",".join(parts)
    return _QDR.get(req.time_range) if req.time_range else None


def _redirect(url: str) -> bool:
    """Google's opaque redirect links (``google.com/url``, ``/goto``), which
    Google substitutes for some results under ``site:``: they name no page."""
    parsed = urlparse(url)
    host = parsed.hostname or ""
    return (host == "google.com" or host.endswith(".google.com")) and parsed.path in ("/url", "/goto")


def _kept(url: Any, req: SearchRequest) -> bool:
    """Whether an answer-box, knowledge-graph or top-story item passes the
    request's site filters. Under a filter, one naming no page cannot be
    checked and is dropped."""
    if not (req.include_domains or req.exclude_domains):
        return True
    return bool(url) and on_sites(url, req)


def _on_site_kg(kg: Dict[str, Any], req: SearchRequest) -> Dict[str, Any]:
    """The knowledge graph with each part whose source fails the site
    filters taken out: the entity's site, and the description with the page
    it was taken from. Empty when neither source remains under a filter."""
    kept = dict(kg)
    if not _kept(kg.get("website"), req):
        kept.pop("website", None)
    if not _kept(kg.get("descriptionLink"), req):
        kept.pop("description", None)
        kept.pop("descriptionLink", None)
    if (req.include_domains or req.exclude_domains) and not (
        kept.get("website") or kept.get("descriptionLink")
    ):
        return {}
    return kept


def _knowledge_graph(kg: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    website = kg.get("website")
    item = {
        "type": "knowledge_graph",
        "title": kg.get("title"),
        "entity_type": kg.get("type"),
        # The entity's site, else its description's source: what the search
        # service checks site filters against.
        "url": website or kg.get("descriptionLink"),
        "description": kg.get("description"),
        "description_link": kg.get("descriptionLink") if website else None,
        "attributes": kg.get("attributes"),
    }
    item = {k: v for k, v in item.items() if v}
    # A bare title ("Apple") tells the model nothing the query did not.
    return item if len(item) > 2 else None


class SerperSearchAdapter:
    name = "serper"
    supports = frozenset({
        "topic", "time_range", "start_date", "end_date",
        "include_domains", "exclude_domains", "country",
    })
    finest_window = "h"
    date_zone = None

    async def search(self, req: SearchRequest, native_params: Dict[str, Any]) -> SearchResponse:
        # /news turns any site: operator into a page of Google redirect links
        # with no dates, so a news search kept to named sites goes to /search
        # (the sites are the news sources asked for); excluded sites are
        # dropped from /news results by the search service instead.
        news = req.topic == "news" and not req.include_domains
        ignored = ("topic",) if req.topic == "news" and not news else ()
        operators = site_operators(req.include_domains, () if news else req.exclude_domains)
        payload: Dict[str, Any] = {
            "q": f"{req.query} {operators}" if operators else req.query,
            "num": min(req.max_results, _MAX_RESULTS),
            # English keeps Google's dates in a form _date reads.
            "hl": "en",
        }
        tbs = _tbs(req)
        if tbs:
            payload["tbs"] = tbs
        if req.country:
            payload["gl"] = req.country.lower()

        try:
            data = await search_json(
                "POST", f"{_BASE_URL}/{'news' if news else 'search'}", provider="Serper",
                timeout=_TIMEOUT, json_body=payload,
                headers={"X-API-KEY": provider_key(self.name)},
            )
        except WebToolError as e:
            # Serper answers an exhausted balance with 400 "Not enough credits".
            error = e.error
            if error.http_status == 400 and "credit" in error.message.lower():
                raise WebToolError(replace(
                    error, type=WebErrorType.BUDGET_EXCEEDED, provider_fault=True,
                )) from e
            raise

        results: List[SearchResult] = []

        def add(item: Dict[str, Any], result_type: str) -> None:
            url = item.get("link") or ""
            if _redirect(url):
                return
            results.append(
                SearchResult(
                    title=item.get("title") or "",
                    url=url,
                    content=item.get("snippet") or "",
                    published_date=_date(item.get("date")),
                    source=item.get("source") or None,
                    favicon=_favicon_url(url),
                    result_type=result_type,
                )
            )

        if news:
            for item in result_list(data, "news", provider="Serper"):
                add(item, "news")
            return SearchResponse(
                results=tuple(results), provider=self.name, search_type="news", ignored=ignored,
            )

        for item in result_list(data, "organic", provider="Serper"):
            add(item, "page")
        top_stories = data.get("topStories") or []
        for item in top_stories:
            add(item, "news")

        extras: List[Dict[str, Any]] = []
        # Google's answer box and knowledge graph describe today, so a search
        # bounded by dates (often in the past) leaves them out.
        dated = bool(req.start_date or req.end_date)
        kg = {} if dated else _on_site_kg(data.get("knowledgeGraph") or {}, req)
        kg_item = _knowledge_graph(kg) if kg else None
        if kg_item:
            extras.append(kg_item)
        for paa in data.get("peopleAlsoAsk") or []:
            if paa.get("question") and paa.get("link") and not _redirect(paa["link"]):
                extras.append({
                    "type": "people_also_ask",
                    "question": paa["question"],
                    "snippet": paa.get("snippet") or "",
                    "url": paa.get("link") or "",
                })
        related = [rs.get("query") for rs in data.get("relatedSearches") or [] if rs.get("query")]
        if related:
            extras.append({"type": "related_searches", "queries": related})

        # The result cards render these, so they keep to the sites asked for too.
        answer_box = data.get("answerBox")
        if answer_box and (dated or not _kept(answer_box.get("link"), req)):
            answer_box = None
        # Top stories are also results; the search service keeps the panel
        # to the ones that pass its filters.
        ui: Dict[str, Any] = {
            "answer_box": answer_box,
            "knowledge_graph": kg or None,
            "top_stories": [
                {
                    "title": s.get("title", ""),
                    "url": s.get("link", ""),
                    "source": s.get("source", ""),
                    "date": s.get("date", ""),
                    "image_url": s.get("imageUrl", ""),
                }
                for s in top_stories
            ],
            "related_searches": related,
        }
        return SearchResponse(
            results=tuple(results),
            provider=self.name,
            search_type="general",
            ignored=ignored,
            extras=tuple(extras),
            ui=ui,
        )


search_adapter = SerperSearchAdapter()
