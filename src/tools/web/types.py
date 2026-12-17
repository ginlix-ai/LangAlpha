"""Normalized data types for the web provider protocol.

Every provider adapter reads its request as one of these types and maps its
raw payloads back into them, so the fetch fallback chain, billing,
provenance, and frontend cards never see provider-specific shapes. What only
one provider takes rides in the manifest level's ``native_params``.

Data-only module: stdlib imports only.
"""

import math
from collections.abc import Iterable
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Literal, Mapping, Optional, Tuple


class WebErrorType(str, Enum):
    """Provider-independent failure taxonomy.

    Each member carries defaults for the two orthogonal routing axes:
    ``retryable_default`` (does the fetch chain try the next provider?) and
    ``provider_fault_default`` (does the failure count against the provider's
    circuit breaker?). Terminal errors (paywall, not_found, ...) exit the
    chain early because no other provider will do better.
    """

    NOT_FOUND = "not_found"
    TIMEOUT = "timeout"
    FORBIDDEN = "forbidden"
    # The provider declined the site by its own policy (Firecrawl's sites it
    # will not scrape), so the target never saw a request. The in-house
    # crawler keeps no such list, which makes it the one fetcher left for the
    # URL, whatever the chain says.
    REFUSED = "refused"
    PAYWALL = "paywall"
    ANTI_BOT = "anti_bot"
    UNSUPPORTED_URL = "unsupported_url"
    EMPTY = "empty"
    RATE_LIMITED = "rate_limited"
    BUDGET_EXCEEDED = "budget_exceeded"
    CIRCUIT_OPEN = "circuit_open"
    PROVIDER_ERROR = "provider_error"

    @property
    def retryable_default(self) -> bool:
        return self in _RETRYABLE_TYPES

    @property
    def provider_fault_default(self) -> bool:
        return self in _PROVIDER_FAULT_TYPES


_RETRYABLE_TYPES = frozenset(
    {
        WebErrorType.TIMEOUT,
        WebErrorType.ANTI_BOT,
        WebErrorType.REFUSED,
        WebErrorType.EMPTY,
        WebErrorType.RATE_LIMITED,
        WebErrorType.CIRCUIT_OPEN,
        WebErrorType.PROVIDER_ERROR,
    }
)

_PROVIDER_FAULT_TYPES = frozenset(
    {
        WebErrorType.PROVIDER_ERROR,
        WebErrorType.RATE_LIMITED,
    }
)


@dataclass(frozen=True)
class WebError:
    """One normalized failure. ``retryable`` defaults from the error type."""

    type: WebErrorType
    message: str
    http_status: Optional[int] = None
    retryable: Optional[bool] = None
    # Whether the PROVIDER (not the target page) is at fault — drives circuit
    # breaker accounting. Target-side 429/5xx must not open a provider breaker.
    provider_fault: Optional[bool] = None
    # The provider's own name for the failure, kept when normalizing discards
    # it. PROVIDER_ERROR is a bucket: a dead domain and our own queue
    # overflowing both land in it, so a label built from the type alone cannot
    # tell a trace reader which of the two happened.
    native_kind: Optional[str] = None

    def __post_init__(self) -> None:
        if self.retryable is None:
            object.__setattr__(self, "retryable", self.type.retryable_default)
        if self.provider_fault is None:
            object.__setattr__(self, "provider_fault", self.type.provider_fault_default)

    @property
    def provider_side(self) -> bool:
        """Whether the provider failed (or we did) rather than the target page.

        What traces count as an error. It follows ``provider_fault``, so the
        alarms and the breaker agree on whose failure it was, except for an
        open breaker: that is the provider's unless it is the in-house
        crawler's breaker for one host, which opens only on that host's own
        failures. The crawler's infra breaker reports ``provider_fault`` off
        only so the router's breaker does not count the failures that opened
        it a second time.
        """
        if self.type is WebErrorType.CIRCUIT_OPEN:
            return self.native_kind != _HOST_CIRCUIT_OPEN
        return bool(self.provider_fault)

    def __str__(self) -> str:
        status = f" HTTP {self.http_status}" if self.http_status else ""
        return f"[{self.type.value}{status}] {self.message}"


# The in-house crawler's native kind for its breaker on a single host.
_HOST_CIRCUIT_OPEN = "host_circuit_open"

# The native kind of a call the provider refused for the caller's own
# arguments (a malformed URL, an invalid path pattern). The message then names
# each argument at fault by the tool's own name, so the tool can quote it.
BAD_ARGUMENTS = "bad_arguments"


class WebToolError(Exception):
    """Exception wrapper for a call-level failure carrying a normalized WebError.

    Used where an operation has no per-item error slot (e.g. starting or
    polling a crawl job) — per-URL/page failures stay inline in result types.
    """

    def __init__(self, error: WebError):
        self.error = error
        super().__init__(str(error))


@dataclass(frozen=True)
class SearchResult:
    """One normalized search hit.

    ``as_dict()`` is the model-facing dict. The search service builds the
    frontend card from the same result, which is where ``favicon`` is read,
    so it is deliberately absent from ``as_dict()``.
    """

    title: str
    url: str
    content: str = ""
    excerpts: Tuple[str, ...] = ()
    published_date: Optional[str] = None
    author: Optional[str] = None
    favicon: Optional[str] = None
    score: Optional[float] = None
    result_type: str = "page"
    #: The publisher or site name, where the provider names one.
    source: Optional[str] = None

    @property
    def text(self) -> str:
        """The result's text: its content, else its excerpts joined."""
        return self.content or "\n\n".join(self.excerpts)

    def as_dict(self) -> Dict[str, Any]:
        d: Dict[str, Any] = {
            "type": self.result_type,
            "title": self.title,
            "url": self.url,
            "content": self.text,
        }
        if self.published_date:
            d["date"] = self.published_date
        if self.source:
            d["source"] = self.source
        if self.author:
            d["author"] = self.author
        if self.score is not None:
            d["score"] = self.score
        return d


#: The SearchRequest fields a provider may or may not honour. An adapter
#: declares the ones it applies in its ``supports``.
SEARCH_FILTERS = (
    "topic",
    "time_range",
    "start_date",
    "end_date",
    "include_domains",
    "exclude_domains",
    "country",
    "language",
)


@dataclass(frozen=True)
class SearchRequest:
    """The one search request every provider adapter reads.

    The service validates and normalizes it before any adapter sees it:
    dates are ``YYYY-MM-DD`` and a date bound has already cleared
    ``time_range``; domains are bare hosts or host/path prefixes (no scheme,
    no ``www.``); ``country`` is ISO 3166-1 alpha-2 upper case; ``language``
    is ISO 639-1 lower case.
    """

    query: str
    max_results: int = 10
    topic: Literal["general", "news"] = "general"
    time_range: Optional[Literal["h", "d", "w", "m", "y"]] = None
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    include_domains: Tuple[str, ...] = ()
    exclude_domains: Tuple[str, ...] = ()
    country: Optional[str] = None
    language: Optional[str] = None

    def requested(self) -> Tuple[str, ...]:
        """The filters this request sets, in ``SEARCH_FILTERS`` order."""
        return tuple(
            name for name in SEARCH_FILTERS
            if (self.topic != "general" if name == "topic" else getattr(self, name))
        )


@dataclass(frozen=True)
class SearchResponse:
    """One provider's answer to a SearchRequest.

    ``ignored`` names the requested filters the provider dropped for this
    request's particular combination (Tavily's country on a news search); the
    search service adds the ones the adapter never ``supports``, so the agent
    is told rather than handed unfiltered results as filtered. ``extras`` are
    non-page items the model reads (a knowledge graph, related questions, a
    quote card); ``ui`` holds artifact-only fields (an answer box, the
    provider's own usage report) the result cards read.
    """

    results: Tuple[SearchResult, ...]
    provider: str
    search_type: Optional[str] = None
    ignored: Tuple[str, ...] = ()
    extras: Tuple[Dict[str, Any], ...] = ()
    ui: Mapping[str, Any] = field(default_factory=dict)
    #: What the agent should know about how a filter was applied, when it was
    #: applied only approximately.
    notes: Tuple[str, ...] = ()
    #: Whether the provider charged for this search; some don't bill one that
    #: found nothing.
    billed: bool = True


@dataclass(frozen=True)
class FetchRequest:
    """The portable fetch request core — all that crosses a fallback boundary.

    Provider-native extras (Exa subpages, Firecrawl actions, ...) apply only
    while that provider is primary; they never survive into a fallback call.
    ``max_age_seconds``: None = provider default, 0 = force fresh, -1 = cache only.
    """

    urls: List[str]
    objective: Optional[str] = None
    mode: Literal["excerpts", "full", "both"] = "excerpts"
    max_age_seconds: Optional[int] = None


@dataclass(frozen=True)
class FetchResult:
    """One fetched URL — content or a per-URL error, never an exception."""

    url: str
    final_url: Optional[str] = None
    title: Optional[str] = None
    markdown: Optional[str] = None
    excerpts: tuple = ()
    summary: Optional[str] = None
    published_date: Optional[str] = None
    author: Optional[str] = None
    source: Literal["live", "cache"] = "live"
    error: Optional[WebError] = None
    #: Whether the provider charged for this URL; defaults to ``ok``. Set
    #: on a failure Firecrawl still bills (it charges every page it returns,
    #: a target's 404 or an empty page included).
    billed: Optional[bool] = None
    #: What the provider reported this URL cost in its own credits, which it
    #: is charged by instead of one unit: Firecrawl bills a PDF by the page.
    vendor_credits: Optional[float] = None

    def __post_init__(self) -> None:
        if self.billed is None:
            object.__setattr__(self, "billed", self.ok)

    @property
    def ok(self) -> bool:
        return self.error is None


@dataclass(frozen=True)
class FetchAttempt:
    """What one provider in the chain did with the URLs it was offered.

    ``outcome`` is ``ok``/``partial``, or what ended the attempt — the
    provider's own name for the failure where it has one, else the normalized
    type. That is the difference between "firecrawl was tried" and "firecrawl
    429'd", which is what makes a silent fallback legible after the fact.
    """

    provider: str
    outcome: str

    def __str__(self) -> str:
        return f"{self.provider}:{self.outcome}"


@dataclass
class FetchResponse:
    """Order-preserving results for a FetchRequest, plus routing telemetry."""

    results: List[FetchResult] = field(default_factory=list)
    provider: Optional[str] = None
    attempts: List[FetchAttempt] = field(default_factory=list)

    @property
    def providers_tried(self) -> List[str]:
        return [a.provider for a in self.attempts]


@dataclass(frozen=True)
class CrawlRequest:
    """A site-crawl job request. ``limit`` is the hard page cap (billing cap).

    ``include_paths``/``exclude_paths`` are URL-pathname regex patterns
    (Firecrawl semantics); ``query`` is a natural-language steer the provider
    may use to focus discovery.
    """

    url: str
    limit: int
    max_depth: Optional[int] = None
    include_paths: Optional[List[str]] = None
    exclude_paths: Optional[List[str]] = None
    query: Optional[str] = None


@dataclass(frozen=True)
class MapRequest:
    """A URL-discovery request. ``query`` ranks/filters links by relevance."""

    url: str
    query: Optional[str] = None
    limit: int = 100


@dataclass(frozen=True)
class UrlInfo:
    """One discovered URL from a site map."""

    url: str
    title: Optional[str] = None
    description: Optional[str] = None


@dataclass(frozen=True)
class CrawlJob:
    """Handle for a started crawl job."""

    id: str
    provider: str


@dataclass(frozen=True)
class CrawlPage:
    """One crawled page — content or a per-page error, never an exception."""

    url: str
    title: Optional[str] = None
    markdown: Optional[str] = None
    error: Optional[WebError] = None
    #: Whether the provider charged for this page (see ``FetchResult``).
    billed: Optional[bool] = None
    #: What the provider reported this page cost (see ``FetchResult``).
    vendor_credits: Optional[float] = None

    def __post_init__(self) -> None:
        if self.billed is None:
            object.__setattr__(self, "billed", self.ok)

    @property
    def ok(self) -> bool:
        return self.error is None


class CrawlState(str, Enum):
    """Provider-independent crawl job lifecycle."""

    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def terminal(self) -> bool:
        return self is not CrawlState.RUNNING


@dataclass
class CrawlStatus:
    """One status poll: job progress plus pages not yet delivered.

    ``pages`` contains only pages past the caller's ``skip`` offset, so a
    polling loop can stream pages out incrementally without re-reading
    already-delivered ones.
    """

    state: CrawlState
    total: int = 0
    completed: int = 0
    pages: List[CrawlPage] = field(default_factory=list)
    error: Optional[WebError] = None


@dataclass(frozen=True)
class ResearchRequest:
    """A provider-side deep research request.

    ``output_schema`` (JSON Schema) requests structured output where the
    provider supports it; None means a plain markdown/text report.
    ``max_wait_seconds`` bounds the adapter's internal polling for async
    providers — a run still incomplete at the deadline raises WebToolError.
    """

    query: str
    output_schema: Optional[Dict[str, Any]] = None
    max_wait_seconds: float = 600.0
    poll_interval: float = 5.0


@dataclass(frozen=True)
class ResearchCitation:
    """One source the provider's research run cited."""

    url: str
    title: Optional[str] = None
    excerpts: tuple = ()
    confidence: Optional[str] = None


@dataclass
class ResearchResult:
    """A completed research run, normalized across providers.

    ``report`` is the synthesized text (or JSON-encoded structured output
    when an output_schema was requested). ``usage`` keeps the provider's raw
    cost/usage telemetry verbatim for billing calibration.
    """

    provider: str
    report: str
    citations: List[ResearchCitation] = field(default_factory=list)
    request_id: Optional[str] = None
    model: Optional[str] = None
    response_time: Optional[float] = None
    usage: Optional[Dict[str, Any]] = None


def billed_units(results: Iterable["FetchResult | CrawlPage"]) -> int:
    """The units of a level's price ``results`` charge: what the provider
    reported each cost where it reports one, else one for each it billed."""
    return math.ceil(
        sum(
            1.0 if r.vendor_credits is None else r.vendor_credits
            for r in results
            if r.billed
        )
    )
