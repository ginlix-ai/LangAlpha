"""Web search: one WebSearch contract over every search provider.

The tool the model sees is the same whichever engine serves it: one schema,
one description. This module owns everything provider-independent:

- turning the tool's arguments into a validated ``SearchRequest`` (dates,
  domains, country and language normalized; an argument mistake is refused
  before any provider is called, and costs nothing);
- choosing the provider: the user's engine, then one hop to the deployment
  default (``resolve_engine``) when the first fails. Arguments are already
  valid by then, so any failure, a vendor's 400 included, is the provider's;
- enforcing the filters it can check on what comes back (sites, a date
  window on dated results, duplicates, the result count), so every engine
  honours them the same way;
- shaping what comes back: the content list the model reads, a note naming
  any filter the engine could not apply, and the artifact the result cards
  and provenance read;
- billing: one usage row for the provider and level that served, recorded
  only when a search succeeds and the provider charged for it.

Each provider module exposes ``search_adapter`` (``SearchAdapter`` below),
raising ``WebToolError`` on failure. Adding a provider = that adapter and a
manifest entry; the setup step also wants a key probe
(``setup_settings/key_test.py``), the cost mapping in
``infrastructure_costs.py``, the Setup page's vendor link and ``.env.example``.
"""

import logging
import re
import time
from dataclasses import asdict, replace
from datetime import date, datetime, timedelta, timezone, tzinfo
from importlib import import_module
from typing import Annotated, Any, Dict, List, Literal, Optional, Protocol, Tuple

from harness.agent.tools.turn_tool import turn_tool
from src.config import settings
from src.config.tool_settings import get_search_api, get_search_depth
from src.observability import stamp_run, stamp_tool_provider
from src.tools.web.breaker import CircuitBreaker
from src.tools.web.manifest import (
    CAPABILITY_SEARCH,
    CapabilitySpec,
    LevelSpec,
    get_capability,
    get_web_provider_spec,
    providers_with_capability,
)
from src.tools.web.providers._shared import (
    SNIPPET_MAX,
    clip_text,
    has_provider_key,
    mark_web_outcome,
    normalize_time_range,
    on_sites,
    TIME_RANGE_DAYS,
    now_in,
    result_card,
    time_range_to_start_date,
    unsupported,
)
from src.tools.web.types import (
    FetchAttempt,
    SearchRequest,
    SearchResponse,
    SearchResult,
    WebError,
    WebErrorType,
    WebToolError,
)
from src.utils.tracking.tool_usage import get_tool_tracker

logger = logging.getLogger(__name__)

_MAX_DOMAINS = 20

# Each result's text the model reads, whichever engine served it: every
# result's text is paid for on every turn that carries it.
_RESULT_TEXT_MAX = 1500

#: The note for results cut to ``_RESULT_TEXT_MAX``: one per search, not per result.
CUT_NOTE = (
    "Text ending in … was cut at its end; WebFetch on its URL reads the whole page "
    "(an item with no URL has no more to fetch)."
)

#: The note for an engine whose finest window is a day, asked for the last hour.
HOUR_WIDENED = "This search engine's finest time window is a day: results cover the last day, not the last hour."


class SearchAdapter(Protocol):
    """One engine's side of WebSearch.

    ``supports`` names the ``SEARCH_FILTERS`` it applies; the service reports
    the rest as not applied. ``finest_window`` is its finest time window: an
    engine whose finest is a day serves the last hour as the last day, and the
    service says so. ``date_zone`` is the zone it reads date bounds in, which
    the service checks returned timestamps against; None when unknown.
    """

    name: str
    supports: frozenset
    finest_window: Literal["h", "d"]
    date_zone: Optional[tzinfo]

    async def search(self, req: SearchRequest, native_params: Dict[str, Any]) -> SearchResponse: ...


class SearchFailed(WebToolError):
    """No engine served a search. ``error`` ended the chain on ``provider``,
    the last engine actually called (the first skipped one when none was)."""

    def __init__(self, error: WebError, provider: str, attempts: List[FetchAttempt]):
        super().__init__(error)
        self.provider = provider
        self.attempts = attempts


# One breaker per provider per process, as the fetch router keeps them: a
# provider that keeps failing is skipped for a while instead of costing every
# search a timeout before the failover. A latency hint, not a correctness
# gate: a fresh process simply tries the provider again.
_breakers: Dict[str, CircuitBreaker] = {}

# What a provider's response the adapter could not read raises.
_UNREADABLE = (KeyError, TypeError, ValueError, AttributeError, OverflowError)


def _adapter(provider: str) -> Optional[SearchAdapter]:
    """The provider module's ``search_adapter``; None when there is none."""
    module_name = f"src.tools.web.providers.{provider}"
    try:
        module = import_module(module_name)
    except ModuleNotFoundError as e:
        if e.name != module_name:
            raise
        return None
    return getattr(module, "search_adapter", None)


def _is_engine(name: Optional[str]) -> bool:
    return bool(name) and get_capability(name, CAPABILITY_SEARCH) is not None and _adapter(name) is not None


def _breaker(provider: str) -> CircuitBreaker:
    if provider not in _breakers:
        _breakers[provider] = CircuitBreaker(name=f"search:{provider}")
    return _breakers[provider]


def resolve_engine(named: str, *, autodetect: bool = True) -> str:
    """The search engine a deployment that names ``named`` runs.

    With ``autodetect``, a named engine with no key gives way to the first
    search engine in the manifest that has one, so a key saved in a
    self-hosted server's setup step is the search that runs.
    """
    if not autodetect:
        return named
    engines = providers_with_capability(CAPABILITY_SEARCH)
    if named not in engines or has_provider_key(named):
        return named
    return next((name for name in engines if has_provider_key(name)), named)


def _default_engine() -> str:
    """The deployment default, autodetected only where the server is
    self-hosted, as the agent runtime resolves it at boot."""
    return resolve_engine(get_search_api(), autodetect=settings.HOST_MODE == "oss")


# --- request validation -----------------------------------------------------

_SCHEME_WWW = re.compile(r"^(?:[a-z][a-z0-9+.-]*://)?(?:www\.)?", re.IGNORECASE)
_PORT = re.compile(r":\d*$")
# A host's characters: letters (any script), digits, dots and hyphens.
_HOST = re.compile(r"[\w-]+(?:\.[\w-]+)*")
_COUNTRY_ALIASES = {"UK": "GB"}


def _domains(values: Optional[List[str]], arg: str) -> Tuple[str, ...]:
    """Sites as ``host`` or ``host/path``: the host lower-cased and without
    a port (sites match by host), the path kept as written (paths are
    case-sensitive)."""
    out: List[str] = []
    for value in values or []:
        text = (value or "").strip()
        if not text:
            continue
        bare = _SCHEME_WWW.sub("", text.lstrip("-").strip()).rstrip("/")
        host, sep, path = bare.partition("/")
        host = _PORT.sub("", host.lower())
        if not _HOST.fullmatch(host):
            # Dropping it would run the search unrestricted.
            raise ValueError(f"{arg} takes sites such as 'sec.gov' or 'sec.gov/Archives', got {value!r}")
        site = host + sep + path
        if site not in out:
            out.append(site)
    if len(out) > _MAX_DOMAINS:
        raise ValueError(f"{arg} takes at most {_MAX_DOMAINS} sites, got {len(out)}")
    return tuple(out)


def _iso_date(value: Optional[str], arg: str) -> Optional[str]:
    if not value:
        return None
    try:
        return date.fromisoformat(value.strip()).isoformat()
    except ValueError:
        raise ValueError(f"{arg} must be a date as YYYY-MM-DD, got {value!r}") from None


def build_request(
    *,
    query: str,
    max_results: int,
    default_time_range: Optional[str] = None,
    topic: Optional[str] = None,
    time_range: Optional[str] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    include_domains: Optional[List[str]] = None,
    exclude_domains: Optional[List[str]] = None,
    country: Optional[str] = None,
    language: Optional[str] = None,
) -> SearchRequest:
    """The tool's arguments as a normalized SearchRequest.

    Raises ValueError, phrased for the agent, on an argument it got wrong.
    An explicit date bound wins over a time range (the agent's or the
    deployment default): most engines refuse both together, and the date is
    the narrower ask.
    """
    query = (query or "").strip()
    if not query:
        raise ValueError("query is empty")
    start = _iso_date(start_date, "start_date")
    end = _iso_date(end_date, "end_date")
    if start and end and start > end:
        raise ValueError(f"start_date {start} is after end_date {end}")
    window = None
    if not (start or end):
        # The default goes through the same normalization: a deployment may
        # write "month" where every adapter reads "m".
        window = normalize_time_range(
            time_range, normalize_time_range(default_time_range), provider="WebSearch"
        )

    include = _domains(include_domains, "include_domains")
    exclude = tuple(d for d in _domains(exclude_domains, "exclude_domains") if d not in include)

    code = (country or "").strip().upper()
    if code:
        code = _COUNTRY_ALIASES.get(code, code)
        if not re.fullmatch(r"[A-Z]{2}", code):
            raise ValueError(
                f"country must be a two-letter ISO 3166-1 code such as 'US' or 'JP', got {country!r}"
            )
    raw_lang = (language or "").strip()
    lang = re.split(r"[-_]", raw_lang.lower())[0]
    if raw_lang and not re.fullmatch(r"[a-z]{2}", lang):
        raise ValueError(
            f"language must be a two-letter ISO 639-1 code such as 'en' or 'zh', got {language!r}"
        )

    return SearchRequest(
        query=query,
        max_results=max_results,
        topic="news" if topic == "news" else "general",
        time_range=window,
        start_date=start,
        end_date=end,
        include_domains=include,
        exclude_domains=exclude,
        country=code or None,
        language=lang or None,
    )


# --- provider routing -------------------------------------------------------


# The outcome of an engine skipped for having no key.
_NO_KEY = "no_key"


def _outcome(error: WebError) -> str:
    return _NO_KEY if error.native_kind == _NO_KEY else error.type.value


def _level_for(cap: CapabilitySpec, name: Optional[str]) -> LevelSpec:
    return cap.level(name) or cap.default_level_spec


# Statuses that refuse this one request rather than say the engine is down.
# The search still fails over, but a few in a row must not take the engine
# away from every other search through the breaker.
_REQUEST_REFUSED = frozenset({400, 413, 414, 422})


# The outcome of an engine that refused this one request.
_REFUSED = "refused"


def _engine_failed(error: WebError) -> bool:
    """Whether ``error`` counts against the engine's breaker."""
    return not (error.type is WebErrorType.PROVIDER_ERROR and error.http_status in _REQUEST_REFUSED)


def _served_request(req: SearchRequest, adapter: SearchAdapter) -> SearchRequest:
    """``req`` as ``adapter`` can serve it: an engine whose finest window is
    a day is asked for the last day when the last hour is wanted (``_finish``
    says so)."""
    if adapter.finest_window == "d" and req.time_range == "h":
        return replace(req, time_range="d")
    return req


async def run_search(
    req: SearchRequest, provider: str, level: Optional[str] = None
) -> Tuple[SearchResponse, LevelSpec, List[FetchAttempt]]:
    """Search on ``provider``, failing over once to the deployment default.

    Returns the response (filters enforced, unapplied ones named), the level
    that served it and the attempts made. Records usage for the serving
    provider when it charged. Raises ``SearchFailed`` when no provider served.
    """
    chain = [provider]
    default = _default_engine()
    if default != provider:
        chain.append(default)

    attempts: List[FetchAttempt] = []
    called: Optional[Tuple[str, WebError]] = None
    skipped: Optional[Tuple[str, WebError]] = None
    for name in chain:
        cap = get_capability(name, CAPABILITY_SEARCH)
        adapter = _adapter(name) if cap is not None else None
        if adapter is None:
            continue
        # The fallback runs at the deployment's own depth: the level the
        # turn's plan allowed was allowed on the user's engine, not this one.
        spec = _level_for(cap, level if name == provider else get_search_depth())
        if not has_provider_key(name):
            attempts.append(FetchAttempt(name, _NO_KEY))
            skipped = skipped or (name, WebError(
                type=WebErrorType.PROVIDER_ERROR,
                message=f"{name} has no API key configured",
                native_kind=_NO_KEY,
            ))
            continue
        breaker = _breaker(name)
        await breaker.check_state()
        if breaker.is_open():
            attempts.append(FetchAttempt(name, WebErrorType.CIRCUIT_OPEN.value))
            skipped = skipped or (name, WebError(
                type=WebErrorType.CIRCUIT_OPEN, message=f"{name} is failing; skipped for now"
            ))
            continue
        try:
            # Enforced inside the guard: a response with a malformed result
            # is unreadable, fails over and is neither a success nor billed.
            response = _finish(
                req, adapter, await adapter.search(_served_request(req, adapter), dict(spec.native_params))
            )
        except WebToolError as e:
            error = e.error
        except _UNREADABLE:
            logger.exception("search: %s returned a response its adapter could not read", name)
            error = WebError(
                type=WebErrorType.PROVIDER_ERROR,
                message=f"{name} returned an unexpected response",
                retryable=True,
            )
        else:
            error = None
        if error is not None:
            if _engine_failed(error):
                attempts.append(FetchAttempt(name, _outcome(error)))
                await breaker.record_failure(reason=str(error)[:200])
            else:
                attempts.append(FetchAttempt(name, _REFUSED))
            called = (name, error)
            logger.warning("search: %s failed (%s)", name, error)
            continue
        await breaker.record_success()
        attempts.append(FetchAttempt(name, "ok"))
        tracker = get_tool_tracker()
        if tracker and response.billed:
            tracker.record_usage(cap.tracking_key(spec), count=1)
        return response, spec, attempts

    failed_on, error = called or skipped or (
        provider,
        WebError(type=WebErrorType.PROVIDER_ERROR, message="No search provider available"),
    )
    raise SearchFailed(error, failed_on, attempts)


# --- filter enforcement -----------------------------------------------------


def _days(published: Optional[str], zone: Optional[tzinfo]) -> Tuple[str, ...]:
    """The dates a result's timestamp counts as against a date bound: its
    date in ``zone``, the zone the engine filtered in. Where that is unknown,
    its own date or, when it carries an offset, its UTC date."""
    text = published or ""
    try:
        day = date.fromisoformat(text[:10]).isoformat()
    except ValueError:
        return ()
    try:
        moment = datetime.fromisoformat(text)
    except ValueError:
        return (day,)
    if moment.tzinfo is None:
        return (day,)
    if zone is not None:
        return (moment.astimezone(zone).date().isoformat(),)
    return (day, moment.astimezone(timezone.utc).date().isoformat())


def _moment(published: Optional[str]) -> Optional[datetime]:
    """A result's timestamp when it has a time and a zone; None otherwise."""
    if not published or len(published) <= 10:
        return None
    try:
        moment = datetime.fromisoformat(published)
    except ValueError:
        return None
    return moment if moment.tzinfo is not None else None


def _in_window(
    published: Optional[str], req: SearchRequest, zone: Optional[tzinfo] = None
) -> bool:
    """Whether a result's date is inside the request's date bounds, or its
    time range counted back from now; an undated result (or one dated in
    words) cannot be checked and is kept."""
    days = _days(published, zone)
    if not days:
        return True
    if req.time_range and not req.start_date:
        moment = _moment(published)
        if moment is not None:
            # A timestamp meets a rolling window to the minute, not the day.
            cutoff = now_in(timezone.utc) - timedelta(days=TIME_RANGE_DAYS[req.time_range])
            return moment >= cutoff
    start = req.start_date or time_range_to_start_date(
        req.time_range, fmt="%Y-%m-%d", tz=zone or timezone.utc
    )
    return any(
        not (start and day < start) and not (req.end_date and day > req.end_date)
        for day in days
    )


# Extras that carry no page content, so no site filter applies to them.
_NO_CONTENT_EXTRAS = frozenset({"related_searches"})


def _extra_on_sites(extra: Dict[str, Any], req: SearchRequest) -> bool:
    if extra.get("url"):
        return on_sites(extra["url"], req)
    sited = bool(req.include_domains or req.exclude_domains)
    return not sited or extra.get("type") in _NO_CONTENT_EXTRAS


def _readable(r: SearchResult) -> bool:
    return (
        isinstance(r.url, str) and isinstance(r.title, str) and isinstance(r.content, str)
        and all(isinstance(x, str) for x in r.excerpts)
        and (r.published_date is None or isinstance(r.published_date, str))
    )


def _finish(req: SearchRequest, adapter: SearchAdapter, response: SearchResponse) -> SearchResponse:
    """``response`` with the request's checkable filters enforced and the
    unapplied ones named, the same way whichever engine answered.

    Engines leak results past their own site and date filters, and some
    have none; a result that fails a filter is dropped here (the vendor has
    already charged for the call). An undated result cannot be checked
    against a date bound and is kept. Under a site filter, an extra that
    carries content but names no page cannot be checked and is dropped.

    Raises TypeError on a result whose text is not a string, so the
    response counts as one its adapter could not read.
    """
    # The window the engine served: the last day where it cannot do an hour.
    window = _served_request(req, adapter)
    results: List[SearchResult] = []
    seen = set()
    for r in response.results:
        if not _readable(r):
            raise TypeError(f"{response.provider} returned a result whose fields are not strings")
        key = r.url.split("#", 1)[0]
        if (
            not r.url or key in seen or not on_sites(r.url, req)
            or not _in_window(r.published_date, window, adapter.date_zone)
        ):
            continue
        seen.add(key)
        results.append(r)
    extras = tuple(x for x in response.extras if _extra_on_sites(x, req))

    results = results[: req.max_results]
    ui = response.ui
    if ui.get("top_stories"):
        # Top stories are results too: the panel shows the ones returned, once each.
        returned = {r.url for r in results}
        stories = []
        for story in ui["top_stories"]:
            if story.get("url") in returned:
                returned.discard(story["url"])
                stories.append(story)
        ui = {**ui, "top_stories": stories}

    dropped = set(unsupported(req, adapter.supports)) | set(response.ignored)
    notes = tuple(response.notes)
    if adapter.finest_window == "d" and req.time_range == "h":
        notes += (HOUR_WIDENED,)
    return replace(
        response,
        results=tuple(results),
        extras=extras,
        ui=ui,
        ignored=tuple(f for f in req.requested() if f in dropped),
        notes=notes,
    )


# --- result shaping ---------------------------------------------------------


def _ignored_note(ignored: Tuple[str, ...]) -> Dict[str, str]:
    return {
        "type": "note",
        "text": (
            f"This search engine cannot filter by {', '.join(ignored)}; "
            "these results are not filtered by it."
        ),
    }


def _attempt_dicts(attempts: List[FetchAttempt]) -> List[Dict[str, str]]:
    return [asdict(a) for a in attempts]


def shape_results(
    req: SearchRequest,
    response: SearchResponse,
    level: LevelSpec,
    attempts: List[FetchAttempt],
    elapsed: float,
) -> Tuple[Any, Dict[str, Any]]:
    """The content the model reads and the artifact the UI reads."""
    content: List[Dict[str, Any]] = []
    cards: List[Dict[str, str]] = []
    cut = False
    for r in response.results:
        item = r.as_dict()
        cut = cut or len(item["content"]) > _RESULT_TEXT_MAX
        item["content"] = clip_text(item["content"], _RESULT_TEXT_MAX)
        content.append(item)
        cards.append(result_card(
            title=r.title, url=r.url, favicon=r.favicon, snippet=item["content"][:SNIPPET_MAX],
        ))
    for extra in response.extras:
        text = extra.get("content")
        if isinstance(text, str):
            cut = cut or len(text) > _RESULT_TEXT_MAX
            extra = {**extra, "content": clip_text(text, _RESULT_TEXT_MAX)}
        content.append(extra)
    content.extend({"type": "note", "text": note} for note in response.notes)
    if cut:
        content.append({"type": "note", "text": CUT_NOTE})
    if response.ignored:
        content.append(_ignored_note(response.ignored))

    # The provider's own fields first, so the core keys always win.
    artifact: Dict[str, Any] = dict(response.ui)
    artifact.update({
        "type": "web_search",
        "query": req.query,
        "search_type": response.search_type or level.name,
        "search_engine": response.provider,
        "search_depth": level.name,
        "response_time": round(elapsed, 2),
        "total_results": len(response.results),
        "results": cards,
    })
    artifact.pop("ignored_filters", None)
    artifact.pop("attempts", None)
    if response.ignored:
        artifact["ignored_filters"] = list(response.ignored)
    if len(attempts) > 1:
        artifact["attempts"] = _attempt_dicts(attempts)

    if not response.results and not response.extras:
        notes = list(response.notes)
        if response.ignored:
            notes.append(_ignored_note(response.ignored)["text"])
        return " ".join([f"No results for {req.query!r}.", *notes]), artifact
    return content, artifact


# --- failure text -----------------------------------------------------------

# What each attempt's outcome says to the agent, and the outcomes a retry
# cannot fix: someone has to set or fix a key or top up an account.
_REASONS = {
    WebErrorType.TIMEOUT.value: "timed out",
    WebErrorType.RATE_LIMITED.value: "was rate-limited",
    WebErrorType.BUDGET_EXCEEDED.value: "is out of credit",
    WebErrorType.FORBIDDEN.value: "rejected our API key",
    _NO_KEY: "has no API key configured",
    WebErrorType.CIRCUIT_OPEN.value: "is failing and skipped for now",
    _REFUSED: "refused this request",
}
_PERMANENT = frozenset({
    WebErrorType.BUDGET_EXCEEDED.value, WebErrorType.FORBIDDEN.value, _NO_KEY,
})


def _display_name(provider: str) -> str:
    spec = get_web_provider_spec(provider)
    return spec.display_name if spec else provider


def search_refusal(error: ValueError, query: str) -> Tuple[str, Dict[str, Any]]:
    """An argument the agent got wrong: its correction, nothing billed or marked."""
    message = str(error)
    return f"{message}. Correct it and search again.", {"error": message, "query": query}


def search_failed(error: SearchFailed, query: str) -> Tuple[str, Dict[str, Any]]:
    """Mark a WebSearch no engine served, and say why and whether to retry.

    Search has no target site to blame, so a failure is the provider's (a
    rejected key and a timeout included) or ours. The vendor's own text stays
    in the logs and the trace, not in what the model reads.
    """
    stamp_tool_provider(error.provider)
    mark_web_outcome(error, error.provider, provider_side=True)
    attempts = error.attempts
    if attempts:
        reasons = "; ".join(
            f"{_display_name(a.provider)} {_REASONS.get(a.outcome, 'returned an error')}"
            for a in attempts
        )
    else:
        reasons = "no search engine is configured"
    outcomes = {a.outcome for a in attempts}
    if outcomes - _PERMANENT - {_REFUSED}:
        advice = "Retrying in a minute may work."
    elif _REFUSED in outcomes:
        advice = "A shorter or simpler query may work; the same one will not."
    else:
        advice = "Retrying will not help: tell the user web search is unavailable."
    text = f"Web search failed: {reasons}. {advice}"
    return text, {"error": text, "query": query}


# --- the tool ---------------------------------------------------------------

WEB_SEARCH_DESCRIPTION = """Search the web for current information, news, and facts past your knowledge cutoff.

Returns:
    Ranked results with title, URL, publication date where known, and the part of each page relevant to the query, not the full page."""


def get_web_search_tool(
    max_search_results: int,
    time_range: Optional[str] = None,
    verbose: bool = True,
    provider: Optional[str] = None,
    depth: Optional[str] = None,
):
    """Build the WebSearch tool for an engine and a depth.

    Args:
        max_search_results: Maximum number of results to return.
        time_range: Default time window (h/d/w/m/y or hour/day/...), used when
            the model gives neither a window nor a date bound.
        verbose: Has no effect; kept for callers that pass it.
        provider: Search engine override (per-user preference). Falls back to
            the deployment default (``search_api`` in agent_config.yaml, or
            the engine with a key when it has none) when unset or unknown.
        depth: Level name from the provider's manifest entry; the provider's
            default level when unset or not offered.
    """
    default = _default_engine()
    engine = provider or default
    # A user override degrades gracefully, including a manifest entry with no
    # adapter yet (a deployment-edited manifest ahead of the code). A bad
    # deployment default still fails fast below.
    if engine != default and not _is_engine(engine):
        logger.warning("Unknown search provider %r; falling back to default %r", engine, default)
        engine = default

    if not _is_engine(engine):
        raise ValueError(
            f"Unsupported search engine: {engine}. Supported engines: "
            f"{sorted(n for n in providers_with_capability(CAPABILITY_SEARCH) if _adapter(n))}"
        )
    level = _level_for(get_capability(engine, CAPABILITY_SEARCH), depth)
    if depth and level.name != depth:
        logger.debug(
            "Search depth %r not offered by provider %r; using default %r",
            depth, engine, level.name,
        )

    default_window = time_range

    @turn_tool("WebSearch", description=WEB_SEARCH_DESCRIPTION, response_format="content_and_artifact")
    async def web_search(
        query: Annotated[str, "What to search for."],
        topic: Annotated[
            Optional[Literal["general", "news"]], "'news' to search news coverage only."
        ] = None,
        time_range: Annotated[
            Optional[Literal["h", "d", "w", "m", "y"]],
            "Only results from the last hour, day, week, month or year.",
        ] = None,
        start_date: Annotated[
            Optional[str], "Only results published on or after this date, YYYY-MM-DD."
        ] = None,
        end_date: Annotated[
            Optional[str], "Only results published on or before this date, YYYY-MM-DD."
        ] = None,
        include_domains: Annotated[
            Optional[List[str]],
            "Only results from these sites, e.g. ['sec.gov', 'reuters.com/markets'].",
        ] = None,
        exclude_domains: Annotated[
            Optional[List[str]], "No results from these sites."
        ] = None,
        country: Annotated[
            Optional[str], "Favor results from this country: ISO 3166-1 code such as 'US', 'JP'."
        ] = None,
        language: Annotated[
            Optional[str], "Only results in this language: ISO 639-1 code such as 'en', 'zh'."
        ] = None,
    ) -> Tuple[Any, Dict[str, Any]]:
        try:
            req = build_request(
                query=query,
                max_results=max_search_results,
                default_time_range=default_window,
                topic=topic,
                time_range=time_range,
                start_date=start_date,
                end_date=end_date,
                include_domains=include_domains,
                exclude_domains=exclude_domains,
                country=country,
                language=language,
            )
        except ValueError as e:
            return search_refusal(e, query)

        started = time.monotonic()
        try:
            response, served_level, attempts = await run_search(req, engine, level.name)
        except SearchFailed as e:
            if len(e.attempts) > 1:
                stamp_run(search_attempts=_attempt_dicts(e.attempts))
            return search_failed(e, query)

        served = response.provider
        stamp_run(search_engine=served, search_depth=served_level.name)
        if len(attempts) > 1:
            stamp_run(search_attempts=_attempt_dicts(attempts))
        stamp_tool_provider(served)
        return shape_results(req, response, served_level, attempts, time.monotonic() - started)

    return web_search
