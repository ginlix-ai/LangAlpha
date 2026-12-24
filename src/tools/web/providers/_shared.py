"""Helpers shared by the web provider adapters and the search service.

The raw-httpx providers repeat the same moves: issue a JSON API call and map
its HTTP failure to the normalized taxonomy, read the result list out of a
search response, normalize a date or a time-range filter, poll an async
research job until terminal, unwrap a research report, and assemble per-URL
fetch results back into request order. Provider quirks stay local and come in
as ``overrides`` / format strings.
"""

import asyncio
import json
import logging
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Tuple

import httpx

from src.observability import mark_tool_failed, mark_tool_unavailable
from src.tools.web.manifest import get_web_provider_spec
from src.tools.web.types import (
    FetchResponse,
    FetchResult,
    SearchRequest,
    WebError,
    WebErrorType,
    WebToolError,
)

logger = logging.getLogger(__name__)

# Snippet/excerpt truncation for frontend result cards; error-message clipping.
SNIPPET_MAX = 300
ERROR_MESSAGE_MAX = 300


def clip_error(message: str) -> str:
    """Bound a provider error string before it enters a WebError message."""
    return message[:ERROR_MESSAGE_MAX]


def http_status_error(
    status: int, body: str, overrides: Optional[Mapping[int, "WebErrorType"]] = None
) -> WebError:
    """Map a provider-API HTTP failure to the taxonomy.

    401 means our key was rejected, 403 that or a site the provider refuses,
    402 that the provider account's budget is exhausted, 429 rate limiting;
    anything else is a generic provider error. ``overrides`` adds provider
    quirks (e.g. firecrawl 408 -> timeout).

    Always ``retryable``: this is a whole-call failure against the
    *provider's* endpoint (our key/account/quota), not a verdict on the
    URL — so the router advances to the next provider. A revoked primary
    key therefore degrades to the fallbacks instead of failing the fetch.
    Per-URL forbidden/paywall statuses are built elsewhere and stay terminal.
    """
    provider_fault = None
    if overrides and status in overrides:
        etype = overrides[status]
    elif status in (401, 403):
        etype = WebErrorType.FORBIDDEN
        # A 401 is our key, so the provider's side. A 403 can be the provider
        # refusing one site (Firecrawl's blocklist), which must not open the
        # breaker every other URL shares.
        if status == 401:
            provider_fault = True
    elif status == 402:
        etype = WebErrorType.BUDGET_EXCEEDED
    elif status == 429:
        etype = WebErrorType.RATE_LIMITED
    else:
        etype = WebErrorType.PROVIDER_ERROR
    if etype is WebErrorType.BUDGET_EXCEEDED:
        # Our account at the provider ran dry: someone has to top it up, and
        # every URL fails the same way until then, so the breaker counts it.
        provider_fault = True
    return WebError(
        type=etype,
        message=clip_error(body),
        http_status=status,
        retryable=True,
        provider_fault=provider_fault,
    )


def transport_error(e: httpx.HTTPError) -> WebError:
    """Map an httpx transport failure; timeouts keep their taxonomy type."""
    if isinstance(e, httpx.TimeoutException):
        return WebError(type=WebErrorType.TIMEOUT, message=str(e) or "Request timed out")
    return WebError(type=WebErrorType.PROVIDER_ERROR, message=str(e))


def error_from_httpx(
    e: httpx.HTTPError, *, status_overrides: Optional[Mapping[int, "WebErrorType"]] = None
) -> WebError:
    """Normalize any httpx failure: status errors keep the response body and
    honor ``status_overrides``; other transport failures map by type."""
    if isinstance(e, httpx.HTTPStatusError):
        return http_status_error(e.response.status_code, e.response.text, status_overrides)
    return transport_error(e)


def _as_web_error(error: WebError | BaseException) -> Optional[WebError]:
    if isinstance(error, WebToolError):
        return error.error
    return error if isinstance(error, WebError) else None


def mark_web_outcome(
    error: WebError | BaseException,
    provider: Optional[str] = None,
    *,
    provider_side: bool = False,
) -> None:
    """Record a failed web call as the provider's failure or the target's refusal.

    Decided by the error's own ``provider_side``. A timeout is the target's
    there: a slow page and a slow provider look the same from here, so it
    goes as the breaker treats it. The ``provider_side`` argument is for a
    call the target plays no part in, where any failure is the provider's. An
    exception that is not a web error is our own pipeline failing.
    """
    web_error = _as_web_error(error)
    if web_error is None:
        mark_tool_failed(error, provider)
    elif provider_side or web_error.provider_side:
        mark_tool_failed(web_error.type.value, provider)
    else:
        mark_tool_unavailable(web_error.type.value, provider)


def missing_key_error(message: str) -> WebError:
    """Adapter built without its API key — retryable so the chain moves on."""
    return WebError(type=WebErrorType.PROVIDER_ERROR, message=message, retryable=True)


async def _send(
    method: str,
    url: str,
    *,
    provider: str,
    headers: Optional[Mapping[str, str]],
    json_body: Optional[Any],
    params: Optional[Mapping[str, Any]],
    timeout: float,
) -> httpx.Response:
    async with httpx.AsyncClient(timeout=timeout) as client:
        response = await client.request(
            method, url, headers=headers, json=json_body, params=params
        )
    if response.status_code >= 400:
        raise httpx.HTTPStatusError(
            f"{provider} API error {response.status_code}: {response.text}",
            request=response.request,
            response=response,
        )
    return response


async def request_json(
    method: str,
    url: str,
    *,
    provider: str,
    headers: Optional[Mapping[str, str]] = None,
    json_body: Optional[Any] = None,
    params: Optional[Mapping[str, Any]] = None,
    timeout: float,
) -> Dict[str, Any]:
    """Issue one JSON API call and return the decoded body.

    A status >= 400 raises ``httpx.HTTPStatusError`` with the providers'
    shared ``"{Provider} API error {code}: {text}"`` message so callers can
    funnel it through ``error_from_httpx``; transport failures propagate as
    their native httpx exceptions.
    """
    response = await _send(
        method, url, provider=provider, headers=headers,
        json_body=json_body, params=params, timeout=timeout,
    )
    return response.json()


# Terminal states shared by the async research/task poll loops.
RESEARCH_TERMINAL_STATUSES = frozenset({"completed", "failed", "cancelled"})


async def poll_until_terminal(
    refresh: Callable[[], Awaitable[Tuple[str, Dict[str, Any]]]],
    *,
    status: str,
    data: Dict[str, Any],
    max_wait_seconds: float,
    poll_interval: float,
    provider: str,
) -> Tuple[str, Dict[str, Any]]:
    """Poll ``refresh`` until the run reaches a terminal state or the deadline.

    ``refresh`` returns the latest ``(status, data)``. Raises a TIMEOUT
    ``WebToolError`` once ``max_wait_seconds`` elapses; ``provider`` is the
    message prefix (e.g. ``"Tavily research <id>"``). The caller keeps any
    non-``completed`` terminal handling.
    """
    deadline = time.monotonic() + max_wait_seconds
    while status not in RESEARCH_TERMINAL_STATUSES:
        if time.monotonic() >= deadline:
            raise WebToolError(
                WebError(
                    type=WebErrorType.TIMEOUT,
                    message=f"{provider} still '{status}' after {max_wait_seconds:.0f}s",
                )
            )
        await asyncio.sleep(poll_interval)
        status, data = await refresh()
    return status, data


def report_or_empty(content: Any, provider: str) -> str:
    """Unwrap research ``content`` to a markdown report, raising EMPTY if blank.

    Strings pass through; anything else is JSON-encoded. Citation extraction
    stays per-provider; providers that need custom content unwrapping do it
    before calling here.
    """
    report = content if isinstance(content, str) else json.dumps(content or {})
    if not report or report == "{}":
        raise WebToolError(
            WebError(type=WebErrorType.EMPTY, message=f"{provider} research returned no output")
        )
    return report


# Time-range aliases → canonical single-letter form; canonical → day count.
_CANONICAL_RANGE = {
    "h": "h", "hour": "h",
    "d": "d", "day": "d",
    "w": "w", "week": "w",
    "m": "m", "month": "m",
    "y": "y", "year": "y",
}

TIME_RANGE_DAYS = {"h": 1 / 24, "d": 1, "w": 7, "m": 30, "y": 365}


def normalize_time_range(
    time_range: Optional[str], default: Optional[str] = None, *, provider: str = ""
) -> Optional[str]:
    """Canonicalize a time-range token to a single letter (h/d/w/m/y).

    Empty input returns ``default`` unchanged; an unknown non-empty value
    warns and falls back to ``default``.
    """
    if not time_range:
        return default
    canonical = _CANONICAL_RANGE.get(time_range.lower())
    if canonical is None:
        suffix = f" for {provider}" if provider else ""
        logger.warning(f"Invalid time_range '{time_range}'{suffix}, ignoring")
        return default
    return canonical


#: Beijing time, which the Chinese engines read and write dates in.
CN_TZ = timezone(timedelta(hours=8))


def _clock(tz: timezone) -> datetime:
    """The current time in ``tz``: the one place the adapters' date
    arithmetic reads it, so a test can fix it."""
    return datetime.now(tz)


def now_in(tz: timezone = timezone.utc) -> datetime:
    """The current time in ``tz``."""
    return _clock(tz)


def today(tz: timezone = timezone.utc) -> str:
    """Today's date in ``tz`` as YYYY-MM-DD."""
    return _clock(tz).date().isoformat()


def time_range_to_start_date(
    time_range: Optional[str], *, fmt: str, tz: timezone = timezone.utc
) -> Optional[str]:
    """The start of a canonical time range (h/d/w/m/y) in ``tz`` via ``fmt``;
    None without one. Only the ``strftime`` format differs by engine (Exa
    wants an ISO datetime, Parallel and DeepSeek a bare date)."""
    if not time_range:
        return None
    return (_clock(tz) - timedelta(days=TIME_RANGE_DAYS[time_range])).strftime(fmt)


def iso_date(value: Any) -> Optional[str]:
    """A provider's date as ISO: ``YYYY-MM-DD`` for a date-only or midnight
    value, the full timestamp otherwise, None when it does not parse.

    Takes ISO strings, RFC 1123 strings (``Wed, 28 Oct 2026 18:00:18 GMT``)
    and datetimes, so every engine's dates read the same to the agent.
    """
    if isinstance(value, datetime):
        moment = value
    elif isinstance(value, str) and value.strip():
        text = value.strip()
        try:
            moment = datetime.fromisoformat(text)
        except ValueError:
            try:
                moment = parsedate_to_datetime(text)
            except (TypeError, ValueError, IndexError):
                return None
    else:
        return None
    if (moment.hour, moment.minute, moment.second, moment.microsecond) == (0, 0, 0, 0):
        return moment.date().isoformat()
    return moment.isoformat()


def is_empty_markdown(markdown: str) -> bool:
    """Whether scraped markdown is too short to count as real page content."""
    return len(markdown.strip()) < 10


def empty_content_error() -> WebError:
    """The EMPTY error for a page that returned no usable content."""
    return WebError(type=WebErrorType.EMPTY, message="Page returned empty content")


def result_card(
    *, title: str, url: str, favicon: Optional[str] = None, snippet: str = ""
) -> Dict[str, str]:
    """One WebSearch result card as the frontend reads it."""
    return {"title": title, "url": url, "favicon": favicon or "", "snippet": snippet}


def error_response(urls: List[str], err: WebError, provider: str) -> FetchResponse:
    """One call-level error fanned out over every URL in the batch."""
    return FetchResponse(
        results=[FetchResult(url=u, error=err) for u in urls], provider=provider
    )


def assemble_results(
    urls: List[str], by_url: Dict[str, FetchResult], provider: str
) -> FetchResponse:
    """Order per-URL results by the request; URLs the provider never
    mentioned come back as EMPTY errors."""
    results = [
        by_url.get(
            u,
            FetchResult(
                url=u,
                error=WebError(type=WebErrorType.EMPTY, message="No content returned for URL"),
            ),
        )
        for u in urls
    ]
    return FetchResponse(results=results, provider=provider)


def unsupported(req: "SearchRequest", supports: frozenset) -> Tuple[str, ...]:
    """The filters ``req`` sets that an adapter honouring ``supports`` cannot apply."""
    return tuple(name for name in req.requested() if name not in supports)


def site_operators(include: Tuple[str, ...] = (), exclude: Tuple[str, ...] = ()) -> str:
    """Domain filters as query operators, for engines that read ``site:``:
    ``(site:a OR site:b) -site:c``. Empty when neither is set."""
    parts: List[str] = []
    if len(include) == 1:
        parts.append(f"site:{include[0]}")
    elif include:
        parts.append("(" + " OR ".join(f"site:{d}" for d in include) + ")")
    parts.extend(f"-site:{d}" for d in exclude)
    return " ".join(parts)


def clip_text(text: str, limit: int) -> str:
    """Cut ``text`` to ``limit`` chars at a line or sentence end where one is
    near, marking the cut. Every result's text is paid for on every turn
    that carries it."""
    if len(text) <= limit:
        return text
    cut = text[:limit]
    end = max(cut.rfind(mark) for mark in ("\n", "。", ". ", "！", "？", "; "))
    if end >= limit * 0.6:
        cut = cut[: end + 1]
    return cut.rstrip() + " …"


def url_on_sites(url: str, sites: Tuple[str, ...]) -> bool:
    """Whether ``url`` is on one of ``sites``: a host covers its subdomains,
    a host/path entry also needs that path prefix on a segment boundary.
    The host matches case-insensitively, the path as written."""
    from urllib.parse import urlparse

    parsed = urlparse(url)
    host = (parsed.hostname or "").lower().removeprefix("www.")
    for site in sites:
        domain, _, path = site.partition("/")
        if host != domain and not host.endswith("." + domain):
            continue
        if not path or (parsed.path.lstrip("/") + "/").startswith(path.rstrip("/") + "/"):
            return True
    return False


def on_sites(url: str, req: "SearchRequest") -> bool:
    """Whether ``url`` passes the request's site filters: on an included
    site when any are named, and on no excluded one."""
    if req.include_domains and not url_on_sites(url, req.include_domains):
        return False
    return not (req.exclude_domains and url_on_sites(url, req.exclude_domains))


def has_provider_key(name: str) -> bool:
    """Whether provider ``name`` can be called: it needs no key, or its key is set."""
    import os

    spec = get_web_provider_spec(name)
    return spec is not None and (spec.env_key is None or bool(os.getenv(spec.env_key)))


def provider_key(name: str) -> str:
    """Provider ``name``'s API key, from the env var its manifest entry names,
    read per call. A missing key raises the retryable error the search
    service fails over on."""
    import os

    spec = get_web_provider_spec(name)
    env_key = spec.env_key if spec else None
    value = os.getenv(env_key) if env_key else None
    if not value:
        raise WebToolError(missing_key_error(f"{env_key or name + ' API key'} is not set"))
    return value


async def search_json(
    method: str,
    url: str,
    *,
    provider: str,
    headers: Optional[Mapping[str, str]] = None,
    json_body: Optional[Any] = None,
    params: Optional[Mapping[str, Any]] = None,
    timeout: float = 30.0,
    status_overrides: Optional[Mapping[int, WebErrorType]] = None,
) -> Dict[str, Any]:
    """One search API call, its JSON object body returned.

    Any failure, a body that is not a JSON object included, comes back as a
    normalized ``WebToolError`` the search service routes on;
    ``status_overrides`` maps a provider's own use of a status.
    """
    try:
        response = await _send(
            method, url, provider=provider, headers=headers,
            json_body=json_body, params=params, timeout=timeout,
        )
    except httpx.HTTPError as e:
        raise WebToolError(error_from_httpx(e, status_overrides=status_overrides)) from e
    try:
        data = response.json()
    except ValueError:
        data = None
    if not isinstance(data, dict):
        raise WebToolError(WebError(
            type=WebErrorType.PROVIDER_ERROR,
            message=f"{provider} returned a response that is not JSON",
            http_status=response.status_code,
            retryable=True,
        ))
    return data


def result_list(data: Mapping[str, Any], *path: str, provider: str) -> List[Any]:
    """The result collection at ``path`` in a search response.

    An empty list is a valid empty answer; a missing key or anything but a
    list means the response is not the shape the adapter reads, which is the
    provider's failure rather than "no results".
    """
    node: Any = data
    for key in path:
        node = node.get(key) if isinstance(node, Mapping) else None
    if not isinstance(node, list):
        raise WebToolError(WebError(
            type=WebErrorType.PROVIDER_ERROR,
            message=f"{provider} returned no result list",
            retryable=True,
        ))
    return node


def texts(values: Any) -> Tuple[str, ...]:
    """The non-empty strings in a vendor's list of text (excerpts,
    highlights), which can hold nulls."""
    if not isinstance(values, (list, tuple)):
        return ()
    return tuple(v for v in values if isinstance(v, str) and v)
