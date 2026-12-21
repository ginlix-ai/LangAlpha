"""The ownership tools' answers, built once for every source: the two 13F tools (get_institutional_holders,
get_manager_holdings), get_mutual_fund_holders, get_proposed_insider_sales, get_insider_roster and
get_ownership_breakdown.

A source hands over ranked rows; this module owns what the agent sees: the caps, the envelope and its paging
echo (``holders_total``/``positions_total``/``notices_total``, ``offset``, ``next_offset``, ``build``), the row
fields, a manager named by CIK or by name, and the errors (``rebuilt`` for a page of a replaced build; a route's own
``detail``, a not-ready 503's included, word for word). Every source is read through an ``OwnershipReader``, the
``*_v2`` route calls of LangAlpha Data: ``LangAlphaDataMCPClient``, LangAlpha Data's own MCP server, or, in the open-source
build without LangAlpha Data, a reader that answers them from FMP and EDGAR in the routes' shapes and raises
``SourceError`` for its own failures.
"""

from __future__ import annotations

import calendar
import re
from collections.abc import Awaitable, Callable
from datetime import date
from typing import Any, Optional, Protocol

import httpx

from mcp_servers._envelope import error_from_upstream, make_error, make_response, page_error
from src.data_client.retry import retry_after

HOLDERS_MOST = 500
POSITIONS_MOST = 5000
HOLDER_FIELDS = (
    "holder", "filer_cik", "shares", "value", "pctheld", "pctchange", "value_status", "filing_date", "accession", "url",
)
POSITION_FIELDS = (
    "ticker", "issuer", "cusip", "title_class", "sh_prn", "put_call", "shares", "value", "value_status", "weight",
    "change", "shares_prior", "accession",
)
FUND_HOLDERS_MOST = 500
NOTICES_MOST = 100
FUND_HOLDER_FIELDS = (
    "fund", "series_id", "registrant", "shares", "value", "pctheld", "pct_of_fund", "pctchange", "date_reported",
    "filing_date", "accession", "url",
)
NOTICE_FIELDS = (
    "filing_date", "seller", "seller_cik", "relationship", "security_class", "shares_to_sell", "market_value",
    "approx_sale_date", "plan_adoption_date", "acquired", "sold_past_3_months", "accession", "url", "form", "amends",
)
ROSTER_FIELDS = (
    "name", "owner_cik", "relationship", "officer_title", "shares_direct", "as_of_direct", "shares_indirect",
    "as_of_indirect", "indirect_detail", "latest_transaction", "latest_transaction_date", "latest_filing_date", "url",
)
BREAKDOWN_FIELDS = (
    "insiders_pct", "institutions_pct", "institutions_float_pct", "institutions_count", "insider_shares",
    "institution_shares", "shares_outstanding", "shares_outstanding_date",
)
CANDIDATES = 20
_COUNTS = (
    "shares", "value", "shares_prior", "shares_to_sell", "market_value", "shares_direct", "shares_indirect",
    "institutions_count", "insider_shares", "institution_shares", "shares_outstanding",
)
_CIK = re.compile(r"\d{1,10}")
_FAILED = "ownership data request failed; a retry may succeed"
_REBUILT = "the build passed was replaced since the last page; start again at offset 0 with "


class OwnershipReader(Protocol):
    """LangAlpha Data's ownership routes as calls: each returns the route's JSON body, None for its 404, and raises
    httpx.HTTPStatusError for any other failing status (409 when a passed build was replaced) or SourceError."""

    async def get_holders_page_v2(self, instrument_key: str, *, period: Optional[str], limit: int, offset: int,
                                  build: Optional[str]) -> Optional[dict[str, Any]]: ...

    async def find_filers_v2(self, name: str, *, period: Optional[str]) -> Optional[dict[str, Any]]: ...

    async def get_filer_holdings_v2(self, cik: int, *, period: Optional[str], limit: int, offset: int,
                                    build: Optional[str]) -> Optional[dict[str, Any]]: ...

    async def get_fund_holders_page_v2(self, instrument_key: str, *, limit: int, offset: int,
                                       build: Optional[str]) -> Optional[dict[str, Any]]: ...

    async def get_form144_page_v2(self, instrument_key: str, *, limit: int, offset: int,
                                  build: Optional[str]) -> Optional[dict[str, Any]]: ...

    async def get_insider_roster_v2(self, instrument_key: str) -> Optional[dict[str, Any]]: ...

    async def get_ownership_breakdown_v2(self, instrument_key: str, *,
                                         period: Optional[str]) -> Optional[dict[str, Any]]: ...


class SourceError(Exception):
    """A reader's own failure, already worded for the agent: route_error answers its code and detail."""

    def __init__(self, code: str, detail: str, *, retry_after_seconds: int | None = None) -> None:
        super().__init__(detail)
        self.code, self.detail = code, detail
        self.retry_after_seconds = retry_after_seconds


# -- periods -----------------------------------------------------------------


def quarter_end(value: Optional[str]) -> Optional[str]:
    """*value* as a 13F period ("YYYY-MM-DD" ending a calendar quarter); ValueError naming it otherwise."""
    if value is None:
        return None
    try:
        day = date.fromisoformat(value)
    except ValueError:
        raise ValueError(f"quarter_end must be a quarter-end date \"YYYY-MM-DD\", not {value!r}") from None
    if day.month not in (3, 6, 9, 12) or day.day != calendar.monthrange(day.year, day.month)[1]:
        raise ValueError(f'quarter_end must be a quarter end such as "2026-06-30", not {value!r}')
    return day.isoformat()


# -- answers -----------------------------------------------------------------


def _num(value: Any) -> Any:
    """A whole float as an int (shares 1500.0 as 1500), so every source's counts read alike."""
    return int(value) if isinstance(value, float) and value.is_integer() else value


def _record(row: dict[str, Any], fields: tuple[str, ...]) -> dict[str, Any]:
    return {k: _num(row.get(k)) if k in _COUNTS else row.get(k) for k in fields}


def holders_answer(
    rows: list[dict[str, Any]], *, symbol: str, period: Optional[str], build: Optional[str], total: int,
    offset: int, next_offset: Optional[int], source: str,
) -> dict[str, Any]:
    return make_response(
        [_record(r, HOLDER_FIELDS) for r in rows], source=source, symbol=symbol, period=period, quarter_end=period,
        build=build, holders_total=total, offset=offset, next_offset=next_offset,
    )


def manager_answer(
    rows: list[dict[str, Any]], *, manager: Optional[str], filer_cik: str, period: Optional[str],
    build: Optional[str], filing_date: Optional[str], url: Optional[str], prior_url: Optional[str], total: int,
    offset: int, next_offset: Optional[int], source: str,
) -> dict[str, Any]:
    return make_response(
        [_record(r, POSITION_FIELDS) for r in rows], source=source, manager=manager, filer_cik=filer_cik,
        period=period, quarter_end=period, build=build, filing_date=filing_date, url=url, prior_url=prior_url, positions_total=total,
        offset=offset, next_offset=next_offset,
    )


def notices_answer(
    rows: list[dict[str, Any]], *, symbol: str, build: Optional[str], total: int, offset: int,
    next_offset: Optional[int], covered_from: Optional[str], source: str,
) -> dict[str, Any]:
    """The notices' envelope; ``covered_from`` only while the source still loads notices older than it."""
    return make_response(
        [_record(r, NOTICE_FIELDS) for r in rows], source=source, symbol=symbol, build=build, notices_total=total,
        offset=offset, next_offset=next_offset, **({"covered_from": covered_from} if covered_from else {}),
    )


def no_report(manager: str, period: Optional[str]) -> dict[str, Any]:
    when = f"for {period}" if period else "for that quarter"
    return make_error(
        "not_found",
        f"manager {manager!r} reported no 13F holdings {when}: it filed no report, or one listing no positions; "
        "pass another quarter_end, or check that the manager files Form 13F",
        manager=manager,
    )


def unreadable(manager: str, period: Optional[str], url: str) -> dict[str, Any]:
    when = f"for {period}" if period else "for that quarter"
    return make_error(
        "upstream_error",
        f"the 13F holdings report {when} could not be read, so its positions are unknown and a retry now will not help; "
        f"the filing is at {url}",
        manager=manager,
    )


def ambiguous(manager: str, candidates: list[dict[str, Any]], total: int) -> dict[str, Any]:
    """``invalid_argument`` listing the managers a name matches, each as ``{manager, filer_cik}``."""
    listed = [{"manager": c.get("filer_name"), "filer_cik": c.get("filer_cik")} for c in candidates[:CANDIDATES]]
    more = f", the first {len(listed)} listed" if total > len(listed) else ""
    return make_error(
        "invalid_argument",
        f"manager {manager!r} matches {total} 13F filers{more}; pass one's filer_cik as manager",
        manager=manager, candidates=listed,
    )


def route_error(exc: Exception, *, periodic: bool = True, **context: Any) -> dict[str, Any]:
    """A reader's failure: a SourceError's own code and detail; ``rebuilt`` for a route's 409 (the page's build
    was replaced; *periodic* when the read takes a period to keep); else the status's code with the route's own
    detail word for word, which a 503 keeps only when the route marks it ``not_ready`` (its ``NotReady`` hint,
    written for the agent); any other failure is ``upstream_error``."""
    if isinstance(exc, SourceError):
        if exc.retry_after_seconds is not None:
            context["retry_after_seconds"] = exc.retry_after_seconds
        return make_error(exc.code, exc.detail, **context)
    if not isinstance(exc, httpx.HTTPStatusError):
        return make_error("upstream_error", _FAILED, **context)
    status = exc.response.status_code
    if status == 409:
        return make_error("rebuilt", _REBUILT + ("the same quarter_end and no build" if periodic else "no build"), **context)
    try:
        body = exc.response.json()
    except Exception:  # noqa: BLE001 - a body that is not the route's JSON
        body = None
    body = body if isinstance(body, dict) else {}
    detail = body.get("detail")
    if not isinstance(detail, str) or (status == 503 and body.get("reason") != "not_ready"):
        detail = f"ownership data request failed ({status})" + ("; a retry may succeed" if status >= 500 else "")
    wait = retry_after(exc.response.headers.get("Retry-After")) if status == 429 else None
    return error_from_upstream(detail, status=status, retry_after=wait, **context)


# -- LangAlpha Data's routes -------------------------------------------------


async def holders_from_route(
    reader: OwnershipReader, instrument_key: str, symbol: str, *, period: Optional[str], limit: int, offset: int,
    build: Optional[str],
) -> dict[str, Any]:
    if (refused := page_error(limit, offset, HOLDERS_MOST, symbol=symbol)) is not None:
        return refused
    try:
        period = quarter_end(period)
    except ValueError as exc:
        return make_error("invalid_argument", str(exc), symbol=symbol)
    body, error = await _route_body(
        lambda: reader.get_holders_page_v2(instrument_key, period=period, limit=limit, offset=offset, build=build),
        symbol, period=period, what="13F holders are",
    )
    if error is not None:
        return error
    return holders_answer(
        body.get("rows") or [], symbol=symbol, period=body.get("period", period), build=body.get("build"),
        total=body.get("total", 0), offset=offset, next_offset=body.get("next_offset"),
        source=body.get("publisher") or "sec",
    )


async def manager_cik(
    find: Callable[[str], Awaitable[Optional[dict[str, Any]]]], manager: str,
) -> tuple[Optional[int], Optional[dict[str, Any]]]:
    """The filer CIK *manager* names, as digits ("1067983" or "0001067983") or by name through *find* (a name to
    ``{rows, total}`` of ``{filer_cik, filer_name}``), or the error to answer instead: ``not_found`` for no
    match, ``invalid_argument`` with the candidates for several."""
    text = manager.strip()
    if _CIK.fullmatch(text):
        return int(text), None
    try:
        body = await find(text) or {}
    except Exception as exc:  # noqa: BLE001
        return None, route_error(exc, manager=manager)
    rows = body.get("rows") or []
    total = body.get("total", len(rows))
    if not rows:
        return None, make_error(
            "not_found",
            f"no 13F filer is named {manager!r}; pass the manager's SEC CIK, or fewer words of its name as filed",
            manager=manager,
        )
    if total > 1:
        return None, ambiguous(manager, rows, total)
    return int(rows[0]["filer_cik"]), None


async def manager_from_route(
    reader: OwnershipReader, manager: str, *, period: Optional[str], limit: int, offset: int, build: Optional[str],
) -> dict[str, Any]:
    if (refused := page_error(limit, offset, POSITIONS_MOST, manager=manager)) is not None:
        return refused
    try:
        period = quarter_end(period)
    except ValueError as exc:
        return make_error("invalid_argument", str(exc), manager=manager)
    cik, error = await manager_cik(lambda text: reader.find_filers_v2(text, period=period), manager)
    if error is not None:
        return error
    try:
        body = await reader.get_filer_holdings_v2(
            cik, period=period, limit=limit, offset=offset, build=build
        )
    except Exception as exc:  # noqa: BLE001
        return route_error(exc, manager=manager)
    if body is None:  # the route's 404: the store holds no complete report set for the quarter
        when = period or "the latest quarter past its filing deadline"
        return make_error("not_found", f"no 13F holdings are stored for {when}", manager=manager)
    if not body.get("total"):
        if body.get("unreadable_url"):  # a report filed for the quarter could not be read, and no other lists a position
            return unreadable(manager, body.get("period") or period, body["unreadable_url"])
        if not (body.get("url") or body.get("filing_date")):  # no report names it: an empty page is a filed empty report
            return no_report(manager, body.get("period") or period)
    return manager_answer(
        body.get("rows") or [], manager=body.get("filer_name"), filer_cik=body.get("cik") or f"{cik:010d}",
        period=body.get("period"), build=body.get("build"), filing_date=body.get("filing_date"), url=body.get("url"),
        prior_url=body.get("prior_url"), total=body.get("total") or 0, offset=offset,
        next_offset=body.get("next_offset"),
        source=body.get("publisher") or "sec",
    )


def _unstored(symbol: str, period: Optional[str] = None, what: str = "SEC ownership data is") -> dict[str, Any]:
    """``not_found`` for a route's 404 (a period it refuses, or a symbol it does not know): no *what* stored."""
    detail = (
        f"no {what} stored for {symbol} for {period}; pass another quarter_end, or check that {symbol} is "
        f"a US-listed ticker" if period
        else f"no {what} stored for {symbol}; check that it is a US-listed ticker"
    )
    return make_error("not_found", detail, symbol=symbol)


async def _route_body(
    read: Callable[[], Awaitable[Optional[dict[str, Any]]]], symbol: str, *, period: Optional[str] = None,
    periodic: bool = True, what: str = "SEC ownership data is",
) -> tuple[Optional[dict[str, Any]], Optional[dict[str, Any]]]:
    """*read*'s route body, or the error to answer instead: the reader's own failure (``route_error``), or
    ``not_found`` for its 404, naming *what* is missing and the *period* asked for."""
    try:
        body = await read()
    except Exception as exc:  # noqa: BLE001
        return None, route_error(exc, periodic=periodic, symbol=symbol)
    if body is None:
        return None, _unstored(symbol, period, what)
    return body, None


async def fund_holders_from_route(
    reader: OwnershipReader, instrument_key: str, symbol: str, *, limit: int, offset: int, build: Optional[str],
) -> dict[str, Any]:
    if (refused := page_error(limit, offset, FUND_HOLDERS_MOST, symbol=symbol)) is not None:
        return refused
    body, error = await _route_body(
        lambda: reader.get_fund_holders_page_v2(instrument_key, limit=limit, offset=offset, build=build), symbol,
        periodic=False,
    )
    if error is not None:
        return error
    return make_response(
        [_record(r, FUND_HOLDER_FIELDS) for r in body.get("rows") or []], source=body.get("publisher") or "sec",
        symbol=symbol, build=body.get("build"), holders_total=body.get("total", 0), offset=offset,
        next_offset=body.get("next_offset"),
    )


async def notices_from_route(
    reader: OwnershipReader, instrument_key: str, symbol: str, *, limit: int, offset: int, build: Optional[str],
) -> dict[str, Any]:
    if (refused := page_error(limit, offset, NOTICES_MOST, symbol=symbol)) is not None:
        return refused
    body, error = await _route_body(
        lambda: reader.get_form144_page_v2(instrument_key, limit=limit, offset=offset, build=build), symbol,
        periodic=False,
    )
    if error is not None:
        return error
    return notices_answer(
        body.get("rows") or [], symbol=symbol, build=body.get("build"), total=body.get("total", 0), offset=offset,
        next_offset=body.get("next_offset"), covered_from=body.get("covered_from"),
        source=body.get("publisher") or "sec",
    )


async def roster_from_route(reader: OwnershipReader, instrument_key: str, symbol: str) -> dict[str, Any]:
    body, error = await _route_body(lambda: reader.get_insider_roster_v2(instrument_key), symbol)
    if error is not None:
        return error
    return make_response(
        [_record(r, ROSTER_FIELDS) for r in body.get("rows") or []], source=body.get("publisher") or "sec",
        symbol=symbol,
    )


async def breakdown_from_route(
    reader: OwnershipReader, instrument_key: str, symbol: str, *, period: Optional[str],
) -> dict[str, Any]:
    try:
        period = quarter_end(period)
    except ValueError as exc:
        return make_error("invalid_argument", str(exc), symbol=symbol)
    body, error = await _route_body(
        lambda: reader.get_ownership_breakdown_v2(instrument_key, period=period), symbol, period=period
    )
    if error is not None:
        return error
    if not body.get("data"):
        return _unstored(symbol, period)
    return make_response(
        _record(body["data"], BREAKDOWN_FIELDS), source=body.get("publisher") or "sec", symbol=symbol,
        period=body.get("period", period), quarter_end=body.get("period", period),
    )

