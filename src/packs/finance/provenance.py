"""The sources finance's tools read, for the turn's provenance."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

from ptc_agent.agent.provenance import (
    ProvenanceSource,
    fingerprint_result_with_body,
    redact_args,
)
from ptc_agent.agent.provenance.trace import new_record_id, now_iso

if TYPE_CHECKING:
    from ptc_agent.agent.parts import ProvenanceExtractor

# Market tools whose identifier is a single symbol-bearing arg.
_MARKET_SYMBOL_ARGS = ("symbol", "underlying")

# Market tool -> data-kind slug. Set as ProvenanceSource.detail on symbol-bearing
# rows so the Sources panel can group by ticker yet still distinguish, in a
# hover, which data products that ticker was accessed through (a single AAPL row
# may cover both company_overview and daily_prices). The slug is i18n-mapped by
# the frontend; symbol-less tools (screen_stocks, get_market_movers) already
# surface their tool name as the identifier.
_MARKET_DATA_KINDS = {
    "get_company_overview": "company_overview",
    "get_daily_prices": "daily_prices",
    "get_options_chain": "options_chain",
    "get_quote": "quote",
    # Symbol-bearing only when the caller passes an explicit `indices` list;
    # the no-arg form stays keyed by tool name (detail guard below).
    "get_market_overview": "market_overview",
}

# Market-data tools that all share extract_market_data. A superset of
# _MARKET_DATA_KINDS: it also covers the symbol-less ones (screen/movers/overview).
_MARKET_DATA_TOOLS = (
    "get_daily_prices",
    "get_company_overview",
    "get_market_overview",
    "screen_stocks",
    "get_options_chain",
    "get_market_movers",
    "get_quote",
)


def extract_sec_filing(request: Any, result: Any) -> Iterator[ProvenanceSource]:
    """One source per 8-K filing, else the top-level 10-K/10-Q source_url."""
    artifact = getattr(result, "artifact", None)
    if not isinstance(artifact, dict):
        return
    tool_call_id = request.tool_call.get("id")
    timestamp = now_iso()
    symbol = artifact.get("symbol")
    filings = artifact.get("filings")

    if isinstance(filings, list) and filings:
        for filing in filings:
            if not isinstance(filing, dict):
                continue
            url = filing.get("source_url")
            if not url:
                continue
            sha256, size, snippet, body = fingerprint_result_with_body(filing)
            yield ProvenanceSource(
                record_id=new_record_id(),
                source_type="sec_filing",
                identifier=url,
                timestamp=timestamp,
                title=symbol,
                provider="edgar",
                tool_call_id=tool_call_id,
                args=redact_args(request.tool_call.get("args")),
                result_sha256=sha256,
                result_size=size,
                result_snippet=snippet,
                result_body=body,
            )
        return

    source_url = artifact.get("source_url")
    if not source_url:
        return
    sha256, size, snippet, body = fingerprint_result_with_body(artifact)
    yield ProvenanceSource(
        record_id=new_record_id(),
        source_type="sec_filing",
        identifier=source_url,
        timestamp=timestamp,
        title=symbol,
        provider="edgar",
        tool_call_id=tool_call_id,
        args=redact_args(request.tool_call.get("args")),
        result_sha256=sha256,
        result_size=size,
        result_snippet=snippet,
        result_body=body,
    )


def extract_market_data(request: Any, result: Any) -> Iterator[ProvenanceSource]:
    """One source per symbol; identifier from symbol/underlying/indices arg."""
    args = request.tool_call.get("args") or {}
    tool_name = request.tool_call.get("name")
    tool_call_id = request.tool_call.get("id")
    timestamp = now_iso()

    identifiers: list[str] = []
    for key in _MARKET_SYMBOL_ARGS:
        value = args.get(key)
        if isinstance(value, str) and value:
            identifiers.append(value)
    indices = args.get("indices")
    if isinstance(indices, list):
        identifiers.extend(str(i) for i in indices if i)
    elif isinstance(indices, str) and indices:
        identifiers.append(indices)
    symbols = args.get("symbols")
    if isinstance(symbols, list):
        identifiers.extend(str(s).upper() for s in symbols if s)

    # No symbol arg (e.g. get_market_overview with no explicit indices,
    # screen_stocks, get_market_movers): record one source keyed by the
    # tool name.
    if not identifiers:
        identifiers = [tool_name]

    # Only tag a data-kind when we have real ticker(s); for symbol-less tools
    # identifiers is just [tool_name], so a kind label would duplicate it.
    # Guarding on identifiers (not args truthiness) stays correct even if a
    # symbol-less tool is later added to _MARKET_DATA_KINDS.
    detail = _MARKET_DATA_KINDS.get(tool_name) if identifiers != [tool_name] else None

    artifact = getattr(result, "artifact", None)
    fingerprint_target = (
        artifact if artifact is not None else getattr(result, "content", result)
    )
    sha256, size, snippet, body = fingerprint_result_with_body(fingerprint_target)
    for identifier in identifiers:
        yield ProvenanceSource(
            record_id=new_record_id(),
            source_type="market_data",
            identifier=identifier,
            timestamp=timestamp,
            detail=detail,
            provider="market_data_proxy",
            tool_call_id=tool_call_id,
            args=redact_args(args),
            result_sha256=sha256,
            result_size=size,
            result_snippet=snippet,
            result_body=body,
        )


EXTRACTORS: Mapping[str, ProvenanceExtractor] = MappingProxyType(
    {
        "get_sec_filing": extract_sec_filing,
        **dict.fromkeys(_MARKET_DATA_TOOLS, extract_market_data),
    }
)
