"""Shared market-data keywords and backward-compatible spellings."""

import asyncio
from typing import Any

from mcp_servers._bootstrap import MCPServer

# Older workspace scripts and already-generated clients use the left-hand names.
# Keep one public signature, including required arguments, on both transports.
_COMMON = {
    "ticker": "symbol",
    "tickers": "symbols",
    "from_date": "start_date",
    "to_date": "end_date",
    "timeframe": "interval",
    "frequency": "interval",
    "asset_type": "asset_class",
}
_ALIASES = {
    "get_options_chain": {
        "underlying_ticker": "symbol",
        "underlying": "symbol",
        "underlying_symbol": "symbol",
        "strike_price_gte": "strike_min",
        "strike_price_lte": "strike_max",
        "min_strike": "strike_min",
        "max_strike": "strike_max",
        "option_type": "contract_type",
    },
    "get_options_prices": {"options_ticker": "symbol", "option_symbol": "symbol"},
    "get_options_snapshot": {"options_tickers": "symbols"},
    "get_economic_indicator": {"name": "indicator"},
    "get_technical_indicator": {"period": "lookback", "time_period": "lookback"},
    "get_institutional_holders": {"period": "quarter_end"},
    "get_manager_holdings": {"period": "quarter_end"},
    "get_ownership_breakdown": {"period": "quarter_end"},
    "get_earnings_calendar": {"start": "start_date", "end": "end_date"},
    "get_sector_info": {"sector_key": "sector"},
    "get_industry_info": {"industry_key": "industry"},
    "get_stock_history": {"start": "start_date", "end": "end_date"},
    **{name: {"quarterly": "period"} for name in (
        "get_income_statement", "get_balance_sheet", "get_cash_flow", "compare_financials"
    )},
    "get_multiple_stocks_history": {"start": "start_date", "end": "end_date"},
    "get_news": {"count": "limit"},
    "screen_stocks": {"count": "limit"},
    "search_tickers": {"max_results": "limit"},
}


class MarketDataServer(MCPServer):
    """Validate names before SDK argument coercion can discard a date or filter."""

    compact_note: str | None = None

    async def list_tools(self):
        tools = await super().list_tools()
        keys = {}
        for tool in tools:
            # SDK 1.x on warm computers still spells the field inputSchema.
            schema = (
                tool.input_schema if hasattr(tool, "input_schema") else tool.inputSchema
            )
            allowed = set(schema["properties"])
            candidates = _COMMON | _ALIASES.get(tool.name, {})
            aliases = {
                k: v for k, v in candidates.items() if v in allowed and k not in allowed
            }
            keys[tool.name] = (allowed, aliases)
            schema["additionalProperties"] = False
            if self.compact_note:
                schema["x-compact-note"] = self.compact_note
            if aliases:
                schema["x-argument-aliases"] = aliases
            if tool.name == "get_options_snapshot":
                schema["x-legacy-csv"] = "symbols"
        self._argument_keys = keys
        return tools

    async def call_tool(self, name: str, arguments: dict[str, Any], *args, **kwargs):
        if not hasattr(self, "_argument_keys"):
            await self.list_tools()
        if name in self._argument_keys:
            allowed, aliases = self._argument_keys[name]
            arguments = dict(arguments)
            for old, new in aliases.items():
                if old in arguments:
                    if new in arguments:
                        raise ValueError(f"Pass only {new}, not both {old} and {new}.")
                    arguments[new] = arguments.pop(old)
            if unknown := arguments.keys() - allowed:
                raise ValueError(
                    f"Unexpected arguments {sorted(unknown)} for {name}. Expected {sorted(allowed)}."
                )
            if name == "get_options_snapshot" and isinstance(
                arguments.get("symbols"), str
            ):
                arguments["symbols"] = arguments["symbols"].split(",")
        return await super().call_tool(name, arguments, *args, **kwargs)


# A vendor counts calls by the minute, so a refused call is asked again for just
# over one, which leaves room in the client's 120 s for a call.
_LIMIT_MAX_WAIT_S = 75.0
_LIMIT_PAUSES_S = (2.0, 4.0, 8.0, 16.0, 30.0)


def _rate_limited(result: Any) -> bool:
    return isinstance(result, dict) and result.get("error") == "rate_limited"


class NormalizedMarketServer(MarketDataServer):
    """Apply a single data contract to LangAlpha's four market-data servers.

    Calls overlap (``concurrent_calls`` in the bundle's ``plugin.json``), so a
    wide fetch can reach a vendor's rate limit that calls made in turn stayed
    under. A call refused then waits the limit out here and is asked again, one
    such call at a time, so the fetch gets every answer it got before. Calls
    made in turn are refused as they come. A tool here must only read, since it
    may run again.
    """

    compact_note = (
        "Returns {data, units, ...} or {error, detail}. data is a list unless marked →. "
        "Fields use snake_case. Rates, yields, returns, growth and IV are fractions (0.05 = 5%). "
        "Amounts and counts are absolute. Check `units` for exceptions. "
        "Native reports already show percentages. "
        "For batch reads, keep successes. On rate_limited, skip the item if retry_after_seconds "
        "is set. Otherwise retry only that item once without sleeping. Report missing items."
    )

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # One mark for each call here now, set once another call was here too.
        self._here: set[asyncio.Event] = set()
        self._asking_again = asyncio.Lock()
        # When a refused call last got through, so the next need not pause.
        self._got_through = float("-inf")
        # A whole wait was not enough, as with a spent daily quota or far more
        # calls than the vendor takes: until then, a refusal is returned at once.
        self._stands_until = float("-inf")

    async def _within_limit(self, call):
        overlapped = asyncio.Event()
        self._here.add(overlapped)
        if len(self._here) > 1:
            for each in self._here:
                each.set()
        try:
            result = await call()
            if overlapped.is_set() and _rate_limited(result):
                result = await self._ask_again(call, result)
            return result
        finally:
            self._here.discard(overlapped)

    async def _ask_again(self, call, refusal):
        """The call's answer, or its last refusal once ``_LIMIT_MAX_WAIT_S`` is up."""
        clock = asyncio.get_running_loop().time
        refused_at = clock()
        give_up = refused_at + _LIMIT_MAX_WAIT_S
        try:
            async with asyncio.timeout_at(give_up) as bound, self._asking_again:
                for pause in _LIMIT_PAUSES_S:
                    if clock() < self._stands_until:
                        return refusal
                    if self._got_through >= refused_at:
                        pause = 0.0
                    # Its own hint holds even so: a server can have two vendors.
                    until = refused_at + (refusal.get("retry_after_seconds") or 0)
                    pause = max(pause, until - clock())
                    if clock() + pause > give_up:
                        break
                    if pause > 0:
                        await asyncio.sleep(pause)
                    result = await call()
                    if not _rate_limited(result):
                        self._got_through = clock()
                        return result
                    refusal, refused_at = result, clock()
        except TimeoutError:
            if not bound.expired():
                raise
        if self._got_through < refused_at:
            self._stands_until = clock() + _LIMIT_MAX_WAIT_S
        return refusal

    def tool(self, *args, **kwargs):
        import inspect
        from functools import wraps

        from data_client.market_units import market_output

        register = super().tool(*args, **kwargs)

        def publish(fn):
            @wraps(fn)
            async def normalized(*args, **kwargs):
                return market_output(
                    fn.__name__, await self._within_limit(lambda: fn(*args, **kwargs))
                )

            # Resolve forward references in the provider's module for both SDKs.
            normalized.__signature__ = inspect.signature(fn, eval_str=True)
            normalized.__annotations__ = inspect.get_annotations(fn, eval_str=True)
            register(normalized)
            return normalized

        return publish
