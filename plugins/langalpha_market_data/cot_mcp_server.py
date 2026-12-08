#!/usr/bin/env python3
"""COT MCP Server.

Weekly futures positioning from the CFTC's Commitments of Traders reports:
who is long and short a futures market, and how crowded the speculative side
is against its own history. Public data, no key.

Tools:
- get_cot_positioning: Weekly speculator / commercial positioning for one market

Read from the CFTC's yearly history files rather than its Socrata JSON API:
the API refuses many hosts outright (403), while the files are served to any
client and are updated each Friday with the week's report.
"""

# NOTE: Tool docstrings in this file are hand-tuned agent prompt surface (parsed
# into agent prompts and generated sandbox wrappers) and are content-pinned by
# tests/unit/mcp_servers/test_agent_contract.py. Read mcp_servers/AGENT_CONTRACT.md
# before editing; intentional changes must regenerate agent_docstring_lock.json.

from __future__ import annotations

try:
    from _bootstrap import MCPServer  # script launch: mcp_servers/ is sys.path[0]
except ModuleNotFoundError:  # imported as a package module (tests)
    from mcp_servers._bootstrap import MCPServer

import asyncio
import csv
import io
import time
import zipfile
from datetime import date
from typing import Any, Optional

import httpx

from mcp_servers._envelope import make_error, make_response
from mcp_servers._schemas import (
    NULLABLE_STR,
    OBJECT,
    RECORDS,
    STR,
    described,
    envelope_schema,
    output_model,
)


mcp = MCPServer("COTMCP")

_SOURCE = "cftc"
_HISTORY_URL = "https://www.cftc.gov/files/dea/history/{name}_{year}.zip"
_REPORT_PAGE = "https://www.cftc.gov/MarketReports/CommitmentsofTraders/index.htm"
# The CFTC's edge refuses requests that carry no browser-like agent string.
_HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; langalpha-cot/1.0)"}

# Two report families. Commodities are split into producers, swap dealers and
# managed money (the speculators); financial futures into dealers, asset
# managers and leveraged funds (the speculators).
_REPORTS = {
    "disaggregated": {
        "file": "fut_disagg_txt",
        "spec_group": "managed_money",
        "spec_long": "M_Money_Positions_Long_All",
        "spec_short": "M_Money_Positions_Short_All",
        "commercial_long": ("Prod_Merc_Positions_Long_All", "Swap_Positions_Long_All"),
        "commercial_short": ("Prod_Merc_Positions_Short_All", "Swap__Positions_Short_All"),
        "commercial_group": "producers_and_swap_dealers",
        "real_money_long": None,
        "real_money_short": None,
    },
    "financial": {
        "file": "fut_fin_txt",
        "spec_group": "leveraged_funds",
        "spec_long": "Lev_Money_Positions_Long_All",
        "spec_short": "Lev_Money_Positions_Short_All",
        "commercial_long": ("Dealer_Positions_Long_All",),
        "commercial_short": ("Dealer_Positions_Short_All",),
        "commercial_group": "dealers",
        "real_money_long": "Asset_Mgr_Positions_Long_All",
        "real_money_short": "Asset_Mgr_Positions_Short_All",
    },
}

# Market name -> (CFTC contract code, report family, how the futures map to the
# name a trader quotes). Codes checked against the 2026 history files.
_MARKETS: dict[str, tuple[str, str, str]] = {
    "gold": ("088691", "disaggregated", "COMEX gold futures; long = long gold (XAUUSD)"),
    "silver": ("084691", "disaggregated", "COMEX silver futures; long = long silver (XAGUSD)"),
    "platinum": ("076651", "disaggregated", "NYMEX platinum futures"),
    "copper": ("085692", "disaggregated", "COMEX copper futures"),
    "wti": ("067651", "disaggregated", "NYMEX WTI crude oil futures"),
    "natgas": ("023651", "disaggregated", "NYMEX Henry Hub natural gas futures"),
    "wheat": ("001602", "disaggregated", "CBOT SRW wheat futures"),
    "corn": ("002602", "disaggregated", "CBOT corn futures"),
    "soybeans": ("005602", "disaggregated", "CBOT soybean futures"),
    "sugar": ("080732", "disaggregated", "ICE sugar No. 11 futures"),
    "eur": ("099741", "financial", "CME euro futures; long = long EURUSD"),
    "gbp": ("096742", "financial", "CME pound futures; long = long GBPUSD"),
    "aud": ("232741", "financial", "CME Australian dollar futures; long = long AUDUSD"),
    "nzd": ("112741", "financial", "CME New Zealand dollar futures; long = long NZDUSD"),
    "jpy": ("097741", "financial", "CME yen futures; long = long yen = SHORT USDJPY"),
    "chf": ("092741", "financial", "CME Swiss franc futures; long = long franc = SHORT USDCHF"),
    "cad": ("090741", "financial", "CME Canadian dollar futures; long = long CAD = SHORT USDCAD"),
    "mxn": ("095741", "financial", "CME peso futures; long = long peso = SHORT USDMXN"),
    "dxy": ("098662", "financial", "ICE US dollar index futures; long = long USD"),
    "sp500": ("13874A", "financial", "CME E-mini S&P 500 futures"),
    "nasdaq100": ("209742", "financial", "CME E-mini Nasdaq-100 futures"),
    "russell2000": ("239742", "financial", "CME E-mini Russell 2000 futures"),
    "dow": ("124603", "financial", "CBOT mini Dow ($5) futures"),
    "ust2y": ("042601", "financial", "CBOT 2-year Treasury note futures; long = long price = short yield"),
    "ust5y": ("044601", "financial", "CBOT 5-year Treasury note futures; long = long price = short yield"),
    "ust10y": ("043602", "financial", "CBOT 10-year Treasury note futures; long = long price = short yield"),
    "ustbond": ("020601", "financial", "CBOT Treasury bond futures; long = long price = short yield"),
    "vix": ("1170E1", "financial", "CBOE VIX futures"),
    "bitcoin": ("133741", "financial", "CME bitcoin futures"),
}

# Spellings traders use for the same markets.
_ALIASES = {
    "xauusd": "gold", "xau": "gold", "gc": "gold",
    "xagusd": "silver", "xag": "silver", "si": "silver",
    "xptusd": "platinum", "hg": "copper",
    "cl": "wti", "crude": "wti", "oil": "wti", "usoil": "wti",
    "ng": "natgas", "naturalgas": "natgas",
    "eurusd": "eur", "6e": "eur", "gbpusd": "gbp", "6b": "gbp",
    "audusd": "aud", "6a": "aud", "nzdusd": "nzd", "6n": "nzd",
    "usdjpy": "jpy", "6j": "jpy", "usdchf": "chf", "6s": "chf",
    "usdcad": "cad", "6c": "cad", "usdmxn": "mxn", "6m": "mxn",
    "dx": "dxy", "usd": "dxy", "usdx": "dxy",
    "es": "sp500", "spx": "sp500", "s&p500": "sp500",
    "nq": "nasdaq100", "ndx": "nasdaq100", "nasdaq": "nasdaq100",
    "rty": "russell2000", "russell": "russell2000",
    "ym": "dow", "djia": "dow",
    "zt": "ust2y", "zf": "ust5y", "zn": "ust10y", "zb": "ustbond",
    "btc": "bitcoin", "btcusd": "bitcoin",
}

_CODES = {code: (name, report, note) for name, (code, report, note) in _MARKETS.items()}

_MIN_WEEKS, _MAX_WEEKS = 4, 260
# A past year's file never changes; the current year's gains a week each Friday.
_CURRENT_YEAR_TTL = 6 * 3600
_cache: dict[tuple[str, int], tuple[float, list[dict[str, str]]]] = {}
_lock = asyncio.Lock()


def _resolve(market: str) -> Optional[tuple[str, str, str, str]]:
    """(name, code, report, note) for a market name, alias or contract code."""
    key = market.strip().lower().replace(" ", "").replace("/", "").replace("-", "")
    key = _ALIASES.get(key, key)
    if key in _MARKETS:
        code, report, note = _MARKETS[key]
        return key, code, report, note
    upper = market.strip().upper()
    if upper in _CODES:
        name, report, note = _CODES[upper]
        return name, upper, report, note
    return None


async def _year_rows(report: str, year: int) -> list[dict[str, str]]:
    """Every row of one report family's history file for one year ([] if absent)."""
    cache_key = (report, year)
    now = time.monotonic()
    async with _lock:
        hit = _cache.get(cache_key)
        if hit and (year < date.today().year or now - hit[0] < _CURRENT_YEAR_TTL):
            return hit[1]
        url = _HISTORY_URL.format(name=_REPORTS[report]["file"], year=year)
        async with httpx.AsyncClient(timeout=60, headers=_HEADERS, follow_redirects=True) as client:
            resp = await client.get(url)
        if resp.status_code == 404:
            rows: list[dict[str, str]] = []  # early January: no file for the year yet
        else:
            resp.raise_for_status()
            archive = zipfile.ZipFile(io.BytesIO(resp.content))
            with archive.open(archive.namelist()[0]) as raw:
                rows = list(csv.DictReader(io.TextIOWrapper(raw, encoding="latin-1")))
        _cache[cache_key] = (now, rows)
        return rows


def _num(row: dict[str, str], col: str) -> int:
    return int(float((row.get(col) or "0").strip() or 0))


def _record(row: dict[str, str], spec: dict[str, Any]) -> dict[str, Any]:
    oi = _num(row, "Open_Interest_All")
    spec_long, spec_short = _num(row, spec["spec_long"]), _num(row, spec["spec_short"])
    com_long = sum(_num(row, c) for c in spec["commercial_long"])
    com_short = sum(_num(row, c) for c in spec["commercial_short"])
    rec: dict[str, Any] = {
        "date": row["Report_Date_as_YYYY-MM-DD"].strip(),
        "open_interest": oi,
        "spec_long": spec_long,
        "spec_short": spec_short,
        "spec_net": spec_long - spec_short,
        "spec_net_pct_oi": round(100 * (spec_long - spec_short) / oi, 2) if oi else None,
        "commercial_net": com_long - com_short,
    }
    if spec["real_money_long"]:
        rec["asset_manager_net"] = _num(row, spec["real_money_long"]) - _num(row, spec["real_money_short"])
    return rec


def _summary(records: list[dict[str, Any]]) -> dict[str, Any]:
    nets = [r["spec_net"] for r in records]
    latest = records[-1]
    below = sum(1 for n in nets if n <= latest["spec_net"])
    mean = sum(nets) / len(nets)
    sd = (sum((n - mean) ** 2 for n in nets) / len(nets)) ** 0.5
    prev = records[-2]["spec_net"] if len(records) > 1 else None
    return {
        "latest_date": latest["date"],
        "latest_spec_net": latest["spec_net"],
        "spec_net_change_1w": None if prev is None else latest["spec_net"] - prev,
        "spec_net_change_4w": (
            latest["spec_net"] - records[-5]["spec_net"] if len(records) > 4 else None
        ),
        "spec_net_percentile": round(100 * below / len(nets), 1),
        "spec_net_zscore": round((latest["spec_net"] - mean) / sd, 2) if sd else None,
        "window_min": min(nets),
        "window_max": max(nets),
        "weeks": len(records),
    }


_OUT_GET_COT_POSITIONING = output_model(
    "GetCotPositioningOut",
    envelope_schema(
        RECORDS,
        frame=("symbol",),
        echo={
            "market": described(STR, "What the futures are and how long maps to the quoted pair."),
            "contract_code": described(STR, "CFTC contract market code."),
            "report": described(STR, "disaggregated (commodities) or financial (TFF)."),
            "spec_group": described(STR, "Trader category counted as speculators."),
            "commercial_group": described(STR, "Trader category counted as commercials."),
            "summary": described(OBJECT, "Latest net, changes, percentile and z-score over the window."),
            "as_of": described(NULLABLE_STR, "Tuesday the latest report measures, YYYY-MM-DD."),
            "source_url": described(STR, "Where the CFTC publishes the reports."),
        },
    ),
)


@mcp.tool()
async def get_cot_positioning(
    market: str,
    weeks: int = 156,
) -> _OUT_GET_COT_POSITIONING:
    """CFTC Commitments of Traders futures positioning: how crowded speculators
    (managed money, or leveraged funds in financials) are before a macro trade.

    Weekly, as of Tuesday, published Friday.

    Args:
        market: gold, silver, wti, copper, eur, jpy, gbp, dxy, sp500, ust10y,
            vix, bitcoin...; a pair (XAUUSD, USDJPY); or a CFTC code.
        weeks: 4 to 260 (default 156).

    Returns:
        dict: {symbol, market, report, summary, as_of, source_url, count, data,
        source}. data: weekly {date, open_interest, spec_long, spec_short,
        spec_net, spec_net_pct_oi, commercial_net, asset_manager_net?} in
        contracts, ascending. summary: {spec_net_change_1w, spec_net_change_4w,
        spec_net_percentile (0-100 in window), spec_net_zscore}. market gives the
        sign: long yen futures is short USDJPY. On error: {error: <code>, detail}.
    """
    resolved = _resolve(market)
    if resolved is None:
        return make_error(
            "invalid_argument",
            f"Unknown market {market!r}.",
            supported=sorted(_MARKETS),
        )
    if not _MIN_WEEKS <= weeks <= _MAX_WEEKS:
        return make_error(
            "invalid_argument", f"weeks must be between {_MIN_WEEKS} and {_MAX_WEEKS}, not {weeks}"
        )
    name, code, report, note = resolved
    spec = _REPORTS[report]

    this_year = date.today().year
    years = range(this_year - (weeks // 52 + 1), this_year + 1)
    try:
        per_year = await asyncio.gather(*(_year_rows(report, y) for y in years))
    except Exception:  # noqa: BLE001
        return make_error("upstream_error", "CFTC history file download failed", symbol=name)

    by_date: dict[str, dict[str, Any]] = {}
    for rows in per_year:
        for row in rows:
            if row.get("CFTC_Contract_Market_Code", "").strip() == code:
                rec = _record(row, spec)
                by_date[rec["date"]] = rec
    records = [by_date[d] for d in sorted(by_date)][-weeks:]
    if not records:
        return make_error("not_found", f"No CFTC reports found for {name} ({code})", symbol=name)

    return make_response(
        records,
        source=_SOURCE,
        symbol=name,
        market=note,
        contract_code=code,
        report=report,
        spec_group=spec["spec_group"],
        commercial_group=spec["commercial_group"],
        summary=_summary(records),
        as_of=records[-1]["date"],
        source_url=_REPORT_PAGE,
    )


if __name__ == "__main__":
    mcp.run(transport="stdio")
