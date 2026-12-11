"""The price-data server's protocol bars leg, on only where configured.

With ``LANGALPHA_DATA_BARS_DAILY_MARKETS`` and
``LANGALPHA_DATA_BARS_INTRADAY_MARKETS`` unset the server reads every market
as before; the finance pack sets each to the markets whose first covering
chain entry for that capability is langalpha-data-bars. Set, a listing in
those markets is read from the protocol bars route,
split-adjusted, and credited to the publisher its series states; a 404 is no
data and goes on unnamed, any other failure goes on named in ``fallback_from``.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from market_protocol import PriceTreatment, Tier, build_series, to_canonical, venue_markets
from market_protocol.enums import AssetClass
from src.data_client.base import FetchResult
from src.data_client.langalpha_data.bars_source import LangAlphaDataBarsSource
from src.data_client.langalpha_data.v2_routes import LangAlphaDataV2Routes
from src.data_client.market_data_provider import symbol_market

from tests.unit.data_client.test_langalpha_data_bars_source import _registry  # noqa: F401, F811

from .conftest import assert_ok_envelope

_MOD = "plugins.langalpha_market_data.price_data_mcp_server"
_HK = timezone(timedelta(hours=8))

_RAW_FMP_ROWS = [
    {"date": "2026-03-03", "open": 384, "high": 390, "low": 382, "close": 389, "volume": 900},
    {"date": "2026-03-02", "open": 380, "high": 386, "low": 378, "close": 384, "volume": 1200},
]


def _ms(*args: int) -> int:
    return int(datetime(*args, tzinfo=_HK).timestamp() * 1000)


class _Routes(LangAlphaDataV2Routes):
    """The real route contracts over a scripted transport."""

    def __init__(self, status: int = 200, body: Any = None) -> None:
        self.status = status
        self.body = body
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def _v2_get(self, path, params=None, *, user_id=None) -> httpx.Response:
        self.calls.append((path, dict(params or {})))
        request = httpx.Request("GET", f"http://langalpha-data.test{path}")
        return httpx.Response(self.status, json=self.body, request=request)


def _wire(schema: str = "ohlcv-1d", tier: Tier = Tier.DELAYED_15M) -> dict[str, Any]:
    step = 86_400_000 if schema == "ohlcv-1d" else 300_000
    start = _ms(2026, 3, 2, 9, 30)
    rows = [
        {"time": start + i * step, "open": 380.0 + i, "high": 386.0 + i, "low": 378.0 + i,
         "close": 384.0 + i, "volume": 1000.0}
        for i in range(2)
    ]
    return build_series(
        rows, ref=to_canonical("0700.HK"), schema=schema, publisher="acme",
        price_treatment=PriceTreatment.SPLIT_ADJUSTED, tier=tier,
    ).to_wire()


def _configured(mod, source, markets=frozenset({"hk"}), intraday=None):
    """The server with *source* (routes, or a stand-in source) as its bars leg,
    taking *markets* daily and *intraday* (else the same) intraday."""
    intraday = markets if intraday is None else intraday
    if isinstance(source, _Routes):
        source = LangAlphaDataBarsSource(source, markets=markets | intraday)
    return patch.object(mod, "_LEGS", mod._legs(source, markets, intraday))


def _fmp(rows=_RAW_FMP_ROWS):
    client = AsyncMock()
    client.get_stock_price = AsyncMock(return_value=list(rows))
    return patch(f"{_MOD}.get_fmp_client", return_value=client), client


@pytest.fixture(autouse=True)
def _quiet():
    import plugins.langalpha_market_data.price_data_mcp_server as mod

    with patch.object(mod._names, "display_names", new=AsyncMock(return_value=(None, None))), \
            patch.object(mod._langalpha_data, "fetch_stock_data", new=AsyncMock(return_value=None)):
        yield


@pytest.mark.parametrize(
    "value", [None, "", "${LANGALPHA_DATA_BARS_DAILY_MARKETS}", "${LANGALPHA_DATA_BARS_INTRADAY_MARKETS}"],
)
def test_an_unset_market_list_turns_the_branch_off(value):
    import plugins.langalpha_market_data.price_data_mcp_server as mod

    assert mod._bars_markets(value) == frozenset()


def test_a_market_list_reads_as_market_codes():
    import plugins.langalpha_market_data.price_data_mcp_server as mod

    assert mod._bars_markets(" HK, jp ") == frozenset({"hk", "jp"})
    # Markets another path here reads, tokens naming no venue market and
    # ones no listing routes to are never the protocol branch's.
    assert mod._bars_markets("hk,us,cn,other,j p,x-y") == frozenset({"hk"})


@pytest.mark.parametrize("group", ["all", "non-us", "hk,all"])
def test_a_group_reads_as_every_market_it_covers_but_those_read_elsewhere(group):
    import plugins.langalpha_market_data.price_data_mcp_server as mod

    assert mod._bars_markets(group) == venue_markets() - {"us", "cn"}


def _documented_entry() -> dict:
    """The langalpha-data-bars entry config.yaml's comment tells a deployment to write."""
    import yaml

    lines = Path("config.yaml").read_text().splitlines()
    at = next(i for i, line in enumerate(lines) if "first entry under providers:" in line)
    block = []
    for line in lines[at + 2:]:
        if not line.startswith("#   "):
            break
        block.append(line[1:])
    [entry] = yaml.safe_load("\n".join(block))
    return {"intraday_markets": None, "daily_markets": None, "snapshot_markets": None, **entry}


_HK_ONLY_INTRADAY = [{"name": "langalpha-data-bars", "markets": ["hk"], "daily_markets": ["hk", "jp", "au"]}]
_BEHIND_YFINANCE = [
    {"name": "yfinance", "markets": [], "intraday_markets": ["non-us"]},
    {"name": "langalpha-data-bars", "markets": ["hk", "jp"]},
]


@pytest.mark.parametrize("head", [
    pytest.param(None, id="documented"),
    pytest.param(_HK_ONLY_INTRADAY, id="daily-markets-wider"),
    pytest.param([{"name": "langalpha-data-bars", "markets": ["hk"], "intraday_markets": []}],
                 id="no-intraday"),
    pytest.param(_BEHIND_YFINANCE, id="behind-a-covering-source"),
    pytest.param([{"name": "langalpha-data-bars"}], id="naming-no-markets"),
    pytest.param([{"name": "langalpha-data-bars", "markets": ["non-us"]}], id="group-token"),
    pytest.param([], id="no-bars-entry"),
])
@pytest.mark.asyncio
async def test_the_backend_and_the_sandbox_send_a_request_to_the_same_source(
    _registry, monkeypatch, head,  # noqa: F811
):
    # Ahead of the shipped chain, and the sandbox told its markets by the
    # finance pack. Outside the markets other paths there read (the US tier,
    # CN daily), the sandbox reads a listing from the route exactly where the
    # backend's chain reads it from there first.
    import plugins.langalpha_market_data.price_data_mcp_server as mod
    import src.config.settings as settings
    from src.packs.finance.agent import _sandbox_env

    entries = [_documented_entry()] if head is None else head
    shipped = settings.get_market_data_providers()
    monkeypatch.setattr(settings, "get_market_data_providers", lambda: [*entries, *shipped])
    monkeypatch.delenv("LANGALPHA_DATA_BARS_DAILY_MARKETS", raising=False)
    monkeypatch.delenv("LANGALPHA_DATA_BARS_INTRADAY_MARKETS", raising=False)
    chain = await _registry.get_market_data_provider()
    env = _sandbox_env()
    daily = mod._bars_markets(env["LANGALPHA_DATA_BARS_DAILY_MARKETS"])
    intraday = mod._bars_markets(env["LANGALPHA_DATA_BARS_INTRADAY_MARKETS"])
    legs = mod._legs(LangAlphaDataBarsSource(_Routes(), markets=daily | intraday), daily, intraday)

    # (agent's spelling, the backend's, is_index)
    listings = [
        ("0700.HK", "0700.HK", False),
        ("7203.T", "7203.T", False),
        ("BHP.AX", "BHP.AX", False),
        ("SAP.DE", "SAP.DE", False),
        ("^HSI", "HSI", True),
        ("600519.SH", "600519.SH", False),
        ("AAPL", "AAPL", False),
    ]
    for agent, backend, is_index in listings:
        elsewhere = symbol_market(backend) in {"us", "cn"}
        for kind, interval in (("daily", "1day"), ("intraday", "5min")):
            names = chain.source_names_for(backend, kind, interval=interval, is_index=is_index)
            resolved = mod._resolve(agent, asset_class=AssetClass.EQUITY)
            leg = next((leg for leg in legs if leg.takes(resolved, kind == "intraday")), None)
            took = leg is not None and leg.name == "langalpha-data-bars"
            first = bool(names) and names[0] == "langalpha-data-bars"
            assert took == (first and not elsewhere), (agent, kind, names)


_LAUNCH = """
import asyncio, importlib.util, json, os, sys
root = os.getcwd()
sys.path.insert(0, os.path.join(root, "plugins", "langalpha_market_data"))
spec = importlib.util.spec_from_file_location(
    "price_data_launched", os.path.join(root, "plugins", "langalpha_market_data", "price_data_mcp_server.py"),
)
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
import data_client.base, src.data_client.base
assert data_client.base is not src.data_client.base

leg = m._LEGS[0]
assert leg.name == "langalpha-data-bars"

async def unsupported(*a, **k):
    raise sys.modules[type(leg.source).__module__].IntervalNotSupported("no schema")

async def chain(*a, **k):
    return {"data": [], "source": "fmp"}, None

leg.source.get_intraday = unsupported
m._fetch_chain_bars = chain
ok, _ = asyncio.run(m._fetch_leg_bars(
    leg, m._resolve("0700.HK"), "5min", "2026-03-02", "2026-03-03", ("start_date", "end_date"),
))
print(json.dumps(ok))
"""


def test_launched_as_the_sandbox_does_an_interval_without_a_schema_goes_on_unnamed(tmp_path):
    # As a script the server imports data_client twice (bare and under src.),
    # so the exception the source raises must be the class the server catches.
    script = tmp_path / "launch.py"
    script.write_text(_LAUNCH)
    env = {
        **os.environ,
        "LANGALPHA_DATA_BARS_DAILY_MARKETS": "hk",
        "LANGALPHA_DATA_BARS_INTRADAY_MARKETS": "hk",
    }
    done = subprocess.run(
        [sys.executable, str(script)], cwd=Path.cwd(), env=env,
        capture_output=True, text=True, timeout=120,
    )
    assert done.returncode == 0, done.stderr[-2000:]
    assert json.loads(done.stdout.strip().splitlines()[-1]) == {"data": [], "source": "fmp"}


@pytest.mark.asyncio
async def test_unconfigured_a_listing_reads_as_before():
    import plugins.langalpha_market_data.price_data_mcp_server as mod

    fmp, client = _fmp()
    with patch.object(mod, "_LEGS", mod._legs(None, frozenset(), frozenset())), fmp:
        result = await mod.get_stock_data("0700.HK", start_date="2026-03-02", end_date="2026-03-03")

    assert_ok_envelope(result, source="fmp", count=2)
    assert "fallback_from" not in result
    client.get_stock_price.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_configured_market_reads_split_adjusted_bars_credited_to_their_publisher():
    import plugins.langalpha_market_data.price_data_mcp_server as mod

    routes = _Routes(body=_wire())
    fmp, client = _fmp()
    with _configured(mod, routes), fmp:
        result = await mod.get_stock_data("0700.HK", start_date="2026-03-02", end_date="2026-03-03")

    assert_ok_envelope(result, symbol="0700.HK", source="acme", count=2, currency="HKD")
    assert result["price_treatment"] == "split_adjusted"
    assert "fallback_from" not in result and "_stated" not in result
    [(path, params)] = routes.calls
    assert path == "/api/v2/data/bars/0700.XHKG"
    assert params["schema"] == "ohlcv-1d" and params["price_treatment"] == "split_adjusted"
    client.get_stock_price.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_configured_market_reads_intraday_bars_inside_the_window():
    import plugins.langalpha_market_data.price_data_mcp_server as mod

    routes = _Routes(body=_wire("ohlcv-5m"))
    with _configured(mod, routes):
        result = await mod.get_stock_data(
            "0700.HK", interval="5min", start_date="2026-03-02 09:30", end_date="2026-03-02 09:30",
        )

    assert_ok_envelope(result, source="acme", interval="5min", count=1)
    assert result["data"][0]["date"] == "2026-03-02 09:30:00"
    assert routes.calls[0][1]["schema"] == "ohlcv-5m"


@pytest.mark.asyncio
async def test_a_market_configured_for_daily_bars_only_reads_intraday_as_before():
    import plugins.langalpha_market_data.price_data_mcp_server as mod

    source = AsyncMock(markets=frozenset({"hk"}))
    source.get_daily = AsyncMock(return_value=FetchResult(bars=[]))
    source.get_intraday = AsyncMock(return_value=FetchResult(bars=[]))
    chain = AsyncMock(return_value=({"data": [], "source": "fmp"}, None))
    with _configured(mod, source, intraday=frozenset()), patch.object(mod, "_fetch_chain_bars", new=chain):
        await mod.get_stock_data(
            "0700.HK", interval="5min", start_date="2026-03-02 09:30", end_date="2026-03-02 10:00",
        )
        source.get_intraday.assert_not_awaited()
        chain.assert_awaited_once()

        await mod.get_stock_data("0700.HK", start_date="2026-03-02", end_date="2026-03-03")
        source.get_daily.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_refused_read_falls_back_named():
    import plugins.langalpha_market_data.price_data_mcp_server as mod

    routes = _Routes(status=422, body={"detail": "treatment not served"})
    fmp, client = _fmp()
    with _configured(mod, routes), fmp:
        result = await mod.get_stock_data("0700.HK", start_date="2026-03-02", end_date="2026-03-03")

    assert_ok_envelope(result, source="fmp", count=2)
    assert result["fallback_from"] == "langalpha-data-bars"
    client.get_stock_price.assert_awaited_once()


@pytest.mark.asyncio
async def test_no_data_goes_on_unnamed():
    import plugins.langalpha_market_data.price_data_mcp_server as mod

    routes = _Routes(status=404, body={"detail": "no bars"})
    fmp, _ = _fmp()
    with _configured(mod, routes), fmp:
        result = await mod.get_stock_data("0700.HK", start_date="2026-03-02", end_date="2026-03-03")

    assert_ok_envelope(result, source="fmp", count=2)
    assert "fallback_from" not in result


@pytest.mark.asyncio
async def test_an_interval_the_route_has_no_schema_for_goes_on_unnamed():
    import plugins.langalpha_market_data.price_data_mcp_server as mod

    source = AsyncMock(markets=frozenset({"hk"}))
    source.get_intraday = AsyncMock(side_effect=mod.IntervalNotSupported("no schema"))
    chain = AsyncMock(return_value=({"data": [], "source": "fmp"}, None))
    with patch.object(mod, "_fetch_chain_bars", new=chain):
        ok, _ = await mod._fetch_leg_bars(
            mod._legs(source, frozenset({"hk"}), frozenset({"hk"}))[0], mod._resolve("0700.HK"), "5min", "2026-03-02", "2026-03-03",
            ("start_date", "end_date"),
        )

    assert ok == {"data": [], "source": "fmp"}
    chain.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_listing_outside_the_markets_reads_as_before():
    import plugins.langalpha_market_data.price_data_mcp_server as mod

    source = AsyncMock(markets=frozenset({"hk"}))
    source.get_daily = AsyncMock(return_value=FetchResult(bars=[]))
    fmp, _ = _fmp()
    with _configured(mod, source), fmp:
        result = await mod.get_stock_data("7203.T", start_date="2026-03-02", end_date="2026-03-03")

    assert_ok_envelope(result, source="fmp", count=2)
    source.get_daily.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(("cap", "gaps"), [(False, False), (True, False), (False, True), (True, True)])
async def test_a_cap_says_truncated_and_missing_sessions_say_incomplete(cap, gaps):
    """A size cap and sessions missing inside the window are two facts, each
    named as the contract names it, both when both."""
    import plugins.langalpha_market_data.price_data_mcp_server as mod

    wire = _wire()
    wire["header"]["coverage"] = {
        **(wire["header"].get("coverage") or {}), "truncated": cap,
        "gaps": [{"start": _ms(2026, 3, 2, 12), "end": _ms(2026, 3, 2, 13)}] if gaps else [],
    }
    fmp, _ = _fmp()
    with _configured(mod, _Routes(body=wire)), fmp:
        result = await mod.get_stock_data("0700.HK", start_date="2026-03-02", end_date="2026-03-03")

    assert_ok_envelope(result, source="acme", count=2)
    assert (result.get("truncated", False), result.get("incomplete", False)) == (cap, gaps)
