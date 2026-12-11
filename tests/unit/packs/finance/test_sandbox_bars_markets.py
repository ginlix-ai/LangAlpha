"""The markets a sandbox's price tool reads from the protocol bars route, per
capability: those whose first covering entry in the market_data chain is
langalpha-data-bars, unless the server sets its own."""

import pytest

from market_protocol import venue_markets
from tests.unit.packs.finance.test_sandbox_edgar_identity import _oss, _sandbox  # noqa: F401

pytestmark = pytest.mark.pack("finance")

DAILY = "LANGALPHA_DATA_BARS_DAILY_MARKETS"
INTRADAY = "LANGALPHA_DATA_BARS_INTRADAY_MARKETS"
_BARS = "langalpha-data-bars"
_SHIPPED = [{"name": "langalpha-data", "markets": ["us"]}, {"name": "fmp", "markets": ["all"]}]


@pytest.fixture
def chain(monkeypatch):
    """``chain(entries, unavailable=())`` sets the market_data chain, with every
    source available but those named."""
    from src.data_client import registry

    monkeypatch.delenv(DAILY, raising=False)
    monkeypatch.delenv(INTRADAY, raising=False)

    def _chain(entries, unavailable=()):
        for table in (registry._SOURCE_REGISTRY, registry._MARKET_SCOPED_SOURCE_REGISTRY):
            for name, (_, build) in list(table.items()):
                monkeypatch.setitem(table, name, (lambda n=name: n not in unavailable, build))
        monkeypatch.setattr("src.config.settings.get_market_data_providers", lambda: entries)

    return _chain


def _env():
    # The built-in server's own entry, as config load leaves an unset ${VAR}.
    server_env = {DAILY: "${%s}" % DAILY, INTRADAY: "${%s}" % INTRADAY}
    env = _sandbox(server_env, transport="stdio")._build_sandbox_env_vars({})
    return env.get(DAILY), env.get(INTRADAY)


def _all(*but):
    return ",".join(sorted(venue_markets() - set(but)))


@pytest.mark.parametrize(
    ("entries", "unavailable", "daily", "intraday"),
    [
        pytest.param(
            [{"name": _BARS, "markets": ["jp"], "daily_markets": ["hk", "jp"]}, *_SHIPPED], (),
            "hk,jp", "jp", id="daily-markets-widen-daily-only",
        ),
        pytest.param(
            [{"name": _BARS, "markets": ["hk"], "intraday_markets": []}, *_SHIPPED], (),
            "hk", None, id="no-intraday-markets",
        ),
        pytest.param(
            [{"name": "yfinance", "markets": [], "intraday_markets": ["non-us"]},
             {"name": _BARS, "markets": ["hk", "jp"]}, *_SHIPPED], (),
            "hk,jp", None, id="after-a-source-covering-intraday",
        ),
        pytest.param(
            [{"name": "fmp", "markets": ["all"]}, {"name": _BARS, "markets": ["hk"]}], (),
            None, None, id="after-a-source-covering-everything",
        ),
        pytest.param(
            [{"name": "fmp", "markets": ["all"]}, {"name": _BARS, "markets": ["hk"]}], ("fmp",),
            "hk", "hk", id="after-an-unavailable-source",
        ),
        pytest.param(
            [{"name": _BARS}, *_SHIPPED], (), _all(), _all(), id="entry-naming-no-markets",
        ),
        pytest.param(
            [{"name": _BARS, "markets": ["non-us"]}, *_SHIPPED], (),
            _all("us"), _all("us"), id="group-token",
        ),
        pytest.param(
            [_SHIPPED[0], {"name": _BARS, "markets": ["all"]}, _SHIPPED[1]], (),
            _all("us"), _all("us"), id="group-token-behind-us",
        ),
        pytest.param(_SHIPPED, (), None, None, id="no-bars-entry"),
        pytest.param(
            [{"name": _BARS, "markets": ["hk"]}, *_SHIPPED], (_BARS,),
            None, None, id="bars-unavailable",
        ),
    ],
)
def test_the_sandbox_reads_each_market_where_the_chain_reads_it_first(
    chain, entries, unavailable, daily, intraday,
):
    chain(entries, unavailable)
    assert _env() == (daily, intraday)


def test_the_servers_own_value_wins_for_its_capability(chain, monkeypatch):
    chain([{"name": _BARS, "markets": ["jp"]}, *_SHIPPED])
    monkeypatch.setenv(DAILY, "hk")

    assert _env() == ("hk", "jp")


@pytest.mark.usefixtures("without_finance")
def test_without_the_finance_pack_the_sandbox_reads_none(chain):
    # The price tool is the finance pack's, so nothing reads the markets then.
    chain([{"name": _BARS, "markets": ["hk"]}, *_SHIPPED])
    daily, intraday = _env()
    assert not (daily or "").replace("${%s}" % DAILY, "")
    assert not (intraday or "").replace("${%s}" % INTRADAY, "")


@pytest.mark.parametrize(
    ("emptied", "expected"),
    [(DAILY, (None, "jp")), (INTRADAY, ("jp", None))],
    ids=["daily", "intraday"],
)
def test_the_servers_empty_value_names_no_markets(chain, monkeypatch, emptied, expected):
    # Set but empty is the server turning the route off for that kind of
    # bar, not leaving it to the chain.
    chain([{"name": _BARS, "markets": ["jp"]}, *_SHIPPED])
    monkeypatch.setenv(emptied, "")

    assert _env() == expected
