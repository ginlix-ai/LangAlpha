"""Live captures of raw provider responses (see each file's ``_meta``), for the
tests that read a source against what its vendor really sends."""

import json
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


def load_fixture(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text())


@pytest.fixture
def fmp_hk_raw() -> dict:
    return load_fixture("fmp_0700hk_intraday_1hour_raw.json")


@pytest.fixture
def fmp_vodl_daily_raw() -> dict:
    return load_fixture("fmp_vodl_daily_raw.json")


@pytest.fixture
def yf_hk_1h() -> dict:
    return load_fixture("yfinance_0700hk_1h.json")
