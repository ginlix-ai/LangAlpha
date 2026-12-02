"""The overview's EDGAR full-text search names the declared EDGAR_IDENTITY, and sends nothing without one."""

import asyncio

import httpx
import pytest

from src.tools.market_data import sec_filings


@pytest.fixture
def requests(monkeypatch):
    sent: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(200, json={"hits": {"hits": [{"_id": "0000320193-26-000010:a.htm", "_source": {
            "form": "10-Q", "file_date": "2026-08-01", "period_ending": "2026-06-27", "adsh": "0000320193-26-000010"}}]}})

    real = httpx.AsyncClient
    monkeypatch.setattr(sec_filings.httpx, "AsyncClient",
                        lambda **kwargs: real(transport=httpx.MockTransport(answer), **kwargs))

    async def no_cache():
        raise RuntimeError("no cache in this test")

    monkeypatch.setattr(sec_filings, "_cache", no_cache)
    return sent


def test_the_search_sends_the_declared_identity(monkeypatch, requests):
    monkeypatch.setenv("EDGAR_IDENTITY", "Jane Doe jane@doe-research.dev")
    rows = asyncio.run(sec_filings.fetch_periodic_filings("320193"))
    assert [r["accession"] for r in rows] == ["0000320193-26-000010"]
    (request,) = requests
    assert request.url.host == "efts.sec.gov"
    assert request.headers["User-Agent"] == "Jane Doe jane@doe-research.dev"


def test_without_an_identity_the_search_is_skipped(monkeypatch, requests):
    monkeypatch.delenv("EDGAR_IDENTITY", raising=False)
    assert asyncio.run(sec_filings.fetch_periodic_filings("320193")) == []
    assert requests == []


def test_without_an_identity_a_cached_list_is_still_served(monkeypatch, requests):
    monkeypatch.delenv("EDGAR_IDENTITY", raising=False)
    cached = [{"form": "10-K", "filingDate": "2026-11-03", "periodOfReport": "2026-09-26",
               "accession": "0000320193-26-000026"}]

    class Cache:
        async def get(self, key):
            return cached

    async def cache():
        return Cache()

    monkeypatch.setattr(sec_filings, "_cache", cache)
    assert asyncio.run(sec_filings.fetch_periodic_filings("320193")) == cached
    assert requests == []
