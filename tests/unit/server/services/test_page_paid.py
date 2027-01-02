"""Paid data on a page: the user's leave, and one purchase per refresh."""

from __future__ import annotations

import asyncio
import json
from unittest.mock import AsyncMock

import pytest

from src.server.services import page_paid
from src.server.services.egress.errors import RelayError, RelayRejection
from src.server.services.egress.firecrawl_meter import FirecrawlMeter
from src.server.services.egress.paid_balance import Balance
from src.server.services.egress.relay_jwt import PageBudget
from src.server.services.page_read_errors import ReadFailed

GRANT = "mcp:firecrawl/firecrawl_search@c1$"


class FakeCache:
    """Redis as this code uses it, JSON round trip included."""

    def __init__(self, up: bool = True):
        self.up, self.rows = up, {}

    async def get_strict(self, key):
        if not self.up:
            raise RuntimeError("down")
        return json.loads(self.rows[key]) if key in self.rows else None

    async def set(self, key, value, ttl=None):
        self.rows[key] = json.dumps(value)
        return self.up

    async def delete(self, key):
        self.rows.pop(key, None)

    async def acquire_lock(self, key, token, ttl_ms):
        if not self.up:
            return None
        return self.rows.setdefault(key, token) == token

    async def release_lock(self, key, token):
        if self.rows.get(key) == token:
            del self.rows[key]


@pytest.fixture
def clock(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(page_paid.time, "time", lambda: now[0])
    monkeypatch.setattr(page_paid, "_POLL_S", 0)
    return now


@pytest.fixture
def shop(monkeypatch, clock):
    """``read(age)`` asks for one call, whose purchases are counted."""
    cache = FakeCache()
    monkeypatch.setattr(page_paid, "get_cache_client", lambda: cache)
    bought: list[int] = []

    def answer():
        return {"data": len(bought)}

    async def read(age_s=3600, outcome=answer, tool="search"):
        async def buy():
            bought.append(1)
            await asyncio.sleep(0)
            return outcome()

        return await page_paid.buy_once("u", "c1", tool, {"q": 1}, age_s=age_s, buy=buy)

    read.bought, read.cache = bought, cache
    return read


def _fail(error):
    def outcome():
        raise error

    return outcome


@pytest.mark.asyncio
async def test_readers_at_once_and_reloads_share_one_purchase(shop):
    assert await asyncio.gather(*(shop() for _ in range(5))) == [{"data": 1}] * 5
    assert await shop() == {"data": 1}
    assert len(shop.bought) == 1


@pytest.mark.asyncio
async def test_each_page_buys_again_by_its_own_refresh(shop, clock):
    await shop(age_s=7200)
    clock[0] += 3600
    assert await shop(age_s=7200) == {"data": 1}
    assert await shop(age_s=1800) == {"data": 2}


@pytest.mark.asyncio
@pytest.mark.parametrize("sent", [True, False])
async def test_a_refresh_that_fails_leaves_another_pages_answer(shop, clock, sent):
    await shop(age_s=86400)
    clock[0] += 1000
    with pytest.raises(ReadFailed):
        await shop(age_s=900, outcome=_fail(ReadFailed("limit", "no", sent=sent)))
    assert await shop(age_s=86400) == {"data": 1}


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [ReadFailed("tool", "bad"), RuntimeError("cut")])
async def test_an_attempt_that_may_have_been_charged_is_not_bought_again_at_once(shop, clock, error):
    with pytest.raises(type(error)):
        await shop(outcome=_fail(error))
    with pytest.raises(ReadFailed):
        await shop()
    assert len(shop.bought) == 1
    clock[0] += page_paid.MIN_AGE_S
    assert await shop() == {"data": 2}


@pytest.mark.asyncio
async def test_a_call_that_never_left_is_asked_again(shop):
    with pytest.raises(ReadFailed):
        await shop(outcome=_fail(ReadFailed("limit", "no", sent=False)))
    assert await shop() == {"data": 2}


@pytest.mark.asyncio
async def test_a_reader_that_leaves_still_gets_its_answer_kept(shop):
    reader = asyncio.ensure_future(shop())
    while not shop.bought:
        await asyncio.sleep(0)
    reader.cancel()
    await asyncio.gather(reader, return_exceptions=True)
    while page_paid._buying:
        await asyncio.sleep(0)
    assert await shop() == {"data": 1}


@pytest.mark.asyncio
async def test_nothing_is_bought_without_redis(shop):
    shop.cache.up = False
    with pytest.raises(ReadFailed):
        await shop()
    assert not shop.bought


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("page", "grants", "limit"),
    [
        ("pg", [GRANT, "paid:500"], 500),
        ("pg", [GRANT], None),
        ("pg", ["paid:500"], None),
        ("other", [GRANT, "paid:500"], None),
        (None, [GRANT, "paid:500"], None),
        ("pg", [GRANT, "paid:0"], None),
        ("pg", [GRANT, "paid:99999999"], None),
    ],
)
async def test_the_leave_to_spend_is_read_from_the_users_settings(monkeypatch, page, grants, limit):
    async def preferences(user_id, *, cached):
        assert not cached
        return {"other_preference": {"app_scopes": {"pg": grants}}}

    monkeypatch.setattr(page_paid, "get_user_preferences", preferences)
    budget = await page_paid.budget_for("u", page, GRANT)
    assert budget == (PageBudget(page_paid.page_tag("pg"), limit) if limit else None)


def test_a_pages_refresh_is_held_between_fifteen_minutes_and_a_day():
    assert [page_paid.max_age(s) for s in (None, 1, 7200, 10**9)] == [3600, 900, 7200, 86400]


PDF = {"type": "pdf", "maxPages": 1}


@pytest.mark.parametrize(
    ("tool", "asked", "sent"),
    [
        ("firecrawl_scrape", {"url": "u"}, {"url": "u", "parsers": [PDF]}),
        ("firecrawl_scrape", {"parsers": ["pdf", "x"]}, {"parsers": ["x", PDF]}),
        # The vendor heeds one of several, so there is one.
        (
            "firecrawl_scrape",
            {"parsers": [{"type": "pdf", "mode": "fast"}, {"type": "pdf", "maxPages": 4}]},
            {"parsers": [{"type": "pdf", "mode": "fast", "maxPages": 4}]},
        ),
        ("firecrawl_scrape", {"parsers": [{"type": "pdf", "maxPages": 4}]}, {"parsers": [{"type": "pdf", "maxPages": 4}]}),
        ("firecrawl_search", {"query": "q", "lane": "Ultra"}, {"query": "q", "lane": "instant"}),
        ("firecrawl_search", {"query": "q"}, {"query": "q", "lane": "instant"}),
        ("firecrawl_search", {"query": "q", "lane": "ultra"}, {"query": "q", "lane": "ultra"}),
    ],
)
def test_a_pages_call_is_bounded_before_it_is_priced(tool, asked, sent):
    assert FirecrawlMeter().bounded(tool, asked) == sent


@pytest.mark.asyncio
async def test_a_pages_search_cannot_scrape_what_it_finds():
    """Some sites bill 30 or 40 a result, which no quote or hold could know."""
    with pytest.raises(ReadFailed) as e:
        await page_paid.quote("u", FirecrawlMeter(), "firecrawl_search", {"query": "q", "scrapeOptions": {}})
    assert (e.value.code, e.value.sent) == ("refused", False)


@pytest.mark.parametrize(("lane", "units"), [({}, 2.0), ({"lane": "ultra"}, 20.0)])
def test_a_search_is_quoted_at_the_most_its_lane_bills(lane, units):
    """Left to its server's default lane, a search quoted at 2 billed 4."""
    meter = FirecrawlMeter()
    sent = meter.bounded("firecrawl_search", {"query": "q", "limit": 5, **lane})
    assert meter.estimate("firecrawl_search", sent, {}) == units


@pytest.mark.asyncio
async def test_a_price_is_quoted_at_the_users_own_rate(monkeypatch):
    monkeypatch.setattr(page_paid, "user_credits", lambda meter, units: units * 4)
    monkeypatch.setattr(page_paid, "read_balance", AsyncMock(return_value=Balance(100.0, rate=1.5)))
    assert await page_paid.quote("u", FirecrawlMeter(), "firecrawl_map", {"url": "u"}) == 6.0
    # Arguments of the wrong kind are the vendor's to refuse, not an error here.
    odd = {"query": "q", "lane": "instant", "sources": [{"type": []}]}
    assert await page_paid.quote("u", FirecrawlMeter(), "firecrawl_search", odd)
    # A price at the wrong rate would be one the user is charged past.
    monkeypatch.setattr(page_paid, "read_balance", AsyncMock(side_effect=RelayRejection(402, RelayError.CREDITS_EXHAUSTED)))
    assert await page_paid.quote("u", FirecrawlMeter(), "firecrawl_map", {"url": "u"}) is None
    with pytest.raises(ReadFailed):
        await page_paid.quote("u", FirecrawlMeter(), "firecrawl_search", {"query": "q", "limit": 0})
    monkeypatch.setattr(page_paid, "user_credits", lambda meter, units: 0.0)
    with pytest.raises(ReadFailed, match="no price"):
        await page_paid.quote("u", FirecrawlMeter(), "firecrawl_map", {"url": "u"})
