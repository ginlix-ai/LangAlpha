"""Two vendors' paid calls admitted at once share one balance."""

from __future__ import annotations

import asyncio
import time
from decimal import Decimal
from contextlib import asynccontextmanager

import psycopg
import pytest
import pytest_asyncio

from src.server.database import metered_vendor_calls
from tests.integration.migration_support import alembic_run

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

USER = "reserve-user"
PRICES = {"firecrawl": 4.0, "monid": 0.001}


@pytest_asyncio.fixture
async def ledger(scratch, monkeypatch):
    @asynccontextmanager
    async def connect(conn=None):
        if conn is not None:
            yield conn
            return
        async with await psycopg.AsyncConnection.connect(scratch) as conn:
            yield conn

    monkeypatch.setattr(metered_vendor_calls, "get_db_connection", connect)
    await alembic_run(scratch, "upgrade", "head")
    async with connect() as conn:
        await conn.execute(
            "INSERT INTO users (user_id, email) VALUES (%s, 'r@example.com')", (USER,)
        )
        await conn.commit()
    return connect


async def _reserve(vendor: str, estimate: float, *, allowed, owed_cap: float = 10**9, **kwargs):
    return await metered_vendor_calls.reserve(
        user_id=USER, computer_id=None, workspace_id=None, call_id=kwargs.pop("call_id", None),
        thread_id=None,
        vendor=vendor, tool="t", estimate=estimate, owed_cap=owed_cap,
        allowed=allowed, price=PRICES[vendor], **kwargs,
    )


async def test_two_vendors_admitted_at_once_cannot_both_spend_one_balance(ledger):
    # 80 credits of Firecrawl and 50 of Monid against 90 left: any one fits,
    # no two do (two Monid holds are 100). With 100 left two Monid holds
    # both fit, so the count read one or two by which task won the lock.
    results = await asyncio.gather(
        *(
            call
            for _ in range(3)
            for call in (_reserve("firecrawl", 20, allowed=90.0), _reserve("monid", 50_000, allowed=90.0))
        )
    )

    admitted = [r for r in results if r.verdict == "ok"]
    assert len(admitted) == 1
    async with ledger() as conn:
        rows = await (
            await conn.execute(
                "SELECT vendor, vendor_credits::float, credits::float FROM metered_vendor_calls"
            )
        ).fetchall()
    held = sum(PRICES[v] * c for v, c, _ in rows)
    assert held <= 90.0
    # Each hold stores its price in credits.
    assert [credits for _, _, credits in rows] == [held]


async def test_each_vendors_cap_counts_only_its_own_calls(ledger):
    assert (await _reserve("firecrawl", 900, allowed=None, owed_cap=1000))[0] == "ok"
    # Firecrawl's 900 units do not count against Monid's cap.
    assert (await _reserve("monid", 1500, allowed=None, owed_cap=2000))[0] == "ok"
    # Monid's own 1500 do.
    assert (await _reserve("monid", 600, allowed=None, owed_cap=2000))[0] == "charges_pending"


async def test_a_hold_stores_its_rate_and_its_settle_bills_at_it(ledger):
    from src.server.database.metered_vendor_calls import settle

    got = await _reserve("monid", 40_000, allowed=100.0, rate=1.25)
    assert got.verdict == "ok"
    async with ledger() as conn:
        # Settled at its reported cost: the stored rate, not today's.
        row = await settle(conn, got.hold_id, credits=12_345.4, job_ref=None, price=0.001)
        await conn.commit()
        stored = await (
            await conn.execute(
                "SELECT credits, rate, collected_at FROM metered_vendor_calls WHERE id = %s",
                (got.hold_id,),
            )
        ).fetchone()
    assert row["credits"] == Decimal("15.43250")
    assert stored[0] == Decimal("15.43250") and stored[1] == Decimal("1.25")
    # No thread, so it stays owed for a turn or the sweep.
    assert stored[2] is None


async def test_a_row_with_no_stored_credits_counts_at_its_vendors_price(ledger):
    """Written before rows stored credits, or by an older build mid-deploy:
    20 units of Firecrawl at 4 are 80 credits owed, which the platform's
    figure leaves out."""
    async with ledger() as conn:
        await conn.execute(
            "INSERT INTO metered_vendor_calls (user_id, vendor, tool, vendor_credits, status)"
            " VALUES (%s, 'firecrawl', 't', 19.5, 'settled'),"
            " (%s, 'firecrawl', 't', 0.5, 'held')",
            (USER, USER),
        )
        await conn.commit()
    # 84 owed of 100: a 20-credit scrape does not fit, nor 20 credits of Monid.
    assert (await _reserve("firecrawl", 5, allowed=100.0)).verdict == "exceeds"
    assert (await _reserve("monid", 20_000, allowed=100.0, legacy_prices=PRICES)).verdict == (
        "exceeds"
    )
    crawl = await _reserve("firecrawl", 3, allowed=100.0)
    assert (crawl.verdict, crawl.left) == ("ok", 4.0)


async def test_a_call_that_may_shrink_is_held_at_what_is_left(ledger):
    got = await _reserve("monid", 1_000_000, allowed=0.3, shrink=True)

    # 300 units would leave nothing over.
    assert (got.verdict, got.units) == ("ok", 299.0)
    assert (await _reserve("monid", 1_000_000, allowed=0.3, shrink=True)).verdict == "exhausted"


async def test_the_sweep_finds_users_by_the_uncollected_index(ledger):
    async with ledger() as conn:
        index = await (
            await conn.execute(
                "SELECT indexdef FROM pg_indexes WHERE indexname = 'metered_vendor_calls_uncollected'"
            )
        ).fetchone()
        await conn.execute(
            "INSERT INTO workspaces (workspace_id, user_id, name) VALUES (gen_random_uuid(), %s, 'w')",
            (USER,),
        )
        await conn.execute(
            "INSERT INTO metered_vendor_calls (user_id, vendor, tool, vendor_credits, credits,"
            " status, created_at) VALUES (%s, 'monid', 't', 5, 0.005, 'settled',"
            " NOW() - interval '1 hour')",
            (USER,),
        )
        await conn.commit()
    assert "WHERE (collected_at IS NULL)" in index[0]
    # Owing, but with no thread: left for their first turn.
    assert await metered_vendor_calls.owed_users(older_than_s=600, limit=10) == []

    async with ledger() as conn:
        (thread,) = await (
            await conn.execute(
                "INSERT INTO conversation_threads"
                " (conversation_thread_id, workspace_id, current_status, thread_index, title, created_by)"
                " SELECT gen_random_uuid(), workspace_id, 'completed', 0, 't', %s FROM workspaces"
                " RETURNING conversation_thread_id::text",
                (USER,),
            )
        ).fetchone()
        await conn.commit()
    (owing,) = await metered_vendor_calls.owed_users(older_than_s=600, limit=10)
    assert (owing["user_id"], owing["thread_id"]) == (USER, thread)
    assert await metered_vendor_calls.owed_users(older_than_s=600, limit=10, after=USER) == []
    # Not owed long enough yet: left for its own settle or the next pass.
    assert await metered_vendor_calls.owed_users(older_than_s=7200, limit=10) == []


async def test_a_take_prices_each_row_at_what_it_stores_or_its_vendors_price(ledger):
    from src.server.database.metered_vendor_calls import take_owed

    stale = await _reserve("monid", 2_000, allowed=None, rate=1.5)
    async with ledger() as conn:
        await conn.execute(
            "UPDATE metered_vendor_calls SET created_at = NOW() - interval '1 hour' WHERE id = %s",
            (stale.hold_id,),
        )
        await conn.execute(
            "INSERT INTO metered_vendor_calls (user_id, vendor, tool, vendor_credits, status)"
            " VALUES (%s, 'firecrawl', 't', 2.5, 'settled')",
            (USER,),
        )
        await conn.execute(
            "INSERT INTO metered_vendor_calls (user_id, vendor, tool, job_ref, vendor_credits,"
            " rate, status, created_at) VALUES (%s, 'firecrawl', 't', 'crawl:j', 9, 2,"
            " 'held', NOW() - interval '1 hour')",
            (USER,),
        )
        await conn.commit()
        rows = await take_owed(
            conn, USER, stale_after_s=600, vendors=set(PRICES), legacy_prices=PRICES
        )
        await conn.commit()

    by_vendor = sorted((r["vendor"], r["vendor_credits"], r["credits"]) for r in rows)
    assert by_vendor == [
        # A row from before credits: 3 units at today's 4.
        ("firecrawl", 2.5, Decimal("12.0")),
        # A stale job hold netted against nothing charged, at its own rate 2.
        ("firecrawl", 9.0, Decimal("72.0")),
        # A stale hold at what its hold stored, rate 1.5.
        ("monid", 2000.0, Decimal("3.0000")),
    ]


async def test_a_sweep_passes_over_a_job_a_live_settle_holds(ledger):
    """A settle holds its job's lock while it nets a poll; the sweep's take
    leaves that job's stale holds owed rather than wait, and takes the rest."""
    from src.server.database.metered_vendor_calls import take_owed
    from src.server.database.sql_fences import advisory_key

    async with ledger() as conn:
        await conn.execute(
            "INSERT INTO metered_vendor_calls (user_id, vendor, tool, job_ref, vendor_credits,"
            " credits, status, created_at) VALUES (%s, 'firecrawl', 't', 'crawl:j', 3, 12,"
            " 'held', NOW() - interval '1 hour'), (%s, 'firecrawl', 't', NULL, 1, 4,"
            " 'settled', NOW())",
            (USER, USER),
        )
        await conn.commit()

    async def _take(conn):
        rows = await take_owed(
            conn, USER, stale_after_s=600, vendors=set(PRICES), legacy_prices=PRICES,
            skip_locked=True,
        )
        await conn.commit()
        return sorted((r["vendor_credits"], r["credits"]) for r in rows)

    async with ledger() as settling, ledger() as conn:
        await settling.execute(
            "SELECT pg_advisory_xact_lock(%s)",
            (advisory_key("metered_vendor_job", USER, "firecrawl", "crawl:j"),),
        )
        assert await asyncio.wait_for(_take(conn), 5) == [(1.0, Decimal("4"))]
        await settling.commit()
        # Once the settle commits, the next pass takes the job's hold.
        assert await asyncio.wait_for(_take(conn), 5) == [(3.0, Decimal("12"))]



async def test_a_stale_job_hold_with_no_price_keeps_its_credits_and_stays_owed(ledger):
    from src.server.database.metered_vendor_calls import take_owed

    async with ledger() as conn:
        await conn.execute(
            "INSERT INTO metered_vendor_calls (user_id, vendor, tool, job_ref, vendor_credits,"
            " credits, status, created_at) VALUES (%s, 'firecrawl', 't', 'crawl:j', 3, 12,"
            " 'held', NOW() - interval '1 hour')",
            (USER,),
        )
        await conn.commit()
        rows = await take_owed(
            conn, USER, stale_after_s=600, vendors=set(PRICES), legacy_prices={"monid": 0.001}
        )
        await conn.commit()
        stored = await (
            await conn.execute("SELECT vendor_credits::float, credits, status FROM metered_vendor_calls")
        ).fetchall()

    assert rows == [] and stored == [(3.0, Decimal("12"), "held")]
    # Still counted against the balance at what it stores.
    assert (await _reserve("firecrawl", 23, allowed=100.0)).verdict == "exceeds"


async def test_a_hold_reports_the_credits_the_balance_has_left_after_it(ledger):
    # 50 credits of Monid, then 20 of Firecrawl, against 100.
    monid = await _reserve("monid", 50_000, allowed=100.0, shrink=True)
    crawl = await _reserve("firecrawl", 5, allowed=100.0)

    assert (monid.left, crawl.left) == (50.0, 30.0)
    assert (await _reserve("monid", 1, allowed=None)).left is None


async def test_an_answer_that_left_a_hold_out_still_cuts_it_to_what_is_left(ledger):
    """The auth service allowed a fresh read that did not count paid calls
    (its read of them degraded, or a lane absorbed them): spendable 60, owed
    0, with a model turn's 40 in it. The ledger's own holds are what keep the
    70-credit hold off credits that turn already has."""
    monid = await _reserve("monid", 70_000, allowed=100.0, shrink=True)
    crawl = await _reserve("firecrawl", 1, allowed=100.0)
    assert monid.left == 30.0 and crawl.left == 26.0

    shrunk = await metered_vendor_calls.confirm(
        monid.hold_id, user_id=USER, vendor="monid", allowed=60.0,
        price=PRICES["monid"], shrink=True, balance_read_at=time.time(),
    )
    kept = await metered_vendor_calls.confirm(
        crawl.hold_id, user_id=USER, vendor="firecrawl", allowed=60.0,
        price=PRICES["firecrawl"], shrink=False, balance_read_at=time.time(),
    )
    # A still later read finds 55: Firecrawl, which may not shrink, goes.
    dropped = await metered_vendor_calls.confirm(
        crawl.hold_id, user_id=USER, vendor="firecrawl", allowed=55.0,
        price=PRICES["firecrawl"], shrink=False, balance_read_at=time.time(),
    )

    # 4 credits of Firecrawl leave Monid 56, of which it takes a unit under.
    assert (shrunk.verdict, shrunk.units, shrunk.left) == ("ok", 55_999.0, pytest.approx(0.001))
    assert (kept.verdict, kept.units, kept.left) == ("ok", 1, pytest.approx(0.001))
    assert dropped.verdict == "exhausted"
    async with ledger() as conn:
        rows = await (
            await conn.execute(
                "SELECT id, vendor_credits::float, credits::float FROM metered_vendor_calls"
            )
        ).fetchall()
    assert rows == [(monid.hold_id, 55_999.0, 55.999)]


async def test_a_pages_calls_at_once_cannot_pass_its_daily_limit(ledger):
    page = {"allowed": None, "call_id": "page:a", "page_limit": 100.0}
    results = await asyncio.gather(*(_reserve("firecrawl", 15, **page) for _ in range(4)))
    assert sorted(r.verdict for r in results) == ["ok", "page_limit", "page_limit", "page_limit"]
    # What a vendor will hold to is asked for what is left; 60 are spent.
    assert (await _reserve("monid", 90_000, shrink=True, **page)).units == 40_000
    assert (await _reserve("firecrawl", 1, **page)).verdict == "page_limit"
    # Another page's limit is its own, and a day later so is this one's.
    assert (await _reserve("firecrawl", 15, **{**page, "call_id": "page:b"})).verdict == "ok"
    async with ledger() as conn:
        await conn.execute("UPDATE metered_vendor_calls SET created_at = NOW() - INTERVAL '25 hours'")
        await conn.commit()
    assert (await _reserve("firecrawl", 15, **page)).verdict == "ok"


@pytest.mark.parametrize(("cost", "charged"), [(10, 40), (30, 100)])
async def test_a_page_pays_what_a_call_cost_but_never_past_its_limit(ledger, cost, charged):
    page = {"allowed": None, "call_id": "page:a", "page_limit": 100.0}
    hold = await _reserve("firecrawl", 2, **page)
    async with ledger() as conn, conn.transaction():
        row = await metered_vendor_calls.settle(
            conn, hold.hold_id, credits=cost, job_ref=None, price=4.0, page_limit=100.0
        )
    assert float(row["credits"]) == charged
    assert await metered_vendor_calls.page_spent(USER, "page:a") == charged
