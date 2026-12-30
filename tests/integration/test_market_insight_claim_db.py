"""The system insight claim, against real Postgres.

Every backend worker runs the insight schedule and wakes on the same instant,
so only a real database shows that exactly one of them claims the slot.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
import pytest_asyncio

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

WINDOW = timedelta(minutes=30)
IN_FLIGHT = timedelta(minutes=15)


@pytest_asyncio.fixture(loop_scope="session")
async def insights(patched_get_db_connection, test_db_pool):
    yield
    async with test_db_pool.connection() as conn:
        await conn.execute("TRUNCATE market_insights")


async def _claim(type: str = "market_update"):
    from src.packs.finance.database.market_insight import claim_system_insight

    return await claim_system_insight(
        type, fresh_within=WINDOW, in_flight_within=IN_FLIGHT, model="background"
    )


async def _rows(test_db_pool, type: str = "market_update") -> int:
    async with test_db_pool.connection() as conn:
        cur = await conn.execute(
            "SELECT count(*) AS n FROM market_insights WHERE type = %s", (type,)
        )
        return (await cur.fetchone())["n"]


async def _seed(test_db_pool, *, status: str, age: timedelta, completed: bool):
    at = datetime.now(timezone.utc) - age
    async with test_db_pool.connection() as conn:
        await conn.execute(
            """
            INSERT INTO market_insights
                (market_insight_id, type, status, model, created_at, completed_at)
            VALUES (gen_random_uuid(), 'market_update', %s, 'background', %s, %s)
            """,
            (status, at, at if completed else None),
        )


async def test_workers_waking_together_claim_once(insights, test_db_pool):
    # Open every pool slot first, so the claims run side by side on their own
    # sessions instead of queueing for a connection one at a time.
    async def hold():
        async with test_db_pool.connection():
            await asyncio.sleep(0.05)

    await asyncio.gather(*(hold() for _ in range(test_db_pool.max_size)))
    claims = await asyncio.gather(*(_claim() for _ in range(test_db_pool.max_size)))

    assert sum(claim.row is not None for claim in claims) == 1
    assert all(claim.holder_in_flight for claim in claims if claim.row is None)
    assert await _rows(test_db_pool) == 1


async def test_an_in_flight_insight_holds_the_type(insights, test_db_pool):
    await _seed(test_db_pool, status="generating", age=timedelta(minutes=5), completed=False)

    claim = await _claim()
    assert claim.row is None and claim.holder_in_flight


async def test_a_fresh_insight_holds_the_type_and_an_old_one_does_not(
    insights, test_db_pool
):
    await _seed(test_db_pool, status="completed", age=timedelta(minutes=10), completed=True)
    claim = await _claim()
    assert claim.row is None and not claim.holder_in_flight

    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE market_insights SET completed_at = completed_at - interval '1 hour'"
        )
    assert (await _claim()).row is not None


async def test_failed_or_abandoned_rows_do_not_hold_the_type(insights, test_db_pool):
    await _seed(test_db_pool, status="failed", age=timedelta(minutes=1), completed=False)
    # Past the generation bound but inside the staleness window: its worker
    # died, so it no longer holds the type.
    await _seed(test_db_pool, status="generating", age=timedelta(minutes=20), completed=False)

    assert (await _claim()).row is not None


async def test_a_recent_brief_is_found_in_its_language_behind_a_newer_one(insights, test_db_pool):
    from src.packs.finance.database.market_insight import get_user_recent_completed_insight

    now = datetime.now(timezone.utc)
    async with test_db_pool.connection() as conn:
        for locale, minutes in (("zh-CN", 3), ("en-US", 1), ("ja-JP", 9)):
            await conn.execute(
                """
                INSERT INTO market_insights
                    (market_insight_id, user_id, type, status, model, metadata, created_at, completed_at)
                VALUES (gen_random_uuid(), 'reader', 'personalized', 'completed', 'm',
                        jsonb_build_object('locale', %s::text), %s, %s)
                """,
                (locale, now - timedelta(minutes=10), now - timedelta(minutes=minutes)),
            )

    async def found(locale):
        row = await get_user_recent_completed_insight("reader", locale)
        return row and row["metadata"]["locale"]

    assert await found("zh-CN") == "zh-CN"
    assert await found("zh-cn") == "zh-CN"
    assert await found("en-US") == "en-US"
    assert await found("ja-JP") is None  # Finished before the window.


async def test_a_users_abandoned_run_gives_way_and_a_live_one_does_not(insights, test_db_pool):
    from src.packs.finance.database import market_insight as db

    async def ask():
        return await db.create_market_insight_if_not_generating(
            "m", in_flight_within=IN_FLIGHT, type="personalized", user_id="reader"
        )

    async def left(row, age: timedelta):
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE market_insights SET created_at = %s WHERE market_insight_id = %s",
                (datetime.now(timezone.utc) - age, row["market_insight_id"]),
            )

    first = await ask()
    await left(first, timedelta(minutes=5))
    assert await ask() is None

    await left(first, timedelta(minutes=20))
    # Asked for twice at once, one run takes its place.
    second, third = await asyncio.gather(ask(), ask())
    assert (second is None) != (third is None)
    assert (await db.get_market_insight(first["market_insight_id"]))["status"] == "failed"
    # Its worker, if only slow, publishes nothing over the new run.
    assert not await db.complete_market_insight(first["market_insight_id"], "h", "", [], [], [], 1)


async def test_types_claim_independently(insights, test_db_pool):
    assert (await _claim("market_update")).row is not None
    assert (await _claim("post_market")).row is not None


async def test_a_translation_is_kept_beside_another(insights, test_db_pool):
    from src.packs.finance.database.market_insight import get_market_insight, save_translation

    row = (await _claim()).row
    await save_translation(row["market_insight_id"], "zh-CN", {"headline": "芯片"})
    await save_translation(row["market_insight_id"], "ja-JP", {"headline": "半導体"})

    kept = (await get_market_insight(row["market_insight_id"]))["translations"]
    assert kept == {"zh-CN": {"headline": "芯片"}, "ja-JP": {"headline": "半導体"}}


async def test_a_card_reads_a_translation_without_its_stories(insights, test_db_pool):
    from src.packs.finance.database import market_insight as db

    text = {"headline": "芯片", "summary": "", "topics": ["芯片"], "news_items": [{"title": "", "body": ""}]}
    row = (await _claim()).row
    await db.save_translation(row["market_insight_id"], "zh-CN", text)
    await db.complete_market_insight(row["market_insight_id"], "Chips", "", [{}], [{"text": "Chips"}], [], 1)

    card = (await db.get_todays_market_insights())[0]
    assert card["translations"] == {"zh-CN": {k: v for k, v in text.items() if k != "news_items"}}


async def test_a_users_brief_that_runs_past_midnight_is_listed_on_the_day_it_finished(
    insights, test_db_pool
):
    from src.packs.finance.database.market_insight import get_todays_market_insights

    midnight = datetime.now(ZoneInfo("America/New_York")).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    async with test_db_pool.connection() as conn:
        for headline, finished in (
            ("past midnight", midnight + timedelta(minutes=1)),
            ("yesterday", midnight - timedelta(minutes=1)),
        ):
            await conn.execute(
                """
                INSERT INTO market_insights
                    (market_insight_id, user_id, type, status, model, headline, created_at, completed_at)
                VALUES (gen_random_uuid(), 'reader', 'personalized', 'completed', 'm', %s, %s, %s)
                """,
                (headline, midnight - timedelta(minutes=3), finished),
            )

    rows = await get_todays_market_insights("reader")
    assert [row["headline"] for row in rows] == ["past midnight"]
