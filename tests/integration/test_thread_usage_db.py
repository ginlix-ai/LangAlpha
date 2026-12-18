"""A thread's usage breakdown, read from usage rows in the shapes writers store."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

import pytest
import pytest_asyncio

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

RATE = 1000.0


def _call(model, billing, input_tokens, output_tokens, cached=0, cache_5m=0, cost=0.0):
    """One per-call record as ``calculate_cost_from_per_call_records`` stores it."""
    breakdown = {"cache_5m_creation": {"tokens": cache_5m, "cost": 0.0}} if cache_5m else {}
    call = {
        "model_name": model,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cached_tokens": cached,
        "cost": cost,
        "breakdown": breakdown,
    }
    if billing is not None:
        call["billing_type"] = billing
    return call


def _by_model(calls):
    out = {}
    for c in calls:
        m = out.setdefault(
            c["model_name"],
            {"input_tokens": 0, "output_tokens": 0, "cached_tokens": 0, "total_cost": 0.0},
        )
        m["input_tokens"] += c["input_tokens"]
        m["output_tokens"] += c["output_tokens"]
        m["cached_tokens"] += c["cached_tokens"]
        m["total_cost"] += c["cost"]
    return out


async def _row(thread, *, token_usage, msg_type="agent", token_credits=0.0,
               infra_credits=0.0, services=None, is_byok=False, sender=None):
    from src.server.database.conversation.usage import create_usage_record

    thread_id, ws_id, owner = thread
    user_id = sender or owner
    await create_usage_record(
        {
            "conversation_usage_id": str(uuid.uuid4()),
            "conversation_response_id": str(uuid.uuid4()),
            "user_id": user_id,
            "conversation_thread_id": thread_id,
            "workspace_id": ws_id,
            "msg_type": msg_type,
            "token_usage": token_usage,
            "infrastructure_usage": {"services": services} if services else None,
            "token_credits": token_credits,
            "infrastructure_credits": infra_credits,
            "total_credits": token_credits + infra_credits,
            "is_byok": is_byok,
            "created_at": datetime.now(timezone.utc),
        }
    )


async def _usage(thread, vendors=None, caller=None):
    """The response as the route builds it for ``caller`` (the thread's owner
    unless given), with ``vendors`` in place of the real platform accounts'
    when given."""
    thread_id, _, owner = thread
    caller = caller or owner
    from src.server.database.conversation.usage import get_thread_usage_breakdown
    from src.server.database.metered_vendor_calls import job_counts_of_thread
    from src.server.services.metered_charges import PAID_DATA_CALLS
    from src.server.services.thread_usage import shape_thread_usage, vendor_names

    return shape_thread_usage(
        thread_id,
        await get_thread_usage_breakdown(thread_id, caller=caller, paid_data_verb=PAID_DATA_CALLS),
        await job_counts_of_thread(thread_id, caller),
        RATE,
        vendor_names() if vendors is None else vendors,
    ).model_dump()


@pytest_asyncio.fixture
async def thread(seed_workspace, patched_get_db_connection):
    from src.server.database.conversation import create_thread

    thread_id = str(uuid.uuid4())
    await create_thread(
        conversation_thread_id=thread_id,
        workspace_id=str(seed_workspace["workspace_id"]),
        current_status="completed",
        msg_type="agent",
    )
    return thread_id, str(seed_workspace["workspace_id"]), seed_workspace["user_id"]


async def test_breakdown_splits_tokens_payers_and_agents(thread, patched_get_db_connection):
    from src.server.database.conversation.usage import get_thread_token_totals

    thread_id = thread[0]
    turn = [
        _call("model-a", "platform", 1000, 100, cached=600, cache_5m=150, cost=0.01),
        _call("model-a", "byok", 500, 50, cached=100, cost=0.02),
    ]
    await _row(
        thread,
        token_usage={"by_model": _by_model(turn), "per_call_costs": turn},
        token_credits=10.0,
        infra_credits=4.0,
        services={"tavily_search": {"count": 2, "type": "basic"}},
    )
    # A compact between turns is the main agent's, under an id of its own.
    compact = [_call("model-b", None, 300, 30, cost=0.003)]
    await _row(
        thread,
        token_usage={"by_model": _by_model(compact), "per_call_costs": compact,
                     "between_turns": "compact"},
        token_credits=3.0,
    )
    # An older writer kept by_model alone; its payer is the row's flag.
    await _row(
        thread,
        token_usage={"by_model": {"model-old": {"input_tokens": 80, "output_tokens": 8,
                                                "cached_tokens": 20, "total_cost": 0.5}}},
        is_byok=True,
    )
    # One subagent task over two rounds, and a tool-only task.
    for _ in range(2):
        sub = [_call("model-b", "oauth", 2000, 200, cached=1500, cost=0.1)]
        await _row(
            thread,
            msg_type="task",
            token_usage={"by_model": _by_model(sub), "per_call_costs": sub,
                         "task_id": "t1", "agent_id": "research:t1", "subagent_type": "research"},
            infra_credits=1.0,
            services={"tavily_search": {"count": 1}, "exa_search": {"count": 5}},
        )
    await _row(
        thread,
        msg_type="task",
        token_usage={"by_model": {}, "per_call_costs": [], "task_id": "t2",
                     "subagent_type": "data-prep"},
        infra_credits=2.0,
        services={"firecrawl_fetch": {"count": 1}},
    )
    async with patched_get_db_connection() as conn:
        await conn.execute(
            "INSERT INTO subagent_tasks (thread_id, task_id, description, subagent_type) "
            "VALUES (%s, 't1', 'Map the market', 'research')",
            (thread_id,),
        )

    usage = await _usage(thread, vendors={})

    assert usage["tokens"] == {
        # Fresh input is each call's input less its cache reads and writes.
        "input": (1000 - 600 - 150) + (500 - 100) + 300 + (80 - 20) + 2 * (2000 - 1500),
        "cached": 600 + 100 + 20 + 2 * 1500,
        "cache_write": 150,
        "output": 100 + 50 + 30 + 8 + 2 * 200,
        "total": 1100 + 550 + 330 + 88 + 2 * 2200,
    }
    totals = await get_thread_token_totals(thread_id)
    assert usage["tokens"]["total"] == totals["input_tokens"] + totals["output_tokens"]

    assert usage["charged_credits"] == pytest.approx(10 + 4 + 3 + 2 * 1 + 2)
    # What the rows charged less their tool charges.
    assert usage["model_credits"] == pytest.approx(10 + 3)
    assert usage["list_value_usd"] == pytest.approx(0.01 + 0.02 + 0.003 + 0.5 + 0.2)
    assert usage["credits_per_usd"] == RATE

    models = {(m["model"], m["billing_type"]): m for m in usage["models"]}
    assert [m["tokens"] for m in usage["models"]] == [4400, 1100, 550, 330, 88]
    assert models[("model-a", "platform")]["charged_credits"] == pytest.approx(10.0)
    assert models[("model-b", "platform")]["charged_credits"] == pytest.approx(3.0)
    assert models[("model-a", "byok")]["charged_credits"] == 0.0
    assert models[("model-b", "oauth")]["list_value_usd"] == pytest.approx(0.2)

    assert usage["tools"] == {
        "charged_credits": pytest.approx(4 + 2 + 2),
        "services": [
            {"name": "exa_search", "count": 10},
            {"name": "tavily_search", "count": 4},
            {"name": "firecrawl_fetch", "count": 1},
        ],
    }

    t1, t2 = usage["subagents"]
    assert t1 == {
        "task_id": "t1", "description": "Map the market",
        "subagent_type": "research", "tokens": 4400,
        "charged_credits": pytest.approx(2.0), "list_value_usd": pytest.approx(0.2),
        "billing_types": ["oauth"],
    }
    assert (t2["task_id"], t2["description"], t2["subagent_type"], t2["tokens"],
            t2["billing_types"]) == ("t2", None, "data-prep", 0, [])
    assert t2["charged_credits"] == pytest.approx(2.0)


async def test_a_model_carries_what_its_rows_charged(thread):
    """A row records one charge for its model calls, at the rate it was written
    with; its platform calls share it by list cost, whatever today's rate."""
    turn = [
        _call("model-x", "platform", 100, 10, cost=0.01),
        _call("model-y", "platform", 300, 30, cost=0.03),
        _call("model-x", "byok", 50, 5, cost=0.02),
    ]
    # Charged at 2,000 credits a dollar, not the 1,000 the read is given.
    await _row(thread, token_usage={"per_call_costs": turn}, token_credits=80.0)
    # A record from before calls named their payer was paid as its row was,
    # and the oldest BYOK rows charged for their models.
    unnamed = [_call("model-z", None, 40, 4, cost=0.05)]
    await _row(thread, token_usage={"per_call_costs": unnamed}, is_byok=True)
    charged = [_call("model-w", None, 40, 4, cost=0.03)]
    await _row(thread, token_usage={"per_call_costs": charged}, is_byok=True, token_credits=30.0)

    usage = await _usage(thread, vendors={})

    models = {(m["model"], m["billing_type"]): m["charged_credits"] for m in usage["models"]}
    assert models == {
        ("model-x", "platform"): pytest.approx(20.0),
        ("model-y", "platform"): pytest.approx(60.0),
        ("model-x", "byok"): 0.0,
        ("model-z", "byok"): 0.0,
        ("model-w", "platform"): pytest.approx(30.0),
    }
    assert usage["model_credits"] == pytest.approx(110.0)


async def test_an_unpriced_calls_cache_writes_read_as_writes(thread):
    """A model with no price leaves its call's breakdown empty; the writes are
    counted beside it."""
    call = _call("custom-model", "byok", 100, 10)
    call["cache_write_tokens"] = 40
    await _row(thread, token_usage={"per_call_costs": [call]}, is_byok=True)

    tokens = (await _usage(thread, vendors={}))["tokens"]

    assert (tokens["input"], tokens["cache_write"], tokens["total"]) == (60, 40, 110)


async def test_paid_data_calls_read_apart_from_the_agents_tools(thread, patched_get_db_connection):
    from src.server.services.egress.platform_accounts import meter_for_vendor
    from src.server.services.metered_charges import _charge, user_credits

    thread_id, ws_id, user_id = thread
    await _row(
        thread, token_usage={"by_model": {}, "per_call_costs": []},
        infra_credits=4.0, services={"tavily_search": {"count": 2}},
    )
    meter = meter_for_vendor("firecrawl")
    async with patched_get_db_connection() as conn:
        # Each settle charges its call on a usage row of its own.
        for units in (30, 6):
            await _charge(conn, user_id, thread_id, ws_id,
                          [{"vendor": "firecrawl", "vendor_credits": units,
                            "credits": user_credits(meter, units)}])
        for tool, job, status in [
            ("alexandria_library_read", None, "settled"),
            ("firecrawl_scrape", None, "settled"),
            ("firecrawl_crawl", "job-1", "settled"),
            ("firecrawl_check_crawl_status", "job-1", "settled"),
            ("firecrawl_search", None, "held"),
        ]:
            await conn.execute(
                "INSERT INTO metered_vendor_calls "
                "(user_id, thread_id, vendor, tool, job_ref, vendor_credits, status) "
                "VALUES (%s, %s, 'firecrawl', %s, %s, 1, %s)",
                (user_id, thread_id, tool, job, status),
            )

    # The vendor and its label come from the real platform accounts.
    usage = await _usage(thread)

    paid = user_credits(meter, 36)
    assert paid > 0
    assert usage["charged_credits"] == pytest.approx(4 + paid)
    assert usage["model_credits"] == 0.0
    assert usage["tools"] == {
        "charged_credits": pytest.approx(4.0),
        "services": [{"name": "tavily_search", "count": 2}],
    }
    (firecrawl,) = usage["data_calls"]
    assert (firecrawl["vendor"], firecrawl["label"], firecrawl["units"]) == (
        meter.vendor, meter.label, 36,
    )
    assert firecrawl["charged_credits"] == pytest.approx(paid)
    # A crawl's polls count with the crawl, and a call still held is not listed.
    assert sorted((c["tool"], c["count"]) for c in firecrawl["calls"]) == [
        ("alexandria_library_read", 1), ("firecrawl_crawl", 1), ("firecrawl_scrape", 1),
    ]


async def test_a_member_sees_every_members_tokens_and_only_their_own_costs(thread):
    """A shared thread's rows are recorded as their senders. Each reader gets
    the thread's tokens, and only their own charges, payers and tools."""
    member = "member-" + uuid.uuid4().hex[:8]
    mine = [_call("model-a", "platform", 100, 10, cost=0.01)]
    await _row(thread, token_usage={"per_call_costs": mine}, token_credits=10.0,
               infra_credits=1.0, services={"tavily_search": {"count": 1}})
    theirs = [_call("model-b", "byok", 400, 40, cost=0.2)]
    await _row(thread, token_usage={"per_call_costs": theirs}, infra_credits=3.0,
               services={"exa_search": {"count": 3}}, sender=member)
    task = [_call("model-b", "platform", 200, 20, cost=0.05)]
    await _row(thread, msg_type="task", sender=member, token_credits=50.0,
               token_usage={"per_call_costs": task, "task_id": "t9",
                            "subagent_type": "research"})

    owner_view = await _usage(thread, vendors={})
    member_view = await _usage(thread, vendors={}, caller=member)

    for usage in (owner_view, member_view):
        assert usage["tokens"]["total"] == 110 + 440 + 220
    assert (owner_view["charged_credits"], owner_view["model_credits"]) == (
        pytest.approx(11.0), pytest.approx(10.0),
    )
    assert owner_view["list_value_usd"] == pytest.approx(0.01)
    assert {(m["model"], m["billing_type"]): (m["tokens"], m["charged_credits"], m["list_value_usd"])
            for m in owner_view["models"]} == {
        ("model-a", "platform"): (110, pytest.approx(10.0), pytest.approx(0.01)),
        ("model-b", "member"): (660, 0.0, 0.0),
    }
    assert owner_view["tools"]["services"] == [{"name": "tavily_search", "count": 1}]
    (t9,) = owner_view["subagents"]
    assert (t9["tokens"], t9["charged_credits"], t9["list_value_usd"], t9["billing_types"]) == (
        220, 0.0, 0.0, [],
    )

    assert member_view["charged_credits"] == pytest.approx(53.0)
    assert {(m["model"], m["billing_type"]) for m in member_view["models"]} == {
        ("model-a", "member"), ("model-b", "byok"), ("model-b", "platform"),
    }
    assert member_view["tools"]["charged_credits"] == pytest.approx(3.0)
    (t9,) = member_view["subagents"]
    assert (t9["charged_credits"], t9["billing_types"]) == (pytest.approx(50.0), ["platform"])


async def test_a_thread_without_rows_reads_zero(thread):
    usage = await _usage(thread, vendors={})

    assert usage["tokens"] == {"input": 0, "cached": 0, "cache_write": 0, "output": 0, "total": 0}
    assert (usage["charged_credits"], usage["model_credits"], usage["list_value_usd"]) == (
        0.0, 0.0, 0.0,
    )
    assert usage["tools"] == {"charged_credits": 0.0, "services": []}
    assert usage["models"] == [] and usage["subagents"] == [] and usage["data_calls"] == []
