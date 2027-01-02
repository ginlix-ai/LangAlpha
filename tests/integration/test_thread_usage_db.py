"""A thread's usage breakdown, read from usage rows in the shapes writers store."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio
from psycopg.types.json import Json

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

RATE = 1000.0
T0 = datetime(2026, 1, 5, 12, 0, tzinfo=timezone.utc)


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
    from src.server.services import thread_usage

    with pytest.MonkeyPatch.context() as patched:
        patched.setattr(thread_usage, "USD_TO_CREDITS_RATE", RATE)
        if vendors is not None:
            patched.setattr(thread_usage, "vendor_names", lambda: vendors)
        return (await thread_usage.read_thread_usage(thread_id, caller)).model_dump()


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
    # Made before the work the tests below put in it.
    async with patched_get_db_connection() as conn:
        await conn.execute(
            "UPDATE conversation_threads SET created_at = %s WHERE conversation_thread_id = %s",
            (T0, thread_id),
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
            {"name": "exa_search", "kind": "search", "count": 10},
            {"name": "tavily_search", "kind": "search", "count": 4},
            {"name": "firecrawl_fetch", "kind": "pages", "count": 1},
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
        # A page's is charged to the thread and counted in none of its totals.
        await _charge(conn, user_id, thread_id, ws_id,
                      [{"vendor": "firecrawl", "vendor_credits": 50, "call_id": "page:a",
                        "credits": user_credits(meter, 50)}])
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
        "services": [{"name": "tavily_search", "kind": "search", "count": 2}],
    }
    (firecrawl,) = usage["data_calls"]
    assert (firecrawl["vendor"], firecrawl["label"], firecrawl["units"]) == (
        meter.vendor, meter.label, 36,
    )
    assert firecrawl["charged_credits"] == pytest.approx(paid)
    # A crawl's polls count with the crawl, and a call still held is not listed.
    assert sorted((c["tool"], c["site"], c["count"]) for c in firecrawl["calls"]) == [
        ("alexandria_library_read", None, 1), ("firecrawl_crawl", None, 1),
        ("firecrawl_scrape", None, 1),
    ]


async def test_monid_runs_read_as_their_channels(thread, patched_get_db_connection):
    from src.server.services.egress.platform_accounts import meter_for_vendor
    from src.server.services.metered_charges import _charge, user_credits

    thread_id, ws_id, user_id = thread
    meter = meter_for_vendor("monid")
    async with patched_get_db_connection() as conn:
        for channel, micro_usd in [("reddit.search", 800), ("reddit.search", 800), ("x.search", 5000)]:
            credits = user_credits(meter, micro_usd)
            await _charge(conn, user_id, thread_id, ws_id,
                          [{"vendor": "monid", "vendor_credits": micro_usd, "credits": credits}])
            await conn.execute(
                "INSERT INTO metered_vendor_calls (user_id, thread_id, vendor, tool,"
                " vendor_credits, credits, status) VALUES (%s, %s, 'monid', %s, %s, %s, 'settled')",
                (user_id, thread_id, channel, micro_usd, credits),
            )

    usage = await _usage(thread)

    (monid,) = usage["data_calls"]
    assert (monid["vendor"], monid["label"]) == ("monid", "Monid")
    assert monid["charged_credits"] == pytest.approx(user_credits(meter, 6600))
    assert usage["charged_credits"] == monid["charged_credits"]
    assert monid["calls"] == [
        {"tool": "reddit.search", "site": "reddit", "count": 2},
        {"tool": "x.search", "site": "x", "count": 1},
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
    assert owner_view["tools"]["services"] == [{"name": "tavily_search", "kind": "search", "count": 1}]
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
    assert usage["computers"] == []


def _at(minutes):
    return T0 + timedelta(minutes=minutes)


async def _computer(user_id):
    from src.server.database.computer import create_computer

    computer = await create_computer(
        user_id, kind="e2b", name=f"box {uuid.uuid4().hex[:8]}", status="stopped"
    )
    return str(computer["computer_id"])


async def _up(db, computer_id, user_id, start, end, *, tier="standard", first_end=None):
    """One run of the computer, in minutes past ``T0``; no ``end`` leaves it open."""
    async with db() as conn:
        await conn.execute(
            "INSERT INTO computer_runs (computer_id, user_id, provider_kind, resource_tier,"
            " started_at, ended_at, first_ended_at) VALUES (%s, %s, 'e2b', %s, %s, %s, %s)",
            (computer_id, user_id, tier, _at(start), None if end is None else _at(end),
             None if first_end is None else _at(first_end)),
        )


async def _turn(db, thread_id, index, start, end, *, metadata=None):
    """One turn, in minutes past ``T0``; no ``end`` leaves it running."""
    run_id = str(uuid.uuid4())
    async with db() as conn:
        await conn.execute(
            "INSERT INTO conversation_responses (conversation_response_id,"
            " conversation_thread_id, turn_index, status, created_at, metadata)"
            " VALUES (%s, %s, %s, 'in_progress', %s, %s)",
            (run_id, thread_id, index, _at(start), Json(metadata or {})),
        )
        if end is not None:
            await conn.execute(
                "UPDATE conversation_responses SET status = 'completed', usage_settled_at = %s"
                " WHERE conversation_response_id = %s",
                (_at(end), run_id),
            )


async def _on(db, workspace_id, computer_id):
    async with db() as conn:
        await conn.execute(
            "UPDATE workspaces SET computer_id = %s WHERE workspace_id = %s",
            (computer_id, workspace_id),
        )


def _minutes(usage):
    return {c["resource_tier"]: pytest.approx(c["seconds"] / 60) for c in usage["computers"]}


async def test_computer_time_is_the_runs_the_threads_work_filled(thread, patched_get_db_connection):
    db = patched_get_db_connection
    thread_id, ws_id, user_id = thread
    computer = await _computer(user_id)
    await _on(db, ws_id, computer)
    # Resized between two runs; the first idles past the thread's work, and
    # the second's provider took ten minutes more to stop.
    await _up(db, computer, user_id, 1, 40, tier="standard")
    await _up(db, computer, user_id, 60, 90, tier="xlarge", first_end=80)
    # The turn waits a minute on the start. A subagent overlaps it and goes on
    # after, and so does a background command, past the subagent's end.
    await _turn(db, thread_id, 0, 0, 10)
    async with db() as conn:
        await conn.execute(
            "INSERT INTO subagent_tasks (thread_id, task_id) VALUES (%s, 'k1')", (thread_id,)
        )
        await conn.execute(
            "INSERT INTO subagent_runs (thread_id, task_id, started_at) VALUES (%s, 'k1', %s)",
            (thread_id, _at(5)),
        )
        await conn.execute(
            "UPDATE subagent_runs SET status = 'completed', finalized_at = %s"
            " WHERE thread_id = %s",
            (_at(15), thread_id),
        )
        await conn.execute(
            "INSERT INTO command_runs (command_id, conversation_thread_id, user_id, workspace_id,"
            " computer_id, tool, log_path, job_ref, status, started_at, ended_at)"
            " VALUES ('bg-0123456789ab', %s, %s, %s, %s, 'Bash', '/l', '{}', 'completed', %s, %s)",
            (thread_id, user_id, ws_id, computer, _at(14), _at(21)),
        )
    await _turn(db, thread_id, 1, 75, 85)
    # Still going, so it is counted once it settles, as its tokens are.
    await _turn(db, thread_id, 2, 86, None)

    assert _minutes(await _usage(thread, vendors={})) == {"standard": 20, "xlarge": 5}


async def test_computer_time_follows_the_computer_each_turn_ran_on(thread, patched_get_db_connection):
    db = patched_get_db_connection
    thread_id, ws_id, user_id = thread
    before, now, stand_in = [await _computer(user_id) for _ in range(3)]
    await _on(db, ws_id, now)
    async with db() as conn:
        await conn.execute(
            "INSERT INTO workspace_moves (move_id, user_id, workspace_id, source_computer_id,"
            " target_computer_id, phase, runner_id, committed_at)"
            " VALUES (%s, %s, %s, %s, %s, 'done', %s, %s)",
            (str(uuid.uuid4()), user_id, ws_id, before, now, str(uuid.uuid4()), _at(30)),
        )
    # All three are up throughout, so a turn put on the wrong one still counts.
    await _up(db, before, user_id, 0, 100, tier="standard")
    await _up(db, now, user_id, 0, None, tier="performance")
    await _up(db, stand_in, user_id, 0, 100, tier="max")
    await _turn(db, thread_id, 0, 0, 7)
    await _turn(db, thread_id, 1, 40, 43)
    await _turn(db, thread_id, 2, 50, 51, metadata={"stand_in_computer": stand_in})

    assert _minutes(await _usage(thread, vendors={})) == {
        "standard": 7, "performance": 3, "max": 1,
    }


async def test_a_fork_has_no_part_in_the_time_its_copied_subagents_took(
    thread, patched_get_db_connection
):
    """A fork copies its source's finished subagent runs with the start they
    had, so its agent can go on with their tasks."""
    db = patched_get_db_connection
    thread_id, ws_id, user_id = thread
    computer = await _computer(user_id)
    await _on(db, ws_id, computer)
    await _up(db, computer, user_id, 0, 60)
    async with db() as conn:
        await conn.execute(
            "UPDATE conversation_threads SET created_at = %s WHERE conversation_thread_id = %s",
            (_at(30), thread_id),
        )
        await conn.execute(
            "INSERT INTO subagent_tasks (thread_id, task_id) VALUES (%s, 'k1')", (thread_id,)
        )
        for start, end in ((5, 25), (40, 47)):
            await conn.execute(
                "INSERT INTO subagent_runs (task_run_id, thread_id, task_id, started_at)"
                " VALUES (%s, %s, 'k1', %s)",
                (run_id := str(uuid.uuid4()), thread_id, _at(start)),
            )
            await conn.execute(
                "UPDATE subagent_runs SET status = 'completed', finalized_at = %s"
                " WHERE task_run_id = %s",
                (_at(end), run_id),
            )

    assert _minutes(await _usage(thread, vendors={})) == {"standard": 7}


async def _bot_threads(db, ws_id, user_id):
    """A bot's conversation, the thread it handed work to, and the one that
    thread handed on, each as ``_row`` takes a thread."""
    from src.server.database import bots as bots_db
    from src.server.database.conversation.threads_write import (
        BotConversation,
        HandedOff,
        create_thread,
    )

    bot_id = str(uuid.uuid4())
    chat, work, further = [str(uuid.uuid4()) for _ in range(3)]
    async with db() as conn, conn.transaction():
        await bots_db.insert_bot(
            conn, bot_id=bot_id, user_id=user_id, name="Mira", handle=f"mira-{bot_id[:6]}",
            description="Watch semis.", reach="all", workspace_id=ws_id, settings={},
            keeps_description=False,
        )
    for thread_id, title, bot in [
        (chat, "Mira", BotConversation(bot_id)),
        (work, "Chip capex", HandedOff(chat, user_id)),
        (further, "Suppliers", HandedOff(work, user_id)),
    ]:
        await create_thread(
            conversation_thread_id=thread_id, workspace_id=ws_id,
            current_status="completed", title=title, bot=bot,
        )
    return bot_id, *[(t, ws_id, user_id) for t in (chat, work, further)]


async def test_a_bots_usage_is_its_conversations_and_every_thread_it_led_to(
    thread, patched_get_db_connection
):
    from src.server.services.thread_usage import read_bot_usage

    db = patched_get_db_connection
    _, ws_id, user_id = thread
    bot_id, chat, work, further = await _bot_threads(db, ws_id, user_id)
    await _row(chat, token_usage={"per_call_costs": [_call("model-a", "platform", 100, 10, cost=0.01)]},
               token_credits=10.0)
    await _row(work, token_usage={"per_call_costs": [_call("model-a", "platform", 1000, 100, cost=0.1)]},
               token_credits=100.0, infra_credits=4.0, services={"tavily_search": {"count": 2}})
    # Both ran a task of the same id, which are two tasks, on accounts of the
    # person's own that differ.
    for of, tokens, billing in ((work, 300, "byok"), (further, 5000, "oauth")):
        await _row(of, msg_type="task", token_usage={
            "per_call_costs": [_call("model-b", billing, tokens, 0, cost=0.2)], "task_id": "t1"})
    # Not the bot's, though in the same workspace.
    await _row(thread, token_usage={"per_call_costs": [_call("model-a", "platform", 9, 9, cost=1)]},
               token_credits=999.0)
    # Archiving a thread takes back none of what it used.
    async with db() as conn:
        await conn.execute(
            "UPDATE conversation_threads SET archived_at = NOW() WHERE conversation_thread_id = %s",
            (work[0],),
        )

    usage = await read_bot_usage(bot_id, user_id)

    assert usage.name == "Mira"
    assert usage.tokens.total == 110 + 1100 + 300 + 5000
    assert usage.charged_credits == pytest.approx(114.0)
    assert [(m.model, m.tokens) for m in usage.models] == [
        ("model-b", 5000), ("model-a", 1210), ("model-b", 300)]
    assert usage.conversation.model_dump() == {
        "thread_id": chat[0], "tokens": 110, "charged_credits": pytest.approx(10.0),
        "own_value_usd": 0.0, "billing_types": ["platform"],
    }
    # Each thread names its own payers, and the threads together all of them.
    assert [t.billing_types for t in usage.handed_off.threads] == [["oauth"], ["byok", "platform"]]
    assert usage.handed_off.billing_types == ["byok", "oauth", "platform"]
    assert [(t.thread_id, t.title, t.tokens, t.charged_credits, t.own_value_usd, t.can_open)
            for t in usage.handed_off.threads] == [
        (further[0], "Suppliers", 5000, 0.0, pytest.approx(0.2), True),
        (work[0], "Chip capex", 1400, pytest.approx(104.0), pytest.approx(0.2), True),
    ]
    assert (usage.handed_off.thread_count, usage.handed_off.tokens,
            usage.handed_off.charged_credits, usage.handed_off.own_value_usd) == (
        2, 6400, pytest.approx(104.0), pytest.approx(0.4))
    # What each thread's own page says adds up to the bot's.
    each = [await _usage(t) for t in (chat, work, further)]
    assert sum(u["tokens"]["total"] for u in each) == usage.tokens.total
    assert sum(u["charged_credits"] for u in each) == pytest.approx(usage.charged_credits)
    assert await read_bot_usage(bot_id, "someone-else") is None


async def test_a_bots_threads_are_named_in_the_order_and_up_to_the_limit_asked_for(
    thread, patched_get_db_connection
):
    from src.server.services.thread_usage import read_bot_usage

    db = patched_get_db_connection
    _, ws_id, user_id = thread
    bot_id, _chat, work, further = await _bot_threads(db, ws_id, user_id)
    # The one made first used the fewest tokens and ran last.
    await _row(further, token_usage={"per_call_costs": [
        _call("model-a", "platform", 5000, 0, cost=0.01)]}, token_credits=1.0)
    for _ in range(2):
        between = datetime.now(timezone.utc)
        await _row(work, token_usage={"per_call_costs": [
            _call("model-a", "platform", 100, 0, cost=0.01)]}, token_credits=50.0)

    async def read(**asked):
        return await read_bot_usage(bot_id, user_id, **asked)

    async def order(**asked):
        return [t.thread_id for t in (await read(**asked)).handed_off.threads]

    assert await order() == await order(sort="tokens") == [further[0], work[0]]
    assert await order(sort="recent") == [work[0], further[0]]
    assert await order(sort="recent", limit=1) == [work[0]]
    # What the limit leaves out is still counted.
    whole, first = await read(), await read(limit=1)
    names = {"handed_off": {"threads"}}
    assert first.model_dump(exclude=names) == whole.model_dump(exclude=names)
    # When it last ran, not when it first did.
    last_at = {t.thread_id: t.last_at for t in whole.handed_off.threads}
    assert last_at[further[0]] < between <= last_at[work[0]]


async def test_deleting_a_bots_thread_takes_nothing_off_what_the_bot_used(
    thread, patched_get_db_connection
):
    from src.server.database.bots import delete_bot
    from src.server.database.conversation.threads_write import create_thread, delete_thread
    from src.server.services.thread_usage import read_bot_usage

    db = patched_get_db_connection
    _, ws_id, user_id = thread
    bot_id, chat, work, further = await _bot_threads(db, ws_id, user_id)
    for of, credits in ((chat, 1.0), (work, 20.0), (further, 300.0), (thread, 5000.0)):
        await _row(of, token_usage={"per_call_costs": [
            _call("model-a", "platform", 100, 10, cost=0.01)]},
            token_credits=credits, infra_credits=1.0, services={"tavily_search": {"count": 2}})
    before = await read_bot_usage(bot_id, user_id)

    # The bot's, and one that never was.
    await delete_thread(work[0])
    await delete_thread(thread[0])
    after = await read_bot_usage(bot_id, user_id)

    kept = {"handed_off"}
    assert after.model_dump(exclude=kept) == before.model_dump(exclude=kept)
    assert after.charged_credits == pytest.approx(324.0)
    assert [t.thread_id for t in after.handed_off.threads] == [further[0]]
    assert after.handed_off.thread_count == before.handed_off.thread_count == 2
    assert after.handed_off.charged_credits == pytest.approx(322.0)
    assert after.handed_off.deleted.model_dump() == {
        "thread_count": 1, "tokens": 110, "charged_credits": pytest.approx(21.0),
        "own_value_usd": 0.0, "billing_types": ["platform"],
    }

    # Made again under its id, as a send to it does, the thread is its row's.
    await create_thread(
        conversation_thread_id=work[0], workspace_id=ws_id, current_status="completed",
    )
    again = await read_bot_usage(bot_id, user_id)
    assert (again.handed_off.thread_count, again.handed_off.deleted.thread_count) == (1, 0)
    assert again.charged_credits == pytest.approx(303.0)
    # Deleting that one, which is no bot's, does not hand it back.
    await delete_thread(work[0])
    again = await read_bot_usage(bot_id, user_id)
    assert again.handed_off.deleted.thread_count == 0
    assert again.charged_credits == pytest.approx(303.0)

    await delete_bot(bot_id, user_id)
    async with db() as conn:
        cur = await conn.execute("SELECT 1 FROM bot_deleted_threads")
        assert await cur.fetchone() is None


async def test_a_bots_threads_at_work_together_count_a_minute_once(
    thread, patched_get_db_connection
):
    from src.server.services.thread_usage import read_bot_usage

    db = patched_get_db_connection
    _, ws_id, user_id = thread
    bot_id, chat, work, _further = await _bot_threads(db, ws_id, user_id)
    computer = await _computer(user_id)
    await _on(db, ws_id, computer)
    await _up(db, computer, user_id, 0, 60)
    await _turn(db, chat[0], 0, 0, 10)
    await _turn(db, work[0], 0, 5, 25)

    usage = await read_bot_usage(bot_id, user_id)

    assert [(c.resource_tier, c.seconds / 60) for c in usage.computers] == [
        ("standard", pytest.approx(25))]


async def test_a_new_bot_reads_zero(thread, patched_get_db_connection):
    from src.server.services.thread_usage import read_bot_usage

    _, ws_id, user_id = thread
    bot_id, *_ = await _bot_threads(patched_get_db_connection, ws_id, user_id)

    usage = await read_bot_usage(bot_id, user_id)

    assert (usage.tokens.total, usage.charged_credits, usage.models) == (0, 0.0, [])
    assert usage.handed_off.thread_count == 2
    assert {(t.tokens, t.last_at) for t in usage.handed_off.threads} == {(0, None)}
