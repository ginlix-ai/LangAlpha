"""Wakeups against real Postgres.

Which slots fire, which are skipped, who may cancel what, and what the order
backstop catches are decided in SQL (one expression per rule, under row
locks), so only a real database shows each row ends where the contract says.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio

# Imported before the fixture patches each loaded module's connection.
from src.packs.finance.database import order_reconciliation

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


@pytest_asyncio.fixture(loop_scope="session")
async def thread(patched_get_db_connection, test_db_pool):
    from src.server.database.conversation import create_thread
    from src.server.database.user import create_user
    from src.server.database.workspace import create_workspace

    user_id = f"wakeups-test-{uuid.uuid4().hex[:12]}"
    await create_user(user_id=user_id, email=f"{user_id}@example.com", name="Test")
    workspace = await create_workspace(
        user_id=user_id, name="Wakeups", status="running"
    )
    workspace_id = str(workspace["workspace_id"])
    thread_id = str(uuid.uuid4())
    await create_thread(
        conversation_thread_id=thread_id,
        workspace_id=workspace_id,
        current_status="completed",
    )
    try:
        yield SimpleNamespace(
            id=thread_id,
            thread_id=thread_id,
            user_id=user_id,
            workspace_id=workspace_id,
        )
    finally:
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "DELETE FROM hook_outbox WHERE conversation_thread_id = %s",
                (thread_id,),
            )
            await conn.execute(
                "DELETE FROM order_attempts WHERE user_id = %s", (user_id,)
            )
            await conn.execute(
                "DELETE FROM conversation_threads WHERE workspace_id = %s",
                (workspace_id,),
            )
            await conn.execute(
                "DELETE FROM workspaces WHERE workspace_id = %s", (workspace_id,)
            )
            await conn.execute("DELETE FROM users WHERE user_id = %s", (user_id,))


def _slots(n: int) -> tuple[datetime, ...]:
    """``n`` slots, all already due, a minute apart."""
    start = datetime.now(timezone.utc) - timedelta(minutes=n + 5)
    return tuple(start + timedelta(minutes=i) for i in range(n))


async def _arm(thread, **fields):
    from src.server.database.wakeups.arm import WakeupSpec, arm_wakeups

    [row] = await arm_wakeups(thread.id, thread.user_id, [WakeupSpec(**fields)])
    assert row is not None
    return row


async def _cron(thread, n: int):
    return await _arm(
        thread, kind="cron", timezone="UTC", cron="*/5 * * * *", schedule=_slots(n)
    )


async def _notices(db_conn, wakeup_id: str) -> list[dict]:
    cur = await db_conn.execute(
        "SELECT payload FROM hook_outbox WHERE payload->>'wakeup_id' = %s ORDER BY created_at",
        (str(wakeup_id),),
    )
    return [r["payload"] for r in await cur.fetchall()]


async def _row(db_conn, wakeup_id: str) -> dict:
    cur = await db_conn.execute(
        "SELECT * FROM wakeups WHERE wakeup_id = %s", (str(wakeup_id),)
    )
    return await cur.fetchone()


# --- the cap ----------------------------------------------------------------


async def test_the_cap_leaves_out_the_specs_past_it(thread):
    from src.server.database.wakeups.arm import WakeupSpec, arm_wakeups

    future = datetime.now(timezone.utc) + timedelta(hours=1)
    specs = [
        WakeupSpec(kind="at", timezone="UTC", schedule=(future + timedelta(minutes=i),))
        for i in range(4)
    ]
    rows = await arm_wakeups(thread.id, thread.user_id, specs, cap=3)
    assert [row is not None for row in rows] == [True, True, True, False]


# --- fire_due_slots ---------------------------------------------------------


async def test_a_series_fires_once_while_unread_and_its_last_slot_always_arrives(
    thread, db_conn
):
    from src.server.database.wakeups.fire import fire_due_slots, mark_delivered

    row = await _cron(thread, 4)

    consumed = [
        r
        for r in await fire_due_slots()
        if str(r["wakeup_id"]) == str(row["wakeup_id"])
    ]

    assert [(r["seq"], r["fired"]) for r in consumed] == [
        (1, True),  # nothing unread yet
        (2, False),  # slot 1 is still unread
        (3, False),
        (4, True),  # the last one always arrives
    ]
    final = await _row(db_conn, row["wakeup_id"])
    assert final["status"] == "finished"
    assert final["fires_done"] == 4
    assert final["last_fired_seq"] == 4
    assert final["next_fire_at"] is None
    # Two notices, not four.
    assert [p["seq"] for p in await _notices(db_conn, row["wakeup_id"])] == [1, 4]
    for seq in (1, 4):
        assert await mark_delivered(row["wakeup_id"], "fire", seq, None)
    assert (await _row(db_conn, row["wakeup_id"]))["delivered_seq"] == 4


async def test_a_slot_is_not_consumed_twice(thread):
    from src.server.database.wakeups.fire import fire_due_slots

    row = await _cron(thread, 2)
    first = [
        r
        for r in await fire_due_slots()
        if str(r["wakeup_id"]) == str(row["wakeup_id"])
    ]
    again = [
        r
        for r in await fire_due_slots()
        if str(r["wakeup_id"]) == str(row["wakeup_id"])
    ]
    assert len(first) == 2
    assert again == []


async def test_reading_a_fire_lets_the_next_slot_fire(thread, db_conn):
    from src.server.database.wakeups.fire import fire_due_slots, mark_delivered

    row = await _arm(
        thread,
        kind="cron",
        timezone="UTC",
        cron="*/5 * * * *",
        schedule=(
            datetime.now(timezone.utc) - timedelta(minutes=10),
            datetime.now(timezone.utc) + timedelta(hours=1),
        ),
    )
    [first] = [
        r
        for r in await fire_due_slots()
        if str(r["wakeup_id"]) == str(row["wakeup_id"])
    ]
    assert (first["seq"], first["fired"]) == (1, True)
    assert await mark_delivered(str(row["wakeup_id"]), "fire", 1, None) is True
    # A second stamp of the same slot is no news.
    assert await mark_delivered(str(row["wakeup_id"]), "fire", 1, None) is False
    assert (await _row(db_conn, row["wakeup_id"]))["delivered_seq"] == 1


# --- the look before a wake --------------------------------------------------


async def _checked(thread, ask="Has X happened?"):
    """A series that looks first, with its first look owed and two slots to come."""
    from src.server.database.wakeups.fire import fire_due_slots

    now = datetime.now(timezone.utc)
    row = await _arm(
        thread, kind="cron", timezone="UTC", cron="*/5 * * * *",
        schedule=(now - timedelta(minutes=1), now + timedelta(hours=1), now + timedelta(hours=2)),
        check={"ask": ask},
    )
    await fire_due_slots()
    return str(row["wakeup_id"])


async def _jobs(db_conn, wakeup_id: str) -> list[str]:
    cur = await db_conn.execute(
        "SELECT hook_type FROM hook_outbox WHERE payload->>'wakeup_id' = %s ORDER BY created_at", (wakeup_id,)
    )
    return [r["hook_type"] for r in await cur.fetchall()]


def _found(woke: bool) -> dict:
    return {"at": "2026-12-31T17:00:00+00:00", "state": "wake" if woke else "quiet", "note": "seen", "woke": woke}


async def test_a_nul_in_a_checks_text_costs_no_wakeup(thread):
    from src.server.database.wakeups.read import get_wakeup

    row = await get_wakeup(await _checked(thread, ask="Has X\x00 happened?"))
    assert row["check_spec"] == {"ask": "Has X happened?"}


async def test_a_checked_fire_owes_a_look_and_no_notice(thread, db_conn):
    wakeup_id = await _checked(thread)
    assert await _jobs(db_conn, wakeup_id) == ["wakeup_check"]


@pytest.mark.parametrize("woke", [True, False])
async def test_a_look_settles_its_slot_once(thread, db_conn, woke):
    from src.server.database.wakeups.fire import settle_check

    wakeup_id = await _checked(thread)
    seq = (await _row(db_conn, wakeup_id))["last_fired_seq"]
    assert await settle_check(wakeup_id, seq, _found(woke)) is True
    # A look run again after a crash counts for nothing.
    assert await settle_check(wakeup_id, seq, _found(not woke)) is False

    row = await _row(db_conn, wakeup_id)
    assert [(e["seq"], e["woke"]) for e in row["check_log"]] == [(seq, woke)]
    assert await _jobs(db_conn, wakeup_id) == ["wakeup_check", *(["wakeup"] if woke else [])]
    # A quiet slot is read by nobody, so the series goes on to its next one.
    assert row["delivered_seq"] == (0 if woke else seq)


@pytest.mark.parametrize(("earlier", "ends"), [(22, False), (23, True)])
async def test_the_24th_wake_ends_its_series(thread, db_conn, earlier, ends):
    """Its looks may number 100, but not the turns it starts."""
    from src.server.database.wakeups.fire import settle_check

    wakeup_id = await _checked(thread)
    woken = json.dumps([{**_found(True), "seq": -n} for n in range(1, earlier + 1)] + [{**_found(False), "seq": 0}])
    await db_conn.execute("UPDATE wakeups SET check_log = %s::jsonb WHERE wakeup_id = %s", (woken, wakeup_id))
    assert await settle_check(wakeup_id, 1, _found(True)) is True
    row = await _row(db_conn, wakeup_id)
    left = (row["status"], row["stop_reason"], len(row["schedule"]), row["next_fire_at"] is None)
    assert left == (("finished", "woke", 1, True) if ends else ("armed", None, 3, False))
    assert await _jobs(db_conn, wakeup_id) == ["wakeup_check", "wakeup"]


@pytest.mark.parametrize("first", [1, 2])
async def test_two_looks_at_once_start_no_25th_turn(thread, db_conn, first):
    """A series' last slot comes due beside a look still running, and either may end first."""
    from src.server.database.wakeups.fire import dead_checks, fire_due_slots, settle_check

    wakeup_id = await _checked(thread)
    woken = json.dumps([{**_found(True), "seq": -n} for n in range(1, 24)])
    await db_conn.execute(
        "UPDATE wakeups SET check_log = %s::jsonb, schedule = ARRAY[schedule[1], NOW() - interval '1 second'], "
        "next_fire_at = NOW() - interval '1 second' WHERE wakeup_id = %s",
        (woken, wakeup_id),
    )
    await fire_due_slots()
    assert (await _row(db_conn, wakeup_id))["status"] == "finished"
    assert await settle_check(wakeup_id, first, _found(True)) is True
    assert await settle_check(wakeup_id, 3 - first, _found(True)) is False
    row = await _row(db_conn, wakeup_id)
    assert (row["last_fired_seq"], len(row["schedule"]), row["stop_reason"]) == (first, first, "woke")
    assert await _jobs(db_conn, wakeup_id) == ["wakeup_check", "wakeup_check", "wakeup"]
    await db_conn.execute("UPDATE hook_outbox SET status = 'dead', completed_at = NOW() WHERE hook_type = 'wakeup_check'")
    assert [r for r in await dead_checks() if str(r["wakeup_id"]) == wakeup_id] == []


async def test_a_series_that_looks_first_may_hold_100_slots(thread):
    now = datetime.now(timezone.utc)
    row = await _arm(
        thread, kind="cron", timezone="UTC", cron="0 * * * *", check={"script": "a.py"}, stop_reason="100",
        schedule=tuple(now + timedelta(hours=n) for n in range(1, 101)),
    )
    assert len(row["schedule"]) == 100


async def test_a_slot_whose_check_died_is_owed_an_answer_until_it_has_one(thread, db_conn):
    from src.server.database.wakeups.fire import dead_checks, settle_check

    async def dead() -> list[int]:
        return [r["seq"] for r in await dead_checks() if str(r["wakeup_id"]) == wakeup_id]

    wakeup_id = await _checked(thread)
    assert await dead() == []
    await db_conn.execute(
        "UPDATE hook_outbox SET status = 'dead', completed_at = NOW() WHERE payload->>'wakeup_id' = %s", (wakeup_id,)
    )
    assert await dead() == [1]
    assert await settle_check(wakeup_id, 1, _found(True)) is True
    assert await dead() == []


async def test_only_the_run_told_of_a_failed_check_still_set_must_speak(thread, db_conn):
    from src.server.database.wakeups.cancel import cancel_wakeups
    from src.server.database.wakeups.fire import mark_delivered, settle_check
    from src.server.database.wakeups.read import failing_check_told

    wakeup_id, run, other = await _checked(thread), str(uuid.uuid4()), str(uuid.uuid4())
    await settle_check(wakeup_id, 1, {**_found(True), "state": "failed"})
    assert await failing_check_told(thread.id, run) is False
    await mark_delivered(wakeup_id, "fire", 1, run)
    assert [await failing_check_told(thread.id, r) for r in (run, other, None)] == [True, False, False]
    await cancel_wakeups(thread.id, [wakeup_id], by="agent")
    assert await failing_check_told(thread.id, run) is False


async def test_a_look_that_ends_after_its_wakeup_was_cancelled_wakes_nobody(thread, db_conn):
    from src.server.database.wakeups.cancel import cancel_wakeups
    from src.server.database.wakeups.fire import settle_check

    wakeup_id = await _checked(thread)
    seq = (await _row(db_conn, wakeup_id))["last_fired_seq"]
    [outcome] = await cancel_wakeups(thread.id, [wakeup_id], by="user")
    assert outcome.outcome == "cancelled"
    assert await settle_check(wakeup_id, seq, _found(True)) is False
    assert "wakeup" not in await _jobs(db_conn, wakeup_id)


# --- cancel -----------------------------------------------------------------


async def test_cancel_outcomes_by_id_and_by_short_id(thread):
    from src.server.database.wakeups import read
    from src.server.database.wakeups.cancel import cancel_wakeups

    future = datetime.now(timezone.utc) + timedelta(hours=1)
    row = await _arm(thread, kind="at", timezone="UTC", schedule=(future,))
    assert (await read.get_thread_wakeup(thread.id, row["short_id"]))["wakeup_id"] == row["wakeup_id"]

    [first] = await cancel_wakeups(thread.id, [row["short_id"]], by="agent")
    assert first.outcome == "cancelled"
    assert first.row["status"] == "cancelled"
    assert first.row["cancelled_by"] == "agent"

    [again] = await cancel_wakeups(thread.id, [str(row["wakeup_id"])], by="agent")
    assert again.outcome == "not_pending"

    [unknown] = await cancel_wakeups(thread.id, ["w_zzzz"], by="agent")
    assert (unknown.outcome, unknown.row) == ("not_pending", None)


async def test_a_fire_past_recall_is_too_late_for_the_agent_but_not_for_a_forced_cancel(
    thread, db_conn
):
    from src.server.database.wakeups.cancel import cancel_wakeups
    from src.server.database.wakeups.fire import fire_due_slots

    row = await _arm(thread, kind="at", timezone="UTC", schedule=_slots(1))
    await fire_due_slots()
    # A running turn is about to show the notice: it holds the job.
    await db_conn.execute(
        'UPDATE hook_outbox SET payload = payload || \'{"steered_run_id": "r_test"}\'::jsonb '
        "WHERE payload->>'wakeup_id' = %s",
        (str(row["wakeup_id"]),),
    )

    [late] = await cancel_wakeups(thread.id, [row["short_id"]], by="agent")
    assert late.outcome == "too_late"
    assert (await _row(db_conn, row["wakeup_id"]))["status"] == "fired"

    [forced] = await cancel_wakeups(thread.id, [row["short_id"]], by="archive")
    assert forced.outcome == "cancelled"


async def test_cancelling_an_unread_fire_in_reach_closes_its_notice(thread, db_conn):
    from src.server.database.wakeups.cancel import cancel_wakeups
    from src.server.database.wakeups.fire import fire_due_slots

    row = await _arm(thread, kind="at", timezone="UTC", schedule=_slots(1))
    await fire_due_slots()

    [out] = await cancel_wakeups(thread.id, None, by="user")

    assert out.outcome == "cancelled"
    cur = await db_conn.execute(
        "SELECT status FROM hook_outbox WHERE payload->>'wakeup_id' = %s",
        (str(row["wakeup_id"]),),
    )
    assert [r["status"] for r in await cur.fetchall()] == ["done"]


@pytest.mark.parametrize("unanswered", [False, True])
async def test_a_wake_post_with_no_answer_keeps_its_notices_past_recall(
    thread, db_conn, unanswered
):
    # The head's wake POST may yet be admitted carrying both notices, after a
    # refusal held the head and its rider, so a cancel cannot call them back.
    from src.server.database.runs import outbox
    from src.server.database.runs import outbox_alerts
    from src.server.database.wakeups.cancel import cancel_wakeups
    from src.server.database.wakeups.fire import fire_due_slots
    from src.server.database.wakeups.riders import gather_wakeup_riders

    for _ in range(2):
        await _arm(thread, kind="at", timezone="UTC", schedule=_slots(1))
    await fire_due_slots()
    [head] = [
        r
        for r in await outbox.claim_outbox_jobs(limit=50, max_attempts=5)
        if str(r["conversation_thread_id"]) == thread.id
    ]
    head_id = str(head["hook_outbox_id"])
    assert len(await gather_wakeup_riders(head_id, attempts=head["attempts"])) == 1
    if unanswered:
        await outbox.merge_job_payload(head_id, {"unanswered": True})
    assert await outbox_alerts.exhaust_alert(head_id, attempts=head["attempts"])

    outcomes = await cancel_wakeups(thread.id, None, by="user")

    assert [o.outcome for o in outcomes] == ["too_late" if unanswered else "cancelled"] * 2
    cur = await db_conn.execute(
        "SELECT status FROM hook_outbox WHERE conversation_thread_id = %s",
        (thread.id,),
    )
    assert [r["status"] for r in await cur.fetchall()] == (
        ["pending"] * 2 if unanswered else ["done"] * 2
    )


@pytest.mark.parametrize("gone", ["archive", "workspace"])
async def test_the_close_sweep_leaves_an_owed_wakeup_notice_to_its_executor(
    thread, db_conn, gone
):
    # Archive and workspace delete end a thread's wakeups once, after their
    # commit; when that fails the notice's executor is the one left to end
    # the wakeup, so the sweep makes a waiting one due rather than close it.
    from src.server.database.runs import outbox
    from src.server.database.runs import outbox_alerts
    from src.server.database.wakeups.cancel import cancel_open
    from src.server.database.wakeups.fire import fire_due_slots, mark_delivered

    owed = await _arm(thread, kind="at", timezone="UTC", schedule=_slots(1))
    delivered = await _arm(thread, kind="at", timezone="UTC", schedule=_slots(1))
    await fire_due_slots()
    jobs = {}
    for _ in range(2):  # one claim per thread at a time; a waiting one blocks none
        [job] = [
            r
            for r in await outbox.claim_outbox_jobs(limit=50, max_attempts=5)
            if str(r["conversation_thread_id"]) == thread.id
        ]
        assert await outbox_alerts.exhaust_alert(str(job["hook_outbox_id"]), attempts=job["attempts"])
        jobs[job["payload"]["wakeup_id"]] = job
    assert await mark_delivered(str(delivered["wakeup_id"]), "fire", 1, None)
    if gone == "archive":
        await db_conn.execute(
            "UPDATE conversation_threads SET archived_at = NOW()"
            " WHERE conversation_thread_id = %s",
            (thread.id,),
        )
    else:
        await db_conn.execute(
            "UPDATE workspaces SET status = 'deleted' WHERE workspace_id = %s",
            (thread.workspace_id,),
        )

    closed = await outbox_alerts.close_unowed_waiting_alerts()

    assert [c["hook_outbox_id"] for c in closed if str(c["conversation_thread_id"]) == thread.id] == [
        jobs[str(delivered["wakeup_id"])]["hook_outbox_id"]
    ]
    [due] = [
        r
        for r in await outbox.claim_outbox_jobs(limit=50, max_attempts=5)
        if str(r["conversation_thread_id"]) == thread.id
    ]
    assert due["payload"]["wakeup_id"] == str(owed["wakeup_id"])
    # What its executor does on this thread: end the wakeup, then drop the notice.
    await cancel_open(thread_id=thread.id, by=gone)
    assert await outbox.ack_outbox_job(str(due["hook_outbox_id"]), attempts=due["attempts"])
    row = await _row(db_conn, owed["wakeup_id"])
    assert (row["status"], row["cancelled_by"]) == ("cancelled", gone)


async def test_a_wake_the_claude_plan_refused_waits_for_the_reset_then_comes_due(thread, db_conn):
    # Held until a minute past the reset with its rider, each carrying the
    # hold: no turn's ending makes it due before then, a live turn may still
    # take it in, and the listing reads when the plan resets.
    from src.server.database.runs import outbox
    from src.server.database.runs import notification_parking
    from src.server.database.runs import outbox_alerts
    from src.server.database.runs import report_holds
    from src.server.database.wakeups.fire import fire_due_slots
    from src.server.database.wakeups.read import list_thread_wakeups
    from src.server.database.wakeups.riders import gather_wakeup_riders

    for _ in range(2):
        await _arm(thread, kind="at", timezone="UTC", schedule=_slots(1))
    await fire_due_slots()
    [head] = [
        r
        for r in await outbox.claim_outbox_jobs(limit=50, max_attempts=5)
        if str(r["conversation_thread_id"]) == thread.id
    ]
    head_id, attempts = str(head["hook_outbox_id"]), head["attempts"]
    assert len(await gather_wakeup_riders(head_id, attempts=attempts)) == 1
    reset = (datetime.now(timezone.utc) + timedelta(hours=2)).replace(microsecond=0)
    hold = {"reset_at": reset.isoformat(), "window": "five_hour"}

    assert not await outbox_alerts.exhaust_alert(head_id, attempts=attempts + 1, plan_hold=hold)
    assert await outbox_alerts.exhaust_alert(head_id, attempts=attempts, plan_hold=hold)

    async def jobs():
        cur = await db_conn.execute(
            "SELECT hook_outbox_id, status, next_retry_at, payload FROM hook_outbox"
            " WHERE conversation_thread_id = %s ORDER BY created_at",
            (thread.id,),
        )
        return await cur.fetchall()

    held = await jobs()
    assert [(j["status"], j["next_retry_at"]) for j in held] == [("pending", reset + timedelta(minutes=1))] * 2
    assert all(j["payload"]["plan_hold"] == hold and j["payload"]["exhausted"] for j in held)
    assert not [
        r
        for r in await outbox.claim_outbox_jobs(limit=50, max_attempts=5)
        if str(r["conversation_thread_id"]) == thread.id
    ]
    await notification_parking.release_deferred_notifications(db_conn, thread.id)
    assert [j["next_retry_at"] for j in await jobs()] == [reset + timedelta(minutes=1)] * 2
    steerable = await report_holds.list_steerable_report_jobs(thread.id)
    assert {str(j["hook_outbox_id"]) for j in steerable} == {str(j["hook_outbox_id"]) for j in held}
    listed = await list_thread_wakeups(thread.id, ended_since=datetime.now(timezone.utc) - timedelta(days=1))
    assert [(w["notice_waiting"], w["notice_plan_hold"]) for w in listed] == [(True, hold)] * 2

    await db_conn.execute(
        "UPDATE hook_outbox SET next_retry_at = NOW() - interval '1 second'"
        " WHERE conversation_thread_id = %s",
        (thread.id,),
    )
    [due] = [
        r
        for r in await outbox.claim_outbox_jobs(limit=50, max_attempts=5)
        if str(r["conversation_thread_id"]) == thread.id
    ]
    assert str(due["hook_outbox_id"]) == head_id
    assert due["payload"]["plan_hold"] == hold
    # The claim ends the hold: an ordinary job from here, the hold kept for
    # the wake to name, and the listing no longer says it waits.
    assert not await outbox_alerts.end_plan_hold(head_id, attempts=due["attempts"] + 1)
    assert await outbox_alerts.end_plan_hold(head_id, attempts=due["attempts"])
    [ended] = [j for j in await jobs() if str(j["hook_outbox_id"]) == head_id]
    assert ("plan_hold" in ended["payload"], "exhausted" in ended["payload"], ended["payload"]["plan_waited"]) == (
        False, False, hold,
    )
    listed = await list_thread_wakeups(thread.id, ended_since=datetime.now(timezone.utc) - timedelta(days=1))
    assert [w["notice_plan_hold"] for w in listed] == [None, None]
    # Its claims before the hold stop counting: a refusal at the ceiling they
    # reached backs off rather than holding it for the thread's next turn.
    assert await outbox.nack_outbox_job(head_id, attempts=due["attempts"], max_attempts=due["attempts"]) == "pending"


async def test_a_wake_with_no_room_for_a_claude_code_turn_asks_again_by_the_clock_unspent(thread, db_conn):
    from src.server.database.runs import outbox
    from src.server.database.runs import outbox_alerts
    from src.server.database.wakeups.fire import fire_due_slots

    await _arm(thread, kind="at", timezone="UTC", schedule=_slots(1))
    await fire_due_slots()

    async def claim():
        [job] = [
            r
            for r in await outbox.claim_outbox_jobs(limit=50, max_attempts=5)
            if str(r["conversation_thread_id"]) == thread.id
        ]
        return str(job["hook_outbox_id"]), job["attempts"]

    head_id, attempts = await claim()
    assert not await outbox_alerts.wait_for_room(head_id, attempts=attempts + 1, wait_s=60)
    assert await outbox_alerts.wait_for_room(head_id, attempts=attempts, wait_s=60)
    cur = await db_conn.execute(
        "SELECT status, next_retry_at - NOW() AS wait, payload FROM hook_outbox WHERE hook_outbox_id = %s",
        (head_id,),
    )
    row = await cur.fetchone()
    assert (row["status"], row["payload"]["waited"], "exhausted" in row["payload"]) == ("pending", 1, False)
    assert timedelta(seconds=30) < row["wait"] <= timedelta(seconds=60)

    await db_conn.execute(
        "UPDATE hook_outbox SET next_retry_at = NOW() - interval '1 second' WHERE hook_outbox_id = %s",
        (head_id,),
    )
    _, attempts = await claim()
    # The claim it waited out does not count toward the ceiling.
    assert await outbox.nack_outbox_job(head_id, attempts=attempts, max_attempts=attempts) == "pending"


async def test_the_close_sweep_makes_a_wake_held_for_the_plan_due_on_an_archived_thread(thread, db_conn):
    # Its executor ends the wakeup now, rather than at a reset days away.
    from src.server.database.runs import outbox
    from src.server.database.runs import outbox_alerts
    from src.server.database.wakeups.fire import fire_due_slots

    await _arm(thread, kind="at", timezone="UTC", schedule=_slots(1))
    await fire_due_slots()
    [head] = [
        r
        for r in await outbox.claim_outbox_jobs(limit=50, max_attempts=5)
        if str(r["conversation_thread_id"]) == thread.id
    ]
    reset = datetime.now(timezone.utc) + timedelta(days=3)
    hold = {"reset_at": reset.isoformat(), "window": "seven_day", "known": True}
    assert await outbox_alerts.exhaust_alert(str(head["hook_outbox_id"]), attempts=head["attempts"], plan_hold=hold)
    await db_conn.execute(
        "UPDATE conversation_threads SET archived_at = NOW() WHERE conversation_thread_id = %s",
        (thread.id,),
    )

    await outbox_alerts.close_unowed_waiting_alerts()

    [due] = [
        r
        for r in await outbox.claim_outbox_jobs(limit=50, max_attempts=5)
        if str(r["conversation_thread_id"]) == thread.id
    ]
    assert due["hook_outbox_id"] == head["hook_outbox_id"]

async def test_cancel_open_takes_exactly_one_scope(thread):
    from src.server.database.wakeups.cancel import cancel_open

    with pytest.raises(ValueError):
        await cancel_open(by="user")
    with pytest.raises(ValueError):
        await cancel_open(by="user", user_id=thread.user_id, thread_id=thread.id)


@pytest.mark.parametrize("scope", ["thread_id", "workspace_id", "user_id"])
async def test_cancel_open_by_scope_closes_every_open_wakeup_in_it(thread, scope):
    from src.server.database.wakeups.cancel import cancel_open

    future = datetime.now(timezone.utc) + timedelta(hours=1)
    rows = [
        await _arm(
            thread, kind="at", timezone="UTC", schedule=(future + timedelta(minutes=i),)
        )
        for i in range(2)
    ]
    value = getattr(thread, scope)

    done = await cancel_open(by="archive", **{scope: value})

    assert {o.wakeup_id for o in done[thread.id]} == {str(r["wakeup_id"]) for r in rows}
    assert {o.outcome for o in done[thread.id]} == {"cancelled"}


async def test_switching_wakeups_off_cancels_without_a_post_commit_read(
    thread, db_conn, monkeypatch
):
    from src.server.services import features
    from src.server.services.wakeups import cancel

    wakeup = await _cron(thread, 2)
    monkeypatch.setitem(features._FEATURE_OFF_HOOKS, "wakeups", [cancel.setting_off])
    reread = AsyncMock(side_effect=ConnectionError("preference read unavailable"))
    monkeypatch.setattr(features, "read_feature_overrides", reread)

    states = await features.set_feature_override(thread.user_id, "wakeups", False)
    assert not next(s for s in states if s.key == "wakeups").enabled
    await features.set_feature_override(thread.user_id, "wakeups", True)
    reread.assert_not_awaited()
    row = await _row(db_conn, wakeup["wakeup_id"])
    assert (row["status"], row["cancelled_by"]) == ("cancelled", "setting_off")


# --- the order backstop -----------------------------------------------------


async def _attempt(
    db_conn, thread, *, status: str, filled: float | None, unlisted: bool = False
) -> str:
    cur = await db_conn.execute(
        """
        INSERT INTO order_attempts
            (user_id, thread_id, message_id, tool_call_id, vendor, status,
             vendor_order_id, filled_qty, order_json, unlisted_at)
        VALUES (%s, %s, %s, %s, 'moomoo', %s, %s, %s, '{"qty": 100}'::jsonb,
                CASE WHEN %s THEN NOW() END)
        RETURNING attempt_id::text AS id
        """,
        (
            thread.user_id,
            thread.id,
            uuid.uuid4().hex,
            uuid.uuid4().hex,
            status,
            "7712045",
            filled,
            unlisted,
        ),
    )
    return (await cur.fetchone())["id"]


async def _watch(thread, attempt_id: str, baseline: float):
    return await _arm(
        thread,
        kind="order",
        attempt_id=attempt_id,
        vendor_order_id="7712045",
        baseline_filled_qty=baseline,
        expires_at=datetime.now(timezone.utc) + timedelta(hours=6),
    )


async def test_submission_watch_follows_partial_fills_to_completion(thread, db_conn, monkeypatch):
    from src.config import env
    from src.packs.finance.wakeups.fire import fire_order_wakeups
    from src.server.database.wakeups.contract import event_row
    from src.server.services.wakeups.message import notice_payload

    monkeypatch.setattr(env, "APNS_ENABLED", True)
    attempt = await _attempt(db_conn, thread, status="submitted", filled=None)
    await db_conn.execute(
        "UPDATE order_attempts SET vendor_order_id = NULL, conversation_response_id = %s, "
        "action = 'place', order_json = order_json || jsonb_build_object('submission_id', 'exact') "
        "WHERE attempt_id = %s", (uuid.uuid4(), attempt),
    )
    watch = await _arm(
        thread, kind="order", attempt_id=attempt,
        expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    assert not await fire_order_wakeups([attempt])
    await db_conn.execute(
        "UPDATE order_attempts SET vendor_order_id = 'late', status = 'partially_filled', "
        "filled_qty = 2 WHERE attempt_id = %s", (attempt,),
    )
    [partial] = await fire_order_wakeups([attempt])
    assert partial["status"] == "armed" and partial["vendor_order_id"] == "late"
    assert partial["baseline_filled_qty"] == 2
    assert not await fire_order_wakeups([attempt])
    await db_conn.execute(
        "UPDATE order_attempts SET status = 'filled', filled_qty = 100 WHERE attempt_id = %s",
        (attempt,),
    )
    # Even a parked partial must not block a terminal alert.
    [final] = await fire_order_wakeups(None)
    assert final["status"] == "fired" and final["last_fired_seq"] == 2
    assert final["order_outcome"]["outcome"] == "filled"
    assert not await fire_order_wakeups(None)
    notices = await _notices(db_conn, watch["wakeup_id"])
    assert sorted(r["seq"] for r in notices) == [1, 1, 2, 2]
    first = next(r for r in notices if r["seq"] == 1 and "wake_body" not in r)
    delivered = notice_payload(event_row(final, first), "fire", 1)
    assert delivered.detail.filled_qty == 2 and not delivered.last
    assert delivered.detail.continuing
    assert delivered.fired_at == partial["last_fired_at"]
    assert all("fire_snapshot" not in r for r in notices if "wake_body" in r)
    assert [r["wake_body"] for r in notices if "wake_body" in r] == [
        "Order partially filled", "Order filled",
    ]


async def _submission(thread, db_conn, *, order_id="late"):
    attempt = await _attempt(db_conn, thread, status="submitted", filled=None)
    await db_conn.execute(
        "UPDATE order_attempts SET action = 'place', vendor_order_id = %s, "
        "order_json = order_json || jsonb_build_object('submission_id', 'exact') "
        "WHERE attempt_id = %s", (order_id, attempt),
    )
    watch = await _arm(
        thread, kind="order", attempt_id=attempt, vendor_order_id=order_id,
        expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    return attempt, watch["wakeup_id"]


async def _fill(db_conn, attempt, qty, *, final=False):
    from src.packs.finance.wakeups.fire import fire_order_wakeups

    await db_conn.execute(
        "UPDATE order_attempts SET status = %s, filled_qty = %s WHERE attempt_id = %s",
        ("filled" if final else "partially_filled", qty, attempt),
    )
    assert len(await fire_order_wakeups([attempt])) == 1


async def _claim_notice(thread):
    from src.server.database.runs import outbox

    [job] = [
        r for r in await outbox.claim_outbox_jobs(limit=50, max_attempts=5)
        if str(r["conversation_thread_id"]) == thread.id and r["hook_type"] == "wakeup"
    ]
    return job


async def test_inline_delivery_cannot_acknowledge_an_earlier_claimed_fill(thread, db_conn, test_db_uri):
    from src.packs.migrate import BASE_CHAIN, Postgres
    from src.server.database.runs.report_holds import list_steerable_report_jobs
    from src.server.database.wakeups.fire import job_owed, mark_delivered
    from src.server.services.wakeups.inline import stamp_held_wakeups

    pg = Postgres(test_db_uri.replace("postgresql://", "postgresql+psycopg://", 1))

    attempt, wid = await _submission(thread, db_conn)
    await _fill(db_conn, attempt, 1)
    first = await _claim_notice(thread)
    await _fill(db_conn, attempt, 100, final=True)
    [later] = await list_steerable_report_jobs(thread.id)
    assert later["payload"]["seq"] == 2
    await stamp_held_wakeups([later], str(uuid.uuid4()))
    assert not await job_owed(str(later["hook_outbox_id"]))
    [(revision, reason)] = pg.refusals(BASE_CHAIN, ["176"])
    assert revision == "176" and "delivery" in reason
    assert not await mark_delivered(wid, "fire", 2, None)
    assert await job_owed(str(first["hook_outbox_id"]))
    assert (await _row(db_conn, wid))["delivered_seq"] == 0
    assert await mark_delivered(wid, "fire", 1, str(uuid.uuid4()))
    assert not await job_owed(str(first["hook_outbox_id"]))
    assert (await _row(db_conn, wid))["delivered_seq"] == 2
    assert pg.refusals(BASE_CHAIN, ["176"]) == []


async def test_a_full_rider_batch_leaves_the_excluded_fill_owed(thread, db_conn):
    from src.server.database.runs import outbox_alerts
    from src.server.database.wakeups.fire import job_owed
    from src.server.database.wakeups.read import list_thread_wakeups
    from src.server.database.wakeups.riders import gather_wakeup_riders
    from src.server.services.wakeups.delivery import stamp

    attempt, wid = await _submission(thread, db_conn)
    for qty in range(1, 22):
        await _fill(db_conn, attempt, qty)
    head = await _claim_notice(thread)
    head_id, attempts = str(head["hook_outbox_id"]), head["attempts"]
    riders = await gather_wakeup_riders(head_id, attempts=attempts)
    assert len(riders) == 20
    excluded = riders[-1]
    reset = datetime.now(timezone.utc) + timedelta(hours=2)
    hold = {"reset_at": reset.isoformat(), "window": "five_hour"}
    assert await outbox_alerts.exhaust_alert(head_id, attempts=attempts, plan_hold=hold)

    await _fill(db_conn, attempt, 100, final=True)
    fresh = await _claim_notice(thread)
    assert fresh["payload"]["seq"] == 22
    batch = await gather_wakeup_riders(str(fresh["hook_outbox_id"]), attempts=fresh["attempts"])
    assert [r["payload"]["seq"] for r in batch] == list(range(1, 21))
    run = str(uuid.uuid4())
    for job in [fresh, *batch]:
        assert await stamp(job, run)
    assert await job_owed(str(excluded["hook_outbox_id"]))
    assert not await job_owed(str(fresh["hook_outbox_id"]))
    [pending] = await list_thread_wakeups(thread.id, ended_since=None)
    assert pending["delivered_seq"] == 20 and pending["notice_plan_hold"] == hold
    assert not pending["notice_too_late"]
    assert await stamp(excluded, str(uuid.uuid4()))
    assert (await _row(db_conn, wid))["delivered_seq"] == 22
    assert await list_thread_wakeups(thread.id, ended_since=None) == []


async def test_downgrade_refuses_even_a_cancelled_watch_without_an_id(thread, db_conn, test_db_uri):
    from src.packs.migrate import BASE_CHAIN, Postgres

    pg = Postgres(test_db_uri.replace("postgresql://", "postgresql+psycopg://", 1))
    _, wid = await _submission(thread, db_conn, order_id=None)
    await db_conn.execute(
        "UPDATE wakeups SET status = 'cancelled', cancelled_by = 'user', cancelled_at = NOW() "
        "WHERE wakeup_id = %s", (wid,),
    )
    [(revision, reason)] = pg.refusals(BASE_CHAIN, ["176"])
    assert revision == "176" and "vendor_order_id" in reason
    await db_conn.execute("UPDATE wakeups SET vendor_order_id = 'late' WHERE wakeup_id = %s", (wid,))
    assert pg.refusals(BASE_CHAIN, ["176"]) == []


async def test_the_backstop_fires_a_wakeup_whose_order_filled_or_ended(thread, db_conn):
    from src.packs.finance.wakeups.fire import fire_order_wakeups

    untouched = await _watch(
        thread, await _attempt(db_conn, thread, status="working", filled=0), 0
    )
    moved = await _watch(
        thread, await _attempt(db_conn, thread, status="working", filled=40), 0
    )
    ended = await _watch(
        thread, await _attempt(db_conn, thread, status="cancelled", filled=0), 0
    )

    fired = {str(r["wakeup_id"]): r for r in await fire_order_wakeups(None)}

    assert str(untouched["wakeup_id"]) not in fired
    assert fired[str(moved["wakeup_id"])]["order_outcome"]["outcome"] == "partial"
    assert fired[str(moved["wakeup_id"])]["status"] == "fired"
    assert fired[str(ended["wakeup_id"])]["order_outcome"]["outcome"] == "cancelled"
    assert (await _row(db_conn, untouched["wakeup_id"]))["status"] == "armed"

    # A second pass over the same state fires nothing: the guard is the status.
    assert await fire_order_wakeups(None) == []
    # And one notice each reached the thread.
    assert len(await _notices(db_conn, moved["wakeup_id"])) == 1


@pytest.mark.parametrize(
    "status, filled, unlisted, outcome",
    [
        ("expired", 0, False, "expired"),
        ("expired", 40, False, "partial_expired"),
        # A staged order the vendor's list reported confirmed has no unlisted
        # stamp; one that only left the list keeps it.
        ("handed_off", 0, False, "confirmed"),
        ("handed_off", 0, True, "handed_off"),
    ],
)
async def test_the_backstop_names_how_an_order_ended(
    thread, db_conn, status, filled, unlisted, outcome
):
    from src.packs.finance.wakeups.fire import fire_order_wakeups

    row = await _watch(
        thread,
        await _attempt(
            db_conn, thread, status=status, filled=filled, unlisted=unlisted
        ),
        0,
    )

    fired = {str(r["wakeup_id"]): r for r in await fire_order_wakeups(None)}

    assert fired[str(row["wakeup_id"])]["order_outcome"]["outcome"] == outcome


async def test_a_fill_already_there_when_the_wakeup_was_set_does_not_fire_it(
    thread, db_conn
):
    from src.packs.finance.wakeups.fire import fire_order_wakeups

    row = await _watch(
        thread, await _attempt(db_conn, thread, status="working", filled=40), 40
    )
    assert await fire_order_wakeups(None) == []
    assert (await _row(db_conn, row["wakeup_id"]))["status"] == "armed"


async def test_an_order_already_watched_gets_its_wakeup_back(thread, db_conn):
    from src.server.database.wakeups.arm import WakeupSpec, arm_wakeups

    attempt = await _attempt(db_conn, thread, status="working", filled=0)
    first = await _watch(thread, attempt, 0)

    spec = WakeupSpec(
        kind="order",
        label="NVDA entry",
        attempt_id=attempt,
        vendor_order_id="7712045",
        baseline_filled_qty=0,
        expires_at=datetime.now(timezone.utc) + timedelta(hours=6),
    )
    # The thread is full apart from it, and the second set still succeeds:
    # the order takes no new room.
    [row] = await arm_wakeups(thread.id, thread.user_id, [spec], cap=1)

    assert str(row["wakeup_id"]) == str(first["wakeup_id"])
    assert row["label"] == "NVDA entry"
    cur = await db_conn.execute(
        "SELECT COUNT(*) AS n FROM wakeups WHERE attempt_id = %s", (attempt,)
    )
    assert (await cur.fetchone())["n"] == 1


async def test_setting_an_order_wakeup_again_moves_its_lapse_out(thread, db_conn):
    """Setting it again before the lapse is how a long-resting order is kept
    followed, so the reused wakeup lapses no sooner than the new one would."""
    from src.server.database.wakeups.arm import WakeupSpec, arm_wakeups

    attempt = await _attempt(db_conn, thread, status="working", filled=0)
    first = await _watch(thread, attempt, 0)
    later = datetime.now(timezone.utc) + timedelta(days=30)

    def spec(expires_at):
        return WakeupSpec(
            kind="order",
            attempt_id=attempt,
            vendor_order_id="7712045",
            baseline_filled_qty=0,
            expires_at=expires_at,
        )

    [row] = await arm_wakeups(thread.id, thread.user_id, [spec(later)])
    assert str(row["wakeup_id"]) == str(first["wakeup_id"])
    assert row["expires_at"] == later
    # A shorter one never pulls it back in.
    [row] = await arm_wakeups(thread.id, thread.user_id, [spec(later - timedelta(days=20))])
    assert row["expires_at"] == later


async def test_a_fired_order_wakeup_leaves_room_to_watch_the_rest(thread, db_conn):
    from src.packs.finance.wakeups.fire import fire_order_wakeups

    attempt = await _attempt(db_conn, thread, status="working", filled=0)
    first = await _watch(thread, attempt, 0)
    await db_conn.execute(
        "UPDATE order_attempts SET status = 'partially_filled', filled_qty = 40"
        " WHERE attempt_id = %s",
        (attempt,),
    )
    await fire_order_wakeups(None)

    again = await _watch(thread, attempt, 40)

    assert str(again["wakeup_id"]) != str(first["wakeup_id"])


@pytest.mark.parametrize("settings_available", [True, False])
async def test_placing_an_order_sets_the_wakeup_its_result_names(
    thread, db_conn, monkeypatch, settings_available
):
    """The whole placement path on a real row: settle, arm, and the note."""
    import json

    from langchain_core.messages import ToolMessage

    from src.server.services.brokerage_orders import adapter_for
    from src.server.models.orders import RECEIPT_KEY
    from src.server.services import features
    from src.server.services.account_contract import NO_ORG
    from src.server.services.egress.order_ledger import (
        ORDER_WAKEUP_KEY,
        OrderAttemptLedger,
    )
    from src.tools.wakeups import orders as order_wakeups
    from src.tools.wakeups.wording import PLACED_WATCH

    args = {
        "acc_id": "1234567",
        "market": 100,
        "symbol": "AAPL",
        "order_side": 1,
        "order_type": 1,
        "qty": "1",
        "price": "50",
        "order_trade_time_type": 1,
    }
    order = adapter_for("moomoo").parse_request("sim_trade_input_order", args)
    cur = await db_conn.execute(
        """
        INSERT INTO order_attempts
            (user_id, workspace_id, thread_id, message_id, tool_call_id, server,
             vendor, tool, action, mode, args, order_json, status, executed_at,
             dispatched_at)
        VALUES (%s, %s, %s, %s, %s, 'moomoo', 'moomoo', 'sim_trade_input_order',
                'place', 'paper', %s::jsonb, %s::jsonb, 'submitting', NOW(), NOW())
        RETURNING attempt_id::text AS id
        """,
        (
            thread.user_id,
            thread.workspace_id,
            thread.id,
            uuid.uuid4().hex,
            uuid.uuid4().hex,
            json.dumps(args),
            json.dumps(order.to_json()),
        ),
    )
    attempt_id = (await cur.fetchone())["id"]
    monkeypatch.setattr(order_wakeups, "readback_on", lambda: True)
    monkeypatch.setattr(features, "_platform_context", AsyncMock(return_value=(NO_ORG, None)))

    if not settings_available:
        monkeypatch.setattr(features, "read_feature_overrides", AsyncMock(side_effect=ConnectionError))

    ledger = OrderAttemptLedger(user_id=thread.user_id, thread_id=thread.id)
    settled = await ledger.complete(
        attempt_id,
        ToolMessage(
            content='{"ret_code":0,"ret_msg":"success","data":{"order_id":"900101"}}',
            tool_call_id="call-1",
        ),
    )

    assert settled.receipt[RECEIPT_KEY]["outcome"]["vendor_order_id"] == "900101"
    if not settings_available:
        assert ORDER_WAKEUP_KEY not in settled.receipt
        assert settled.note.endswith(PLACED_WATCH["settings_unavailable"])
        cur = await db_conn.execute("SELECT 1 FROM wakeups WHERE attempt_id = %s", (attempt_id,))
        assert await cur.fetchone() is None
        return

    short_id = settled.receipt[ORDER_WAKEUP_KEY]["short_id"]
    assert settled.note.startswith(
        "Order ledger: order 900101 is working and has not filled yet. "
        f"Order wakeup {short_id} was set for you: you hear here when this order fills"
    )
    cur = await db_conn.execute(
        "SELECT kind, status, vendor_order_id, baseline_filled_qty FROM wakeups"
        " WHERE attempt_id = %s",
        (attempt_id,),
    )
    assert [dict(r) for r in await cur.fetchall()] == [
        {
            "kind": "order",
            "status": "armed",
            "vendor_order_id": "900101",
            "baseline_filled_qty": 0,
        }
    ]


async def _robinhood_watch(thread, account_ref="acct_test", vendor_order_id="7712045"):
    """Watch a Robinhood order no call in this thread placed."""
    from src.packs.finance.database.order_attempts import insert_watch
    from src.server.services.brokerage_orders import AttemptStatus, OrderOutcome

    return await insert_watch(
        user_id=thread.user_id,
        thread_id=thread.id,
        server="robinhood",
        vendor="robinhood",
        tool="get_equity_orders",
        account_ref=account_ref,
        order={"vendor": "robinhood", "mode": "live"},
        outcome=OrderOutcome(
            status=AttemptStatus.WORKING, vendor_order_id=vendor_order_id
        ),
    )


async def test_an_order_watched_twice_in_a_thread_is_one_row(thread):
    """A watch is keyed by the order, not by a call, and takes its thread's
    workspace, since no call names one."""
    first = await _robinhood_watch(thread)
    again = await _robinhood_watch(thread)

    assert again["attempt_id"] == first["attempt_id"]
    assert first["action"] == "watch"
    assert first["status"] == "working"
    assert first["vendor_order_id"] == "7712045"
    assert str(first["workspace_id"]) == thread.workspace_id


async def test_a_watch_is_read_only_while_a_wakeup_waits_on_it(thread, db_conn):
    """A watch made no order: once nothing waits on it, the sweep leaves it."""
    from src.packs.finance.database.order_reconciliation import list_stale_attempts

    watch = await _robinhood_watch(thread)
    attempt_id = str(watch["attempt_id"])

    async def taken() -> bool:
        # Past every window the sweep holds a row off for.
        await db_conn.execute(
            "UPDATE order_attempts SET updated_at = NOW() - INTERVAL '1 hour', swept_at = NULL"
            " WHERE attempt_id = %s::uuid",
            (attempt_id,),
        )
        rows = await list_stale_attempts(
            submitting_grace_seconds=120,
            open_after_seconds=60,
            resweep_after_seconds=60,
            limit=500,
        )
        return attempt_id in {str(r["attempt_id"]) for r in rows}

    assert not await taken()
    wakeup = await _watch(thread, attempt_id, 0)
    assert await taken()
    await db_conn.execute(
        "UPDATE wakeups SET status = 'cancelled', cancelled_by = 'agent', cancelled_at = NOW()"
        " WHERE wakeup_id = %s",
        (wakeup["wakeup_id"],),
    )
    assert not await taken()


async def test_a_watch_lookup_finds_its_account_under_a_shared_order_id(thread):
    """An id is unique within an account only: the newer row elsewhere must not
    hide the one at the named account."""
    from src.packs.finance.database.order_attempts import find_open_thread_order

    a = await _robinhood_watch(thread, "acct_a", "1001")
    await _robinhood_watch(thread, "acct_b", "1001")

    found = await find_open_thread_order(
        thread.id, "1001", brokerage="robinhood", account_ref="acct_a"
    )
    assert found["attempt_id"] == a["attempt_id"]
    assert await find_open_thread_order(
        thread.id, "1001", brokerage="ibkr", account_ref="acct_a"
    ) is None
    # A bare id names an order this thread placed, never a watch under it.
    assert await find_open_thread_order(thread.id, "1001") is None


async def test_a_watch_claims_its_order_from_when_it_began(thread):
    """A placement owns its id outright; a watch only from when it began."""
    row = await _robinhood_watch(thread, "acct_a", "2002")
    claimed = await order_reconciliation.claimed_vendor_order_ids(
        thread.user_id, "robinhood", "acct_a"
    )
    assert claimed["2002"] == row["created_at"]
