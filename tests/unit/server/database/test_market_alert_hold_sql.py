"""The outbox statements behind an alert (a market target's or a wakeup's
notice) held for its thread's next turn: every way out of a claim at the ceiling holds it rather than
dead-lettering it, a held one blocks no later wake, and the sweeps that
revive and close it are single guarded statements every worker may run.

``tests/integration/test_market_alert_hold_db.py`` runs them against real
Postgres; these pin the shape a refactor could quietly lose."""

from __future__ import annotations

import re

import pytest

from src.server.database.runs import outbox
from src.server.database.runs import notification_parking
from src.server.database.runs import outbox_alerts
from src.server.database.runs._outbox_sql import due_retry_sql
from src.server.database.runs.alerts import table as alert_table
from src.server.database.wakeups.contract import owed_sql

_JOB = "00000000-0000-0000-0000-00000000000b"


def _flat(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).strip()


def _statements(mock_cursor) -> list[str]:
    return [_flat(c.args[0]) for c in mock_cursor.execute.call_args_list]


_HELD = {"hook_outbox_id": _JOB, "hook_type": "market_target", "status": "pending"}


@pytest.mark.asyncio
@pytest.mark.parametrize("call", ["nack", "defer"])
async def test_a_claim_out_of_attempts_is_held_not_dead(
    mock_db_connection, mock_cursor, call
):
    # The steer settle finds nothing; the alert hold takes the row.
    mock_cursor.fetchall.side_effect = [[], [_HELD]]
    fn = outbox.nack_outbox_job if call == "nack" else notification_parking.defer_claimed_job

    assert await fn(_JOB, attempts=5, max_attempts=5) == "exhausted"

    statements = _statements(mock_cursor)
    hold = statements[-1]
    assert hold.startswith("WITH held AS ( UPDATE hook_outbox o SET status = 'pending'")
    assert "next_retry_at = 'infinity'::timestamptz" in hold
    assert "jsonb_build_object('exhausted', true)" in hold
    assert "o.hook_type IN ('market_target', 'wakeup', 'command_notice')" in hold
    # A wakeup's riders are held with their head, keeping the head they rode.
    assert "'exhausted', true, 'rode', r.payload->>'rides')" in hold
    assert _flat(outbox._AT_CEILING_SQL) in hold
    # No dead transition ran after the hold.
    assert not any("'dead'" in s for s in statements)


@pytest.mark.asyncio
async def test_the_park_sweep_holds_alerts_and_dead_letters_the_rest(
    mock_db_connection, mock_cursor
):
    mock_cursor.fetchall.side_effect = [[], [_HELD], []]

    assert await outbox.park_exhausted_jobs(max_attempts=5) == [_HELD]

    hold, dead = _statements(mock_cursor)[-2:]
    assert "jsonb_build_object('exhausted', true)" in hold
    assert "o.lease_expires_at <= NOW()" in hold
    assert "hook_type NOT IN ('steer', 'market_target', 'wakeup', 'command_notice')" in dead


@pytest.mark.asyncio
async def test_the_executors_hold_is_fenced_to_its_lease(
    mock_db_connection, mock_cursor
):
    mock_cursor.fetchall.return_value = []

    assert await outbox_alerts.exhaust_alert(_JOB, attempts=2) is False

    sql = _statements(mock_cursor)[-1]
    assert (
        "o.hook_outbox_id = %(job_id)s::uuid AND o.status = 'claimed'"
        " AND o.attempts = %(attempts)s"
    ) in sql
    assert mock_cursor.execute.call_args.args[1] == {"job_id": _JOB, "attempts": 2}


@pytest.mark.asyncio
async def test_the_claim_leaves_an_alert_of_a_pack_that_does_not_run_as_it_is(
    without_finance, mock_db_connection, mock_cursor
):
    await outbox.claim_outbox_jobs(limit=3, excluded_hook_types=["steer"])

    excluded = [c.args[1][0] for c in mock_cursor.execute.call_args_list]
    assert excluded == [["steer", "market_target"], ["steer", "market_target"]]


@pytest.mark.pack("finance")
@pytest.mark.asyncio
async def test_where_every_pack_runs_the_claim_excludes_only_what_it_is_asked_to(
    mock_db_connection, mock_cursor
):
    await outbox.claim_outbox_jobs(limit=3)

    excluded = [c.args[1][0] for c in mock_cursor.execute.call_args_list]
    assert excluded == [[], []]


@pytest.mark.asyncio
async def test_a_waiting_alert_blocks_no_later_job_in_either_claim_phase(
    mock_db_connection, mock_cursor
):
    await outbox.claim_outbox_jobs(limit=3)

    blocker = _flat(f"(p.status = 'pending' AND NOT {outbox.waiting_alert_sql('p')})")
    assert [s.count(blocker) for s in _statements(mock_cursor)] == [1, 1]


@pytest.mark.asyncio
async def test_the_revive_sweep_makes_an_owed_dead_alert_due_a_bounded_number_of_times(
    mock_db_connection, mock_cursor
):
    """Due, so this build's executor tries the wake an older build never
    did; not held, which would wait on a turn an idle thread never gets."""
    await outbox_alerts.revive_dead_alerts()

    sql = _statements(mock_cursor)[-1]
    head, where = sql.split(" WHERE ", 1)
    # Due now, by its payload for a type a build before it cannot run.
    assert f"next_retry_at = {due_retry_sql('NOW()', 'o')}" in head
    assert "lease_expires_at = NULL" in head
    assert "completed_at = NULL" in head
    # Neither held nor marked spent: ``exhausted`` survives only if set.
    assert head.count("infinity") == due_retry_sql("NOW()", "o").count("infinity")
    assert "'exhausted'" not in head
    assert f"jsonb_build_object('revived', {_flat(outbox_alerts._ALERT_REVIVALS_SQL)} + 1)" in head
    # The fence token survives revival.
    assert "attempts" not in head

    # Only an alert that wakes its thread, one that never does is never due,
    # and a command's report, a type a build before commands kills.
    revived = alert_table().revived_types_sql
    assert "'wakeup'" in revived and "'command_report_back'" in revived
    assert "'command_notice'" not in revived
    assert where.startswith(f"o.status = 'dead' AND o.hook_type IN {revived}")
    assert f"{_flat(outbox_alerts._ALERT_REVIVALS_SQL)} < %(max)s" in where
    assert _flat(alert_table().revived_owed_sql) in where
    assert mock_cursor.execute.call_args.args[1] == {
        "cooldown": 600,
        "window": 86400,
        "max": 2,
    }


@pytest.mark.pack("finance")
def test_the_revive_sweep_revives_a_market_target_where_finance_runs():
    """Its executor runs here, so a dead one still owed is worth a wake;
    where finance does not run nothing could deliver it."""
    assert alert_table().revived_types_sql == "('market_target', 'wakeup', 'command_report_back', 'agent_message', 'automation_stopped', 'bot_mention', 'bot_call')"


@pytest.mark.asyncio
async def test_the_revive_scan_ranges_on_the_dead_rows_index(
    mock_db_connection, mock_cursor
):
    """``idx_hook_outbox_dead`` indexes this exact expression over dead
    rows; dead for the cool-down, within the window."""
    await outbox_alerts.revive_dead_alerts()

    sql = _statements(mock_cursor)[-1]
    assert (
        "COALESCE(o.completed_at, o.created_at)"
        " <= NOW() - make_interval(secs => %(cooldown)s::float)"
    ) in sql
    assert (
        "COALESCE(o.completed_at, o.created_at)"
        " > NOW() - make_interval(secs => %(window)s::float)"
    ) in sql


def test_a_revival_count_of_any_other_type_reads_as_none():
    count = _flat(outbox_alerts._ALERT_REVIVALS_SQL)
    assert "jsonb_typeof(o.payload->'revived') = 'number'" in count
    assert "ELSE 0" in count


@pytest.mark.asyncio
async def test_the_close_sweep_ends_unheld_alerts_no_turn_will_take(
    mock_db_connection, mock_cursor
):
    await outbox_alerts.close_unowed_waiting_alerts()

    sql = _statements(mock_cursor)[-1]
    assert "SET status = 'done'" in sql
    assert (
        "WHERE o.hook_type IN ('market_target', 'wakeup', 'command_notice')"
        " AND o.status = 'pending' AND NOT (o.payload ? 'steered_run_id')"
    ) in sql
    # Not owed: only a waiting one, which nothing else would close.
    assert (
        f"({_flat(outbox.waiting_alert_sql('o'))} AND NOT {_flat(alert_table().owed_sql)})"
    ) in sql
    # No turn will come: any pending one, held or merely parked, a command's
    # notice held for the next turn among them, which no executor claims.
    assert "LEFT JOIN workspaces w ON w.workspace_id = c.workspace_id" in sql
    assert "AND (c.archived_at IS NOT NULL OR w.status = 'deleted')" in sql
    # Except a wakeup's notice still owed, which its executor must end first.
    assert f"(o.hook_type <> 'wakeup' OR NOT {_flat(alert_table().owed_sql)})" in sql
    due = _statements(mock_cursor)[-2]
    assert "SET next_retry_at = NOW()" in due
    assert f"AND {_flat(outbox_alerts.NO_TURN_SQL)} AND {_flat(owed_sql())}" in due
    assert "ORDER BY (o.payload ? 'rides'), o.hook_outbox_id FOR UPDATE SKIP LOCKED" in due


def test_the_owed_predicate_reads_each_notice_as_delivery_does():
    owed = _flat(alert_table().owed_sql)
    assert "WHEN 'hit' THEN t.hit_delivered_at IS NULL" in owed
    assert (
        "WHEN 'expiring' THEN t.warn_delivered_at IS NULL"
        " AND t.status = 'armed' AND t.expires_at > NOW()"
    ) in owed
    assert "ELSE false" in owed


@pytest.mark.asyncio
async def test_a_hold_for_the_claude_plan_is_fenced_and_lasts_until_a_minute_past_the_reset(
    mock_db_connection, mock_cursor
):
    mock_cursor.fetchall.return_value = []
    hold = {"reset_at": "2026-11-08T02:43:31+00:00", "window": "five_hour"}

    assert await outbox_alerts.exhaust_alert(_JOB, attempts=2, plan_hold=hold) is False

    call = mock_cursor.execute.call_args_list[-1]
    sql, params = _flat(call.args[0]), call.args[1]
    assert (
        "o.hook_outbox_id = %(job_id)s::uuid AND o.status = 'claimed'"
        " AND o.attempts = %(attempts)s"
    ) in sql
    # The head and its riders alike, each carrying the hold.
    assert sql.count("next_retry_at = %(hold_reset_at)s::timestamptz + interval '1 minute'") == 2
    assert sql.count("|| jsonb_build_object('plan_hold', %(plan_hold)s::jsonb)") == 2
    assert params["hold_reset_at"] == hold["reset_at"]
    assert params["plan_hold"].obj == hold

