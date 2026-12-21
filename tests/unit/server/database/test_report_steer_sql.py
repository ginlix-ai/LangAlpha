"""The outbox statements behind a live turn taking report-backs in: one
steerable predicate, a hold fenced to its run's liveness, held exactly when
stamped, and the confirm and unowed closes kept apart."""

from __future__ import annotations

import re

import pytest

from src.server.database.runs import outbox
from src.server.database.runs import notification_parking
from src.server.database.runs import report_holds
from src.server.database.runs._outbox_sql import due_payload_sql, due_retry_sql, parked_sql
from src.server.database.runs.alerts import table as alert_table
from src.server.database.runs.hook_jobs import MIXED_CALL_SET_SQL

_RUN = "00000000-0000-0000-0000-00000000000a"
_JOB = "00000000-0000-0000-0000-00000000000b"


def _sql(mock_cursor) -> str:
    return re.sub(r"\s+", " ", mock_cursor.execute.call_args.args[0])


def _params(mock_cursor) -> tuple:
    return mock_cursor.execute.call_args.args[1]


@pytest.mark.asyncio
async def test_the_hold_takes_effect_only_while_its_run_is_in_progress(
    mock_db_connection, mock_cursor
):
    """Its run's finalize commits the terminal UPDATE and the release of
    parked reports in one transaction. Locking the run row in the hold's
    own statement orders the two: a hold that commits first is released by
    that finalize, and one that waits behind it re-reads a terminal row and
    takes nothing. The lock is the one the statement's own write to the
    row needs, so two holds never both wait to upgrade it."""
    mock_cursor.fetchall.return_value = []

    assert await report_holds.hold_steered_report_jobs([_JOB], run_id=_RUN) == []

    sql = _sql(mock_cursor)
    assert (
        "WITH owner AS ( SELECT metadata->>'origin_home_thread_id' AS home "
        "FROM conversation_responses "
        "WHERE conversation_response_id = %s::uuid AND status = 'in_progress' "
        "FOR NO KEY UPDATE )"
    ) in sql
    assert "AND EXISTS (SELECT 1 FROM owner)" in sql
    assert _params(mock_cursor) == (_RUN, _RUN, [_JOB], [], None, None, _RUN, _RUN)


@pytest.mark.asyncio
async def test_a_turn_that_takes_in_words_owed_elsewhere_marks_its_call(
    mock_db_connection, mock_cursor
):
    """Its closing text may answer those words, which are no group chat's to
    read, or speak to a report of work the run did not begin, which is its
    owner's own business: the call's stamp is marked in the statement that
    holds them, so the turn either takes them and posts no closing text, or
    takes nothing. A report of the run's own work leaves the stamp alone."""
    mock_cursor.fetchall.return_value = [(_JOB,)]

    assert await report_holds.hold_steered_report_jobs([_JOB], run_id=_RUN) == [_JOB]

    sql = _sql(mock_cursor)
    assert mock_cursor.execute.await_count == 1
    assert "RETURNING hook_outbox_id, hook_type, run_id" in sql
    assert (
        f"UPDATE conversation_responses SET {MIXED_CALL_SET_SQL} "
        "WHERE conversation_response_id = %s::uuid AND metadata ? 'mention' "
        "AND EXISTS (SELECT 1 FROM held WHERE (hook_type IN ('bot_mention', 'bot_call', 'agent_message')"
        " OR run_id IS DISTINCT FROM %s::uuid))"
    ) in sql
    # The last parameter is the holding run, the one whose own work is not mixed.
    assert _params(mock_cursor)[-1] == _RUN
    assert sql.rstrip().endswith("SELECT hook_outbox_id FROM held")


@pytest.mark.asyncio
async def test_hold_and_list_share_one_steerable_predicate(
    mock_db_connection, mock_cursor
):
    predicate = re.sub(r"\s+", " ", alert_table().steerable_report_sql)

    await report_holds.list_steerable_report_jobs("t-1")
    assert predicate in _sql(mock_cursor)
    await report_holds.hold_steered_report_jobs([_JOB], run_id=_RUN)
    assert predicate in _sql(mock_cursor)


@pytest.mark.asyncio
async def test_an_empty_hold_or_close_touches_nothing(mock_db_connection, mock_cursor):
    assert await report_holds.hold_steered_report_jobs([], run_id=_RUN) == []
    assert await report_holds.confirm_steered_report_jobs([], run_id=_RUN) == []
    assert await report_holds.close_unowed_report_jobs([]) == []
    assert await report_holds.release_steered_report_jobs([], run_id=_RUN) == []
    mock_cursor.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_release_drops_the_hold_with_the_park(mock_db_connection, mock_cursor):
    """Held exactly when stamped: a released report is takeable by the next
    live turn at once, not after its executor's claim and defer."""
    await notification_parking.release_deferred_notifications(mock_db_connection, "t-1")

    sql = _sql(mock_cursor)
    silent = alert_table().silent_types_sql
    unheld = "o.payload - 'steered_run_id'"
    assert (
        f"SET next_retry_at = CASE WHEN o.hook_type IN {silent}"
        f" THEN o.next_retry_at ELSE {due_retry_sql('NOW()', 'o')} END,"
        f" payload = {due_payload_sql(unheld, 'NOW()', 'o')}"
    ) in sql
    # Only a parked row: one due by its payload, or backing off, is left alone.
    assert parked_sql("o") in sql


@pytest.mark.asyncio
async def test_a_release_never_makes_a_next_turn_command_notice_due(
    mock_db_connection, mock_cursor
):
    """A command's notice held for the next turn has no executor that may post
    it: a turn's ending drops only a hold it left on one, and touches no
    other."""
    await notification_parking.release_deferred_notifications(mock_db_connection, "t-1")

    sql = _sql(mock_cursor)
    silent = alert_table().silent_types_sql
    assert "'command_report_back'" in sql and "'command_notice'" in silent
    assert (
        f"AND (o.hook_type NOT IN {silent} OR o.payload ? 'steered_run_id')"
    ) in sql


@pytest.mark.pack("finance")
def test_a_release_makes_a_market_alert_due_where_finance_runs():
    """A market target's notice wakes its thread, so a turn's ending makes
    it due; a command's notice alone is held for the next turn. Where
    finance does not run, nothing could deliver a market alert, so it is
    held too."""
    assert alert_table().silent_types_sql == "('command_notice')"


@pytest.mark.asyncio
async def test_a_live_turn_lists_command_notices_on_both_their_keys(
    mock_db_connection, mock_cursor
):
    """A command's notice due now sits on the thread's chain; one held for the
    next turn on a key of its own, which no claim ever makes a head of."""
    await report_holds.list_steerable_report_jobs("t-1")

    sql = _sql(mock_cursor)
    assert (
        "hook_type IN ('task_report_back', 'report_back', 'command_report_back', "
        "'agent_message', 'automation_stopped', 'bot_mention', 'bot_call')"
    ) in sql
    assert "'command_notice'" in sql
    thread, keys, _ = _params(mock_cursor)
    assert thread == "t-1" and "command_notice:t-1" in keys


@pytest.mark.asyncio
async def test_a_steered_job_names_its_receiving_thread(mock_db_connection, mock_cursor):
    """A message's verdict finds its receiver by the row's thread, so a job
    taken in mid-turn without it reads as owed nothing and closes unread."""
    await report_holds.list_steerable_report_jobs("t-1")

    select = _sql(mock_cursor).split(" FROM ")[0]
    assert "conversation_thread_id" in select


@pytest.mark.asyncio
async def test_a_turn_gives_back_only_what_it_holds_and_leaves_it_parked(
    mock_db_connection, mock_cursor
):
    """No teardown and no claim: the run's finalize releases it with the
    thread's other parked reports, to an executor that drops it as superseded."""
    mock_cursor.fetchall.return_value = [(_JOB,)]

    assert await report_holds.release_steered_report_jobs([_JOB], run_id=_RUN) == [_JOB]

    sql = _sql(mock_cursor)
    assert "SET payload = payload - 'steered_run_id'" in sql
    assert "status = 'pending' AND payload->>'steered_run_id' = %s::text" in sql
    assert "next_retry_at" not in sql and "watch_clear" not in sql
    assert _params(mock_cursor) == ([_JOB], _RUN)


@pytest.mark.asyncio
async def test_confirm_closes_only_what_its_own_run_holds(
    mock_db_connection, mock_cursor
):
    mock_cursor.fetchall.return_value = [(_JOB,)]

    assert await report_holds.confirm_steered_report_jobs([_JOB], run_id=_RUN) == [_JOB]

    sql = _sql(mock_cursor)
    assert "status = 'pending' AND payload->>'steered_run_id' = %s::text" in sql
    assert "'watch_clear'" in sql and ":steered_clear" in sql
    assert "'error_wake', false" in sql
    # A held row is parked: no executor can have claimed it or its pointer.
    assert "refuse_if_pointer" not in sql
    assert _params(mock_cursor) == ([_JOB], _RUN)


@pytest.mark.asyncio
async def test_an_unowed_close_takes_only_an_unheld_row_and_stamps_nothing(
    mock_db_connection, mock_cursor
):
    await report_holds.close_unowed_report_jobs([_JOB])

    sql = _sql(mock_cursor)
    assert re.sub(r"\s+", " ", alert_table().steerable_report_sql) in sql
    assert "jsonb_build_object('steered_run_id'" not in sql
    assert "'error_wake', false" in sql and ":steered_clear" in sql
    # An unheld row may have been claimed before, its run pointer with it.
    assert "'refuse_if_pointer', true" in sql
    assert _params(mock_cursor) == ([_JOB],)


@pytest.mark.asyncio
async def test_a_held_stop_notice_closes_only_once_its_automation_runs_again(
    mock_db_connection, mock_cursor
):
    from src.server.database import agent_messages

    mock_cursor.fetchall.return_value = [(_JOB,)]

    assert await agent_messages.close_resumed_held_stops([_JOB], _RUN) == [_JOB]

    sql = _sql(mock_cursor)
    # Only what this run holds, and only while nothing closed it.
    assert "o.status = 'pending'" in sql
    assert "o.payload->>'steered_run_id' = %s::text" in sql
    assert "NOT EXISTS ( SELECT 1 FROM automations a" in sql
    assert "a.status = 'disabled'" in sql
    assert _params(mock_cursor) == ([_JOB], "automation_stopped", _RUN)


@pytest.mark.asyncio
async def test_a_new_stop_notice_closes_the_one_still_waiting_from_an_earlier_stop():
    """Resumed and stopped again before the first notice went: the thread is
    told once, about the stop that holds now. A notice a live turn already
    holds is being read and is left to it."""
    from unittest.mock import AsyncMock, MagicMock

    from src.server.database import agent_messages

    cur = MagicMock()
    cur.execute = AsyncMock()
    thread = "00000000-0000-0000-0000-0000000000c1"
    await agent_messages.enqueue_automation_stopped(cur, {
        "automation_id": "00000000-0000-0000-0000-0000000000a1",
        "user_id": "u-1", "saved_from_thread_id": thread, "disable_reason": "failures",
    })

    close, insert = (re.sub(r"\s+", " ", c.args[0]).strip() for c in cur.execute.call_args_list)
    assert close.startswith("UPDATE hook_outbox SET status = 'done'")
    assert "status = 'pending'" in close and "NOT (payload ? 'steered_run_id')" in close
    assert cur.execute.call_args_list[0].args[1] == (
        thread, "automation_stopped", "00000000-0000-0000-0000-0000000000a1"
    )
    assert insert.startswith("INSERT INTO hook_outbox")


@pytest.mark.asyncio
async def test_a_take_holding_no_stop_notice_runs_no_statement(mock_db_connection, mock_cursor):
    from src.server.database import agent_messages

    assert await agent_messages.close_resumed_held_stops([], _RUN) == []
    mock_cursor.execute.assert_not_called()


def test_the_dead_compensation_is_the_shared_clear_with_an_error_wake():
    sql = re.sub(r"\s+", " ", outbox._DEAD_REPORT_BACK_COMPENSATION_SQL)
    assert "FROM dead_rows" in sql
    assert "'error_wake', true" in sql
    assert "'refuse_if_pointer', true" in sql
    assert "hook_outbox_id || ':dead_clear', created_at" in sql


def test_a_clear_matches_a_report_named_under_either_key_and_names_both():
    """A dead report_back the build before this one enqueued names its analyst
    only under ``ptc_thread_id``; one missed keeps its cap slot for a day, and
    the clear it owes is read by either build."""
    sql = re.sub(r"\s+", " ", outbox._DEAD_REPORT_BACK_COMPENSATION_SQL)
    assert "payload ?| array['analyst_thread_id', 'ptc_thread_id']" in sql
    analyst = "COALESCE(payload->>'analyst_thread_id', payload->>'ptc_thread_id')"
    assert f"'analyst_thread_id', {analyst}, 'ptc_thread_id', {analyst}," in sql


@pytest.mark.asyncio
async def test_a_message_is_still_going_while_pending_or_claimed_under_a_run(
    mock_db_connection, mock_cursor
):
    from src.server.database import agent_messages

    mock_cursor.fetchone.return_value = (True,)

    assert await agent_messages.still_going_by_runs("t-a", "t-b", ["r-1", "r-2"]) is True

    sql = _sql(mock_cursor)
    assert "status IN ('pending', 'claimed')" in sql
    assert "payload->>'sent_by_run_id' = ANY(%s)" in sql
    assert _params(mock_cursor) == ("t-b", agent_messages.AGENT_MESSAGE_HOOK, "t-a", ["r-1", "r-2"])


@pytest.mark.asyncio
async def test_no_runs_means_no_message_going_and_no_statement(mock_db_connection, mock_cursor):
    from src.server.database import agent_messages

    assert await agent_messages.still_going_by_runs("t-a", "t-b", []) is False
    mock_cursor.execute.assert_not_called()


@pytest.mark.asyncio
async def test_a_message_counts_as_delivered_only_once_a_run_read_it(mock_db_connection, mock_cursor):
    """Taken into a live run, or the turn it opened completed: a turn that
    failed before its first step never read it."""
    from src.server.database import agent_messages

    mock_cursor.fetchall.return_value = [("m-1",)]
    assert await agent_messages.delivered_by_runs("t-a", "t-b", ["r-1"]) == {"m-1"}

    sql = _sql(mock_cursor)
    assert "status = 'done'" in sql
    assert "payload ? 'steered_run_id'" in sql
    assert (
        "r.conversation_response_id = (payload->>'dispatched_run_id')::uuid "
        "AND r.status = 'completed'"
    ) in sql


@pytest.mark.asyncio
async def test_a_turn_that_takes_in_a_steer_marks_its_call(mock_db_connection, mock_cursor):
    """The owner's own message, or a hand-off, held by a run: the stamp is
    marked in the hold's transaction. Held by a task, the run that began the
    task is marked, as its closing text reads the task's result; the task's
    own row is only read."""
    from src.server.database.runs import steers

    mock_cursor.fetchone.return_value = {"home": None}
    mock_cursor.fetchall.return_value = [{"hook_outbox_id": _JOB, "gen": None}]

    assert await steers.hold_jobs([_JOB], owner=("run", _RUN)) == [_JOB]
    marked = [
        c.args for c in mock_cursor.execute.await_args_list
        if MIXED_CALL_SET_SQL in c.args[0]
    ]
    # One statement takes the steer and marks the call, the run's row
    # locked for that update.
    assert len(marked) == 1
    sql = " ".join(marked[0][0].split())
    assert "UPDATE hook_outbox o" in sql and "FOR NO KEY UPDATE" in sql
    assert "FOR SHARE" not in sql
    assert "EXISTS (SELECT 1 FROM taken)" in sql
    assert marked[0][1]["owner"] == _RUN

    assert "WHERE conversation_response_id = %(owner)s::uuid AND metadata ? 'mention'" in sql

    mock_cursor.execute.reset_mock()
    assert await steers.hold_jobs([_JOB], owner=("task", _RUN)) == [_JOB]
    marked = [
        c.args for c in mock_cursor.execute.await_args_list
        if MIXED_CALL_SET_SQL in c.args[0]
    ]
    assert len(marked) == 1
    sql = " ".join(marked[0][0].split())
    assert (
        "WHERE conversation_response_id = (SELECT parent_run_id FROM subagent_runs"
        " WHERE task_run_id = %(owner)s::uuid) AND metadata ? 'mention'"
    ) in sql
    assert "FOR SHARE" in sql and "FOR NO KEY UPDATE" not in sql
    assert marked[0][1]["owner"] == _RUN
