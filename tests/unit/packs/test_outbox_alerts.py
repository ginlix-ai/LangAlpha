"""The outbox alerts a pack declares: in the table whether or not the pack
runs, so their jobs keep an alert's lifecycle, but delivered, made due and
offered only while it runs; never over a base hook type or another pack's."""

from __future__ import annotations

import pytest

from src.packs import Pack, PackError, ServerPart
from src.server.database.runs import alerts, outbox_alerts, report_holds

_OWED = "EXISTS (SELECT 1 FROM tides t WHERE t.tide_id = o.payload->>'tide_id')"


def _tide_key(thread_id: str) -> str:
    return f"tide:{thread_id}"


def _declaring(name: str, hook_type: str = "tide", key=_tide_key, **extra) -> Pack:
    alert = alerts.OutboxAlert(_OWED, key, **extra)
    return Pack(name=name, server=ServerPart(outbox_alerts=lambda: {hook_type: alert}))


def test_a_packs_alert_reaches_the_table_ahead_of_the_base(deploy):
    pack = _declaring("pack_tide")
    deploy("pack_tide", on_disk=[pack])
    table = alerts.table()
    assert table.types == ("tide", "wakeup", "command_notice")
    assert table.running == {"tide", "wakeup", "command_notice"}
    assert table.alerts["tide"] is pack.server.outbox_alerts()["tide"]
    assert table.types_sql == "('tide', 'wakeup', 'command_notice')"
    assert table.silent_types_sql == "('command_notice')"
    assert table.revived_types_sql == "('tide', 'wakeup', 'command_report_back', 'agent_message', 'automation_stopped', 'bot_mention', 'bot_call')"
    assert f"WHEN 'tide' THEN {_OWED}" in table.owed_sql
    assert outbox_alerts.alert_ordering_keys("t-1") == ["tide:t-1", "wakeup:t-1", "command_notice:t-1"]


def test_packs_are_read_by_name_not_by_the_order_they_run_in(deploy):
    deploy(
        "pack_b",
        "pack_a",
        on_disk=[_declaring("pack_b", "tide_b", lambda t: f"b:{t}"), _declaring("pack_a", "tide_a", lambda t: f"a:{t}")],
    )
    assert alerts.table().types == ("tide_a", "tide_b", "wakeup", "command_notice")


def test_with_no_pack_on_disk_the_table_holds_the_base_alerts(deploy):
    deploy(on_disk=[])
    table = alerts.table()
    assert table.types == ("wakeup", "command_notice")
    assert table.types_sql == "('wakeup', 'command_notice')"
    assert table.running_types_sql == "('wakeup', 'command_notice')"
    assert table.report_types_sql == (
        "hook_type IN ('task_report_back', 'report_back', 'command_report_back', "
        "'agent_message', 'automation_stopped', 'bot_mention', 'bot_call', "
        "'wakeup', 'command_notice')"
    )
    assert table.revived_types_sql == "('wakeup', 'command_report_back', 'agent_message', 'automation_stopped', 'bot_mention', 'bot_call')"


def test_a_pack_that_does_not_run_keeps_its_lifecycle_and_is_never_offered(deploy):
    deploy(on_disk=[_declaring("pack_tide")])
    table = alerts.table()
    # Closed, parked and swept as an alert.
    assert table.types_sql == "('tide', 'wakeup', 'command_notice')"
    assert "'tide'" in table.report_types_sql
    assert "WHEN 'tide'" in table.owed_sql
    # Never made due, revived, listed for a live turn or offered.
    assert table.running == {"wakeup", "command_notice"}
    assert table.silent_types_sql == "('tide', 'command_notice')"
    assert table.revived_types_sql == "('wakeup', 'command_report_back', 'agent_message', 'automation_stopped', 'bot_mention', 'bot_call')"
    assert table.running_types_sql == "('wakeup', 'command_notice')"
    assert table.ordering_keys("t-1", running=True) == ["wakeup:t-1", "command_notice:t-1"]
    assert table.ordering_keys("t-1") == ["tide:t-1", "wakeup:t-1", "command_notice:t-1"]


def test_finance_keeps_its_alert_in_the_lifecycle_whether_or_not_it_runs(deploy, without_finance):
    from src.packs.finance.database.market_targets import MARKET_TARGET_OWED_SQL

    off = alerts.table()
    assert off.types == ("market_target", "wakeup", "command_notice")
    assert off.alerts["market_target"].owed_sql == MARKET_TARGET_OWED_SQL
    assert "market_target" not in off.running
    assert off.silent_types_sql == "('market_target', 'command_notice')"
    assert off.running_types_sql == "('wakeup', 'command_notice')"
    deploy("finance")
    on = alerts.table()
    assert on.types == off.types
    assert on.running == set(on.types)
    assert on.silent_types_sql == "('command_notice')"
    assert on.revived_types_sql == "('market_target', 'wakeup', 'command_report_back', 'agent_message', 'automation_stopped', 'bot_mention', 'bot_call')"


@pytest.mark.parametrize(
    "hook_type",
    ["wakeup", "command_notice", "steer", "restart_resume", "task_report_back", "report_back", "command_report_back"],
)
def test_an_alert_named_a_base_hook_type_is_refused(deploy, hook_type):
    deploy(on_disk=[_declaring("pack_tide", hook_type, lambda t: f"x:{t}")])
    with pytest.raises(PackError, match=f"declares the outbox alert '{hook_type}', which is a base hook type"):
        alerts.table()


def test_two_packs_declaring_one_type_are_refused(deploy):
    deploy("pack_tide", on_disk=[_declaring("pack_tide"), _declaring("other", key=lambda t: f"o:{t}")])
    with pytest.raises(PackError, match="the packs 'other' and 'pack_tide' both declare the outbox alert 'tide'"):
        alerts.table()


def test_a_type_that_is_not_an_identifier_is_refused(deploy):
    deploy(on_disk=[_declaring("pack_tide", "tide'; --")])
    with pytest.raises(PackError, match="which is not an identifier"):
        alerts.table()


def test_a_type_longer_than_its_column_is_refused(deploy):
    # ``hook_outbox.hook_type`` is VARCHAR(50): the first enqueue would fail.
    deploy(on_disk=[_declaring("pack_tide", "t" * 51)])
    with pytest.raises(PackError, match="which is longer than the 50 characters its column holds"):
        alerts.table()


def test_two_alerts_on_one_ordering_key_are_refused(deploy):
    deploy(on_disk=[_declaring("pack_tide", key=lambda t: f"wakeup:{t}")])
    with pytest.raises(PackError, match="'wakeup' runs under the ordering key 'wakeup:probe', as 'tide' does"):
        alerts.table()


def test_an_alert_on_the_threads_own_chain_is_refused(deploy):
    deploy(on_disk=[_declaring("pack_tide", key=str)])
    with pytest.raises(PackError, match="'tide' runs under the ordering key 'probe', as the thread's own chain does"):
        alerts.table()


@pytest.mark.asyncio
async def test_the_listing_reads_only_the_running_alerts(deploy, mock_db_connection, mock_cursor):
    deploy(on_disk=[_declaring("pack_tide")])
    await report_holds.list_steerable_report_jobs("t-1")
    sql, params = mock_cursor.execute.call_args.args
    assert "AND hook_type IN ('wakeup', 'command_notice'))" in sql
    assert params[1] == ["wakeup:t-1", "command_notice:t-1"]
    # The steerable predicate still names every alert, as each hold does.
    assert alerts.table().steerable_report_sql in sql


@pytest.mark.asyncio
async def test_a_pack_alert_that_does_not_run_is_left_to_its_executor(deploy):
    from src.server.services.report_back import steer

    called = []

    async def offer(job):
        called.append(job)
        return "offered"

    deploy(on_disk=[_declaring("pack_tide", offer=offer)])
    job = {"hook_outbox_id": "j-1", "hook_type": "tide", "payload": {}}
    assert await steer._decide(job, "t-1") is None
    deploy("pack_tide", on_disk=[_declaring("pack_tide", offer=offer)])
    assert await steer._decide(job, "t-1") == "offered"
    assert called == [job]
