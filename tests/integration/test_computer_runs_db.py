"""The usage run ledger against a real Postgres.

A run opens and closes inside the status writes themselves, guarded on the
computer's committed status, and the sweep's reconcile and metric claim are
single statements any worker may repeat. Only a real database shows that a
repeated or concurrent hook leaves one open run, that a late close changes
nothing, and that two folds of one run count nothing twice.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest

from harness.core.sandbox import start_report
from harness.core.sandbox.runtime import MetricSample, RuntimeState, SandboxAllocation
from src.observability import event_log
from src.server.database import computer_runs as runs_db
from src.server.database.computer import (
    create_computer,
    try_bind_computer_provider_ref,
    try_claim_computer_for_start,
    update_computer_status,
)
from src.server.database.session_lock import try_own_session_lock
from src.server.database.workspace import (
    create_workspace_on_computer,
    update_workspace_status,
)
from src.server.services.computer_usage.sweep import fold_run, reconcile_runs
from src.server.services.computer_usage import transitions
from src.server.services.computer_usage.causes import computer_cause
from src.server.services.computer_usage.reconnects import install_reconnect_listener

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


async def _computer(seed_user, *, kind="daytona", status="stopped", ref="sb-1"):
    computer = await create_computer(
        seed_user["user_id"], kind=kind, name=f"{kind} box {uuid.uuid4().hex[:8]}",
        status=status,
        provider_ref=ref,
    )
    return str(computer["computer_id"])


async def _runs(pool, computer_id):
    async with pool.connection() as conn:
        result = await conn.execute(
            "SELECT * FROM computer_runs WHERE computer_id = %s ORDER BY started_at",
            (computer_id,),
        )
        return await result.fetchall()


async def _stopped_at(pool, computer_id):
    async with pool.connection() as conn:
        result = await conn.execute(
            "SELECT stopped_at FROM computers WHERE computer_id = %s", (computer_id,)
        )
        return (await result.fetchone())["stopped_at"]


async def _raw(pool, sql, *params):
    async with pool.connection() as conn:
        await conn.execute(sql, params)


async def test_a_run_spans_running_and_stopping_and_ends_at_stopped(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    with patch.object(transitions, "resolve_spec", return_value=(2.0, 4.0, 5.0)):
        await update_computer_status(computer_id, "running")

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] is None
    assert (run["provider_kind"], run["provider_sandbox_id"]) == ("daytona", "sb-1")
    assert run["user_id"] == seed_user["user_id"]
    assert (run["resource_tier"], run["cpu"], run["memory_gb"], run["disk_gb"]) == (
        "standard", 2.0, 4.0, 5.0
    )
    assert run["metrics_final"] is False

    await update_computer_status(
        computer_id, "stopping", expected="running", run_end_reason="idle"
    )
    [run] = await _runs(test_db_pool, computer_id)
    # The sandbox bills through the stop's backup.
    assert run["ended_at"] is None and run["end_reason"] == "idle"

    await update_computer_status(computer_id, "stopped", expected="stopping")
    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] is not None
    assert run["end_reason"] == "idle"


async def test_a_stop_that_aborts_keeps_the_same_run_and_forgets_its_reason(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await update_computer_status(computer_id, "stopping", run_end_reason="idle")
    await update_computer_status(computer_id, "running", expected="stopping")

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] is None and run["end_reason"] is None


@pytest.mark.parametrize("kind, reason", [("daytona", "stopped"), ("e2b", "paused")])
async def test_a_plain_stop_says_what_the_provider_did(
    seed_user, test_db_pool, kind, reason
):
    computer_id = await _computer(seed_user, kind=kind)
    await update_computer_status(computer_id, "running")
    await update_computer_status(computer_id, "stopping")
    await update_computer_status(computer_id, "stopped")

    [run] = await _runs(test_db_pool, computer_id)
    assert run["end_reason"] == reason


async def test_repeated_and_concurrent_opens_leave_one_open_run(seed_user, test_db_pool):
    computer_id = await _computer(seed_user)
    row = await update_computer_status(computer_id, "running")

    await asyncio.gather(
        *(transitions.note_computer_status(row, "running") for _ in range(10))
    )
    await update_computer_status(computer_id, "running")

    runs = await _runs(test_db_pool, computer_id)
    assert len(runs) == 1 and runs[0]["ended_at"] is None


async def test_a_close_that_lands_after_the_machine_runs_again_ends_nothing(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    row = await update_computer_status(computer_id, "running")

    await transitions.note_computer_status(row, "stopped")
    await transitions.note_computer_status(row, "error")

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] is None


async def test_error_and_delete_close_the_run(seed_user, test_db_pool):
    erred = await _computer(seed_user, ref="sb-err")
    await update_computer_status(erred, "running")
    await update_computer_status(erred, "error")
    deleted = await _computer(seed_user, ref="sb-del")
    await update_computer_status(deleted, "running")
    await update_computer_status(deleted, "deleted")

    assert (await _runs(test_db_pool, erred))[0]["end_reason"] == "error"
    assert (await _runs(test_db_pool, deleted))[0]["end_reason"] == "deleted"


async def test_a_delete_after_a_lost_stop_ends_the_run_at_the_stop(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    stopped_at = datetime.now(timezone.utc) + timedelta(seconds=1)
    await _raw(
        test_db_pool,
        "UPDATE computers SET status = 'stopped', stopped_at = %s"
        " WHERE computer_id = %s",
        stopped_at, computer_id,
    )

    await update_computer_status(computer_id, "deleted")

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] == stopped_at
    assert run["end_reason"] == "deleted"


async def test_the_owners_own_machine_has_no_runs(seed_user, test_db_pool):
    computer_id = await _computer(seed_user, kind="ssh")
    await update_computer_status(computer_id, "running")
    assert await _runs(test_db_pool, computer_id) == []


async def test_docker_runs_are_billed_but_never_polled(seed_user, test_db_pool):
    computer_id = await _computer(seed_user, kind="docker")
    await update_computer_status(computer_id, "running")
    [run] = await _runs(test_db_pool, computer_id)
    assert run["metrics_final"] is True


async def test_a_replacement_sandbox_starts_a_run_of_its_own(seed_user, test_db_pool):
    computer_id = await _computer(seed_user, status="running")
    await update_computer_status(computer_id, "running")

    # A spec change claims the running machine, then binds the new sandbox.
    assert await try_claim_computer_for_start(computer_id, from_status="running")
    bound = await try_bind_computer_provider_ref(
        computer_id, provider_ref="sb-2", expected_previous_provider_ref="sb-1",
        platform_secret_version=1,
    )
    assert bound is not None

    old, new = await _runs(test_db_pool, computer_id)
    assert (old["provider_sandbox_id"], old["end_reason"]) == ("sb-1", "replaced")
    assert old["ended_at"] is not None
    assert (new["provider_sandbox_id"], new["ended_at"]) == ("sb-2", None)


async def test_a_bind_while_running_closes_the_run_on_the_old_sandbox(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")

    await try_bind_computer_provider_ref(
        computer_id, provider_ref="sb-rebuilt", expected_previous_provider_ref="sb-1",
        platform_secret_version=1,
    )

    old, new = await _runs(test_db_pool, computer_id)
    assert old["end_reason"] == "replaced"
    assert new["provider_sandbox_id"] == "sb-rebuilt" and new["ended_at"] is None


async def test_the_workspace_mirror_moves_the_run_only_when_it_reaches_the_machine(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    workspace = await create_workspace_on_computer(
        seed_user["user_id"], computer_id=computer_id, name="Research"
    )
    workspace_id = str(workspace["workspace_id"])

    await update_workspace_status(workspace_id, "running")
    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] is None

    await update_workspace_status(workspace_id, "stopped")
    [run] = await _runs(test_db_pool, computer_id)
    assert run["end_reason"] == "stopped"


async def test_a_hook_in_the_callers_transaction_rolls_back_with_it(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    async with test_db_pool.connection() as conn:
        try:
            async with conn.transaction():
                await update_computer_status(computer_id, "running", conn=conn)
                assert len(await _runs_on(conn, computer_id)) == 1
                raise RuntimeError("caller aborts")
        except RuntimeError:
            pass
    assert await _runs(test_db_pool, computer_id) == []


async def _runs_on(conn, computer_id):
    result = await conn.execute(
        "SELECT run_id FROM computer_runs WHERE computer_id = %s", (computer_id,)
    )
    return await result.fetchall()


async def test_reconcile_closes_orphans_at_the_stop_and_opens_what_is_missing(
    seed_user, test_db_pool
):
    orphaned = await _computer(seed_user, ref="sb-orphan")
    await update_computer_status(orphaned, "running")
    stopped_at = datetime.now(timezone.utc) + timedelta(seconds=1)
    # A stop whose hook was lost (an older build wrote it, or the hook failed).
    await _raw(
        test_db_pool,
        "UPDATE computers SET status = 'stopped', stopped_at = %s"
        " WHERE computer_id = %s",
        stopped_at, orphaned,
    )
    unrecorded = await _computer(seed_user, ref="sb-unrecorded")
    await _raw(
        test_db_pool,
        "UPDATE computers SET status = 'running' WHERE computer_id = %s",
        unrecorded,
    )
    ssh = await _computer(seed_user, kind="ssh", ref="host")
    await _raw(
        test_db_pool, "UPDATE computers SET status = 'running' WHERE computer_id = %s",
        ssh,
    )

    assert await reconcile_runs() == (1, 1)

    [closed] = await _runs(test_db_pool, orphaned)
    assert closed["ended_at"] == stopped_at
    assert closed["end_reason"] == "reconciled"
    [opened] = await _runs(test_db_pool, unrecorded)
    assert opened["ended_at"] is None
    assert await _runs(test_db_pool, ssh) == []
    # Nothing left to do: reconcile is safe on every worker every cycle.
    assert await reconcile_runs() == (0, 0)


async def test_reconcile_moves_a_run_left_on_a_replaced_sandbox(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user, ref="sb-old")
    await update_computer_status(computer_id, "running")
    # The replacement's bind, whose hook was lost.
    await _raw(
        test_db_pool,
        "UPDATE computers SET provider_ref = 'sb-new' WHERE computer_id = %s",
        computer_id,
    )

    assert await reconcile_runs() == (0, 1)

    old, new = await _runs(test_db_pool, computer_id)
    assert (old["provider_sandbox_id"], old["end_reason"]) == ("sb-old", "replaced")
    assert (new["provider_sandbox_id"], new["ended_at"]) == ("sb-new", None)
    assert await reconcile_runs() == (0, 0)


async def test_reconcile_ends_a_run_at_its_stop_after_a_later_delete(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    stopped_at = datetime.now(timezone.utc) + timedelta(seconds=1)
    # A stop and then a delete, both written without their hooks.
    await _raw(
        test_db_pool,
        "UPDATE computers SET status = 'deleted', stopped_at = %s"
        " WHERE computer_id = %s",
        stopped_at, computer_id,
    )

    assert await reconcile_runs() == (1, 0)

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] == stopped_at


async def test_a_run_the_machine_stopped_during_is_closed_when_it_runs_again(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    stopped_at = datetime.now(timezone.utc) + timedelta(seconds=1)
    await _raw(
        test_db_pool,
        "UPDATE computers SET status = 'running', stopped_at = %s"
        " WHERE computer_id = %s",
        stopped_at, computer_id,
    )

    await update_computer_status(computer_id, "running")

    old, new = await _runs(test_db_pool, computer_id)
    assert old["ended_at"] == stopped_at
    assert new["ended_at"] is None


async def test_a_run_is_claimed_once_per_cycle_and_folded_behind_its_cursor(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    kinds = ("daytona", "e2b")

    [claimed] = await runs_db.claim_runs_for_metrics(
        kinds=kinds, poll_every_seconds=240, limit=10
    )
    assert str(claimed["computer_id"]) == computer_id
    assert claimed["provider_config"] == {}
    fresh = await runs_db.get_computer_run(str(claimed["run_id"]))
    assert fresh["run_id"] == claimed["run_id"] and fresh["metrics_final"] is False
    # Another worker in the same cycle finds nothing due.
    assert await runs_db.claim_runs_for_metrics(
        kinds=kinds, poll_every_seconds=240, limit=10
    ) == []
    # A stop's fold names the computer and is not held off by the cycle.
    assert len(await runs_db.claim_runs_for_metrics(
        kinds=kinds, poll_every_seconds=240, limit=10, computer_id=computer_id
    )) == 1

    through = datetime.now(timezone.utc)
    aggregates = {"sample_count": 3, "cpu_avg_pct": 12.5,
                  "cpu_pct_histogram": [3] + [0] * 19, "metrics_through": through}
    run_id = claimed["run_id"]
    assert await runs_db.store_run_metrics(
        run_id, expected_through=None, aggregates=aggregates, final=False,
        ended_at=None,
    )
    # A fold that read the old cursor lost the race and writes nothing.
    assert not await runs_db.store_run_metrics(
        run_id, expected_through=None, aggregates=aggregates, final=False,
        ended_at=None,
    )
    await runs_db.store_run_metrics_error(
        run_id, "TimeoutError", final=False, ended_at=None
    )

    [run] = await _runs(test_db_pool, computer_id)
    assert run["sample_count"] == 3
    assert run["metrics_through"] == through
    assert run["cpu_pct_histogram"] == [3] + [0] * 19
    assert run["metrics_error"] == "TimeoutError"


async def test_a_closed_run_is_due_once_for_its_last_fold(seed_user, test_db_pool):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await update_computer_status(computer_id, "stopped")
    kinds = ("daytona",)

    [claimed] = await runs_db.claim_runs_for_metrics(
        kinds=kinds, poll_every_seconds=0, limit=10
    )
    assert claimed["ended_at"] is not None
    await runs_db.store_run_metrics_error(
        claimed["run_id"], "gone", final=True, ended_at=claimed["ended_at"]
    )

    assert await runs_db.claim_runs_for_metrics(
        kinds=kinds, poll_every_seconds=0, limit=10
    ) == []


async def test_a_sigkill_counts_against_the_open_run_on_that_sandbox(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")

    assert await runs_db.record_oom_kill("daytona", "sb-1")
    assert await runs_db.record_oom_kill("daytona", "sb-1")
    assert not await runs_db.record_oom_kill("e2b", "sb-1")

    [run] = await _runs(test_db_pool, computer_id)
    assert run["oom_kills"] == 2


async def test_a_replacement_claim_keeps_the_run_until_the_new_sandbox_binds(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")

    # The old sandbox runs on while the claim backs it up; a released claim
    # goes back to the same run.
    assert await try_claim_computer_for_start(computer_id, from_status="running")
    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] is None
    await update_computer_status(computer_id, "running", expected="starting")
    [same] = await _runs(test_db_pool, computer_id)
    assert same["run_id"] == run["run_id"] and same["ended_at"] is None


async def test_a_replacement_ends_the_old_run_at_its_delete_not_at_the_bind(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user, ref="sb-old")
    await update_computer_status(computer_id, "running")
    assert await try_claim_computer_for_start(computer_id, from_status="running")

    await transitions.note_sandbox_replaced(computer_id, "sb-old")
    deleted_at = datetime.now(timezone.utc)
    await asyncio.sleep(0.2)  # the new sandbox's restore
    assert await try_bind_computer_provider_ref(
        computer_id, provider_ref="sb-new", expected_previous_provider_ref="sb-old",
        platform_secret_version=1,
    )
    await update_computer_status(computer_id, "running", expected="starting")

    old, new = await _runs(test_db_pool, computer_id)
    assert (old["provider_sandbox_id"], old["end_reason"]) == ("sb-old", "replaced")
    assert old["ended_at"] <= deleted_at < new["started_at"]
    assert (new["provider_sandbox_id"], new["ended_at"]) == ("sb-new", None)


async def test_a_stop_reason_lands_only_while_the_machine_is_stopping(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")

    await transitions.note_computer_status(
        {"computer_id": computer_id}, "stopping", reason="idle"
    )
    [run] = await _runs(test_db_pool, computer_id)
    assert run["end_reason"] is None


async def test_a_stop_that_ends_in_error_reads_error_whatever_it_was_for(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await update_computer_status(computer_id, "stopping", run_end_reason="idle")

    await update_computer_status(computer_id, "error")

    [run] = await _runs(test_db_pool, computer_id)
    assert run["end_reason"] == "error"


async def test_a_closed_run_waits_out_the_settle_window_for_its_last_fold(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await update_computer_status(computer_id, "stopped")
    kinds = ("daytona", "e2b")

    assert await runs_db.claim_runs_for_metrics(
        kinds=kinds, poll_every_seconds=240, settle_seconds=120, limit=10
    ) == []
    # A delete's read names the computer and does not wait.
    assert len(await runs_db.claim_runs_for_metrics(
        kinds=kinds, poll_every_seconds=240, settle_seconds=120, limit=10,
        computer_id=computer_id,
    )) == 1
    await _raw(
        test_db_pool,
        "UPDATE computer_runs SET ended_at = ended_at - interval '5 minutes',"
        " started_at = started_at - interval '10 minutes',"
        " metrics_polled_at = NULL WHERE computer_id = %s",
        computer_id,
    )
    [claimed] = await runs_db.claim_runs_for_metrics(
        kinds=kinds, poll_every_seconds=240, settle_seconds=120, limit=10
    )
    assert str(claimed["computer_id"]) == computer_id


async def test_one_worker_collects_and_the_close_hands_the_lock_on(
    patched_get_db_connection,
):
    async with try_own_session_lock("computer_usage:test_collector") as first:
        async with try_own_session_lock("computer_usage:test_collector") as second:
            assert (first, second) == (True, False)
    async with try_own_session_lock("computer_usage:test_collector") as next_cycle:
        assert next_cycle is True


# -- Each run's provider-reported size, and the disk hold after it (122) ----


def _alloc(state, *, archive_after_s=7 * 86400):
    """What Daytona reports for an old standard sandbox: 1 vCPU, 1 GiB, 3 GiB."""
    return SandboxAllocation(
        state=RuntimeState(state), cpu=1.0, memory_gb=1.0, disk_gb=3.0,
        archive_after_s=archive_after_s,
    )


async def _answer(kind, sandbox, found, *, asked_at=None):
    """The provider's answer, read just now unless *asked_at* says earlier."""
    await runs_db.store_allocation(
        kind, sandbox, found,
        asked_at=time.monotonic() if asked_at is None else asked_at,
    )


async def _gone(kind, sandbox, *, archive_after_s):
    await runs_db.store_sandbox_gone(
        kind, sandbox, archive_after_s=archive_after_s, asked_at=time.monotonic()
    )


async def _stop(computer_id):
    await update_computer_status(computer_id, "stopping")
    await update_computer_status(computer_id, "stopped")


async def _age_runs(pool, computer_id, days):
    await _raw(
        pool,
        "UPDATE computer_runs SET started_at = started_at - make_interval(days => %s),"
        " ended_at = ended_at - make_interval(days => %s),"
        " allocation_checked_at = allocation_checked_at - make_interval(days => %s)"
        " WHERE computer_id = %s",
        days, days, days, computer_id,
    )


async def test_the_providers_size_replaces_the_tiers_and_a_restart_copies_it(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    with patch.object(transitions, "resolve_spec", return_value=(1.0, 2.0, 5.0)):
        await update_computer_status(computer_id, "running")
        await _stop(computer_id)
        await _answer("daytona", "sb-1", _alloc("stopped"))
        await update_computer_status(computer_id, "running")

    await runs_db.settle_holds()
    first, second = await _runs(test_db_pool, computer_id)
    for run in (first, second):
        assert (run["cpu"], run["memory_gb"], run["disk_gb"]) == (1.0, 1.0, 3.0)
        assert run["size_source"] == "provider"
        assert run["archive_after_s"] == 7 * 86400
    # The stop's hold on the disk ended when the sandbox ran again.
    assert first["held_end"] == "restarted"
    assert first["held_until"] == second["started_at"]


async def test_a_restart_after_the_archive_holds_the_disk_only_until_it(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _stop(computer_id)
    await _answer(
        "daytona", "sb-1", _alloc("stopped", archive_after_s=86400)
    )
    await _age_runs(test_db_pool, computer_id, 30)
    await update_computer_status(computer_id, "running")

    await runs_db.settle_holds()
    first, _second = await _runs(test_db_pool, computer_id)
    assert first["held_end"] == "archived"
    assert first["held_until"] - first["ended_at"] == timedelta(days=1)


async def test_a_hold_waits_for_the_archive_moment_until_the_provider_is_asked(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _stop(computer_id)
    await _age_runs(test_db_pool, computer_id, 30)
    await update_computer_status(computer_id, "running")

    first, _second = await _runs(test_db_pool, computer_id)
    assert first["held_until"] is None

    await _answer("daytona", "sb-1", _alloc("running"))
    first, _second = await _runs(test_db_pool, computer_id)
    assert first["held_end"] == "archived"
    assert first["held_until"] - first["ended_at"] == timedelta(days=7)


async def test_the_sweep_settles_a_hold_once_the_archive_interval_has_passed(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _stop(computer_id)
    await _answer("daytona", "sb-1", _alloc("stopped"))
    assert await runs_db.settle_holds() == 0

    await _age_runs(test_db_pool, computer_id, 8)
    assert await runs_db.settle_holds() == 1
    [run] = await _runs(test_db_pool, computer_id)
    assert run["held_end"] == "archived"
    assert run["held_until"] - run["ended_at"] == timedelta(days=7)


async def test_deleting_a_stopped_computer_ends_its_hold_at_the_delete(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _answer("daytona", "sb-1", _alloc("running"))
    await _stop(computer_id)
    await update_computer_status(computer_id, "deleted")

    await runs_db.settle_holds()
    [run] = await _runs(test_db_pool, computer_id)
    assert run["held_end"] == "deleted"
    assert run["held_until"] >= run["ended_at"]


async def test_a_delete_after_a_lost_stop_holds_the_disk_from_the_stop(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _answer("daytona", "sb-1", _alloc("running"))
    await _raw(
        test_db_pool,
        "UPDATE computers SET stopped_at = NOW() - interval '2 hours'"
        " WHERE computer_id = %s",
        computer_id,
    )
    await _raw(
        test_db_pool,
        "UPDATE computer_runs SET started_at = NOW() - interval '5 hours'"
        " WHERE computer_id = %s",
        computer_id,
    )
    await update_computer_status(computer_id, "deleted")

    await runs_db.settle_holds()
    [run] = await _runs(test_db_pool, computer_id)
    assert run["held_end"] == "deleted"
    assert timedelta(hours=1, minutes=59) < run["held_until"] - run["ended_at"]


async def test_a_gone_sandbox_keeps_the_tiers_size_and_ends_its_hold(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    with patch.object(transitions, "resolve_spec", return_value=(1.0, 2.0, 5.0)):
        await update_computer_status(computer_id, "running")
    await _stop(computer_id)
    await _age_runs(test_db_pool, computer_id, 30)

    await _gone(
        "daytona", "sb-1", archive_after_s=7 * 86400
    )

    [run] = await _runs(test_db_pool, computer_id)
    assert run["size_source"] == "tier" and run["disk_gb"] == 5.0
    # Never asked in time to learn its own interval: the configured one bounds it.
    assert run["held_end"] == "archived"
    assert run["held_until"] - run["ended_at"] == timedelta(days=7)


async def test_a_replacement_holds_no_disk_after_the_old_sandbox(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _answer("daytona", "sb-1", _alloc("running"))
    await transitions.note_sandbox_replaced(computer_id, "sb-1")

    [run] = await _runs(test_db_pool, computer_id)
    assert run["end_reason"] == "replaced" and run["held_end"] == "deleted"
    assert run["held_until"] == run["ended_at"]


async def test_the_sweep_asks_about_unsized_and_still_held_sandboxes_only(
    seed_user, test_db_pool
):
    held = await _computer(seed_user, ref="sb-held")
    await update_computer_status(held, "running")
    await _stop(held)
    sized = await _computer(seed_user, ref="sb-sized")
    await update_computer_status(sized, "running")
    await _answer(
        "daytona", "sb-sized", _alloc("running", archive_after_s=None)
    )

    due = await runs_db.get_sandboxes_due_allocation(
        kinds=["daytona"], size_every_seconds=240, held_every_seconds=3600, limit=50
    )

    assert {row["provider_sandbox_id"] for row in due} >= {"sb-held"}
    assert "sb-sized" not in {row["provider_sandbox_id"] for row in due}


async def test_a_stop_the_provider_never_finished_runs_until_a_check_finds_it_down(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _answer("daytona", "sb-1", _alloc("running"))
    await _stop(computer_id)
    [stopped] = await _runs(test_db_pool, computer_id)

    # Closed after its last check, so the sweep asks at once.
    due = await runs_db.get_sandboxes_due_allocation(
        kinds=["daytona"], size_every_seconds=240, held_every_seconds=3600, limit=50
    )
    assert "sb-1" in {row["provider_sandbox_id"] for row in due}

    await asyncio.sleep(0.05)
    await _answer("daytona", "sb-1", _alloc("stopping"))
    [still_up] = await _runs(test_db_pool, computer_id)
    assert still_up["ended_at"] > stopped["ended_at"]
    assert still_up["held_until"] is None
    # Asked again a cycle on.
    await _raw(
        test_db_pool,
        "UPDATE computer_runs SET allocation_checked_at = NOW() - interval '5 minutes'"
        " WHERE computer_id = %s",
        computer_id,
    )
    due = await runs_db.get_sandboxes_due_allocation(
        kinds=["daytona"], size_every_seconds=240, held_every_seconds=3600, limit=50
    )
    assert "sb-1" in {row["provider_sandbox_id"] for row in due}

    await _answer("daytona", "sb-1", _alloc("stopped"))
    [down] = await _runs(test_db_pool, computer_id)
    assert down["ended_at"] == still_up["ended_at"]
    due = await runs_db.get_sandboxes_due_allocation(
        kinds=["daytona"], size_every_seconds=240, held_every_seconds=3600, limit=50
    )
    assert "sb-1" not in {row["provider_sandbox_id"] for row in due}


async def test_a_hold_whose_archive_moment_is_unknown_settles_once_asked(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _stop(computer_id)
    await update_computer_status(computer_id, "deleted")
    [run] = await _runs(test_db_pool, computer_id)
    assert run["held_until"] is None

    # The sandbox went with the computer; the delete, a stored time, ends it.
    await _gone("daytona", "sb-1", archive_after_s=7 * 86400)

    [run] = await _runs(test_db_pool, computer_id)
    assert run["size_source"] == "tier" and run["held_end"] == "deleted"


async def test_a_docker_runs_hold_ends_at_its_next_start_unasked(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user, kind="docker", ref="ctr-1")
    await update_computer_status(computer_id, "running")
    await _stop(computer_id)
    await update_computer_status(computer_id, "running")

    await runs_db.settle_holds()
    first, second = await _runs(test_db_pool, computer_id)
    assert first["size_source"] == second["size_source"] == "tier"
    assert first["held_end"] == "restarted"
    assert first["held_until"] == second["started_at"]


async def test_a_later_answer_completes_a_size_the_provider_left_out(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user, kind="e2b", ref="e2b-1")
    with patch.object(transitions, "resolve_spec", return_value=(1.0, 2.0, 5.0)):
        await update_computer_status(computer_id, "running")
    # A sandbox that runs on, and whose disk sample did not come back.
    running = SandboxAllocation(state=RuntimeState.RUNNING, cpu=1.0, memory_gb=2.0)
    await _answer("e2b", "e2b-1", running)
    [run] = await _runs(test_db_pool, computer_id)
    assert run["disk_gb"] == 5.0 and run["size_source"] == "partial"

    await _raw(
        test_db_pool,
        "UPDATE computer_runs SET allocation_checked_at = NOW() - interval '5 minutes'"
        " WHERE computer_id = %s",
        computer_id,
    )
    due = await runs_db.get_sandboxes_due_allocation(
        kinds=["e2b"], size_every_seconds=240, held_every_seconds=3600, limit=50
    )
    assert "e2b-1" in {row["provider_sandbox_id"] for row in due}

    await _answer(
        "e2b", "e2b-1", SandboxAllocation(
            state=RuntimeState.RUNNING, cpu=1.0, memory_gb=2.0, disk_gb=20.0
        )
    )
    [run] = await _runs(test_db_pool, computer_id)
    assert run["disk_gb"] == 20.0 and run["size_source"] == "provider"


async def test_a_sandbox_starting_again_does_not_stretch_the_last_run(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _answer("daytona", "sb-1", _alloc("running"))
    await _stop(computer_id)
    [stopped] = await _runs(test_db_pool, computer_id)

    # The start brings the sandbox up before the run opens at 'running'.
    assert await try_claim_computer_for_start(computer_id, from_status="stopped")
    await _answer("daytona", "sb-1", _alloc("starting"))

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] == stopped["ended_at"]


@pytest.mark.parametrize("checked_before_stop", [True, False])
async def test_a_fresh_stop_is_asked_about_ahead_of_unsized_history(
    seed_user, test_db_pool, checked_before_stop
):
    for i in range(3):
        old = await _computer(seed_user, ref=f"sb-old-{i}")
        await update_computer_status(old, "running")
        if i:
            await _stop(old)
    fresh = await _computer(seed_user, ref="sb-fresh")
    await update_computer_status(fresh, "running")
    if checked_before_stop:
        await _answer("daytona", "sb-fresh", _alloc("running"))
    await _stop(fresh)

    [first] = await runs_db.get_sandboxes_due_allocation(
        kinds=["daytona"], size_every_seconds=240, held_every_seconds=3600, limit=1
    )

    assert first["provider_sandbox_id"] == "sb-fresh"


async def test_no_archive_ends_a_hold_until_a_check_finds_the_sandbox_down(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _answer("daytona", "sb-1", _alloc("running"))
    await _stop(computer_id)
    await _age_runs(test_db_pool, computer_id, 8)

    # The stop may never have finished: neither the archive moment nor a
    # check that failed ends the hold.
    await runs_db.mark_allocation_checked("daytona", "sb-1")
    await runs_db.settle_holds()
    [run] = await _runs(test_db_pool, computer_id)
    assert run["held_until"] is None

    await _answer("daytona", "sb-1", _alloc("stopped"))
    [run] = await _runs(test_db_pool, computer_id)
    assert run["held_end"] == "archived"
    assert run["held_until"] - run["ended_at"] == timedelta(days=7)


async def test_a_run_extended_past_its_stop_is_read_again_for_the_time_added(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _answer("daytona", "sb-1", _alloc("running"))
    await _stop(computer_id)
    [claimed] = await runs_db.claim_runs_for_metrics(
        kinds=("daytona",), poll_every_seconds=0, limit=10
    )

    await asyncio.sleep(0.05)
    await _answer("daytona", "sb-1", _alloc("stopping"))
    # The fold claimed before the check read only to the old end.
    assert await runs_db.store_run_metrics(
        claimed["run_id"], expected_through=None,
        aggregates={"metrics_through": claimed["ended_at"]}, final=True,
        ended_at=claimed["ended_at"],
    )

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] > claimed["ended_at"]
    assert run["metrics_final"] is False
    assert run["metrics_through"] == claimed["ended_at"]


async def test_a_replacement_still_closes_its_run_when_the_hold_update_fails(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")

    async def conflicting(cur, *args, **kwargs):
        await cur.execute("SELECT 1 / 0")

    with patch.object(runs_db, "_end_holds", conflicting):
        await transitions.note_sandbox_replaced(computer_id, "sb-1")

    [run] = await _runs(test_db_pool, computer_id)
    assert run["end_reason"] == "replaced" and run["ended_at"] is not None
    assert run["held_until"] is None


async def test_an_answer_read_before_a_stop_says_nothing_of_it(seed_user, test_db_pool):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _answer("daytona", "sb-1", _alloc("running"))
    read = time.monotonic()
    await asyncio.sleep(0.05)
    await _stop(computer_id)
    [stopped] = await _runs(test_db_pool, computer_id)

    # Read while the sandbox still ran, and written after the stop: it
    # neither stretches the run nor confirms the stop.
    await _answer("daytona", "sb-1", _alloc("running"), asked_at=read)
    # Read as archived before a restart and stop another worker made.
    await _answer("daytona", "sb-1", _alloc("archived"), asked_at=read)

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] == stopped["ended_at"]
    assert run["held_until"] is None
    assert run["seen_down_at"] < run["ended_at"]


async def test_a_gone_vm_keeps_holding_its_disk_with_no_archive(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _stop(computer_id)
    await _answer("daytona", "sb-1", _alloc("stopped", archive_after_s=None))
    await _age_runs(test_db_pool, computer_id, 30)

    await _gone("daytona", "sb-1", archive_after_s=7 * 86400)

    [run] = await _runs(test_db_pool, computer_id)
    assert run["archive_after_s"] is None and run["held_end"] == "gone"
    assert run["held_until"] - run["ended_at"] > timedelta(days=29)


async def test_a_sandbox_found_up_as_its_computer_starts_confirms_no_stop(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _answer("daytona", "sb-1", _alloc("running"))
    await _stop(computer_id)
    await _age_runs(test_db_pool, computer_id, 8)

    # A start claim keeps the run from stretching; the stop is still unknown.
    assert await try_claim_computer_for_start(computer_id, from_status="stopped")
    await _answer("daytona", "sb-1", _alloc("running"))

    [run] = await _runs(test_db_pool, computer_id)
    assert run["held_until"] is None and run["seen_down_at"] is None


async def test_stops_whose_lookups_keep_failing_take_turns(seed_user, test_db_pool):
    for ref in ("sb-a", "sb-b"):
        computer_id = await _computer(seed_user, ref=ref)
        await update_computer_status(computer_id, "running")
        await _stop(computer_id)
    await _raw(
        test_db_pool,
        # Asked once since each stop, ten minutes ago, and failed.
        "UPDATE computer_runs SET size_source = 'provider',"
        " started_at = started_at - interval '10 minutes',"
        " ended_at = ended_at - interval '10 minutes',"
        " allocation_checked_at = ended_at - interval '10 minutes'"
        " + interval '1 second'",
    )

    def ask():
        return runs_db.get_sandboxes_due_allocation(
            kinds=["daytona"], size_every_seconds=0, held_every_seconds=3600, limit=1
        )

    [first] = await ask()
    await runs_db.mark_allocation_checked("daytona", first["provider_sandbox_id"])
    [second] = await ask()

    assert {first["provider_sandbox_id"], second["provider_sandbox_id"]} == {
        "sb-a", "sb-b"
    }


async def test_a_stop_found_down_is_not_undone_by_a_later_answer_finding_it_up(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _stop(computer_id)
    await _answer("daytona", "sb-1", _alloc("stopped"))
    [stopped] = await _runs(test_db_pool, computer_id)

    # Brought up by a start that failed before its run opened.
    await update_computer_status(computer_id, "error")
    await _answer("daytona", "sb-1", _alloc("running"))

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] == stopped["ended_at"]


async def test_first_down_is_the_first_answer_that_found_the_stop_and_only_it(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _stop(computer_id)
    await _answer("daytona", "sb-1", _alloc("stopped"))
    [run] = await _runs(test_db_pool, computer_id)
    assert run["first_down_at"] is not None
    assert run["first_down_at"] >= run["ended_at"] - timedelta(seconds=1)

    # As a run that ended before the column existed: an earlier answer saw it
    # down, so a later one is not its first.
    await _raw(
        test_db_pool,
        "UPDATE computer_runs SET first_down_at = NULL WHERE computer_id = %s",
        computer_id,
    )
    await _answer("daytona", "sb-1", _alloc("stopped"))
    [run] = await _runs(test_db_pool, computer_id)
    assert run["first_down_at"] is None


async def _started_earlier(pool, computer_id, minutes):
    """The machine and its open run, as if they started *minutes* ago."""
    await _raw(
        pool,
        "UPDATE computer_runs SET started_at = NOW() - make_interval(mins => %s)"
        " WHERE computer_id = %s AND ended_at IS NULL",
        minutes, computer_id,
    )


async def _age_runs_minutes(pool, computer_id, minutes):
    """Move the computer's runs, and what was answered of them, into the past."""
    await _raw(
        pool,
        "UPDATE computer_runs SET "
        + ", ".join(
            f"{c} = {c} - make_interval(mins => %s)"
            for c in ("started_at", "ended_at", "first_ended_at", "seen_down_at",
                      "allocation_checked_at")
        )
        + " WHERE computer_id = %s",
        *([minutes] * 5), computer_id,
    )


async def _due(kind="daytona"):
    rows = await runs_db.get_sandboxes_due_allocation(
        kinds=[kind], size_every_seconds=240, held_every_seconds=3600, limit=50
    )
    return {row["provider_sandbox_id"] for row in rows}


async def test_an_open_run_is_asked_about_every_cycle_and_stamped_seen_up(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _answer("daytona", "sb-1", _alloc("running"))
    [run] = await _runs(test_db_pool, computer_id)
    assert run["started_at"] <= run["seen_up_at"]
    assert run["size_source"] == "provider"
    assert "sb-1" not in await _due()

    await _raw(
        test_db_pool,
        "UPDATE computer_runs SET allocation_checked_at = NOW() - interval '5 minutes'"
        " WHERE computer_id = %s",
        computer_id,
    )
    assert "sb-1" in await _due()

    # The stop's own backup runs on a sandbox that is still up.
    await update_computer_status(computer_id, "stopping")
    await _answer("daytona", "sb-1", _alloc("stopping"))
    [later] = await _runs(test_db_pool, computer_id)
    assert later["seen_up_at"] > run["seen_up_at"] and later["ended_at"] is None


@pytest.mark.parametrize("answer", ["stopped", "archived", "error", "gone"])
async def test_a_sandbox_the_provider_stopped_ends_the_run_when_last_seen_up(
    seed_user, test_db_pool, answer
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _started_earlier(test_db_pool, computer_id, 60)
    await _answer("daytona", "sb-1", _alloc("running"))
    [up] = await _runs(test_db_pool, computer_id)
    await asyncio.sleep(0.05)

    if answer == "gone":
        await _gone("daytona", "sb-1", archive_after_s=None)
    else:
        await _answer("daytona", "sb-1", _alloc(answer))

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] == up["seen_up_at"]
    assert run["end_reason"] == "provider_stopped"
    assert run["first_ended_at"] is None

    # The computer still reads running; nothing runs until the sandbox does.
    await reconcile_runs()
    assert len(await _runs(test_db_pool, computer_id)) == 1


async def test_a_provider_stopped_run_keeps_the_time_its_samples_prove(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _started_earlier(test_db_pool, computer_id, 60)
    await _raw(
        test_db_pool,
        "UPDATE computer_runs SET metrics_through = NOW() - interval '20 minutes'"
        " WHERE computer_id = %s",
        computer_id,
    )

    await _answer("daytona", "sb-1", _alloc("stopped"))

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] == run["metrics_through"]


@pytest.mark.parametrize("after_the_answer", [False, True])
async def test_samples_read_as_the_provider_stopped_it_move_the_end_on(
    seed_user, test_db_pool, after_the_answer
):
    """The sweep reads samples beside the checks, so a read can prove uptime
    after the run was ended. One past the answer is of a later boot, however
    often the sandbox was found down since."""
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _started_earlier(test_db_pool, computer_id, 60)
    await _answer("daytona", "sb-1", _alloc("stopped"))
    [run] = await _runs(test_db_pool, computer_id)
    await asyncio.sleep(0.02)
    down = run["first_down_at"]
    proved = down + timedelta(milliseconds=5) if after_the_answer else down - timedelta(minutes=2)
    await _answer("daytona", "sb-1", _alloc("stopped"))

    stored = await runs_db.store_run_metrics(
        str(run["run_id"]), expected_through=None, final=False, ended_at=None,
        aggregates={"sample_count": 1, "metrics_through": proved},
    )

    assert stored is not after_the_answer
    [after] = await _runs(test_db_pool, computer_id)
    if after_the_answer:
        # Left for a read bounded by the run's own end, its samples uncounted.
        assert (after["ended_at"], after["first_ended_at"]) == (run["ended_at"], None)
        assert (after["sample_count"] or 0, after["metrics_through"]) == (0, None)
    else:
        assert (after["ended_at"], after["first_ended_at"]) == (proved, run["ended_at"])


@pytest.mark.parametrize("past_the_end,ended_when_read", [(True, False), (False, False), (True, True)])
async def test_samples_of_the_next_run_are_not_stored_on_the_one_before(
    seed_user, test_db_pool, past_the_end, ended_when_read
):
    """Read while the run was open, and stored after it stopped and started
    again. A read made to the run's end keeps a sample stamped just past it."""
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _started_earlier(test_db_pool, computer_id, 60)
    await _stop(computer_id)
    [run] = await _runs(test_db_pool, computer_id)
    last = run["ended_at"] + timedelta(seconds=5 if past_the_end else -5)

    stored = await runs_db.store_run_metrics(
        str(run["run_id"]), expected_through=None, final=ended_when_read,
        ended_at=run["ended_at"] if ended_when_read else None,
        aggregates={"sample_count": 1, "metrics_through": last},
    )

    assert stored is (ended_when_read or not past_the_end)
    [after] = await _runs(test_db_pool, computer_id)
    assert after["ended_at"] == run["ended_at"]
    assert after["metrics_through"] == (last if stored else None)


async def test_a_run_no_check_saw_up_takes_its_uptime_from_the_samples(
    seed_user, test_db_pool
):
    """It started and stopped between two sweeps, so its last read is its first."""
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _started_earlier(test_db_pool, computer_id, 6)
    await _answer("daytona", "sb-1", _alloc("stopped"))
    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] == run["started_at"]
    claim = dict(kinds=("daytona",), poll_every_seconds=240, limit=5, settle_seconds=120)
    # The answer is newer than the settle time, so its samples may not be in yet.
    assert await runs_db.claim_runs_for_metrics(**claim) == []

    await _raw(
        test_db_pool,
        "UPDATE computer_runs SET first_down_at = NOW() - interval '3 minutes'"
        " WHERE computer_id = %s",
        computer_id,
    )
    [claimed] = await runs_db.claim_runs_for_metrics(**claim)
    last = run["started_at"] + timedelta(minutes=2)
    provider = AsyncMock()
    provider.metrics_since.return_value = [MetricSample(timestamp=last, cpu_used_pct=5.0)]
    assert await fold_run(claimed, provider, settle=timedelta(seconds=120))

    assert provider.metrics_since.await_args.kwargs["until"] == claimed["first_down_at"]
    [after] = await _runs(test_db_pool, computer_id)
    assert (after["ended_at"], after["sample_count"]) == (last, 1)
    assert after["metrics_final"]


async def test_a_sandbox_back_up_after_the_provider_stopped_it_opens_a_new_run(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _answer("daytona", "sb-1", _alloc("running"))
    await _answer("daytona", "sb-1", _alloc("stopped"))
    await _raw(
        test_db_pool,
        "UPDATE computer_runs SET allocation_checked_at = NOW() - interval '5 minutes'"
        " WHERE computer_id = %s",
        computer_id,
    )
    assert "sb-1" in await _due()

    # A reconnect starts the sandbox with no status write of its own.
    await asyncio.sleep(0.05)
    await _answer("daytona", "sb-1", _alloc("running"))
    await reconcile_runs()

    first, second = await _runs(test_db_pool, computer_id)
    assert first["end_reason"] == "provider_stopped"
    assert second["ended_at"] is None and second["started_at"] > first["ended_at"]


async def test_an_answer_older_than_the_run_or_across_a_stop_ends_nothing(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    read = time.monotonic()
    await asyncio.sleep(0.05)
    await update_computer_status(computer_id, "running")
    await _answer("daytona", "sb-1", _alloc("stopped"), asked_at=read)
    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] is None and run["seen_up_at"] is None

    # A replacement backs up and deletes the old sandbox under 'starting', and
    # ends the run itself.
    assert await try_claim_computer_for_start(computer_id, from_status="running")
    await _answer("daytona", "sb-1", _alloc("stopped"))
    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] is None

    # A stop whose close was lost: the run ends there, so a sandbox started
    # since says nothing of it.
    await _raw(
        test_db_pool,
        "UPDATE computers SET status = 'running', stopped_at = NOW()"
        " WHERE computer_id = %s",
        computer_id,
    )
    await _answer("daytona", "sb-1", _alloc("running"))
    [run] = await _runs(test_db_pool, computer_id)
    assert run["seen_up_at"] is None


async def test_the_stop_first_recorded_outlives_every_extension(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _stop(computer_id)
    [stopped] = await _runs(test_db_pool, computer_id)
    assert stopped["first_ended_at"] is None

    for _ in range(2):
        await asyncio.sleep(0.05)
        await _answer("daytona", "sb-1", _alloc("stopping"))

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] > stopped["ended_at"]
    assert run["first_ended_at"] == stopped["ended_at"]
    assert run["seen_up_at"] is None


async def _fail_start(computer_id):
    claimed = await try_claim_computer_for_start(computer_id, from_status="stopped")
    assert claimed is not None
    await update_computer_status(
        computer_id, "stopped", expected="starting",
        run_end_reason=runs_db.START_FAILED,
    )


async def test_a_sandbox_that_comes_up_after_its_start_was_given_up_on_is_recorded(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    with computer_cause("automation"):
        await _fail_start(computer_id)

    [failed] = await _runs(test_db_pool, computer_id)
    assert failed["ended_at"] == failed["started_at"]
    assert failed["end_reason"] == runs_db.START_FAILED
    assert failed["start_cause"] == "automation"
    assert "sb-1" in await _due()

    # Still off when first asked, and up by the next check.
    await _answer("daytona", "sb-1", _alloc("stopped"))
    await _age_runs_minutes(test_db_pool, computer_id, 5)
    assert "sb-1" in await _due()
    await _answer("daytona", "sb-1", _alloc("running"))
    [up] = await _runs(test_db_pool, computer_id)
    assert up["ended_at"] - up["started_at"] >= timedelta(minutes=5)
    # None of it was time its owner had the computer.
    assert up["first_ended_at"] == up["started_at"]

    # Down again: the run ends when last seen up, and is let go in time.
    await _answer("daytona", "sb-1", _alloc("stopped"))
    [down] = await _runs(test_db_pool, computer_id)
    assert down["ended_at"] == up["ended_at"]
    await _age_runs_minutes(test_db_pool, computer_id, 31)
    await _answer("daytona", "sb-1", _alloc("stopped"))
    await _raw(
        test_db_pool,
        "UPDATE computer_runs SET allocation_checked_at = NOW() - interval '5 minutes'"
        " WHERE computer_id = %s",
        computer_id,
    )
    assert "sb-1" not in await _due()


async def test_a_late_boot_seen_up_then_down_is_over(seed_user, test_db_pool):
    """The wait for a slow boot ends once it was seen up: a start made since,
    outside the server, does not stretch the run over the time between."""
    computer_id = await _computer(seed_user)
    await _fail_start(computer_id)
    await asyncio.sleep(0.02)
    await _answer("daytona", "sb-1", _alloc("running"))
    [up] = await _runs(test_db_pool, computer_id)
    assert up["ended_at"] > up["started_at"]
    for state in ("stopped", "running"):
        await asyncio.sleep(0.02)
        await _answer("daytona", "sb-1", _alloc(state))

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] == up["ended_at"]


async def test_a_start_that_never_came_up_leaves_an_empty_run(seed_user, test_db_pool):
    computer_id = await _computer(seed_user)
    await _fail_start(computer_id)
    await _age_runs_minutes(test_db_pool, computer_id, 31)
    await _answer("daytona", "sb-1", _alloc("stopped"))
    # A later answer finding it up is another start's, not this one's.
    await _answer("daytona", "sb-1", _alloc("running"))

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] == run["started_at"] and run["first_ended_at"] is None


async def test_a_failed_start_on_a_deleted_sandbox_waits_for_no_boot(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await _fail_start(computer_id)
    await asyncio.sleep(0.02)
    await _gone("daytona", "sb-1", archive_after_s=604800)

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] == run["started_at"] and run["held_end"] == "gone"
    await _age_runs_minutes(test_db_pool, computer_id, 5)
    assert "sb-1" not in await _due()


async def test_the_next_start_takes_over_from_a_failed_one(seed_user, test_db_pool):
    computer_id = await _computer(seed_user)
    await _fail_start(computer_id)
    await asyncio.sleep(0.02)
    await _answer("daytona", "sb-1", _alloc("running"))
    await update_computer_status(computer_id, "running")
    await asyncio.sleep(0.02)
    await _answer("daytona", "sb-1", _alloc("running"))

    failed, current = await _runs(test_db_pool, computer_id)
    assert failed["ended_at"] <= current["started_at"]
    assert failed["held_until"] == current["started_at"]
    assert current["ended_at"] is None and current["seen_up_at"] is not None


async def test_a_stop_whose_close_was_lost_survives_a_failed_restart(
    seed_user, test_db_pool
):
    """The failed start writes a stop of its own over the one that ended the run."""
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    with patch.object(runs_db, "close_computer_run", side_effect=RuntimeError("lost")):
        await _stop(computer_id)
    stopped_at = await _stopped_at(test_db_pool, computer_id)
    await asyncio.sleep(0.05)
    await _fail_start(computer_id)

    ran, failed = await _runs(test_db_pool, computer_id)
    assert ran["ended_at"] == stopped_at and ran["end_reason"] == "reconciled"
    assert failed["end_reason"] == runs_db.START_FAILED


async def test_reconcile_ends_a_run_its_computer_stopped_during_whatever_it_reads_now(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    with patch.object(runs_db, "close_computer_run", side_effect=RuntimeError("lost")):
        await _stop(computer_id)
        await try_claim_computer_for_start(computer_id, from_status="stopped")
    await runs_db.close_orphaned_runs()
    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] is not None and run["end_reason"] == "reconciled"


async def test_a_stop_whose_close_was_lost_survives_an_archive(seed_user, test_db_pool):
    """Archiving a stopped computer takes it through 'stopping' to a later stop."""
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    with patch.object(runs_db, "close_computer_run", side_effect=RuntimeError("lost")):
        await _stop(computer_id)
    stopped_at = await _stopped_at(test_db_pool, computer_id)
    await asyncio.sleep(0.05)
    await _stop(computer_id)

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] == stopped_at < await _stopped_at(test_db_pool, computer_id)
    assert run["end_reason"] == "reconciled"


@pytest.mark.parametrize("reason", [None, runs_db.REPLACED])
async def test_a_replacement_whose_delete_was_lost_ends_when_last_known_up(
    seed_user, test_db_pool, reason
):
    """The restore after the delete is none of the old sandbox's time."""
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await asyncio.sleep(0.02)
    await _answer("daytona", "sb-1", _alloc("running"))
    await try_claim_computer_for_start(computer_id, from_status="running")
    with patch.object(runs_db, "close_replaced_run", side_effect=RuntimeError("lost")):
        await transitions.note_sandbox_replaced(computer_id, "sb-1")
    await asyncio.sleep(0.05)
    if reason is None:  # The new sandbox was built.
        await try_bind_computer_provider_ref(
            computer_id, provider_ref="sb-2", expected_previous_provider_ref="sb-1",
            platform_secret_version=1,
        )
    else:
        await update_computer_status(
            computer_id, "stopped", expected="starting", run_end_reason=reason
        )

    old = (await _runs(test_db_pool, computer_id))[0]
    assert old["ended_at"] == old["seen_up_at"] and old["end_reason"] == "replaced"


async def test_a_replacement_abandoned_before_its_delete_keeps_the_time_until_then(
    seed_user, test_db_pool
):
    """Its worker died with the old sandbox still up, and the reaper hands the
    start back: nothing says the sandbox went, and it is asked about again."""
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await asyncio.sleep(0.02)
    await _answer("daytona", "sb-1", _alloc("running"))
    await try_claim_computer_for_start(computer_id, from_status="running")
    await asyncio.sleep(0.05)
    await update_computer_status(
        computer_id, "stopped", expected="starting", run_end_reason=runs_db.START_FAILED
    )
    await asyncio.sleep(0.02)
    await _answer("daytona", "sb-1", _alloc("running"))

    old, after = await _runs(test_db_pool, computer_id)
    assert old["ended_at"] == await _stopped_at(test_db_pool, computer_id)
    assert old["end_reason"] == "reconciled"
    assert old["first_ended_at"] is None
    assert after["end_reason"] == runs_db.START_FAILED
    assert after["first_ended_at"] == after["started_at"] < after["ended_at"]


@pytest.mark.parametrize("status", ["deleted", "error"])
async def test_a_delete_whose_close_was_lost_ends_the_run_when_it_was_written(
    seed_user, test_db_pool, status
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    with patch.object(runs_db, "close_computer_run", side_effect=RuntimeError("lost")):
        gone = await update_computer_status(computer_id, status)
    await asyncio.sleep(0.05)
    await runs_db.close_orphaned_runs()

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] == gone["updated_at"]


@pytest.fixture
def reconnects():
    install_reconnect_listener()
    yield
    start_report.set_runtime_listener(None)


async def _came_up(sandbox_id, *, kind="daytona", started=True):
    await start_report.report_runtime_start(start_report.RuntimeStartReport(
        sandbox_id=sandbox_id, provider_kind=kind, state_before="stopped",
        started=started, start_ms=20 if started else None,
    ))


async def _reconnect(sandbox_id, *, kind="daytona", down_s=0.02):
    """What a reconnect reports while it starts a sandbox it found stopped."""
    await start_report.report_runtime_down(sandbox_id, kind, time.monotonic())
    await asyncio.sleep(down_s)
    await _came_up(sandbox_id, kind=kind)


@pytest.mark.parametrize("checked", [True, False])
async def test_a_reconnect_after_the_provider_stopped_it_has_a_run_of_its_own(
    seed_user, test_db_pool, reconnects, checked
):
    """Whether or not a check found it down first, the time it was off is on
    neither run, and the session ends before any check would find it up."""
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await asyncio.sleep(0.02)
    await _answer("daytona", "sb-1", _alloc("running"))
    [seen] = [r["seen_up_at"] for r in await _runs(test_db_pool, computer_id)]
    await asyncio.sleep(0.05)
    if checked:
        await _answer("daytona", "sb-1", _alloc("stopped"))

    await _reconnect("sb-1")
    await _answer("daytona", "sb-1", _alloc("running"))
    await _stop(computer_id)

    first, second = await _runs(test_db_pool, computer_id)
    assert (first["ended_at"], first["end_reason"]) == (seen, "provider_stopped")
    assert second["ended_at"] > second["started_at"] > seen + timedelta(seconds=0.05)


async def test_a_reconnect_whose_start_fails_leaves_no_run_open(
    seed_user, test_db_pool, reconnects
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    for _ in range(3):
        await start_report.report_runtime_down("sb-1", "daytona", time.monotonic())
    await reconcile_runs()

    [run] = await _runs(test_db_pool, computer_id)
    assert run["end_reason"] == "provider_stopped"


async def test_a_slower_reconnect_leaves_the_run_another_opened_meanwhile(
    seed_user, test_db_pool, reconnects
):
    """Both found it stopped; the other one started it before this one said so."""
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await asyncio.sleep(0.02)
    asked_at = time.monotonic()
    await _reconnect("sb-1")
    await start_report.report_runtime_down("sb-1", "daytona", asked_at)
    await _came_up("sb-1")

    first, second = await _runs(test_db_pool, computer_id)
    assert first["end_reason"] == "provider_stopped" and second["ended_at"] is None


async def test_a_reconnect_opens_the_run_of_a_start_that_died_before_it_said_so(
    seed_user, test_db_pool, reconnects
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await asyncio.sleep(0.02)
    await start_report.report_runtime_down("sb-1", "daytona", time.monotonic())
    await _came_up("sb-1", started=False)

    _, second = await _runs(test_db_pool, computer_id)
    assert second["ended_at"] is None


async def test_a_sandbox_found_down_again_after_it_was_seen_up_opens_no_run(
    seed_user, test_db_pool, reconnects
):
    """A check finds it back up; before the reconcile, a reconnect finds it down
    and cannot start it."""
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    for state in ("stopped", "running"):
        await asyncio.sleep(0.02)
        await _answer("daytona", "sb-1", _alloc(state))
    await asyncio.sleep(0.02)
    await start_report.report_runtime_down("sb-1", "daytona", time.monotonic())
    await reconcile_runs()
    assert len(await _runs(test_db_pool, computer_id)) == 1

    await asyncio.sleep(0.02)
    await _answer("daytona", "sb-1", _alloc("running"))
    await reconcile_runs()
    assert len(await _runs(test_db_pool, computer_id)) == 2


async def test_an_ordinary_start_opens_its_run_when_it_is_written_running(
    seed_user, test_db_pool, reconnects
):
    computer_id = await _computer(seed_user)
    await try_claim_computer_for_start(computer_id)
    await _reconnect("sb-1")
    assert await _runs(test_db_pool, computer_id) == []

    await update_computer_status(computer_id, "running")
    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] is None


async def test_a_kind_no_check_covers_keeps_its_run_through_a_reconnect(
    seed_user, test_db_pool, reconnects
):
    computer_id = await _computer(seed_user, kind="docker", ref="box-1")
    await update_computer_status(computer_id, "running")
    await _reconnect("box-1", kind="docker")

    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] is None


async def test_an_older_answer_does_not_reopen_a_run_found_down_since(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await asyncio.sleep(0.02)
    asked = time.monotonic()
    await asyncio.sleep(0.02)
    await _answer("daytona", "sb-1", _alloc("stopped"))
    await _answer("daytona", "sb-1", _alloc("running"), asked_at=asked)
    await reconcile_runs()

    [run] = await _runs(test_db_pool, computer_id)
    assert run["end_reason"] == "provider_stopped"


@pytest.mark.parametrize("off", ["stopped", "archived", "error"])
async def test_a_late_boot_is_recorded_from_when_the_sandbox_was_last_seen_off(
    seed_user, test_db_pool, off
):
    computer_id = await _computer(seed_user)
    await _fail_start(computer_id)
    await _age_runs_minutes(test_db_pool, computer_id, 20)
    await _answer("daytona", "sb-1", _alloc(off))
    await _age_runs_minutes(test_db_pool, computer_id, 5)
    assert "sb-1" in await _due()
    await _answer("daytona", "sb-1", _alloc("running"))

    [run] = await _runs(test_db_pool, computer_id)
    assert timedelta(minutes=5) <= run["ended_at"] - run["started_at"] < timedelta(minutes=6)
    assert run["first_ended_at"] == run["started_at"]


async def test_a_run_the_provider_stopped_keeps_its_evidence_when_the_sandbox_returns(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _started_earlier(test_db_pool, computer_id, 60)
    await _raw(
        test_db_pool,
        "UPDATE computer_runs SET seen_up_at = NOW() - interval '50 minutes',"
        " metrics_through = NOW() - interval '10 minutes' WHERE computer_id = %s",
        computer_id,
    )
    await _answer("daytona", "sb-1", _alloc("stopped"))
    [ended] = await _runs(test_db_pool, computer_id)
    # Its samples show it up later than any answer did.
    assert ended["ended_at"] == ended["seen_up_at"] == ended["metrics_through"]


async def test_an_older_answer_does_not_end_a_run_seen_up_since(seed_user, test_db_pool):
    computer_id = await _computer(seed_user)
    await update_computer_status(computer_id, "running")
    await _started_earlier(test_db_pool, computer_id, 10)
    asked = time.monotonic()
    await asyncio.sleep(0.05)
    await _answer("daytona", "sb-1", _alloc("running"))
    await _answer("daytona", "sb-1", _alloc("stopped"), asked_at=asked)
    [run] = await _runs(test_db_pool, computer_id)
    assert run["ended_at"] is None


@pytest.mark.parametrize("kind,ref", [("ssh", "host"), ("docker", "sb-1"), ("daytona", None)])
async def test_a_failed_start_no_check_could_follow_leaves_no_run(
    seed_user, test_db_pool, kind, ref
):
    computer_id = await _computer(seed_user, kind=kind, ref=ref)
    await _fail_start(computer_id)
    assert await _runs(test_db_pool, computer_id) == []


async def test_a_run_records_the_cause_of_the_start_that_opened_it(
    seed_user, test_db_pool
):
    computer_id = await _computer(seed_user)
    with computer_cause("warm", client="desktop", detail="composer"):
        await update_computer_status(computer_id, "running")

    [run] = await _runs(test_db_pool, computer_id)
    assert (run["start_cause"], run["start_client"]) == ("warm", "desktop")


async def test_each_status_write_reaching_the_machine_is_an_event(
    seed_user, test_db_pool, tmp_path, monkeypatch
):
    monkeypatch.setenv("EVENT_LOG_DIR", str(tmp_path))
    computer_id = await _computer(seed_user)
    with computer_cause("button", client="browser"):
        await update_computer_status(computer_id, "starting")

    event_log.flush()
    [path] = tmp_path.glob("computer-events-*.jsonl")
    [event] = [json.loads(line) for line in path.read_text().splitlines()]
    assert (event["computer_id"], event["status"], event["cause"], event["client"]) == (
        computer_id, "starting", "button", "browser"
    )
    assert (event["kind"], event["sandbox"]) == ("daytona", "sb-1")
