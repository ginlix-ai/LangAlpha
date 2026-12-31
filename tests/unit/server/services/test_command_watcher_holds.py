"""The command watcher's holds: a computer's running commands waited on in one
held exec, so an end reports as it happens rather than at the next pass.

A hold owns its rows only by their lease: these pin how a pass hands rows
over, how a hold renews them, and how it gives them back."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest

from src.server.services.commands import settle
from src.server.services.commands import watcher as w
from src.server.services.workspace_manager import IdleWindow
from tests.unit.server.services.test_command_watcher import (
    COMPUTER,
    NOW,
    THREAD,
    TIMEOUT_S,
    _computer,
    _Harness,
    _pass,
    _row,
    _state,
)

CLAIMED = NOW + timedelta(seconds=w.CLAIM_LEASE_S)
RUNNING_COMPUTER = {"computer_id": COMPUTER, "status": "running", "provider_ref": "sbx"}


# --- what a pass hands to a hold ---------------------------------------------


@pytest.mark.asyncio
async def test_a_read_leaves_only_the_jobs_it_found_running_to_hold():
    """An ended job settles; the running one is left to hold, reviewed when
    a stamp would first land its computer's idle stop on the hour's end."""
    run, done = _row("bg-00000000000a"), _row("bg-00000000000b")
    states = {"bg-00000000000a": _state(), "bg-00000000000b": _state(exit_code=0)}
    holdable = {}
    cover = settle.Coverage(last_end=NOW - timedelta(minutes=5))
    with _Harness(_computer(), states) as h:
        await _pass(h, [run, done], coverage=cover, holdable=holdable)

    hour_ends = settle.hour_ends_at(run, cover)
    assert holdable == {
        COMPUTER: w._Running([run], hour_ends - timedelta(seconds=TIMEOUT_S), {THREAD: cover}),
    }


@pytest.mark.asyncio
async def test_a_computer_the_sweep_never_stops_is_held_to_the_plain_review():
    holdable = {}
    with _Harness(_computer(), {"bg-000000000001": _state()}, window=None) as h:
        await _pass(h, [_row()], holdable=holdable)

    cover = settle.Coverage(last_end=NOW - timedelta(minutes=5))
    assert holdable == {COMPUTER: w._Running([_row()], None, {THREAD: cover})}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stop_in, ago, review_in",
    [
        # Far from the stop: reviewed at the stamp's lead before it, ahead of the hour.
        (timedelta(minutes=50), timedelta(minutes=15), timedelta(minutes=40)),
        # Inside that lead: every interval, the cadence a pass kept.
        (timedelta(minutes=5), timedelta(minutes=58), timedelta(seconds=w.CHECK_INTERVAL_S)),
    ],
)
async def test_a_computer_whose_hour_ends_before_its_idle_stop_is_checked_near_the_stop(
    stop_in, ago, review_in
):
    """No stamp is due, but a turn elsewhere can extend the hour past the
    stop; near it the hold is checked as often as a pass did, so that turn
    still stamps the computer before the sweep stops it."""
    row = _row(handed_off_at=NOW - ago - timedelta(minutes=2))
    cover = settle.Coverage(last_end=NOW - ago)
    holdable = {}
    window = IdleWindow(NOW + stop_in, TIMEOUT_S)
    with _Harness(_computer(), {row["command_id"]: _state()}, window=window) as h:
        await _pass(h, [row], coverage=cover, holdable=holdable)

    assert settle.hour_ends_at(row, cover) <= window.stop_at
    assert holdable[COMPUTER].review_by == NOW + review_in


@pytest.mark.parametrize(
    "window, need_until",
    [
        # A short idle timeout, active a moment ago: the stamp waits out the gap.
        (IdleWindow(NOW + timedelta(seconds=270), 300), None),
        (IdleWindow(NOW + timedelta(seconds=270), 300), NOW + timedelta(minutes=50)),
        # The sweep's default timeout: the stamp that lands the stop on the need.
        (IdleWindow(NOW + timedelta(minutes=50), TIMEOUT_S), NOW + timedelta(minutes=55)),
        # Open-ended cover: the stamp as the stop draws near.
        (IdleWindow(NOW + timedelta(minutes=50), TIMEOUT_S), None),
    ],
)
def test_a_hold_is_reviewed_when_its_computer_first_needs_a_stamp(window, need_until):
    """A held computer goes to a full check no later than the moment a pass
    would have stamped it, so the idle sweep never stops it under a held
    command its hour still covers."""
    at = w.keep_awake_next(window, need_until)
    assert at is not None and at > NOW
    assert not w.keep_awake_due(window, need_until, at - timedelta(seconds=1))
    assert w.keep_awake_due(window, need_until, at)


def test_a_computer_whose_stop_outlasts_the_need_is_never_reviewed_for_a_stamp():
    window = IdleWindow(NOW + timedelta(minutes=50), TIMEOUT_S)
    assert w.keep_awake_next(window, NOW + timedelta(minutes=40)) is None
    assert w.keep_awake_next(None, None) is None


@pytest.mark.asyncio
async def test_a_read_of_a_computer_a_stop_took_meanwhile_leaves_nothing_to_hold():
    """Its running job is watched for the computer to settle, and a wait on
    it would end every round at once."""
    holdable = {}
    computer = _computer()
    with (
        _Harness(computer, {"bg-000000000001": _state()}) as h,
        patch(
            "src.server.database.computer.get_computer",
            new=AsyncMock(side_effect=[computer, {**computer, "status": "stopping"}]),
        ),
    ):
        await _pass(h, [_row()], holdable=holdable)

    h.calls.finalize.assert_not_called()
    assert holdable == {}


def _checked(holdable_rows):
    async def check_computer(self, computer_id, rows, coverage, now, holdable):
        if holdable_rows:
            holdable[computer_id] = w._Running(rows, None, {})
        return 0

    return check_computer


@pytest.mark.asyncio
async def test_a_pass_hands_what_it_read_running_to_a_hold_under_the_claims_lease():
    """The pass does not reschedule a held row: the hold's first renewal is
    fenced on the claim's lease and takes the row over."""
    row = _row("bg-00000000000a", next_check_at=CLAIMED)
    scheduled = AsyncMock(return_value=[])
    with (
        patch.object(w.CommandWatcher, "_check_computer", _checked(True)),
        patch.object(w.cr_db, "thread_coverage", new=AsyncMock(return_value={})),
        patch.object(w.cr_db, "schedule_next_check", new=scheduled),
        patch.object(w.CommandWatcher, "_hold") as hold,
    ):
        await w.CommandWatcher().check([row])

    scheduled.assert_awaited_once_with([], w.CHECK_INTERVAL_S)
    hold.assert_called_once_with(COMPUTER, w._Running([row], None, {}))


@pytest.mark.asyncio
async def test_a_stopping_worker_holds_nothing_from_its_last_pass():
    """The stop lands during the pass's own writes, after the read: the rows
    a hold would have taken go back due now, not left on the claim."""
    row = _row("bg-00000000000a", next_check_at=CLAIMED)
    watcher = w.CommandWatcher()

    async def stop_meanwhile(leases, in_s):
        watcher._stopping.set()
        return []

    scheduled = AsyncMock(side_effect=stop_meanwhile)
    with (
        patch.object(w.CommandWatcher, "_check_computer", _checked(True)),
        patch.object(w.cr_db, "thread_coverage", new=AsyncMock(return_value={})),
        patch.object(w.cr_db, "schedule_next_check", new=scheduled),
        patch.object(w.CommandWatcher, "_hold") as hold,
    ):
        await watcher.check([row])

    assert scheduled.await_args_list == [
        call([], w.CHECK_INTERVAL_S),
        call([("bg-00000000000a", CLAIMED)], 0),
    ]
    hold.assert_not_called()


# --- a hold's own life -------------------------------------------------------


def _leased(row, in_s):
    return {**row, "next_check_at": NOW + timedelta(seconds=in_s)}


async def _hold(watcher, rows):
    """Hold ``rows`` as a pass would, and wait for the hold to end."""
    watcher._hold(COMPUTER, w._Running(rows, None, {}))
    await watcher._holds[COMPUTER].task
    assert COMPUTER not in watcher._holds


def _on_computer():
    return patch(
        "src.server.database.computer.get_computer",
        new=AsyncMock(return_value=RUNNING_COMPUTER),
    )


@pytest.mark.asyncio
async def test_a_hold_hands_its_rows_to_a_full_check_when_one_ends():
    a, b = _row("bg-00000000000a", next_check_at=CLAIMED), _row("bg-00000000000b", next_check_at=CLAIMED)
    held = [_leased(a, w.HOLD_LEASE_S), _leased(b, w.HOLD_LEASE_S)]
    reclaimed = [_leased(a, w.CLAIM_LEASE_S), _leased(b, w.CLAIM_LEASE_S)]
    ended = {"bg-00000000000a": _state(exit_code=0), "bg-00000000000b": _state()}
    scheduled = AsyncMock(side_effect=[held, reclaimed])
    watcher = w.CommandWatcher()
    with (
        patch.object(w.cr_db, "schedule_next_check", new=scheduled),
        _on_computer(),
        patch.object(w.CommandWatcher, "_held_read", new=AsyncMock(return_value=ended)),
        patch.object(w.CommandWatcher, "check", new=AsyncMock(return_value=1)) as checked,
    ):
        await _hold(watcher, [a, b])

    # Renewed off the claim's lease, then claimed afresh for the check's
    # budget, as a pass claims; the rows are the check's from there.
    assert scheduled.await_args_list == [
        call([("bg-00000000000a", CLAIMED), ("bg-00000000000b", CLAIMED)], w.HOLD_LEASE_S),
        call([(r["command_id"], r["next_check_at"]) for r in held], w.CLAIM_LEASE_S),
    ]
    checked.assert_awaited_once_with(reclaimed)


@pytest.mark.asyncio
async def test_a_command_just_handed_off_is_held_under_a_short_lease_at_first():
    """Were its worker to die then, the others would have found it unclaimed
    but for the hand-off's own pass: it comes due for them soon."""
    now = datetime.now(UTC)
    young = _row("bg-00000000000a", next_check_at=CLAIMED, handed_off_at=now)
    older = {**young, "handed_off_at": now - timedelta(seconds=w.CHECK_INTERVAL_S + 1)}
    scheduled = AsyncMock(side_effect=[[older], []])
    read = AsyncMock(return_value={"bg-00000000000a": _state()})
    watcher = w.CommandWatcher()
    with (
        patch.object(w.cr_db, "schedule_next_check", new=scheduled),
        patch.object(w.cr_db, "thread_coverage", new=AsyncMock(return_value={})),
        _on_computer(),
        patch.object(w.CommandWatcher, "_held_read", new=read),
    ):
        await _hold(watcher, [young])

    assert [c.args[1] for c in scheduled.await_args_list] == [w.YOUNG_LEASE_S, w.HOLD_LEASE_S]
    assert [c.args[2] for c in read.await_args_list] == [w.YOUNG_HOLD_S]


@pytest.mark.asyncio
async def test_the_check_a_hold_runs_holds_the_commands_still_running_in_the_same_wait():
    """The check hands the running row back to the hold that called it, which
    renews it off the check's claim and waits on it alone."""
    a, b = _row("bg-00000000000a", next_check_at=CLAIMED), _row("bg-00000000000b", next_check_at=CLAIMED)
    held = [_leased(a, w.HOLD_LEASE_S), _leased(b, w.HOLD_LEASE_S)]
    reclaimed = [_leased(a, w.CLAIM_LEASE_S), _leased(b, w.CLAIM_LEASE_S)]
    ended = {"bg-00000000000a": _state(exit_code=0), "bg-00000000000b": _state()}
    renewals = []

    async def schedule(leases, in_s):
        renewals.append(([c for c, _ in leases], in_s))
        return [held, reclaimed, []][len(renewals) - 1]

    watcher = w.CommandWatcher()

    async def check(rows):
        watcher._hold(COMPUTER, w._Running([reclaimed[1]], None, {}))
        return 1

    with (
        patch.object(w.cr_db, "schedule_next_check", new=schedule),
        _on_computer(),
        patch.object(w.CommandWatcher, "_held_read", new=AsyncMock(return_value=ended)),
        patch.object(watcher, "check", new=check),
    ):
        await _hold(watcher, [a, b])

    assert renewals == [
        (["bg-00000000000a", "bg-00000000000b"], w.HOLD_LEASE_S),
        (["bg-00000000000a", "bg-00000000000b"], w.CLAIM_LEASE_S),
        (["bg-00000000000b"], w.HOLD_LEASE_S),
    ]


@pytest.mark.asyncio
async def test_a_row_that_joins_while_a_hold_claims_its_rows_goes_to_the_check_under_its_claim():
    """The joined row came under its pass's older claim, which could run out
    mid-check: it is claimed too before the check gets it."""
    a = _row("bg-00000000000a", next_check_at=CLAIMED)
    joined = _row("bg-00000000000b", next_check_at=CLAIMED)
    held = _leased(a, w.HOLD_LEASE_S)
    reclaimed, joined_reclaimed = _leased(a, w.CLAIM_LEASE_S), _leased(joined, w.CLAIM_LEASE_S)
    ended = {"bg-00000000000a": _state(exit_code=0)}
    watcher = w.CommandWatcher()
    calls = []

    async def schedule(leases, in_s):
        calls.append(([c for c, _ in leases], in_s))
        if in_s == w.CLAIM_LEASE_S and len(calls) == 2:
            watcher._hold(COMPUTER, w._Running([joined], None, {}))
            return [reclaimed]
        return [joined_reclaimed] if in_s == w.CLAIM_LEASE_S else [held]

    with (
        patch.object(w.cr_db, "schedule_next_check", new=schedule),
        _on_computer(),
        patch.object(w.CommandWatcher, "_held_read", new=AsyncMock(return_value=ended)),
        patch.object(w.CommandWatcher, "check", new=AsyncMock(return_value=1)) as checked,
    ):
        await _hold(watcher, [a])

    checked.assert_awaited_once_with([reclaimed, joined_reclaimed])
    assert calls == [
        (["bg-00000000000a"], w.HOLD_LEASE_S),
        (["bg-00000000000a"], w.CLAIM_LEASE_S),
        (["bg-00000000000b"], w.CLAIM_LEASE_S),
    ]


@pytest.mark.asyncio
async def test_a_hold_hands_its_rows_to_a_check_once_what_covers_their_thread_changes():
    """A turn on another computer moves the hour and the stamp a pass judged
    every interval: unchanged, the hold waits on; changed, its rows go to a
    full check."""
    a = _row("bg-00000000000a", next_check_at=CLAIMED)
    cover = settle.Coverage(last_end=NOW - timedelta(minutes=5))
    held, reclaimed = _leased(a, w.HOLD_LEASE_S), _leased(a, w.CLAIM_LEASE_S)
    scheduled = AsyncMock(side_effect=[[held], [held], [reclaimed]])
    found = AsyncMock(
        side_effect=[
            {THREAD: {"live": False, "last_end": cover.last_end}},
            {THREAD: {"live": True, "last_end": cover.last_end}},
        ]
    )
    watcher = w.CommandWatcher()
    with (
        patch.object(w.cr_db, "schedule_next_check", new=scheduled),
        patch.object(w.cr_db, "thread_coverage", new=found),
        _on_computer(),
        patch.object(
            w.CommandWatcher, "_held_read", new=AsyncMock(return_value={"bg-00000000000a": _state()})
        ),
        patch.object(w.CommandWatcher, "check", new=AsyncMock(return_value=0)) as checked,
    ):
        watcher._hold(COMPUTER, w._Running([a], None, {THREAD: cover}))
        await watcher._holds[COMPUTER].task

    assert found.await_args_list == [call([THREAD]), call([THREAD])]
    checked.assert_awaited_once_with([reclaimed])


@pytest.mark.asyncio
async def test_a_stopping_worker_bounds_handing_back_rows_it_cannot_reach():
    """A hold past the stop's grace is cancelled, and its hand-back, stuck on
    the database, gives up so the stop returns: the lease runs out instead."""
    a = _row("bg-00000000000a", next_check_at=CLAIMED)
    never = asyncio.Event()

    async def schedule(leases, in_s):
        if in_s == 0:
            await never.wait()
        return [_leased(a, w.HOLD_LEASE_S)]

    async def read(hold, computer, wait_s):
        await never.wait()

    watcher = w.CommandWatcher()
    watcher._task = asyncio.create_task(asyncio.sleep(0))
    with (
        patch.object(w, "_STOP_GRACE", 0.01),
        patch.object(w, "_RELEASE_S", 0.05),
        patch.object(w.cr_db, "schedule_next_check", new=schedule),
        _on_computer(),
        patch.object(watcher, "_held_read", new=read),
        patch.object(w.logger, "warning") as warned,
    ):
        watcher._hold(COMPUTER, w._Running([a], None, {}))
        hold = watcher._holds[COMPUTER].task
        await asyncio.sleep(0.01)
        await asyncio.wait_for(watcher.stop(), timeout=1)

    assert hold.done()
    assert "handing back 1 held commands" in warned.call_args.args[0]


@pytest.mark.asyncio
async def test_a_hold_is_checked_for_a_stamp_once_its_computer_gains_an_idle_stop():
    """Held while always-on, so reviewed at the plain review; always-on is
    turned off and the sweep would now stop it within minutes: the hold goes
    to a full check, which stamps, rather than waiting for its review."""
    a = _row("bg-00000000000a", next_check_at=CLAIMED)
    cover = settle.Coverage(last_end=datetime.now(UTC) - timedelta(minutes=5))
    held, reclaimed = _leased(a, w.HOLD_LEASE_S), _leased(a, w.CLAIM_LEASE_S)
    scheduled = AsyncMock(side_effect=[[held], [reclaimed]])
    manager = MagicMock()
    manager.idle_stop_window.return_value = IdleWindow(
        datetime.now(UTC) + timedelta(minutes=3), 300
    )
    watcher = w.CommandWatcher(interval=0)
    with (
        patch.object(w.cr_db, "schedule_next_check", new=scheduled),
        _on_computer(),
        patch(
            "src.server.services.workspace_manager.WorkspaceManager.current",
            return_value=manager,
        ),
        patch.object(
            w.CommandWatcher, "_held_read", new=AsyncMock(return_value={"bg-00000000000a": _state()})
        ),
        patch.object(w.CommandWatcher, "_coverage_moved", new=AsyncMock(return_value=False)),
        patch.object(w.CommandWatcher, "check", new=AsyncMock(return_value=0)) as checked,
    ):
        watcher._hold(COMPUTER, w._Running([a], None, {THREAD: cover}))
        await watcher._holds[COMPUTER].task

    manager.idle_stop_window.assert_called_once_with(RUNNING_COMPUTER)
    checked.assert_awaited_once_with([reclaimed])


@pytest.mark.asyncio
async def test_a_command_past_its_hour_goes_to_a_check_once_its_computer_gains_an_idle_stop():
    """Always-on spared it the hour; turned off, the hour binds again. A live
    thread beside it pushes the stamp far off, but the expired command's hour
    still sends the rows to the check that stops it."""
    now = datetime.now(UTC)
    expired = _row("bg-00000000000a", next_check_at=CLAIMED, handed_off_at=now - timedelta(hours=3))
    live = _row(
        "bg-00000000000b",
        next_check_at=CLAIMED,
        conversation_thread_id="44444444-4444-4444-4444-444444444444",
    )
    coverage = {
        THREAD: settle.Coverage(last_end=now - timedelta(hours=2)),
        "44444444-4444-4444-4444-444444444444": settle.Coverage(live=True),
    }
    held = [_leased(expired, w.HOLD_LEASE_S), _leased(live, w.HOLD_LEASE_S)]
    reclaimed = [_leased(expired, w.CLAIM_LEASE_S), _leased(live, w.CLAIM_LEASE_S)]
    scheduled = AsyncMock(side_effect=[held, reclaimed])
    manager = MagicMock()
    manager.idle_stop_window.return_value = IdleWindow(now + timedelta(minutes=50), TIMEOUT_S)
    watcher = w.CommandWatcher(interval=0)
    running = {"bg-00000000000a": _state(), "bg-00000000000b": _state()}
    with (
        patch.object(w.cr_db, "schedule_next_check", new=scheduled),
        _on_computer(),
        patch(
            "src.server.services.workspace_manager.WorkspaceManager.current",
            return_value=manager,
        ),
        patch.object(w.CommandWatcher, "_held_read", new=AsyncMock(return_value=running)),
        patch.object(w.CommandWatcher, "_coverage_moved", new=AsyncMock(return_value=False)),
        patch.object(w.CommandWatcher, "check", new=AsyncMock(return_value=0)) as checked,
    ):
        watcher._hold(COMPUTER, w._Running([expired, live], None, coverage))
        await watcher._holds[COMPUTER].task

    checked.assert_awaited_once_with(reclaimed)


@pytest.mark.asyncio
async def test_a_claim_that_outlasts_its_slack_hands_the_rows_back_unchecked():
    """The check's budget starts when the claim returns, so a claim slower
    than the lease's slack past that budget ends the hold instead."""
    a = _row("bg-00000000000a", next_check_at=CLAIMED)
    held = _leased(a, w.HOLD_LEASE_S)
    never, calls = asyncio.Event(), []

    async def schedule(leases, in_s):
        calls.append((leases, in_s))
        if in_s == w.CLAIM_LEASE_S:
            await never.wait()
        return [held] if len(calls) == 1 else []

    watcher = w.CommandWatcher()
    with (
        patch.object(w, "CLAIM_LEASE_S", 0.06),
        patch.object(w, "_CLAIM_BUDGET_S", 0.01),
        patch.object(w.cr_db, "schedule_next_check", new=schedule),
        _on_computer(),
        patch.object(
            w.CommandWatcher, "_held_read", new=AsyncMock(return_value={"bg-00000000000a": _state(exit_code=0)})
        ),
        patch.object(w.CommandWatcher, "check") as checked,
        patch.object(w.logger, "warning"),
    ):
        await asyncio.wait_for(_hold(watcher, [a]), timeout=1)

    checked.assert_not_called()
    assert calls[-1] == ([("bg-00000000000a", held["next_check_at"])], 0)


@pytest.mark.asyncio
async def test_a_check_cut_short_hands_back_the_rows_it_claimed():
    a = _row("bg-00000000000a", next_check_at=CLAIMED)
    held, reclaimed = _leased(a, w.HOLD_LEASE_S), _leased(a, w.CLAIM_LEASE_S)
    scheduled = AsyncMock(side_effect=[[held], [reclaimed], []])
    watcher = w.CommandWatcher()
    with (
        patch.object(w.cr_db, "schedule_next_check", new=scheduled),
        _on_computer(),
        patch.object(
            w.CommandWatcher, "_held_read", new=AsyncMock(return_value={"bg-00000000000a": _state(exit_code=0)})
        ),
        patch.object(w.CommandWatcher, "check", new=AsyncMock(side_effect=RuntimeError("cut"))),
        patch.object(w.logger, "warning"),
    ):
        await _hold(watcher, [a])

    assert scheduled.await_args_list[-1] == call([("bg-00000000000a", reclaimed["next_check_at"])], 0)


@pytest.mark.asyncio
async def test_a_hold_lets_go_of_a_row_a_stop_moved():
    """The renewal is fenced on the lease the hold holds the row under: a
    stop moved the row's next check, so it is the stop's, and the hold has
    nothing left."""
    a = _row("bg-00000000000a", next_check_at=CLAIMED)
    renewed = AsyncMock(return_value=[])
    watcher = w.CommandWatcher()
    with (
        patch.object(w.cr_db, "schedule_next_check", new=renewed),
        patch.object(w.CommandWatcher, "_held_read") as read,
    ):
        await _hold(watcher, [a])

    renewed.assert_awaited_once_with([("bg-00000000000a", CLAIMED)], w.HOLD_LEASE_S)
    read.assert_not_called()


@pytest.mark.asyncio
async def test_a_stopping_worker_hands_its_held_rows_back_due_now():
    a = _row("bg-00000000000a", next_check_at=CLAIMED)
    held = _leased(a, w.HOLD_LEASE_S)
    scheduled = AsyncMock(side_effect=[[held], []])
    watcher = w.CommandWatcher()

    async def cut(hold, computer, wait_s):
        watcher._stopping.set()
        return None

    with (
        patch.object(w.cr_db, "schedule_next_check", new=scheduled),
        _on_computer(),
        patch.object(watcher, "_held_read", new=cut),
        patch.object(w.logger, "warning") as warned,
    ):
        await _hold(watcher, [a])

    assert scheduled.await_args_list[-1] == call([("bg-00000000000a", held["next_check_at"])], 0)
    warned.assert_not_called()


@pytest.mark.asyncio
async def test_a_row_that_joins_during_a_renewal_is_renewed_too():
    """A pass hands a new command to a hold while it renews: the renewal
    answers only for the rows it asked about, so it then moves the new one,
    fenced on its pass's claim."""
    a = _row("bg-00000000000a", next_check_at=CLAIMED)
    joined = _row("bg-00000000000b", next_check_at=CLAIMED)
    watcher = w.CommandWatcher()
    seen = []

    async def renew(leases, in_s):
        seen.append(sorted(leases))
        if len(seen) == 1:
            watcher._hold(COMPUTER, w._Running([joined], None, {}))
            return [a]
        return [joined] if len(seen) == 2 else []

    async def read(hold, computer, wait_s):
        return None

    with (
        patch.object(w.cr_db, "schedule_next_check", new=renew),
        _on_computer(),
        patch.object(watcher, "_held_read", new=read),
    ):
        await _hold(watcher, [a])

    assert seen == [
        [("bg-00000000000a", CLAIMED)],
        [("bg-00000000000b", CLAIMED)],
        [("bg-00000000000a", CLAIMED), ("bg-00000000000b", CLAIMED)],
    ]


@pytest.mark.asyncio
async def test_a_worker_holds_no_more_computers_than_its_cap():
    """Past the cap a new computer's rows are read each pass; one held here
    already still takes its new rows."""
    rows = [_row(f"bg-00000000000{i}", computer_id=f"c{i}", next_check_at=CLAIMED) for i in range(3)]
    watcher = w.CommandWatcher()
    watcher._holds = {"c0": w._Hold("c0")}
    watcher._holds["c0"].task = MagicMock(done=lambda: False)
    scheduled = AsyncMock(return_value=[])

    async def check_computer(self, computer_id, group, coverage, now, holdable):
        holdable[computer_id] = w._Running(group, None, {})
        return 0

    with (
        patch.object(w, "MAX_HOLDS", 2),
        patch.object(w.CommandWatcher, "_check_computer", check_computer),
        patch.object(w.cr_db, "thread_coverage", new=AsyncMock(return_value={})),
        patch.object(w.cr_db, "schedule_next_check", new=scheduled),
        patch.object(w.CommandWatcher, "_hold") as hold,
    ):
        await watcher.check(rows)

    assert [c.args[0] for c in hold.call_args_list] == ["c0", "c1"]
    scheduled.assert_awaited_once_with([("bg-000000000002", CLAIMED)], w.CHECK_INTERVAL_S)


@pytest.mark.asyncio
async def test_a_renewal_stuck_on_the_database_ends_the_hold_inside_its_lease():
    a = _row("bg-00000000000a", next_check_at=CLAIMED)
    never = asyncio.Event()

    async def schedule(leases, in_s):
        if in_s == w.HOLD_LEASE_S:
            await never.wait()
        return []

    watcher = w.CommandWatcher()
    with (
        patch.object(w, "HOLD_LEASE_S", 0.05),
        patch.object(w.cr_db, "schedule_next_check", new=schedule),
        patch.object(w.CommandWatcher, "_held_read") as read,
        patch.object(w.logger, "warning") as warned,
    ):
        await asyncio.wait_for(_hold(watcher, [a]), timeout=1)

    read.assert_not_called()
    assert "TimeoutError" in warned.call_args_list[0].args[0]


@pytest.mark.asyncio
async def test_a_hand_back_after_a_failed_renewal_is_fenced_on_the_lease_it_wrote():
    """A's renewal lands, B joins, and B's write fails: A goes back under
    A's new lease, which the database holds, not the one it replaced."""
    a = _row("bg-00000000000a", next_check_at=CLAIMED)
    joined = _row("bg-00000000000b", next_check_at=CLAIMED)
    renewed = _leased(a, w.HOLD_LEASE_S)
    watcher = w.CommandWatcher()
    calls = []

    async def schedule(leases, in_s):
        calls.append((sorted(leases), in_s))
        if len(calls) == 1:
            watcher._hold(COMPUTER, w._Running([joined], None, {}))
            return [renewed]
        if len(calls) == 2:
            raise RuntimeError("connection lost")
        return []

    with (
        patch.object(w.cr_db, "schedule_next_check", new=schedule),
        patch.object(w.logger, "warning"),
    ):
        await _hold(watcher, [a])

    assert calls[-1] == (
        [("bg-00000000000a", renewed["next_check_at"]), ("bg-00000000000b", CLAIMED)],
        0,
    )


@pytest.mark.asyncio
async def test_a_stop_waits_for_a_hold_handing_back_after_it_left_the_table():
    """A hold that failed is out of the computer's slot while it hands its
    rows back; the stop still waits for that write."""
    a = _row("bg-00000000000a", next_check_at=CLAIMED)
    gate, handed = asyncio.Event(), []

    async def schedule(leases, in_s):
        if in_s == 0:
            await gate.wait()
            handed.append(leases)
            return []
        return [_leased(a, w.HOLD_LEASE_S)]

    async def read(hold, computer, wait_s):
        raise RuntimeError("read failed")

    watcher = w.CommandWatcher()
    watcher._task = asyncio.create_task(asyncio.sleep(0))
    with (
        patch.object(w.cr_db, "schedule_next_check", new=schedule),
        _on_computer(),
        patch.object(watcher, "_held_read", new=read),
        patch.object(w.logger, "warning"),
    ):
        watcher._hold(COMPUTER, w._Running([a], None, {}))
        await asyncio.sleep(0.01)
        assert COMPUTER not in watcher._holds and watcher._hold_tasks
        stopping = asyncio.create_task(watcher.stop())
        await asyncio.sleep(0.01)
        assert not stopping.done()
        gate.set()
        await asyncio.wait_for(stopping, timeout=1)

    assert len(handed) == 1 and not watcher._hold_tasks
