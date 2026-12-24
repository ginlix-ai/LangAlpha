"""A tunneled machine's status follows its tunnel: how a pass moves the rows
it read. Which rows it reads, and what the write rechecks, are held against
real Postgres in ``tests/integration/test_ssh_tunnel_status_db.py``."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from src.server.contracts.refusals import Refusal
from src.server.database import ssh_tunnels as db
from src.server.services import ssh_tunnel_status as status
from src.server.services.computer_usage.causes import current_cause


def _free_lock(held: frozenset[str] = frozenset()):
    @asynccontextmanager
    async def lock(key):
        yield key not in held

    return lock


def _starter(made):
    """A manager whose start a pass makes is recorded as a write to
    ``starting``, with the cause it ran under."""

    async def start(computer_id, *, on_start_claimed, claim_guard):
        made.append((computer_id, "starting", current_cause().name))
        on_start_claimed()

    manager = MagicMock()
    manager.start_computer = AsyncMock(side_effect=start)
    return manager


@pytest.fixture
def writes():
    """The status writes a pass makes, by computer, with the cause each ran under."""
    made: list[tuple[str, str, str]] = []

    async def write(computer_id, target, *, expected, guard=None, start_failure=None):
        made.append((computer_id, target, current_cause().name))
        if computer_id == "c-2":
            raise RuntimeError("database blip")
        if computer_id == "c-3":
            return None  # a claim moved it first
        return {"computer_id": computer_id, "status": target}

    with (
        patch(
            "src.server.services.own_machine_status.update_computer_status",
            AsyncMock(side_effect=write),
        ),
        patch.object(status, "try_session_lock", _free_lock()),
        patch.object(status, "refuse_machine_use", AsyncMock(return_value=None)),
        patch(
            "src.server.services.computer_manager.ComputerManager.get_instance",
            return_value=_starter(made),
        ),
    ):
        yield made


def _rows(*specs):
    return [
        {"computer_id": cid, "user_id": "u", "kind": "ssh", "status": seen, "target": target}
        for cid, seen, target in specs
    ]


@pytest.mark.asyncio
async def test_a_pass_moves_each_row_and_counts_only_what_landed(writes):
    rows = _rows(
        ("c-1", "stopped", db.START),
        ("c-2", "running", "stopped"),
        ("c-3", "error", "stopped"),
        ("c-5", "running", "stopped"),
    )
    with patch.object(db, "tunneled_computers_out_of_step", AsyncMock(return_value=rows)):
        assert await status.reconcile_once() == 2

    assert writes == [
        ("c-1", "starting", "connection"),
        ("c-2", "stopped", "connection"),
        ("c-3", "stopped", "connection"),
        ("c-5", "stopped", "connection"),
    ]


@pytest.mark.asyncio
async def test_a_row_whose_decision_lock_is_held_is_left_to_the_next_pass(writes):
    """A repair holds the lock while it stops the machine to change it."""
    rows = _rows(("c-1", "stopped", db.START), ("c-4", "running", "stopped"))
    from src.server.database.computer import computer_advisory_key

    with (
        patch.object(db, "tunneled_computers_out_of_step", AsyncMock(return_value=rows)),
        patch.object(
            status, "try_session_lock", _free_lock(frozenset({computer_advisory_key("c-1")}))
        ),
    ):
        assert await status.reconcile_once() == 1

    assert [w[0] for w in writes] == ["c-4"]


@pytest.mark.asyncio
async def test_a_machine_its_owner_may_not_use_is_held_stopped(writes):
    """A suspended account's machine, or one the own-machines policy forbids,
    is kept stopped with the refusal on its row, which later passes skip;
    going down is never asked about."""
    rows = [
        {"computer_id": "c-1", "user_id": "suspended", "kind": "ssh", "status": "stopped", "target": db.START},
        {"computer_id": "c-4", "user_id": "suspended", "kind": "ssh", "status": "running", "target": "stopped"},
    ]
    refusal = Refusal(status_code=403, detail={"message": "Your own machines cannot be used."})
    hold = AsyncMock(return_value=True)
    with (
        patch.object(db, "tunneled_computers_out_of_step", AsyncMock(return_value=rows)),
        patch.object(status, "refuse_machine_use", AsyncMock(side_effect=refusal)),
        patch("src.server.services.own_machine_status.hold_stopped_computer_failure", hold),
    ):
        assert await status.reconcile_once() == 1

    assert [w[0] for w in writes] == ["c-4"]
    computer_id, failure = hold.await_args.args
    assert computer_id == "c-1"
    assert failure == {
        "code": "use_refused",
        "message": "Your own machines cannot be used.",
        "owner": None,
    }


@pytest.mark.asyncio
async def test_a_use_that_cannot_be_known_leaves_it_stopped_unheld(writes):
    """An outage of the check is not a refusal: nothing is kept, and the next
    pass asks again."""
    rows = _rows(("c-1", "stopped", db.START))
    hold = AsyncMock()
    with (
        patch.object(db, "tunneled_computers_out_of_step", AsyncMock(return_value=rows)),
        patch.object(
            status,
            "refuse_machine_use",
            AsyncMock(side_effect=HTTPException(503, {"type": "service_unavailable"})),
        ),
        patch("src.server.services.own_machine_status.hold_stopped_computer_failure", hold),
    ):
        assert await status.reconcile_once() == 0

    assert writes == []
    hold.assert_not_awaited()


class _Lock:
    """The decision lock, recording whether it is held."""

    def __init__(self):
        self.held = False

    @asynccontextmanager
    async def __call__(self, key):
        self.held = True
        try:
            yield True
        finally:
            self.held = False


def _manager(start):
    manager = MagicMock()
    manager.start_computer = AsyncMock(side_effect=start)
    return manager


async def _start_ended():
    """Waits for the tracked start of c-1 to end, which lets the lock go."""
    from src.server.services import background_starts

    task = background_starts._start_tasks.get("computer:c-1")
    if task is not None:
        await asyncio.wait_for(task, 5)


@asynccontextmanager
async def _one_start(manager, lock):
    rows = _rows(("c-1", "stopped", db.START))
    with (
        patch.object(db, "tunneled_computers_out_of_step", AsyncMock(return_value=rows)),
        patch.object(status, "try_session_lock", lock),
        patch.object(status, "refuse_machine_use", AsyncMock(return_value=None)),
        patch(
            "src.server.services.computer_manager.ComputerManager.get_instance",
            return_value=manager,
        ),
    ):
        yield


@pytest.mark.asyncio
async def test_a_machine_whose_tunnel_is_back_is_started_under_its_guard():
    """A status write would leave it on tokens a stop or a failed start
    revoked; a start mints them again, claiming the row only while it still
    calls for one."""
    lock = _Lock()
    seen = []

    async def start(computer_id, *, on_start_claimed, claim_guard):
        seen.append((lock.held, claim_guard))
        on_start_claimed()

    manager = _manager(start)
    async with _one_start(manager, lock):
        assert await status.reconcile_once() == 1
        await _start_ended()

    [(held, guard)] = seen
    assert held
    assert repr(guard) == repr(db.tunnel_moves(db.START, status.RETRIED_WHILE_CONNECTED))
    assert not lock.held


@pytest.mark.asyncio
async def test_the_lock_is_held_until_the_claim_however_long_it_takes():
    """A repair must not decide on the machine while a start it cannot see
    may still claim it; the pass itself moves on."""
    lock = _Lock()
    claim = asyncio.Event()
    held_at_claim = []

    async def start(computer_id, *, on_start_claimed, claim_guard):
        await claim.wait()
        held_at_claim.append(lock.held)
        on_start_claimed()

    manager = _manager(start)
    async with _one_start(manager, lock):
        with patch.object(status, "_CLAIM_WAIT_S", 0.01):
            assert await status.reconcile_once() == 1
        assert lock.held
        claim.set()
        await _start_ended()

    assert held_at_claim == [True]
    assert not lock.held


@pytest.mark.asyncio
async def test_a_start_cancelled_before_its_claim_never_claims():
    """As a shutdown cancels it: the start is cancelled with it, so nothing
    claims the row once the lock is gone."""
    from src.server.services import background_starts

    lock = _Lock()
    entered = asyncio.Event()
    finished = []

    async def start(computer_id, *, on_start_claimed, claim_guard):
        entered.set()
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            finished.append("cancelled")
            raise
        on_start_claimed()

    manager = _manager(start)
    async with _one_start(manager, lock):
        with patch.object(status, "_CLAIM_WAIT_S", 0.01):
            await status.reconcile_once()
        await entered.wait()
        await background_starts.drain_start_tasks()

    assert finished == ["cancelled"]
    assert not lock.held


@pytest.mark.asyncio
async def test_a_start_cancelled_as_it_claims_is_cancelled_with_its_task():
    """The shutdown's cancel lands after the claim and before the pass's
    wait returns: the drain awaits only the tracked task, so the start must
    end with it rather than run on against a manager being shut down."""
    from src.server.services import background_starts

    lock = _Lock()
    finished = []

    async def start(computer_id, *, on_start_claimed, claim_guard):
        on_start_claimed()
        background_starts._start_tasks["computer:c-1"].cancel()
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            finished.append("cancelled")
            raise

    manager = _manager(start)
    async with _one_start(manager, lock):
        with patch.object(status, "_CLAIM_WAIT_S", 0.01):
            await status.reconcile_once()
        await background_starts.drain_start_tasks()

    assert finished == ["cancelled"]
    assert not lock.held


@pytest.mark.asyncio
async def test_a_start_whose_claim_is_refused_moves_nothing(writes):
    """The row no longer calls for a start (a failure written since, or a
    start another worker owns): the start makes nothing and says so."""
    rows = _rows(("c-1", "stopped", db.START))

    async def refused(computer_id, *, on_start_claimed, claim_guard):
        return None

    with (
        patch.object(db, "tunneled_computers_out_of_step", AsyncMock(return_value=rows)),
        patch(
            "src.server.services.computer_manager.ComputerManager.get_instance",
            return_value=_manager(refused),
        ),
    ):
        assert await status.reconcile_once() == 0


@pytest.mark.asyncio
async def test_a_start_already_under_way_here_is_left_to_finish(writes):
    from src.server.services.background_starts import schedule_start

    rows = _rows(("c-1", "stopped", db.START))
    release = asyncio.Event()
    schedule_start("computer:c-1", release.wait)
    try:
        with patch.object(db, "tunneled_computers_out_of_step", AsyncMock(return_value=rows)):
            assert await status.reconcile_once() == 0
    finally:
        release.set()
        await asyncio.sleep(0)

    assert writes == []


@pytest.mark.parametrize("target", ["running", "starting"])
def test_a_tunnel_moves_a_computer_only_to_a_start_or_stopped(target):
    with pytest.raises(ValueError):
        db.tunnel_moves(target, ())


def test_the_loop_runs_only_where_tunnels_are_on():
    reconciler = status.TunnelStatusReconciler()
    with patch.object(status, "tunnels_enabled", return_value=False):
        reconciler.start()
    assert reconciler._loop_task is None


@pytest.mark.asyncio
async def test_a_pass_tells_each_owner_of_a_crash_the_gateway_left_untold():
    """A crash moves no status, so the pass tells the owners the gateway's
    stamps name, each once, and nobody when none waits."""
    publish = AsyncMock()
    with (
        patch.object(status.health_db, "take_untold_health", AsyncMock(return_value=["u-1", "u-2"])),
        patch.object(status, "publish_user_event", publish),
    ):
        assert await status.tell_untold_health() == 2
    assert [c.args for c in publish.await_args_list] == [
        ("u-1", {"type": "computer_health"}),
        ("u-2", {"type": "computer_health"}),
    ]

    publish.reset_mock()
    with (
        patch.object(status.health_db, "take_untold_health", AsyncMock(return_value=[])),
        patch.object(status, "publish_user_event", publish),
    ):
        assert await status.tell_untold_health() == 0
    publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_failed_reconcile_still_tells_the_owners_of_a_crash():
    """Each step of a pass runs on its own: a reconcile that raises leaves
    the crash notices to be told, and a notice that raises the next pass's
    reconcile untouched."""
    told = asyncio.Event()

    async def tell():
        told.set()
        return 1

    reconciler = status.TunnelStatusReconciler(interval=0.01)
    with (
        patch.object(status, "throttle", AsyncMock(return_value=True)),
        patch.object(status, "reconcile_once", AsyncMock(side_effect=RuntimeError("db"))),
        patch.object(status, "tell_untold_health", AsyncMock(side_effect=tell)),
    ):
        task = asyncio.create_task(reconciler._loop())
        try:
            await asyncio.wait_for(told.wait(), timeout=2)
        finally:
            reconciler._stop_event.set()
            await asyncio.wait_for(task, timeout=2)
