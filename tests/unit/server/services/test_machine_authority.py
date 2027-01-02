"""The machine is the authority for the two identity transitions and for stop.

``computers.provider_ref`` is where a provisioned sandbox is published and
``computers.status`` is where a start is claimed, so the manager's bind and
claim have to enter through the computer and let the project's own columns ride
along as the shadow the same statement writes. What these lock is the choice of
statement, because both shapes return a workspace row and a call routed at the
project would look correct until two projects on one machine start racing: a
workspace-keyed CAS would let each of them provision its own sandbox for the
same computer, and a workspace-keyed claim would let a sibling restart a
machine that is already coming up.

Stop is the same argument from the other side. It is asked of one project but
takes the sandbox away from every project on the machine, so the activity gate
it consults has to be the machine's.
"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, MagicMock, patch

import pytest

from harness.config.core import FilesystemConfig
from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from harness.core.sandbox.runtime import RuntimeState, SandboxTransientError
from src.server.services.computer_manager import ComputerBinding, ComputerManager
from src.server.services.workspace_manager import WorkspaceManager
from tests.computer_manager_patch import cm_patch

COMPUTER_ID = "11111111-1111-4111-8111-111111111111"

_LIFECYCLE = "src.server.services.computer_manager._lifecycle"
_MACHINES = "src.server.services.computer_manager._machines"
_PROVISIONING = "src.server.services.computer_manager._provisioning"
_MACHINE_BACKUP = "src.server.services.computer_manager._machine_backup"


def _make_config():
    config = MagicMock()
    config.sandbox = SimpleNamespace(provider="daytona")
    config.filesystem = SimpleNamespace(working_directory="/home/workspace")
    config.to_core_config.return_value = SimpleNamespace(
        sandbox=SimpleNamespace(
            provider="daytona",
            daytona=SimpleNamespace(api_key="test-key"),
            platform_secrets={},
        ),
        filesystem=FilesystemConfig(working_directory="/home/workspace"),
    )
    return config


def _workspace(workspace_id, *, computer_id=COMPUTER_ID, status="running"):
    return {
        "workspace_id": workspace_id,
        "user_id": "user-1",
        "computer_id": computer_id,
        "sandbox_id": "sandbox-abc",
        "status": status,
    }


def _computer(*, shadowed, status="running", provider_ref="sandbox-abc"):
    return {
        "computer_id": COMPUTER_ID,
        "kind": "daytona",
        "status": status,
        "provider_ref": provider_ref,
        "shadowed_workspace_ids": shadowed,
    }


def _binding(workspace_id="", *, provider_ref="sandbox-abc"):
    return ComputerBinding(
        workspace_id=workspace_id,
        computer_id=COMPUTER_ID,
        kind="daytona",
        root_dir="/home/workspace",
        provider_ref=provider_ref,
    )


class _Base:
    def setup_method(self):
        ComputerManager.reset_instance()

    def teardown_method(self):
        ComputerManager.reset_instance()

    def _manager(self):
        return WorkspaceManager.get_instance(config=_make_config())


def _patch_statements(*, computer_row, workspace_row):
    """Patch both identity statements and the project read-back they share."""
    return (
        cm_patch(
            "try_bind_computer_provider_ref",
            AsyncMock(return_value=computer_row),
        ),
        cm_patch(
            "try_claim_computer_for_start",
            AsyncMock(return_value=computer_row),
        ),
        cm_patch(
            "db_get_workspace",
            AsyncMock(return_value=workspace_row),
        ),
    )


class TestBindingThroughTheMachine(_Base):
    @pytest.mark.asyncio
    async def test_a_project_on_a_computer_binds_the_computer(self):
        manager = self._manager()
        ws_id = str(uuid.uuid4())
        row = _workspace(ws_id)
        bind, _claim, read = _patch_statements(
            computer_row=_computer(shadowed=[ws_id]), workspace_row=row
        )
        with bind as machine_bind, read:
            bound = await manager._bind_machine_identity(
                replace(_binding(ws_id), start_claim="claim-1"),
                sandbox_id="sandbox-abc",
                expected_previous_sandbox_id=None,
                platform_secret_version=4,
            )

        machine_bind.assert_awaited_once_with(
            COMPUTER_ID,
            provider_ref="sandbox-abc",
            expected_previous_provider_ref=None,
            platform_secret_version=4,
            expected_host_unavailable_since=None,
            built_tier=None,
            start_claim="claim-1",
            expected_running=False,
        )
        assert bound is row

    @pytest.mark.asyncio
    async def test_a_lost_machine_race_publishes_nothing(self):
        """The caller unwinds the sandbox it built, so a read-back here would
        hand it a row that still names the winner's sandbox."""
        manager = self._manager()
        ws_id = str(uuid.uuid4())
        bind, _claim, read = _patch_statements(
            computer_row=None, workspace_row=_workspace(ws_id)
        )
        with bind, read as read_back:
            bound = await manager._bind_machine_identity(
                _binding(ws_id),
                sandbox_id="sandbox-abc",
                expected_previous_sandbox_id=None,
                platform_secret_version=0,
            )

        assert bound is None
        read_back.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_project_the_shadow_missed_is_logged_not_raised(self, caplog):
        """The machine's row is the authority and the project reconciles on its
        next write, so a drifted shadow must not fail the provision."""
        manager = self._manager()
        ws_id = str(uuid.uuid4())
        bind, _claim, read = _patch_statements(
            computer_row=_computer(shadowed=[str(uuid.uuid4())]),
            workspace_row=_workspace(ws_id),
        )
        with bind, read, caplog.at_level("WARNING"):
            bound = await manager._bind_machine_identity(
                _binding(ws_id),
                sandbox_id="sandbox-abc",
                expected_previous_sandbox_id=None,
                platform_secret_version=0,
            )

        assert bound is not None
        assert "unshadowed" in caplog.text


class TestClaimingTheStart(_Base):
    # A machine backfilled at 'creating' is startable, and a caller that saw it
    # there must not CAS from 'stopped' and lose every time.
    @pytest.mark.asyncio
    @pytest.mark.parametrize("from_status", ["stopped", "creating"])
    async def test_a_project_on_a_computer_claims_the_computer(self, from_status):
        manager = self._manager()
        ws_id = str(uuid.uuid4())
        row = _workspace(ws_id, status="starting")
        _bind, claim, read = _patch_statements(
            computer_row={
                **_computer(shadowed=[ws_id], status="starting"),
                "start_claim_id": "claim-1",
            },
            workspace_row=row,
        )
        with claim as machine_claim, read:
            claimed_binding, claimed = await manager._claim_machine_for_start(
                _binding(ws_id), from_status=from_status
            )

        machine_claim.assert_awaited_once_with(COMPUTER_ID, from_status=from_status, guard=None)
        assert claimed is row
        # The binding carries the claim the machine's row was given.
        assert claimed_binding.start_claim == "claim-1"

    @pytest.mark.asyncio
    async def test_a_lost_claim_reads_nothing_back(self):
        """A loser that read the row back would see the winner's 'starting' and
        could not tell it from its own."""
        manager = self._manager()
        ws_id = str(uuid.uuid4())
        _bind, claim, read = _patch_statements(
            computer_row=None, workspace_row=_workspace(ws_id)
        )
        with claim, read as read_back:
            claimed = await manager._claim_machine_for_start(
                _binding(ws_id), from_status="stopped"
            )

        assert claimed is None
        read_back.assert_not_awaited()


    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "failure", [asyncio.CancelledError, RuntimeError], ids=["cancelled", "error"]
    )
    async def test_a_read_back_that_fails_releases_the_claim(self, failure):
        """Nothing else can release the claim until this hands it back, so an
        exit here would hold the row in 'starting' until the reaper."""
        manager = self._manager()
        manager._release_start = AsyncMock()
        ws_id = str(uuid.uuid4())
        _bind, claim, _read = _patch_statements(
            computer_row={
                **_computer(shadowed=[ws_id], status="starting"),
                "start_claim_id": "claim-1",
            },
            workspace_row=None,
        )
        with claim, cm_patch("db_get_workspace", AsyncMock(side_effect=failure())):
            with pytest.raises(failure):
                await manager._claim_machine_for_start(
                    _binding(ws_id), from_status="stopped"
                )

        manager._release_start.assert_awaited_once()
        assert manager._release_start.await_args.args == (COMPUTER_ID, "claim-1")

    @pytest.mark.asyncio
    async def test_a_claim_with_no_project_left_is_released(self):
        manager = self._manager()
        manager._release_start = AsyncMock()
        ws_id = str(uuid.uuid4())
        _bind, claim, read = _patch_statements(
            computer_row={
                **_computer(shadowed=[ws_id], status="starting"),
                "start_claim_id": "claim-1",
            },
            workspace_row=None,
        )
        with claim, read:
            claimed = await manager._claim_machine_for_start(
                _binding(ws_id), from_status="stopped"
            )

        assert claimed is None
        manager._release_start.assert_awaited_once_with(COMPUTER_ID, "claim-1")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("read", ["gone", "error"])
    async def test_a_cancel_during_the_release_lands_it_and_stays_a_cancel(
        self, read
    ):
        """The release keeps running under the shield, and the caller's cancel
        reaches it as a cancel, never as the read's error."""
        manager = self._manager()
        started, gate = asyncio.Event(), asyncio.Event()
        landed: list[tuple] = []

        async def release(*args, **_kwargs):
            started.set()
            await gate.wait()
            landed.append(args)

        manager._release_start = release
        ws_id = str(uuid.uuid4())
        _bind, claim, read_back = _patch_statements(
            computer_row={
                **_computer(shadowed=[ws_id], status="starting"),
                "start_claim_id": "claim-1",
            },
            workspace_row=None,
        )
        if read == "error":
            read_back = cm_patch(
                "db_get_workspace", AsyncMock(side_effect=RuntimeError("read"))
            )
        with claim, read_back:
            task = asyncio.create_task(
                manager._claim_machine_for_start(_binding(ws_id), from_status="stopped")
            )
            checkpoint = asyncio.create_task(started.wait())
            try:
                done, _ = await asyncio.wait(
                    {task, checkpoint}, timeout=1, return_when=asyncio.FIRST_COMPLETED
                )
                if checkpoint not in done:
                    # The claim ended without its release; show how.
                    assert task in done, "neither the release nor the claim finished"
                    pytest.fail(f"returned without releasing: {task.result()!r}")
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            finally:
                gate.set()
                checkpoint.cancel()
                task.cancel()
                await asyncio.gather(task, checkpoint, return_exceptions=True)
        for _ in range(5):
            await asyncio.sleep(0)

        assert landed == [(COMPUTER_ID, "claim-1")]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("read", ["gone", "error"])
    async def test_a_release_stuck_on_a_row_lock_is_waited_on_only_so_long(
        self, read
    ):
        """The caller holds the machine lock, so a release stuck behind a row
        lock must not hold it past the bound; the release still lands."""
        manager = self._manager()
        gate, released = asyncio.Event(), asyncio.Event()
        landed: list[tuple] = []

        async def release(*args, **_kwargs):
            await gate.wait()
            landed.append(args)
            released.set()

        manager._release_start = release
        ws_id = str(uuid.uuid4())
        _bind, claim, read_back = _patch_statements(
            computer_row={
                **_computer(shadowed=[ws_id], status="starting"),
                "start_claim_id": "claim-1",
            },
            workspace_row=None,
        )
        if read == "error":
            read_back = cm_patch(
                "db_get_workspace", AsyncMock(side_effect=RuntimeError("read"))
            )
        with claim, read_back, patch(f"{_MACHINES}._CLAIM_SETTLE_S", 0.05):
            task = asyncio.create_task(
                manager._claim_machine_for_start(_binding(ws_id), from_status="stopped")
            )
            try:
                done, _ = await asyncio.wait({task}, timeout=1)
                assert task in done
                if read == "error":
                    with pytest.raises(RuntimeError, match="read"):
                        task.result()
                else:
                    assert task.result() is None
            finally:
                # Whatever failed above, the shielded release must not stay
                # parked on the gate past the test.
                gate.set()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            await asyncio.wait_for(released.wait(), timeout=1)

        assert landed == [(COMPUTER_ID, "claim-1")]


class TestSettleClaim:
    @pytest.mark.asyncio
    async def test_a_write_that_lands_as_the_bound_expires_returns_its_result(self):
        """With no time to wait, the write still lands before the caller
        resumes; the caller gets its result, never a TimeoutError that would
        replace the error it is about to re-raise."""
        from src.server.services.computer_manager._machines import settle_claim

        async def write():
            return "released"

        assert await settle_claim(write(), what="release", timeout=0) == "released"

    @pytest.mark.asyncio
    async def test_a_write_still_pending_at_the_bound_gives_none_and_lands_later(self):
        from src.server.services.computer_manager._machines import settle_claim

        gate, landed = asyncio.Event(), asyncio.Event()

        async def write():
            await gate.wait()
            landed.set()
            return "released"

        try:
            assert await settle_claim(write(), what="release", timeout=0.01) is None
        finally:
            gate.set()
        await asyncio.wait_for(landed.wait(), timeout=1)


class TestStoppingAMachineWithWorkOnIt(_Base):
    """Stop is refused while any project on the machine still has work.

    Verified end to end against a live stack as well: with a real in_progress
    run on a sibling-free computer the route answers 400 and the same POST
    succeeds once the run is finalized.
    """

    @staticmethod
    def _executor(*, busy_machine=False):
        executor = MagicMock()
        executor.has_active_tasks_for_computer = AsyncMock(return_value=busy_machine)
        return patch(
            f"{_LIFECYCLE}.LocalRunExecutor.get_instance",
            MagicMock(return_value=executor),
        ), executor

    @pytest.mark.asyncio
    async def test_a_busy_machine_refuses_before_the_stopping_write(self):
        manager = self._manager()
        ws_id = str(uuid.uuid4())
        gate, executor = self._executor(busy_machine=True)
        status = AsyncMock()
        with (
            patch(
                f"{_LIFECYCLE}.get_computer",
                AsyncMock(return_value=_computer(shadowed=[ws_id])),
            ),
            patch(f"{_MACHINES}.update_computer_status", status),
            gate,
        ):
            with pytest.raises(RuntimeError, match="still has work running"):
                await manager._stop_machine(COMPUTER_ID, workspace_id=ws_id)

        executor.has_active_tasks_for_computer.assert_awaited_once_with(
            COMPUTER_ID, workspace_id=ws_id
        )
        # Nothing was written, so a refused stop leaves the machine running
        # rather than parked in 'stopping' with a live sandbox under it.
        status.assert_not_awaited()


class TestStopEntersThroughTheMachine(_Base):
    """Which row is allowed to refuse a stop, and which write performs it.

    Asking one project to stop takes the sandbox away from every project on the
    machine, so the machine's own status is the precondition and the transition
    is a compare-and-set on it. Reading the project's shadow here is what let a
    single lagging row wedge the idle sweep for good.
    """

    @pytest.mark.asyncio
    async def test_a_lagging_project_row_cannot_refuse(self):
        ws_id = str(uuid.uuid4())
        manager = self._manager()
        manager.backup_project_files = AsyncMock()
        manager._detached_sandbox_teardown = AsyncMock()
        manager._machine_has_active_tasks = AsyncMock(return_value=False)
        status = AsyncMock(return_value=_computer(shadowed=[ws_id], status="stopping"))
        with (
            cm_patch(
                "db_get_workspace",
                AsyncMock(return_value=_workspace(ws_id, status="stopped")),
            ),
            patch(
                f"{_MACHINE_BACKUP}.get_live_workspace_ids_for_computer",
                AsyncMock(return_value=[ws_id]),
            ),
            patch(
                f"{_LIFECYCLE}.get_computer",
                AsyncMock(return_value=_computer(shadowed=[ws_id])),
            ),
            patch(
                f"{_MACHINES}.get_computer",
                AsyncMock(return_value=_computer(shadowed=[ws_id])),
            ),
            patch(f"{_MACHINES}.update_computer_status", status),
        ):
            await manager._stop_machine(COMPUTER_ID, workspace_id=ws_id)

        assert [c.args for c in status.await_args_list] == [
            (COMPUTER_ID, "stopping"),
            (COMPUTER_ID, "stopping"),
            (COMPUTER_ID, "stopped"),
        ]
        assert [c.kwargs.get("expected") for c in status.await_args_list] == [
            "running",
            "stopping",
            "stopping",
        ]

    @pytest.mark.asyncio
    async def test_a_machine_someone_else_is_already_stopping_is_left_alone(self):
        """Losing the claim is another worker doing the work, not a failure to
        report: raising here is what made the sweep log every cycle.

        The machine is read twice, once to gate the stop and once inside the
        claim, so a peer moving it out of 'running' between them is the shape a
        lost claim actually arrives in."""
        ws_id = str(uuid.uuid4())
        manager = self._manager()
        manager.backup_project_files = AsyncMock()
        manager._detached_sandbox_teardown = AsyncMock()
        manager._machine_has_active_tasks = AsyncMock(return_value=False)
        status = AsyncMock()
        with (
            cm_patch(
                "db_get_workspace",
                AsyncMock(return_value=_workspace(ws_id)),
            ),
            patch(
                f"{_LIFECYCLE}.get_computer",
                AsyncMock(return_value=_computer(shadowed=[ws_id])),
            ),
            patch(
                f"{_MACHINES}.get_computer",
                AsyncMock(return_value=_computer(shadowed=[ws_id], status="stopping")),
            ),
            patch(f"{_MACHINES}.update_computer_status", status),
        ):
            row = await manager._stop_machine(COMPUTER_ID, workspace_id=ws_id)

        assert row["workspace_id"] == ws_id
        status.assert_not_awaited()
        manager._detached_sandbox_teardown.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_the_idle_sweeps_stop_loses_to_a_machine_used_since_its_read(self):
        """The sweep judged the machine idle from its read of the row. Opening
        it since stamps the row, which moves updated_at, so the claim loses and
        the sandbox is left for the next sweep to judge again."""
        read_at = datetime(2026, 1, 1, tzinfo=timezone.utc)
        manager = self._manager()
        manager._detached_sandbox_teardown = AsyncMock()
        manager._machine_has_active_tasks = AsyncMock(return_value=False)
        status = AsyncMock(return_value=None)
        machine = AsyncMock(return_value=_computer(shadowed=[]))
        with (
            patch(f"{_LIFECYCLE}.get_computer", machine),
            patch(f"{_MACHINES}.get_computer", machine),
            patch(f"{_MACHINES}.update_computer_status", status),
        ):
            await manager._stop_machine(COMPUTER_ID, unchanged_since=read_at)

        status.assert_awaited_once()
        assert status.await_args.kwargs["expected"] == "running"
        assert status.await_args.kwargs["updated_before"] == read_at
        manager._detached_sandbox_teardown.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_archive_reads_the_machines_status_too(self):
        """A stopped project shadow cannot authorize archiving a running machine."""
        ws_id = str(uuid.uuid4())
        manager = self._manager()
        manager._machine_has_active_tasks = AsyncMock(return_value=False)
        with (
            cm_patch(
                "db_get_workspace",
                AsyncMock(return_value=_workspace(ws_id, status="stopped")),
            ),
            patch(
                f"{_MACHINES}.get_computer",
                AsyncMock(return_value=_computer(shadowed=[ws_id])),
            ),
        ):
            with pytest.raises(RuntimeError, match="Cannot archive computer"):
                await manager._archive_machine(COMPUTER_ID, workspace_id=ws_id)


class TestStopDeadline(_Base):
    @pytest.mark.asyncio
    async def test_a_backup_that_never_answers_fails_the_stop_into_the_reconcile(self):
        """Prod 2026-12-03: a stop waited 14 h on a backup call that never
        answered, holding the machine lock, until a deploy restarted the
        process. Bounded, it fails into the reconcile, which leaves the machine
        as its provider has it, and never runs the provider stop."""
        manager = self._manager()

        async def _never(*_a, **_kw):
            await asyncio.Event().wait()

        manager._backup_machine_files_to_db = AsyncMock(side_effect=_never)
        manager._reconcile_provider_stop = AsyncMock(return_value=True)
        manager._stop_result = AsyncMock(return_value={"status": "running"})
        manager._detached_sandbox_teardown = AsyncMock()
        manager._settle_machine_stop = AsyncMock()

        with patch(f"{_LIFECYCLE}._STOP_BACKUP_DEADLINE_S", 0.05):
            result = await asyncio.wait_for(
                manager._finish_claimed_stop(
                    _binding("ws-1"), workspace_id="ws-1", durable_sandbox_id="sandbox-abc"
                ),
                5,
            )

        assert result == {"status": "running"}
        manager._reconcile_provider_stop.assert_awaited_once()
        manager._detached_sandbox_teardown.assert_not_awaited()
        manager._settle_machine_stop.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_stop_its_machine_did_not_answer_ends_the_sessions_work(self):
        """A backup cut by its deadline on an unreachable machine settles
        through here rather than the stop's own timeout handler, and the
        session's reconnect or init would otherwise act on the machine after
        its row reads stopped."""
        manager = self._manager()
        session = MagicMock()
        session.sandbox.cancel_background_tasks = AsyncMock()
        manager._cached_session = MagicMock(return_value=session)
        manager._retire_session = AsyncMock()
        manager._settle_machine_stop = AsyncMock()

        await manager._settle_unanswered_stop("computer-1")

        manager._retire_session.assert_awaited_once()
        session.sandbox.cancel_background_tasks.assert_awaited_once()
        manager._settle_machine_stop.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_backup_that_times_out_retires_the_session_it_hung_on(self):
        """The reconnect or init the backup waited on is shielded from the stop
        that gave up on it; kept, the next call on this worker would join it.
        Its timeout fails the stop through a reconcile that cannot settle the
        row, and the stop retires the session on its way out."""
        manager = self._manager()
        sandbox = SimpleNamespace(cancel_background_tasks=AsyncMock())
        session = SimpleNamespace(sandbox=sandbox)
        manager._put_session(COMPUTER_ID, session)
        manager._machine_has_active_tasks = AsyncMock(return_value=False)
        manager._claim_machine_for_stop = AsyncMock(
            return_value=_computer(shadowed=[], status="stopping")
        )
        manager._stop_catch_ups = AsyncMock()

        async def _never(*_a, **_kw):
            await asyncio.Event().wait()

        manager._backup_machine_files_to_db = AsyncMock(side_effect=_never)
        manager._reconcile_provider_stop = AsyncMock(return_value=False)

        @asynccontextmanager
        async def _heartbeat(_computer_id, **_kw):
            yield

        with (
            patch(f"{_LIFECYCLE}._STOP_BACKUP_DEADLINE_S", 0.05),
            patch(f"{_LIFECYCLE}.computer_stop_heartbeat", _heartbeat),
            patch(f"{_LIFECYCLE}.wait_for_sync", AsyncMock()),
            pytest.raises(TimeoutError),
        ):
            await asyncio.wait_for(manager._stop_machine(COMPUTER_ID, workspace_id="ws-1"), 5)

        manager._reconcile_provider_stop.assert_awaited_once()
        assert manager._cached_session(COMPUTER_ID) is None
        sandbox.cancel_background_tasks.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_the_whole_stop_is_bounded_and_retires_its_session(self):
        """A stop can also hang before the backup, on a catch-up or a sync that
        will not end. The outer deadline ends it with the row left 'stopping'
        for recovery, its heartbeat let go and its session retired; the cancel
        reaches the stop's body, whose own failure handling does not see it."""
        manager = self._manager()
        manager._machine_has_active_tasks = AsyncMock(return_value=False)
        manager._claim_machine_for_stop = AsyncMock(
            return_value=_computer(shadowed=[], status="stopping")
        )
        manager._stop_catch_ups = AsyncMock()
        manager._retire_stuck_session = AsyncMock()
        manager._finish_claimed_stop = AsyncMock()
        heartbeat_held = []

        @asynccontextmanager
        async def _heartbeat(computer_id, *, max_hold_s):
            heartbeat_held.append(max_hold_s)
            try:
                yield
            finally:
                heartbeat_held.append("released")

        async def _never(*_a, **_kw):
            await asyncio.Event().wait()

        with (
            patch(f"{_LIFECYCLE}._STOP_DEADLINE_S", 0.05),
            patch(f"{_LIFECYCLE}.computer_stop_heartbeat", _heartbeat),
            patch(f"{_LIFECYCLE}.wait_for_sync", AsyncMock(side_effect=_never)),
            pytest.raises(TimeoutError),
        ):
            await asyncio.wait_for(manager._stop_machine(COMPUTER_ID), 5)

        manager._finish_claimed_stop.assert_not_awaited()
        manager._retire_stuck_session.assert_awaited_once_with(COMPUTER_ID, reason=ANY)
        assert heartbeat_held[-1] == "released"

    def test_the_stop_heartbeat_outlives_the_deadline_but_not_by_much(self):
        from src.server.services.computer_manager import _lifecycle

        assert _lifecycle._STOP_DEADLINE_S > _lifecycle._STOP_BACKUP_DEADLINE_S
        assert 0 < _lifecycle._STOP_HEARTBEAT_GRACE_S <= _lifecycle._STOP_DEADLINE_S


class TestStartHeartbeatSpansTheRestart(_Base):
    @pytest.mark.asyncio
    async def test_the_claim_is_renewed_for_the_whole_restart(self):
        """A first build on a slow link can take minutes, and the claim was
        renewed only through the first provision, so other workers' waiters
        read the start as abandoned. The heartbeat now spans the whole
        restart, renews this start's own claim, and ends with it however it
        ends."""
        manager = self._manager()
        manager._claim_machine_for_start = AsyncMock(
            return_value=(replace(_binding("ws-1"), start_claim="claim-1"), {"status": "starting"})
        )
        events = []

        @asynccontextmanager
        async def _heartbeat(computer_id, start_claim):
            events.append(("enter", computer_id, start_claim))
            try:
                yield
            finally:
                events.append(("exit", computer_id))

        async def _restart(*_a, **_kw):
            events.append("restart")
            return "session"

        manager._computer_start_heartbeat = _heartbeat
        manager._restart_workspace = AsyncMock(side_effect=_restart)

        start_by = asyncio.get_running_loop().time() + 60
        got = await manager._claim_and_restart(
            _binding("ws-1"), "user-1", None, from_status="stopped", start_by=start_by
        )

        # What the claim read, the binding holding no claim: a lazy start's
        # Phase 2 takes it from the machine.
        assert got == (_binding("ws-1"), {"status": "starting"}, "session")
        assert events == [("enter", COMPUTER_ID, "claim-1"), "restart", ("exit", COMPUTER_ID)]

        events.clear()
        manager._restart_workspace = AsyncMock(side_effect=RuntimeError("boot failed"))
        manager._release_start = AsyncMock()
        with pytest.raises(RuntimeError, match="boot failed"):
            await manager._claim_and_restart(
                _binding("ws-1"), "user-1", None, from_status="stopped", start_by=start_by
            )
        assert events == [("enter", COMPUTER_ID, "claim-1"), ("exit", COMPUTER_ID)]

    @pytest.mark.asyncio
    async def test_a_restart_wedged_past_the_start_deadline_is_reverted(self):
        """Renewed for as long as the restart runs, a restart wedged on a call
        that never answers would hold a live start until its worker restarts.
        The start's deadline ends it: the heartbeat lets go and the claim is
        handed back, so the next caller starts afresh."""
        manager = self._manager()
        manager._claim_machine_for_start = AsyncMock(
            return_value=(replace(_binding("ws-1"), start_claim="claim-1"), {"status": "starting"})
        )
        events = []

        @asynccontextmanager
        async def _heartbeat(computer_id, start_claim):
            events.append("enter")
            try:
                yield
            finally:
                events.append("exit")

        async def _never(*_a, **_kw):
            await asyncio.Event().wait()

        manager._computer_start_heartbeat = _heartbeat
        manager._restart_workspace = AsyncMock(side_effect=_never)
        manager._release_start = AsyncMock()
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(
                manager._claim_and_restart(
                    _binding("ws-1"),
                    "user-1",
                    None,
                    from_status="stopped",
                    start_by=asyncio.get_running_loop().time() + 0.05,
                ),
                5,
            )

        assert events == ["enter", "exit"]
        manager._release_start.assert_awaited_once()
        released_id, released_claim = manager._release_start.await_args.args
        assert (released_id, released_claim) == (COMPUTER_ID, "claim-1")
        assert isinstance(manager._release_start.await_args.kwargs["failure"], TimeoutError)


def _correction_heartbeat(held):
    """The exclusive stop heartbeat a correction takes, answering ``held``."""
    entered: list[dict] = []

    @asynccontextmanager
    async def _heartbeat(computer_id, **kwargs):
        entered.append({"computer_id": computer_id, **kwargs})
        yield held

    return patch(f"{_LIFECYCLE}.computer_stop_heartbeat", _heartbeat), entered


class TestStopOwnershipFence(_Base):
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "held,age_s,reconciles",
        [
            (False, "past", False),
            (True, "past", True),
            (True, 10, True),
            (None, "past", True),
            (None, 10, False),
            (None, 600, False),
        ],
        ids=[
            "held-elsewhere",
            "acquired",
            "acquired-recent",
            "redis-down",
            "redis-down-recent",
            "redis-down-mid-backup",
        ],
    )
    async def test_a_correction_holds_the_row_as_its_live_stopper(
        self, held, age_s, reconciles
    ):
        """A peer that saw no heartbeat may already be correcting: past its
        hold it revokes every token keyed by the computer, so a second
        correction beside it would revoke what a newer start minted. Whoever
        holds the heartbeat corrects; Redis down leaves it to the stamp fence
        and the claim's age, since the read that saw no heartbeat may have come
        just before a real stopper set its own."""
        from src.server.services.computer_manager import _lifecycle

        if age_s == "past":
            age_s = _lifecycle._STOPPING_CLAIM_LIVE_S + 1
        manager = self._manager()
        manager._reconcile_provider_stop = AsyncMock()
        computer = _computer(shadowed=[], status="stopping")
        computer["updated_at"] = datetime.now(timezone.utc) - timedelta(seconds=age_s)
        heartbeat, entered = _correction_heartbeat(held)
        with (
            heartbeat,
            patch(
                f"{_LIFECYCLE}.computer_stop_heartbeat_present",
                AsyncMock(return_value=False),
            ),
            patch(f"{_LIFECYCLE}.get_computer", AsyncMock(return_value=computer)),
        ):
            await manager._correct_stuck_stopping(_binding("ws-1"))

        assert entered == [
            {"computer_id": COMPUTER_ID, "max_hold_s": ANY, "exclusive": True}
        ]
        if reconciles:
            manager._reconcile_provider_stop.assert_awaited_once()
        else:
            manager._reconcile_provider_stop.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_correction_ends_inside_its_heartbeats_hold(self):
        """Past the hold the heartbeat lapses and a peer may correct and a
        start mint tokens, so a correction still running then must already
        have been stopped rather than go on to revoke them."""
        manager = self._manager()
        reached: list[str] = []

        async def wedged(*_args, **_kwargs):
            await asyncio.sleep(3600)
            reached.append("revoked")

        manager._reconcile_provider_stop = wedged
        computer = _computer(shadowed=[], status="stopping")
        computer["updated_at"] = datetime.now(timezone.utc) - timedelta(seconds=600)
        heartbeat, entered = _correction_heartbeat(True)
        with (
            heartbeat,
            patch(f"{_LIFECYCLE}._STOP_DEADLINE_S", 0.05),
            patch(
                f"{_LIFECYCLE}.computer_stop_heartbeat_present",
                AsyncMock(return_value=False),
            ),
            patch(f"{_LIFECYCLE}.get_computer", AsyncMock(return_value=computer)),
        ):
            await asyncio.wait_for(
                manager._correct_stuck_stopping(_binding("ws-1")), timeout=2
            )

        assert reached == []
        assert entered[0]["max_hold_s"] > 0.05

    @pytest.mark.asyncio
    async def test_a_live_heartbeat_prevents_stopping_recovery(self):
        manager = self._manager()
        manager._settle_machine_stop = AsyncMock()
        manager._detached_runtime = MagicMock()
        computer = _computer(shadowed=[], status="stopping")
        computer["updated_at"] = datetime.now(timezone.utc)

        with (
            patch(
                f"{_LIFECYCLE}.computer_stop_heartbeat_present",
                AsyncMock(return_value=True),
            ),
            patch(f"{_LIFECYCLE}.get_computer", AsyncMock(return_value=computer)),
        ):
            await manager._correct_stuck_stopping(_binding("ws-1"))

        manager._detached_runtime.assert_not_called()
        manager._settle_machine_stop.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "age,reconciles",
        [(10, False), (181, False), ("lifetime", False), ("past", True)],
    )
    async def test_redisless_recovery_uses_the_durable_claim_age(
        self, age, reconciles
    ):
        """With Redis down a stop's claim is all there is to go on, and a stop
        holds its row for its whole deadline and grace, a backup included: one
        minutes into its backup is still live, and only one past that bound is
        taken for abandoned."""
        from src.server.services.computer_manager import _lifecycle

        age = {
            "lifetime": _lifecycle._STOP_HEARTBEAT_MAX_S,
            "past": _lifecycle._STOPPING_CLAIM_LIVE_S + 1,
        }.get(age, age)
        manager = self._manager()
        manager._reconcile_provider_stop = AsyncMock()
        computer = _computer(shadowed=[], status="stopping")
        computer["updated_at"] = datetime.now(timezone.utc) - timedelta(seconds=age)
        heartbeat, _entered = _correction_heartbeat(None)
        with (
            heartbeat,
            patch(
                f"{_LIFECYCLE}.computer_stop_heartbeat_present",
                AsyncMock(return_value=None),
            ),
            patch(f"{_LIFECYCLE}.get_computer", AsyncMock(return_value=computer)),
        ):
            await manager._correct_stuck_stopping(_binding("ws-1"))

        if reconciles:
            manager._reconcile_provider_stop.assert_awaited_once()
        else:
            manager._reconcile_provider_stop.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "state,settles",
        [
            ("stopped", True),
            ("archived", True),
            ("archiving", True),
            ("error", True),
            ("starting", False),
        ],
    )
    async def test_an_errored_sandbox_settles_an_abandoned_stop(self, state, settles):
        manager = self._manager()
        manager._settle_machine_stop = AsyncMock()
        runtime = SimpleNamespace(get_state=AsyncMock(return_value=RuntimeState(state)))

        @asynccontextmanager
        async def _runtime(*_args, **_kwargs):
            yield runtime

        manager._detached_runtime = _runtime

        if settles:
            await manager._reconcile_provider_stop(_binding("ws-1"))
            manager._settle_machine_stop.assert_awaited_once_with(
                COMPUTER_ID, "stopped", observed=None
            )
        else:
            with pytest.raises(RuntimeError, match="transient state"):
                await manager._reconcile_provider_stop(_binding("ws-1"))
            manager._settle_machine_stop.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("state", ["stopped", "running"])
    @pytest.mark.parametrize("peer", [True, False], ids=["newer-stop", "alone"])
    async def test_a_correction_never_settles_a_newer_stop_on_the_same_sandbox(
        self, state, peer
    ):
        """A peer corrects the abandoned stop, the machine runs again on the
        same sandbox and a new stop claims it, all while this correction holds
        its probe. The new stop is not this correction's to settle or revoke."""
        manager = self._manager()
        manager._revoke_computer_tokens = AsyncMock()
        manager._revoke_livefs = AsyncMock()
        observed_at = datetime.now(timezone.utc) - timedelta(minutes=10)
        row = _computer(shadowed=[], status="stopping")
        row["updated_at"] = observed_at
        writes = []

        async def _status(computer_id, status, *, expected=None, **fence):
            # The statement's guard: the expected status and, when given, a
            # stamp no later than the fence.
            if row["status"] not in ([expected] if isinstance(expected, str) else expected):
                return None
            before = fence.get("updated_before")
            if before is not None and row["updated_at"] > before:
                return None
            writes.append(status)
            row.update(status=status, updated_at=datetime.now(timezone.utc))
            return dict(row)

        async def _probe():
            if peer:
                # The peer's correction, a start, and a new stop's claim.
                row.update(status="stopping", updated_at=datetime.now(timezone.utc))
            return RuntimeState(state)

        @asynccontextmanager
        async def _runtime(*_args, **_kwargs):
            yield SimpleNamespace(get_state=_probe)

        manager._detached_runtime = _runtime
        heartbeat, _entered = _correction_heartbeat(True)
        with (
            heartbeat,
            patch(
                f"{_LIFECYCLE}.computer_stop_heartbeat_present",
                AsyncMock(return_value=False),
            ),
            patch(f"{_LIFECYCLE}.get_computer", AsyncMock(side_effect=lambda _: dict(row))),
            patch(f"{_MACHINES}.update_computer_status", _status),
            patch(f"{_LIFECYCLE}.update_computer_activity", AsyncMock()) as activity,
        ):
            await manager._correct_stuck_stopping(_binding("ws-1"))

        if peer:
            assert row["status"] == "stopping"
            assert writes == []
            manager._revoke_computer_tokens.assert_not_awaited()
            manager._revoke_livefs.assert_not_awaited()
            activity.assert_not_awaited()
        elif state == "stopped":
            # Revoked between the hold and the settle, while it read 'stopping'.
            assert writes == ["stopping", "stopped"]
            manager._revoke_computer_tokens.assert_awaited_once()
            manager._revoke_livefs.assert_awaited_once()
        else:
            assert writes == ["running"]
            manager._revoke_computer_tokens.assert_not_awaited()
            activity.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_lost_postgres_fence_aborts_the_provider_stop(self):
        manager = self._manager()
        session = MagicMock()
        session.sandbox.sandbox_id = "sandbox-abc"
        session.stop = AsyncMock()
        manager._machine(COMPUTER_ID).session = session
        manager._backup_machine_files_to_db = AsyncMock(return_value=2)
        manager._machine_has_active_tasks = AsyncMock(return_value=False)
        manager._settle_machine_stop = AsyncMock()
        manager._stop_result = AsyncMock(return_value={"status": "running"})

        with patch(
            f"{_MACHINES}.update_computer_status",
            AsyncMock(return_value=None),
        ) as status:
            result = await manager._finish_claimed_stop(
                _binding("ws-1"),
                workspace_id="ws-1",
                durable_sandbox_id="sandbox-abc",
            )

        assert result == {"status": "running"}
        status.assert_awaited_once_with(COMPUTER_ID, "stopping", expected="stopping")
        session.stop.assert_not_awaited()
        manager._settle_machine_stop.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_work_started_during_backup_aborts_the_provider_stop(self):
        manager = self._manager()
        session = MagicMock()
        session.sandbox.sandbox_id = "sandbox-abc"
        session.stop = AsyncMock()
        manager._machine(COMPUTER_ID).session = session
        manager._backup_machine_files_to_db = AsyncMock(return_value=2)
        manager._machine_has_active_tasks = AsyncMock(return_value=True)
        manager._settle_machine_stop = AsyncMock()
        manager._stop_result = AsyncMock(return_value={"status": "running"})

        with patch(
            f"{_MACHINES}.update_computer_status", new_callable=AsyncMock
        ) as status:
            result = await manager._finish_claimed_stop(
                _binding("ws-1"),
                workspace_id="ws-1",
                durable_sandbox_id="sandbox-abc",
            )

        assert result == {"status": "running"}
        status.assert_not_awaited()
        session.stop.assert_not_awaited()
        manager._settle_machine_stop.assert_awaited_once_with(COMPUTER_ID, "running")

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("idle", "stopped"), [(True, False), (False, True)])
    async def test_a_running_command_aborts_only_the_sweeps_stop(self, idle, stopped):
        """The sweep may claim the stop between a turn's end and its stamp, on
        a computer a command it handed off still runs on. The owner's own stop
        ends the command, as it says it does."""
        manager = self._manager()
        session = MagicMock()
        session.sandbox.sandbox_id = "sandbox-abc"
        session.stop = AsyncMock()
        manager._machine(COMPUTER_ID).session = session
        manager._backup_machine_files_to_db = AsyncMock(return_value=1)
        manager._machine_has_active_tasks = AsyncMock(return_value=False)
        manager._retain_machine_stop_claim = AsyncMock(return_value=True)
        manager._settle_machine_stop = AsyncMock()
        manager._stop_result = AsyncMock(return_value={})

        with patch(
            "src.server.services.computer_manager._lifecycle.command_holds",
            AsyncMock(return_value=True),
        ):
            await manager._finish_claimed_stop(
                _binding("ws-1"), workspace_id=None, durable_sandbox_id="sandbox-abc", idle=idle
            )

        assert session.stop.await_count == int(stopped)
        manager._settle_machine_stop.assert_awaited_once_with(
            COMPUTER_ID, "stopped" if stopped else "running"
        )


def _ssh_binding(workspace_id="ws-1"):
    return ComputerBinding(
        workspace_id=workspace_id,
        computer_id=COMPUTER_ID,
        kind="ssh",
        root_dir="/home/user/langalpha",
        provider_ref="ssh-abc",
    )


def _owner_provider(*, state=None, error=None, host_unavailable=False):
    """A provider whose machine answers with a state or fails with an error."""
    runtime = SimpleNamespace(
        get_state=AsyncMock(return_value=state, side_effect=error)
    )
    return SimpleNamespace(
        get=AsyncMock(return_value=runtime),
        close=AsyncMock(),
        is_host_unavailable=lambda e: host_unavailable,
        is_transient_error=lambda e: isinstance(e, SandboxTransientError),
    )


class TestStopOnAMachineItsOwnerBrought(_Base):
    """A laptop asleep or a VPS powered down cannot answer a stop, and the next
    start finds the machine as it was left, so the stop settles without it
    instead of staying retryable forever. A machine that refuses the login is
    no more reachable, and a row left stopping would refuse both the start that
    shows the owner why and the remove that is their way out."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error,host_unavailable",
        [
            (OSError("no route to host"), True),
            (SandboxTransientError("Lost the connection"), False),
            (SSHConnectError("host_key_mismatch", "The host key changed."), False),
            (SSHConnectError("auth_failed", "The machine refused the key."), False),
        ],
        ids=["unreachable", "connection-lost", "host-key-changed", "key-refused"],
    )
    async def test_an_unanswering_machine_settles_the_stop_as_stopped(
        self, error, host_unavailable
    ):
        manager = self._manager()
        manager._settle_machine_stop = AsyncMock()
        manager._provider_for = MagicMock(
            return_value=_owner_provider(
                error=error, host_unavailable=host_unavailable
            )
        )
        session = MagicMock()
        manager._machine(COMPUTER_ID).session = session
        manager._retire_session = AsyncMock()

        assert await manager._reconcile_provider_stop(_ssh_binding()) is True

        manager._settle_machine_stop.assert_awaited_once_with(
            COMPUTER_ID, "stopped", observed=None
        )
        manager._retire_session.assert_awaited_once()
        assert manager._retire_session.await_args.args[:2] == (COMPUTER_ID, session)

    @pytest.mark.asyncio
    async def test_a_machine_still_running_settles_running_and_stays_retryable(self):
        manager = self._manager()
        manager._settle_machine_stop = AsyncMock()
        manager._provider_for = MagicMock(
            return_value=_owner_provider(state=RuntimeState.RUNNING)
        )

        with patch(f"{_LIFECYCLE}.update_computer_activity", AsyncMock()):
            assert await manager._reconcile_provider_stop(_ssh_binding()) is False

        manager._settle_machine_stop.assert_awaited_once_with(
            COMPUTER_ID, "running", observed=None
        )

    @pytest.mark.asyncio
    async def test_a_failure_that_is_not_the_machines_absence_is_not_swallowed(self):
        manager = self._manager()
        manager._provider_for = MagicMock(
            return_value=_owner_provider(error=ValueError("bug"))
        )

        with pytest.raises(ValueError):
            await manager._owner_machine_state(_ssh_binding())

    @pytest.mark.asyncio
    async def test_a_stop_skips_the_backup_of_a_machine_that_does_not_answer(self):
        manager = self._manager()
        manager._owner_machine_state = AsyncMock(return_value=None)
        manager._backup_machine_files_to_db = AsyncMock(return_value=2)
        manager._settle_machine_stop = AsyncMock()
        manager._stop_result = AsyncMock(return_value={"status": "stopped"})

        result = await manager._finish_claimed_stop(
            _ssh_binding(), workspace_id="ws-1", durable_sandbox_id="ssh-abc"
        )

        assert result == {"status": "stopped"}
        manager._backup_machine_files_to_db.assert_not_awaited()
        manager._settle_machine_stop.assert_awaited_once_with(
            COMPUTER_ID, "stopped", observed=None
        )

    @pytest.mark.asyncio
    async def test_a_recreatable_kind_keeps_reading_state_through_a_detached_runtime(
        self,
    ):
        manager = self._manager()
        manager._settle_machine_stop = AsyncMock()
        manager._owner_machine_state = AsyncMock()
        runtime = SimpleNamespace(
            get_state=AsyncMock(return_value=RuntimeState.STOPPED)
        )

        @asynccontextmanager
        async def _runtime(*_args, **_kwargs):
            yield runtime

        manager._detached_runtime = _runtime

        assert await manager._reconcile_provider_stop(_binding("ws-1")) is False

        manager._owner_machine_state.assert_not_awaited()
        manager._settle_machine_stop.assert_awaited_once_with(
            COMPUTER_ID, "stopped", observed=None
        )


class TestStopMirrorsEveryProjectOnTheMachine(_Base):
    """A stop is asked of one project and ends the runtime for every one of them.

    The file mirror is per project but the sandbox is the machine's, so the last
    mirror has to be taken for each project before the runtime goes away. A
    folder changed outside a turn (the file-write route, or a sibling's own turn
    since its last sync) exists only in the sandbox, and the next recreation
    restores whatever the mirror holds.
    """

    def _machine(self, *workspace_ids):
        """The statements a bound stop reads, with every project live on it."""
        computer = _computer(shadowed=list(workspace_ids))
        status = AsyncMock(return_value={**computer, "status": "stopping"})
        return (
            cm_patch(
                "db_get_workspace",
                AsyncMock(return_value=_workspace(workspace_ids[0])),
            ),
            patch(
                f"{_MACHINE_BACKUP}.get_live_workspace_ids_for_computer",
                AsyncMock(return_value=list(workspace_ids)),
            ),
            patch(f"{_LIFECYCLE}.get_computer", AsyncMock(return_value=computer)),
            patch(f"{_MACHINES}.get_computer", AsyncMock(return_value=computer)),
            patch(f"{_MACHINES}.update_computer_status", status),
        )

    def _stoppable(self, manager, backup):
        manager.backup_project_files = backup
        manager._detached_sandbox_teardown = AsyncMock()
        manager._machine_has_active_tasks = AsyncMock(return_value=False)

    @pytest.mark.asyncio
    async def test_the_borrowed_handles_siblings_are_mirrored_too(self):
        """The handle is whichever project the caller happened to name."""
        handle, sibling = str(uuid.uuid4()), str(uuid.uuid4())
        manager = self._manager()
        backup = AsyncMock()
        self._stoppable(manager, backup)
        rows, live, lifecycle, machine, status = self._machine(handle, sibling)
        with rows, live, lifecycle, machine, status:
            await manager._stop_machine(COMPUTER_ID, workspace_id=handle)

        assert [c.args[0] for c in backup.await_args_list] == [handle, sibling]
        # The machine's published ref fences every project, not its own shadow
        # column: one lagging row must not skip its own last mirror.
        assert [c.kwargs["expected_sandbox_id"] for c in backup.await_args_list] == [
            "sandbox-abc",
            "sandbox-abc",
        ]

    @pytest.mark.asyncio
    async def test_one_projects_failure_does_not_strand_its_siblings(self):
        """Best effort is per project, as it has always been per stop: the
        sandbox is going away either way, so the siblings still get their turn
        and the machine still settles."""
        handle, sibling = str(uuid.uuid4()), str(uuid.uuid4())
        manager = self._manager()
        backup = AsyncMock(side_effect=[RuntimeError("scan failed"), None])
        self._stoppable(manager, backup)
        rows, live, lifecycle, machine, status = self._machine(handle, sibling)
        with rows, live, lifecycle, machine, status as moved:
            await manager._stop_machine(COMPUTER_ID, workspace_id=handle)

        assert [c.args[0] for c in backup.await_args_list] == [handle, sibling]
        assert [c.args for c in moved.await_args_list] == [
            (COMPUTER_ID, "stopping"),
            (COMPUTER_ID, "stopping"),
            (COMPUTER_ID, "stopped"),
        ]

    @pytest.mark.asyncio
    async def test_a_project_this_worker_never_saw_reaches_the_machines_session(self):
        """Naming the machine is what makes the sibling's mirror possible at all.

        ``backup_project_files`` reaches the session through the computer id it is
        handed, so a sibling this worker has never served still finds the handle
        the machine's starter installed."""
        handle, sibling = str(uuid.uuid4()), str(uuid.uuid4())
        manager = self._manager()
        backup = AsyncMock()
        manager.backup_project_files = backup
        with patch(
            f"{_MACHINE_BACKUP}.get_live_workspace_ids_for_computer",
            AsyncMock(return_value=[handle, sibling]),
        ):
            await manager._backup_machine_files_to_db(
                COMPUTER_ID, workspace_id=handle, expected_sandbox_id="sandbox-abc"
            )

        assert [c.args[0] for c in backup.await_args_list] == [handle, sibling]
        assert [c.kwargs["computer_id"] for c in backup.await_args_list] == [
            COMPUTER_ID,
            COMPUTER_ID,
        ]

    @pytest.mark.asyncio
    async def test_a_strict_caller_still_tries_every_project_before_refusing(self):
        """Recreate paths destroy the sandbox, so an unsaved project aborts them
        - but the siblings' mirrors are taken first, since the abort is not
        guaranteed to leave the runtime alone forever."""
        handle, sibling = str(uuid.uuid4()), str(uuid.uuid4())
        manager = self._manager()
        backup = AsyncMock(side_effect=[RuntimeError("scan failed"), None])
        manager.backup_project_files = backup
        with patch(
            f"{_MACHINE_BACKUP}.get_live_workspace_ids_for_computer",
            AsyncMock(return_value=[handle, sibling]),
        ):
            with pytest.raises(RuntimeError, match="unmirrored"):
                await manager._backup_machine_files_to_db(
                    COMPUTER_ID,
                    workspace_id=handle,
                    expected_sandbox_id="sandbox-abc",
                    strict=True,
                )

        assert [c.args[0] for c in backup.await_args_list] == [handle, sibling]

    @pytest.mark.asyncio
    async def test_a_lost_sibling_list_still_mirrors_the_handle(self):
        """A failed read makes the stop less complete, never less safe."""
        ws_id = str(uuid.uuid4())
        manager = self._manager()
        backup = AsyncMock()
        manager.backup_project_files = backup
        with patch(
            f"{_MACHINE_BACKUP}.get_live_workspace_ids_for_computer",
            AsyncMock(side_effect=RuntimeError("pool exhausted")),
        ):
            await manager._backup_machine_files_to_db(
                COMPUTER_ID, workspace_id=ws_id, expected_sandbox_id="sandbox-abc"
            )

        assert [c.args[0] for c in backup.await_args_list] == [ws_id]


@pytest.fixture(autouse=True)
def _local_lifecycle_capacity(monkeypatch):
    # Lifecycle fakes have no platform or database; admission is tested separately.
    monkeypatch.setattr("src.server.services.platform_client.platform_gating_active", lambda: False)


class TestArchiveClaim(_Base):
    @pytest.mark.asyncio
    @pytest.mark.parametrize("wins", [True, False])
    async def test_archive_claim_blocks_start_before_provider_call(self, wins):
        manager = self._manager()
        manager._machine_has_active_tasks = AsyncMock(return_value=False)
        row = _computer(shadowed=[], status="stopped")
        status = AsyncMock(return_value={**row, "status": "stopping"} if wins else None)
        runtime = SimpleNamespace(archives=True, archive=AsyncMock())

        @asynccontextmanager
        async def detached(*_args, **_kwargs):
            status.assert_awaited_once_with(COMPUTER_ID, "stopping", expected="stopped")
            yield runtime

        manager._detached_runtime = detached
        manager._stop_result = AsyncMock(return_value=row)
        with (
            patch(f"{_MACHINES}.get_computer", AsyncMock(return_value=row)),
            patch(f"{_MACHINES}.update_computer_status", status),
        ):
            if wins:
                await manager._archive_machine(COMPUTER_ID)
                runtime.archive.assert_awaited_once()
                assert status.await_args_list[-1].args == (COMPUTER_ID, "stopped")
                assert status.await_args_list[-1].kwargs == {"expected": "stopping"}
            else:
                with pytest.raises(RuntimeError, match="Computer changed"):
                    await manager._archive_machine(COMPUTER_ID)
                runtime.archive.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_failed_archive_keeps_recovery_claim_when_provider_unreachable(self):
        manager = self._manager()
        manager._machine_has_active_tasks = AsyncMock(return_value=False)
        manager._claim_machine_for_archive = AsyncMock(
            return_value=_computer(shadowed=[], status="stopping")
        )
        manager._reconcile_provider_stop = AsyncMock(side_effect=RuntimeError("unreachable"))
        manager._settle_machine_stop = AsyncMock()
        runtime = SimpleNamespace(
            archives=True, archive=AsyncMock(side_effect=RuntimeError("archive failed"))
        )

        @asynccontextmanager
        async def detached(*_args, **_kwargs):
            yield runtime

        manager._detached_runtime = detached
        with pytest.raises(RuntimeError, match="archive failed"):
            await manager._archive_machine(COMPUTER_ID)
        manager._reconcile_provider_stop.assert_awaited_once()
        manager._settle_machine_stop.assert_not_awaited()


class TestRestoreEveryFolder(_Base):
    """A start that builds a new sandbox lays every workspace's files on it."""

    def _restoring(self, restore):
        manager = self._manager()
        manager.resolve_binding = AsyncMock(side_effect=lambda ws: _binding(ws))
        manager._ensure_workspace_dirs = AsyncMock()
        manager._restore_files = AsyncMock(side_effect=restore)
        return manager

    async def _run(self, manager, workspaces):
        with (
            patch(
                f"{_MACHINES}.get_live_workspace_ids_for_computer",
                AsyncMock(return_value=workspaces),
            ),
            patch(f"{_MACHINES}.folders_at_once", side_effect=lambda _sandbox, most: most),
        ):
            return await manager._restore_every_folder(
                COMPUTER_ID, MagicMock(), expected_sandbox_id="sandbox-abc"
            )

    @pytest.mark.asyncio
    async def test_folders_are_restored_a_few_at_a_time(self):
        under_way = peak = 0

        async def restore(*_args, **_kwargs):
            nonlocal under_way, peak
            under_way += 1
            peak = max(peak, under_way)
            await asyncio.sleep(0.01)
            under_way -= 1

        workspaces = [f"ws-{i}" for i in range(7)]
        restored = await self._run(self._restoring(restore), workspaces)

        assert [b.workspace_id for b in restored] == workspaces
        assert peak == 3

    @pytest.mark.asyncio
    async def test_the_first_failure_keeps_its_type_and_ends_the_rest(self):
        ended = []

        async def restore(binding, *_args, **_kwargs):
            if binding.workspace_id == "ws-1":
                raise SandboxTransientError("sandbox went away")
            try:
                await asyncio.sleep(30)
            finally:
                ended.append(binding.workspace_id)

        manager = self._restoring(restore)
        with pytest.raises(SandboxTransientError, match="went away"):
            await self._run(manager, [f"ws-{i}" for i in range(6)])

        # The slot the failure freed may have let one more begin.
        assert {"ws-0", "ws-2"} <= set(ended) <= {"ws-0", "ws-2", "ws-3"}
        assert manager._restore_files.await_count == len(ended) + 1
