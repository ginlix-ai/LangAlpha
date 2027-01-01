"""Seam: the workspace-facing start, stop and restart state machine.

One file of the ComputerManager split; see the package __init__."""

import asyncio
import logging
import time
from collections.abc import Callable
from contextlib import AsyncExitStack
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

from harness.core.sandbox.migration import LayoutMigrationError
from harness.core.sandbox.providers.ssh_errors import connect_failure
from harness.core.sandbox.runtime import (
    READY_WAIT_S,
    RuntimeState,
    SandboxGoneError,
    SandboxTransientError,
)
from harness.core.session import Session

from src.server.services.runs.executor import LocalRunExecutor

from src.observability import (
    safe_add,
    safe_record,
    session_acquire_phase_duration_ms,
    session_acquire_total_ms,
    session_path_counter,
    workspace_cold_start_duration_ms,
)

from src.server.database.computer import (
    fence_running_computer,
    get_computer,
    stamp_running_computer,
    try_bind_computer_provider_ref,
    update_computer_activity,
)
from src.server.database.home_workspace import is_unbound
from src.server.database.workspace import (
    adopt_computer_sandbox_into_workspaces,
    computer_has_config_hash,
    get_workspace as db_get_workspace,
    get_workspace_identity as db_get_workspace_identity,
    SandboxIdentityLostError,
    update_workspace_activity,
    update_workspace_status,
)
from src.server.models.computer import CLAIMABLE_FOR_START, ComputerStatus
from src.server.services.computer_manager._attach_only import attaching_only, refuse_start
from src.server.services.computer_manager._machines import settle_claim
from src.server.services.computer_manager._providers import host_outage_of
from src.server.services.computer_manager._sync_turn import wait_for_sync
from src.server.services.account import refuse_machine_use
from src.server.services.computer_manager._types import ComputerBinding
from src.server.services.commands.settle import command_holds
from src.server.services.computer_usage.causes import current_cause
from src.server.services.computer_usage.events import note_stop_phases
from src.server.services.idle_policy import use_now
from src.server.services.own_machine_status import away_failure, mark_away, same_machine
from src.server.services.ssh_computers import SSH_KIND
from src.server.services.ssh_tunnel_reach import tunnel_of
from src.server.services.path_lock_coordination import (
    computer_stop_heartbeat,
    computer_stop_heartbeat_present,
)
from src.server.ports.workspace_status_pubsub import (
    publish_status_change,
    subscribe_to_status,
)


logger = logging.getLogger(__name__)

# How long a stop waits for an owner's machine to say how it is: one connect
# with its timeout, then one short command.
_OWNER_MACHINE_PROBE_S = 20

# The longest a claimed start may run, from its claim to its promotion: the
# restart and a lazy start's Phase 2 share it. It is also the longest a caller
# waits on another's start whose claim is still renewed, counted from when it
# began to wait, which is never before that claim. A first build on a
# person's machine over a slow link has taken eight minutes; past this a start
# is more likely wedged than slow, and is reverted rather than renewed forever.
_START_DEADLINE_S = 30 * 60

# A stop's backup has run p99 9 s and at most 29 s in production; one that
# outlasts this is waiting on a call that will not answer (prod 2026-12-03: a
# stop sat 14 h on one, holding the machine lock). The stop then fails into
# the reconcile, which leaves the machine as its provider has it.
_STOP_BACKUP_DEADLINE_S = 15 * 60
# The whole stop under its heartbeat: the backup, the provider stop (which
# the provider bounds, up to six minutes for an E2B pause) and the reconcile
# after a failure. Past it the stop unwinds, its heartbeat lapses, and the
# stuck-stop sweep settles the row.
_STOP_DEADLINE_S = _STOP_BACKUP_DEADLINE_S + 10 * 60
# How long the stop heartbeat outlives that deadline: the unwind after it (the
# session retire, the reconcile) has bounds of its own. A stop still running
# past it ignored its cancel, and its heartbeat lapses rather than hold the
# row in 'stopping' for as long as it hangs.
_STOP_HEARTBEAT_GRACE_S = 5 * 60
_STOP_HEARTBEAT_MAX_S = _STOP_DEADLINE_S + _STOP_HEARTBEAT_GRACE_S
# An archive moves the whole disk to the provider's storage and has no bound
# of its own, so its heartbeat gets a generous ceiling rather than none.
_ARCHIVE_HEARTBEAT_MAX_S = 60 * 60
# How long a 'stopping' row may still have a live holder when Redis cannot say:
# the longest heartbeat a stop or an archive holds, plus a minute for what
# comes between the claim's stamp and the hold's start (the heartbeat's own
# write, which waits out the client's timeout with Redis down) and for clock
# skew between Postgres and this host.
_STOPPING_CLAIM_LIVE_S = max(_STOP_HEARTBEAT_MAX_S, _ARCHIVE_HEARTBEAT_MAX_S) + 60


class _MachineLeftRunning(Exception):
    """A stop claimed the machine after the attach read it as running."""


class _JoinedStartReverted(RuntimeError):
    """The same-worker start a Phase 2 joiner waited on reverted to 'stopped'.

    A RuntimeError so a joiner already on its retry fails as before."""


class _JoinedStartStopping(RuntimeError):
    """The same-worker start a Phase 2 joiner waited on promoted, and then a
    stop claimed the machine before the joiner read it."""


class _JoinedStartStarting(RuntimeError):
    """The same-worker start a Phase 2 joiner waited on opened the gate while
    the row still read 'starting', its release having given up on a row lock,
    or 'running' on a sandbox this worker does not hold: another worker took
    the start over. Either way the row is waited on and acquired again."""


def _stop_claim_recent(observed: datetime) -> bool:
    """A stop claimed this recently may be live with no heartbeat this process
    can see, so a correction leaves it while Redis cannot say."""
    return datetime.now(timezone.utc) - observed < timedelta(
        seconds=_STOPPING_CLAIM_LIVE_S
    )


class ComputerHasWork(RuntimeError):
    """A stop refused because work is still running on the machine."""


class SessionLifecycleMixin:
    async def _machine_has_active_tasks(
        self, computer_id: str, *, workspace_id: str | None = None
    ) -> bool:
        """An idle project cannot authorize taking away a shared sandbox."""
        executor = LocalRunExecutor.get_instance()
        return await executor.has_active_tasks_for_computer(
            computer_id, workspace_id=workspace_id
        )

    async def _record_use(self, computer_id: str) -> bool:
        """Record what the running work's cause makes of a computer found up;
        a start or a cold attach stamps itself. False when a stop took it."""
        if current_cause() is None or attaching_only():
            return True
        if self._pending_lazy_start(computer_id):
            # Up, but this worker's own start has yet to promote the row, so it
            # reads starting: no stop took it, and only the start ends that.
            await update_computer_activity(computer_id, use=use_now())
            return True
        return await stamp_running_computer(computer_id, use=use_now(), cooldown=True)

    async def _idle_stop_spares(self, computer_id: str) -> bool:
        """Whether work there holds off an idle stop, but not its owner's: a
        run, or a command one handed off, for its after-turn hour
        (``command_holds``). A probe that fails counts as work, as
        ``_machine_has_active_tasks`` does.
        """
        if await self._machine_has_active_tasks(computer_id):
            return True
        try:
            return await command_holds(computer_id)
        except Exception:
            logger.warning(
                f"Command probe failed for computer {computer_id}; treating as active",
                exc_info=True,
            )
            return True

    async def _bind_machine_identity(
        self,
        binding: ComputerBinding,
        *,
        sandbox_id: str,
        expected_previous_sandbox_id: str | None,
        platform_secret_version: int,
        expected_host_unavailable_since: datetime | None = None,
        built_tier: str | None = None,
    ) -> Optional[Dict[str, Any]]:
        """The computers.provider_ref CAS elects one provisioner.

        Workspace shadows share that statement, so the project row this returns
        is the one the CAS winner wrote. A None result requires the loser to
        delete its sandbox."""
        workspace_id = binding.workspace_id
        computer_id = binding.computer_id
        computer = await try_bind_computer_provider_ref(
            computer_id,
            provider_ref=sandbox_id,
            expected_previous_provider_ref=expected_previous_sandbox_id,
            platform_secret_version=platform_secret_version,
            expected_host_unavailable_since=expected_host_unavailable_since,
            built_tier=built_tier,
            start_claim=binding.start_claim,
            # A bind holding no claim is a reconnect's or a rebuild's of a
            # running row, never a landing in another start's 'starting'.
            expected_running=binding.start_claim is None,
        )
        if computer is None:
            return None
        self._warn_unshadowed(workspace_id, computer, "bind")
        bound = await db_get_workspace(workspace_id)
        if bound is None:
            logger.warning(
                f"Computer {computer_id} bound {sandbox_id} but workspace "
                f"{workspace_id} is gone; unwinding the sandbox"
            )
        return bound

    async def _claim_machine_for_start(
        self, binding: ComputerBinding, *, from_status: str
    ) -> Optional[tuple[ComputerBinding, Dict[str, Any]]]:
        """Claim on the machine so sibling projects cannot start it twice.

        ``from_status`` is the state the caller saw, so a shadow that lagged
        loses its CAS instead of starting a machine that has moved on. The
        binding handed back is the claimed row's, with its claim: the caller's
        was read before the claim, and a repair or a runtime switch may have
        changed the stopped machine since. The project row is the one the
        claim wrote; None when the claim was lost, or stands with no project
        to start it for, which it hands back."""
        workspace_id = binding.workspace_id
        computer = await self._claim_start_with_capacity(
            binding.computer_id, from_status=from_status
        )
        if computer is None:
            return None
        start_claim = computer["start_claim_id"]
        self._warn_unshadowed(workspace_id, computer, "start claim")
        # Nothing else can release the claim until this returns it, so an
        # exit here would hold the row in 'starting' until the reaper. The
        # caller holds the machine lock, so the release is waited on only so
        # long; it still lands, and a cancel meanwhile still reaches the caller.
        what = f"release computer {binding.computer_id}'s start claim"
        try:
            claimed = await db_get_workspace(workspace_id)
        except BaseException as e:
            await settle_claim(
                self._release_start(binding.computer_id, start_claim, failure=e),
                what=what,
            )
            raise
        if claimed is None:
            logger.warning(
                f"Computer {binding.computer_id} claimed for start but workspace "
                f"{workspace_id} is gone; releasing the claim"
            )
            await settle_claim(
                self._release_start(binding.computer_id, start_claim), what=what
            )
            return None
        return replace(self._rebound(binding, computer), start_claim=start_claim), claimed

    async def _acquire_session(
        self,
        workspace_id: str,
        user_id: str | None = None,
        on_state_observed: Callable[[str], None] | None = None,
        skills_signature: str | None = None,
        _attempt: int = 0,
        *,
        assets_later: bool = False,
        _wait_by: float | None = None,
    ) -> Session:
        """Sizing and always-on belong to create/restart, not post-start checks.

        Observe reconnect state for archived-restore SSE without an extra SDK probe.
        A changed skills_signature bypasses cooldown so warm sandboxes converge;
        None skips only that comparison, while transitions still sync.
        ``user_id`` is the caller, which nothing here reads for the machine:
        it only rides into a retry. ``_wait_by`` (loop clock) bounds every wait
        on another's start in this acquire, its re-entries included: a row can
        go from running back to starting between reads, and a fresh deadline
        per wait would let them add up past one start's."""
        _t0 = time.time()
        _session_phases: dict[str, float] = {}

        def _mark(name: str) -> None:
            nonlocal _t0
            now = time.time()
            _session_phases[name] = (now - _t0) * 1000
            _t0 = now

        binding = await self.resolve_binding(workspace_id)
        # Ahead of the warm path: a session opened before the policy is no
        # way around it.
        await refuse_machine_use(binding.kind, binding.user_id)
        computer_id = binding.computer_id
        machine = self._machine(computer_id)
        _was_cached = machine.session is not None

        session: Session | None = None
        needs_sync = False
        needs_deferred_sync = False
        pending_start_wait = False
        pending_stop_wait = False
        # Everything the computer is given (vault, connectors, skills) is its
        # owner's, never the caller's: on a computer more than one person's
        # turns reach, the caller is only whoever acquired it this time.
        workspace_user_id = binding.user_id
        # Versions piggyback the slow-path row read; early warm returns leave None.
        ws_mcp_version: int | None = None
        ws_platform_secret_version: int | None = None
        # When a start this acquire claims must have promoted (loop clock).
        start_by: float | None = None

        _mark("resolve")
        async with self._observed_lock(
            computer_id, "workspace.session.acquire", cached_on_entry=_was_cached
        ):
            # Apart from the work under it: on a machine another acquire is
            # setting up, the wait is most of the time and says whose it is.
            _mark("lock_wait")
            cached = await self._take_valid_cached_session(binding, _mark)
            if cached is not None:
                binding, session = cached
                # A session this worker holds does not change when the machine
                # goes away, so it passes every check above and each call on it
                # then fails "not connected", after the turn has paid for its
                # model calls. A cold acquire dials and gets the gateway's own
                # answer, which this matches.
                from src.server.services.ssh_tunnel_reach import refuse_if_tunnel_down

                await refuse_if_tunnel_down(
                    binding.computer_id, binding.kind, binding.provider_config
                )
                # Read before the awaits below, which that start may end in.
                starting = machine.pending_lazy_sync
                if not session.sandbox.is_ready():
                    if session.sandbox.has_failed():
                        init_err = session.sandbox.init_error
                        logger.warning(
                            f"Lazy init failed for workspace {workspace_id}: "
                            f"{init_err}. Clearing session for recovery."
                        )
                        # The clear forgets a lazy start's claim, which the
                        # recovery's bind still has to hold.
                        lazy_claim = machine.lazy_start_claim
                        await self._clear_session(computer_id)

                        if isinstance(init_err, SandboxGoneError):
                            recovered = await self._recover_sandbox(
                                replace(binding, start_claim=lazy_claim),
                                workspace_user_id,
                                self._core_config_for(binding),
                                outage_since=host_outage_of(init_err),
                            )
                            return recovered
                        session = None
                    else:
                        # This workspace's own servers are resolved only once
                        # the sandbox is ready: a turn built before that runs
                        # with the built-in ones alone. So a start under way
                        # here is waited on as another worker's is, by the row
                        # read below, never on this handle, which that start
                        # may yet replace.
                        logger.info(
                            f"Sandbox still initializing for {workspace_id}, "
                            f"waiting for it"
                        )
                        if await self._record_use(computer_id) and not starting:
                            needs_sync = True
                        else:
                            session = None
                elif not await self._record_use(computer_id):
                    # A stop on another worker won the row since the session
                    # was checked; the read below waits for it.
                    await self._retire_session(
                        computer_id, session, reason="a stop took its computer"
                    )
                    session = None
                else:
                    needs_deferred_sync = starting
                    # Changed skills are non-redundant work and must bypass cooldown.
                    skills_stale = (
                        skills_signature is not None
                        and session.skills_signature != skills_signature
                    )
                    superseded_resolve = workspace_id in machine.resolve_superseded
                    machine.resolve_superseded.discard(workspace_id)
                    workspace_view = self._workspace_tool_view(
                        computer_id, workspace_id, session
                    )
                    if workspace_view is None:
                        workspace_view = self._freeze_tool_view(
                            computer_id, workspace_id, session
                        )
                    needs_sync = (
                        workspace_view is None
                        or not self._sync_cooldown_ok(computer_id, workspace_id)
                        or needs_deferred_sync
                        or skills_stale
                        or superseded_resolve
                        # The rebuild must go with an asset sync, which this
                        # cooldown path skips.
                        or workspace_view.outdated()
                    )
                    if not needs_sync:
                        # JWT age is an in-memory check unless near expiry, about once per 1.5h.
                        # No recreation means no tier recheck.
                        await self._apply_session_mcp(
                            binding,
                            workspace_user_id,
                            session,
                            ws_version=workspace_view.mcp_config_version,
                        )
                        self._freeze_tool_view(computer_id, workspace_id, session)
                        safe_add(session_path_counter, 1, {"path": "warm_cooldown"})
                        return session

            workspace = await db_get_workspace(workspace_id)
            if not workspace:
                raise ValueError(f"Workspace {workspace_id} not found")

            status = workspace["status"]
            sandbox_id_from_db = workspace.get("sandbox_id")
            logger.debug(
                f"Workspace {workspace_id} from DB: status={status}, sandbox_id={sandbox_id_from_db}, user_id={workspace_user_id}"
            )

            if status == "deleted":
                raise RuntimeError(f"Workspace {workspace_id} has been deleted")
            if status == "error":
                raise RuntimeError(
                    f"Workspace {workspace_id} is in error state. "
                    "Please delete and recreate."
                )

            if needs_deferred_sync and not machine.pending_lazy_sync:
                # The start this would have joined has ended since, so the
                # row says what to do, not the handle it left.
                session = None
                needs_sync = needs_deferred_sync = False

            if session is None:
                if status in CLAIMABLE_FOR_START or status == ComputerStatus.STARTING:
                    # Claim under the lock, but wait outside it: a 60-300s archived restore
                    # would block all workspace operations beyond the 60s lock-acquire ceiling.
                    # The claimable set is the machine's, not this row's: a
                    # project whose machine sits at 'creating' is startable for
                    # the same reason the computer route finds it startable, and
                    # refusing it here is what left a crashed create unusable
                    # from the only page that addresses it.
                    if status != ComputerStatus.STARTING:
                        start_by = (
                            asyncio.get_running_loop().time() + _START_DEADLINE_S
                        )
                        started = await self._claim_and_restart(
                            binding,
                            workspace_user_id,
                            on_state_observed,
                            from_status=status,
                            start_by=start_by,
                        )
                        if started is not None:
                            binding, workspace, session = started
                    if session is not None:
                        needs_sync = True
                        needs_deferred_sync = True
                    else:
                        pending_start_wait = True

                elif status == "running":
                    # A machine of the user's own, as the dial found it: what
                    # it is dialed with, since a repair or a runtime switch may
                    # have run while this waited for the lock, and what its
                    # failure, if any, is settled against.
                    dialed = (
                        await get_computer(binding.computer_id)
                        if binding.kind == SSH_KIND
                        else None
                    )
                    if dialed is not None:
                        binding = self._rebound(binding, dialed)
                    try:
                        session, did_init = await self._attach_running_session(
                            binding,
                            workspace,
                            workspace_user_id,
                            on_state_observed,
                            _mark,
                            skills_signature=skills_signature,
                            assets_later=assets_later,
                        )
                    except _MachineLeftRunning:
                        # A stop won the row after it was read here; wait for
                        # it and start again, as a read of 'stopping' does.
                        pending_stop_wait = True
                    except Exception as e:
                        if dialed is not None:
                            await self._settle_own_machine_dial(binding, e, dialed)
                        raise
                    else:
                        if not did_init:
                            needs_sync = True

                elif status == "stopping":
                    # Settling takes seconds and may need a provider probe, so
                    # it waits outside the machine lock: holding it here blocks
                    # every sibling project on the machine meanwhile.
                    pending_stop_wait = True

                elif is_unbound(workspace):
                    raise ValueError(
                        f"Workspace {workspace_id} is a Home on no computer "
                        "yet; it reaches one only as Home."
                    )

                else:
                    raise RuntimeError(f"Unknown workspace status: {status}")

            # Off the claimed row, where this acquire claimed the start.
            ws_mcp_version = int(workspace.get("mcp_config_version") or 0)
            ws_platform_secret_version = int(
                workspace.get("platform_secret_version") or 0
            )

            # Install the Phase 2 gate under lock so same-worker callers cannot both own it.
            phase2_owner = False
            phase2_event: Optional[asyncio.Event] = None
            if needs_sync and session is not None and session.sandbox is not None:
                existing_event = machine.phase2_event
                if existing_event is not None and not existing_event.is_set():
                    phase2_event = existing_event
                else:
                    phase2_event = asyncio.Event()
                    machine.phase2_event = phase2_event
                    phase2_owner = True

        if pending_stop_wait:
            return await self._await_stop_and_retry(
                binding,
                user_id=user_id,
                workspace_user_id=workspace_user_id,
                on_state_observed=on_state_observed,
                attempt=_attempt,
                assets_later=assets_later,
                skills_signature=skills_signature,
                wait_by=_wait_by,
            )

        def wait_by() -> float:
            if _wait_by is not None:
                return _wait_by
            return asyncio.get_running_loop().time() + _START_DEADLINE_S

        # Wait outside the lock so a 60-300s restore cannot block other operations.
        if pending_start_wait:
            # Attach/retry applies sizing and always-on at create/restart; no extra check.
            attached = await self._await_in_flight_start(
                binding,
                user_id=user_id,
                workspace_user_id=workspace_user_id,
                on_state_observed=on_state_observed,
                attempt=_attempt,
                assets_later=assets_later,
                skills_signature=skills_signature,
                start_by=wait_by(),
            )
            return attached

        # Expensive sync is idempotent or self-guarded, so it runs outside the lock.
        _mark("setup")
        # A lazy start's Phase 2 renews the start claim until it promotes the
        # start, so it is bounded by what the claimed restart left of the
        # start's deadline: one wedged before the promotion is reverted rather
        # than renewed for good, and the whole start ends inside the wait a
        # caller gives it. Phase 2 lifts the bound at the promotion, past which
        # the start is running. One joining a start this acquire did not claim
        # waits on its owner under a bound of its own, and within the one an
        # earlier wait in this acquire set: that wait may have ended running
        # and this one found another start to join.
        if needs_deferred_sync and start_by is None:
            start_by = asyncio.get_running_loop().time() + _START_DEADLINE_S
            if _wait_by is not None and not phase2_owner:
                start_by = min(start_by, _wait_by)
        # What a join that did not end running leaves this acquire to wait in,
        # its own bound and an earlier wait's: a retry that finds another
        # start to join would otherwise wait a fresh deadline on it.
        join_by = start_by if needs_deferred_sync else None
        if _wait_by is not None:
            join_by = _wait_by if join_by is None else min(join_by, _wait_by)
        start_deadline = asyncio.timeout_at(start_by if needs_deferred_sync else None)
        try:
            async with start_deadline:
                session = await self._complete_phase2_sync(
                    binding,
                    session,
                    workspace_user_id=workspace_user_id,
                    needs_sync=needs_sync,
                    needs_deferred_sync=needs_deferred_sync,
                    phase2_owner=phase2_owner,
                    phase2_event=phase2_event,
                    mark=_mark,
                    ws_mcp_version=ws_mcp_version,
                    ws_platform_secret_version=ws_platform_secret_version,
                    skills_signature=skills_signature,
                    assets_later=assets_later,
                    start_deadline=start_deadline,
                )
        except _JoinedStartReverted:
            if _attempt > 0:
                raise
            # As a cross-worker waiter does (_await_in_flight_start): the
            # owner failed, so this acquire claims and starts it once itself.
            logger.info(
                f"Workspace {workspace_id} reverted to 'stopped' while joined "
                "to its start (prior owner failed); retrying start"
            )
            return await self._acquire_session(
                workspace_id,
                user_id=user_id,
                on_state_observed=on_state_observed,
                skills_signature=skills_signature,
                _attempt=_attempt + 1,
                assets_later=assets_later,
                _wait_by=join_by,
            )
        except _JoinedStartStarting:
            # The release lands later, the reaper reverts it or another worker
            # runs it, so wait on the row as a cross-worker waiter does.
            return await self._await_in_flight_start(
                binding,
                user_id=user_id,
                workspace_user_id=workspace_user_id,
                on_state_observed=on_state_observed,
                attempt=_attempt,
                assets_later=assets_later,
                skills_signature=skills_signature,
                start_by=wait_by() if join_by is None else join_by,
            )
        except _JoinedStartStopping:
            # As a cross-worker waiter reading 'stopping' does.
            return await self._await_stop_and_retry(
                binding,
                user_id=user_id,
                workspace_user_id=workspace_user_id,
                on_state_observed=on_state_observed,
                attempt=_attempt,
                assets_later=assets_later,
                skills_signature=skills_signature,
                wait_by=join_by,
            )

        if _session_phases:
            total = sum(_session_phases.values())
            phases = " ".join(f"{k}={v:.0f}ms" for k, v in _session_phases.items())
            if needs_deferred_sync:
                session_path = "cold_resume"
            elif _was_cached:
                session_path = "warm_sync"
            else:
                session_path = "cold_create"
            # The default log format drops `extra`, so the path, provider and
            # ids ride in the message for latency analysis.
            logger.info(
                f"[SESSION_TIMING] path={session_path} kind={binding.kind} "
                f"computer={computer_id[:8]} workspace={workspace_id[:8]} "
                f"total={total:.0f}ms ({phases})"
            )
            safe_add(
                session_path_counter,
                1,
                {"path": session_path, "provider": binding.kind},
            )
            safe_record(
                session_acquire_total_ms,
                total,
                {"session_path": session_path, "provider": binding.kind},
            )
            for _phase, _ms in _session_phases.items():
                safe_record(
                    session_acquire_phase_duration_ms,
                    _ms,
                    {
                        "phase": _phase,
                        "session_path": session_path,
                        "provider": binding.kind,
                    },
                )

        return session

    async def _await_stop_and_retry(
        self,
        binding: ComputerBinding,
        *,
        user_id: str | None,
        workspace_user_id: str | None,
        on_state_observed: Callable[[str], None] | None,
        attempt: int,
        assets_later: bool = False,
        skills_signature: str | None = None,
        wait_by: float | None = None,
    ) -> Session:
        """Let a stop finish, then acquire again from whatever state it left.

        Runs with no lock held, so the retry is a plain re-entry into
        acquisition instead of the hand-built session the in-lock version had
        to assemble for a corrected row. The stop wait has bounds of its own;
        ``wait_by`` only rides into the retry, whose start wait it bounds."""
        refuse_start(binding.computer_id)
        workspace_id = binding.workspace_id
        logger.info(f"Workspace {workspace_id} is stopping, waiting for it to finish")
        settled = False
        for _ in range(20):
            await asyncio.sleep(0.5)
            computer = await get_computer(binding.computer_id)
            if computer is None:
                raise RuntimeError(
                    f"Computer {binding.computer_id} was deleted while "
                    f"workspace {workspace_id} waited for its stop"
                )
            if computer["status"] != ComputerStatus.STOPPING:
                settled = True
                break

        if not settled:
            # The sandbox the row names now: a binding resolved before a
            # start built one names none, and would settle without probing it.
            await self._correct_stuck_stopping(self._rebound(binding, computer))

        if attempt > 0:
            # One retry only: a machine that is still stopping after a
            # correction is a state to report, not to spin on.
            computer = await get_computer(binding.computer_id)
            if computer is None:
                raise RuntimeError(
                    f"Computer {binding.computer_id} was deleted while "
                    f"workspace {workspace_id} waited for its stop"
                )
            if computer["status"] == ComputerStatus.STOPPING:
                raise RuntimeError(
                    f"Workspace {workspace_id} is still stopping after a recovery "
                    "attempt. Please wait and try again."
                )
        return await self._acquire_session(
            workspace_id,
            user_id=user_id or workspace_user_id,
            on_state_observed=on_state_observed,
            skills_signature=skills_signature,
            _attempt=attempt + 1,
            assets_later=assets_later,
            _wait_by=wait_by,
        )

    async def _correct_stuck_stopping(self, binding: ComputerBinding) -> None:
        """A process can die mid-stop, so ask the provider before trusting the row.

        The correction is the same CAS from 'stopping' that a real stop settles
        with, fenced too on the row's stamp from its own read, which is what
        keeps it from stomping a peer that has meanwhile moved the machine,
        even back to a new stop on the same sandbox. While it runs it holds the
        stop heartbeat itself, so a peer defers to it as to a live stop rather
        than correcting beside it and revoking tokens a newer start minted."""
        computer_id = binding.computer_id
        # Read before the heartbeat: the settle fences on this stamp, so a stop
        # claimed after it (on the same sandbox, after a peer's correction)
        # is never settled or revoked on a check it was not part of.
        computer = await get_computer(computer_id)
        observed = computer.get("updated_at") if computer else None
        if (
            computer is None
            or computer.get("status") != ComputerStatus.STOPPING
            or computer.get("provider_ref") != binding.provider_ref
            or not isinstance(observed, datetime)
        ):
            logger.info(
                "Computer %s is no longer the stop to correct; leaving it",
                computer_id,
            )
            return
        heartbeat = await computer_stop_heartbeat_present(computer_id)
        if heartbeat is True:
            logger.info(
                f"Computer {computer_id} is still owned by its stopper; "
                "leaving the stopping row in place"
            )
            return
        if heartbeat is None and _stop_claim_recent(observed):
            logger.info(
                "Computer %s has no readable stop heartbeat, but its durable "
                "claim is still within a live stop's bound",
                computer_id,
            )
            return
        # Taken before the correction restamps the row: a peer that reads the
        # new stamp then also sees this heartbeat and defers, and one that read
        # the old stamp fails its own hold. With Redis down (None) the stamp
        # fence and the claim's age are what stand.
        async with computer_stop_heartbeat(
            computer_id,
            max_hold_s=_STOP_HEARTBEAT_MAX_S,
            exclusive=True,
        ) as held:
            if held is False:
                logger.info(
                    "Computer %s is being stopped or corrected elsewhere; "
                    "leaving the stopping row to it",
                    computer_id,
                )
                return
            # The read above may have come just before a real stopper set its
            # heartbeat, which this failed write cannot see, and that stopper's
            # provider still says running until its stop lands.
            if held is None and _stop_claim_recent(observed):
                logger.info(
                    "Computer %s's stop heartbeat could not be taken, and its "
                    "durable claim is still within a live stop's bound",
                    computer_id,
                )
                return
            # Inside the heartbeat's hold, as a real stop is: the heartbeat
            # stops renewing past that hold, and a correction still running
            # then could revoke tokens a start after a peer's correction minted.
            deadline = asyncio.timeout(_STOP_DEADLINE_S)
            try:
                async with deadline:
                    await self._reconcile_provider_stop(binding, observed=observed)
            except TimeoutError:
                if not deadline.expired():
                    raise
                logger.warning(
                    "Computer %s's stop correction outran its %.0fs bound; "
                    "leaving the stopping row to the next one",
                    computer_id,
                    _STOP_DEADLINE_S,
                )

    async def reconcile_stopping_computer(
        self, computer_id: str
    ) -> Dict[str, Any] | None:
        """Repair an abandoned stop before an explicit start evaluates the row."""
        async with self._observed_lock(computer_id, "computer.stopping.reconcile"):
            computer = await get_computer(computer_id)
            if not computer or computer.get("status") != ComputerStatus.STOPPING:
                return computer
            await self._correct_stuck_stopping(
                self._binding_from_computer("", computer)
            )
            return await get_computer(computer_id)

    async def _owner_machine_state(
        self, binding: ComputerBinding
    ) -> RuntimeState | None:
        """The state a machine its owner brought reports; None when it does not
        answer or refuses the connection.

        Such a machine is often away for longer than a stop should wait (a
        laptop asleep, a VPS powered down), and the stop cannot reach what
        still runs there anyway. The next start finds the machine as it was
        left and carries on from there, so the stop settles without it.
        """
        provider = self._provider_for(binding)
        try:
            async with asyncio.timeout(_OWNER_MACHINE_PROBE_S):
                runtime = await provider.get(binding.provider_ref)
                return await runtime.get_state()
        except TimeoutError:
            return None
        except Exception as e:
            # A connection lost mid-read is as unanswered as one never made.
            if provider.is_host_unavailable(e) or provider.is_transient_error(e):
                return None
            # A refused login (the key line removed, a reinstall that changed
            # the host key) reaches the machine no better. Left 'stopping', the
            # row would refuse the start that shows the owner why, and the
            # remove that is their way out.
            refused = connect_failure(e)
            if refused is not None:
                logger.warning(
                    "Computer %s's machine refused the stop (%s): %s",
                    binding.computer_id,
                    refused.code,
                    refused,
                )
                return None
            raise
        finally:
            await provider.close()

    async def _settle_unanswered_stop(
        self, computer_id: str, *, observed: datetime | None = None
    ) -> None:
        if observed is not None:
            # A correction retires the session only on the stop it probed.
            observed = await self._hold_observed_stop(computer_id, observed)
            if observed is None:
                return
        logger.warning(
            f"Computer {computer_id} is on its owner's machine, which the stop "
            "could not reach; settling its stop without it"
        )
        # Its reconnect or init may be waiting on the machine that did not
        # answer, and would act on it after the row reads stopped.
        await self._retire_stuck_session(
            computer_id, reason="the stop could not reach its machine"
        )
        await self._settle_machine_stop(
            computer_id, ComputerStatus.STOPPED, observed=observed
        )

    async def _reconcile_provider_stop(
        self, binding: ComputerBinding, *, observed: datetime | None = None
    ) -> bool:
        """Keep a failed stop retryable without guessing whether the provider stopped.

        True when the machine is its owner's and could not be reached, which
        settles the stop rather than leaving it to be retried. observed is the
        stopping row's stamp a correction decided on (``_settle_machine_stop``).
        """
        computer_id = binding.computer_id
        sandbox_id = binding.provider_ref
        if not sandbox_id:
            # Nothing to probe: the stop had no sandbox to take down, so the
            # row is settled to 'stopped' and a start rebuilds from scratch.
            await self._settle_machine_stop(
                computer_id, ComputerStatus.STOPPED, observed=observed
            )
            return False
        if not binding.provider.recreatable:
            actual_state = await self._owner_machine_state(binding)
            if actual_state is None:
                await self._settle_unanswered_stop(computer_id, observed=observed)
                return True
        else:
            try:
                async with self._detached_runtime(sandbox_id, binding=binding) as runtime:
                    actual_state = await runtime.get_state()
            except SandboxGoneError as e:
                logger.warning(
                    f"Sandbox {sandbox_id} is gone for computer {computer_id} during "
                    f"stopping-state recovery ({e}); settling the row to 'stopped'"
                )
                await self._settle_machine_stop(
                    computer_id, ComputerStatus.STOPPED, observed=observed
                )
                return False

        state = actual_state.value
        logger.warning(
            f"Computer {computer_id} is stuck in 'stopping' but sandbox "
            f"{sandbox_id} is actually {state!r}; correcting the row"
        )
        # Only a settled provider state authorizes a correction; a transition in
        # flight is left to finish and be re-read on the next request. An
        # errored sandbox is settled too: no stop will ever finish on it, and
        # the start's reconnect is what recovers it or rebuilds from the backup,
        # so a row left 'stopping' would refuse that start forever. An archive
        # in progress only ends down, and one has been seen to run for days.
        if state in ("stopped", "archived", "archiving", "error"):
            await self._settle_machine_stop(
                computer_id, ComputerStatus.STOPPED, observed=observed
            )
        elif state == "running":
            if await self._settle_machine_stop(
                computer_id, ComputerStatus.RUNNING, observed=observed
            ):
                # The idle sweep reads this stamp, and a just-corrected machine
                # must not look like it has been idle for the whole stuck window.
                await update_computer_activity(computer_id)
        else:
            raise RuntimeError(
                f"Workspace {binding.workspace_id} sandbox is in transient "
                f"state {state!r}. Please wait and try again."
            )
        return False

    async def _await_in_flight_start(
        self,
        binding: ComputerBinding,
        *,
        user_id: str | None,
        workspace_user_id: str | None,
        on_state_observed: Callable[[str], None] | None,
        attempt: int,
        assets_later: bool = False,
        skills_signature: str | None = None,
        start_by: float | None = None,
    ) -> Session:
        """Wait outside the machine lock so archived restores cannot block other ops.

        start_by (loop clock) bounds this wait and every one the acquire it
        re-enters makes."""
        refuse_start(binding.computer_id)
        workspace_id = binding.workspace_id
        deadline = asyncio.timeout_at(start_by)
        try:
            async with deadline:
                ws_done = await self._wait_for_start_completion(workspace_id)
        except TimeoutError as e:
            if not deadline.expired():
                raise
            # The error the wait's own limit raises, so callers classify a
            # wait run out the same way whichever limit ended it.
            raise RuntimeError(
                f"Workspace {workspace_id} stuck in 'starting' past its start "
                "deadline"
            ) from e
        wait_status = ws_done["status"]
        if wait_status == "running":
            # Through the acquire again rather than an attach of its own: a
            # sibling's attach on this worker may have initialized the shared
            # session first, and the acquire then still syncs this workspace
            # (its skills, tool view and cooldown), on its warm path or as an
            # attach that found the session initialized. A running row goes
            # straight to one of those, and a stop that wins meanwhile is
            # waited out there.
            return await self._acquire_session(
                workspace_id,
                user_id=user_id,
                on_state_observed=on_state_observed,
                skills_signature=skills_signature,
                _attempt=attempt,
                assets_later=assets_later,
                _wait_by=start_by,
            )
        if wait_status == "stopped" and attempt == 0:
            # Retry full acquisition once to reuse claim, sync and promotion after owner failure.
            logger.info(
                f"Workspace {workspace_id} reverted to 'stopped' "
                "(prior owner failed); retrying start"
            )
            return await self._acquire_session(
                workspace_id,
                user_id=user_id,
                on_state_observed=on_state_observed,
                skills_signature=skills_signature,
                _attempt=attempt + 1,
                assets_later=assets_later,
                _wait_by=start_by,
            )
        if wait_status == "stopping":
            # The owner promoted and then a stop won before this read.
            return await self._await_stop_and_retry(
                binding,
                user_id=user_id,
                workspace_user_id=workspace_user_id,
                on_state_observed=on_state_observed,
                attempt=attempt,
                assets_later=assets_later,
                skills_signature=skills_signature,
                wait_by=start_by,
            )
        raise RuntimeError(
            f"Workspace {workspace_id} ended start in unexpected "
            f"status '{wait_status}' after waiting"
        )

    async def _complete_phase2_sync(
        self,
        binding: ComputerBinding,
        session: Session | None,
        *,
        workspace_user_id: str | None,
        needs_sync: bool,
        needs_deferred_sync: bool,
        phase2_owner: bool,
        phase2_event: Optional[asyncio.Event],
        mark: Callable[[str], None],
        ws_mcp_version: int | None = None,
        ws_platform_secret_version: int | None = None,
        skills_signature: str | None = None,
        assets_later: bool = False,
        start_deadline: asyncio.Timeout | None = None,
    ) -> Session | None:
        """Sync outside the machine lock; operations are idempotent or self-guarded.

        Same-worker waiters coalesce on phase2_event but trust the DB after waking.
        Promote lazy starts only when fully ready; revert failures to stopped so
        callers never receive a half-ready session. For a turn's acquire, ready
        is the folder restored: its asset sync follows in a catch-up
        (``_catch_up.py``), whose failure leaves the computer running."""
        workspace_id = binding.workspace_id
        computer_id = binding.computer_id
        machine = self._machine(computer_id)
        if needs_sync and session and session.sandbox:
            if not phase2_owner:
                if phase2_event is None:
                    # A non-owner without a gate has nothing to wait on, which
                    # only the caller's own bookkeeping can produce.
                    raise RuntimeError(
                        f"Phase 2 for workspace {workspace_id} has no gate to "
                        "wait on and does not own one"
                    )
                try:
                    # A deferred start's owner may promote at any point in
                    # its deadline, which the caller's bound already holds
                    # this wait to; an ordinary sync is waited on briefly.
                    await asyncio.wait_for(
                        phase2_event.wait(),
                        timeout=None if needs_deferred_sync else self.start_wait_timeout,
                    )
                except asyncio.TimeoutError:
                    logger.warning(
                        "Phase 2 wait timed out for workspace %s after %.0fs",
                        workspace_id,
                        self.start_wait_timeout,
                    )
                mark("phase2_wait")
                # Trust the owner's DB status; its cache may remain stale or half-initialized
                # after failure.
                ws_after = await db_get_workspace(workspace_id)
                active = self._cached_session(computer_id)
                if (
                    ws_after is not None
                    and ws_after["status"] == "running"
                    and active is not None
                    and self._session_sandbox_id(active) == ws_after.get("sandbox_id")
                ):
                    # The start it joined is done, so what follows is this
                    # acquire's own sync, which the wait's bound must not fail,
                    # as the owner lifts it at its promotion.
                    if start_deadline is not None:
                        start_deadline.reschedule(None)
                    version = int(ws_after.get("mcp_config_version") or 0)
                    resolved_mcp = await self._apply_session_mcp(
                        binding,
                        workspace_user_id,
                        active,
                        ws_version=version,
                    )
                    self._freeze_tool_view(computer_id, workspace_id, active)
                    skills_stale = (
                        skills_signature is not None
                        and active.skills_signature != skills_signature
                    )
                    if resolved_mcp is not None or skills_stale:
                        # A turn that waited on another's start is still a
                        # turn: its sync is handed over like the owner's.
                        await self._sync_or_catch_up(
                            binding,
                            workspace_user_id,
                            active,
                            later=self._catches_up_later(binding, active, assets_later),
                            what="warm",
                            link_source="warm_skills_changed" if skills_stale else "warm_mcp_changed",
                            skills_signature=skills_signature,
                            mark=mark,
                        )
                    if resolved_mcp is not None:
                        view = self.tool_view(active, workspace_id)
                        self._kick_mcp_discovery(
                            binding,
                            workspace_user_id,
                            active,
                            self._servers_needing_discovery(
                                active,
                                resolved_mcp,
                                workspace_id=workspace_id,
                            ),
                            view.mcp_config_version or 0,
                        )
                    self._record_sync(computer_id, workspace_id)
                    return active
                message = (
                    f"Workspace {workspace_id} did not reach 'running' here after "
                    f"Phase 2 (status={ws_after['status'] if ws_after else 'deleted'})"
                )
                if ws_after is not None and ws_after["status"] == "stopped":
                    raise _JoinedStartReverted(message)
                if ws_after is not None and ws_after["status"] == "stopping":
                    raise _JoinedStartStopping(message)
                if ws_after is not None and ws_after["status"] in (
                    "starting",
                    "running",
                ):
                    raise _JoinedStartStarting(message)
                raise RuntimeError(message)

            # A stop empties the session, so the sandbox is what says whether
            # this one still holds what this Phase 2 synced.
            synced_sandbox = session.sandbox
            heartbeat_stack = AsyncExitStack()
            # A lazy start's attach, recorded at its restore on the strength
            # of the catch-up it is handed to after the promotion.
            attach_key = None
            if needs_deferred_sync and machine.pending_lazy_sync:
                # Its claim, which this Phase 2's writes fence on, whichever
                # acquire took it.
                binding = replace(binding, start_claim=machine.lazy_start_claim)
                await heartbeat_stack.enter_async_context(
                    self._computer_start_heartbeat(computer_id, binding.start_claim)
                )
            try:
                # Reclaim outside the Phase 1 lock to avoid blocking other operations during
                # reprovision. Entitlement checks overlap background start; Phase 2 gates
                # return so callers never receive the outsized sandbox.
                if (
                    needs_deferred_sync
                    and workspace_user_id
                    and machine.pending_tier_recheck
                ):
                    reclaimed = await self._maybe_reclaim_lazy_tier(
                        binding, workspace_user_id, session
                    )
                    if reclaimed is not None:
                        mark("tier_reclaim")
                        if not binding.provider.copies_disk:
                            return reclaimed
                        # Reconnected and promoted, not provisioned: what is
                        # left is what follows a start forced to a full init.
                        session, synced_sandbox = reclaimed, reclaimed.sandbox
                        needs_deferred_sync = False
                        binding = replace(
                            self._rebound(binding, await get_computer(computer_id)),
                            start_claim=None,
                        )
                        if start_deadline is not None:
                            start_deadline.reschedule(None)

                # A deferred start's reconnect may outlast the usual readiness
                # wait (an archived restore alone has 300 s), and reverting
                # the row while it still boots invites a second start, so it
                # is waited on for as long as the start's deadline allows.
                await session.sandbox.ensure_sandbox_ready(
                    timeout=None if needs_deferred_sync else READY_WAIT_S
                )
                mark("sandbox_ready")

                # Resync before MCP/assets so warm and always-on sandboxes receive secret
                # rollouts within one cooldown; the session stamp makes unchanged sync free.
                await self._apply_session_platform_secret(
                    binding, session, ws_version=ws_platform_secret_version
                )
                mark("platform_secret")

                # Install before asset sync so codegen sees the effective MCP registry.
                # Piggyback ws_mcp_version to avoid extra reads for unchanged configs.
                _t_resolve = time.time()
                resolved_mcp = await self._apply_session_mcp(
                    binding,
                    workspace_user_id,
                    session,
                    ws_version=ws_mcp_version,
                )
                self._freeze_tool_view(computer_id, workspace_id, session)
                mcp_changed = resolved_mcp is not None
                if mcp_changed:
                    view = self.tool_view(session, workspace_id)
                    logger.info(
                        "[ASSET_SYNC] workspace_id=%s mcp_resolve=%.0fms version=%s",
                        workspace_id,
                        (time.time() - _t_resolve) * 1000,
                        view.mcp_config_version,
                    )
                    mark("mcp_resolve")

                skills_changed = (
                    skills_signature is not None
                    and session.skills_signature != skills_signature
                )
                # A turn's acquire returns ahead of the asset sync and the
                # skill links, which only what its agent runs on the computer
                # reads; see _catch_up.py.
                later = self._catches_up_later(binding, session, assets_later)
                if needs_deferred_sync:
                    logger.debug(
                        f"Completing deferred sync for lazy-init workspace {workspace_id}"
                    )
                    if later:
                        attach_key = await self._restore_and_claim(binding, session)
                        mark("file_restore")
                    else:
                        delivered = await self._sync_restore_and_reconcile(
                            binding,
                            workspace_user_id,
                            session,
                            source="lazy_phase2",
                            mark=mark,
                        )
                        if delivered and skills_signature is not None:
                            session.skills_signature = skills_signature
                    # Defer interval writes until ready to avoid racing archived startup.
                    # An auto-stop hiccup must not revert an otherwise healthy start.
                    # Re-read the machine rather than the binding frozen at turn
                    # start, and the machine rather than the project: always-on
                    # and the sandbox id are the computer's, and the workspace
                    # columns are shadows of them.
                    # Publish running only after readiness, assets and files are complete, so
                    # SSE close means usable. Only the claim this Phase 2 took: a
                    # non-lazy start promoted already and took none, and the
                    # machine's flag may by now be a replacement start's.
                    if binding.start_claim is not None:
                        await self._publish_workspace_running_with_current_always_on(
                            binding,
                            session,
                            fallback_sandbox_id=binding.provider_ref,
                        )
                        # Promoted: from here a deadline or an error must not
                        # revert a computer other workers may already be using,
                        # and a recovery binds as any other, the claim gone.
                        # Only its own: a stop and a restart during the
                        # publish's awaits may have put the next start's here.
                        if machine.lazy_start_claim == binding.start_claim:
                            machine.lazy_start_claim = None
                        binding = replace(binding, start_claim=None)
                        if start_deadline is not None:
                            start_deadline.reschedule(None)
                        await update_workspace_activity(workspace_id, use=use_now())
                        # After the promotion, so the start is usable first.
                        self._queue_reconnect_syncs_soon(
                            computer_id, session.sandbox, opened=workspace_id
                        )
                    if later:
                        # After the promotion as well: a catch-up that fails
                        # leaves a running computer on the files it had, as a
                        # warm one's failed sync does, never a reverted start.
                        await self._sync_or_catch_up(
                            binding,
                            workspace_user_id,
                            session,
                            later=True,
                            what="start",
                            link_source="lazy_phase2",
                            skills_signature=skills_signature,
                            attach_key=attach_key,
                            mark=mark,
                        )
                        attach_key = None
                elif (
                    mcp_changed
                    or skills_changed
                    or self._sync_owed(computer_id, workspace_id)
                ):
                    # Warm sessions still need changed MCP wrappers or skills
                    # uploaded; manifest diffs bound that work without
                    # repeating restore or promotion. The upload only fills
                    # the shared directory, and this workspace reaches a
                    # shared skill through a link the pass lays: without it a
                    # skill added or switched back on is listed this turn but
                    # cannot be read. A workspace server switch also changes
                    # its links without changing the shared upload signature.
                    # Retry both steps if an earlier sync was interrupted.
                    await self._sync_or_catch_up(
                        binding,
                        workspace_user_id,
                        session,
                        later=later,
                        what="warm",
                        link_source=(
                            "warm_skills_changed" if skills_changed
                            else "warm_mcp_changed" if mcp_changed
                            else "warm_retry"
                        ),
                        skills_signature=skills_signature,
                        mark=mark,
                    )

                # Keep up-to-30s discovery off the turn and lock; completion syncs new wrappers.
                if resolved_mcp is not None:
                    view = self.tool_view(session, workspace_id)
                    needing = self._servers_needing_discovery(
                        session, resolved_mcp, workspace_id=workspace_id
                    )
                    self._kick_mcp_discovery(
                        binding,
                        workspace_user_id,
                        session,
                        needing,
                        view.mcp_config_version or 0,
                    )

                self._record_sync(computer_id, workspace_id)
            except SandboxGoneError as e:
                logger.warning(
                    f"Sandbox gone for workspace {workspace_id} during "
                    f"Phase 2: {e}. Recovering."
                )
                # The clear below forgets this start's claim, which a failed
                # recovery must still release or the row waits on the reaper.
                lost_claim = binding.start_claim
                # Phase 2 can race replacement. Check identity here and across cleanup
                # awaits via evict_session, or a healthy replacement could be destroyed.
                # A stop empties the session before it is dropped, so both say
                # whether this Phase 2 still owns what a clear would delete.
                owns = (
                    self._cached_session(computer_id) is session
                    and session.sandbox is synced_sandbox
                )
                what = f"release computer {computer_id}'s start claim"
                if owns:
                    try:
                        # Inside the try: a cancel during the teardown must
                        # still hand the claim back, which the clear forgot.
                        await self._clear_session(computer_id, evict_session=session)
                        async with self._acquire_machine_lock(computer_id):
                            existing = self._cached_session(computer_id)
                            pending = self._machine(computer_id).lazy_start_claim
                            # A lazy restart during the clear is pending on
                            # its own claim: as below, not this Phase 2's to
                            # hand out or recover.
                            owns = existing is None or pending in (None, lost_claim)
                            if owns:
                                # Another request may have recovered while this
                                # one waited for the lock.
                                if (
                                    existing
                                    and existing.sandbox
                                    and existing.sandbox.is_ready()
                                ):
                                    return existing
                                return await self._recover_sandbox(
                                    binding,
                                    workspace_user_id,
                                    self._core_config_for(binding),
                                    outage_since=host_outage_of(e),
                                )
                    except BaseException as recovery_error:
                        if lost_claim is not None:
                            # A recovery that bound, here or on another worker,
                            # took the row out of this claim's 'starting'.
                            await settle_claim(
                                self._release_start(
                                    computer_id, lost_claim, failure=recovery_error
                                ),
                                what=what,
                            )
                        raise
                # Gone is this Phase 2's sandbox, not the newer start's: hand
                # back its own claim and leave that start alone. A cancel
                # during the settling release reaches the caller as a cancel,
                # the release still running.
                if lost_claim is not None:
                    await settle_claim(
                        self._release_start(computer_id, lost_claim, failure=e),
                        what=what,
                    )
                # Not the newer start's session to hand out: this workspace
                # never synced onto it, and that start may not have promoted.
                # A retry joins or finds it.
                raise SandboxTransientError(
                    f"Computer {computer_id} moved on while workspace "
                    f"{workspace_id} synced it"
                ) from e
            except LayoutMigrationError as e:
                await self._revert_unpromoted_lazy_start(binding, failure=e)
                raise
            except SandboxTransientError as e:
                # Failed initialization needs eviction; post-init transients leave a healthy
                # sandbox and can retry later.
                if synced_sandbox.has_failed():
                    logger.warning(
                        f"Phase 2 init exhausted retries for {workspace_id}: "
                        f"{e}. Clearing session for fresh recovery."
                    )
                    # Revert on this Phase 2's own claim. Guard identity here and across
                    # cleanup awaits so a concurrent replacement survives.
                    await self._revert_unpromoted_lazy_start(binding, failure=e)
                    if (
                        self._cached_session(computer_id) is session
                        and session.sandbox is synced_sandbox
                    ):
                        await self._clear_session(computer_id, evict_session=session)
                    raise
                logger.warning(
                    f"Phase 2 sync transient for workspace {workspace_id} "
                    f"(will retry next request): {e}"
                )
                # This Phase 2's own unpromoted start, never the machine's
                # flag, which a replacement start may have set.
                was_unpromoted_lazy = binding.start_claim is not None
                await self._revert_unpromoted_lazy_start(binding, failure=e)
                if (
                    was_unpromoted_lazy
                    or self._cached_session(computer_id) is not session
                    or not synced_sandbox.is_ready()
                ):
                    # Returning a healthy sandbox after reverting its row to stopped lets
                    # another worker claim and spawn a duplicate; force clean
                    # reacquisition. Nor a session this worker no longer holds,
                    # which a failed tier reclaim leaves on a destroyed sandbox,
                    # nor one still not ready, which resolved no servers for its
                    # turn.
                    raise
                # An already-running sandbox remains usable; retry periodic sync next request.
            except asyncio.CancelledError:
                # CancelledError bypasses Exception handlers. Shield reversion so cancellation
                # cannot strand starting; reap_stuck_starting_workspaces is the backstop if
                # the event loop dies before the DB write.
                revert = asyncio.create_task(
                    self._revert_unpromoted_lazy_start(binding)
                )
                try:
                    await asyncio.shield(revert)
                except asyncio.CancelledError:
                    pass
                raise
            except Exception as e:
                logger.warning(f"Phase 2 sync failed for workspace {workspace_id}: {e}")
                # This Phase 2's own unpromoted start, never the machine's
                # flag, which a replacement start may have set.
                was_unpromoted_lazy = binding.start_claim is not None
                await self._revert_unpromoted_lazy_start(binding, failure=e)
                if (
                    was_unpromoted_lazy
                    or self._cached_session(computer_id) is not session
                    or not synced_sandbox.is_ready()
                ):
                    # Never return a half-synced sandbox whose row was reverted to
                    # stopped, nor one this worker no longer holds or that never
                    # came up; raise so the caller reclaims cleanly.
                    raise
                # An already-running sandbox remains usable; retry periodic sync next request.
            finally:
                if attach_key is not None:
                    # The start ended between its restore and the hand-over.
                    self._projects_attached.pop(attach_key, None)
                await heartbeat_stack.aclose()
                # Wake waiters without evicting a newer caller's event from the registry.
                self._release_phase2_gate(computer_id, phase2_event)
            if session.sandbox is not synced_sandbox:
                # A stop, and perhaps a restart, took the session meanwhile:
                # this Phase 2 never waited on or restored what it holds now.
                # The revert is fenced on its claim, a no-op past the stop.
                await self._revert_unpromoted_lazy_start(binding)
                raise SandboxTransientError(
                    f"Computer {computer_id} was stopped while workspace "
                    f"{workspace_id} synced it"
                )
        elif phase2_owner and phase2_event is not None:
            # Concurrent stop may remove the sandbox after gate installation. Release
            # the orphaned gate or waiters exhaust start_wait_timeout with no owner.
            self._release_phase2_gate(computer_id, phase2_event)

        return session

    def _release_phase2_gate(
        self, computer_id: str, phase2_event: Optional[asyncio.Event]
    ) -> None:
        """Wake waiters without evicting a newer caller's event from the registry."""
        if phase2_event is None:
            return
        phase2_event.set()
        machine = self._machine_if_known(computer_id)
        if machine is not None and machine.phase2_event is phase2_event:
            machine.phase2_event = None

    async def _revert_unpromoted_lazy_start(
        self, binding: ComputerBinding, *, failure: BaseException | None = None
    ) -> None:
        """Release failed lazy-start claims so other workers can retry immediately.

        Waiters otherwise spend start_wait_timeout on a stranded starting row.
        Only an unpromoted lazy start holds a claim to release, and only such
        a start records *failure* as the machine's. The claim is the one Phase
        2 took onto its binding, never the machine's at cleanup: by then a stop
        and restart on this worker may have put a replacement start's there."""
        if binding.start_claim is None:
            return
        await self._release_start(
            binding.computer_id, binding.start_claim, failure=failure
        )

    async def _publish_workspace_running_with_current_always_on(
        self,
        binding: ComputerBinding,
        session: Session,
        *,
        fallback_sandbox_id: str | None = None,
    ) -> None:
        """Apply always-on and publish running with a CAS on the value applied,
        and on the start's claim when the binding carries one."""
        computer_id = binding.computer_id
        runtime = (
            getattr(session.sandbox, "runtime", None) if session.sandbox else None
        )
        for _ in range(3):
            fresh = await get_computer(computer_id)
            if fresh is None:
                raise SandboxTransientError(
                    f"Computer {computer_id} disappeared while starting"
                )
            current_always_on = bool(fresh.get("is_always_on"))
            current_ref = fresh.get("provider_ref") or fallback_sandbox_id
            if current_ref:
                await self._apply_autostop_for_always_on(
                    current_ref,
                    enabled=current_always_on,
                    runtime=runtime,
                    binding=replace(binding, is_always_on=current_always_on),
                )
            published = await update_workspace_status(
                workspace_id=binding.workspace_id,
                status="running",
                expected_computer_always_on=current_always_on,
                start_claim=binding.start_claim,
            )
            if published is not None:
                return
        raise SandboxTransientError(
            f"Computer {computer_id} changed while finishing its start"
        )

    async def _reread_suspected_split(
        self, binding: ComputerBinding
    ) -> tuple[ComputerBinding, Dict[str, Any]]:
        """Read both rows again, taking the two refs from one statement.

        The binding is resolved before the machine lock and the row under it,
        so a recover's bind landing between the reads looks like a split, and
        rebuilding on it makes a sandbox the bind fence refuses. Any two
        separate reads can straddle a bind the same way, so only the joined
        identity read decides the refs; the full rows supply the rest."""
        workspace_id = binding.workspace_id
        identity = await db_get_workspace_identity(workspace_id)
        computer = await get_computer(binding.computer_id)
        row = await db_get_workspace(workspace_id)
        if identity is None or computer is None or row is None:
            raise SandboxTransientError(
                f"Workspace {workspace_id} or its computer went away while attaching"
            )
        fresh = replace(
            self._rebound(binding, computer),
            provider_ref=identity.get("provider_ref"),
        )
        return fresh, {**row, "sandbox_id": identity.get("sandbox_id")}

    async def _attach_running_session(
        self,
        binding: ComputerBinding,
        workspace: Dict[str, Any],
        workspace_user_id: str | None,
        on_state_observed: Callable[[str], None] | None,
        mark: Callable[[str], None],
        skills_signature: str | None = None,
        assets_later: bool = False,
    ) -> tuple[Session, bool]:
        """The caller must hold the machine's _observed_lock.

        A false did_init requires Phase 2 sync of the already-initialized session."""
        workspace_id = binding.workspace_id
        computer_id = binding.computer_id
        # Ahead of the handle, which takes its tier from the binding.
        sandbox_id = workspace.get("sandbox_id")
        if (
            binding.provider_ref is not None
            and sandbox_id is not None
            and binding.provider_ref != sandbox_id
        ):
            binding, workspace = await self._reread_suspected_split(binding)
            sandbox_id = workspace.get("sandbox_id")
        core_config = self._core_config_for(binding)
        session = self._session_handle(binding, core_config)
        did_init = False

        # A joining project with no ref adopts its running machine's ref; rebuilding
        # would disrupt siblings already using that sandbox.
        if sandbox_id is None and binding.provider_ref is not None:
            await adopt_computer_sandbox_into_workspaces(computer_id)
            sandbox_id = binding.provider_ref
            workspace = {**workspace, "sandbox_id": sandbox_id}

        # A computer CAS can win while its shadow fails and the loser deletes its
        # sandbox. Conflicting refs require recreation, not a guessed reconnect,
        # except on a machine that is never replaced: there the computer's ref
        # is the machine, and the workspace's copy is only behind.
        if (
            binding.provider_ref is not None
            and binding.provider_ref != sandbox_id
            and not binding.provider.recreatable
        ):
            logger.warning(
                f"Computer/workspace binding is split for {workspace_id} "
                f"(computer={binding.provider_ref}, workspace={sandbox_id}); "
                "reconnecting to the computer's machine",
                extra={"workspace_id": workspace_id},
            )
            sandbox_id = binding.provider_ref
            workspace = {**workspace, "sandbox_id": sandbox_id}
        if binding.provider_ref is not None and binding.provider_ref != sandbox_id:
            logger.warning(
                f"Computer/workspace binding is split for {workspace_id} "
                f"(computer={binding.provider_ref}, workspace={sandbox_id}); "
                "recreating the sandbox",
                extra={"workspace_id": workspace_id},
            )
            # A recover outside the machine lock (a tier reclaim, a spec change)
            # can publish its session while this cleanup awaits.
            await self._clear_session(computer_id, evict_session=session)
            recovered = await self._recover_sandbox(
                binding, workspace_user_id, core_config
            )
            return recovered, True

        # Another worker may have stopped or replaced the sandbox a connected
        # handle here is on, and caching it again would skip reconnecting.
        if session._initialized:
            stale_reason = self._identity_is_stale(binding, session, dict(workspace))
            if stale_reason is not None:
                logger.warning(
                    f"Discarding stale SessionManager session for "
                    f"{workspace_id} on attach ({stale_reason})",
                    extra={"workspace_id": workspace_id, "reason": stale_reason},
                )
                await self._retire_session(computer_id, session, reason=stale_reason)
                safe_add(session_path_counter, 1, {"path": "stale_reattach"})
                session = self._session_handle(binding, core_config)

        if not session._initialized:
            # The reconnect starts a sandbox its provider stopped, as a start
            # does, so the idle clock restarts here as it does there. Without
            # it, a machine opened after a long gap and not yet typed in reads
            # idle since that gap, and the idle sweep stops it under the user.
            # Stamped ahead of the reconnect, which can take minutes on an
            # archived sandbox, and only while the row reads running, so of
            # this attach and a stop claimed on another worker exactly one goes
            # ahead. That makes the stamp the fence, so a write that fails
            # fails the attach before anything is built rather than letting it
            # reconnect unfenced.
            if not await (
                fence_running_computer(computer_id)
                if attaching_only()
                else stamp_running_computer(computer_id, use=use_now())
            ):
                raise _MachineLeftRunning(computer_id)
            try:
                await session.initialize(
                    sandbox_id=sandbox_id,
                    on_state_observed=on_state_observed,
                )
            except SandboxGoneError as e:
                await self._clear_session(computer_id)
                logger.warning(
                    f"Sandbox {sandbox_id} unavailable for workspace "
                    f"{workspace_id} ({e}). Creating fresh sandbox."
                )
                recovered = await self._recover_sandbox(
                    binding,
                    workspace_user_id,
                    core_config,
                    outage_since=host_outage_of(e),
                )
                return recovered, True
            mark("session_initialize")

            # Apply the secret rollout before any further work in the reattached sandbox.
            await self._apply_session_platform_secret(
                binding,
                session,
                ws_version=int(workspace.get("platform_secret_version") or 0),
            )
            mark("platform_secret")

            # initialize builds when no ref exists. Bind that sandbox or every next
            # request sees NULL as stale, retires it and leaks another billed sandbox.
            live_sandbox_id = self._session_sandbox_id(session)
            if live_sandbox_id and live_sandbox_id != sandbox_id:
                from src.server.services.platform_secret_rollout import (
                    certify_platform_secrets,
                )

                # Resync above enables certification; certify before any row names this sandbox.
                secret_version = await certify_platform_secrets(
                    core_config, runtime=session.sandbox.runtime, kind=binding.kind
                )
                bound = await self._bind_machine_identity(
                    binding,
                    sandbox_id=live_sandbox_id,
                    expected_previous_sandbox_id=sandbox_id,
                    platform_secret_version=secret_version,
                )
                if bound is None:
                    # A losing provision is billed and unreferenced; destroy it before retrying attach.
                    logger.warning(
                        f"Lost the sandbox-identity race for {workspace_id} on "
                        f"attach; discarding our sandbox {live_sandbox_id}",
                        extra={
                            "workspace_id": workspace_id,
                            "sandbox_id": live_sandbox_id,
                        },
                    )
                    await self._clear_session(computer_id, evict_session=session)
                    raise SandboxIdentityLostError(workspace_id, live_sandbox_id)
                workspace = bound
                mark("bind_attached_sandbox")

            # Install before asset sync so codegen includes user-server wrappers.
            ws_version = (
                int(workspace.get("mcp_config_version") or 0)
                if workspace.get("mcp_config_version") is not None
                else 0
            )
            resolved_mcp = await self._apply_session_mcp(
                binding, workspace_user_id, session, ws_version=ws_version
            )
            self._freeze_tool_view(computer_id, workspace_id, session)

            # A turn's acquire hands the sync over once the session is cached
            # (below), and leaves the skill links to the attach that follows
            # every acquire, which hands them over too.
            later = self._catches_up_later(binding, session, assets_later)
            if later:
                mark("mcp_resolve")
            else:
                await self._sync_sandbox_assets(
                    binding,
                    workspace_user_id,
                    session.sandbox,
                    reusing_sandbox=sandbox_id is not None,
                )
                mark("cold_asset_sync")

                await self._reconcile_skills(
                    binding.workspace_id,
                    workspace_user_id,
                    session.sandbox,
                    source="attach_running",
                )
                mark("skill_reconcile")

            # Cache before discovery or its liveness gate exits permanently. Unwind
            # this publication if migration later fails.
            self._put_session(computer_id, session, workspace_id=workspace_id)

            try:
                if resolved_mcp is not None:
                    view = self.tool_view(session, workspace_id)
                    self._kick_mcp_discovery(
                        binding,
                        workspace_user_id,
                        session,
                        self._servers_needing_discovery(
                            session,
                            resolved_mcp,
                            workspace_id=workspace_id,
                        ),
                        view.mcp_config_version or 0,
                    )

                migrated = await self._maybe_migrate_sandbox(
                    binding,
                    workspace_user_id,
                    session,
                    workspace,
                )
                if migrated is not None:
                    session = migrated
            except Exception:
                self._cancel_mcp_discovery(computer_id)
                if self._cached_session(computer_id) is session:
                    self._drop_session(computer_id)
                raise
            if later and migrated is None:
                # A migration built its sandbox with everything on it. The
                # links are the attach's that follows, unless this worker
                # recorded it before it let go of the session: that attach
                # lays none, so the sync's own pass does.
                recorded = self._attached(
                    binding, (workspace_id, self._session_sandbox_id(session))
                )
                await self._sync_or_catch_up(
                    binding,
                    workspace_user_id,
                    session,
                    later=True,
                    what="attach_running",
                    link_source="attach_running" if recorded else None,
                    skills_signature=skills_signature,
                )
            did_init = True
            self._on_session_attached(computer_id, session, resumed=False)

        self._put_session(computer_id, session, workspace_id=workspace_id)
        return session, did_init

    async def _settle_own_machine_dial(
        self, binding: ComputerBinding, exc: BaseException, dialed: Dict[str, Any]
    ) -> None:
        """Stop a running machine of the user's own that the attach could not
        use, as its connection would say (``own_machine_status``). The failure
        lands with the stop, so the stopped frame finds it. Best effort: the
        attach's own failure is what its caller gets.
        """
        failure = away_failure(
            exc,
            kind=binding.kind,
            tunneled=bool(
                tunnel_of({"kind": binding.kind, "provider_config": binding.provider_config})
            ),
        )
        if failure is None:
            return
        try:
            # Only on the machine as it was dialed: a repair that re-pointed
            # the computer, or took its folder back, and started it meanwhile
            # is not stopped for it.
            stopped = await mark_away(
                binding.computer_id,
                expected=ComputerStatus.RUNNING,
                failure=failure,
                guard=same_machine(
                    binding.root_dir, binding.provider_config, stopped_at=dialed.get("stopped_at")
                ),
            )
        except Exception:
            logger.warning(
                "Could not stop computer %s after its machine failed (%s)",
                binding.computer_id,
                failure["code"],
                exc_info=True,
            )
            return
        if stopped is not None:
            logger.info(
                "Computer %s stopped: its machine failed with %s",
                binding.computer_id,
                failure["code"],
            )

    async def _claim_and_restart(
        self,
        binding: ComputerBinding,
        workspace_user_id: str | None,
        on_state_observed: Callable[[str], None] | None,
        *,
        from_status: str,
        start_by: float,
    ) -> Optional[tuple[ComputerBinding, Dict[str, Any], Session]]:
        """Revert failed start claims so waiters need not exhaust the 300s timeout.

        ``start_by`` is the start's deadline on the loop clock, which its
        Phase 2 shares, as it does the binding and workspace row handed back:
        what the claim read. That binding names no claim, which a lazy start's
        Phase 2 takes from the machine and a start that promoted no longer
        holds."""
        refuse_start(binding.computer_id)
        workspace_id = binding.workspace_id
        claim = await self._claim_machine_for_start(binding, from_status=from_status)
        if claim is None:
            return None
        binding, claimed = claim
        claimed_computer_id = binding.computer_id

        def _observe_and_broadcast(state: str) -> None:
            if on_state_observed is not None:
                on_state_observed(state)
            # Only the claim winner observes archived state; publish it so losing
            # workers and /events consumers can show the slow-restore spinner.
            if state == "archived":
                task = asyncio.create_task(
                    publish_status_change(
                        workspace_id,
                        "starting",
                        computer_id=claimed_computer_id,
                        extra={"sandbox_state": state},
                    )
                )
                self._status_publish_tasks.add(task)
                task.add_done_callback(self._status_publish_tasks.discard)

        try:
            logger.info(f"Restarting workspace {workspace_id} (claimed for start)")
            # Renewed for as long as the restart runs: a first build, a rebuild
            # from backup or a reconnect waiting out a slow boot can each take
            # minutes (a first build on a slow link took 482 s in production),
            # and an unrenewed claim ages past the reaper's threshold, so other
            # workers' waiters read the start as abandoned. Bounded, so a
            # restart wedged on a call that never answers is reverted below
            # rather than held as a live start until the worker restarts.
            async with self._computer_start_heartbeat(
                claimed_computer_id, binding.start_claim
            ), asyncio.timeout_at(start_by):
                session = await self._restart_workspace(
                    binding,
                    claimed,
                    user_id=workspace_user_id,
                    lazy_init=True,
                    on_state_observed=_observe_and_broadcast,
                )
                return replace(binding, start_claim=None), claimed, session
        except (Exception, asyncio.CancelledError) as e:
            # Do not mask the start error if revert fails; waiters still have the 300s timeout.
            # CancelledError included: a dropped SSE client mid-provision must
            # not leave the claim standing for every sibling on the machine.
            # Shielded, so a cancel cannot skip the release, and bounded, since
            # the machine lock is held. Only a row still this claim's: a
            # restart publishes running before it returns, and other workers
            # may be on it once it has.
            await settle_claim(
                self._release_start(claimed_computer_id, binding.start_claim, failure=e),
                what="release the restart's start claim",
            )
            raise

    async def _wait_for_start_completion(
        self,
        workspace_id: str,
        max_wait_s: float | None = None,
        poll_interval_s: float | None = None,
    ) -> Dict[str, Any]:
        """Subscribe before rereading the DB to close the missed-publish race.

        Read the machine id first to select its channel; rebinding or dropped
        messages degrade to 30s DB rereads. Redis failure falls back to DB polling
        with exponential backoff from 0.5s to a 2s cap."""
        timeout = self.start_wait_timeout if max_wait_s is None else max_wait_s
        base_interval = (
            self.start_wait_poll_interval
            if poll_interval_s is None
            else poll_interval_s
        )
        max_interval = max(base_interval, 2.0)
        began = time.monotonic()
        deadline = began + timeout

        # Publishers key on workspaces.computer_id. A computers join can hide that
        # row behind a fence and incorrectly select a different channel.
        prior = await db_get_workspace(workspace_id)
        computer_id = prior.get("computer_id") if prior else None

        async def ended() -> Optional[Dict[str, Any]]:
            """The row once the start has ended; None while it still starts."""
            workspace = await db_get_workspace(workspace_id)
            if not workspace:
                raise ValueError(
                    f"Workspace {workspace_id} not found while waiting for start"
                )
            if workspace["status"] == "error":
                raise RuntimeError(f"Workspace {workspace_id} failed to start")
            return None if workspace["status"] == "starting" else workspace

        async with subscribe_to_status(
            workspace_id, computer_id=computer_id
        ) as wait_for_notify:
            # Subscribe before rereading so a racing publish cannot be missed.
            if (done := await ended()) is not None:
                return done

            interval = base_interval
            cap = began + max(timeout, _START_DEADLINE_S)
            claim_live = False
            while (remaining := deadline - time.monotonic()) > 0:
                if wait_for_notify is not None:
                    # Bound missed-publish latency with a 30s DB reread.
                    kind, _payload = await wait_for_notify(min(remaining, 30.0))
                    if kind == "error":
                        # Broken pub/sub returns immediately; fall back to polling to avoid busy-spin reads.
                        wait_for_notify = None
                else:
                    await asyncio.sleep(min(interval, remaining))
                    interval = min(interval * 2, max_interval)

                if (done := await ended()) is not None:
                    return done

                if time.monotonic() >= deadline:
                    # Past the plain wait, a start whose claim is still renewed
                    # is slow, not dead: wait on in steps that each end when
                    # the claim would go stale, so a dead owner is given up on
                    # when the reaper would take it over.
                    expires_in = await self._start_claim_expires_in(computer_id)
                    if expires_in <= 0:
                        if (done := await ended()) is not None:
                            # The owner finished between the read above and
                            # this one, which is why its claim is gone.
                            return done
                        if computer_id and time.monotonic() < cap:
                            # The owner stopped renewing, so the start is
                            # abandoned and the reaper would revert it on its
                            # next pass, up to its whole interval away. Revert
                            # it here through the reaper's own step, under its
                            # lock and with its CAS, so the caller claims a
                            # fresh start now instead of failing the turn.
                            # Whoever reverted it (this waiter, another on the
                            # same start, the reaper), the row read after says
                            # what to do: moved on, it is returned; claimed
                            # afresh, that start is waited on.
                            await self._revert_abandoned_start(str(computer_id))
                            if (done := await ended()) is not None:
                                return done
                            expires_in = await self._start_claim_expires_in(
                                computer_id
                            )
                    claim_live = expires_in > 0
                    deadline = min(cap, time.monotonic() + min(30.0, expires_in))

        cause = (
            "its start is still running past the start deadline"
            if claim_live
            else "another worker may have died mid-start"
        )
        raise RuntimeError(
            f"Workspace {workspace_id} stuck in 'starting' after "
            f"{time.monotonic() - began:.0f}s; {cause}"
        )

    async def _restart_workspace(
        self,
        binding: ComputerBinding,
        workspace: Dict[str, Any],
        user_id: str | None = None,
        lazy_init: bool = False,
        on_state_observed: Callable[[str], None] | None = None,
    ) -> Session:
        workspace_id = binding.workspace_id
        computer_id = binding.computer_id
        sandbox_id = binding.provider_ref

        if not sandbox_id:
            # Instant project creation defers its first sandbox build until start.
            logger.info(
                f"Workspace {workspace_id} has no sandbox yet; provisioning one"
            )
            return await self._provision_first_sandbox(
                workspace, user_id, start_claim=binding.start_claim
            )

        # Block on config changes so migration catches stale paths before agent
        # execution.
        expected_hash = self._compute_sandbox_config_hash(self.config, binding)
        ws_config = workspace.get("config") or {}
        stored_hash = ws_config.get("sandbox_config_hash")
        if stored_hash != expected_hash and lazy_init:
            if await computer_has_config_hash(computer_id, expected_hash):
                # The stamp describes the sandbox, which every folder on the
                # machine shares, so a folder verified under these settings
                # vouches for one no build stamped (Home, a new workspace).
                await self._write_sandbox_stamp(binding)
            else:
                logger.info(
                    f"Forcing non-lazy init for {workspace_id}: "
                    f"sandbox_config_hash={stored_hash!r}, expected={expected_hash!r}"
                )
                lazy_init = False

        logger.debug(
            f"Reconnecting to sandbox {sandbox_id} for workspace {workspace_id}",
            extra={"lazy_init": lazy_init},
        )

        _cold_start_t0 = time.monotonic()
        try:
            core_config = self._core_config_for(binding)
            session = await self._start_handle(binding, core_config)
            # Reconnect uses persisted size; Phase 2 must recheck elevated entitlements
            # outside the workspace lock. After the handle, whose retired session
            # takes the mark of its own start with it.
            if (binding.resource_tier or "standard") != "standard":
                self._machine(computer_id).pending_tier_recheck = True

            sandbox_gone = False
            outage_since = None

            try:
                if lazy_init:
                    await session.initialize_lazy(
                        sandbox_id=sandbox_id,
                        on_state_observed=on_state_observed,
                    )
                    # Pending from here: its Phase 2 promotes or releases it.
                    self._machine(computer_id).lazy_start_claim = binding.start_claim
                    logger.debug(
                        f"Session lazy-initialized for workspace {workspace_id}"
                    )
                else:
                    await session.initialize(
                        sandbox_id=sandbox_id,
                        on_state_observed=on_state_observed,
                    )
                    logger.debug(f"Session initialized for workspace {workspace_id}")
            except SandboxGoneError as e:
                sandbox_gone = True
                outage_since = host_outage_of(e)
                await self._clear_session(computer_id)
                logger.warning(
                    f"Sandbox {sandbox_id} unavailable for workspace "
                    f"{workspace_id} ({e}). Creating fresh sandbox."
                )

            # Recovery reapplies always-on at creation.
            if sandbox_gone:
                return await self._recover_sandbox(
                    binding, user_id, core_config, outage_since=outage_since
                )

            # Apply secrets before further sandbox work; lazy starts wait for Phase 2 readiness.
            if not lazy_init:
                await self._apply_session_platform_secret(
                    binding,
                    session,
                    ws_version=int(workspace.get("platform_secret_version") or 0),
                )

            if not lazy_init:
                await self._sync_restore_and_reconcile(
                    binding, user_id, session, source="restart"
                )
                self._record_sync(computer_id, workspace_id)

                migrated = await self._maybe_migrate_sandbox(
                    binding,
                    user_id,
                    session,
                    workspace,
                    expected_hash=expected_hash,
                )
                if migrated is not None:
                    return migrated

            # Keep lazy starts at starting so file/public routes use safe fallbacks
            # until Phase 2 is usable. Non-lazy promotion must also stamp activity.
            if lazy_init:
                if (
                    await update_workspace_status(
                        workspace_id=workspace_id,
                        status="starting",
                        start_claim=binding.start_claim,
                    )
                    is None
                ):
                    # The claim was taken over: the row is another start's,
                    # so this one caches and attaches nothing, and drops the
                    # handle initialize_lazy cached, which a later start here
                    # would otherwise reuse unreconnected. The sandbox stays:
                    # the start that holds the row may be on it.
                    await self._retire_session_and_tasks(
                        computer_id, session, reason="start claim lost"
                    )
                    raise SandboxTransientError(
                        f"Computer {computer_id} lost its start claim while starting"
                    )
                self._put_session(computer_id, session, workspace_id=workspace_id)
                # The idle sweep only visits running rows, so starting needs no activity stamp.
                logger.info(f"Workspace {workspace_id} restart initiated (lazy)")
            else:
                await self._publish_workspace_running_with_current_always_on(
                    binding, session, fallback_sandbox_id=sandbox_id
                )
                self._put_session(computer_id, session, workspace_id=workspace_id)
                # Refresh activity so idle cleanup cannot act on a stale timestamp.
                await update_workspace_activity(workspace_id, use=use_now())
                logger.info(f"Workspace {workspace_id} restarted successfully")
            # A lazy start has no runtime yet to queue the siblings' syncs on;
            # its Phase 2 queues them once it promotes the start.
            self._on_session_attached(
                computer_id, session, resumed=not lazy_init, opened=workspace_id
            )
            # Lazy timing covers initiation, not background readiness; still record it
            # to keep lazy starts represented in the latency histogram.
            safe_record(
                workspace_cold_start_duration_ms,
                (time.monotonic() - _cold_start_t0) * 1000.0,
                {
                    "provider": binding.kind,
                    "path": "lazy" if lazy_init else "blocking",
                },
            )
            return session

        except Exception as e:
            logger.error(
                f"Error restarting workspace {workspace_id}: {type(e).__name__}: {e}"
            )
            raise

    async def _stop_machine(
        self,
        computer_id: str,
        *,
        workspace_id: str | None = None,
        unchanged_since: datetime | None = None,
        reason: str | None = None,
        back_up: bool = True,
    ) -> Dict[str, Any]:
        """Stop the machine, which takes every project on it down with it.

        The machine's own row is the authority and the CAS is the mutex, so a
        project shadow that lags cannot refuse the stop forever. workspace_id
        only names the project that asked, for the mirror and the logs.
        unchanged_since is the idle sweep's read of the row: a machine opened
        after that read has been stamped, and is no longer the idle one the
        sweep judged. reason is why, for the usage run the stop ends.
        back_up=False skips the owner's file backup, for a stop that has to
        finish quickly and leaves the files where they already are."""
        async with self._observed_lock(computer_id, "computer.stop"):
            # Stopping one project removes every sibling's sandbox; gate across
            # the machine.
            if await self._machine_has_active_tasks(
                computer_id, workspace_id=workspace_id
            ):
                raise ComputerHasWork("Cannot stop a computer that still has work running")

            # The claim is the whole gate on state: it reads the row, refuses a
            # state no stop can leave, and answers None for one already settled
            # or moved by a peer. A second read and a second raise here could
            # only disagree with it, and did: the pre-check raised on 'stopping'
            # where the claim answers "nothing to stop", so the idle reaper hit
            # its 3-strike backoff on a machine that needed no work.
            claimed = await self._claim_machine_for_stop(
                computer_id, unchanged_since=unchanged_since, reason=reason
            )
            if claimed is None:
                return await self._stop_result(computer_id, workspace_id)
            binding = self._binding_from_computer(workspace_id or "", claimed)
            durable_sandbox_id = binding.provider_ref
            logger.info(f"Stopping computer {computer_id}")

            # Cancel discovery before teardown to prevent dead-sandbox probes and
            # orphan schemas.
            self._cancel_mcp_discovery(computer_id)
            async with computer_stop_heartbeat(
                computer_id, max_hold_s=_STOP_HEARTBEAT_MAX_S
            ):
                try:
                    async with asyncio.timeout(_STOP_DEADLINE_S):
                        # And an asset sync still running beside a turn that
                        # has ended, so the backup reads a disk nothing here
                        # is writing. One this worker cannot cancel is given
                        # a short while to end. Under the heartbeat: an
                        # acquire waiting on this stop takes a claim with none
                        # for a stuck one and reverts it.
                        await self._stop_catch_ups(computer_id)
                        await wait_for_sync(computer_id)
                        return await self._finish_claimed_stop(
                            binding,
                            workspace_id=workspace_id,
                            durable_sandbox_id=durable_sandbox_id,
                            back_up=back_up,
                            idle=reason == "idle",
                        )
                except TimeoutError:
                    # Either deadline: the backup's comes through the reconcile.
                    await self._retire_stuck_session(
                        computer_id, reason="its stop timed out"
                    )
                    raise

    async def _finish_claimed_stop(
        self,
        binding: ComputerBinding,
        *,
        workspace_id: str | None,
        durable_sandbox_id: str | None,
        back_up: bool = True,
        idle: bool = False,
    ) -> Dict[str, Any]:
        """``idle``: the sweep's stop, which a command still running there
        aborts too."""
        computer_id = binding.computer_id
        try:
            # Before the backup, which would wait out its timeout on every
            # folder of a machine that is not there.
            if (
                durable_sandbox_id
                and not binding.provider.recreatable
                and await self._owner_machine_state(binding) is None
            ):
                await self._settle_unanswered_stop(computer_id)
                return await self._stop_result(computer_id, workspace_id)

            # A machine its owner chose not to back up keeps its last backup.
            backup_ms = None
            if binding.files_backup and back_up:
                backup_started = time.monotonic()
                async with asyncio.timeout(_STOP_BACKUP_DEADLINE_S):
                    folder_count = await self._backup_machine_files_to_db(
                        computer_id,
                        workspace_id=workspace_id,
                        expected_sandbox_id=durable_sandbox_id,
                        routine=True,
                    )
                backup_ms = round((time.monotonic() - backup_started) * 1000)
                logger.info(
                    "Computer %s stop backup mirrored %d folder(s) in %dms",
                    computer_id,
                    int(folder_count or 0),
                    backup_ms,
                )

            # The last chance to read the disk before it is unreachable, so the
            # stopped machine still shows how full it is.
            if durable_sandbox_id:
                await self.refresh_computer_disk(
                    computer_id, sandbox_id=durable_sandbox_id
                )

            session = self._cached_session(computer_id)
            attached_sandbox_id = self._session_sandbox_id(session)
            if session is not None and attached_sandbox_id != durable_sandbox_id:
                await self._retire_session(
                    computer_id,
                    session,
                    reason=(
                        "stop saw a session bound to "
                        f"{attached_sandbox_id}, durable is {durable_sandbox_id}"
                    ),
                )
                session = None

            if await (
                self._idle_stop_spares(computer_id)
                if idle
                else self._machine_has_active_tasks(computer_id, workspace_id=workspace_id)
            ):
                logger.warning(
                    "Computer %s gained active work during stop backup; aborting stop",
                    computer_id,
                )
                await self._settle_machine_stop(computer_id, ComputerStatus.RUNNING)
                return await self._stop_result(computer_id, workspace_id)

            if not await self._retain_machine_stop_claim(computer_id):
                logger.warning(
                    "Computer %s no longer owns the stopping row; aborting provider stop",
                    computer_id,
                )
                return await self._stop_result(computer_id, workspace_id)

            provider_started = time.monotonic()
            try:
                if session is not None:
                    try:
                        await session.stop()
                    finally:
                        # Torn down even when the provider refused the stop.
                        self._drop_session(computer_id)
                elif durable_sandbox_id:
                    await self._detached_sandbox_teardown(
                        durable_sandbox_id,
                        delete=False,
                        binding=binding,
                    )
            finally:
                # A refused stop is timed too: the slow and failing stops are
                # the ones worth measuring.
                note_stop_phases(
                    computer_id,
                    backup_ms=backup_ms,
                    provider_ms=round((time.monotonic() - provider_started) * 1000),
                )

            machine = self._machine_if_known(computer_id)
            if machine is not None:
                machine.lazy_start_claim = None
                machine.last_sync_at = None

            await self._settle_machine_stop(computer_id, ComputerStatus.STOPPED)
            logger.info(f"Computer {computer_id} stopped successfully")
            return await self._stop_result(computer_id, workspace_id)

        except Exception as e:
            logger.error(f"Error stopping computer {computer_id}: {type(e).__name__}: {e}")
            try:
                if await self._reconcile_provider_stop(binding):
                    return await self._stop_result(computer_id, workspace_id)
            except Exception:
                # Leave the durable stopping claim for the existing recovery
                # path once this owner releases its heartbeat.
                logger.warning(
                    "Could not reconcile failed stop for computer %s",
                    computer_id,
                    exc_info=True,
                )
            raise

    async def _stop_result(
        self, computer_id: str, workspace_id: str | None
    ) -> Dict[str, Any]:
        """The project row when one asked, the machine's row when none did."""
        if workspace_id is not None:
            row = await db_get_workspace(workspace_id)
            if row is not None:
                return row
        row = await get_computer(computer_id)
        if row is None:
            raise ValueError(f"Computer {computer_id} not found")
        return row

    async def _archive_machine(
        self, computer_id: str, *, workspace_id: str | None = None
    ) -> Dict[str, Any]:
        """Archive moves the machine's disk to storage; its row is the only gate."""
        async with self._observed_lock(computer_id, "computer.archive"):
            # Gate across the machine so archive cannot freeze a sibling's live run.
            if await self._machine_has_active_tasks(
                computer_id, workspace_id=workspace_id
            ):
                raise RuntimeError(
                    "Cannot archive a computer that still has work running"
                )

            computer = await self._claim_machine_for_archive(computer_id)
            binding = self._binding_from_computer(workspace_id or "", computer)
            sandbox_id = computer["provider_ref"]

            async with computer_stop_heartbeat(
                computer_id, max_hold_s=_ARCHIVE_HEARTBEAT_MAX_S
            ):
                try:
                    async with self._detached_runtime(sandbox_id, binding=binding) as runtime:
                        if not runtime.archives:
                            raise RuntimeError("Provider does not support archiving")
                        await runtime.archive()
                    await self._settle_machine_stop(computer_id, ComputerStatus.STOPPED)
                except Exception:
                    try:
                        await self._reconcile_provider_stop(binding)
                    except Exception:
                        logger.warning(
                            "Could not reconcile failed archive for computer %s",
                            computer_id,
                            exc_info=True,
                        )
                    raise

            logger.info(f"Computer {computer_id} archived successfully")
            return await self._stop_result(computer_id, workspace_id)
