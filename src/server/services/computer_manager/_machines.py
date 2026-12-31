"""Seam: the computer-addressed surface, and a machine with no project on it.

One file of the ComputerManager split; see the package __init__."""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from functools import partial
from typing import Any, Dict, Optional, TypeVar
from uuid import uuid4

from fastapi import HTTPException

from harness.core.sandbox.providers import (
    MACHINE_KINDS,
    PROVIDER_KINDS,
    builds_computers,
    provider_class,
)
from harness.core.sandbox.runtime import (
    SandboxGoneError,
    SandboxTransientError,
    runtime_progress,
)
from harness.core.session import Session


from src.server.database import abandoned_sandboxes
from src.server.database.computer import (
    MAKE_PRIMARY_INTENT,
    computer_advisory_key,
    computer_capacity_lock,
    create_computer,
    get_computer,
    get_computer_by_provider_ref,
    get_computer_for_workspace,
    get_computers_for_user,
    get_primary_computer,
    returns_stopped,
    try_bind_computer_provider_ref,
    try_claim_computer_for_start,
    touch_computer_starting,
    update_computer_activity,
    update_computer_status,
)
from src.server.database.computer_names import insert_under_free_name
from src.server.database.computer_runs import START_FAILED
from src.server.database.sql_fences import StartClaim
from src.server.database.home_stand_in import (
    STAND_IN_HOST,
    adopt_stand_in_host,
    stand_in_host_marked,
    stand_in_needed,
)
from src.server.database.user import get_user
from src.server.database.home_workspace import (
    get_home_workspace_id,
    is_home_row,
    is_reserved_row,
)
from src.server.database.workspace_folders import folder_allocation, takes_name_folders
from src.server.database.workspace_move import (
    primary_candidate,
    promote_primary_computer,
)
from src.server.database.workspace_names import HOME_FOLDER, candidate_dir_names
from src.server.database.workspace import (
    bind_workspace_to_computer,
    get_live_workspace_ids_for_computer,
    get_workspace_dir_names_for_computer,
    get_workspace as db_get_workspace,
    WorkspaceDirNameTaken,
)
from src.server.models.computer import CLAIMABLE_FOR_START, ComputerStatus
from src.server.services.computer_start_failure import describe_start_failure
from src.server.services import activity, computer_allowance
from src.server.services.activity import Action
from src.server.services.account import refuse_machine_use
from src.server.services.computer_usage.events import note_start_failure, note_start_path
from src.server.services.idle_policy import use_now
from src.server.contracts.computer_errors import (
    MachineLockTimeout,
    NeedsComputer,
    ProviderNotOffered,
    UnknownResourceTier,
    WorkspaceNotOnComputer,
)
from src.server.services.user_skills import sandbox_skill_sync_params
from src.server.ports.workspace_status_pubsub import (
    publish_computer_status_change,
    publish_workspace_binding_change,
)

from src.server.services.computer_manager._providers import host_outage_of
from src.server.services.computer_manager._sync_turn import sync_turn
from src.server.services.computer_manager._types import (
    _MACHINE_DECISION_LOCK_TIMEOUT_MS,
    ComputerBinding,
)
from src.server.database.shared_workspaces import is_holder

logger = logging.getLogger(__name__)

# A first Home bind that lost to a flip of the primary reads the new one; a
# second flip in that window is the user's own, and the next turn retries.
_HOME_BIND_ATTEMPTS = 3

# A failed start's release is fenced on its claim, so a retry can only land
# on that claim's own row; without one a lost write wedges the machine at
# 'starting' until the reaper while /start refuses the user.
_RELEASE_ATTEMPTS = 3
_RELEASE_BACKOFF_S = 0.5
# Its token revoke, best effort as at a stop: the row waits on it in 'starting'.
_RELEASE_REVOKE_TIMEOUT_S = 30
# How long a caller exiting with a claim waits for the write that settles it.
# An expired deadline does not cancel a second await, so a write stuck behind
# a row lock would otherwise hold the caller and any machine lock it holds;
# past this the write lands on its own, or the reaper takes the claim.
_CLAIM_SETTLE_S = 30
# Settlements still running after their caller stopped waiting, held so the
# loop does not drop them before they land.
_SETTLING: set[asyncio.Future] = set()

_T = TypeVar("_T")


def _settled(write: asyncio.Future) -> None:
    _SETTLING.discard(write)
    # One no caller waits on any more still has its failure read, not lost.
    if not write.cancelled() and write.exception() is not None:
        logger.warning(f"Claim settlement failed: {write.exception()}")


async def settle_claim(
    write: Awaitable[_T], *, what: str, timeout: float | None = None
) -> _T | None:
    """Await a claim's settling write as its caller exits; None past the bound.

    ``asyncio.wait`` cancels the write neither at the bound nor when the caller
    is cancelled, and it never raises a timeout of its own: a write that lands
    as the bound expires returns its result, so a caller re-raising its own
    error is not handed a TimeoutError instead. A write stuck behind a row
    lock is left to land on its own and the claim to the reaper."""
    task = asyncio.ensure_future(write)
    _SETTLING.add(task)
    task.add_done_callback(_settled)
    limit = _CLAIM_SETTLE_S if timeout is None else timeout
    done, _ = await asyncio.wait({task}, timeout=limit)
    if not done:
        logger.warning(
            f"Gave up after {limit:g}s waiting to {what}; it lands on its "
            "own or the stuck start reaper takes the claim"
        )
        return None
    return task.result()


def default_computer_name(kind: str) -> str:
    return provider_class(kind).default_computer_name


def _record_added(
    user_id: str, computer: Dict[str, Any], *, automatic: bool = False
) -> None:
    activity.record(
        user_id, Action.COMPUTER_ADDED, resource=("computer", computer["computer_id"]),
        detail={
            "kind": computer.get("kind"), "name": computer.get("name"),
            "primary": bool(computer.get("is_primary")),
            **({"automatic": True} if automatic else {}),
        },
    )

# A computer row in one of these is held by a start (``_claim_and_restart``,
# or a first provision) and renewed by its heartbeat.
START_CLAIM_STATUSES = ("starting", "creating")


def start_claim_expires_in(
    computer: Mapping[str, Any] | None, *, now: datetime, stale_after: float
) -> float:
    """Seconds until the computer's start claim goes stale unrenewed, which is
    when the stuck-start reaper reverts it; 0 when it holds no start claim.

    The one rule for both the reaper and a caller waiting on another's start,
    so the waiter gives up on a start exactly when recovery takes it over. A
    claim with no stamp is never reaped, so it reads as just renewed.
    """
    if not computer or computer.get("status") not in START_CLAIM_STATUSES:
        return 0.0
    updated_at = computer.get("updated_at")
    if not isinstance(updated_at, datetime):
        return stale_after
    if updated_at.tzinfo is None:
        updated_at = updated_at.replace(tzinfo=timezone.utc)
    return max(0.0, stale_after - (now - updated_at).total_seconds())


class MachineLifecycleMixin:
    async def _start_claim_expires_in(self, computer_id: str | None) -> float:
        """``start_claim_expires_in`` for the computer as read now; 0 when it
        cannot be read, since an unreadable claim is not a live one."""
        if not computer_id:
            return 0.0
        try:
            computer = await get_computer(computer_id)
        except Exception as e:  # noqa: BLE001 - an unreadable claim is not a live one
            logger.warning(
                "Could not read the start claim of computer %s: %s", computer_id, e
            )
            return 0.0
        return start_claim_expires_in(
            computer, now=datetime.now(timezone.utc), stale_after=self.reap_stuck_after
        )

    async def _revert_abandoned_start(
        self, computer_id: str, *, now: datetime | None = None
    ) -> bool:
        """Revert a start whose claim has gone unrenewed past
        ``reap_stuck_after`` to 'stopped'; True when this call reverted it.

        The stuck-start reaper's step, and a waiter's that finds the claim
        stale, so the two settle it the same way and whichever comes second
        finds the row moved and does nothing. Never raises: a failure is
        logged and the next pass, or the waiter's next read, decides."""
        now = now or datetime.now(timezone.utc)
        if self._pending_lazy_start(computer_id):
            # A lazy-start owner on THIS worker is still mid-flight. It owns
            # the row's transition (promote on success, revert on failure);
            # reverting here would discard its membership and no-op that
            # promotion, leaving a ready session behind a 'stopped' row.
            return False
        try:
            # Spec replacement owns this durable state while holding the
            # cross-worker machine key. A timeout here means it is still live
            # work, not an abandoned start.
            async with self._machine_decision_lock(computer_id) as locked:
                if not locked:
                    return False
                current = await get_computer(computer_id)
                stuck_status = current.get("status") if current else None
                if stuck_status not in START_CLAIM_STATUSES:
                    return False
                changed = await update_computer_status(
                    computer_id,
                    ComputerStatus.STOPPED,
                    expected=stuck_status,
                    updated_before=now - timedelta(seconds=self.reap_stuck_after),
                    run_end_reason=START_FAILED,
                )
        except Exception:
            logger.warning(
                "Could not revert computer %s's abandoned start", computer_id, exc_info=True
            )
            return False
        if changed is None:
            # The start owner renewed after its row was read.
            return False
        logger.warning(
            "Reverted computer %s's abandoned start (%r, unrenewed past %.0fs) to 'stopped'",
            computer_id,
            stuck_status,
            self.reap_stuck_after,
        )
        machine = self._machine_if_known(computer_id)
        if machine is not None:
            machine.lazy_start_claim = None
        # Its owner died or hung, so nothing else will say the start failed:
        # without this it reads as a claim handed back.
        note_start_failure(computer_id, "abandoned")
        return True

    @asynccontextmanager
    async def _computer_start_heartbeat(self, computer_id: str, start_claim: StartClaim):
        """Keep a live cross-worker start newer than the stuck-start threshold.

        A renewal that misses means the claim is gone, and the start's fenced
        writes refuse from then on, so it stops renewing."""
        interval = min(30.0, max(0.1, self.reap_stuck_after / 3))

        async def renew() -> None:
            while True:
                await asyncio.sleep(interval)
                try:
                    if not await touch_computer_starting(
                        computer_id, start_claim=start_claim
                    ):
                        return
                except Exception as e:
                    logger.warning(
                        "Could not renew start claim for computer %s: %s",
                        computer_id,
                        e,
                    )

        task = asyncio.create_task(renew())
        try:
            yield
        finally:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def create_computer_for_user(
        self,
        user_id: str,
        *,
        kind: Optional[str] = None,
        name: Optional[str] = None,
        resource_tier: Optional[str] = None,
        is_primary: bool = False,
        prepare: bool = False,
        provider_config: Optional[Dict[str, Any]] = None,
        config: Optional[Dict[str, Any]] = None,
        root_dir: Optional[str] = None,
        default_name: Optional[str] = None,
        files_backup: bool = True,
        record: bool = True,
    ) -> Dict[str, Any]:
        """Stopped and unprovisioned unless ``prepare``, so billing begins only on start.

        ``prepare`` inserts it as ``creating`` for a start the caller schedules
        at once. That status already holds a running slot, which the start then
        claims without asking again, so the caller has checked the limit.
        A machine keeps its provider for life, so ``kind`` (the deployment's
        when None) is checked before the row exists. Without a
        ``resource_tier`` it is created at "standard", which a provider that
        lacks it resolves to its default size. ``provider_config`` holds the
        machine's own settings over the kind's (an ssh computer's target), and
        is validated here so a bad one never reaches a row; ``config`` is the
        row's own facts, which no provider reads (an ssh Mac's model name);
        ``default_name`` is what an unnamed machine is called before numbering.
        A ``name`` the user typed is theirs, so one their other computer has is
        refused; a name nobody typed is numbered past the taken ones instead.

        Raises:
            ProviderNotOffered: ``kind`` is not one a new computer may run on.
            UnknownResourceTier: ``kind`` declares no ``resource_tier``.
            ComputerNameTaken: another live computer of the user has ``name``.
        """
        kind = kind or self.config.sandbox.provider
        if kind not in self.config.sandbox.creatable_providers():
            raise ProviderNotOffered("Provider not offered")
        if resource_tier is not None or provider_config:
            settings = self._provider_settings(kind, provider_config)
            if resource_tier is not None and not settings.offers(resource_tier):
                raise UnknownResourceTier("Unknown resource tier")

        async def roots_of_kind() -> list[str]:
            computers = await get_computers_for_user(user_id)
            return [str(c.get("root_dir")) for c in computers if c.get("kind") == kind]

        root_dir = root_dir or await provider_class(kind).default_root_dir(roots_of_kind)

        async def insert(chosen: str) -> Dict[str, Any]:
            return await create_computer(
                user_id,
                kind=kind,
                name=chosen,
                is_primary=is_primary,
                status=ComputerStatus.CREATING if prepare else ComputerStatus.STOPPED,
                resource_tier=resource_tier or "standard",
                root_dir=root_dir or self.config.filesystem.working_directory,
                provider_config=provider_config,
                config=config,
                files_backup=files_backup,
            )

        if name:
            computer = await insert(name)
        else:
            base = (default_name or "").strip() or default_computer_name(kind)
            computer = await insert_under_free_name(user_id, base, insert)
        if record:
            _record_added(user_id, computer)
        return computer

    async def ensure_primary_computer(
        self,
        user_id: str,
        *,
        default_name: Optional[str] = None,
        resource_tier: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Reuse the primary computer to avoid paying for a sandbox per project.

        A user with none has one of their own computers promoted (Home's
        first, then the oldest) before anything is built, so a user whose
        computers are all machines they brought keeps them and gets no cloud
        computer. With none at all, one is built unless the user chose to work
        on their own machine or the deployment builds none: then
        ``NeedsComputer`` until they connect one.

        Creation is stopped until first start. A concurrent primary insert can
        return a non-primary loser; tombstone that row rather than hand it out.
        ``default_name`` (the first project's) is numbered past the user's
        other computers, since nobody typed it for a computer."""
        computer = await get_primary_computer(user_id)
        if computer is not None:
            return computer
        computer = await promote_primary_computer(user_id)
        if computer is not None:
            return computer
        if not builds_computers(self.config.sandbox) or (
            (await get_user(user_id) or {}).get("computer_choice") == "own_machine"
        ):
            candidate = await primary_candidate(user_id)
            if candidate is not None and not candidate["files_backup"]:
                raise NeedsComputer.backup_off(candidate)
            raise NeedsComputer.no_computer()

        computer = await self.create_computer_for_user(
            user_id,
            default_name=default_name,
            resource_tier=resource_tier,
            is_primary=True,
            record=False,
        )
        if computer.get("is_primary"):
            # Made because a workspace, a Home turn or an automation needed
            # one, not because the member asked for a computer.
            _record_added(user_id, computer, automatic=True)
            return computer

        computer_id = str(computer["computer_id"])
        logger.info(
            f"User {user_id} gained a primary computer while {computer_id} was "
            "being inserted; tombstoning it and using theirs"
        )
        await update_computer_status(computer_id, "deleted")
        winner = await get_primary_computer(user_id)
        if winner is None:
            # A racing delete can remove the winner; never return the tombstoned loser.
            raise RuntimeError(f"User {user_id} has no primary computer")
        return winner

    async def ensure_stand_in_host(self, user_id: str) -> Optional[Dict[str, Any]]:
        """Give Home's stand-in a cloud computer to stand on where the plan
        grants one, while Home lives on a machine of the user's own. A cloud
        computer they already have is marked ``STAND_IN_HOST``
        (``adopt_stand_in_host``), and takes the plan's size only if it has
        not been built yet (``_first_build_tier``); with none, one is made,
        not primary and marked, at standard, which its first build takes to
        the plan's size. It is returned ``creating`` when the caller is to
        start that build now, stopped unless the plan's running limit
        definitively has room for it. It never takes Home. None when there is
        nothing to make: OSS, a deployment that builds none, Home on the
        cloud, one marked already (or removed by its owner, which is not
        replaced), or a plan that grants none or cannot be read. Under the
        capacity lock, so loads racing settle on one.
        """
        from src.server.dependencies.usage_limits import computer_slot_granted
        from src.server.services.platform_client import platform_gating_active

        kind = self.config.sandbox.provider
        if (
            not platform_gating_active()
            or not builds_computers(self.config.sandbox)
            or not provider_class(kind).recreatable
        ):
            return None

        if not await stand_in_needed(user_id) or await stand_in_host_marked(user_id):
            return None
        async with computer_capacity_lock(user_id) as conn:
            if (
                not await stand_in_needed(user_id, conn=conn)
                or await stand_in_host_marked(user_id, conn=conn)
                or await adopt_stand_in_host(user_id, conn=conn)
            ):
                return None
            if not await computer_slot_granted(user_id):
                return None
            computer = await self.create_computer_for_user(
                user_id,
                kind=kind,
                prepare=await computer_slot_granted(user_id, running=True),
                config={STAND_IN_HOST: True},
            )
        logger.info(
            "Made computer %s for user %s for Home's stand-in",
            computer["computer_id"], user_id,
        )
        return computer

    async def ensure_home_bound(self, user_id: str) -> Dict[str, Any]:
        """Put the user's Home on their primary computer, and return that computer.

        Lazy and idempotent: every turn routed to Home lands here, and a Home
        already on a live computer costs one read. No sandbox is built; the
        turn starts the machine as it would for any stopped project. The bind
        is the ordinary CAS, so workers racing a first turn settle on one
        folder, and from then on Home takes its computer's lifecycle like any
        workspace on it.
        """
        home_id = get_home_workspace_id(user_id)
        computer = await get_computer_for_workspace(home_id)
        if computer is not None:
            return computer
        home = await db_get_workspace(home_id)
        if home is not None:
            # The bind takes only a computer still primary, so a primary
            # flipped since it was read sends this round again for the new one.
            for _ in range(_HOME_BIND_ATTEMPTS):
                primary = await self.ensure_primary_computer(user_id)
                bound = await self._place_on_computer(
                    home_id,
                    primary,
                    held_folder=home.get("dir_name"),
                    name=HOME_FOLDER,
                    expected_computer_id=home.get("computer_id"),
                    primary_only=True,
                )
                if bound is not None:
                    await publish_workspace_binding_change(
                        home_id, str(bound["status"]), str(primary["computer_id"])
                    )
                    break
                if await get_computer_for_workspace(home_id) is not None:
                    break
        # A losing bind re-reads the winner's.
        computer = await get_computer_for_workspace(home_id)
        if computer is None:
            raise WorkspaceNotOnComputer(home_id)
        return computer

    @staticmethod
    async def _place_on_computer(
        workspace_id: str,
        computer: Dict[str, Any],
        *,
        held_folder: Optional[str],
        name: Optional[str],
        expected_computer_id: Optional[str],
        primary_only: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Bind a project to the folder it holds, else the first free spelling of ``name``.

        None when another bind won the CAS, or no folder was free: a row that
        already names its folder waits for that one rather than taking another.
        """
        computer_id = str(computer["computer_id"])
        async with folder_allocation(computer_id) as conn:
            folders = (
                [held_folder]
                if held_folder
                else candidate_dir_names(
                    name,
                    workspace_id,
                    await get_workspace_dir_names_for_computer(computer_id, conn=conn),
                    own_folder=takes_name_folders(computer),
                )
            )
            for dir_name in folders:
                try:
                    return await bind_workspace_to_computer(
                        workspace_id,
                        computer_id,
                        expected_computer_id=expected_computer_id,
                        dir_name=dir_name,
                        primary_only=primary_only,
                        conn=conn,
                    )
                except WorkspaceDirNameTaken:
                    logger.info(
                        f"Folder for workspace {workspace_id} is held on computer "
                        f"{computer_id}; placing it until the folder frees"
                    )
        return None

    async def _adopt_workspace_onto_computer(
        self, workspace_id: str, *, workspace: Optional[Dict[str, Any]] = None
    ) -> Optional[Dict[str, Any]]:
        """Give a project left unbound by migration 046 a machine, once, here.

        Two projects naming one sandbox are two projects on one machine, so an
        existing computer for that sandbox is adopted rather than duplicated. The
        bind is a CAS on ``computer_id IS NULL``, which is what makes two
        concurrent requests settle on one machine instead of two."""
        if workspace is None:
            workspace = await db_get_workspace(workspace_id)
        if not workspace:
            return None
        status = workspace.get("status")
        if status == "deleted" or is_home_row(workspace):
            # Home reaches a computer only through ensure_home_bound, never
            # as a machine of its own.
            return None

        user_id = workspace.get("user_id")
        config = workspace.get("config") or {}
        kind = config.get("sandbox_provider")
        if kind is None:
            kind = self.config.sandbox.provider
        if kind not in PROVIDER_KINDS:
            raise ValueError(f"Unknown persisted sandbox provider: {kind!r}")
        root_dir = config.get("sandbox_working_dir") or self.config.filesystem.working_directory
        sandbox_id = workspace.get("sandbox_id")
        computer: Optional[Dict[str, Any]] = None
        adopt_ref = str(sandbox_id) if sandbox_id else None
        if adopt_ref:
            computer = await get_computer_by_provider_ref(
                kind, adopt_ref
            )
            if computer is not None and str(computer.get("user_id")) != str(user_id):
                # A sandbox is one user's files and secrets. A row naming
                # another user's sandbox gets a machine of its own and
                # restores from its mirror rather than joining that machine.
                logger.warning(
                    f"Workspace {workspace_id} names sandbox {adopt_ref}, which "
                    f"belongs to computer {computer['computer_id']} of another "
                    "user; provisioning a separate machine"
                )
                computer = None
                adopt_ref = None
            elif computer is None and await abandoned_sandboxes.is_recorded(kind, adopt_ref):
                # A computer that moved to another provider left it, and it is
                # being deleted: this workspace restores from its mirror.
                adopt_ref = None
        minted_here = computer is None
        if computer is None:
            # A provider-ref race can return the winning row from
            # create_computer(). Give this attempt an identity of its own so
            # only the actual inserter may tombstone a later lost-bind row.
            candidate_id = str(uuid4()) if adopt_ref else None

            async def insert(name: str) -> Dict[str, Any]:
                return await create_computer(
                    user_id,
                    kind=kind,
                    name=name,
                    status=status
                    if status in ("running", "stopped") and adopt_ref
                    else "stopped",
                    provider_ref=adopt_ref,
                    resource_tier=workspace.get("resource_tier") or "standard",
                    # A kind that caps a sandbox's run cannot hold the flag.
                    is_always_on=bool(workspace.get("is_always_on"))
                    and provider_class(kind).holds_always_on,
                    platform_secret_version=int(
                        workspace.get("platform_secret_version") or 0
                    ),
                    # As a create's: taken only while the user has none,
                    # and its files backed up.
                    is_primary=True,
                    root_dir=root_dir,
                    computer_id=candidate_id,
                    origin_workspace_id=workspace_id if adopt_ref else None,
                )

            # Named after the project, which nobody typed for a computer, so
            # one of the user's computers holding it numbers it instead.
            computer = await insert_under_free_name(
                user_id, workspace.get("name") or default_computer_name(kind), insert
            )
            if adopt_ref:
                minted_here = str(computer.get("computer_id")) == candidate_id
        computer_id = str(computer["computer_id"])

        bound = await self._place_on_computer(
            workspace_id,
            computer,
            held_folder=workspace.get("dir_name"),
            name=workspace.get("name"),
            expected_computer_id=None,
        )
        if bound is None:
            if minted_here:
                # The row this call inserted names no project now and would
                # otherwise sit in the user's computer list, startable and
                # billable, with nothing ever stopping it.
                await update_computer_status(computer_id, "deleted")
            # Another request bound it first; that machine is the answer. A
            # project whose folder never settled has no machine at all.
            return await get_computer_for_workspace(workspace_id)
        logger.info(
            f"Adopted workspace {workspace_id} onto computer {computer_id} "
            "(migration 046 left it unbound)"
        )
        await publish_workspace_binding_change(
            workspace_id, str(bound.get("status") or status), computer_id
        )
        # The bind is what assigns the folder, and it returns the project row it
        # wrote, so the machine row can carry the folder out of here without a
        # second question about it.
        return {**computer, "dir_name": bound.get("dir_name")}

    async def _provision_first_sandbox(
        self,
        workspace: Dict[str, Any],
        user_id: str | None,
        *,
        start_claim: StartClaim,
    ) -> Session:
        """Instant creation defers provisioning until first start.

        Recovery supplies entitled sizing and restores mirrored files for duplicates;
        a new project has no files to restore. The bind is the start's, so it
        fences on the start's claim."""
        workspace_id = str(workspace["workspace_id"])
        binding = replace(
            await self.resolve_binding(workspace_id, workspace=workspace),
            start_claim=start_claim,
        )
        session = await self._recover_sandbox(
            binding, user_id, self._core_config_for(binding)
        )
        # The starter has a project's sections. Home's are the Chief of Staff's,
        # which its prompt asks for while the file is missing.
        if not is_reserved_row(workspace):
            await self._seed_agent_md(
                session.sandbox,
                workspace.get("name") or "",
                workspace.get("dir_name"),
            )
        return session

    @asynccontextmanager
    async def _machine_decision_lock(self, computer_id: str):
        """Hold C(computer) without a transaction across provider round trips.

        The session lock uses statement_timeout so contention cannot pin a request
        forever; False means the wait expired."""
        from src.server.database.pool import get_db_connection

        key = computer_advisory_key(computer_id)
        async with get_db_connection() as conn:
            await conn.execute(
                "SELECT set_config('statement_timeout', %s, false)",
                (str(_MACHINE_DECISION_LOCK_TIMEOUT_MS),),
            )
            try:
                try:
                    await conn.execute("SELECT pg_advisory_lock(%s)", (key,))
                except Exception as e:
                    logger.warning(
                        f"Could not take the decision lock on computer "
                        f"{computer_id}: {e}; leaving the machine as it is"
                    )
                    yield False
                    return
                try:
                    yield True
                finally:
                    try:
                        await conn.execute("SELECT pg_advisory_unlock(%s)", (key,))
                    except Exception as e:
                        logger.warning(
                            f"Could not release the decision lock on computer "
                            f"{computer_id}: {e}"
                        )
            finally:
                # On every exit, the lock-failure return included: the pool
                # does not reset session settings, so the next borrower would
                # inherit the timeout.
                try:
                    await conn.execute(
                        "SELECT set_config('statement_timeout', '0', false)"
                    )
                except Exception as e:
                    logger.warning(
                        f"Could not clear statement_timeout after the decision "
                        f"lock on computer {computer_id}: {e}"
                    )

    async def _claim_machine_for_stop(
        self,
        computer_id: str,
        *,
        unchanged_since: datetime | None = None,
        reason: str | None = None,
    ) -> Optional[Dict[str, Any]]:
        """Whoever wins running -> stopping owns the teardown; losing is not an error.

        The computer is the lifecycle authority, so a project shadow that lags
        behind it cannot veto a stop the machine still needs, and cannot make the
        idle reaper raise on every cycle while the sandbox keeps billing.
        """
        computer = await get_computer(computer_id)
        if computer is None:
            raise ValueError(f"Computer {computer_id} not found")
        status = computer["status"]
        if status in (ComputerStatus.STOPPING, ComputerStatus.STOPPED):
            logger.info(
                f"Computer {computer_id} is already {status!r}; nothing to stop"
            )
            return None
        if status != ComputerStatus.RUNNING:
            raise RuntimeError(
                f"Cannot stop computer in '{status}' state. "
                "Only running computers can be stopped."
            )

        claimed = await update_computer_status(
            computer_id,
            ComputerStatus.STOPPING,
            expected=ComputerStatus.RUNNING,
            updated_before=unchanged_since,
            run_end_reason=reason,
        )
        if claimed is None:
            logger.info(
                f"Computer {computer_id} left 'running', or was used, while its "
                "stop was being claimed; leaving it to whoever moved it"
            )
        return claimed

    async def _settle_machine_stop(
        self,
        computer_id: str,
        status: str,
        *,
        observed: datetime | None = None,
    ) -> bool:
        """CAS from 'stopping' so a teardown's tail cannot stomp a peer's transition.

        observed is the ``updated_at`` of the stopping row a correction probed.
        Every stop claim rewrites it, so a newer stop on the same sandbox fails
        the fence, before anything is revoked, instead of being settled."""
        fence: dict[str, Any] = {}
        if status == ComputerStatus.STOPPED:
            if observed is not None:
                observed = await self._hold_observed_stop(computer_id, observed)
                if observed is None:
                    return False
            # While the row still reads 'stopping', so no start can have minted
            # a token this would end.
            await self._revoke_computer_tokens(computer_id)
            await self._revoke_livefs(computer_id)
        if observed is not None:
            fence["updated_before"] = observed
        if (
            await update_computer_status(
                computer_id, status, expected="stopping", **fence
            )
            is None
        ):
            logger.info(
                f"Computer {computer_id} was moved out of 'stopping' by another "
                f"worker; leaving it rather than writing {status!r}"
            )
            return False
        return True

    async def _hold_observed_stop(
        self, computer_id: str, observed: datetime
    ) -> datetime | None:
        """Restamp the stopping row only while it is still the stop observed.

        Returns the new stamp, so what must run while the row reads 'stopping'
        runs on a stop no newer one can be, and the settle fences on it."""
        held = await update_computer_status(
            computer_id,
            ComputerStatus.STOPPING,
            expected=ComputerStatus.STOPPING,
            updated_before=observed,
        )
        if held is None:
            logger.info(
                "Computer %s moved on from the stop being corrected; leaving it",
                computer_id,
            )
            return None
        return held["updated_at"]

    async def _retain_machine_stop_claim(self, computer_id: str) -> bool:
        """Fence provider stop against a row another worker has recovered."""
        return (
            await update_computer_status(
                computer_id,
                ComputerStatus.STOPPING,
                expected=ComputerStatus.STOPPING,
            )
            is not None
        )

    async def _claim_machine_for_archive(self, computer_id: str) -> Dict[str, Any]:
        """Share the stopping claim and recovery path while archiving the disk."""
        computer = await get_computer(computer_id)
        if computer is None:
            raise ValueError(f"Computer {computer_id} not found")
        if computer["status"] != "stopped":
            raise RuntimeError(
                f"Cannot archive computer in '{computer['status']}' state. "
                "Only stopped computers can be archived."
            )
        if not computer.get("provider_ref"):
            raise RuntimeError("No sandbox associated with this computer")
        claimed = await update_computer_status(
            computer_id, ComputerStatus.STOPPING, expected=ComputerStatus.STOPPED
        )
        if claimed is None:
            raise RuntimeError("Computer changed while preparing archive; retry")
        return claimed

    # Bare computers have no folder, file mirror or project MCP set. Use machine
    # statements directly so subscribers see the same lifecycle frames without
    # inventing a placeholder project that would pollute listings.

    def _machine_session_if_live(self, computer: Dict[str, Any]) -> Optional[Session]:
        session = self._cached_session(str(computer["computer_id"]))
        if session is None or not session._initialized or session.sandbox is None:
            return None
        if session.sandbox.has_failed():
            return None
        if self._session_sandbox_id(session) != computer.get("provider_ref"):
            return None
        # A reinstall or reconnect another worker ran keeps the ref.
        binding = self._binding_from_computer("", computer)
        if self._machine_target_is_stale(binding, session) is not None:
            return None
        return session

    async def _sync_machine_assets(
        self,
        computer_id: str,
        user_id: str | None,
        sandbox: Any,
        *,
        reusing_sandbox: bool,
        origin_workspace_id: Any = None,
    ) -> None:
        """Project tokens, folders, vault secrets and MCP wait for a project to join.

        The layout owner is the exception: a bare start still runs the v3 to v4
        move, and leaving it no target would strand the root files outside every
        project's folder for the machine's life."""
        if sandbox is None:
            return
        skill_dirs = (
            self.config.skills.local_skill_dirs()
            if self.config.skills.enabled
            else None
        )
        async with sync_turn(computer_id):
            user_skill_params = await sandbox_skill_sync_params(user_id)
            result = await sandbox.sync_sandbox_assets(
                skill_dirs=skill_dirs,
                reusing_sandbox=reusing_sandbox,
                workspace_dir_names=await get_workspace_dir_names_for_computer(
                    computer_id
                ),
                root_owner_dir_name=await self._root_owner_folder(
                    computer_id, origin_workspace_id
                ),
                **user_skill_params,
            )
        await self._stamp_layout_version(computer_id, result)

    async def _build_machine_session(
        self,
        computer: Dict[str, Any],
        *,
        user_id: str | None,
        on_state_observed: Callable[[str], None] | None,
        start_claim: StartClaim | None = None,
    ) -> Session:
        """New sandboxes require the provider-ref CAS to elect one provisioner.

        Reconnections already own that binding, so status updates preserve identity
        and the certified secret generation. ``start_claim`` is the claim of
        the start building it; a reconnect to a running row holds none."""
        computer_id = str(computer["computer_id"])
        user_id = user_id or computer.get("user_id")
        binding = replace(
            self._binding_from_computer("", computer), start_claim=start_claim
        )
        # A bare start is a (re)provision like any other: the persisted tier and
        # always-on are what the plan granted once, not what it grants now. The
        # size of one with a sandbox is judged once that is up, as its files
        # are saved from it before a smaller one takes its place.
        previous_ref = binding.provider_ref
        reconnected = previous_ref is not None
        tier = (
            binding.resource_tier or "standard"
            if reconnected
            else await self._entitled_tier(binding, user_id)
        )
        always_on = await self._entitled_always_on(binding, user_id)
        binding = replace(binding, resource_tier=tier, is_always_on=always_on)
        core_config = self._core_config_for(binding)

        session = await self._start_handle(binding, core_config)
        outage_since = None
        sandbox_id: str | None = None
        bind_sent = False
        published = None
        try:
            if reconnected:
                moved: ComputerBinding | None = None
                try:
                    await session.initialize(
                        sandbox_id=previous_ref,
                        on_state_observed=on_state_observed,
                    )
                except SandboxGoneError as e:
                    logger.warning(
                        f"Sandbox {previous_ref} is gone for computer "
                        f"{computer_id} ({e}); building a fresh one"
                    )
                    outage_since = host_outage_of(e)
                    await self._clear_session(computer_id, evict_session=session)
                    reconnected = False
                    moved = binding
                    if outage_since is None and start_claim is not None:
                        # Not one an outage hides, which may still come back
                        # at the size the row names.
                        moved = replace(
                            binding, resource_tier=await self._entitled_tier(binding, user_id)
                        )
                else:
                    # A row already running may have other workers on it, so
                    # its size waits for its next start.
                    if start_claim is not None and user_id:
                        moved = await self._reclaim_attached(
                            binding, user_id, session,
                            origin_workspace_id=computer.get("origin_workspace_id"),
                        )
                        # A copy is a stopped computer to reconnect to.
                        reconnected = moved is None or moved.provider.copies_disk
                if moved is not None:
                    binding, tier = moved, moved.resource_tier
                    previous_ref = binding.provider_ref
                    core_config = self._core_config_for(binding)
                    session = self._session_handle(binding, core_config)
                    if reconnected:
                        await session.initialize(
                            sandbox_id=previous_ref,
                            on_state_observed=on_state_observed,
                        )
                if reconnected:
                    # Whatever runs on the sandbox reads market data from here
                    # (a paused sandbox resumes with its processes), and its
                    # file still holds the token the stop revoked. The row
                    # already names this sandbox, so the save's fence holds.
                    await self._keep_computer_tokens(computer_id, user_id, session.sandbox)
            if not reconnected:
                await self._publish_build_stage(computer_id, "sandbox")
                note_start_path(computer_id, "rebuild" if previous_ref else "create")
                await session.initialize(
                    tier=tier,
                    auto_stop_minutes=0 if always_on else None,
                )

            sandbox_id = self._session_sandbox_id(session)
            runtime = getattr(session.sandbox, "runtime", None)
            if not sandbox_id or runtime is None:
                raise RuntimeError(
                    f"Computer {computer_id} came up without a sandbox identity"
                )
            if not reconnected:
                await self._publish_build_stage(computer_id, "tools")
            # The machine comes up to run code, so its first turn finds the
            # mount serving rather than starting it on the turn's path.
            await self._livefs_beside(
                computer_id,
                user_id,
                session.sandbox,
                self._sync_machine_assets(
                    computer_id,
                    user_id,
                    session.sandbox,
                    reusing_sandbox=reconnected,
                    origin_workspace_id=computer.get("origin_workspace_id"),
                ),
            )
            # A bare start syncs no project, so the browser settings are
            # handed here rather than left to the next project sync.
            await self._after_machine_sync(binding, session.sandbox)

            restored_projects: list[ComputerBinding] = []
            if not reconnected:
                await self._publish_build_stage(computer_id, "finishing")
                # Nothing is on this disk yet, so renamed projects restore
                # straight into the folder their name gives them.
                await self._settle_folders(
                    computer_id, runtime, root=computer.get("root_dir"), ignore_busy=True
                )
                for workspace_id in await get_live_workspace_ids_for_computer(computer_id):
                    project_binding = await self.resolve_binding(workspace_id)
                    restored_projects.append(project_binding)
                    await self._ensure_workspace_dirs(
                        workspace_id, session.sandbox, project_binding.dir_name,
                    )
                    await self._restore_files(
                        project_binding, session.sandbox,
                        expected_sandbox_id=previous_ref, strict=True,
                    )

            secret_version: int | None = None
            if not reconnected:
                from src.server.services.platform_secret_rollout import (
                    certify_platform_secrets,
                )

                # Certify before binding so no row can name an uncertified sandbox.
                secret_version = await certify_platform_secrets(
                    core_config, runtime=runtime, kind=binding.kind
                )

            # A toggle can land while the provider is starting. Apply the
            # persisted value, then publish only if that value is still current;
            # a racing toggle makes the CAS miss and this loop reapplies it.
            for _ in range(3):
                fresh = await get_computer(computer_id)
                if fresh is None:
                    raise SandboxTransientError(
                        f"Computer {computer_id} disappeared while starting"
                    )
                current_always_on = bool(fresh.get("is_always_on"))
                await self._apply_autostop_for_always_on(
                    sandbox_id,
                    enabled=current_always_on,
                    runtime=runtime,
                    binding=replace(binding, is_always_on=current_always_on),
                )

                if reconnected:
                    # A claimed start moves its own 'starting'; a reconnect to
                    # a running row holds no claim, and another start's
                    # 'starting' is not its to move.
                    published = await update_computer_status(
                        computer_id,
                        ComputerStatus.RUNNING,
                        expected=None if binding.start_claim else ComputerStatus.RUNNING,
                        start_claim=binding.start_claim,
                        expected_always_on=current_always_on,
                    )
                else:
                    bind_sent = True
                    published = await try_bind_computer_provider_ref(
                        computer_id,
                        provider_ref=sandbox_id,
                        expected_previous_provider_ref=previous_ref,
                        platform_secret_version=secret_version or 0,
                        expected_always_on=current_always_on,
                        expected_host_unavailable_since=outage_since,
                        built_tier=tier or "standard",
                        start_claim=binding.start_claim,
                        # As the reconnect above: a rebuild with no claim is
                        # of a running row, and binds over nothing else.
                        expected_running=binding.start_claim is None,
                    )
                if published is not None:
                    break
            if published is None:
                # Either the machine moved or always-on changed too often to
                # settle. The start unwind keeps the sandbox from leaking.
                raise SandboxTransientError(
                    f"Computer {computer_id} changed while sandbox {sandbox_id} "
                    "was finishing its start"
                )

            self._put_session(computer_id, session)
            # A browser setting saved while the machine was starting found it
            # not yet running and was left for the start, which handed its own
            # older row above; the row it published is the current one.
            await self._after_machine_sync(binding.with_row(published), session.sandbox)
            # Each restore above cleared its completeness flag for a sandbox
            # no row named yet, so the clear matched nothing. Repeat it now
            # the bind has landed, as the single-project path does, or a
            # project nobody opens on this sandbox keeps the flag and none of
            # its deletions ever prune. A failure leaves the flag up, which
            # is the safe side; it is no reason to unwind a bound machine.
            for project_binding in restored_projects:
                try:
                    await self._maybe_restore_files(
                        project_binding, session.sandbox, urgent=False
                    )
                except Exception as e:
                    logger.warning(
                        f"Could not settle the restore flag for "
                        f"{project_binding.workspace_id} after binding: {e}"
                    )
            if reconnected:
                self._on_session_attached(computer_id, session, resumed=True)
            self._record_sync(computer_id)
            if not reconnected:
                # What starts with the machine (an always-on app) reads market
                # data before any acquire writes a token. A built sandbox takes
                # one only now, as the save is fenced on the row naming it.
                await self._keep_computer_tokens(computer_id, user_id, session.sandbox)
            await update_computer_activity(computer_id, use=use_now())
            logger.info(
                f"Computer {computer_id} is running on sandbox {sandbox_id} "
                f"({'reconnected' if reconnected else 'built'})"
            )
            self._read_machine_facts_soon(computer_id, binding.kind, runtime)
            if (published.get("config") or {}).get(MAKE_PRIMARY_INTENT):
                # Its create asked for it to be primary once it is up; never
                # a reason to fail the start it follows.
                try:
                    await self.apply_make_primary_intent(computer_id, str(user_id))
                except Exception:
                    logger.exception(
                        "Could not make computer %s primary after its start", computer_id
                    )
            return session
        except (Exception, asyncio.CancelledError):
            if (
                reconnected
                or published is not None
                # Cut inside the bind, whose write commits before what it then
                # awaits: whether it landed is the row's to say.
                or (bind_sent and await self._row_names_sandbox(computer_id, sandbox_id))
            ):
                # The sandbox belongs to the row, and another worker may be on
                # it already; destroying it would lose its disk.
                await self._retire_session(
                    computer_id, session, reason="machine start failed"
                )
            else:
                await self._clear_session(computer_id, evict_session=session)
            raise

    @staticmethod
    async def _publish_build_stage(computer_id: str, stage: str) -> None:
        """Name the step a new sandbox is on, for the client's progress line.

        A hint on the status channel, never persisted; the row stays starting.
        """
        await publish_computer_status_change(
            computer_id, ComputerStatus.STARTING, extra={"stage": stage}
        )

    async def _release_start(
        self,
        computer_id: str,
        start_claim: StartClaim,
        *,
        failure: BaseException | None = None,
    ) -> None:
        """Hand a failed start's claim back: 'stopped' and *failure* in one
        write fenced on the claim, so the stopped frame finds the reason and a
        start the reaper took over writes neither onto the next start's row.

        A cancel is no failure of the machine's. The claim is renewed first
        and the tokens a start may have written into a sandbox it leaves
        running are revoked while the row still reads this claim's
        'starting', so no other start can have minted one the revoke ends; a
        renewal that misses means the claim is gone, and neither is this
        start's. A failed write is retried, which the fence makes safe. Never
        raises, so the caller sees the start's own error; a release that
        still cannot be written is the reaper's.
        """
        # Whoever ends this claim ends this worker's lazy start on it, or the
        # next start here would run that start's Phase 2 on a dead claim.
        machine = self._machine_if_known(computer_id)
        if machine is not None and machine.lazy_start_claim == start_claim:
            machine.lazy_start_claim = None
        recorded = None
        if failure is not None and not isinstance(failure, asyncio.CancelledError):
            recorded = describe_start_failure(failure)
        for attempt in range(_RELEASE_ATTEMPTS):
            if attempt:
                await asyncio.sleep(_RELEASE_BACKOFF_S * attempt)
            try:
                if not await touch_computer_starting(
                    computer_id, start_claim=start_claim
                ):
                    return
                try:
                    # Bounded, so a revoke that hangs cannot hold the row in
                    # this claim's 'starting' until the reaper; the write
                    # still follows it, while the claim is current.
                    async with asyncio.timeout(_RELEASE_REVOKE_TIMEOUT_S):
                        await self._revoke_computer_tokens(computer_id)
                except Exception:
                    logger.exception(
                        f"Could not revoke the tokens of computer {computer_id} "
                        "before releasing its start"
                    )
                released = await update_computer_status(
                    computer_id,
                    ComputerStatus.STOPPED,
                    start_claim=start_claim,
                    start_failure=recorded,
                    # A cancel's too: the provider may finish the boot either way.
                    run_end_reason=START_FAILED,
                )
            except Exception:
                logger.exception(
                    f"Failed to release the start of computer {computer_id} "
                    f"(attempt {attempt + 1} of {_RELEASE_ATTEMPTS})"
                )
                continue
            if released is not None and recorded is not None:
                note_start_failure(computer_id, recorded["code"])
            return

    async def _claim_start_with_capacity(
        self, computer_id: str, *, from_status: str, guard: Any = None,
    ) -> Optional[Dict[str, Any]]:
        from src.server.services.platform_client import platform_gating_active
        from src.server.dependencies.usage_limits import enforce_computer_limit

        # Creating already consumes capacity; running replacements consume no
        # additional slot. Stopped -> starting is the allocation boundary.
        if from_status != "stopped" or not platform_gating_active():
            return await try_claim_computer_for_start(
                computer_id, from_status=from_status, guard=guard
            )
        computer = await get_computer(computer_id)
        if computer is None:
            return None
        if not provider_class(computer["kind"]).metered:
            return await try_claim_computer_for_start(
                computer_id, from_status=from_status, guard=guard
            )
        if is_holder(computer["user_id"]):
            # A shared workspace's computer counts for nobody's limit: its
            # owner is no account of the auth service's, and the
            # organization's cap on shared workspaces bounds them instead.
            return await try_claim_computer_for_start(
                computer_id, from_status=from_status, guard=guard
            )
        user_id = computer["user_id"]
        # Ahead of the lock, which holds a connection this would wait beside.
        held_to_totals = bool(await computer_allowance.applies(user_id))
        async with computer_capacity_lock(user_id) as conn:
            current = await get_computer(computer_id, conn=conn)
            if current is None or current["status"] != from_status:
                return None
            admit = partial(
                computer_allowance.admit, user_id, self.settings_of, computer=current,
                start=True, held_to_totals=held_to_totals, conn=conn,
            )
            try:
                admitted = await admit()
            except HTTPException:
                # One larger than its owner's plan is rebuilt at Small by this
                # start (``_entitled_tier``), so that is the size to judge.
                small = await self._size_to_reclaim_to(current, conn=conn)
                if small is None:
                    raise
                admitted = await admit(small)
            if not admitted:
                await enforce_computer_limit(user_id)
            # Autocommit publishes starting before the next admission can
            # ask the platform, whose active count includes this claim.
            return await try_claim_computer_for_start(
                computer_id, from_status=from_status, guard=guard, conn=conn,
            )

    def _read_machine_facts_soon(self, computer_id: str, kind: str, runtime: Any) -> None:
        """Read what a whole machine (``MACHINE_KINDS``) says of itself (its
        system and hardware) and keep it for its details. Off the start's path, since only
        the Computers dialog reads it; a failure keeps the last reading."""
        from harness.core.sandbox.providers.ssh import MACHINE_FACTS_SCRIPT, read_machine
        from src.server.database.computer import record_machine_facts
        from src.server.services.ssh_computers import machine_config

        if kind not in MACHINE_KINDS:
            return

        async def read() -> None:
            try:
                result = await runtime.exec(MACHINE_FACTS_SCRIPT, timeout=30)
                model, machine = read_machine(result.stdout or "")
                if machine:
                    await record_machine_facts(computer_id, machine_config(model, machine))
            except Exception as e:  # noqa: BLE001 - display data, never worth a start
                logger.info(f"Could not read the machine facts of computer {computer_id}: {e}")

        task = asyncio.create_task(read())
        self._facts_tasks.add(task)
        task.add_done_callback(self._facts_tasks.discard)

    async def _start_machine(
        self,
        computer_id: str,
        *,
        user_id: str | None = None,
        on_state_observed: Callable[[str], None] | None = None,
        on_start_claimed: Callable[[StartClaim | None], None] | None = None,
        claim_guard: Any = None,
    ) -> Optional[Session]:
        """Another start owner publishes progress, so losing the claim returns None.

        Ownership of a transition is whatever the row's CAS says. A machine mid
        transition is left to its owner even on this worker, because the machine
        lock above already serialises a same-worker re-entry behind it, and
        reap_stuck_starting_workspaces is what covers an owner that died.
        A ``claim_guard`` start waits on no other operation here: its caller
        holds the decision lock, which that operation may wait on next."""
        async with self._observed_lock(
            computer_id, "computer.start", timeout=0 if claim_guard is not None else 60.0
        ):
            computer = await get_computer(computer_id)
            if computer is None:
                raise ValueError(f"Computer {computer_id} not found")
            status = computer["status"]
            if status == ComputerStatus.DELETED:
                raise RuntimeError(f"Computer {computer_id} has been deleted")
            if (computer.get("config") or {}).get("retire_when_empty"):
                raise RuntimeError(f"Computer {computer_id} is being retired")
            if status == ComputerStatus.ERROR:
                raise RuntimeError(
                    f"Computer {computer_id} is in error state. "
                    "Please delete and recreate."
                )
            # Ahead of the live handle, which a session opened before the
            # policy would otherwise hand back.
            await refuse_machine_use(computer["kind"], computer.get("user_id"))

            if status in CLAIMABLE_FOR_START:
                claimed = await self._claim_start_with_capacity(
                    computer_id, from_status=status, guard=claim_guard
                )
                if claimed is None:
                    return None
                return await self._build_started_machine(
                    claimed,
                    user_id=user_id,
                    on_state_observed=on_state_observed,
                    on_start_claimed=on_start_claimed,
                )
            if status == ComputerStatus.RUNNING:
                if claim_guard is not None:
                    # A conditional start can only act through its claim.
                    # Another owner has already brought this machine online.
                    return None
                live = self._machine_session_if_live(computer)
                if live is not None:
                    # As every acquire does, so a save that did not reach the
                    # machine is handed here; free once it has them.
                    await self._after_machine_sync(
                        self._binding_from_computer("", computer), live.sandbox
                    )
                    return live
                # A running row with no local handle needs a reconnect, which
                # _build_machine_session re-CASes from 'running'. It holds no
                # claim, so it has none to renew or release.
                if on_start_claimed is not None:
                    on_start_claimed(None)
                return await self._build_machine_session(
                    computer, user_id=user_id, on_state_observed=on_state_observed
                )
            logger.info(
                f"Computer {computer_id} is {status!r}; leaving the "
                "transition to whoever claimed it"
            )
            return None

    async def _build_started_machine(
        self,
        computer: Dict[str, Any],
        *,
        user_id: str | None = None,
        on_state_observed: Callable[[str], None] | None = None,
        on_start_claimed: Callable[[StartClaim | None], None] | None = None,
    ) -> Session:
        """Bring up a machine its caller claimed for start (*computer* is the
        row the claim returned), under the machine lock the caller holds; a
        failure hands the claim back."""
        computer_id = str(computer["computer_id"])
        start_claim: StartClaim = computer["start_claim_id"]
        try:
            if on_start_claimed is not None:
                on_start_claimed(start_claim)

            async def report(progress: Mapping[str, object]) -> None:
                await publish_computer_status_change(
                    computer_id, ComputerStatus.STARTING, extra={"runtime_progress": progress}
                )

            async with self._computer_start_heartbeat(computer_id, start_claim):
                token = runtime_progress.set(report)
                try:
                    return await self._build_machine_session(
                        computer,
                        user_id=user_id,
                        on_state_observed=on_state_observed,
                        start_claim=start_claim,
                    )
                finally:
                    runtime_progress.reset(token)
        except (Exception, asyncio.CancelledError) as e:
            # CancelledError is a BaseException: a client dropping mid
            # provision would otherwise leave the machine at 'starting'
            # for every project on it until the reaper runs.
            await asyncio.shield(self._release_start(computer_id, start_claim, failure=e))
            raise

    async def pick_for_user(
        self, user_id: str, *, workspace_id: str | None = None
    ) -> dict[str, Any] | None:
        """The computer a user's command check runs on, None if none would start.

        A workspace's own computer when there is one, since that is where the
        server will run. Otherwise any of the user's, because a user server runs
        on every computer they own: a running one first, so the check wakes
        nothing, then one with a sandbox, so it builds nothing. The ones passed
        over are the ones _start_machine refuses.
        """
        if workspace_id:
            computer = await get_computer_for_workspace(workspace_id)
            if computer is not None and str(computer.get("user_id")) == str(user_id):
                return computer
        usable = [
            c
            for c in await get_computers_for_user(user_id)
            if c.get("status") not in (ComputerStatus.DELETED, ComputerStatus.ERROR)
            and not (c.get("config") or {}).get("retire_when_empty")
        ]
        for c in usable:
            if c.get("status") == ComputerStatus.RUNNING:
                return c
        for c in usable:
            if c.get("provider_ref") and not c.get("host_unavailable_since"):
                return c
        return usable[0] if usable else None

    # The router must check ownership; these methods act on any supplied computer.

    async def get_session_for_computer(
        self,
        computer_id: str,
        user_id: str | None = None,
        on_state_observed: Callable[[str], None] | None = None,
    ) -> Session:
        """The machine's own session, with no project's lifecycle borrowed for it.

        A project on this machine materialises at its first use through
        _ensure_project_attached, the same way every sibling already does."""
        session = await self._start_machine(
            computer_id, user_id=user_id, on_state_observed=on_state_observed
        )
        if session is None:
            raise RuntimeError(
                f"Computer {computer_id} is being started by another worker"
            )
        return session

    async def wake_computer(
        self, computer_id: str, *, user_id: str | None = None
    ) -> Session:
        """This worker's session on the machine, starting the machine if it is down.

        Where get_session_for_computer refuses a start or stop another worker
        owns, this waits it out and tries again, so a caller that just needs
        the machine up gets it once that transition lands. The row says when:
        a start claimed elsewhere ends running, and this worker then reconnects.
        """
        deadline = asyncio.get_running_loop().time() + self.start_wait_timeout
        settling = (ComputerStatus.STARTING, ComputerStatus.STOPPING)
        while True:
            session = await self._start_machine(computer_id, user_id=user_id)
            if session is not None:
                return session
            await self._wait_while(computer_id, settling, deadline)

    def cached_session_for_computer(
        self, computer: Dict[str, Any]
    ) -> Optional[Session]:
        """Return only this worker's matching live handle; never reconnect or provision."""
        return self._machine_session_if_live(computer)

    async def _wait_while(
        self,
        computer_id: str,
        statuses: tuple[ComputerStatus, ...],
        deadline: float,
    ) -> dict[str, Any] | None:
        """The row once it leaves ``statuses``, or None once it is gone.

        The transition being waited on may belong to another worker, so the
        row is the only place its end shows up."""
        loop = asyncio.get_running_loop()
        while True:
            if loop.time() >= deadline:
                raise RuntimeError(
                    f"Computer {computer_id} did not settle in time"
                )
            await asyncio.sleep(self.start_wait_poll_interval)
            computer = await get_computer(computer_id)
            if computer is None or computer["status"] not in statuses:
                return computer

    async def start_computer(
        self,
        computer_id: str,
        *,
        on_start_claimed: Callable[[StartClaim | None], None] | None = None,
        claim_guard: Any = None,
    ) -> Optional[Dict[str, Any]]:
        """Starting a computer must not require a project folder.

        ``claim_guard`` (a SQL predicate on the computer ``c``) makes the
        claim conditional: a start the row no longer calls for is not made,
        and one another start owns, or another operation here holds, is left
        to it rather than waited on, so None says this call started nothing."""
        while True:
            session, busy = None, None
            try:
                session = await self._start_machine(
                    computer_id, on_start_claimed=on_start_claimed, claim_guard=claim_guard
                )
            except MachineLockTimeout as e:
                busy = e
            if session is None and claim_guard is not None:
                return None
            computer = await get_computer(computer_id)
            if session is not None:
                return computer
            # What had it may be no start and leave it stopped, or have by now:
            # this start is then still to be made.
            held = computer is not None and returns_stopped(computer)
            if busy is not None and not held:
                raise busy
            ours_next = held or (
                computer is not None and computer["status"] == ComputerStatus.STOPPED
            )
            # A hold backs a whole disk up first. One whose holder died is
            # handed back by the reaper, on its pass after the claim goes stale.
            deadline = asyncio.get_running_loop().time() + (
                self.reap_stuck_after + self.cleanup_interval
                if held
                else self.start_wait_timeout
            )
            computer = await self._wait_while(
                computer_id, (ComputerStatus.STARTING,), deadline
            )
            if computer is None:
                raise RuntimeError(f"Computer {computer_id} was deleted while starting")
            if computer["status"] == ComputerStatus.RUNNING:
                return computer
            if not (ours_next and computer["status"] == ComputerStatus.STOPPED):
                raise RuntimeError(
                    f"Computer {computer_id} ended start in "
                    f"{computer['status']!r} state"
                )

    async def stop_computer(
        self, computer_id: str, *, back_up: bool = True
    ) -> Optional[Dict[str, Any]]:
        return await self._stop_machine(computer_id, back_up=back_up)

    async def archive_computer(self, computer_id: str) -> Optional[Dict[str, Any]]:
        return await self._archive_machine(computer_id)
