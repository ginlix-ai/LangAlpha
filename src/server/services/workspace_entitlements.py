"""Workspace entitlement controls: lazy tier reclaim, always-on, duplicate, and
the idle-reaper entitlement reconciliation. Mixin for WorkspaceManager.

Changing a spec on request lives in ``computer_manager._spec``."""

import asyncio
import logging
from contextlib import AsyncExitStack
from dataclasses import replace
from typing import Any, Dict

from fastapi import HTTPException

from harness.config.core import ResourceTier
from harness.core.sandbox.providers import provider_class
from harness.core.sandbox.runtime import SandboxTransientError
from harness.core.session import Session

from src.server.contracts.computer_errors import DiskTooSmallError
from src.server.database.computer import (
    computer_capacity_lock,
    get_computer,
    get_home_computer,
    set_computer_always_on as db_set_computer_always_on,
    set_claimed_computer_resource_tier,
    set_computer_resource_tier as db_set_computer_resource_tier,
    touch_computer_starting,
)
from src.server.database.home_stand_in import marked_stand_in_host
from src.server.database.home_workspace import is_reserved_row
from src.server.database.workspace import (
    SANDBOX_STAMP_KEYS,
    duplicate_workspace_on_computer,
    get_workspace as db_get_workspace,
    get_workspace_name_keys,
)
from src.server.database.workspace_names import WorkspaceNameTaken, copy_name
from src.server.models.computer import ComputerStatus
from src.server.services import computer_allowance
from src.server.services.account import read_standing
from src.server.services.computer_usage.causes import computer_cause
from src.server.services.computer_manager._types import ComputerBinding
from src.server.services.spec_change import sized_by_owner, spec_change_from_row

logger = logging.getLogger(__name__)

_COPY_NAME_ATTEMPTS = 3


async def _plan_follower(user_id: str, *, conn=None) -> str | None:
    """The id of the computer that follows the user's plan: Home's, or while
    Home lives on a machine of the user's own, the one marked for its stand-in."""
    follows = await get_home_computer(user_id, conn=conn)
    if follows is not None and not provider_class(follows["kind"]).recreatable:
        follows = await marked_stand_in_host(user_id, conn=conn)
    return str(follows["computer_id"]) if follows is not None else None


def _assert_may_be_always_on(computer: dict[str, Any], enabled: bool) -> None:
    """Refuse turning it on where the provider cannot hold it; one that has it
    from before may keep it."""
    if (
        enabled
        and not computer.get("is_always_on")
        and not provider_class(computer["kind"]).holds_always_on
    ):
        raise RuntimeError("Always-on isn't available for this computer's provider")


class WorkspaceEntitlementsMixin:
    """Tier reclaim, always-on, duplicate, and entitlement-reconciliation methods for WorkspaceManager."""

    async def _entitled_tier(
        self,
        binding: ComputerBinding,
        user_id: str | None,
        *,
        persist: bool = True,
    ) -> str:
        """Resolve the tier to provision, lazily reclaiming a lapsed elevated tier.

        The tier is the machine's, so it is read and reclaimed on the computer
        row: reading a project's shadow is how one lagging row provisions a
        sandbox at a size the machine has left. Keeps the elevated size when the
        check is inconclusive (fail-safe / OSS) or the backed-up files would not
        fit the standard disk (data safety over enforcement).
        ``persist=False`` decides without writing, for a caller whose sandbox
        still stands at the old size. A caller holding a start claim writes
        only while the claim is the row's. A
        computer that follows the plan takes the plan's size at its first
        build instead (``_first_build_tier``).
        """
        from src.server.dependencies.usage_limits import spec_entitlement_lost

        if not binding.provider_ref and user_id:
            first = await self._first_build_tier(binding, user_id)
            if first is not None:
                return first
        tier = binding.resource_tier or "standard"
        if tier == "standard" or not user_id:
            return tier
        settings = self._provider_settings(binding.kind, binding.provider_config)
        size = settings.size_of(tier)
        held_to_totals = await computer_allowance.applies(user_id)
        if held_to_totals is None:
            return tier
        if held_to_totals and size is not None:
            lost = await computer_allowance.outgrown(user_id, size)
        else:
            lost = computer_allowance.opened_by_no_name(
                settings, size
            ) or await spec_entitlement_lost(user_id, settings.plan_tier(tier))
        if not lost:
            return tier
        computer_id = binding.computer_id
        standard = settings.resource_tiers.get("standard")
        if standard is None:
            logger.warning("No standard tier for computer %s; keeping %s", computer_id, tier)
            return tier
        try:
            # The backup as it stands, so one that already overflows keeps the
            # size without a full one on every start (``_reclaim_attached``
            # takes it), and space freed since counts from the next.
            await self._assert_machine_disk_fits(computer_id, standard.disk)
        except RuntimeError as e:
            logger.warning(
                f"Spec entitlement lost for computer {computer_id} "
                f"(user {user_id}, tier {tier!r}) but its backup does "
                f"not fit the standard disk; keeping size: {e}"
            )
            return tier
        logger.info(
            f"Spec entitlement lost for computer {computer_id} "
            f"(user {user_id}); reclaiming tier {tier!r} -> 'standard'"
        )
        if persist:
            if binding.start_claim is None:
                await db_set_computer_resource_tier(computer_id, "standard")
            elif not await set_claimed_computer_resource_tier(
                computer_id, "standard", start_claim=binding.start_claim
            ):
                # A start the reaper took may have a newer one sizing its own
                # sandbox on this row: the tier is that start's to write.
                raise SandboxTransientError(
                    f"Computer {computer_id}'s start claim was taken before "
                    f"its tier {tier!r} was reclaimed"
                )
        return "standard"

    async def _size_to_reclaim_to(
        self, computer: dict[str, Any], *, conn: Any
    ) -> ResourceTier | None:
        """Small, where ``computer``, held to its owner's totals, is larger than
        their plan runs at all and its files fit there, so that
        ``_entitled_tier`` takes it there as it starts; None otherwise."""
        settings = self.settings_of(computer)
        size, small = settings.size_of(computer.get("resource_tier")), settings.size_of("standard")
        if (
            size is None
            or small is None
            or not await computer_allowance.outgrown(computer["user_id"], size)
        ):
            return None
        try:
            await self._assert_machine_disk_fits(
                str(computer["computer_id"]), small.disk, conn=conn
            )
        except DiskTooSmallError:
            return None
        return small

    async def _first_build_tier(
        self, binding: ComputerBinding, user_id: str
    ) -> str | None:
        """The plan's size, written to the row, for the computer that follows
        the plan at its first build when that size differs from its own;
        None otherwise, which leaves the size to the lapse check. A smaller
        one is taken too: a first build that failed after its size was
        written retries at what the plan gives now, not at what the lapse
        check would reclaim it to. The one that follows is Home's computer,
        or while Home lives on a machine of the user's own, the cloud computer
        marked for its stand-in (``marked_stand_in_host``). Only before its
        first sandbox, so nothing is replaced, and never one whose owner chose
        its size or is changing it.
        Under the capacity lock every elevated claim takes, so two computers
        cannot both take a slot the plan gives once, and the write is fenced
        on the row still unbuilt in the status read under it.
        """
        from src.server.dependencies.usage_limits import tier_rank
        from src.server.services.platform_client import platform_gating_active

        if not platform_gating_active():
            return None
        computer_id = binding.computer_id
        try:
            if await _plan_follower(user_id) != computer_id:
                return None
            held_to_totals = bool(await computer_allowance.applies(user_id))
            async with computer_capacity_lock(user_id) as conn:
                # Again under the lock: a primary that moved while the start
                # waited for it follows the plan no more.
                if await _plan_follower(user_id, conn=conn) != computer_id:
                    return None
                computer = await get_computer(computer_id, conn=conn)
                if computer is None or computer.get("provider_ref") or sized_by_owner(computer):
                    return None
                change = spec_change_from_row(computer)
                if change is not None and change.state == "in_progress":
                    return None
                held = computer.get("resource_tier") or "standard"
                planned = await self.plan_tier(user_id, computer)
                if tier_rank(planned) is None or planned == held:
                    return None
                try:
                    # Already claimed at the size it has, so growing past what
                    # else runs would take totals the start was not held to.
                    await computer_allowance.admit(
                        user_id, self.settings_of, self.settings_of(computer).size_of(planned),
                        computer=computer, held_to_totals=held_to_totals, conn=conn,
                    )
                except HTTPException:
                    return None
                if await db_set_computer_resource_tier(
                    computer_id,
                    planned,
                    expected_status=computer["status"],
                    expected_provider_ref=None,
                    conn=conn,
                ) is None:
                    return None
        except Exception:
            logger.warning(
                f"Could not size computer {computer_id} (user {user_id}) by plan "
                "at its first build",
                exc_info=True,
            )
            return None
        logger.info(
            f"Computer {computer_id} (user {user_id}) is first built at its "
            f"plan's tier {planned!r}"
        )
        return planned

    async def plan_tier(
        self, user_id: str, computer: dict[str, Any] | None = None
    ) -> str | None:
        """The largest size the user's plan gives ``computer`` on its cloud
        provider, the slot it holds counted as its own, or a new computer on
        the deployment's provider; None when the plan cannot be read, which no
        caller may take for standard.
        """
        from src.server.dependencies.usage_limits import plan_spec_tier

        try:
            kind = computer["kind"] if computer else self.config.sandbox.provider
            settings = self._provider_settings(
                kind, computer.get("provider_config") if computer else None
            )
            return await plan_spec_tier(
                user_id,
                settings.resource_tiers,
                current_tier=settings.plan_tier(computer.get("resource_tier")) if computer else None,
            )
        except Exception:
            logger.warning("Could not size a computer for user %s by plan", user_id, exc_info=True)
            return None

    def named_tier(self, computer: dict[str, Any] | None) -> str | None:
        """The preset a plan counts ``computer`` as; None with no computer."""
        if computer is None:
            return None
        return self.settings_of(computer).plan_tier(computer.get("resource_tier"))

    def largest_tier(self, computer: dict[str, Any] | None = None) -> str | None:
        """The largest tier ``computer``'s provider builds, or the deployment's
        own provider for a computer not made yet; None where it offers none."""
        from src.server.dependencies.usage_limits import tier_rank

        kind = computer["kind"] if computer else self.config.sandbox.provider
        offered = self._provider_settings(
            kind, computer.get("provider_config") if computer else None
        ).resource_tiers
        ranked = [tier for tier in offered if tier_rank(tier) is not None]
        return max(ranked, key=tier_rank, default=None)

    async def _entitled_always_on(
        self, binding: ComputerBinding, user_id: str | None
    ) -> bool:
        """Resolve whether to (re)provision always-on, lazily reclaiming a lapse.

        Mirrors :meth:`_entitled_tier`, on the same authority. The idle reaper
        only reconciles running rows, so a machine whose plan lapsed while
        stopped would otherwise restart always-on; this closes that gap at
        (re)provision time. Fail-safe: keeps always-on when the check is
        inconclusive (OSS/unreachable).
        """
        from src.server.dependencies.usage_limits import always_on_entitlement_lost

        # An unmetered machine is the user's own: no plan grants or limits it.
        if not binding.is_always_on or not user_id or not binding.provider.metered:
            return binding.is_always_on
        if not await always_on_entitlement_lost(user_id):
            return True
        logger.info(
            f"Always-on entitlement lost for computer {binding.computer_id} "
            f"(user {user_id}); reclaiming on recover"
        )
        await db_set_computer_always_on(binding.computer_id, False)
        return False

    async def _reclaim_attached(
        self,
        binding: ComputerBinding,
        user_id: str,
        session: Session,
        *,
        origin_workspace_id: Any,
    ) -> ComputerBinding | None:
        """Take back a size no longer the owner's to run, from the sandbox a
        claimed start attached ``session`` to, its files saved first. None
        where the sandbox stays as it is.

        Otherwise ``session`` is retired and the binding returned says what to
        start on. Where the provider ``copies_disk`` that is a sandbox to
        reconnect to: a copy at the reclaimed size, or the old one where it
        could not be copied (what is installed on it may not fit). Elsewhere
        the old one is destroyed, and the caller builds at the binding's size.
        The tier is written with the copy or after the destroy, so a row at the
        reclaimed tier never stands over a sandbox at the old size.
        """
        computer_id, sandbox_id = binding.computer_id, binding.provider_ref
        held = binding.resource_tier or "standard"
        tier = await self._entitled_tier(binding, user_id, persist=False)
        if tier == held or sandbox_id is None:
            return None
        # As long as the start's own deadline, which a restore may need.
        await session.sandbox.ensure_sandbox_ready(timeout=None)
        settings = self._provider_settings(binding.kind, binding.provider_config)
        try:
            await self._back_up_started_sandbox(
                binding, session, sandbox_id,
                origin_workspace_id=origin_workspace_id, user_id=user_id,
            )
            await self._assert_machine_disk_fits(computer_id, settings.size_of(tier).disk)
        except RuntimeError as e:
            logger.warning(
                f"Computer {computer_id} keeps its lapsed size {held!r}: no "
                f"complete backup that fits {tier!r}: {e}"
            )
            return None
        # Daytona's metric history goes with the sandbox.
        await self._fold_usage_before_delete(computer_id)
        # The sandbox is this start's only while its claim is the row's: one
        # the reaper took may by now run a newer start on it. The renewal also
        # holds the reaper off for the destroy.
        if not await touch_computer_starting(computer_id, start_claim=binding.start_claim):
            raise SandboxTransientError(
                f"Computer {computer_id}'s start claim was taken before "
                f"its outsized sandbox {sandbox_id} was reclaimed"
            )
        if binding.provider.copies_disk:
            await self._retire_session_and_tasks(
                computer_id, session, reason="its sandbox is being copied"
            )
            try:
                row = await self._swap_for_copy(
                    binding, sandbox_id, tier=tier, claim_id=None,
                    start_claim=binding.start_claim, rests=False,
                )
            except Exception as e:
                now = await get_computer(computer_id)
                if now is None or now.get("provider_ref") != sandbox_id:
                    raise
                logger.warning(f"Computer {computer_id} keeps its lapsed size {held!r}: {e}")
                return binding
            return replace(binding, provider_ref=row["provider_ref"], resource_tier=tier)
        try:
            await self._destroy_sandbox(sandbox_id, binding=binding)
        except Exception as e:
            logger.warning(
                f"Failed to destroy outsized sandbox {sandbox_id} "
                f"for computer {computer_id}; replacement aborted: {e}"
            )
            raise
        await self._retire_session_and_tasks(
            computer_id, session, reason="its sandbox was destroyed"
        )
        await self._end_replaced_usage_run(computer_id, sandbox_id)
        # Written here rather than left to the rebuild's own check, which
        # keeps the old size when the platform cannot answer then and would
        # rebuild the sandbox just destroyed at the size it was destroyed for.
        if not await set_claimed_computer_resource_tier(
            computer_id, tier, start_claim=binding.start_claim
        ):
            # The row keeps the old tier over no sandbox; the next start
            # rechecks it and recovers.
            raise SandboxTransientError(
                f"Computer {computer_id}'s start claim was taken before its "
                f"reclaimed tier {tier!r} was written"
            )
        return replace(binding, resource_tier=tier)

    async def _maybe_reclaim_lazy_tier(
        self, binding: ComputerBinding, user_id: str, session: Session
    ) -> Session | None:
        """Phase-2 arm of lazy spec reclaim: when the owner's elevated-tier
        entitlement lapsed, move the computer to the reclaimed size
        (``_reclaim_attached``) and return its session there; None when the
        restart may proceed on the existing sandbox.

        Runs outside the per-workspace lock — cross-worker exclusion comes from
        the 'starting' claim row, same-worker coalescing from the Phase-2 event.
        A Phase 2 holding no claim is a start that promoted in its restart (a
        config change forced a full init): its computer is running and other
        workers may be on the sandbox, so it keeps its size until the next
        start, as a warm computer does.
        """
        computer_id = binding.computer_id
        machine = self._machine(computer_id)
        machine.pending_tier_recheck = False
        if binding.start_claim is None:
            # Ahead of the entitlement check too: a row at standard over a
            # sandbox left at the old size would never be rechecked.
            return None
        # Re-read the machine: the binding was frozen at turn start and the tier
        # is what this check is about.
        computer = await get_computer(computer_id)
        if computer is None:
            return None
        fresh = replace(
            self._rebound(binding, computer), start_claim=binding.start_claim
        )
        tier = fresh.resource_tier or "standard"
        if tier == "standard":
            return None
        moved = await self._reclaim_attached(
            fresh, user_id, session,
            origin_workspace_id=computer.get("origin_workspace_id"),
        )
        if moved is None:
            return None
        # The claim rides on ``moved`` into the recovery's bind and on Phase 2's
        # binding into its release; none goes back on the machine, where a
        # start that replaced this session meanwhile may hold its own. A
        # recovery failure still reaches Phase 2's release and re-raise: the
        # session it holds is no longer the cached one.
        if moved.provider.copies_disk:
            return await self._restart_workspace(
                moved, await db_get_workspace(moved.workspace_id), user_id
            )
        return await self._recover_sandbox(
            moved, user_id, self._core_config_for(moved)
        )

    async def _apply_autostop_for_always_on(
        self,
        sandbox_id: str,
        *,
        enabled: bool,
        runtime: Any = None,
        binding: ComputerBinding | None = None,
    ) -> None:
        """Sync a live sandbox's auto-stop interval to the always-on flag.

        Interval 0 (never auto-stop) when enabled, else the configured default.
        Reuses ``runtime`` when the caller already holds a connected one (the
        reconnect path) to avoid a throwaway provider and an extra round trip.
        No-ops on a runtime that does not auto-stop.
        """
        settings = (
            self._provider_settings(binding.kind, binding.provider_config)
            if binding is not None
            else self.config.sandbox.settings_for(self.config.sandbox.provider)
        )
        minutes = 0 if enabled else settings.auto_stop_interval // 60

        if runtime is not None:
            if runtime.autostops:
                await runtime.set_autostop_interval(minutes)
            return

        # The binding selects the machine's own backend. Building a
        # deployment-global provider instead dials the default backend at a
        # sandbox that may not live there, which is the whole reason a computer
        # carries provider_kind and provider_config.
        async with self._detached_runtime(sandbox_id, binding=binding) as detached:
            if detached.autostops:
                await detached.set_autostop_interval(minutes)

    async def set_workspace_always_on(
        self,
        workspace_id: str,
        enabled: bool,
        *,
        user_id: str | None = None,
    ) -> Dict[str, Any]:
        """Project-addressed entry for the deprecated workspace always-on route."""
        binding = await self.resolve_binding(workspace_id)
        await self.set_computer_always_on(
            binding.computer_id, enabled, user_id=user_id
        )
        return await db_get_workspace(workspace_id) or {}

    async def set_computer_always_on(
        self,
        computer_id: str,
        enabled: bool,
        *,
        user_id: str | None = None,
    ) -> Dict[str, Any]:
        """Toggle a computer's always-on flag, syncing the live auto-stop interval.

        Auto-stop is a persisted Daytona property of the machine's sandbox that a
        plain reconnect does not re-assert, so toggling either direction on a
        machine that is not running is re-applied on its next restart (see
        ``_restart_workspace``).

        Raises:
            ValueError: Computer not found.
        """
        async with self._observed_lock(computer_id, "computer.always_on"):
            async with AsyncExitStack() as stack:
                computer = await get_computer(computer_id)
                if not computer:
                    raise ValueError(f"Computer {computer_id} not found")
                owner_id = str(computer["user_id"])
                _assert_may_be_always_on(computer, enabled)
                from src.server.services.platform_client import platform_gating_active
                from src.server.dependencies.usage_limits import (
                    assert_always_on_allowed,
                )

                if (
                    enabled
                    and platform_gating_active()
                    and provider_class(computer["kind"]).metered
                ):
                    await stack.enter_async_context(computer_capacity_lock(owner_id))
                    computer = await get_computer(computer_id)
                    if not computer:
                        raise ValueError(f"Computer {computer_id} not found")
                    if not computer.get("is_always_on"):
                        await assert_always_on_allowed(owner_id)
                acquired = await stack.enter_async_context(
                    self._machine_decision_lock(computer_id)
                )
                if not acquired:
                    raise RuntimeError("Computer is busy; retry the always-on change")
                return await self._set_computer_always_on_locked(computer_id, enabled)

    async def _set_computer_always_on_locked(
        self,
        computer_id: str,
        enabled: bool,
    ) -> Dict[str, Any]:
        """Persist and apply one always-on decision under the machine lock."""
        computer = await get_computer(computer_id)
        if not computer:
            raise ValueError(f"Computer {computer_id} not found")
        # Again, now nothing can move it to another provider meanwhile.
        _assert_may_be_always_on(computer, enabled)

        await db_set_computer_always_on(computer_id, enabled)

        sandbox_id = computer.get("provider_ref")
        if computer["status"] == ComputerStatus.RUNNING and sandbox_id:
            # Best-effort: the flag is already persisted and _restart_workspace
            # re-asserts auto-stop on the next start, so a transient sandbox
            # hiccup (it stopped between the read and here) must not 500 the
            # toggle.
            try:
                await self._apply_autostop_for_always_on(
                    sandbox_id,
                    enabled=enabled,
                    binding=self._binding_from_computer("", computer),
                )
            except Exception as e:
                logger.warning(
                    f"Failed to apply always-on auto-stop for computer "
                    f"{computer_id}: {e}"
                )

        return await get_computer(computer_id) or computer

    async def duplicate_workspace(
        self,
        source_id: str,
        user_id: str,
    ) -> Dict[str, Any]:
        """Copy a workspace's files into a fresh workspace named "<name> (copy)", or
        "<name> (copy 2)" and on when that name is taken.

        The copy is a project on the same machine, so it takes that machine's
        tier and always-on rather than carrying the source's: those belong to
        the computer now, and a copy cannot mint a second one. Files are
        persisted to the DB first when the source is running and copied to the
        new row; the sandbox side is the machine's first start, which restores
        them, so this returns as fast as an ordinary create.

        Raises:
            ValueError: Source missing, not owned by ``user_id``, or Home.
        """
        source = await db_get_workspace(source_id)
        if not source or source.get("user_id") != user_id:
            raise ValueError(f"Workspace {source_id} not found")
        if is_reserved_row(source):
            raise ValueError("Cannot duplicate Home")

        # Files only persist to the DB on stop/delete, so flush a running source
        # before the copy or the new workspace would miss in-sandbox changes.
        # We already hold the row, so hand the durable id over rather than
        # making the backup re-read it.
        source_binding = await self.resolve_binding(source_id, workspace=source)
        if source["status"] == "running":
            # The request may land on a worker that has never served this
            # computer. Reconnect before taking the strict mirror so a copy
            # cannot silently fall back to stale persisted bytes.
            with computer_cause("duplicate"):
                await self.get_session_for_computer(
                    source_binding.computer_id,
                    user_id=user_id,
                )
            await self.backup_project_files(
                source_id,
                computer_id=source_binding.computer_id,
                expected_sandbox_id=source_binding.provider_ref,
                strict=True,
            )

        # Carry over the source config minus the sandbox-identity stamps — those
        # belong to the source's sandbox and are re-stamped when the machine is
        # next provisioned.
        source_config = dict(source.get("config") or {})
        for stamp_key in SANDBOX_STAMP_KEYS:
            source_config.pop(stamp_key, None)

        for attempt in range(_COPY_NAME_ATTEMPTS):
            try:
                new_workspace = await duplicate_workspace_on_computer(
                    source_id,
                    user_id,
                    copy_name(source["name"], await get_workspace_name_keys(user_id)),
                    source_binding.computer_id,
                    description=source.get("description"),
                    config=source_config or None,
                )
                break
            except WorkspaceNameTaken:
                # Another duplicate took the same copy name between the read
                # and the insert; the next read sees it.
                if attempt == _COPY_NAME_ATTEMPTS - 1:
                    raise
        if new_workspace is None:
            raise RuntimeError("Computer was removed before the duplicate was created")
        await self.resolve_binding(str(new_workspace["workspace_id"]), workspace=new_workspace)
        return new_workspace

    async def _reconcile_always_on_entitlements(
        self, running_computers: list[dict]
    ) -> set[str]:
        """Disable always-on for computers whose owner lost the entitlement.

        This is the only periodic loop already walking always-on rows, so it
        doubles as the entitlement reconciler. Returns the set of computer_ids
        that remain EXEMPT from idle reaping this cycle: machines still entitled
        (or the platform can't confirm otherwise, fail-safe), plus any whose
        disable failed (left flagged so a transient error doesn't yank them). A
        machine whose entitlement is gone is disabled and NOT exempt, so it
        falls through to idle reaping (reaped now if idle; stops on a later tick
        if in use, no mid-use yank). The entitlement check runs once per
        distinct owner (bounded-concurrent) so several always-on computers for
        one user trigger a single platform validate. A suspended owner's
        machines, their own included, are not exempt either, and keep the flag.
        """
        from src.server.dependencies.usage_limits import always_on_entitlement_lost
        from src.server.services.membership import teams_door_open

        exempt: set[str] = set()
        # One cached read per distinct owner, none with ``teams`` off.
        semaphore = asyncio.Semaphore(5)

        async def _suspended(uid: str) -> tuple[str, bool]:
            async with semaphore:
                standing = await read_standing(uid, unknown_on_cache_error=True)
                return uid, standing.suspended

        flagged = [c for c in running_computers if c.get("is_always_on")]
        suspended = (
            {
                uid
                for uid, is_suspended in await asyncio.gather(
                    *(_suspended(uid) for uid in {str(c["user_id"]) for c in flagged})
                )
                if is_suspended
            }
            if teams_door_open()
            else set()
        )

        always_on_rows = []
        for c in flagged:
            # A suspended owner's computer does no more work, so it is not
            # kept up: it stops once idle, and nothing starts it again while
            # the suspension lasts. Its setting is left as the owner chose,
            # for an account that is reinstated.
            if str(c["user_id"]) in suspended:
                continue
            # An unmetered machine is the user's own, so no plan can lapse it
            # and there is nothing to probe.
            if not provider_class(c["kind"]).metered:
                exempt.add(str(c["computer_id"]))
                continue
            always_on_rows.append(c)

        # One platform validate per distinct owner, bounded-concurrent so a
        # large always-on fleet doesn't serialize the reaper cycle on RTTs.
        async def _probe(uid: str) -> tuple[str, bool]:
            async with semaphore:
                return uid, await always_on_entitlement_lost(uid)

        distinct_users = {str(c["user_id"]) for c in always_on_rows}
        entitlement_lost: dict[str, bool] = dict(
            await asyncio.gather(*(_probe(uid) for uid in distinct_users))
        )

        for computer in always_on_rows:
            user_id = str(computer["user_id"])
            computer_id = str(computer["computer_id"])
            if not entitlement_lost[user_id]:
                exempt.add(computer_id)
                continue
            # Entitlement gone (e.g. plan downgraded): clear the flag — which
            # also retires the live Daytona auto-stop.
            logger.info(
                f"Always-on entitlement lost for computer {computer_id} "
                f"(user {user_id}); disabling always-on"
            )
            try:
                # The disable writes the row, and the idle loop stops only the
                # row as it last read it, so it takes this write in too.
                computer.update(await self.set_computer_always_on(computer_id, False))
            except Exception as e:
                logger.error(f"Error disabling always-on for {computer_id}: {e}")
                # Disable failed — keep it exempt this tick rather than reap a
                # still-flagged machine.
                exempt.add(computer_id)

        return exempt
