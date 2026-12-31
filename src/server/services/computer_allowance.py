"""What a user's cloud computers may add up to, for one who sizes their own
(``OWN_SIZES``): vCPU and memory over the ones running, disk over every one.

The platform holds the limits and decides; this reports the totals a create, a
start or a new size would come to. It stands in for the older checks (a count
of computers, one slot above Small), so each caller asks here first and falls
back to those where :func:`admit` answers False: for everyone else, and where
the platform gave no verdict. Taking a size away never falls back: it waits
for an answer.

A caller that commits a change holds ``computer_capacity_lock`` from the check
to the write, or two requests that each fit alone would pass together.
"""

import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Optional

from fastapi import HTTPException

from harness.config.core import ResourceTier
from harness.core.sandbox.providers import provider_class
from src.server.database.computer import get_computers_for_user
from src.server.services import platform_client
from src.server.services.features import OWN_SIZES, owner_flags

logger = logging.getLogger(__name__)

ALLOWANCE_QUOTA = "computer_allowance"

#: Statuses that hold the machine's vCPU and memory, as the platform counts them.
_RUNNING = frozenset({"creating", "starting", "running", "stopping"})

SettingsOf = Callable[[Mapping[str, Any]], Any]


@dataclass(frozen=True)
class Totals:
    vcpu: float = 0
    memory_gib: float = 0
    disk_gib: float = 0


def is_running(computer: Mapping[str, Any]) -> bool:
    return computer.get("status") in _RUNNING


async def applies(user_id: str) -> Optional[bool]:
    """Whether this user's computers are held to totals; None while that
    cannot be read."""
    if not platform_client.platform_gating_active():
        return False
    try:
        flags = await owner_flags(user_id)
    except Exception:
        logger.warning("Could not read whether %s sizes computers", user_id, exc_info=True)
        return None
    return None if flags is None else flags.get(OWN_SIZES, False)


def _size(computer: Mapping[str, Any], settings_of: SettingsOf) -> ResourceTier:
    settings = settings_of(computer)
    return settings.size_of(computer.get("resource_tier")) or settings.size_of(
        settings.default_tier
    )


async def _held(
    user_id: str, settings_of: SettingsOf, *, besides: Optional[str] = None, conn: Any = None
) -> Totals:
    """What the user's cloud computers add up to, the one ``besides`` left out."""
    vcpu = memory = disk = 0.0
    for computer in await get_computers_for_user(user_id, conn=conn):
        if str(computer["computer_id"]) == besides or not provider_class(computer["kind"]).metered:
            continue
        size = _size(computer, settings_of)
        disk += size.disk
        if is_running(computer):
            vcpu += size.cpu
            memory += size.memory
    return Totals(vcpu, memory, disk)


async def _verdict(
    user_id: str, totals: Optional[Mapping[str, float | bool]] = None
) -> Optional[dict]:
    """The platform's quota for ``totals``, or None where it gave no verdict."""
    result = await platform_client.call_validate(
        user_id, check_quota=ALLOWANCE_QUOTA, computer_totals=totals
    )
    quota = (result or {}).get("quota") or {}
    return quota if quota.get("allowance") else None


async def admit(
    user_id: str,
    settings_of: SettingsOf,
    size: Optional[ResourceTier] = None,
    *,
    computer: Optional[Mapping[str, Any]] = None,
    start: bool = False,
    held_to_totals: Optional[bool] = None,
    conn: Any = None,
) -> bool:
    """Hold a change to the user's totals. True where they admit it, False
    where they do not decide, and a 429 where they refuse.

    A new computer of ``size``, ``computer`` moving to ``size``, or with
    ``start``, ``computer`` starting at ``size``, by default the one it has.
    Only what the change raises is judged, so a user over a limit (a plan they
    left) can still make a computer smaller and start what fits.
    ``held_to_totals`` is what :func:`applies` answered a caller that could not
    wait for it here, holding a connection of the pool.
    """
    if not (await applies(user_id) if held_to_totals is None else held_to_totals):
        return False
    held = await _held(
        user_id, settings_of, conn=conn,
        besides=str(computer["computer_id"]) if computer is not None else None,
    )
    # A stopped computer given a new size runs nothing yet: its size has only
    # to fit by itself, and its start is held to what else runs then.
    was = _size(computer, settings_of) if computer is not None and not start else None
    size = size or _size(computer, settings_of)
    runs = computer is None or start or is_running(computer)
    # Growing one that runs takes more of what a start takes.
    grows = runs and (was is None or size.cpu > was.cpu or size.memory > was.memory)
    totals: dict[str, float | bool] = {"starting": grows}
    if was is None or size.cpu > was.cpu:
        totals["vcpu"] = size.cpu + (held.vcpu if runs else 0)
    if was is None or size.memory > was.memory:
        totals["memory_gib"] = size.memory + (held.memory_gib if runs else 0)
    if not start and (was is None or size.disk > was.disk):
        totals["disk_gib"] = size.disk + held.disk_gib
    quota = await _verdict(user_id, totals)
    if quota is None:
        return False
    if quota.get("allowed") is False:
        # The platform's sentence and type, as every other refusal carries them.
        raise HTTPException(
            status_code=429,
            detail={
                "message": quota.get("message"),
                "type": quota.get("limit_type", ALLOWANCE_QUOTA),
                "remaining": 0,
            },
            headers={"X-RateLimit-Remaining": "0"},
        )
    return True


def opened_by_no_name(settings: Any, size: Optional[ResourceTier]) -> bool:
    """Whether only the totals could allow ``size``: a plan's named sizes, which
    hold everyone else, have none as large."""
    return (
        size is not None
        and platform_client.platform_gating_active()
        and settings.outsized(size)
    )


def refuse_outsized(settings: Any, size: Optional[ResourceTier]) -> None:
    """Raise a 503 for a size nothing but the totals could allow, where they
    gave no verdict."""
    if opened_by_no_name(settings, size):
        raise platform_client.quota_service_unavailable()


async def assert_size_allowed(
    user_id: str,
    settings_of: SettingsOf,
    tier: str,
    *,
    computer: Mapping[str, Any],
    plan_changed: bool = False,
    held_to_totals: Optional[bool] = None,
) -> None:
    """Refuse ``computer`` a move to ``tier`` its owner's plan has no room for:
    by the totals, or where they do not decide by the named sizes it opens."""
    from src.server.dependencies.usage_limits import assert_spec_allowed

    settings = settings_of(computer)
    size = settings.size_of(tier)
    if size is not None and await admit(
        user_id, settings_of, size, computer=computer, held_to_totals=held_to_totals
    ):
        return
    refuse_outsized(settings, size)
    await assert_spec_allowed(
        user_id,
        settings.plan_tier(tier),
        current_tier=settings.plan_tier(computer.get("resource_tier")),
        plan_changed=plan_changed,
    )


async def outgrown(user_id: str, size: ResourceTier) -> Optional[bool]:
    """Whether ``size`` alone is more than a user held to totals may run, as
    after a move to a smaller plan; None where the platform gave no verdict."""
    quota = await _verdict(user_id, {"vcpu": size.cpu, "memory_gib": size.memory})
    return None if quota is None else quota.get("allowed") is False


async def limits(user_id: str) -> Optional[dict]:
    """The totals' limits, for a form to show; None where they do not decide."""
    quota = await _verdict(user_id) if await applies(user_id) else None
    return quota and quota["allowance"]
