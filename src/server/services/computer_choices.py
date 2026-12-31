"""Which providers and sizes a user may pick for a cloud computer, before
their plan is asked: a provider that needs a grant, and sizes of their own,
are for those with ``OWN_SIZES``."""

from typing import Any, Optional

from harness.config.core import ResourceTier
from src.server.contracts.computer_errors import UnknownResourceTier
from src.server.models.computer import ComputerSize
from src.server.services.features import (
    OWN_SIZES,
    user_feature_enabled,
    user_feature_enabled_or,
)


def open_kinds(sandbox: Any, *, granted: bool) -> tuple[str, ...]:
    return tuple(
        kind
        for kind in sandbox.creatable_providers()
        if granted or not sandbox.needs_grant(kind)
    )


async def kinds_open_to(user_id: str, sandbox: Any) -> tuple[str, ...]:
    """The kinds the user may be told of: one that needs the grant does not
    exist for anyone without it. Their plan is asked separately."""
    asks = any(map(sandbox.needs_grant, sandbox.creatable_providers()))
    granted = asks and await user_feature_enabled_or(user_id, OWN_SIZES, on_error=False)
    return open_kinds(sandbox, granted=granted)


async def custom_tier(
    user_id: str, settings: Any, spec: ComputerSize, *, held: Optional[str] = None
) -> str:
    """The tier id of a size a request spells out; a preset's name where it is one.
    ``held`` is the size the computer is on, which needs no feature to stay on.

    Raises:
        UnknownResourceTier: The provider does not run it, or the user may only
            pick a preset.
    """
    found = settings.tier_for(
        ResourceTier(cpu=spec.cpu, memory=spec.memory_gib, disk=spec.disk_gib)
    )
    if found is None or not (
        found in settings.resource_tiers
        or found == held
        or await user_feature_enabled(user_id, OWN_SIZES)
    ):
        raise UnknownResourceTier(
            f"This provider does not run {spec.cpu} vCPU with {spec.memory_gib} GB "
            f"of memory and {spec.disk_gib} GB of disk"
        )
    return found
