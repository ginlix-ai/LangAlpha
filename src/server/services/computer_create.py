"""What every cloud computer someone adds has to pass, whoever asks for it: the
create form, or a move onto a new one."""

from __future__ import annotations

from typing import Any, Optional

from harness.core.sandbox.providers import provider_class
from src.server.contracts.computer_errors import ProviderNotOffered, UnknownResourceTier
from src.server.dependencies.usage_limits import (
    assert_provider_allowed,
    assert_spec_allowed,
    enforce_computer_count,
    enforce_computer_limit,
)
from src.server.models.computer import ComputerSize
from src.server.services import computer_allowance
from src.server.services.computer_choices import custom_tier, kinds_open_to


async def choose_size(
    user_id: str, sandbox: Any, kind: str, *, tier: str, spec: Optional[ComputerSize]
) -> str:
    """The tier id of the size asked for on ``kind``.

    Raises:
        ProviderNotOffered: The user may not create a computer there.
        UnknownResourceTier: It does not run that size.
        HTTPException: The user's plan does not open the provider.
    """
    if kind not in await kinds_open_to(user_id, sandbox):
        # The manager refuses it too, but an ssh create dials the machine
        # it names first, which only a kind on offer may cause.
        raise ProviderNotOffered("Provider not offered")
    settings = sandbox.settings_for(kind)
    if spec:
        tier = await custom_tier(user_id, settings, spec)
    if not settings.offers(tier):
        # Ahead of the plan gate, which would offer an upgrade for a size
        # this provider never builds (xlarge on Daytona).
        raise UnknownResourceTier(f"This provider does not offer the {tier!r} spec")
    if not sandbox.needs_grant(kind):
        await assert_provider_allowed(user_id, kind, default_kind=sandbox.provider)
    return tier


async def held_to_totals(user_id: str, kind: str) -> bool:
    """Asked before the capacity lock, which :func:`admit_new` runs under."""
    return provider_class(kind).metered and bool(await computer_allowance.applies(user_id))


async def admit_new(
    user_id: str, manager: Any, settings: Any, kind: str, tier: str, *, held_to_totals: bool
) -> None:
    """Refuse one more computer the user's plan has no room for, by its kind's
    ``settings``; the caller holds the capacity lock until its insert."""
    if not provider_class(kind).metered:
        return
    size = settings.size_of(tier)
    if await computer_allowance.admit(
        user_id, manager.settings_of, size, held_to_totals=held_to_totals
    ):
        return
    computer_allowance.refuse_outsized(settings, size)
    # The cap first: a user at it who asked for a size their plan
    # refuses would step down only to be refused again.
    await enforce_computer_count(user_id)
    await assert_spec_allowed(user_id, settings.plan_tier(tier))
    await enforce_computer_limit(user_id)
