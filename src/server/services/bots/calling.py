"""Whether others may call a person's bots.

A member calls their own bots in the group chats their seats cover. Others
who reach such a chat may call them there too while two things hold: the
owner's organization allows it (the ``bots.others_may_call`` rule of the
owner's policy, which binds its owners and admins as well), and the owner
turned it on (:data:`OWN_SWITCH`, off while absent). Only the owner seats
or moves a bot, so another person calls it only where it already sits.

A call by someone else runs as the owner and on the owner's credits, as
every turn of the bot does; what the bot reads names the caller as a member
of the chat, never as its user (``report_back.mention``). Both are read
again before each delivery, so turning either off drops the calls not yet
delivered.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable

from src.server.database.user import get_user_preferences
from src.server.services import account
from src.server.services.policy import BOTS_OTHERS_MAY_CALL, Setter

logger = logging.getLogger(__name__)

#: The owner's own switch in their ``other_preference``; absent means off.
OWN_SWITCH = "others_may_call_my_bots"


async def own_switch_on(owner_id: str, *, unknown_raises: bool = False) -> bool:
    """The owner's :data:`OWN_SWITCH`, read from the row so turning it off
    holds from the next call. A read that fails lets nobody else call, or
    with ``unknown_raises`` raises, so a delivery retries rather than drops
    the call for good."""
    try:
        prefs = await get_user_preferences(owner_id, cached=False)
    except Exception:  # noqa: BLE001 - a failed read grants nothing
        logger.warning("[bots.calling] preferences read failed for %s", owner_id, exc_info=True)
        if unknown_raises:
            raise
        return False
    return ((prefs or {}).get("other_preference") or {}).get(OWN_SWITCH) is True


async def organization_allows(owner_id: str, *, unknown_raises: bool = False) -> bool:
    """Whether the owner's policy allows others to call their bots. An
    account that cannot be read allows nothing, or with ``unknown_raises``
    raises ``AccountUnknown``, for a job that retries rather than drops."""
    standing = await account.read_standing(owner_id)
    if standing.policy is None:
        if unknown_raises and not standing.suspended:
            raise account.AccountUnknown()
        return False
    return not standing.suspended and standing.policy.allows(BOTS_OTHERS_MAY_CALL)


async def denied_by(member_id: str) -> Setter | None:
    """Who keeps the people of ``member_id``'s organization from calling each
    other's bots, whatever an owner chose; None when no rule does or the
    account cannot be read. Asked of the caller, never the owner: the answer
    is said to the caller, whose organization the owner may have left."""
    policy = (await account.read_standing(member_id)).policy
    if policy is None or policy.allows(BOTS_OTHERS_MAY_CALL):
        return None
    return policy.set_by(BOTS_OTHERS_MAY_CALL)


async def others_may_call(owner_id: str, *, unknown_raises: bool = False) -> bool:
    """Whether people other than ``owner_id`` may call their bots now. The
    switch is read first: it is off for most owners, whose account is then
    not read."""
    if not await own_switch_on(owner_id, unknown_raises=unknown_raises):
        return False
    return await organization_allows(owner_id, unknown_raises=unknown_raises)


async def owners_allowing(owners: Iterable[str]) -> frozenset[str]:
    """Those of ``owners`` who let others call their bots now."""
    unique = sorted(set(owners))
    allowed = await asyncio.gather(*map(others_may_call, unique))
    return frozenset(o for o, yes in zip(unique, allowed) if yes)
