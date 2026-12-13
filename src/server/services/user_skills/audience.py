"""Which shipped skills a computer is given: one ``Audience`` of its owner,
resolved once per request where the owner is known, and one rule over it
(``computer_withheld_skills``).

A skill is withheld where its owner falls short of what it needs
(``SkillNeeds``): a shared workspace's holder goes without every skill whose
work is the sender's own data; whoever goes without a built-in server goes
without the skills shipped in its bundle, which teach its use; and an owner
without one of a skill's declared features goes without that skill. The
turn reads the answer off its config (``withheld_skills``); the computer's
sync, the Skills and Plugins pages and the subagent settings ask the rule
with an audience of their own.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, replace

from harness.config import plugins
from harness.config.plugins import SkillNeeds
from src.server.database.shared_workspaces import SharedRow, is_holder
from src.server.services.features import owner_flags
from src.server.services.mcp_audience import Withheld, audience_limited, declared_builtins, withheld_builtins


@dataclass(frozen=True)
class Audience:
    """Whom a computer's skills are for, as ``computer_withheld_skills``
    reads it."""

    #: What each shipped skill needs (``shipped_skill_needs``), read once with
    #: the audience.
    needs: Mapping[str, SkillNeeds]
    #: A shared workspace's holder, which no one's own data reaches.
    holder: bool = False
    #: The owner's resolved features. None while no account could be read:
    #: nothing is withheld for a feature then, since a skill is instructions
    #: alone and every command it names checks access itself, whereas taking
    #: it away for an auth-service blip would move the delivery signature,
    #: re-sync the computer and change the turn's skills block, only to put
    #: it all back on the next turn.
    flags: Mapping[str, bool] | None = None
    #: The built-ins the owner goes without.
    servers_without: frozenset[str] = frozenset()

    def admits(self, needs: SkillNeeds) -> bool:
        if needs.own_data and self.holder:
            return False
        if needs.servers & self.servers_without:
            return False
        # A declaration that does not read is withheld whatever the account
        # holds, so an unread account changes nothing for it.
        if not needs.readable:
            return False
        if self.flags is None:
            return True
        return all(self.flags.get(k, False) for k in needs.features)


def shipped_skill_needs() -> dict[str, SkillNeeds]:
    """What each shipped skill needs: its bundle's declarations
    (``plugins.skill_needs``) and the built-ins shipped in its bundle."""
    from src.server.services.plugins.bundled import enforcement_owners

    owners = enforcement_owners()
    shipped: dict[str, set[str]] = {}
    for server, bundle in owners.servers.items():
        shipped.setdefault(bundle, set()).add(server)
    needs = plugins.skill_needs()
    for name, bundle in owners.skills.items():
        if servers := shipped.get(bundle):
            needs[name] = replace(needs.get(name, SkillNeeds()), servers=frozenset(servers))
    return needs


def computer_withheld_skills(audience: Audience) -> frozenset[str]:
    """The shipped skills a computer whose owner is ``audience`` is not
    given."""
    return frozenset(name for name, need in audience.needs.items() if not audience.admits(need))


async def skill_audience(
    owner_id: str | None,
    *,
    flags: Mapping[str, bool] | None = None,
    shared: SharedRow | None = None,
    sender: str | None = None,
    without: Withheld | None = None,
) -> Audience:
    """The audience of ``owner_id``'s computer. ``flags`` (the owner's
    resolved features), ``shared`` (a holder's row), ``sender`` (a turn's
    sender, through whose account a holder's features resolve) and
    ``without`` (the built-ins the owner goes without, every one asked) are
    what the caller already holds, so nothing is read twice; the rest is read
    only where a shipped skill needs it. With no owner (an anonymous reader),
    every skill a server's audience or a feature limits is withheld, since
    neither admits one."""
    needs = shipped_skill_needs()
    if not owner_id:
        return Audience(needs, flags={}, servers_without=audience_limited())
    taught = frozenset().union(*(n.servers for n in needs.values()))
    gated = any(n.features or not n.readable for n in needs.values())

    async def gone() -> frozenset[str]:
        if without is not None:
            return without.names
        servers = [s for s in declared_builtins() if s.name in taught]
        return (await withheld_builtins(servers, owner_id)).names if servers else frozenset()

    async def owned() -> Mapping[str, bool] | None:
        if flags is not None or not gated:
            return flags
        return await owner_flags(owner_id, shared=shared, sender=sender)

    servers_without, resolved = await asyncio.gather(gone(), owned())
    return Audience(
        needs, holder=is_holder(owner_id), flags=resolved, servers_without=servers_without
    )
