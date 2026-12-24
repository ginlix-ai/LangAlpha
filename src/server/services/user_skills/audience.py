"""Which shipped skills a computer is given: one ``Audience`` of its owner,
resolved once per request where the owner is known, and one rule over it
(``computer_withheld_skills``).

A skill is withheld where its owner falls short of what it needs
(``SkillNeeds``): a shared workspace's holder goes without every skill whose
work is the sender's own data; whoever goes without a built-in server goes
without the skills that need it. The owner also needs every feature the
skill declares, and one of the roles it names, if it names any, as the
audience source it names says (``mcp_audience.source_roles``). Roles fail
closed: a source that cannot answer withholds the skill, since an admin's
how-to would show a member commands that refuse them. The turn reads the
answer off its config (``withheld_skills``).
The sandbox sync, Skills and Plugins pages and subagent settings ask the
rule with an audience of their own.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

from harness.config import plugins
from harness.config.plugins import SkillNeeds
from src.server.database.shared_workspaces import SharedRow, is_holder
from src.server.services.features import owner_flags
from src.server.services.mcp_audience import declared_builtins, source_roles

if TYPE_CHECKING:
    from src.server.services.mcp_config import BuiltinAccess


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
    #: The roles the owner holds, by the audience source word that said so.
    #: None for an audience built without asking, which judges no role
    #: (``workspace_skill_exclusions`` scopes servers alone). Within it, a
    #: word with no answer, or one never asked, withholds every skill whose
    #: roles it answers.
    roles: Mapping[str, frozenset[str] | None] | None = None

    def admits(self, needs: SkillNeeds) -> bool:
        if needs.own_data and self.holder:
            return False
        if needs.servers and needs.servers & self.servers_without:
            return False
        # A declaration that does not read is withheld whatever the account
        # holds, so an unread account changes nothing for it.
        if not needs.readable:
            return False
        if needs.roles and self.roles is not None:
            held = self.roles.get(needs.role_source or "")
            if held is None or held.isdisjoint(needs.roles):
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
        need = needs.get(name, SkillNeeds())
        if need.servers is None and (servers := shipped.get(bundle)):
            needs[name] = replace(need, servers=frozenset(servers))
    return needs


def server_requirements(needs: Mapping[str, SkillNeeds]) -> dict[str, frozenset[str]]:
    return {name: need.servers for name, need in needs.items() if need.servers}


def worker_withheld_skills(audience: Audience) -> frozenset[str]:
    """A discovery failure hides a skill here but cannot prune another worker's files."""
    from harness.core.mcp_registry import get_global_registry

    registry = get_global_registry()
    withheld = computer_withheld_skills(audience)
    if registry is None:
        return withheld
    return withheld | plugins.unavailable_skills(
        server_requirements(audience.needs), registry.connectors.keys()
    )


def computer_withheld_skills(audience: Audience) -> frozenset[str]:
    """The shipped skills a computer whose owner is ``audience`` is not
    given."""
    return frozenset(name for name, need in audience.needs.items() if not audience.admits(need))


async def workspace_skill_exclusions(workspace_id: str) -> tuple[set[str], frozenset[str]]:
    """Keep server exclusions local to the workspace's registry and links.
    Its siblings share the computer's upload and can still need those skills.
    """
    from src.server.database.user_skills import workspace_skill_switches

    disabled, servers = await workspace_skill_switches(workspace_id)
    if not servers:
        return disabled, frozenset()
    scope = Audience(shipped_skill_needs(), servers_without=frozenset(servers))
    return disabled, computer_withheld_skills(scope)


async def skill_audience(
    owner_id: str | None,
    *,
    flags: Mapping[str, bool] | None = None,
    shared: SharedRow | None = None,
    sender: str | None = None,
    access: BuiltinAccess | None = None,
    disabled_servers: frozenset[str] | None = None,
) -> Audience:
    """Resolve the owner's durable access, reusing reads already made by the caller."""
    from src.server.services.mcp_config import builtin_access

    needs = shipped_skill_needs()
    taught = frozenset(s for n in needs.values() for s in n.servers or ())
    gated = any(n.features for n in needs.values())
    words = sorted({n.role_source for n in needs.values() if n.roles and n.role_source})

    async def gone() -> frozenset[str]:
        if access is not None:
            return taught - access.available
        servers = [s for s in declared_builtins() if s.name in taught]
        if not servers:
            return taught
        current = await builtin_access(servers, owner_id, disabled=disabled_servers)
        return taught - current.available

    async def owned() -> Mapping[str, bool] | None:
        if not owner_id:
            return {}
        if flags is not None or not gated:
            return flags
        return await owner_flags(owner_id, shared=shared, sender=sender)

    async def held() -> dict[str, frozenset[str] | None]:
        # A shared workspace's holder holds no role: its members' rights do
        # not steer the agent there.
        if not owner_id or is_holder(owner_id):
            return dict.fromkeys(words, frozenset())
        answers = await asyncio.gather(*(source_roles(word, owner_id) for word in words))
        return dict(zip(words, answers, strict=True))

    servers_without, resolved, roles_held = await asyncio.gather(gone(), owned(), held())
    return Audience(
        needs,
        holder=bool(owner_id and is_holder(owner_id)),
        flags=resolved,
        servers_without=servers_without,
        roles=roles_held,
    )
