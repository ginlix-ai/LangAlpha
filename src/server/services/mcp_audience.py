"""Which built-in MCP servers a user goes without: those a shared
workspace's holder goes without, since it is no person
(``shared_workspaces.holder.withheld_from_holder``), and those whose
``audience`` does not admit the user.

Asked wherever a built-in or what teaches its use reaches a user: the
resolved set a turn's tools, wrappers, docs and prompt are built from; the
built-in list and its routes by name; the plugin cards; the skills listing
and skill pages; the vault's blueprints; the subagent settings' connectors
and skills; the skills a computer is given; and the egress relay, on every
request to such a server. Each answer is read then, from the config as it
stands and the roles the audience source gives at that moment; an answer the
source cannot give withholds. Its name stays reserved, so routes that take
any server name (a workspace's own switch, discovery) still know it.

Skills go with a server per bundle: those a bundle ships are withheld from
whoever goes without any server in it.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable, Set
from dataclasses import dataclass
from typing import TYPE_CHECKING

from src.server.database.shared_workspaces import is_holder

if TYPE_CHECKING:
    from harness.config.core import MCPAudience, MCPServerConfig

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Withheld:
    """The built-ins one user goes without, by name."""

    names: frozenset[str] = frozenset()
    #: Whether an audience source gave no answer, so a server the user is
    #: admitted to may be among ``names``: such a set is for now, never to
    #: be kept as the user's.
    unknown: bool = False


def _memo_key(word: str, user_id: str) -> str:
    return f"mcp_audience:unknown:{word}:{user_id}"


def _memo():
    """The Redis client the unknown answers are kept in, or None without one."""
    from src.utils.cache.redis_cache import get_cache_client

    cache = get_cache_client()
    return cache.client if cache.enabled and cache.client else None


async def _known_unknown(word: str, user_id: str) -> bool:
    """Whether the source ``word`` gave no answer for ``user_id`` within
    ``UNKNOWN_ROLES_MEMO_S``. Without Redis, or on its error, it did not."""
    client = _memo()
    if client is None:
        return False
    try:
        return bool(await client.exists(_memo_key(word, user_id)))
    except Exception:  # noqa: BLE001 - no memo is the cost
        logger.debug("[mcp_audience] memo read failed for %r", word, exc_info=True)
        return False


async def _remember_unknown(word: str, user_id: str) -> None:
    from src.server.services.egress.builtin_parts import UNKNOWN_ROLES_MEMO_S

    client = _memo()
    if client is None:
        return
    try:
        await client.set(_memo_key(word, user_id), 1, ex=UNKNOWN_ROLES_MEMO_S)
    except Exception:  # noqa: BLE001 - no memo is the cost
        logger.debug("[mcp_audience] memo write failed for %r", word, exc_info=True)


async def _roles(word: str, user_id: str) -> frozenset[str] | None:
    """The roles the audience source ``word`` says ``user_id`` holds, or
    None when it cannot say, whatever stopped it. None is remembered for a
    while (``_remember_unknown``); a set of roles never is."""
    from src.server.services.egress.builtin_parts import (
        ROLE_LOOKUP_TIMEOUT_S,
        audience_sources,
    )

    source = audience_sources().get(word)
    if source is None:
        # The deployment changed under this worker: the load refuses a word
        # no running part declares.
        logger.warning("[mcp_audience] no running part declares the audience source %r", word)
        return None
    if await _known_unknown(word, user_id):
        return None
    roles = await _ask(source, word, user_id, ROLE_LOOKUP_TIMEOUT_S)
    if roles is None:
        await _remember_unknown(word, user_id)
    return roles


async def _ask(source, word: str, user_id: str, limit: float) -> frozenset[str] | None:
    clock = asyncio.timeout(limit)
    try:
        async with clock:
            roles = await source.roles(user_id)
    except asyncio.CancelledError:
        task = asyncio.current_task()
        if task is None or task.cancelling():
            raise
        # The source's own, from a future of its that was cancelled, with no
        # cancellation of this task behind it: an answer it could not give.
        logger.warning(
            "[mcp_audience] the audience source %r cancelled its own read for user %s",
            word, user_id,
        )
        return None
    except Exception as e:  # noqa: BLE001 - withheld, and logged by type
        # By type alone: a source's error may quote what it read.
        logger.warning(
            "[mcp_audience] the audience source %r failed for user %s (%s)",
            word, user_id, type(e).__name__,
        )
        return None
    if clock.expired():
        # It held on through the cut-off and answered after it.
        logger.warning(
            "[mcp_audience] the audience source %r answered user %s past its time limit",
            word, user_id,
        )
        return None
    if roles is None:
        return None
    # A string is iterable too, and would admit by its letters.
    if not isinstance(roles, Set) or not all(isinstance(role, str) for role in roles):
        logger.warning(
            "[mcp_audience] the audience source %r answered %s, not a frozenset of roles",
            word, type(roles).__name__,
        )
        return None
    return frozenset(roles)


def _asks(audience: MCPAudience, user_id: str) -> str | None:
    """The source word whose answer admits ``user_id``, None when the
    audience settles it alone (listed, or no roles to hold)."""
    if user_id in audience.users or not audience.roles:
        return None
    return audience.role_source


def _admits(
    audience: MCPAudience, user_id: str, held: dict[str, frozenset[str] | None]
) -> bool | None:
    """Whether ``audience`` admits ``user_id`` given the roles ``held`` by
    source word; None when it turns on a source that gave no answer."""
    if user_id in audience.users:
        return True
    word = _asks(audience, user_id)
    if word is None:
        return False
    roles = held.get(word)
    if roles is None:
        return None
    return not roles.isdisjoint(audience.roles)


async def admitted(server: MCPServerConfig, user_id: str) -> bool:
    """Whether ``user_id`` is offered ``server`` by its audience now; an
    unknown answer is a no. A holder never is: it is no person."""
    audience = server.audience
    if audience is None:
        return True
    if is_holder(user_id):
        return False
    word = _asks(audience, user_id)
    held = {word: await _roles(word, user_id)} if word is not None else {}
    return _admits(audience, user_id, held) is True


async def admits(server: MCPServerConfig, user_id: str) -> bool:
    """Whether ``user_id`` is offered ``server``, as every resolve of their
    servers and the relay judge it: a holder by what it goes without, a
    person by the server's audience, an unknown answer a no. For a pack's
    tests, beside ``wire_headers``."""
    return server.name not in (await withheld_builtins([server], user_id)).names


async def withheld_builtins(servers: Iterable[MCPServerConfig], user_id: str) -> Withheld:
    """The built-ins among ``servers`` that ``user_id`` goes without. Each
    source is asked once, all of them at once, so the wait is one lookup's
    at most."""
    from src.server.services.shared_workspaces.holder import withheld_from_holder

    servers = list(servers)
    if is_holder(user_id):
        # Never asked of a source: the holder holds no role.
        return Withheld(frozenset(s.name for s in servers if withheld_from_holder(s)))
    limited = [s for s in servers if s.audience is not None]
    if not limited:
        return Withheld()
    words = sorted({w for s in limited if (w := _asks(s.audience, user_id)) is not None})
    answers = await asyncio.gather(*(_roles(word, user_id) for word in words))
    held = dict(zip(words, answers, strict=True))
    names: set[str] = set()
    unknown = False
    for server in limited:
        admits = _admits(server.audience, user_id, held)
        if admits is None:
            unknown = True
        if not admits:
            names.add(server.name)
    return Withheld(frozenset(names), unknown)


def _builtins() -> list[MCPServerConfig]:
    """Every built-in the config declares, switched off or not: one that is
    off still names its bundle, its skills and its blueprints."""
    from src.server import runtime

    config = runtime.agent_config
    return [] if config is None else list(config.mcp.servers)


async def withheld_for(user_id: str, *, only: str | None = None) -> Withheld:
    """The deployment's built-ins that ``user_id`` goes without, or of them
    only the one named ``only``, so no other's source is asked."""
    servers = [s for s in _builtins() if only is None or s.name == only]
    return await withheld_builtins(servers, user_id)


def audience_limited() -> frozenset[str]:
    """The built-ins with an audience: what a view built without asking who
    the user is leaves out, since it cannot say who is admitted."""
    return frozenset(s.name for s in _builtins() if s.audience is not None)


def bundle_skills(servers: Iterable[str]) -> frozenset[str]:
    """The skills shipped in the same bundle as any of ``servers``: they
    teach those servers' use, so whoever goes without one goes without
    them."""
    from src.server.services.plugins.bundled import enforcement_owners

    owners = enforcement_owners()
    bundles = {owners.servers[name] for name in servers if name in owners.servers}
    return frozenset(name for name, bundle in owners.skills.items() if bundle in bundles)


async def withheld_skills(user_id: str | None) -> frozenset[str]:
    """The skills ``user_id`` goes without (``bundle_skills`` of the
    built-ins they go without). Only a server whose bundle ships skills is
    asked about. With no user (an anonymous reader), every audience-limited
    server's are, since no audience admits one."""
    from src.server.services.plugins.bundled import enforcement_owners

    if not user_id:
        return bundle_skills(audience_limited())
    owners = enforcement_owners()
    teaching = set(owners.skills.values())
    servers = [s for s in _builtins() if owners.servers.get(s.name) in teaching]
    if not servers:
        return frozenset()
    return bundle_skills((await withheld_builtins(servers, user_id)).names)
