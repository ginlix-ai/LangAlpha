"""Packs: the product areas a deployment is built with.

A pack is one product area: its code in one folder here and any plugin
bundles it ships under ``plugins/``. Its ``pack.py`` names what the area adds,
and the code that assembles the system asks the loaded packs for it rather
than naming a product area itself. Which packs run is the ``packs`` list in
``config.yaml``.

A pack's description is fixed for the life of the process and the same on
every worker. It is configuration, never something a request reads to learn
what is running.
"""

from __future__ import annotations

import importlib
from collections.abc import Awaitable, Callable, Iterable, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, NamedTuple

from src.config.settings import get_packs

if TYPE_CHECKING:
    from fastapi import APIRouter

    from ptc_agent.agent.parts import AgentPart
    from src.server.services.connector_families import ConnectorFamily
    from src.server.services.mcp_config import ResolvedMCP
    from src.server.services.pending_work import PendingWork


class PackError(RuntimeError):
    """A pack named in ``config.yaml`` cannot be loaded as written."""


@dataclass(frozen=True)
class HttpPart:
    """The routes a pack serves.

    ``routers`` are included in the order given, after the server's own, so a
    pack's route never answers a request one of those matches.
    ``gzip_exempt_prefixes`` are path prefixes whose responses GZip leaves as
    they are.
    """

    routers: tuple[APIRouter, ...] = ()
    gzip_exempt_prefixes: tuple[str, ...] = ()


@dataclass(frozen=True)
class TurnIds:
    """The ids that name one turn, from which a pack makes its turn inputs."""

    user_id: str | None
    workspace_id: str
    thread_id: str
    run_id: str
    turn_index: int


@dataclass(frozen=True)
class ServerPart:
    """What a pack adds to the server process.

    Every field holds functions or names, so reading one imports nothing:
    the drain can ask for ``turn_starters`` without the pack's routes being
    built.

    ``http`` returns the pack's routes; the server calls it once, where it
    includes its own.

    ``boot_checks`` run before the server opens anything, and one that raises
    stops the boot. ``outbox_executors`` are the pack's
    ``register_outbox_executors`` functions, called before the outbox drainer
    starts; a job whose kind no executor claims fails each attempt until it
    is dead.

    ``services`` is the pack's background work, each a context manager that
    starts it on entry and stops it on exit. They are entered in the order
    given once the server's own services run. At shutdown the server first
    drains its turns, then exits them in reverse, then stops its own, so a
    pack's service may rely on any of the server's but the loops that start
    turns.

    ``turn_starters`` names each loop of the pack's that can start a turn,
    with the function that stops it. A server draining for a restart stops
    them with its own, so no turn starts on a process about to exit; the
    drain can come before shutdown, so a service that starts turns is named
    here as well as stopped by its own exit.

    ``turn_inputs`` makes what the pack's agent part needs for one turn that
    only the server can make, from the turn's ids. The value is handed to the
    agent part of the same name as it is, which alone knows what it is; None
    means there is nothing to hand over for that turn. A pack's agent part
    carries the pack's name, so the value reaches it.

    ``wakeup_kinds`` and ``automation_triggers`` name the kinds of wakeup and
    the automation trigger types the pack's services fire, so a kind is
    offered only where something will fire it. No two packs on disk declare
    one name, whether or not they run.

    ``connector_families`` returns the families of connector the pack
    governs, each known by the hosts its members answer at
    (``src.server.services.connector_families``). The server also calls it
    for a pack on disk it does not run, only to recognise that pack's hosts
    and refuse them, so the function imports nothing but what names the
    hosts. No two packs on disk declare one family name.

    ``pending_work`` returns what the pack keeps waiting on something the
    server can take away (a thread, the turns a fork cuts, a connection), and
    is told when it goes, in the transaction that takes it
    (``src.server.services.pending_work``).

    ``turn_profile`` reads what the pack adds to the turn's user profile off
    the workspace's resolved MCP state, None for nothing. It is read with the
    resolve rather than at each turn, so the keys move only when a setting
    does; no two running packs may give one key.
    """

    http: Callable[[], HttpPart] | None = None
    boot_checks: tuple[Callable[[], None], ...] = ()
    outbox_executors: tuple[Callable[[], None], ...] = ()
    services: tuple[Callable[[], AbstractAsyncContextManager[None]], ...] = ()
    turn_starters: tuple[tuple[str, Callable[[], Awaitable[None]]], ...] = ()
    turn_inputs: Callable[[TurnIds], Any] | None = None
    wakeup_kinds: tuple[str, ...] = ()
    automation_triggers: tuple[str, ...] = ()
    connector_families: Callable[[], tuple[ConnectorFamily, ...]] | None = None
    pending_work: Callable[[], PendingWork] | None = None
    turn_profile: Callable[[ResolvedMCP], Mapping[str, Any] | None] | None = None


@dataclass(frozen=True)
class Pack:
    """One product area, named after its folder under ``src/packs``.

    A pack's parts hold functions and no code of the area itself, so loading
    one imports none of what it adds, and code with no server beside it can
    still read the pack list.
    """

    name: str
    server: ServerPart | None = None
    agent: AgentPart | None = None


def _load_pack(name: str) -> Pack:
    pack = getattr(importlib.import_module(f"{__name__}.{name}.pack"), "PACK", None)
    if not isinstance(pack, Pack):
        raise PackError(
            f"src/packs/{name}/pack.py has no PACK that is a src.packs.Pack"
        )
    if pack.name != name:
        raise PackError(f"src/packs/{name}/pack.py names its pack {pack.name!r}")
    # The server hands a pack's turn inputs to the agent part by the pack's
    # name, so a part named otherwise would be handed nothing.
    if pack.agent is not None and pack.agent.name != name:
        raise PackError(
            f"src/packs/{name}/pack.py names its agent part {pack.agent.name!r}; "
            f"a pack's agent part carries the pack's name"
        )
    return pack


@cache
def available_packs() -> Mapping[str, Pack]:
    """Every pack on disk, by name: each folder under ``src/packs`` with a
    ``pack.py``, whether or not this deployment runs it."""
    here = Path(__file__).parent
    names = sorted(
        path.parent.name
        for path in here.glob("*/pack.py")
        if path.parent.name.isidentifier()
    )
    return MappingProxyType({name: _load_pack(name) for name in names})


@cache
def load_packs() -> tuple[Pack, ...]:
    """The packs this deployment runs, in the order ``config.yaml`` lists them.

    Read once: a list edited while the process runs takes effect at restart,
    since what the packs added is already wired in.
    """
    names = get_packs()
    for name in names:
        if not name.isidentifier():
            raise PackError(
                f"config.yaml lists the pack {name!r}; a pack is named after "
                f"its folder under src/packs"
            )
        if names.count(name) > 1:
            raise PackError(f"config.yaml lists the pack {name!r} twice")
    on_disk = available_packs()
    for name in names:
        if name not in on_disk:
            raise PackError(
                f"config.yaml lists the pack {name!r}, and there is no "
                f"src/packs/{name}/pack.py"
            )
    loaded = tuple(on_disk[name] for name in names)
    # A kind's rows are fired by the one pack that declares it, so two
    # declaring it would fire each row twice. Packs that do not run count
    # too, so turning one on never decides who owns a kind.
    for field, what in (
        ("wakeup_kinds", "wakeup kind"),
        ("automation_triggers", "automation trigger type"),
    ):
        owner: dict[str, str] = {}
        for pack_name, kinds in _declared(field, loaded).all:
            for kind in kinds:
                if kind in owner:
                    raise PackError(
                        f"the packs {owner[kind]!r} and {pack_name!r} both "
                        f"declare the {what} {kind!r}"
                    )
                owner[kind] = pack_name
    return loaded


class Declared(NamedTuple):
    """One ``ServerPart`` field as the packs on disk set it, each value with
    its pack's name: the running packs' in the order ``config.yaml`` lists
    them, then the others' by name. A pack that leaves the field unset is
    left out."""

    running: tuple[tuple[str, Any], ...]
    absent: tuple[tuple[str, Any], ...]

    @property
    def all(self) -> tuple[tuple[str, Any], ...]:
        return (*self.running, *self.absent)


def _set_by(packs: Iterable[Pack], field: str) -> tuple[tuple[str, Any], ...]:
    return tuple(
        (pack.name, value)
        for pack in packs
        if pack.server is not None and (value := getattr(pack.server, field)) is not None
    )


def _declared(field: str, loaded: tuple[Pack, ...]) -> Declared:
    running = {pack.name for pack in loaded}
    return Declared(
        running=_set_by(loaded, field),
        absent=_set_by(
            (pack for name, pack in available_packs().items() if name not in running),
            field,
        ),
    )


def declared(field: str) -> Declared:
    """What the running packs and the packs on disk that do not run set
    ``field`` of their ``ServerPart`` to.

    A name a pack that does not run declares is still that pack's: the
    server refuses it rather than treat it as one nothing declares.
    """
    return _declared(field, load_packs())


def agent_parts() -> tuple[AgentPart, ...]:
    """What the loaded packs add to an agent, in pack order.

    A process that builds agents installs these where it starts
    (``ptc_agent.agent.parts.install``); one that does not builds the agent
    with no product area in it.
    """
    return tuple(pack.agent for pack in load_packs() if pack.agent is not None)


def absent_agent_parts() -> tuple[AgentPart, ...]:
    """What the packs on disk this deployment does not run would add to an
    agent, which a process installs beside its own parts so the agent can
    tell a name one of them defines from a name nothing defines
    (``ptc_agent.agent.parts.install``)."""
    running = {pack.name for pack in load_packs()}
    return tuple(
        pack.agent
        for name, pack in available_packs().items()
        if name not in running and pack.agent is not None
    )


def wakeup_kinds() -> tuple[str, ...]:
    """The kinds of wakeup the loaded packs fire, in pack order."""
    return tuple(kind for _, kinds in declared("wakeup_kinds").running for kind in kinds)


def automation_triggers() -> tuple[str, ...]:
    """The automation trigger types the loaded packs fire, in pack order."""
    return tuple(
        kind for _, kinds in declared("automation_triggers").running for kind in kinds
    )


def turn_inputs(ids: TurnIds) -> dict[str, Any]:
    """What the loaded packs make for the turn ``ids`` names, by pack name:
    the agent build's ``part_inputs``."""
    inputs: dict[str, Any] = {}
    for pack in load_packs():
        if pack.server is None or pack.server.turn_inputs is None:
            continue
        value = pack.server.turn_inputs(ids)
        if value is not None:
            inputs[pack.name] = value
    return inputs
