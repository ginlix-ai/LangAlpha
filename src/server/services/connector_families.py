"""Families of connector a pack governs, known by the host they answer at.

A pack can carry rules for a kind of MCP server that the generic code must
not run as an ordinary one: a brokerage's orders, say, which only the pack
that knows them can authorise. The generic code asks here which family an
address belongs to rather than naming one.

A host claimed by a pack on disk that this deployment does not run is still
recognised, so every door can refuse it. Unrecognised, it would be served as
an ordinary connector with none of its pack's rules applied.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from functools import cache
from typing import Protocol

import src.packs as packs
from src.packs import PackError


@dataclass(frozen=True)
class Preset:
    """A member as the pack ships it, ready to be switched on.

    ``name`` is both the member and the catalog row its sign-in saves, so the
    row is joined back to it by name and shown wearing its ``label``.
    ``description`` is stored on that row and reaches the agent's prompt.
    ``exclusive_connection`` marks a provider that keeps one connected AI
    platform per account and drops the previous one on a new grant.
    """

    name: str
    label: str
    url: str
    description: str
    exclusive_connection: bool = False


class ConnectorFamily(Protocol):
    """A kind of connector one pack governs.

    ``name`` is unique across every pack on disk. ``member_for_url`` is the
    member a server address belongs to (a bare name such as ``"ibkr"``), or
    None when the address is not one of the family's. ``presets`` names every
    member, in the order the pack lists them; it is read for a pack that does
    not run too, so it imports nothing but what names them.
    """

    name: str

    def member_for_url(self, url: str | None) -> str | None: ...

    def presets(self) -> Mapping[str, Preset]: ...


@dataclass(frozen=True)
class _Registry:
    running: tuple[ConnectorFamily, ...]
    #: (pack name, family) for each pack on disk this deployment does not run.
    absent: tuple[tuple[str, ConnectorFamily], ...]
    #: The running families' presets, in declared order.
    presets: Mapping[str, Preset]
    #: Member name -> its family, for every family on disk.
    families: Mapping[str, ConnectorFamily]


def _declared(pack: packs.Pack) -> tuple[ConnectorFamily, ...]:
    factory = pack.server.connector_families if pack.server is not None else None
    return tuple(factory()) if factory is not None else ()


@cache
def registry() -> _Registry:
    """The families, read once per process; the server reads it at boot so a
    clash stops the start rather than the first save."""
    loaded = packs.load_packs()
    running_names = {pack.name for pack in loaded}
    absent_packs = [
        pack for name, pack in packs.available_packs().items()
        if name not in running_names
    ]
    declared_by: dict[str, str] = {}
    running: list[ConnectorFamily] = []
    absent: list[tuple[str, ConnectorFamily]] = []
    for pack in (*loaded, *absent_packs):
        for family in _declared(pack):
            # A host would answer to whichever was asked first, and the other
            # pack's rules would never be read for it.
            if family.name in declared_by:
                raise PackError(
                    f"the packs {declared_by[family.name]!r} and {pack.name!r} "
                    f"both declare the connector family {family.name!r}"
                )
            declared_by[family.name] = pack.name
            if pack.name in running_names:
                running.append(family)
            else:
                absent.append((pack.name, family))
    families: dict[str, ConnectorFamily] = {}
    presets: dict[str, Preset] = {}
    for family in (*running, *(family for _, family in absent)):
        for name, preset in family.presets().items():
            # A row under the name is joined to one preset, so the other
            # family's would never be offered, and its rules never read.
            if name in families:
                raise PackError(
                    f"the connector families {families[name].name!r} and "
                    f"{family.name!r} both name the member {name!r}"
                )
            families[name] = family
            if family in running:
                presets[name] = preset
    return _Registry(
        running=tuple(running), absent=tuple(absent), presets=presets, families=families
    )


def member_for_url(url: str | None) -> str | None:
    """The member of a running pack's family that ``url`` belongs to."""
    for family in registry().running:
        if (member := family.member_for_url(url)) is not None:
            return member
    return None


def unserved(url: str | None) -> str | None:
    """The pack this deployment does not run whose family claims ``url``.

    Such a server is refused at every door, since nothing here applies the
    rules that pack keeps for it.
    """
    for pack_name, family in registry().absent:
        if family.member_for_url(url) is not None:
            return pack_name
    return None


def recognised(url: str | None) -> bool:
    """Whether any pack on disk claims ``url``, running or not."""
    return member_for_url(url) is not None or unserved(url) is not None


def preset(name: str) -> Preset | None:
    """The running preset a catalog row of this name is joined to."""
    return registry().presets.get(name)


def presets() -> tuple[Preset, ...]:
    """Every running preset, in declared order."""
    return tuple(registry().presets.values())


def preset_for_url(url: str | None) -> Preset | None:
    """The running preset of the member ``url`` belongs to."""
    member = member_for_url(url)
    return preset(member) if member is not None else None


def reserved_names() -> frozenset[str]:
    """Names no row but a family's own may take.

    A pack that does not run keeps its names, so turning it on later cannot
    meet a server a user gave one of them meanwhile.
    """
    return frozenset(registry().families)


def family_of(member: str) -> ConnectorFamily | None:
    """The family on disk that names ``member``, running or not."""
    return registry().families.get(member)
