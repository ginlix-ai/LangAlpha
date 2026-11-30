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

from dataclasses import dataclass
from functools import cache
from typing import Protocol

import src.packs as packs
from src.packs import PackError


class ConnectorFamily(Protocol):
    """A kind of connector one pack governs.

    ``name`` is unique across every pack on disk. ``member_for_url`` is the
    member a server address belongs to (a bare name such as ``"ibkr"``), or
    None when the address is not one of the family's.
    """

    name: str

    def member_for_url(self, url: str | None) -> str | None: ...


@dataclass(frozen=True)
class _Registry:
    running: tuple[ConnectorFamily, ...]
    #: (pack name, family) for each pack on disk this deployment does not run.
    absent: tuple[tuple[str, ConnectorFamily], ...]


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
    return _Registry(running=tuple(running), absent=tuple(absent))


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
