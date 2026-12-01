"""Families of connector a pack governs, known by the host they answer at.

A pack can carry rules for a kind of MCP server that the generic code must
not run as an ordinary one: a brokerage's orders, say, which only the pack
that knows them can authorise. The generic code asks here which family an
address belongs to rather than naming one.

A host claimed by a pack on disk that this deployment does not run is still
recognised, so every door can refuse it. Unrecognised, it would be served as
an ordinary connector with none of its pack's rules applied.

A family can also curate its members' tools: which group of consent reaches
each one, which are refused at every grant, and text added to a parameter's
description. The pack holds that as data; the questions asked of it (which
tools a grant permits or refuses, which group a tool is in) are answered here,
once, for every pack.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from copy import deepcopy
from dataclasses import dataclass, field
from functools import cached_property, lru_cache
from types import MappingProxyType
from typing import Any, Protocol

import src.packs as packs
from src.packs import PackError
from src.server.services.refusals import Refusal

#: The ``type`` of the refusal of a server no running pack can serve, and the
#: skip code a plugin's report gives it.
UNSERVED = "connector_unavailable"
#: Why such a server is refused, as a reason within a longer report.
UNSERVED_REASON = "this connector is not available on this server"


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


@dataclass(frozen=True)
class Group:
    """One unit of consent a family offers its members.

    ``order`` is display order. ``requires`` names groups that must be granted
    too for this one to be in force. ``words`` is how a refusal names the group
    to a person, since the page shows it as sent; empty, the key is respelled.
    """

    key: str
    order: int
    requires: tuple[str, ...] = ()
    words: str = ""


@dataclass(frozen=True)
class Curation:
    """What a pack decided about one member's tools.

    ``tools`` maps a group key to the tool names it reaches, spelled as the
    vendor publishes them. ``always_denied`` are tools read and kept away
    whatever is granted. ``overlays`` maps a tool to a parameter to text added
    to that parameter's description. An empty ``tools`` is a member the family
    knows and has not curated yet: a policy that refuses nothing, which is not
    the same as no policy at all.
    """

    tools: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    always_denied: frozenset[str] = frozenset()
    overlays: Mapping[str, Mapping[str, str]] = field(default_factory=dict)

    # Built once per curation rather than scanned per tool: a tools listing
    # annotates a whole vendor list in one pass. Keyed folded because the
    # names looked up are the vendor's, not ours.
    @cached_property
    def group_by_tool(self) -> Mapping[str, str]:
        from src.server.services.egress import fold_tool_name

        return {
            fold_tool_name(tool): key for key, tools in self.tools.items() for tool in tools
        }

    @cached_property
    def always_denied_folded(self) -> frozenset[str]:
        from src.server.services.egress import fold_tool_name

        return frozenset(fold_tool_name(t) for t in self.always_denied)


class ConnectorFamily(Protocol):
    """A kind of connector one pack governs.

    ``name`` is unique across every pack on disk. ``member_for_url`` is the
    member a server address belongs to (a bare name such as ``"ibkr"``), or
    None when the address is not one of the family's. ``presets`` names every
    member, in the order the pack lists them; it is read for a pack that does
    not run too, so it imports nothing but what names them.

    ``groups`` is every group of consent the family has, and ``curation`` a
    member's curation, None for a name the family does not know. Both are
    read only for a running pack, so they may import what governs the hosts.
    """

    name: str

    def member_for_url(self, url: str | None) -> str | None: ...

    def presets(self) -> Mapping[str, Preset]: ...

    def groups(self) -> tuple[Group, ...]: ...

    def curation(self, member: str) -> Curation | None: ...


@dataclass(frozen=True)
class Curated:
    """One member's curation read against its family's groups.

    Every question about a curation is answered here, for the pack's own
    callers and the generic ones alike. ``curation`` None is a member nobody
    curates, which every answer treats as an ordinary server: no policy.
    """

    groups: Mapping[str, Group]
    curation: Curation | None

    @property
    def _tools(self) -> Mapping[str, tuple[str, ...]] | None:
        return self.curation.tools if self.curation is not None else None

    def groups_for(self) -> tuple[Group, ...]:
        """The groups to offer, in display order: only those the member has
        tools in, so a member none of whose order tools are carried is never
        asked about trading."""
        curated = self._tools
        if not curated:
            return ()
        return tuple(sorted((self.groups[k] for k in curated), key=lambda g: g.order))

    def group_keys(self) -> tuple[str, ...]:
        return tuple(g.key for g in self.groups_for())

    def required_groups(self, key: str) -> tuple[str, ...]:
        """The groups that must also be granted for ``key`` to be in force.

        Only the ones the member offers, so a requirement on a group it does
        not have can never leave a group it does have ungrantable.
        """
        group = self.groups.get(key)
        offered = self._tools
        if group is None or not offered:
            return ()
        return tuple(req for req in group.requires if req in offered)

    def effective_capabilities(self, granted: Iterable[str]) -> tuple[str, ...]:
        """The granted groups in force: each one whose requirements are granted too.

        It narrows and never widens: a stored grant missing a requirement,
        written before the two were linked, reads as the dependent group not
        granted rather than as a grant nobody chose.
        """
        kept = tuple(granted)
        while True:
            held = set(kept)
            narrowed = tuple(
                key
                for key in kept
                if all(req in held for req in self.required_groups(key))
            )
            if narrowed == kept:
                return narrowed
            kept = narrowed

    def tools_for(self, granted: Iterable[str]) -> frozenset[str] | None:
        """The curated tools a grant permits, or None with no policy.

        For display and reasoning, **not the gate**: it says nothing about a
        tool in no group, so a gate reading it would refuse every tool a
        vendor publishes between releases. Enforcement reads ``denied_tools``.
        """
        if self.curation is None:
            return None
        curated = self.curation.tools
        if not curated:
            return frozenset()
        wanted = set(self.effective_capabilities(granted))
        return frozenset(
            tool for key, tools in curated.items() if key in wanted for tool in tools
        )

    def denied_tools(self, granted: Iterable[str]) -> frozenset[str] | None:
        """The curated tools this grant refuses: what enforcement reads.

        A tool in no group is in no denial, so one published after curation
        passes; a tool read and kept away (``always_denied``) is refused at
        every grant. A mistake here fails permissive, which is why callers
        still record that a policy was computed. None only with no policy; a
        member known but not curated yet denies nothing.
        """
        if self.curation is None:
            return None
        curated = self.curation.tools
        if not curated:
            return frozenset()
        # In force, not as stored: a group whose requirement was not granted
        # is refused like one that was declined.
        wanted = set(self.effective_capabilities(granted))
        return frozenset(
            tool for key, tools in curated.items() if key not in wanted for tool in tools
        ) | frozenset(self.curation.always_denied)

    def group_of_tool(self, tool: str) -> str | None:
        """The group a tool belongs to, None if no group names it.

        None does not say whether it is reachable (ask ``is_always_denied``).
        Matched folded, as the relay matches, so a recased or padded name is
        the same tool here as at the gate.
        """
        from src.server.services.egress import fold_tool_name

        by_tool = self.curation.group_by_tool if self.curation is not None else {}
        return by_tool.get(fold_tool_name(tool))

    def curates(self) -> bool:
        """Whether there is a map at all: a tool nobody classified at a
        curated member stays in the sandbox, while a server with no map binds
        however its row likes."""
        return bool(self._tools)

    def is_always_denied(self, tool: str) -> bool:
        """Whether a tool is refused whatever is granted: read and kept away,
        never merely unclassified. Folded as ``group_of_tool`` is."""
        from src.server.services.egress import fold_tool_name

        denied = self.curation.always_denied_folded if self.curation is not None else frozenset()
        return fold_tool_name(tool) in denied

    def group_words(self, key: str) -> str:
        group = self.groups.get(key)
        return group.words if group is not None and group.words else key.replace("_", " ")

    def overlay_tool_schemas(self, tools: list[dict]) -> list[dict]:
        """The same list with the curated text folded into parameter descriptions.

        Copies only what it changes; a member with no overlay gets its list
        back untouched.
        """
        per_tool = self.curation.overlays if self.curation is not None else None
        if not per_tool:
            return tools
        out: list[dict] = []
        for tool in tools:
            params = per_tool.get(tool.get("name", ""))
            props = (tool.get("input_schema") or {}).get("properties") or {}
            if not params or not props:
                out.append(tool)
                continue
            patched = deepcopy(tool)
            for param, text in params.items():
                prop = patched["input_schema"]["properties"].get(param)
                # The vendor writes this schema, and JSON Schema lets a property
                # be a bare boolean. There is nothing to append a description to
                # then, and raising here would cost the server its whole tool set.
                if not isinstance(prop, dict):
                    continue
                existing = (prop.get("description") or "").rstrip()
                prop["description"] = f"{existing} {text}".strip() if existing else text
            out.append(patched)
        return out


#: A member no running family curates.
_NO_POLICY = Curated(groups=MappingProxyType({}), curation=None)


@dataclass(frozen=True)
class _Registry:
    running: tuple[ConnectorFamily, ...]
    #: (pack name, family) for each pack on disk this deployment does not run.
    absent: tuple[tuple[str, ConnectorFamily], ...]
    #: The running families' presets, in declared order.
    presets: Mapping[str, Preset]
    #: Member name -> its family, for every family on disk.
    families: Mapping[str, ConnectorFamily]


def registry() -> _Registry:
    """The families of the packs on disk; the server reads it at boot so a
    clash stops the start rather than the first save."""
    return _registry(packs.declared("connector_families"))


@lru_cache(maxsize=8)
def _registry(declared: packs.Declared) -> _Registry:
    # Keyed on the packs' factories, running and not, so a test that runs
    # other packs reads its own families and nothing has to be reset.
    running_packs = {name for name, _ in declared.running}
    declared_by: dict[str, str] = {}
    running: list[ConnectorFamily] = []
    absent: list[tuple[str, ConnectorFamily]] = []
    for pack_name, factory in declared.all:
        for family in factory():
            # A host would answer to whichever was asked first, and the other
            # pack's rules would never be read for it.
            if family.name in declared_by:
                raise PackError(
                    f"the packs {declared_by[family.name]!r} and {pack_name!r} "
                    f"both declare the connector family {family.name!r}"
                )
            declared_by[family.name] = pack_name
            if pack_name in running_packs:
                running.append(family)
            else:
                absent.append((pack_name, family))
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


def unserved_refusal() -> Refusal:
    """The 403 for a connector whose pack this deployment does not run."""
    return Refusal(
        status_code=403,
        detail={"message": f"{UNSERVED_REASON.capitalize()}.", "type": UNSERVED},
    )


def refuse_unserved(url: str | None) -> None:
    """Refuse a server at a host a pack this deployment does not run claims
    (403): nothing here keeps that pack's rules, so it cannot run as an
    ordinary connector. Asked wherever an address is saved or put in use."""
    if unserved(url) is not None:
        raise unserved_refusal()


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


def curated(member: str | None) -> Curated:
    """``member``'s curation in the running family that knows it.

    Only running families are asked: a host whose pack does not run is
    refused before any question about its tools arises. A member none of them
    knows has no policy.
    """
    if member is not None:
        for family in registry().running:
            curation = family.curation(member)
            if curation is not None:
                return Curated({g.key: g for g in family.groups()}, curation)
    return _NO_POLICY


def group_keys_for(member: str | None) -> tuple[str, ...]:
    """Every group key ``member`` offers, in display order."""
    return curated(member).group_keys()


def effective_capabilities(member: str | None, granted: Iterable[str]) -> tuple[str, ...]:
    return curated(member).effective_capabilities(granted)


def denied_tools(member: str | None, granted: Iterable[str]) -> frozenset[str] | None:
    return curated(member).denied_tools(granted)


def group_of_tool(member: str | None, tool: str) -> str | None:
    return curated(member).group_of_tool(tool)


def is_always_denied(member: str | None, tool: str) -> bool:
    return curated(member).is_always_denied(tool)


def overlay_tool_schemas(member: str | None, tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return curated(member).overlay_tool_schemas(tools)
