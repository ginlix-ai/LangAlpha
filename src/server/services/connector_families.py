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

Some tools a family governs act for the user in a way only the family can
authorise call by call (a brokerage's orders). The curation names them, a
policy rule of the family's withholds what it cannot vouch for, and the relay
asks the family to authorise each such call's frame before it leaves.

Whether such a call stops for the user first is one family's approval scheme
(``ApprovalScheme``): the modes a governed action can be in, the user's
standing that bounds them, and each connection's switch per mode.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from copy import deepcopy
from dataclasses import dataclass, field
from functools import cached_property, lru_cache
from types import MappingProxyType
from typing import Any, Literal, Protocol, get_args, runtime_checkable

import src.packs as packs
from src.packs import PackError
from src.server.contracts.refusals import Refusal
from src.utils.refusals import refused

logger = logging.getLogger(__name__)

#: The ``type`` of the refusal of a server no running pack can serve, and the
#: skip code a plugin's report gives it.
UNSERVED = "connector_unavailable"
#: Why such a server is refused, as a reason within a longer report.
UNSERVED_REASON = "this connector is not available on this server"

# The paths a tool can take to the model: a sandbox wrapper the model calls from
# code it runs on the computer (``computer``), a JSON tool call (``direct``), or
# one of each. Here because a group's policy is written in this vocabulary and
# the binder reads the group.
Binding = Literal["computer", "direct", "both"]
ALL_BINDINGS: frozenset[Binding] = frozenset(get_args(Binding))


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
    ``rule_gated`` puts the group's tools under the family's policy rule
    (``ConnectorFamily.policy_rule``): the rule withholds them.

    ``default_binding`` is the path the group's tools take when nothing on
    the row says otherwise, and ``allowed_bindings`` the paths a row's map or
    preset may move them onto: the binder clamps its answer to that set, so a
    group naming one path holds every tool on it.
    """

    key: str
    order: int
    requires: tuple[str, ...] = ()
    words: str = ""
    rule_gated: bool = False
    default_binding: Binding = "computer"
    allowed_bindings: frozenset[Binding] = ALL_BINDINGS
    #: Every tool a member has in this group only reads, so a page may call it
    #: unattended (``Curated.reads``).
    reads: bool = False

    def __post_init__(self) -> None:
        # A word the binder does not know never matches a row's, so the group
        # would resolve every tool to it and refuse every override.
        unknown = sorted(set(self.allowed_bindings) - ALL_BINDINGS)
        if unknown:
            raise ValueError(
                f"{self.key!r}: {unknown} are not bindings; a binding is one of "
                f"{sorted(ALL_BINDINGS)}"
            )
        # The clamp falls back to the default, so a default outside the
        # allowed set would be a group nothing can resolve.
        if self.default_binding not in self.allowed_bindings:
            raise ValueError(
                f"{self.key!r}: default binding {self.default_binding!r} is not "
                f"among its allowed bindings {sorted(self.allowed_bindings)}"
            )


@dataclass(frozen=True)
class GovernedAction:
    """What a governed tool does, in the words the tool's stamp carries:
    ``action`` (``place``, ``cancel``, ...) and ``mode`` (``live``, ...)."""

    # None means the request determines the action. The mode here selects
    # the approval setting, independent of the resolved execution account.
    action: str | None
    mode: str


@dataclass(frozen=True)
class Curation:
    """What a pack decided about one member's tools.

    ``tools`` maps a group key to the tool names it reaches, spelled as the
    vendor publishes them. ``always_denied`` are tools read and kept away
    whatever is granted. ``overlays`` maps a tool to a parameter to text added
    to that parameter's description. An empty ``tools`` is a member the family
    knows and has not curated yet: a policy that refuses nothing, which is not
    the same as no policy at all. ``actions`` names the governed tools, whose
    every call the family authorises (``ConnectorFamily.authorize_frame``).
    """

    tools: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    always_denied: frozenset[str] = frozenset()
    overlays: Mapping[str, Mapping[str, str]] = field(default_factory=dict)
    actions: Mapping[str, GovernedAction] = field(default_factory=dict)
    # An explicit mapping limits the OAuth request to selected groups. An
    # unmapped member keeps using the provider's advertised scopes.
    oauth_scopes: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    allow_unclassified: bool = True
    # The tools that only read in a group that also writes, by name.
    reads: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        if self.oauth_scopes and (
            self.oauth_scopes.keys() != self.tools.keys()
            or not all(self.oauth_scopes.values())
        ):
            raise ValueError("OAuth scopes must cover every capability group")

    # Built once per curation rather than scanned per tool: a tools listing
    # annotates a whole vendor list in one pass. Keyed folded because the
    # names looked up are the vendor's, not ours.
    @cached_property
    def group_by_tool(self) -> Mapping[str, str]:
        from src.server.services.egress.naming import fold_tool_name

        return {
            fold_tool_name(tool): key for key, tools in self.tools.items() for tool in tools
        }

    @cached_property
    def always_denied_folded(self) -> frozenset[str]:
        from src.server.services.egress.naming import fold_tool_name

        return frozenset(fold_tool_name(t) for t in self.always_denied)

    @cached_property
    def reads_folded(self) -> frozenset[str]:
        from src.server.services.egress.naming import fold_tool_name

        return frozenset(fold_tool_name(t) for t in self.reads)

    @cached_property
    def actions_folded(self) -> Mapping[str, GovernedAction]:
        from src.server.services.egress.naming import fold_tool_name

        return {fold_tool_name(tool): action for tool, action in self.actions.items()}


class GovernedFrame(Protocol):
    """One governed call the family let through the relay.

    ``claim`` takes the call's one dispatch right before it is sent, and
    raises the relay's own ``RelayRejection`` when it is already taken.
    ``audit`` writes the call down once the vendor answered: ``machine`` is
    the caller's machine, ``status`` the vendor's HTTP status.
    """

    async def claim(self) -> None: ...

    def audit(self, machine: str, status: int) -> None: ...


@runtime_checkable
class ReopenableFrame(GovernedFrame, Protocol):
    """A governed frame that can hand back what ``claim`` took.

    The relay calls ``reopen`` when the vendor answered the frame by asking
    for input (an ``input_required`` result), which runs nothing, and before
    the question reaches the caller, so the call's continuation, the same
    call carrying the answers, finds the dispatch free and claims it as the
    one frame that can run. A frame that is not one keeps its dispatch taken,
    and its continuation is refused by ``claim``.
    """

    async def reopen(self) -> None: ...


class Level(Protocol):
    """A user's standing under an approval scheme, opaque to generic code.

    ``value`` is how it is stored and sent, the catalog's
    ``trading_permission`` among them.
    """

    @property
    def value(self) -> str: ...


class ApprovalScheme(Protocol):
    """Whether a governed call stops for the user first, per mode.

    ``modes`` is every mode a governed action can be in, in display order.
    ``level_of`` reads the user's standing off a catalog row the read joined
    it onto (None or no join reads as the default). ``approval_map`` answers
    each mode for a row's stored switches under that standing;
    ``refusal`` says why a change to the switches cannot be stored under it,
    None when it can; ``to_store`` is what a write stores once the change
    lands. ``stored`` is whatever the row's column holds, in any shape the
    scheme ever wrote.
    """

    @property
    def modes(self) -> tuple[str, ...]: ...

    def level_of(self, row: Mapping[str, object] | None) -> Level: ...

    def approval_map(self, stored: object, level: Level) -> dict[str, bool]: ...

    def refusal(self, changes: Mapping[str, bool], level: Level) -> str | None: ...

    def to_store(self, stored: object, changes: Mapping[str, bool]) -> dict[str, bool]: ...


@runtime_checkable
class PreapprovalScheme(Protocol):
    """What an :class:`ApprovalScheme` has as well where the user can approve
    calls ahead: the modes it asks in, under a row's stored switches and that
    standing, where something they approved can still let a call out."""

    def preapproval_modes(self, stored: object, level: Level) -> frozenset[str]: ...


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

    ``policy_rule`` is the policy rule (``src.server.services.policy``) that
    withholds what the family cannot vouch for: its ``rule_gated`` groups'
    tools, and a tool nobody classified, which may be one of those. Empty, no
    rule applies.

    ``authorize_frame`` lets one call to a governed tool (one the member's
    curation names in ``actions``) through the relay, or refuses it with the
    relay's ``RelayRejection``. It reads what the call is (the vendor's tool
    name, the arguments about to be forwarded, the user the relay token is
    for, the request's headers) and answers with the frame to claim and
    audit, or None when there is nothing to either.

    ``approvals`` is the scheme that says whether a governed call asks the
    user first, None (or left unset) for a family with none. At most one
    running family gives one, and it is read when the registry is built, so
    building it imports nothing that governs the hosts.
    """

    name: str
    policy_rule: str
    approvals: ApprovalScheme | None

    def member_for_url(self, url: str | None) -> str | None: ...

    def presets(self) -> Mapping[str, Preset]: ...

    def groups(self) -> tuple[Group, ...]: ...

    def curation(self, member: str) -> Curation | None: ...

    async def authorize_frame(
        self,
        member: str,
        *,
        tool: str,
        arguments: Mapping[str, Any],
        user_id: str,
        headers: Mapping[str, str] | None,
    ) -> GovernedFrame | None: ...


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

    def requested_scope(self, selected: Iterable[str]) -> str | None:
        if not self.curation or not self.curation.oauth_scopes:
            return None
        scopes = self.curation.oauth_scopes
        return " ".join(dict.fromkeys(
            scope for key in self.effective_capabilities(selected)
            for scope in scopes[key]
        ))

    def granted_groups(
        self, selected: list[str] | None, scope: str | None
    ) -> list[str] | None:
        """Intersect the original selection with the token and its dependencies."""
        if not self.curation or not self.curation.oauth_scopes:
            return selected
        issued = set((scope or "").split())
        scopes = self.curation.oauth_scopes
        return list(self.effective_capabilities(
            key for key in selected or () if key in scopes and issued.issuperset(scopes[key])
        ))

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

        This finite set cannot include future tools. At discovery and call
        time also check is_always_denied for closed catalogs. A tool read
        and kept away (``always_denied``) is refused at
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
        from src.server.services.egress.naming import fold_tool_name

        by_tool = self.curation.group_by_tool if self.curation is not None else {}
        return by_tool.get(fold_tool_name(tool))

    def curates(self) -> bool:
        """Whether there is a map at all: a tool nobody classified at a
        curated member stays in the sandbox, while a server with no map binds
        however its row likes."""
        return bool(self._tools)

    def never_classified(self, tool: str) -> bool:
        """Whether ``tool`` is one this member's curation has not read: in no
        group, not governed, and not read and kept away
        (``is_always_denied``). Such a tool stays in the sandbox and passes at
        every grant; a page or a log names it apart from one held back on
        purpose. False where nothing is curated."""
        return (
            self.curates()
            and self.group_of_tool(tool) is None
            and self.governed_action(tool) is None
            and not self.is_always_denied(tool)
        )

    def permits(self, tool: str, denied: Iterable[str] | None) -> bool:
        """Apply a saved grant and the current catalog to a discovered name."""
        from src.server.services.egress.naming import folded_contains

        return not self.is_always_denied(tool) and not folded_contains(denied, tool)

    def is_always_denied(self, tool: str) -> bool:
        """Whether a tool is refused whatever is granted: read and kept away,
        never merely unclassified. Folded as ``group_of_tool`` is."""
        from src.server.services.egress.naming import fold_tool_name

        if self.curation is None:
            return False
        name = fold_tool_name(tool)
        return name in self.curation.always_denied_folded or (
            not self.curation.allow_unclassified and name not in self.curation.group_by_tool
        )

    def governed_action(self, tool: str) -> GovernedAction | None:
        """What a governed tool does, None for any other tool.

        The predicate the binder, the gate and the stamp all read, so "is this
        governed" is answered once. Folded as ``group_of_tool`` is.
        """
        from src.server.services.egress.naming import fold_tool_name

        if self.curation is None:
            return None
        return self.curation.actions_folded.get(fold_tool_name(tool))

    def reads(self, tool: str) -> bool:
        """Whether we know ``tool`` only reads: its group does, or it is named
        as one that does. False for a tool nobody classified, which may still
        say so itself (the vendor's read-only hint)."""
        from src.server.services.egress.naming import fold_tool_name

        if self.curation is None or self.governed_action(tool) is not None:
            return False
        group = self.groups.get(self.group_of_tool(tool) or "")
        return (group is not None and group.reads) or (
            fold_tool_name(tool) in self.curation.reads_folded
        )

    def rule_withholds(self, tool: str) -> bool:
        """Whether the family's policy rule covers this tool: one of a
        ``rule_gated`` group, or one no group classifies.

        Unlike ``denied_tools``, a tool nobody classified is covered: one a
        vendor adds between releases may well be of a gated kind, and a
        restriction is not lifted by our not knowing. A member nobody curates
        carries nothing the rule sees.
        """
        if self.curation is None:
            return False
        key = self.group_of_tool(tool)
        if key is None:
            return True
        group = self.groups.get(key)
        return group is not None and group.rule_gated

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
    #: The one running family's approval scheme, None when none gives one.
    approvals: ApprovalScheme | None = None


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
    everyone = (*running, *(family for _, family in absent))
    for family in everyone:
        for name, preset in family.presets().items():
            # A row saved from the preset would be governed by the family
            # its address answers to, not the one that offered it.
            for other in everyone:
                if other is family:
                    continue
                if (claimed := other.member_for_url(preset.url)) is not None:
                    raise PackError(
                        f"the connector family {family.name!r} offers {name!r} at "
                        f"{preset.url!r}, which the family {other.name!r} claims as "
                        f"its member {claimed!r}"
                    )
    approvals: ApprovalScheme | None = None
    approving: str | None = None
    for family in running:
        scheme = getattr(family, "approvals", None)
        if scheme is None:
            continue
        # One switch per mode on a row and one standing per user: two schemes
        # would each answer for the other's calls.
        if approving is not None:
            raise PackError(
                f"the connector families {approving!r} and {family.name!r} both "
                f"give an approval scheme; at most one running family may"
            )
        approvals, approving = scheme, family.name
    return _Registry(
        running=tuple(running),
        absent=tuple(absent),
        presets=presets,
        families=families,
        approvals=approvals,
    )


def member_for_url(url: str | None) -> str | None:
    """The member of a running pack's family that ``url`` belongs to."""
    for family in registry().running:
        if (member := family.member_for_url(url)) is not None:
            return member
    return None


def unserved(url: str | None) -> str | None:
    """The pack this deployment does not run whose family claims ``url``,
    None where a running family claims it too.

    Such a server is refused at every door, since nothing here applies the
    rules that pack keeps for it. One a running family serves is that
    family's to govern, so it is not refused for another pack's claim.
    """
    if member_for_url(url) is not None:
        return None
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


def _governing(member: str | None) -> tuple[ConnectorFamily, Curated] | None:
    """The running family that knows ``member``, with its curation.

    Only running families are asked: a host whose pack does not run is
    refused before any question about its tools arises.
    """
    if member is not None:
        for family in registry().running:
            curation = family.curation(member)
            if curation is not None:
                return family, Curated({g.key: g for g in family.groups()}, curation)
    return None


def curated(member: str | None) -> Curated:
    """``member``'s curation in the running family that knows it; a member
    none of them knows has no policy."""
    found = _governing(member)
    return found[1] if found is not None else _NO_POLICY


def governed_action(member: str | None, tool: str) -> GovernedAction | None:
    """What ``member``'s ``tool`` does if its family governs it, else None."""
    return curated(member).governed_action(tool)


def governing_family(member: str | None, tool: str) -> ConnectorFamily | None:
    """The running family that authorises every call to ``member``'s ``tool``
    (``ConnectorFamily.authorize_frame``), None for a tool no family governs."""
    found = _governing(member)
    if found is None or found[1].governed_action(tool) is None:
        return None
    return found[0]


def withheld_by(member: str | None, tool: str) -> ConnectorFamily | None:
    """The running family whose policy rule (``policy_rule``) covers
    ``member``'s ``tool``, None when no rule could withhold it.

    Whether the rule does withhold it is the user's policy's to say; a
    caller reads that only when this names a family, so a call no rule could
    touch costs no read of the account.
    """
    found = _governing(member)
    if found is None:
        return None
    family, policy = found
    if not family.policy_rule or not policy.rule_withholds(tool):
        return None
    return family


def approval_scheme() -> ApprovalScheme | None:
    """The running families' approval scheme; None, and no governed call
    asks the user anything a row could switch, when none gives one."""
    return registry().approvals


def approval_modes(member: str | None) -> tuple[str, ...]:
    """The modes ``member``'s governed tools act in, in the scheme's order:
    what a connection's approval switches are offered for."""
    scheme = approval_scheme()
    policy = curated(member).curation
    if scheme is None or policy is None:
        return ()
    acted = {str(action.mode) for action in policy.actions.values()}
    return tuple(mode for mode in scheme.modes if mode in acted)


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


#: What ``note_unclassified`` has said on this worker. A log's dedupe and
#: nothing more: no reader takes it for whether a tool is offered.
_NOTED: set[tuple[str, str]] = set()
_NOTED_MAX = 4096


def note_unclassified(url: str | None, tools: Iterable[Mapping[str, Any]]) -> None:
    """Warn, once per member and tool on this worker, about each tool a
    discovery at ``url`` listed that no group classifies: it passes at every
    grant, from the sandbox only, so curation should catch up with what a
    vendor ships. Names only, never a schema."""
    from src.server.services.egress.naming import fold_tool_name

    member = member_for_url(url)
    if member is None:
        return
    policy = curated(member)
    for tool in tools:
        name = str(tool.get("name") or "")
        key = (member, fold_tool_name(name))
        if not name or key in _NOTED or not policy.never_classified(name):
            continue
        if len(_NOTED) >= _NOTED_MAX:
            continue
        _NOTED.add(key)
        refused(
            logger, "connectors.unclassified_tool",
            "[connector_families] %s lists %r, which no group classifies; the agent "
            "can call it from the sandbox, outside every capability group, until it "
            "is curated",
            member, name,
        )


def overlay_tool_schemas(member: str | None, tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return curated(member).overlay_tool_schemas(tools)
