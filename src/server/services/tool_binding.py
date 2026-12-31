"""Which path a granted MCP tool takes to the model: sandbox wrapper, JSON tool, or both.

One function decides, and everything that needs the answer calls it: the
resolver when it shapes a workspace's toolset, the grant sync when it records
what the relay must refuse to a sandbox caller, the tools endpoint when it
shows the user what is in force. Three readers computing the set three ways is
how the one-path-per-tool invariant would quietly stop holding.

Precedence, highest first: the user's per-tool override, the row's
``computer_only`` preset, the group's default, ``both`` for a tool with a page
of its own (an MCP App, which only a call the chat sees can show), and finally
``computer``. The
answer is then clamped to the group's ``allowed_bindings``: one outside that
set is replaced by the group's default and reported as ``policy``, the source
meaning nothing on the row could move it. A group that names a single path
therefore holds every tool on it, whatever a map or a preset says, and the
same clamp works in either direction rather than only keeping a tool off the
JSON path.

Two clamps sit past the group's. A governed tool (a brokerage's order, under
finance) binds ``direct`` at every member and in every mode, because one call
has to be one interceptable event rather than a line inside an
``execute_code`` that can make any number. And at a member a family curates,
a tool no group names stays in the sandbox: the direct set there is then
exactly the curated set, so a tool the vendor shipped after it was classified
is still reachable but cannot be bound past a policy that has never read it.
The groups, the governed tools and the curation are the running packs'
(``connector_families``); with none running every tool binds by the row alone.

Approval is a separate axis, not a rung. It rides on the governed tools
rather than on the group, keyed by the mode each acts in, and the running
packs' approval scheme answers it (``ApprovalScheme``): the user's standing,
which every catalog read adds to the row, bounds the row's per-mode
switches (``order_approval``), and ``inputs_from_row`` resolves both, once.
With no scheme no row carries a switch, and nothing is asked.

The preset has one value. A null preset is not a second setting but the
absence of one: each group's own default applies, which is what the row does
untouched, so turning the row switch off clears the column rather than
storing a word that would resolve to the same answer.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Literal

from src.server.contracts.tool_binding_words import read_bindings, read_preset
from src.server.services import connector_families
from src.server.services.connector_families import (
    ALL_BINDINGS,
    BINDINGS,
    Binding,
    Curated,
    GovernedAction,
    Group,
    Level,
)
from src.server.services.egress.naming import fold_tool_name, folded_contains

__all__ = [
    "ALL_BINDINGS",
    "BINDINGS",
    "Binding",
    "BindingInputs",
    "BindingPlan",
    "BindingSource",
    "OrderPolicy",
    "PRESETS",
    "PRESET_COMPUTER_ONLY",
    "Resolved",
    "allowed_bindings",
    "app_tools",
    "held_approval_modes",
    "inputs_from_row",
    "merge_overrides",
    "order_approval_map",
    "order_approval_refusal",
    "order_approval_to_store",
    "order_payload",
    "order_policy",
    "resolve_plan",
    "resolve_tool",
    "strip_disallowed_overrides",
    "validate_overrides",
]

# The one row-level preset a user can pick. ``computer_only`` sends every tool
# through the sandbox regardless of what a map or a group default says. It does
# not reach past the clamp: a group that allows one path keeps it.
PRESET_COMPUTER_ONLY = "computer_only"
PRESETS: frozenset[str] = frozenset({PRESET_COMPUTER_ONLY})

BindingSource = Literal["policy", "override", "preset", "group", "default"]


def _default_level() -> Level | None:
    """The standing of a user with no stored one, None with no scheme."""
    scheme = connector_families.approval_scheme()
    return scheme.level_of(None) if scheme is not None else None


@dataclass(frozen=True)
class OrderPolicy:
    """What a call does to an order, and whether it stops for the user first.

    ``action`` and ``mode`` carry the vendor-neutral words the ledger, the tool
    stamp and the tools page all read. ``approval`` is the answer for that
    mode under the row's switches and the user's level, as
    ``order_approval_map`` resolved it. ``preapproval`` is a call that asks
    unless something the user approved ahead covers it.
    """

    action: str | None
    mode: str
    approval: bool
    preapproval: bool = False


@dataclass(frozen=True)
class Resolved:
    """One tool's answer: the path it takes, who chose it, and what it is.

    ``allowed`` is the clamp that produced ``binding``, carried rather than
    recomputed so the tools page offers exactly the paths the write path
    accepts. ``order`` is None for a tool that mutates no order.
    """

    binding: Binding
    source: BindingSource
    allowed: frozenset[Binding] = ALL_BINDINGS
    order: OrderPolicy | None = None

    @property
    def approval(self) -> bool:
        """Every call to this tool is put to the user before it runs."""
        return self.order is not None and self.order.approval


@dataclass(frozen=True)
class BindingPlan:
    """The per-server answer, split the way its readers consume it."""

    #: Bound to the model as JSON tools (``direct`` and ``both``).
    direct: frozenset[str] = frozenset()
    #: Kept out of the sandbox wrappers, and refused to a sandbox caller at the
    #: relay (``direct`` only).
    sandbox_excluded: frozenset[str] = frozenset()
    by_tool: Mapping[str, Resolved] = field(default_factory=dict)
    #: The standing the approvals in ``by_tool`` were resolved under (the
    #: user's trading permission, under finance), so the prompt that names it
    #: reads the answer the stamps did. None with no approval scheme.
    trading: Level | None = field(default_factory=_default_level)


@dataclass(frozen=True)
class BindingInputs:
    """Everything a row contributes. Defaults are what an untouched row says.

    ``overrides`` is the row's map in the code's words, keyed as the row keys
    it. ``folded_overrides`` is the view the resolver reads, keyed the way every
    consumer of a plan compares names, so the binding reported for a tool is
    the binding the split and the relay act on whatever spelling the map used.
    """

    overrides: Mapping[str, str] = field(default_factory=dict)
    preset: str | None = None
    #: One answer per approval mode, already resolved under ``trading`` by
    #: the approval scheme; the default is an untouched row's under the
    #: default standing, and empty with no scheme.
    order_approval: Mapping[str, bool] = field(
        default_factory=lambda: order_approval_map(None)
    )
    #: The modes that ask, in which something the user approved ahead can still
    #: let a call out (``connector_families.PreapprovalScheme``).
    preapproval: frozenset[str] = frozenset()
    #: Whether the relay has an address to dial for this row at all. The relay
    #: dials streamable HTTP, so every other transport (stdio, which has no URL
    #: by construction, and legacy ``sse``) leaves it nothing to reach, and the
    #: direct path cannot exist for such a row however it or its group is
    #: configured.
    relayable: bool = True
    #: The owner's standing, resolved from what the catalog read added.
    #: Kept beside ``order_approval``, which is already resolved under it, so
    #: a reader that names the level cannot pair it with another read's
    #: switches. None with no approval scheme.
    trading: Level | None = field(default_factory=_default_level)
    #: The tools whose result has a page of its own, off the server's list
    #: rather than the row.
    apps: frozenset[str] = frozenset()
    folded_overrides: Mapping[str, str] = field(
        init=False, repr=False, compare=False, default_factory=dict
    )

    def __post_init__(self) -> None:
        # Two raw keys can fold together in a map stored before the write path
        # refused that. The tie-break is arbitrary but deterministic: raw keys
        # in sorted order, later wins. ``validate_overrides`` keeps new maps
        # from creating another such pair, so this decides legacy rows only.
        view = {fold_tool_name(k): self.overrides[k] for k in sorted(self.overrides)}
        object.__setattr__(self, "folded_overrides", view)


def app_tools(tools: Iterable[Mapping[str, object]] | None) -> frozenset[str]:
    """The tools of a discovered list that have a page of their own."""
    return frozenset(str(t.get("name")) for t in tools or () if t.get("app_uri"))


def inputs_from_row(
    row: Mapping[str, object] | None, apps: frozenset[str] = frozenset()
) -> BindingInputs:
    """A catalog row's contribution; an absent row is an untouched one.

    ``apps`` is ``app_tools`` of the server's list, for a reader that holds it.
    The stored words are read through ``tool_binding_words`` here, not only
    where the catalog reads a row, because the grant rewrite selects its own
    columns and reaches the resolver through this function alone.
    """
    if not row:
        return BindingInputs(apps=apps)
    overrides = row.get("tool_binding")
    # The one place the standing the read added is judged, so every reader
    # of it, the catalog echo included, reads the answer the switches were
    # resolved under.
    scheme = connector_families.approval_scheme()
    trading = scheme.level_of(row) if scheme is not None else None
    return BindingInputs(
        overrides=read_bindings(overrides) if isinstance(overrides, Mapping) else {},
        preset=read_preset(row.get("binding_preset")) or None,  # type: ignore[arg-type]
        order_approval=(
            scheme.approval_map(row.get("order_approval"), trading)
            if scheme is not None
            else {}
        ),
        preapproval=(
            scheme.preapproval_modes(row.get("order_approval"), trading)
            if isinstance(scheme, connector_families.PreapprovalScheme)
            else frozenset()
        ),
        trading=trading,
        # ``http`` only: the relay dials streamable HTTP, so a legacy ``sse``
        # row keeps its sandbox discovery and never earns a grant, and a tool
        # bound direct on one would vanish from both agents.
        relayable=row.get("transport") == "http",
        apps=apps,
    )


#: Stands for "the default standing" where a caller passes none, so an explicit
#: argument, None included, reaches the scheme as given.
_DEFAULT_LEVEL: object = object()


def order_approval_map(
    stored: object, trading: Level | None | object = _DEFAULT_LEVEL
) -> dict[str, bool]:
    """A row's per-mode approval switches as they hold under ``trading``
    (by default, an unset standing): the scheme's answer, empty with none."""
    scheme = connector_families.approval_scheme()
    if scheme is None:
        return {}
    level = scheme.level_of(None) if trading is _DEFAULT_LEVEL else trading
    return scheme.approval_map(stored, level)  # type: ignore[arg-type]


def held_approval_modes(trading: Level | None) -> list[str]:
    """The modes whose switch a row cannot turn off under ``trading``, in the
    scheme's order: the user's standing asks there whatever the row says."""
    scheme = connector_families.approval_scheme()
    if scheme is None or trading is None:
        return []
    return [m for m in scheme.modes if scheme.refusal({m: False}, trading) is not None]


def order_approval_refusal(
    changes: Mapping[str, bool], trading: Level | None
) -> str | None:
    """Why a change to a row's approval switches cannot be stored under
    ``trading``, or None; the scheme's words, which reach the user as sent."""
    scheme = connector_families.approval_scheme()
    if scheme is None:
        return None
    return scheme.refusal(changes, trading)  # type: ignore[arg-type]


def order_approval_to_store(
    stored: object, changes: Mapping[str, bool]
) -> dict[str, bool]:
    """The map a write stores once ``changes`` land on ``stored``; nothing
    with no scheme, which has no switch to keep."""
    scheme = connector_families.approval_scheme()
    if scheme is None:
        return {}
    return scheme.to_store(stored, changes)


def _lookups(
    vendor: str | None, tool: str
) -> tuple[Curated, Group | None, GovernedAction | None]:
    """The member's curation, the tool's group in it and what it governs,
    read once per question rather than once per clause."""
    policy = connector_families.curated(vendor)
    key = policy.group_of_tool(tool)
    group = policy.groups.get(key) if key is not None else None
    return policy, group, policy.governed_action(tool)


def _allowed(
    policy: Curated,
    group: Group | None,
    entry: GovernedAction | None,
    *,
    relayable: bool,
) -> frozenset[Binding]:
    """The clamp, off lookups the caller has already made.

    An unrelayable row answers ``computer`` before anything else is consulted:
    there is no address to dial, so no policy can put a tool on the direct
    path. Past that a governed tool answers ``direct`` and nothing else, and at
    a curated member a tool no group names answers ``computer`` and nothing
    else.
    """
    if not relayable:
        return frozenset({"computer"})
    if entry is not None:
        return frozenset({"direct"})
    if group is not None:
        return group.allowed_bindings
    return frozenset({"computer"}) if policy.curates() else ALL_BINDINGS


def allowed_bindings(
    vendor: str | None, tool: str, *, relayable: bool = True
) -> frozenset[Binding]:
    """The paths this tool may take; all three only where we curate no policy.

    The one question the resolver, the write path and the tools endpoint all
    ask, so a stored map, a rejected PATCH and the options the page offers
    cannot disagree about what a tool is allowed to be.
    """
    policy, group, entry = _lookups(vendor, tool)
    return _allowed(policy, group, entry, relayable=relayable)


def _policy(
    entry: GovernedAction | None,
    order_approval: Mapping[str, bool],
    preapproval: frozenset[str] = frozenset(),
) -> OrderPolicy | None:
    if entry is None:
        return None
    # ``str``: a pack's action and mode may be its own string enums, and the
    # stamp carries their plain words. A mode the map does not answer, which
    # only a governed tool with no scheme behind it can have, asks: the
    # failure mode of this reading is a call that stops for the user.
    mode = str(entry.mode)
    action = str(entry.action) if entry.action is not None else None
    return OrderPolicy(
        action, mode, order_approval.get(mode, True), mode in preapproval
    )


def order_policy(
    vendor: str | None, tool: str, *, order_approval: Mapping[str, bool]
) -> OrderPolicy | None:
    """What this tool does to an order under a row's switches, or None.

    Only an order tool is ever gated, and which of its modes the row asks about
    is the row's to say. The one place that question is answered, so the
    resolver, the per-call re-read and the tools endpoint cannot disagree.
    """
    return _policy(connector_families.governed_action(vendor, tool), order_approval)


def order_payload(policy: OrderPolicy | None) -> dict[str, str] | None:
    """An order policy as the tool stamp and the tools endpoint both send it."""
    if policy is None:
        return None
    if policy.action is None:
        return {"approval_mode": policy.mode}
    return {"action": policy.action, "mode": policy.mode}


def _ladder(
    group: Group | None, tool: str, inputs: BindingInputs
) -> tuple[Binding, BindingSource]:
    override = inputs.folded_overrides.get(fold_tool_name(tool))
    if override in BINDINGS:
        return override, "override"  # type: ignore[return-value]
    if inputs.preset == PRESET_COMPUTER_ONLY:
        return "computer", "preset"
    if group is not None and group.default_binding != "computer":
        return group.default_binding, "group"
    return "computer", "default"


def resolve_tool(vendor: str | None, tool: str, inputs: BindingInputs) -> Resolved:
    """One tool's binding, where it came from, and what it does to an order."""
    policy, group, entry = _lookups(vendor, tool)
    allowed = _allowed(policy, group, entry, relayable=inputs.relayable)
    binding, source = _ladder(group, tool, inputs)
    if source == "default" and "both" in allowed and folded_contains(inputs.apps, tool):
        binding = "both"
    if inputs.relayable and entry is not None:
        # Reported ``policy`` even where the ladder had already landed on
        # ``direct``: the source is what the page reads to say whether a
        # setting is the user's to change, and this one never is.
        binding, source = "direct", "policy"
    elif binding not in allowed:
        # A one-path set answers alone and outranks the group's own default,
        # which is how an unrelayable row keeps a group's direct tools in the
        # sandbox; a wider set still leaves the group the choice.
        sole = next(iter(allowed)) if len(allowed) == 1 else None
        binding, source = sole or group.default_binding, "policy"  # type: ignore[union-attr]
    # Layered on rather than decided inside the ladder: which path a tool takes
    # and whether its calls are put to the user are separate questions, and the
    # gate needs no say in the first.
    return Resolved(
        binding,
        source,
        allowed,
        _policy(entry, inputs.order_approval, inputs.preapproval),
    )


def resolve_plan(
    vendor: str | None,
    granted: Iterable[str],
    inputs: BindingInputs,
    *,
    candidates: Iterable[str] = (),
) -> BindingPlan:
    """The plan over every tool consent lets through.

    The candidate set is what the vendor's curation grants plus whatever a map
    or an override names, so a server we curate nothing for still gets the
    bindings its own config asks for. ``candidates`` adds the discovered names
    when the caller has them, which is how an unclassified tool the vendor
    added later shows up with its ``default`` binding on the tools page.
    """
    granted = tuple(granted)
    policy = connector_families.curated(vendor)
    names: set[str] = set(candidates)
    names.update(policy.tools_for(granted) or ())
    names.update(inputs.overrides)
    names.update(inputs.apps)
    refused = policy.denied_tools(granted) or frozenset()
    # Folded, because the denial carries the curated spelling while a name here
    # may be an override key or a discovered one. A raw difference would leave a
    # recased spelling of a denied tool in ``by_tool`` reporting a binding the
    # user cannot reach, since the split applies the same denial folded.
    names = {n for n in names if policy.permits(n, refused)}

    by_tool = {tool: resolve_tool(vendor, tool, inputs) for tool in sorted(names)}
    direct = frozenset(t for t, r in by_tool.items() if r.binding in ("direct", "both"))
    excluded = frozenset(t for t, r in by_tool.items() if r.binding == "direct")
    return BindingPlan(
        direct=direct,
        sandbox_excluded=excluded,
        by_tool=by_tool,
        trading=inputs.trading,
    )


# In the order a refusal names them, so its sentence does not move with how a
# word is spelled.
_PATH_WORDS: dict[str, str] = {
    "both": "both at once",
    "direct": "a direct tool call",
    "computer": "a sandbox wrapper",
}


def _disallowed(
    vendor: str | None, tool: str, binding: str, relayable: bool = True
) -> bool:
    return binding not in allowed_bindings(vendor, tool, relayable=relayable)


def _refusal(
    vendor: str | None, tool: str, binding: str, relayable: bool
) -> str | None:
    """Why this binding cannot be stored for this tool, or None."""
    allowed = allowed_bindings(vendor, tool, relayable=relayable)
    if binding in allowed:
        return None
    paths = " or ".join(words for b, words in _PATH_WORDS.items() if b in allowed)
    policy, group, entry = _lookups(vendor, tool)
    if (
        relayable
        and policy.curates()
        and group is None
        and entry is None
        # A tool we read and deliberately put in no group is a different
        # absence from one we never classified, and this module's whole point
        # is that the two do not collapse into one sentence.
        and not policy.is_always_denied(tool)
    ):
        # Named rather than folded into the generic line, because the fix is
        # ours and not the user's: the tool is reachable, it is simply one no
        # capability group has classified yet.
        return (
            f"{tool!r} is not one of the {vendor} tools we classify, so it can "
            f"only be bound as {paths}"
        )
    return f"{tool!r} can only be bound as {paths}"


def merge_overrides(
    stored: Mapping[str, str],
    *,
    set_: Mapping[str, str] | None = None,
    unset: Iterable[str] | None = None,
) -> dict[str, str]:
    """``stored`` with a per-tool delta applied.

    A stored key can be another spelling of the name being written. The
    resolver reads the map folded, so the delta replaces every key that folds
    to the one it names instead of leaving a second spelling beside it.
    """
    touched = {fold_tool_name(n) for n in (set_ or {})}
    touched |= {fold_tool_name(n) for n in (unset or ())}
    merged = {k: v for k, v in stored.items() if fold_tool_name(k) not in touched}
    merged.update(set_ or {})
    return merged


def validate_overrides(
    vendor: str | None,
    overrides: Mapping[str, str],
    *,
    stored: Mapping[str, str] | None = None,
    relayable: bool = True,
) -> str | None:
    """The reason a set of overrides cannot be stored, or None.

    A map asking for a path the policy does not allow is refused rather than
    quietly coerced: :func:`resolve_tool` would clamp it anyway, and a stored
    value the resolver contradicts is how a user comes to believe a setting is
    in force that never was. That covers a group that names one path, an order
    tool, which names ``direct`` at every vendor, and a tool no group at a
    curated vendor classifies, which names ``computer``.

    Two keys that fold to one name are refused the same way. The resolver
    reads the map folded, so a user cannot mean both entries at once, and a
    map that never holds such a pair leaves the resolver's tie-break with only
    rows written before this check to decide.

    Only what the caller is asking for is judged. An entry already in ``stored``
    and resubmitted unchanged is not this request's doing, and refusing it
    would lock the row: every later edit carries the old map forward, so an
    entry that got in before the clamp existed would 422 the write meant to
    change something else. :func:`strip_disallowed_overrides` cleans those up
    instead.
    """
    stored = stored or {}
    for tool, binding in overrides.items():
        if binding not in BINDINGS:
            return f"{tool!r}: binding must be one of {sorted(BINDINGS)}"
        if stored.get(tool) == binding:
            continue
        refusal = _refusal(vendor, tool, binding, relayable)
        if refusal:
            return refusal
    spellings: dict[str, list[str]] = {}
    for tool in overrides:
        spellings.setdefault(fold_tool_name(tool), []).append(tool)
    for names in spellings.values():
        if len(names) < 2:
            continue
        if all(stored.get(tool) == overrides[tool] for tool in names):
            continue
        first, second = sorted(names)[:2]
        return (
            f"{first!r} and {second!r} name the same tool, so only one of "
            "them can carry a binding"
        )
    return None


def strip_disallowed_overrides(
    vendor: str | None, overrides: Mapping[str, str], relayable: bool = True
) -> dict[str, str]:
    """The map with every entry the clamp would overrule removed.

    What actually gets stored, so a row self-heals on its next write rather
    than carrying an entry the resolver reports as ``policy`` and the page
    therefore cannot offer to reset.
    """
    return {
        tool: binding
        for tool, binding in overrides.items()
        if not _disallowed(vendor, tool, binding, relayable)
    }
