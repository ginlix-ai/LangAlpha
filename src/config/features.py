"""Feature-flag registry: code-declared catalog, deployment overrides, user opt-ins.

Each feature carries two orthogonal controls:

- ``enabled`` — the kill switch. ``false`` turns the feature off for everyone
  and hides every surface; the gate is irrelevant.
- ``gate`` — the access model while enabled:
    * ``none``    — available to everyone
    * ``opt_in``  — off until the user opts in (Settings toggle)
    * ``opt_out`` — on unless the user opts out (Settings toggle)
    * ``plan``    — requires a platform plan whose access tier meets the
      feature's ``min_tier`` (OSS/self-hosted deployments bypass plan gates,
      matching the search-provider tier-gating convention)
    * ``grant``   — off unless granted to the user: an override another service
      writes (``PUT /api/v1/features/<key>/grants/<user_id>``), or a
      migration, which the user can neither see nor set

Three definition layers, resolved in order (with an organization tier between
the last two, when the auth service places the user in one; see
``effective_flags``):

1. **Catalog** (this module, with what each installed agent part declares
   placed in by ``AgentPart.features``): every feature the codebase knows
   about, with its hard defaults and the frontend-facing copy (label,
   description and what Experiments shows a user deciding), in English; a
   web locale translates them under ``settings.featureCatalog.<key>``
   (``web/src/locales``) and falls back to this copy. A feature must be
   declared here or by a pack to exist anywhere else.
2. **Deployment posture** (``config.yaml`` ``features:`` section): per-deploy
   override of ``enabled`` / ``gate`` / ``min_tier``; unset fields inherit
   the catalog.
3. **User override** (``user_preferences.other_preference.feature_overrides``,
   server-side): honored only for ``opt_in``/``opt_out``/``grant`` gates,
   and set by the user only for the first two.

Server code resolves per-user via ``src.server.services.features``; this
module stays user-agnostic so the agent library can consult defaults.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass, replace
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Literal, Mapping, NamedTuple

from src.config import settings
from src.config.product import get_product
from src.config.settings import get_infrastructure_config

if TYPE_CHECKING:
    from harness.agent.parts import AgentPart


class FeatureGate(StrEnum):
    NONE = "none"
    OPT_IN = "opt_in"
    OPT_OUT = "opt_out"
    PLAN = "plan"
    GRANT = "grant"


# Gates whose features accept a per-user override (the Settings toggle).
USER_CONTROLLABLE_GATES = frozenset({FeatureGate.OPT_IN, FeatureGate.OPT_OUT})


class FeatureCategory(StrEnum):
    """The group a feature is listed under in Experiments, by what it changes
    for the user. The web app names and orders the groups."""

    CHAT = "chat"
    TOOLS = "tools"
    AUTONOMY = "autonomy"
    LONG_THREADS = "long_threads"
    DASHBOARD = "dashboard"
    LAYOUT = "layout"


@dataclass(frozen=True)
class FeatureGuide:
    """What Experiments shows a user deciding whether to keep a feature.

    ``on_if`` and ``off_if`` finish "Turn it on if" and "Leave it off if" (or
    "Keep it on if" and "Turn it off if" for an opt-out feature), so each
    starts in lower case. ``cost`` is the price at a glance, shown beside the
    default; ``good_to_know`` holds what is true either way. ``caution`` is
    what switching it loses, which the row shows beside its switch, since the
    switch toggles without opening the rest.
    """

    on_if: str
    off_if: str
    cost: str | None = None
    good_to_know: str | None = None
    caution: str | None = None


@dataclass(frozen=True)
class FeatureSpec:
    """A code-declared feature and its hard defaults. Within a category,
    features are listed in catalog order."""

    key: str
    label: str
    description: str
    enabled: bool = False
    gate: FeatureGate = FeatureGate.NONE
    min_tier: int | None = None  # plan gate only
    category: FeatureCategory | None = None
    #: Still changing: behavior and pricing may move under it.
    preview: bool = False
    guide: FeatureGuide | None = None
    #: Where the user turns it on, when that is somewhere other than
    #: Experiments: Claude Code's opt-in is made by connecting it under Model access.
    home: Literal["model_access"] | None = None
    #: Features this one depends on: it resolves off wherever any of them
    #: does, so a child can never outlive the switch that opens its parent.
    requires: tuple[str, ...] = ()


@dataclass(frozen=True)
class PlacedFeature:
    """A pack's feature and its place in the catalog.

    ``after`` names the feature this one follows: the catalog's own, or one
    this or an earlier pack placed; None places it first. It goes after its
    anchor and after everything already placed on that anchor or on a
    feature placed on it, so what one pack places stays together.
    """

    spec: FeatureSpec
    after: str | None


# The catalog's own features. Read through ``feature_catalog``, which places
# the loaded packs' among them and fills ``{product}`` in each description
# with the product's name.
_OWN: dict[str, FeatureSpec] = {
    "agent_plan": FeatureSpec(
        key="agent_plan",
        label="Show the agent's plan",
        description=(
            "On longer tasks, the agent shows its plan at the top of its work "
            "in the chat and marks which step it is on."
        ),
        enabled=True,
        gate=FeatureGate.OPT_OUT,
        category=FeatureCategory.CHAT,
        guide=FeatureGuide(
            on_if=(
                "you want to see where a long task is heading and catch a wrong "
                "turn early."
            ),
            off_if="you would rather the chat show only the work and the answer.",
            cost="Almost no extra time or cost",
            good_to_know=(
                "Plan updates travel with calls the agent is already making. Quick "
                "answers show no plan."
            ),
        ),
    ),
    # Turning Bots off hides the routes but keeps the person's bots and threads.
    "bots": FeatureSpec(
        key="bots",
        label="Bots",
        description=(
            "Make bots: colleagues you describe in a few words and give a "
            "name, each with one conversation that keeps going. A bot hands "
            "longer work to threads, which show under it in the sidebar."
        ),
        enabled=True,
        gate=FeatureGate.OPT_OUT,
        category=FeatureCategory.CHAT,
        preview=True,
        guide=FeatureGuide(
            on_if=(
                "you come back to the same kind of work often, like a morning "
                "brief or keeping up with a few projects, and want one place to "
                "ask for it."
            ),
            off_if="you would rather start each piece of work in a thread of its own.",
            cost="Each message to a bot is a turn, as in any chat",
            good_to_know=(
                "Work a bot hands off runs as ordinary threads in your "
                "workspaces, and stays there if you delete the bot."
            ),
        ),
    ),
    # On for everyone; a deployment turns it off in config.yaml. It gates
    # issuing handles alone: off, the title call is as it was, and neither a
    # new thread nor a hand-off draws one. Handles already given are still
    # shown and resolved, so one given out keeps working
    # (``services/thread_handles``).
    "thread_handles": FeatureSpec(
        key="thread_handles",
        label="Thread handles",
        description=(
            "Gives each thread a handle, like launch-plan-4821, that you "
            "and the agent can use wherever a thread's id is asked for."
        ),
        enabled=True,
        gate=FeatureGate.NONE,
    ),
    # The image and the wrapper are on every cloud computer either way: off, the
    # agent is not offered the skill and no one is shown the browser, which keeps
    # it unused rather than out of reach.
    "browser": FeatureSpec(
        key="browser",
        label="Browser",
        description=(
            "Gives the agent a Chrome on your computers for pages that only "
            "show what it needs after clicking or typing. Watch it live in the "
            "file panel's Browser tab, and take control to use the page "
            "yourself."
        ),
        enabled=True,
        gate=FeatureGate.OPT_OUT,
        category=FeatureCategory.TOOLS,
        preview=True,
        guide=FeatureGuide(
            on_if=(
                "the sources you need sit behind search forms, filters, sign-ins "
                "or pages that load as you scroll."
            ),
            off_if=(
                "the pages you research read fine as plain text, or your computer "
                "is busy with heavy work."
            ),
            cost="Uses the computer's memory and CPU",
            good_to_know=(
                "It is slower than reading a page directly, and closes after 20 "
                "minutes unused. Sign-ins made in it are kept on the computer "
                "unless you turn that off for the computer."
            ),
        ),
    ),
    "site_crawl": FeatureSpec(
        key="site_crawl",
        label="Site crawling",
        description=(
            "Gives the agent WebMap and WebCrawl tools: list a site's URLs, "
            "then crawl whole sections into workspace files."
        ),
        enabled=True,
        gate=FeatureGate.OPT_IN,
        category=FeatureCategory.TOOLS,
        preview=True,
        guide=FeatureGuide(
            on_if=(
                "you research across many pages of one site, like a documentation "
                "site or a company's filing archive."
            ),
            off_if=(
                "you mostly need a few specific pages, which the agent's regular "
                "web fetch covers for less."
            ),
            cost="Billed per page",
            good_to_know=(
                "A crawl bills each page it delivers, up to the call's page limit, "
                "so a broad crawl costs more than targeted fetches. Behavior and "
                "pricing may change."
            ),
        ),
    ),
    # Older workers ignore opt-outs and their Reset can erase them. Keep
    # Finder disabled with gate: grant during the transition (deploy/k8s/README.md).
    "finder_sync": FeatureSpec(
        key="finder_sync",
        label="Finder sync",
        description="Allow a paired Mac to download and edit files in Finder.",
        enabled=True,
        gate=FeatureGate.OPT_OUT,
        category=FeatureCategory.TOOLS,
        guide=FeatureGuide(
            on_if="you want to work with files in Finder on your Mac.",
            off_if="you only work with files in the app.",
            good_to_know="You still need to approve sync on your Mac.",
            caution="Turning this off stops syncing. macOS may keep downloaded copies.",
        ),
    ),
    # On for everyone, with no switch of the person's own: their memos live in
    # it. A deployment turns it off for all in ``config.yaml``.
    "drive": FeatureSpec(
        key="drive",
        label="Drive",
        description=(
            "A folder of your own files that you and your agent both read and "
            "edit, from any workspace. A file you mark as a memo keeps every "
            "version, with who changed it and why. Any other file can be put "
            "back as it was before its last save for 7 days, and deleted files "
            "wait in the trash for up to 14 days."
        ),
        enabled=True,
        gate=FeatureGate.NONE,
    ),
    "wakeups": FeatureSpec(
        key="wakeups",
        label="Wakeups",
        description=(
            "Lets the agent pick a thread back up by itself to carry on a task: "
            "at a time, every few minutes, when a price moves, or when an order "
            "it placed fills. Pending wakeups show in the chat tray and the "
            "Status panel, where you can cancel any of them."
        ),
        enabled=True,
        gate=FeatureGate.OPT_OUT,
        category=FeatureCategory.AUTONOMY,
        guide=FeatureGuide(
            on_if=(
                'you hand off tasks that wait on something, like "tell me if NVDA '
                'breaks 150" or "check the fill after the open".'
            ),
            off_if=(
                "you want every turn, and what it costs, to start with a message "
                "from you."
            ),
            cost="Each wakeup can start a turn",
            good_to_know=(
                "A wakeup that fires while the thread is idle costs as much as any "
                "turn: checking every 5 minutes can take up to 24 turns over two "
                "hours."
            ),
            caution="Turning this off cancels every pending wakeup.",
        ),
    ),
    "scratchpad": FeatureSpec(
        key="scratchpad",
        label="Scratchpad and working notes",
        description=(
            "Gives the agent a scratchpad folder in each thread for its "
            "intermediate files, and has it keep running notes there: key "
            "findings, decisions and why, and corrections you give mid-task."
        ),
        enabled=True,
        gate=FeatureGate.OPT_OUT,
        category=FeatureCategory.LONG_THREADS,
        guide=FeatureGuide(
            on_if=(
                "you give the agent long tasks: the notes carry them through after "
                "older messages in the thread are summarized."
            ),
            off_if=(
                "your threads are short and you would rather skip the calls the "
                "notes take."
            ),
            cost="A few extra tool calls per task",
            good_to_know=(
                "Archiving a thread deletes its scratchpad and notes, so keep "
                "anything you want to last in the workspace's own files."
            ),
        ),
    ),
    # A completed turn's next message, predicted for the composer
    # (``services.prompt_suggestion``). What it is predicted from is the
    # account's ``Tuning.suggestion_context``.
    "prompt_suggestions": FeatureSpec(
        key="prompt_suggestions",
        label="Suggested next message",
        description=(
            "After each reply, the empty message box shows a message you might "
            "send next. Press Tab to use it (on a phone, tap its arrow), or just "
            "type your own."
        ),
        enabled=True,
        gate=FeatureGate.OPT_OUT,
        category=FeatureCategory.CHAT,
        guide=FeatureGuide(
            on_if="you often continue a conversation with a follow-up.",
            off_if="you find the suggestions distracting or want no extra model calls.",
            cost="One short model call per reply",
            good_to_know=(
                "Nothing is sent until you send it. On your own API key or "
                "subscription the whole conversation is read, right after a reply "
                "while that is cheap, and the call is on your account. Choose what "
                "is read in Settings under Models."
            ),
        ),
    ),
    # What the composer's ``@`` lists, read by the web app alone. A message
    # sent under either setting reads the same to the agent.
    "file_mentions": FeatureSpec(
        key="file_mentions",
        label="Mention files with @",
        description=(
            "Typing @ in the message box lists the workspace's files instead of "
            "your threads and bots. Type a thread's or bot's handle to find it too."
        ),
        enabled=True,
        gate=FeatureGate.OPT_IN,
        category=FeatureCategory.CHAT,
        guide=FeatureGuide(
            on_if="you often point the agent at a particular file as you type.",
            off_if="you refer to your threads and bots more than to files.",
            cost="No extra cost",
            good_to_know=(
                "Either way, you can add a file to a message from the file panel. "
                "In a group chat, @ still calls bots."
            ),
        ),
    ),
    "page_tabs": FeatureSpec(
        key="page_tabs",
        label="Page tabs",
        description=(
            "Keeps the pages you have open as tabs along the top of the window, "
            "so you can move between a chat, the market and your dashboard "
            "without the sidebar."
        ),
        enabled=True,
        gate=FeatureGate.OPT_OUT,
        category=FeatureCategory.LAYOUT,
        preview=True,
        guide=FeatureGuide(
            on_if=(
                "you keep a few pages going at once and switch between them, "
                "often with the sidebar hidden."
            ),
            off_if="you move around from the sidebar and want the top of the window clear.",
            cost="No extra cost",
            good_to_know=(
                "A tab remembers the page it was on, not what you scrolled to. "
                "Tabs share one back and forward history, and they are kept on "
                "this device only."
            ),
        ),
    ),
    "provider_compaction": FeatureSpec(
        key="provider_compaction",
        label="Provider compaction",
        description=(
            "When a long thread is compacted, Claude and OpenAI models "
            "summarize it with their provider's own compaction rather than "
            "ours, which keeps more of what they knew: Claude keeps its "
            "reasoning in the turns it keeps."
        ),
        enabled=True,
        gate=FeatureGate.OPT_OUT,
        category=FeatureCategory.LONG_THREADS,
        guide=FeatureGuide(
            on_if="you keep each thread with one provider's models.",
            off_if=(
                "you often switch a thread between providers. OpenAI's summary is "
                "encrypted, so another provider's model gets only a plain record "
                "of the conversation, without the earlier tool results."
            ),
            good_to_know=(
                "To turn it off for one model only, use Per-model settings on the "
                "Model tab."
            ),
        ),
    ),
    # Each user opts in. For one who has, a completed turn arms its thread's
    # summary while the thread is idle on a warm cache
    # (``services.idle_compaction``), only where cache entries live an hour,
    # which today is Claude Code, whose CLI compacts the session;
    # "Summarize long threads after a break" (``Tuning.cold_compaction``)
    # turned off still keeps it from summarizing.
    "idle_compaction": FeatureSpec(
        key="idle_compaction",
        label="Idle compaction",
        description=(
            "Summarizes a long Claude thread while it sits idle, before its "
            "hour-long prompt cache expires, so the next message neither waits "
            "for a summary nor sends the whole conversation again. Applies "
            "in Claude Code mode, where the cache lasts an hour."
        ),
        enabled=True,
        gate=FeatureGate.OPT_IN,
        category=FeatureCategory.LONG_THREADS,
        guide=FeatureGuide(
            on_if=(
                "you use Claude Code mode and come back to long threads "
                "after a break."
            ),
            off_if=(
                "you often leave long threads for good: the summary runs whether "
                "or not you come back."
            ),
            cost="About a turn per summary",
            good_to_know=(
                "Each summary reads the thread from the warm cache and writes the "
                "summary, which costs about what a turn does."
            ),
        ),
    ),
    # On for everyone. The models are listed only where the backend can run
    # them (``src.llms.claude_code.rows_available``: the ``claude-code`` extra
    # and the at-rest key), and a user's turns run on one once they connect a
    # setup token under Model access. A deployment that wants a per-user
    # switch sets the gate to ``opt_in``.
    "claude_code_runtime": FeatureSpec(
        key="claude_code_runtime",
        label="Claude Code mode",
        description=(
            "Runs your Claude threads through Claude Code on your own Claude "
            "plan. It signs in with a setup token made for {product}. Claude "
            "Code runs on your own computers, and where this "
            "server offers it, also on cloud computers, with your setup token. "
            "Choose where it runs in Settings under Model access."
        ),
        enabled=True,
        gate=FeatureGate.NONE,
        home="model_access",
    ),
    # Off for everyone but those it is granted to. A provider also needs
    # ``custom_sizes`` in its config: that is what it can build, this is who may
    # ask. Once this is off, a computer at a size of its owner's own that their
    # plan opens by name keeps it. One it does not, or larger than any named
    # size, goes back to Small, its files kept, when it next starts.
    "computer_sizes": FeatureSpec(
        key="computer_sizes",
        label="Your own computer sizes",
        description=(
            "Lets you set a cloud computer's CPU, memory and disk yourself, "
            "beside the named sizes."
        ),
        enabled=True,
        gate=FeatureGate.GRANT,
        preview=True,
    ),
    # Off in every deployment until one turns it on. Even then it resolves on
    # only for an account the auth service places in an organization that
    # allows it (``src.server.services.account.account_for``).
    "teams": FeatureSpec(
        key="teams",
        label="Organizations",
        description=(
            "Lets the organization your account belongs to decide which "
            "features its members have."
        ),
        enabled=False,
        gate=FeatureGate.GRANT,
    ),
    # Off in every deployment until one turns it on, and then on only for a
    # member whose organization grants it through its ``features`` block.
    "org_connectors": FeatureSpec(
        key="org_connectors",
        label="Organization connectors",
        description=(
            "Gives you the connectors your organization sets up, ready in "
            "every workspace without connecting each one yourself."
        ),
        enabled=False,
        gate=FeatureGate.GRANT,
        requires=("teams",),
    ),
    # Off in every deployment until one turns it on, and then on only for a
    # member whose organization grants it through its ``features`` block.
    # The organization's skills follow it alone; the knowledge base, kept in
    # the Drive, needs the Drive on as well (``knows_kb``).
    "org_library": FeatureSpec(
        key="org_library",
        label="Knowledge base",
        description=(
            "Lets members publish files, memos and threads to their organization's "
            "and their teams' knowledge bases, which every member can read."
        ),
        enabled=False,
        gate=FeatureGate.GRANT,
        requires=("teams",),
    ),
    # Off in every deployment until one turns it on, and then on only for a
    # member whose organization grants it through its ``features`` block.
    "shared_workspaces": FeatureSpec(
        key="shared_workspaces",
        label="Shared workspaces",
        description=(
            "Lets members of the organization work in one workspace together, "
            "each running their own turns and seeing each other's threads and "
            "files."
        ),
        enabled=False,
        gate=FeatureGate.GRANT,
        requires=("teams",),
    ),
    # On wherever shared workspaces are, and then only for a member whose
    # organization grants it through its ``features`` block; a workspace's
    # managers can still keep it out of theirs (``SharedRow.member_context``).
    "shared_workspaces_member_context": FeatureSpec(
        key="shared_workspaces_member_context",
        label="Your own context in shared workspaces",
        description=(
            "On your own messages in a shared workspace, the agent follows your "
            "answer preferences and can read your personal memory, without "
            "changing it."
        ),
        enabled=True,
        gate=FeatureGate.GRANT,
        requires=("shared_workspaces",),
    ),
    # Off in every deployment until one turns it on; then on for whoever has
    # both bots and shared workspaces on, with nothing to choose or grant of
    # its own. Off, every route seating a bot or reading or posting in a group
    # chat answers 404, a workspace's list of them is empty, and making one is
    # refused as for a person without bots (403 ``bots_off``); the seats,
    # chats and posts made stay until it is on again.
    "bots_in_shared_workspaces": FeatureSpec(
        key="bots_in_shared_workspaces",
        label="Bots in shared workspaces",
        description=(
            "Seat your bots in a shared workspace and call one into a thread "
            "with @, where it answers under its own name."
        ),
        enabled=False,
        gate=FeatureGate.NONE,
        requires=("bots", "shared_workspaces"),
    ),
    # Off in every deployment until one turns it on; then on for whoever has
    # bots in shared workspaces, with nothing to choose or grant of its own.
    # Off, every ``/workspace-bots`` route answers 404 and no workspace bot is
    # listed or called; the bots made stay until it is on again.
    "workspace_bots": FeatureSpec(
        key="workspace_bots",
        label="Workspace bots",
        description=(
            "Make a bot inside a shared workspace for its people: each talks to it "
            "in a private chat of their own, anyone in the workspace calls it in "
            "group chats, and it keeps the workspace's memory."
        ),
        enabled=False,
        gate=FeatureGate.NONE,
        requires=("shared_workspaces", "bots_in_shared_workspaces"),
    ),
}


def _check_requires(catalog: Mapping[str, FeatureSpec]) -> None:
    """Each parent must be declared earlier in the catalog, which rules out a
    cycle and lets one pass in catalog order resolve every child after its
    parents."""
    seen: set[str] = set()
    for key, spec in catalog.items():
        for parent in spec.requires:
            if parent not in seen:
                raise AssertionError(
                    f"feature {key!r} requires {parent!r}, which is not "
                    "declared before it"
                )
        seen.add(key)


class _Catalogs(NamedTuple):
    running: Mapping[str, FeatureSpec]
    #: What the absent parts would add: their keys read off, not unknown.
    absent: Mapping[str, FeatureSpec]


@functools.lru_cache(maxsize=8)
def _catalogs(installed: tuple[AgentPart, ...], absent: tuple[AgentPart, ...]) -> _Catalogs:
    # Keyed on the parts, as the skill registry is: a process that installs
    # once builds it once, and a test that swaps them reads its own.
    from harness.agent.parts import merge_by_part, place_by_anchor

    def declared(parts: tuple[AgentPart, ...]) -> list[tuple[str, tuple[PlacedFeature, ...]]]:
        return [(p.name, tuple(p.features())) for p in parts if p.features is not None]

    running, away = declared(installed), declared(absent)
    # Installed and absent alike, so installing a part never decides who
    # owns a key.
    merge_by_part(
        "feature",
        ((name, {f.spec.key: f for f in placed}) for name, placed in (*running, *away)),
        taken=dict.fromkeys(_OWN, "the catalog"),
    )
    product = get_product().name
    own = {
        key: replace(spec, description=spec.description.format(product=product))
        if "{product}" in spec.description
        else spec
        for key, spec in _OWN.items()
    }
    specs = {**own, **{f.spec.key: f.spec for _, placed in running for f in placed}}
    order = place_by_anchor(
        "feature",
        list(_OWN),
        ((name, f.spec.key, f.after) for name, placed in running for f in placed),
    )
    catalog = {key: specs[key] for key in order}
    _check_requires(catalog)
    absent_specs = {f.spec.key: f.spec for _, placed in away for f in placed}
    return _Catalogs(MappingProxyType(catalog), MappingProxyType(absent_specs))


def _built() -> _Catalogs:
    # Lazy: the agent package reads this module while it loads.
    from harness.agent.parts import absent, installed

    return _catalogs(installed(), absent())


def feature_catalog() -> Mapping[str, FeatureSpec]:
    """Every feature this deployment has, in catalog order: the order
    Experiments lists them in and ``requires`` is checked against. The
    installed agent parts' flags are placed among the catalog's own; a
    process that installs none has the catalog's own alone."""
    return _built().running


class SystemFlag(NamedTuple):
    enabled: bool
    gate: FeatureGate
    min_tier: int | None


def get_feature_specs() -> dict[str, FeatureSpec]:
    return dict(feature_catalog())


def system_flag(key: str) -> SystemFlag:
    """Deployment-level state of a feature: catalog defaults overlaid with the
    config.yaml ``features:`` entry (unset fields inherit the catalog). A
    feature whose parent is switched off is switched off with it.

    A feature of an absent part is off, whatever ``config.yaml`` says, so
    code that asks for it needs no pack check; a key nothing installed or
    absent declares raises ``KeyError``."""
    spec = feature_catalog().get(key)
    if spec is None:
        absent = _built().absent[key]
        return SystemFlag(enabled=False, gate=absent.gate, min_tier=absent.min_tier)
    override = get_infrastructure_config().features.get(key)
    enabled = spec.enabled
    gate = spec.gate
    min_tier = spec.min_tier
    if override is not None:
        if override.enabled is not None:
            enabled = override.enabled
        if override.gate is not None:
            gate = FeatureGate(override.gate)
        if override.min_tier is not None:
            min_tier = override.min_tier
    enabled = enabled and all(system_flag(parent).enabled for parent in spec.requires)
    return SystemFlag(enabled=enabled, gate=gate, min_tier=min_tier)


def is_feature_enabled_system(key: str) -> bool:
    """Kill-switch check: is the feature on at all in this deployment?

    Gate-agnostic — an ``opt_in`` feature nobody enabled yet is still "on"
    here. Used where no user context exists but the feature merely needs to
    exist (skill registry listings, sandbox skill sync).
    """
    return system_flag(key).enabled


def has_plan_gated_features() -> bool:
    """Whether any cataloged feature currently resolves to a plan gate —
    lets callers skip the platform tier fetch entirely when none does."""
    return any(
        system_flag(key).gate is FeatureGate.PLAN for key in feature_catalog()
    )


def org_value(org_features: Mapping[str, object] | None, key: str) -> bool | None:
    """The organization's setting for ``key``, or None where it sets none."""
    value = (org_features or {}).get(key)
    return value if isinstance(value, bool) else None


def effective_flags(
    user_overrides: Mapping[str, object] | None,
    *,
    access_tier: int | None = None,
    platform_mode: bool | None = None,
    org_features: Mapping[str, object] | None = None,
    account_unknown: bool = False,
    forced: Mapping[str, bool] | None = None,
) -> dict[str, bool]:
    """Resolve every cataloged feature for one user; one of an absent part
    is left out, and any override of it ignored.

    ``user_overrides`` is the raw ``feature_overrides`` mapping from the
    user's preferences; non-bool values and overrides on non-opt gates are
    ignored rather than errored so a stale or hand-edited row can't break
    turns. Plan gates fail closed in platform mode when ``access_tier`` is
    unknown or below ``min_tier``; non-platform deployments bypass them.

    ``org_features`` is the organization tier between the deployment and the
    user: False turns a feature off whatever the user chose, True grants a
    ``grant`` feature. ``account_unknown`` (the auth service could not say
    which organization the user is in) resolves every feature off, as the
    deployment's kill switch does one feature: any of them might be one the
    organization turned off.

    ``forced`` settles a feature whatever its gate (``teams``, which only the
    account decides), before a feature that requires another is turned off
    with it, so a forced parent still carries its children.
    """
    if platform_mode is None:
        platform_mode = settings.multi_user()

    catalog = feature_catalog()
    resolved: dict[str, bool] = {}
    for key in catalog:
        flag = system_flag(key)
        if not flag.enabled or account_unknown:
            resolved[key] = False
            continue
        org = org_value(org_features, key)
        if org is False:
            resolved[key] = False
            continue
        override = (user_overrides or {}).get(key)
        override = override if isinstance(override, bool) else None
        if flag.gate is FeatureGate.NONE:
            resolved[key] = True
        elif flag.gate is FeatureGate.OPT_IN:
            resolved[key] = override is True
        elif flag.gate is FeatureGate.GRANT:
            resolved[key] = org is True or override is True
        elif flag.gate is FeatureGate.OPT_OUT:
            resolved[key] = override is not False
        else:  # FeatureGate.PLAN
            resolved[key] = not platform_mode or (
                access_tier is not None
                and flag.min_tier is not None
                and access_tier >= flag.min_tier
            )
    for key, value in (forced or {}).items():
        if key in resolved:
            resolved[key] = value
    for key, spec in catalog.items():
        resolved[key] = resolved[key] and all(resolved[p] for p in spec.requires)
    return resolved


def default_feature_enabled(key: str) -> bool:
    """No-user-context effective default (opt_in and platform plan gates
    resolve False). Fallback for entry points that skip per-user resolution."""
    return effective_flags(None).get(key, False)


#: What the knowledge base needs on: its flag, which the organization's
#: skills share, and the Drive, whose spaces its knowledge bases are.
KB_FEATURES = ("org_library", "drive")


def knows_kb(flags: Mapping[str, bool] | None) -> bool:
    """Whether a resolved feature map has the knowledge base on: the one
    check the agent's prompt, the Drive's reach and the knowledge routes
    share (the ``knowledge-base`` skill declares the same features)."""
    return bool(flags) and all(flags.get(key, False) for key in KB_FEATURES)
