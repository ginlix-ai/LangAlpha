"""What a product area adds to an agent.

The agent's assembly owns the order of everything it builds: which tools come
first, where each middleware sits, how the prompt is laid out. A part fills
named places in that order and chooses none of it, so adding a product area
cannot move what the model's cached prefix is made of.

The parts a process runs are installed once, where the process starts, from
code on disk: every worker installs the same ones and nothing installs any
while requests run. An agent built with none installed is the agent alone.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, NamedTuple, Protocol, TypeVar, runtime_checkable

if TYPE_CHECKING:
    from datetime import datetime

    from harness.agent.backends.sandbox import SandboxBackend
    from harness.agent.bot_memory import BotMemory
    from harness.agent.filesystem_routes import IdentityGates
    from harness.agent.middleware.background_subagent.registry import (
        BackgroundTaskRegistry,
    )
    from harness.agent.roles import AgentRole
    from harness.agent.tools.computer_reach import ComputerReach

    from harness.agent.middleware.runtime_context.profile import ProfileSnapshot
    from harness.agent.middleware.skills.registry import SkillDefinition
    from harness.agent.provenance import ProvenanceSource
    from harness.agent.subagents.ceiling import ToolCeiling
    from harness.agent.subagents.definition import SubagentDefinition
    from harness.core.sandbox.jobs.protocol import Outbox
    from harness.core.sandbox.livefs_mount import CallContext
    from src.config.features import PlacedFeature

logger = logging.getLogger(__name__)

# (request, result) of one finished tool call -> the sources it accessed.
ProvenanceExtractor = Callable[[Any, Any], Iterable["ProvenanceSource"]]


@dataclass(frozen=True)
class OutboxPublished:
    """What an ended job's outbox came to, for the call that ran it."""

    text: str = ""
    artifact: Mapping[str, Any] = field(default_factory=lambda: MappingProxyType({}))


# (a job's outbox lines a taker takes, the workspace it ran for) -> what they
# came to.
JobOutbox = Callable[["Outbox", "str | None"], Awaitable[OutboxPublished]]


# A feature key -> whether the build has the feature on, as the build's own
# config resolves it for its user.
FeatureEnabled = Callable[[str], bool]


@dataclass(frozen=True)
class ToolBuild:
    """What a part may read to decide the tools of one build.

    ``role`` is the role the main agent plays in it. ``own_data`` is whether
    the build may use the sender's own data, which a shared workspace's may
    not. ``thread_id`` and ``user_id`` are the build's thread and user, None
    where it has none. ``computers`` is the user's computers the main agent
    reaches beyond its own, None where it reaches only its own. ``tasks`` is
    the thread's registry of background tasks. ``wakeups`` is whether the
    main agent may set itself wakeups. ``sandbox`` is the build's computer
    without the file mounts ``filesystem_backend`` adds, ``workspace_id`` its
    workspace, empty where it has none, and ``on_signed_url`` whatever the
    caller of the build handed it to hear of a started preview, None where
    nothing listens. ``inputs`` is the part's own entry of the build's
    ``part_inputs``, as ``DirectToolBuild`` hands it.
    """

    feature_enabled: FeatureEnabled
    filesystem_backend: Any
    role: AgentRole
    own_data: bool
    thread_id: str | None
    user_id: str | None
    computers: ComputerReach | None
    tasks: BackgroundTaskRegistry
    wakeups: bool
    sandbox: SandboxBackend
    workspace_id: str
    on_signed_url: Any
    inputs: Any = None


#: The named places a tool set may take in the main agent's tool list, for a
#: set whose tools sit where the agent's own did before any part gave them:
#: ``LEAD`` right after ExecuteCode and Bash, before the file tools, among
#: the tools the main agent shares; ``BEFORE_PLAN`` after the parts'
#: main-only sets and before UpdatePlan; ``AFTER_PLAN`` after UpdatePlan;
#: ``LAST`` after every other tool but the turn's direct ones. The three
#: after ``LEAD`` are the main agent's alone.
LEAD = "lead"
BEFORE_PLAN = "before_plan"
AFTER_PLAN = "after_plan"
LAST = "last"
PLACES = (LEAD, BEFORE_PLAN, AFTER_PLAN, LAST)


@dataclass(frozen=True)
class ToolSet:
    """Tools a build binds: on the main agent and, unless the set is
    ``main_only``, on each subagent that asks for it.

    ``name`` is what a subagent's definition asks for the set by, directly
    or through a tool word (``AgentPart.tool_words``); a subagent that names
    neither never gets the set. Two sets with one name in a build are
    refused.
    ``free_of_computer`` names the tools that reach only the server, which do
    not wait for the computer's synced files; a name that is not bound in
    this build is harmless.

    ``main_only`` binds the set to the main agent alone, after its workflow
    tool and before the messaging tools, for a tool whose result is part of
    the reply the user sees: a subagent answers the main agent, not the user,
    so no subagent is ever offered it.

    ``skill`` binds the set only in a build whose skill registry has that
    skill, so a user who switched the skill off gets none of its tools. Only
    a ``main_only`` set may name one.

    ``saves_nothing`` names the tools a turn that may leave nothing behind
    still binds (``ToolCeiling.saves_nothing``): they run on the server, and
    write no file, memory or setting. A tool left out is not bound there, so
    a new one starts out refused.

    ``place`` puts the set at one of the named places (``PLACES``) instead,
    in part order among the sets there. A set at a named place is never one
    a subagent asks for by name, names no ``skill``, and is ``main_only``
    everywhere but ``LEAD``, whose tools are shared; a set that is not is
    refused when the build makes it. Empty is no place: the set
    follows the agent's own shared tools, or binds after its workflow tool
    when ``main_only``.
    """

    name: str
    tools: tuple[Any, ...]
    free_of_computer: tuple[str, ...] = ()
    main_only: bool = False
    skill: str | None = None
    place: str = ""
    saves_nothing: tuple[str, ...] = ()


@dataclass(frozen=True)
class RouteBuild:
    """What a part may read to decide the file routes of one build.

    ``gates`` are the build's identity gates, ``user_id`` its user, None
    where it has none, and ``call`` who the files are written for, None
    where the build names nobody. ``sandbox`` is the computer the routes
    mount over and ``sandbox_root`` its root, with no trailing slash.
    """

    gates: IdentityGates
    user_id: str | None
    call: CallContext | None
    sandbox: Any
    sandbox_root: str


@dataclass(frozen=True)
class RowBuild:
    """What a part may read to decide the main agent's row writers.

    ``tool_sets`` names the sets the main agent binds under its turn's
    ceiling (as ``PromptBuild.tool_sets``), so a row about a tool it was not
    given is not written."""

    feature_enabled: FeatureEnabled
    guidance: str
    tool_sets: frozenset[str] = frozenset()


@dataclass(frozen=True)
class DirectToolBuild:
    """What a part may read to decide the guards of a turn's direct tools.

    ``inputs`` is the part's own entry of the build's ``part_inputs``, made
    for this turn by the server, and None when the build was handed none.
    """

    tools: tuple[Any, ...]
    inputs: Any = None


@runtime_checkable
class DirectToolGuard(Protocol):
    """What a Claude Code turn reads off a direct-tool guard beside its hooks.

    The CLI runs the calls, so a call the guard may put to the user has to be
    held until the guard's model hooks have run, and a call a later run cut
    off leaves the guard's record of it for the guard to drop.
    """

    #: The names of the tools whose call may wait for the user.
    held_tools: frozenset[str]

    async def abandon(self, message: Any, calls: Sequence[Mapping[str, Any]]) -> None:
        """Drop what it recorded for ``message``'s ``calls``, which a later
        run cut off with nothing to answer them."""
        ...


class TurnCalendar(Protocol):
    """The calendar a turn's time rows are read against, keyed by a string
    the part chooses."""

    #: The key a turn reports on when nothing states one.
    default: str

    def resolve(
        self,
        user_profile: Mapping[str, Any] | None,
        user_data_counts: Mapping[str, Any] | None,
    ) -> str:
        """The key for this user."""
        ...

    def status_line(self, key: str, now: datetime, zone: str | None) -> str | None:
        """The line the turn row carries at ``now``, as a fact true for the
        rest of the thread, read in the user's ``zone``; None for a key the
        calendar does not know."""
        ...

    def closes_between(self, key: str, start: datetime, end: datetime) -> int:
        """How many sessions closed after ``start`` and by ``end``."""
        ...


class ProfilePart(Protocol):
    """What a part knows about the user beyond their name, timezone, locale
    and agent preferences."""

    #: The profile keys the turn runner adds for this part rather than the
    #: profile read, so they answer when that read does not.
    turn_keys: tuple[str, ...]

    def fields(self, snapshot: ProfileSnapshot) -> Mapping[str, str]:
        """Label to text for each line the part adds to the profile block, as
        ``snapshot`` has it."""
        ...

    def template_vars(
        self,
        user_profile: Mapping[str, Any],
        user_data_counts: Mapping[str, Any] | None,
    ) -> Mapping[str, Any]:
        """What the part's slot in the profile template reads beyond the
        profile and the counts."""
        ...

    def at_build(
        self, user_profile: Mapping[str, Any], skills: Iterable[str]
    ) -> Mapping[str, Any]:
        """Keys the build adds to the profile from what it bound, read off
        ``skills`` before any part withholds one."""
        ...


@dataclass(frozen=True)
class PlacedSkill:
    """A part's built-in skill and its place in the registry.

    ``after`` names the skill this one follows: the agent's own, or one this
    or an earlier part placed; None places it at the very start. A skill goes
    after its anchor and after everything already placed on that anchor or on
    a skill placed on it, so what one part places stays together: ``a`` after
    ``xlsx``, ``b`` after ``a`` and ``c`` after ``xlsx`` read ``xlsx, a, b,
    c``.

    ``subagents`` False keeps the skill from every subagent, for a guide to
    tools only the main agent binds: its manifest, its preloads and the
    names a subagent setting may prefer all leave it out.

    ``needed_by`` names registry skills that read this one at runtime, which
    gain it in their ``requires`` while this part is installed, so a skill of
    the agent's own can depend on a part's without naming it. A name no skill
    in the registry has is refused.
    """

    skill: SkillDefinition
    after: str | None
    subagents: bool = True
    needed_by: tuple[str, ...] = ()


@dataclass(frozen=True)
class SkillBuild:
    """What a part may read to decide the skills a build has no use for."""

    direct_tools: tuple[Any, ...]


@dataclass(frozen=True)
class PromptBuild:
    """What a part may read to decide the template variables of one prompt.

    ``skills`` names the skills in the build's registry once the parts have
    withheld theirs. ``tool_sets`` names the sets the agent binds: a
    subagent's, or the main agent's under its turn's ceiling, so a prompt
    describes no tool the agent was not given. A subagent compiled with no
    build behind it has every feature off.
    """

    feature_enabled: FeatureEnabled
    main_agent: bool
    skills: frozenset[str] = frozenset()
    tool_sets: frozenset[str] = frozenset()


@dataclass(frozen=True)
class WebTools:
    """The web tools a build binds, from the one part that gives them.

    ``search(provider=, depth=)`` makes the WebSearch tool for an engine and
    a depth, the build's own or a subagent's setting. ``fetch()`` is
    WebFetch. ``crawl(filesystem_backend)`` makes the site-crawl tools for a
    build with the feature on, none where its provider cannot crawl.
    ``default_engine(config_data, autodetect=)`` is the search engine a
    config that names none runs.
    """

    search: Callable[..., Any]
    fetch: Callable[[], Any]
    crawl: Callable[[Any], Sequence[Any]]
    default_engine: Callable[..., str]


@dataclass(frozen=True)
class WheelRelease:
    """One platform's wheel: the https address it downloads from, its
    SHA-256, which the computer checks it against, and its size in bytes,
    which caps the download where given."""

    url: str
    sha256: str
    size: int | None = None


@dataclass(frozen=True)
class SandboxWheel:
    """A Python wheel a part puts on every computer the toolset serves.

    ``name`` is its unit's name in the toolset table and its folder on the
    computer: lowercase letters, digits and hyphens, the distribution's own
    name where it fits, and not ``converging``, a file of the runtime's own.
    ``linux_x64`` and ``linux_arm64`` are its releases for the two platforms
    the images run, each https and built for the image's Python (3.12); a
    pure-Python wheel is the same release on both. A wheel with a module
    named as one of the standard library's, or as site's ``sitecustomize``
    or ``usercustomize``, fails to install.
    """

    name: str
    version: str
    linux_x64: WheelRelease
    linux_arm64: WheelRelease


@dataclass(frozen=True, kw_only=True)
class AgentPart:
    """One product area's additions, named after the area.

    ``tool_sets`` is called once per build and its sets follow the agent's
    own shared tools, in the order returned, unless a set names its
    ``place``. A set name another part's set already has in the build is
    refused.

    ``main_middleware`` returns middleware for the main agent alone, read
    with the build's ``ToolBuild``. They follow the agent's own main-only
    middleware, in part order and then in the order returned, so their
    after-model hooks run ahead of its own and read the model's message
    while it is still the newest.

    ``file_routes`` returns the routes that serve files of the part's own
    under the computer root, read wherever a build mounts its routes: the
    agent's file tools and the file mount. They follow the agent's own
    routes, in part order and then in the order returned; a route whose
    root another route already has is refused, since which of the two
    serves a path would depend on their order.

    ``row_writers`` returns middleware that writes rows into the main
    agent's history before a model call. They sit after every row writer of
    the agent's own, so a row of theirs follows the turn's anchor, and
    before the carrier that composes the rows into the request.

    ``provenance_extractors`` returns, by the name of a tool the part binds,
    the extractor that reads a call of it into the sources it accessed. The
    provenance middleware adds them to its own and looks a finished call up
    by its tool name. A name it or another part already covers is refused
    when the middleware is built, so a part attests calls of its own tools
    and cannot change how any other tool's call is attested.

    ``subagents`` returns the part's built-in subagents. They follow
    ``general-purpose`` and come before ``report-builder``, in part order and
    then in the order returned, so the roster's order, which the main agent
    reads, does not move when a part is added. A name the agent or another
    part already gives a subagent is refused.

    ``tool_words`` returns, by the word a user switches a tool set with, the
    name of that set. A set a custom subagent or ``general-purpose`` can bind
    is one that has a word. The words follow ``web`` and come before
    ``code``, and their sets bind after ``bash`` and before ``web_search``,
    which is the order those tools reach a subagent's model. A word or set
    name the agent or another part already has is refused. A bundled
    server goes off with a word by naming it (``tool_word`` in its
    ``plugin.json`` block, ``plugins/README.md``).

    ``server_classes`` returns, by the name of a subagent definition's
    switch, a test of a server's address saying the server is of that class.
    A class of server is told apart by its address, the one identity its
    rules are keyed on, since a server's name is the user's to choose. A
    subagent's code may call a server of a class unless the definition's
    switch of that name is ``"off"``, and a server of no class only while
    its ``connectors`` is on. A class name another part already gives is
    refused.

    ``forwarded_artifacts`` returns, by artifact type, the payload keys kept
    when a subagent's stream forwards an artifact of that type to its task's
    lane. Every other artifact a subagent emits stays off the lane, which
    would otherwise fill with bodies nothing there shows. A type the agent or
    another part already forwards is refused.

    ``job_outbox`` returns, by kind, what takes the records of that kind an
    ended command's job wrote to its outbox, called with them and the
    workspace the job ran for. Code on the computer publishes there
    (``job_outbox.publish``), since it has no way to the server of its own,
    so what a job published is stored and reported where the job ends. The
    outbox is split by the kind each line names (one naming none is a chart
    layer, as chartkit writes them), each taker gets its kinds'
    lines in the order written, the kind among their keys, and one taking
    several kinds is called once with all of them. The takers' texts follow
    the call's result in the order of their first lines, then a line for
    each record nothing took; their artifact entries join the result's
    artifact, and an entry under a key an earlier taker gave is dropped and
    logged, the earlier one standing. A taker that raises costs its own
    records alone, which the result says were not published. A kind another
    part already takes is refused.

    ``web`` gives the build's web tools. They bind after the file tools, on
    the main agent and on a subagent that asks for ``web``, and a build binds
    one WebSearch and one WebFetch, so one installed part at most may give
    them. With none installed the ``web`` word binds nothing, and a config
    that names no search engine runs ``tavily``.

    ``direct_tool_guards`` returns middleware that guards the main agent's
    directly bound tools, called only on a build that binds some. They sit
    outside the consent gate, in part order and then in the order returned,
    so a consent refusal is an answer a guard sees and records rather than
    a call that vanished under it, while consent still decides before any
    vendor is reached. Each one is a ``DirectToolGuard`` as well, which a
    Claude Code turn reads to hold the calls it may put to the user; one that
    is not is refused when the build makes it.

    ``skills`` returns the part's built-in skills, each with its place. The
    registry's order is the order the model reads them in, in the manifest
    and the skills list, so a part's skill names the skill it follows rather
    than being appended, and the agent's own skills keep their order. An
    anchor no skill has, and a name the agent or another part already has,
    are refused.

    ``withheld_skills`` returns the skills this build has no use for, which
    are dropped from its registry, so neither the manifest nor the prompt
    points the agent at a guide for tools it was not given.

    ``prompt_defaults`` returns template variables every render reads when
    its caller passes none, merged over ``prompts.yaml``'s defaults and under
    the caller's, so a component rendered on its own, a preview and the agent
    read one context. A key ``prompts.yaml`` or another part already sets is
    refused.

    ``prompt_vars`` returns the variables one build's prompt is rendered
    with, which the main agent and the subagent compiler pass where they
    pass their own. A variable another part, the agent or the compiler sets
    is refused.

    ``prompt_templates`` returns a folder laid out like the agent's own
    templates. A name is looked up in the agent's folder first and then in
    each part's, in part order, so a part adds templates and replaces none;
    one name in two parts' folders, or in a part's and the agent's, is
    refused when the parts' environment is built. A file at
    ``slots/<slot>/<part name>.md.j2`` fills the slot an agent template
    names with ``slots('<slot>')``; a file for a slot no agent template
    names would render nowhere, so it is refused.

    ``prompt_sources`` returns the part's files the static prompt is made
    from: its templates and the modules whose text or variables reach it.
    The release digest hashes them after the agent's own, so a deploy that
    changes only a part's prompt still reads as a deploy to a pinned thread.

    ``turn_calendar`` returns the calendar a turn's time rows are read
    against, for a part whose work runs on a schedule of its own. A gap in
    hours says how long it has been, not what happened on that schedule
    meanwhile; the sessions that closed in it do, so a turn row carries the
    calendar's status line and the count of sessions closed since the last
    turn, and the identity block's key is the one the calendar resolves for
    the user. A turn row reports on one calendar, so one installed part at
    most may give one. With none installed a turn row carries no status line
    and no closed-session count.

    ``profile`` returns what the part knows about the user, read wherever the
    profile is: its lines join the block's fields, which are hashed and
    diffed by label, so they need no place in an order, and a label the agent
    or another part already uses is refused. Its slot in the profile template
    reads its ``template_vars``, and a variable another part or the renderer
    sets is refused. Its ``turn_keys`` describe this turn's binding, so a
    subagent's profile drops them and a profile carried past a read that did
    not answer takes them from the turn. Several parts may give one.

    ``user_data_counts`` reads the part's per-turn counts about the user, by
    user id, for what the user keeps in the part's own records. They are read
    every turn rather than cached with the profile, since an edit to those
    records invalidates no cache. The readers run together and their
    mappings merge, a key two parts both return being refused; a reader that
    raises or answers with something other than a mapping fails the whole
    read, which the agent treats as one that did not answer.

    ``bundles`` returns the manifest names of the plugin bundles under
    ``plugins/``, or its pack's own ``plugins/`` folder, that the part ships
    whole. A bundle under ``plugins/`` no part names is the base's; every
    bundle in the pack's own folder is the pack's, and its part names each
    one. While the part is absent its bundles are not loaded: no server,
    skill or listing of theirs reaches the deployment, though their names
    stay reserved. A bundle two parts name, or one in another pack's folder,
    is refused; one no bundle on disk has is logged, and the process starts
    without it.

    ``features`` returns the part's feature flags, each placed among the
    catalog's own (``src.config.features``), so Experiments lists them and
    ``requires`` is checked in the order it always had. It is read for an
    absent part too, whose flags read off rather than unknown, so it returns
    plain data and imports nothing else. A key the catalog or another part,
    installed or absent, already has is refused. An installed part's anchor
    no feature has is refused too; an absent part's flags are placed nowhere,
    so their anchors are read only once the part is installed, beside the
    parts it is installed with.

    ``sandbox_env`` returns the environment names the part settles on every
    computer the deployment trusts, each with its value or None for none. A
    name it returns is the part's alone there: a built-in server's own entry
    under it is not sent, so None leaves the name unset. It is read each time
    a computer's environment is built, since a value may change while the
    process runs, and returns the same names every time. A name another part
    already settles is refused.

    ``sandbox_wheels`` returns the Python wheels the part puts on every
    computer the server converges (a Docker, Daytona or E2B one; not an SSH
    or local machine). It is read once, when the parts are installed, so it
    returns plain data. Each becomes a unit of the toolset's table
    (``core/sandbox/toolset_runtime/``), after the table's own units, so a
    new Daytona or E2B image installs it at build (one that fails there is
    left to the computer), any other computer at its next converge, and a
    wheel the part stops giving is taken off. A wheel's
    folder comes first on the image Python's path, ahead of any copy the
    image has. Its dependencies are not resolved: the part names every wheel
    its library needs that the image lacks. The table's revision stays the
    base's, and only its version moves, so no set of parts is ever newer
    than another. A name the table or another part already has is refused.
    """

    name: str
    tool_sets: Callable[[ToolBuild], tuple[ToolSet, ...]] | None = None
    main_middleware: Callable[[ToolBuild], tuple[Any, ...]] | None = None
    file_routes: Callable[[RouteBuild], Sequence[Any]] | None = None
    row_writers: Callable[[RowBuild], tuple[Any, ...]] | None = None
    provenance_extractors: Callable[[], Mapping[str, ProvenanceExtractor]] | None = None
    subagents: Callable[[], tuple[SubagentDefinition, ...]] | None = None
    tool_words: Callable[[], Mapping[str, str]] | None = None
    server_classes: Callable[[], Mapping[str, Callable[[str | None], bool]]] | None = (
        None
    )
    forwarded_artifacts: Callable[[], Mapping[str, tuple[str, ...]]] | None = None
    job_outbox: Callable[[], Mapping[str, JobOutbox]] | None = None
    web: WebTools | None = None
    direct_tool_guards: (
        Callable[[DirectToolBuild], tuple[DirectToolGuard, ...]] | None
    ) = None
    skills: Callable[[], tuple[PlacedSkill, ...]] | None = None
    withheld_skills: Callable[[SkillBuild], Iterable[str]] | None = None
    prompt_defaults: Callable[[], Mapping[str, Any]] | None = None
    prompt_vars: Callable[[PromptBuild], Mapping[str, Any]] | None = None
    prompt_templates: Callable[[], Path] | None = None
    prompt_sources: Callable[[], Iterable[Path]] | None = None
    turn_calendar: Callable[[], TurnCalendar] | None = None
    profile: Callable[[], ProfilePart] | None = None
    user_data_counts: Callable[[str], Awaitable[Mapping[str, Any]]] | None = None
    bundles: Callable[[], Sequence[str]] | None = None
    features: Callable[[], Sequence[PlacedFeature]] | None = None
    sandbox_env: Callable[[], Mapping[str, str | None]] | None = None
    sandbox_wheels: Callable[[], Sequence[SandboxWheel]] | None = None


V = TypeVar("V")


def __getattr__(name: str) -> Any:
    # ``CallContext`` is part of this contract (``RouteBuild.call``, and the
    # call a pack's profile file is saved for), so a part imports it from
    # here; importing it at load would bring the sandbox into every reader
    # of the parts.
    if name == "CallContext":
        from harness.core.sandbox.livefs_mount import CallContext

        return CallContext
    # So is ``SkillDefinition``, what a ``PlacedSkill`` places; its registry
    # imports this module, so it is read where it is asked for.
    if name == "SkillDefinition":
        from harness.agent.middleware.skills.registry import SkillDefinition

        return SkillDefinition
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def merge_by_part(
    what: str,
    given: Iterable[tuple[str, Mapping[str, V]]],
    *,
    taken: Mapping[str, str] = MappingProxyType({}),
) -> dict[str, V]:
    """What each part gives by name, merged in the order given, from
    ``(part name, entries)`` pairs.

    A name ``taken`` holds, or an earlier part gave, is refused rather than
    settled: which entry held would depend on the order of the parts, not on
    what either meant. ``taken`` maps each name held before any part to whoever
    holds it, as the refusal names them.
    """
    owners = dict(taken)
    merged: dict[str, V] = {}
    for part, entries in given:
        for name, value in entries.items():
            if name in owners:
                raise ValueError(
                    f"the {part!r} agent part gives the {what} {name!r}, "
                    f"which {owners[name]} already has"
                )
            owners[name] = f"the {part!r} agent part"
            merged[name] = value
    return merged


def place_by_anchor(
    what: str, order: Sequence[str], placed: Iterable[tuple[str, str, str | None]]
) -> list[str]:
    """``order`` with each ``(part name, name, anchor)`` of ``placed`` put
    after its anchor, in the order given; a None anchor places it first.

    A name goes after its anchor and after everything already placed on that
    anchor or on a name placed on it, so what one part places stays together:
    ``a`` after ``x``, ``b`` after ``a`` and ``c`` after ``x`` read ``x, a, b,
    c``. An anchor must be in ``order`` or placed before, so the order never
    depends on a name still to come.
    """
    result = list(order)
    known = set(result)
    placed_on: dict[str | None, list[str]] = {}
    for part, name, anchor in placed:
        if anchor is not None and anchor not in known:
            raise ValueError(
                f"the {part!r} agent part places the {what} {name!r} "
                f"after {anchor!r}, which no {what} has"
            )
        last = -1 if anchor is None else result.index(anchor)
        stack = list(placed_on.get(anchor, ()))
        while stack:
            on = stack.pop()
            last = max(last, result.index(on))
            stack.extend(placed_on.get(on, ()))
        result.insert(last + 1, name)
        placed_on.setdefault(anchor, []).append(name)
        known.add(name)
    return result


_installed: tuple[AgentPart, ...] = ()
_absent: tuple[AgentPart, ...] = ()

class _Scope(NamedTuple):
    """A turn's own parts, tool ceiling and bot, as ``scope`` sets them."""

    kept: tuple[AgentPart, ...]
    #: The process's absent parts, then the installed ones left out.
    absent: tuple[AgentPart, ...]
    left: tuple[AgentPart, ...]
    ceiling: ToolCeiling | None = None
    bot_memory: BotMemory | None = None


# A context variable is the running task's context, copied into every task it
# starts, so it is execution context, not state another request reads.
_scoped: ContextVar[_Scope | None] = ContextVar("agent_parts_scope", default=None)


def install(
    parts: Iterable[AgentPart],
    *,
    absent: Iterable[AgentPart] = (),
    scopes: Iterable[Iterable[AgentPart]] = (),
) -> None:
    """Set the parts of every agent this process builds, replacing any set
    before. Called where the process starts, before it loads its config or
    builds an agent.

    Everything the parts give that no build decides is put together here, so
    a wiring fault, such as two parts giving one name, stops the process
    where it starts rather than failing its first turn. A set that is refused
    leaves the one before it installed.

    ``absent`` are the parts of the packs on disk this process does not run.
    The agent reads from them only the names they would define: their
    subagents' names, since the config may enable a subagent a pack defines
    whether or not the deployment runs that pack, so such a name is left out
    while a name nothing defines is a mistake and refused; and their skills
    and bundles, which stay off the deployment wherever their files sit.

    ``scopes`` are the subsets of ``parts`` a turn may run with (``scope``),
    each put together here as the whole set is, so a fault in one stops the
    process too.
    """
    global _installed, _absent
    before = _installed, _absent
    _installed, _absent = tuple(parts), tuple(absent)
    try:
        _put_together()
        for subset in scopes:
            with scope(subset):
                _put_together()
    except BaseException:
        _installed, _absent = before
        raise


@contextmanager
def scope(
    parts: Iterable[AgentPart] | None,
    *,
    ceiling: ToolCeiling | None = None,
    bot_memory: BotMemory | None = None,
) -> Iterator[None]:
    """Build and run agents with only ``parts`` of the installed ones while
    the block runs, in this task and the tasks it starts: ``installed()``
    answers with them, in install order, and ``absent()`` adds the installed
    parts left out (``left_out()``), so a name one of them defines reads as a
    part that does not run rather than as a mistake. None is every installed
    part, whatever scope the block sits in. What a computer is given never
    follows a scope, since every turn on it shares it: its readers ask
    ``process_parts``.

    ``ceiling`` is the turn's tool ceiling (``ceiling()``), held beside the
    parts so a pin can record the configuration it was built under
    (``release.configuration``); the build still takes it as an argument.
    ``bot_memory`` is what the bot whose conversation this is keeps for
    itself (``bot_memory()``), beside them for the same reason.

    A part that is not installed is refused: a scope narrows what runs and
    never adds to it.
    """
    if parts is None:
        kept, left = _installed, ()
    else:
        wanted = tuple(parts)
        unknown = [part.name for part in wanted if part not in _installed]
        if unknown:
            raise ValueError(f"the agent parts {unknown!r} are not installed")
        kept = tuple(part for part in _installed if part in wanted)
        left = tuple(part for part in _installed if part not in wanted)
    token = _scoped.set(
        _Scope(kept, (*_absent, *left), left, ceiling, bot_memory)
        if left or ceiling is not None or bot_memory is not None
        else None
    )
    try:
        yield
    finally:
        # A stream closed from a task other than the one that iterated it
        # cannot reset the token; that context ends with its own task.
        try:
            _scoped.reset(token)
        except ValueError:
            pass


def _put_together() -> None:
    """Build every registry read from the installed parts alone. Each is
    cached on the parts, so a build later reads what was checked here; the
    prompt environment is built again by the shared loader, from the same
    parts."""
    # Imported here: every one of them reads this module.
    from harness.agent.middleware.background_subagent.token_forwarder import (
        forwarded_artifacts,
    )
    from harness.agent.middleware.runtime_context.clock import turn_calendar
    from harness.agent.middleware.runtime_context.profile import turn_keys
    from harness.agent.middleware.skills.registry import absent_skills, builtin_skills
    from harness.agent.prompts.loader import PromptLoader
    from harness.agent.subagents.builtins import absent_subagents, builtin_subagents
    from harness.agent.subagents.ceiling import server_classes
    from harness.agent.subagents.tool_sets import tool_word_sets
    from harness.agent.tools.command_handoff import job_outbox_takers
    from harness.core.sandbox.toolset_table import table as toolset_table
    from src.config.features import feature_catalog

    tool_word_sets()
    web_tools()
    builtin_subagents()
    absent_subagents()
    server_classes()
    forwarded_artifacts()
    builtin_skills()
    absent_skills()
    _check_bundles()
    turn_calendar()
    job_outbox_takers()
    turn_keys()
    feature_catalog()
    sandbox_env()
    # The parts' wheels, as the toolset's table checks them against its own.
    toolset_table()
    # A loader of its own: the shared one fixes its session date when first
    # made, which is the first turn's to set.
    PromptLoader().env


def _check_bundles() -> None:
    """Refuse a bundle two parts name, whether either runs: turning a pack
    on or off would otherwise decide who owns it. A bundle in a pack's own
    ``plugins/`` folder is that pack's, so a part naming another pack's, or
    an installed part leaving one of its own folder's out, is refused too.

    A name no bundle on disk has is logged and the process starts: an
    operator may have removed a bundle to go without its servers, which a
    process has always started without."""
    from harness.config.plugins import bundles_on_disk
    from src.config.pack_roots import shown

    named = [
        (part.name, tuple(part.bundles()))
        for part in (*_installed, *_absent)
        if part.bundles is not None
    ]
    merge_by_part(
        "plugin bundle", ((part, dict.fromkeys(names)) for part, names in named)
    )
    found = bundles_on_disk()
    folder_of = {b.package: b for b in found if b.pack is not None and b.package}
    for part, names in named:
        for name in names:
            bundle = folder_of.get(name)
            if bundle is not None and bundle.pack != part:
                raise ValueError(
                    f"the {part!r} agent part ships the plugin bundle {name!r}, "
                    f"which is in the {bundle.pack!r} pack's own folder ({shown(bundle.path)})"
                )
    shipped = {part: set(names) for part, names in named}
    for part in _installed:
        for bundle in found:
            if bundle.pack != part.name or not bundle.package:
                continue
            if bundle.package not in shipped.get(part.name, ()):
                raise ValueError(
                    f"{shown(bundle.path)} is in the {part.name!r} pack's own plugins "
                    f"folder, and its agent part does not ship it: name "
                    f"{bundle.package!r} in the part's bundles"
                )
    on_disk = {bundle.package for bundle in found}
    # A missing plugins/ or a bundle with no readable name is logged where it
    # is read, and a process starts without it; either could be the one named.
    if not on_disk or None in on_disk:
        return
    for part, names in named:
        for name in names:
            if name not in on_disk:
                logger.error(
                    "the %r agent part ships the plugin bundle %r, which no "
                    "bundle on disk is named; starting without it",
                    part,
                    name,
                )


def sandbox_env() -> dict[str, str | None]:
    """What the installed parts settle of a trusted computer's environment:
    each name with its value, or None where its part leaves it unset.

    Every installed part's, under a turn's scope too: a computer is shared by
    every turn on it, so what is on it never follows one turn's parts."""
    return merge_by_part(
        "sandbox env name",
        (
            (part.name, part.sandbox_env())
            for part in _installed
            if part.sandbox_env is not None
        ),
    )


def sandbox_wheels() -> dict[str, SandboxWheel]:
    """The wheels the installed parts put on every computer, by name: every
    installed part's, under a turn's scope too (``sandbox_env``)."""
    return dict(_wheels_of(_installed))


@lru_cache(maxsize=8)
def _wheels_of(parts: tuple[AgentPart, ...]) -> Mapping[str, SandboxWheel]:
    """Each part is asked once, so the table and every version taken from it
    stay put while the process runs."""

    def named(part: AgentPart) -> dict[str, SandboxWheel]:
        assert part.sandbox_wheels is not None
        wheels: dict[str, SandboxWheel] = {}
        for wheel in part.sandbox_wheels():
            if wheel.name in wheels:
                raise ValueError(
                    f"the {part.name!r} agent part gives the sandbox wheel {wheel.name!r} twice"
                )
            wheels[wheel.name] = wheel
        return wheels

    return merge_by_part(
        "sandbox wheel",
        ((part.name, named(part)) for part in parts if part.sandbox_wheels is not None),
    )


def web_tools() -> WebTools | None:
    """The web tools the installed parts give a build, or None."""
    return _web_of(installed())


@lru_cache(maxsize=8)
def _web_of(parts: tuple[AgentPart, ...]) -> WebTools | None:
    givers = [part for part in parts if part.web is not None]
    if len(givers) > 1:
        raise ValueError(
            "the agent parts "
            + " and ".join(repr(part.name) for part in givers)
            + " both give the web tools, of which a build binds one of each"
        )
    return givers[0].web if givers else None


def installed() -> tuple[AgentPart, ...]:
    """The parts agents are built with: the installed ones, or a turn's
    scope of them (``scope``)."""
    scoped = _scoped.get()
    return _installed if scoped is None else scoped.kept


def absent() -> tuple[AgentPart, ...]:
    """The parts of the packs on disk this process does not run, whose names
    alone the agent reads (see ``install``), and under a turn's scope the
    installed parts it leaves out."""
    scoped = _scoped.get()
    return _absent if scoped is None else scoped.absent


def left_out() -> tuple[AgentPart, ...]:
    """The installed parts a turn's scope leaves out; none outside one. What
    they serve the agent (their bundles' servers and skills, the servers of a
    class only they tell apart) is out of the turn's reach, since their gates
    do not run, though the computer still carries it (``process_parts``)."""
    scoped = _scoped.get()
    return () if scoped is None else scoped.left


def ceiling() -> ToolCeiling | None:
    """The tool ceiling the turn's scope holds; None outside one."""
    scoped = _scoped.get()
    return None if scoped is None else scoped.ceiling


def bot_memory() -> BotMemory | None:
    """The memory of the bot whose conversation the turn's scope is for, if any."""
    scoped = _scoped.get()
    return None if scoped is None else scoped.bot_memory


def process_parts() -> tuple[tuple[AgentPart, ...], tuple[AgentPart, ...]]:
    """The parts this process installed and the absent ones, whatever turn's
    scope asks: what a computer is given (its bundles, servers and skills)
    follows these, since every turn on it shares it."""
    return _installed, _absent
