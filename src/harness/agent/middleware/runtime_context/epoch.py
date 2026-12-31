"""The checkpointed baseline record: one frozen snapshot, one observation cursor.

The snapshot is what the model already has in front of it, so it never changes
inside an epoch. The cursor is what the turn-boundary read saw last, and it
moves whenever a source moves. Keeping the two apart is what lets a change be
reported once, as a durable row, without touching the block that row is measured
against.

Old checkpoints decode here and nowhere else. ``BaselineEpoch.from_state`` is
the one place that fills in a key an older build never wrote (an epoch frozen
before profiles existed) or reads one a newer build stopped writing (the memo
pointer), so every reader downstream works from typed fields instead of
guessing at a dict.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import datetime
from html import escape
from typing import Any, Literal

from harness.agent.bot_memory import BOT_TIER, OPEN_WORK_TIER
from harness.agent.middleware.runtime_context.changes import (
    UPDATE_SCHEMA_VERSION,
    SourceRead,
    render_diff,
    sha256_text,
)
from harness.agent.middleware.runtime_context.clock import calendar_default
from harness.agent.middleware.runtime_context.durable import DurableUpdate
from harness.agent.middleware.runtime_context.harness_blocks import (
    harness_block_for,
)
from harness.agent.middleware.runtime_context.profile import (
    ProfileSnapshot,
    profile_diff_lines,
    profile_return_lines,
)
from harness.agent.middleware.runtime_context.restate import (
    restate,
    restated_row,
    row_block,
    stated_sources,
)
from harness.agent.middleware.runtime_context.state import as_dict
from harness.agent.prompts import release
from harness.agent.roles import AgentRole
from harness.agent.tools.context_file_policy import visible
from src.config.product import get_product

# Rendered in a fixed order so the block is byte-identical for equal inputs.
MEMORY_TIERS: tuple[str, ...] = ("user", "workspace", BOT_TIER, OPEN_WORK_TIER)


# ---------------------------------------------------------------------------
# The parts of one epoch
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Workspace:
    """What the workspace was called, and the computer it was on, when the epoch froze.

    The computer is empty for a user with one, and the machine (a
    ``computer_machine`` token) and its folder there for a computer the
    deployment hosts. The memory is set only where the computer itself shows
    less than it has. None is in the state or the hash while empty, so an
    epoch frozen before it was told reads the same.
    """

    name: str = ""
    description: str = ""
    computer: str = ""
    machine: str = ""
    root: str = ""
    memory: str = ""

    @classmethod
    def from_state(cls, value: Any) -> Workspace:
        data = as_dict(value)
        return cls(
            name=str(data.get("name") or ""),
            description=str(data.get("description") or ""),
            computer=str(data.get("computer") or ""),
            machine=str(data.get("machine") or ""),
            root=str(data.get("root") or ""),
            memory=str(data.get("memory") or ""),
        )

    def to_state(self) -> dict[str, Any]:
        state = {"name": self.name, "description": self.description}
        if self.computer:
            state["computer"] = self.computer
        if self.machine:
            state["machine"] = self.machine
        if self.root:
            state["root"] = self.root
        if self.memory:
            state["memory"] = self.memory
        return state

    def sha(self) -> str:
        text = f"{self.name}\n{self.description}"
        if self.computer or self.machine:
            text += f"\n{self.computer}"
        if self.machine:
            text += f"\n{self.machine}\n{self.root}"
        if self.memory:
            text += f"\nmemory {self.memory}"
        return sha256_text(text)


# Only to the analyst: the Chief of Staff's own prompt says what a workspace
# on another computer means for it. Leans on the static prompt's sibling-folder
# sentence rather than restating it.
OTHER_COMPUTERS = (
    "A workspace the user names that has no sibling folder is on another "
    "computer, out of reach of your files. Say so, and that their Chief of "
    "Staff can reach it, or they can work on it from that workspace."
)

# Beside the size, where the computer shows less: ``free`` answers without a
# hint of being wrong, so nothing else sends the model to look further.
GROWING_MEMORY = (
    "`free` and `/proc/meminfo` show less: only what is attached so far, which "
    "grows to the full size as your code allocates. A program that takes its "
    "memory limit from them at startup (Java, Dask) needs one set: see "
    "`.agents/skills/langalpha-doc/references/computer.md`."
)

# A computer that is the user's own machine, by its ``computer_machine`` token.
# Their files and sign-ins sit beside LangAlpha's two folders there, which a
# hosted computer never has, and a Mac's tools break GNU habits. The second
# folder is where the machine's runtime is installed (``_ssh_bootstrap``).
MACHINE_PHRASES = {
    "personal_mac": "the user's own Mac, the one they work on",
    "personal": "the user's own computer, the one they work on",
    "own_mac": "a Mac of the user's own, reached over SSH",
    "own": "a machine of the user's own, reached over SSH",
}
ANALYST_MACHINE = (
    "This computer is {phrase}. Everything else on it is the user's: their "
    "files, apps, settings and sign-ins. {product}'s part of it is `{root}`, "
    "which holds this workspace and its siblings, and `~/.langalpha`, the "
    "Python and tools your commands run with, where `pip install` puts "
    "packages. Keep your work inside those two, and open or change anything "
    "of the user's outside them, or act with their sign-ins (`git push`, "
    "`gh`, cloud command line tools), only when the user asks you to."
)
HOME_MACHINE = (
    "Home is on {phrase}. Everything else on it is the user's: their files, "
    "apps, settings and sign-ins. {product}'s part of it is `{root}`, which "
    "holds Home and the workspace folders, and `~/.langalpha`, the Python and "
    "tools your commands run with, where `pip install` puts packages. Keep "
    "your work inside those two, and open or change anything of the user's "
    "outside them, or act with their sign-ins (`git push`, `gh`, cloud "
    "command line tools), only when the user asks you to."
)
MAC_TOOLS = (
    "It runs macOS, whose command line tools are not GNU's: `sed -i` needs "
    "`''`, and `date -d`, `grep -P`, `stat -c`, `find -printf` and `timeout` "
    "don't exist. Its bash may be version 3.2, without `declare -A` or `mapfile`."
)
# What a row says first when the workspace leaves a machine the frozen block
# described; every phrase above ends in a clause the comma closes. Hosted
# computers are all Linux, and "the cloud" would be wrong for a self-hosted
# Docker one.
MOVED = (
    "{subject} moved from {old}, to {new}, so what <workspace> says about the "
    "computer it left no longer applies."
)
HOSTED = "a Linux sandbox {product} runs"


def _product() -> str:
    return escape(get_product().name, quote=False)


def machine_lines(workspace: Workspace, role: AgentRole) -> list[str]:
    """What the block says of the computer when it is the user's own machine."""
    phrase = MACHINE_PHRASES.get(workspace.machine)
    if phrase is None:
        return []
    template = HOME_MACHINE if role == "chief_of_staff" else ANALYST_MACHINE
    lines = [
        template.format(
            phrase=phrase,
            root=escape(workspace.root, quote=False),
            product=_product(),
        )
    ]
    if workspace.machine.endswith("_mac"):
        lines.append(MAC_TOOLS)
    return lines


def moved_lines(frozen: Workspace, current: Workspace, role: AgentRole) -> list[str]:
    """What a row says when the workspace is on another computer than the block says.

    The move is named only off a machine the block described: an epoch frozen
    before machines were told says nothing to take back, and its empty token
    cannot tell a hosted computer from an SSH one.
    """
    if (current.machine, current.root) == (frozen.machine, frozen.root):
        return []
    lines: list[str] = []
    if frozen.machine in MACHINE_PHRASES:
        lines.append(
            MOVED.format(
                subject="Home" if role == "chief_of_staff" else "This workspace",
                old=MACHINE_PHRASES[frozen.machine],
                new=(
                    "another computer"
                    if current.machine
                    else HOSTED.format(product=_product())
                ),
            )
        )
    return lines + machine_lines(current, role)


def workspace_diff_lines(frozen: Workspace, current: Workspace) -> list[str]:
    lines: list[str] = []
    for label, was, now in (
        ("Name", frozen.name, current.name),
        ("Description", frozen.description, current.description),
        ("Computer", frozen.computer, current.computer),
        ("Memory", frozen.memory, current.memory),
    ):
        if was == now:
            continue
        if not was:
            lines.append(f"{label}: {now} (not in the frozen block)")
        elif not now:
            lines.append(f"{label}: no longer set (the frozen block says {was})")
        else:
            lines.append(f"{label}: {now} (the frozen block says {was})")
    return lines


@dataclass(frozen=True, slots=True)
class Identity:
    """The four identity fields the block states, each with a rendered default."""

    name: str = "User"
    timezone: str = "UTC"
    locale: str = "en-US"
    preferred_market: str = field(default_factory=calendar_default)

    @classmethod
    def from_state(cls, value: Any) -> Identity | None:
        data = as_dict(value)
        if not data:
            return None
        return cls(
            name=str(data.get("name") or "User"),
            timezone=str(data.get("timezone") or "UTC"),
            locale=str(data.get("locale") or "en-US"),
            preferred_market=str(data.get("preferred_market") or calendar_default()),
        )

    def to_state(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "timezone": self.timezone,
            "locale": self.locale,
            "preferred_market": self.preferred_market,
        }


@dataclass(frozen=True, slots=True)
class FileEntry:
    """The frozen copy of one file source: what it said, and its hash.

    Hashed over the raw read rather than the truncated text, so an edit past the
    cap is still an edit and the next turn notices it even though it never
    rendered.
    """

    path: str = ""
    text: str = ""
    sha256: str = ""
    exists: bool = False

    @classmethod
    def from_state(cls, value: Any) -> FileEntry | None:
        data = as_dict(value)
        if not data:
            return None
        return cls(
            path=str(data.get("path") or ""),
            text=str(data.get("text") or ""),
            sha256=str(data.get("sha256") or ""),
            exists=bool(data.get("exists")),
        )

    def to_state(self) -> dict[str, Any]:
        return {
            "text": self.text,
            "sha256": self.sha256,
            "path": self.path,
            "exists": self.exists,
        }


@dataclass(frozen=True, slots=True)
class MemoRef:
    """The memo pointer an epoch froze before memos stopped being announced.

    Nothing freezes one now. An epoch that holds one keeps rendering it, so
    the block a thread's cache and reasoning rest on stays byte for byte as
    it was, and the next rebuild drops it like any source it no longer reads.
    """

    count: int | None = None
    display: str | None = None
    path: str = ""

    @classmethod
    def from_state(cls, value: Any) -> MemoRef | None:
        data = as_dict(value)
        if not data:
            return None
        count = data.get("count")
        display = data.get("display")
        return cls(
            count=count if isinstance(count, int) else None,
            display=str(display) if isinstance(display, str) and display else None,
            path=str(data.get("path") or ""),
        )

    def to_state(self) -> dict[str, Any]:
        return {"count": self.count, "display": self.display, "path": self.path}


@dataclass(frozen=True, slots=True)
class ObservationCursor:
    """What the detector saw last, and how far the block has drifted from it.

    Tracked apart from the frozen hashes so a source that changed once does not
    re-emit the same row every turn: the snapshot stays put because it is what
    the model has, while the cursor follows the world.
    """

    observed: dict[str, str] = field(default_factory=dict)
    drift_updates: int = 0
    # The profile behind ``observed["profile"]``. A turn whose profile reads
    # did not answer still knows its own keys (``turn_keys``), and a row
    # stating them has to restate everything else as last seen, since a later
    # profile row supersedes the earlier ones whole.
    profile: ProfileSnapshot | None = None


@dataclass(frozen=True, slots=True)
class BaselineEpoch:
    """One epoch of the per-thread baseline, as it sits in the checkpoint."""

    epoch: int = 0
    built_at: str = ""
    reason: str = ""
    workspace: Workspace = field(default_factory=Workspace)
    identity: Identity | None = None
    profile: ProfileSnapshot | None = None
    memo: MemoRef | None = None
    agent_md: FileEntry | None = None
    memory: dict[str, FileEntry] = field(default_factory=dict)
    # Harness-authored text the block states verbatim (the MCP roster, the
    # skills manifest), keyed by read kind. One mapping rather than a field per
    # kind, the way the memory tiers are one mapping: a third of them is then a
    # line at the source, not a migration of the record.
    blocks: dict[str, FileEntry] = field(default_factory=dict)
    compaction_seen: str | None = None
    incomplete: bool = False
    cursor: ObservationCursor = field(default_factory=ObservationCursor)
    # Whether the static system prompt says the file mount serves. The prompt
    # is the cached prefix, so the mount coming up or going down mid-epoch
    # would miss the whole prefix; the value holds until the next rebuild,
    # and the tools work either way. None for a build that states nothing
    # about the mount (no sandbox) or an epoch stored before the value was.
    files_mounted: bool | None = None
    # Whether the block states the chat-app settings folder, held the same
    # way, since the block is cached per thread. None for a build that says
    # nothing of it or an epoch stored before the value was.
    channels_enabled: bool | None = None
    # Whether the block names ``schedule_wakeup``. Held like the two above,
    # since the block is the prefix of every thinking block after it; a flip
    # is a rebuild where nothing binds the block, and is restated after the
    # next summary where something does. None for an epoch stored before the
    # value was.
    wakeups_enabled: bool | None = None
    # The turn configuration the blocks were frozen under (a bot's profile
    # and tool switches, ``release.configuration``): the capability blocks
    # list what it reaches, so a change rebuilds them as a flip above does.
    # None for an epoch stored before the value was, which was frozen
    # unscoped (``release.configuration_of``).
    configuration: str | None = None
    # False for the empty epoch of a thread's first turn, which is what tells
    # the first turn apart from an epoch that happens to carry no sources.
    stored: bool = False

    @classmethod
    def from_state(cls, value: Any) -> BaselineEpoch:
        """The epoch a checkpoint holds, with every missing key filled in."""
        data = as_dict(value)
        tiers = as_dict(data.get("memory"))
        memory: dict[str, FileEntry] = {}
        for tier in MEMORY_TIERS:
            entry = FileEntry.from_state(tiers.get(tier))
            if entry is not None:
                memory[tier] = entry
        blocks: dict[str, FileEntry] = {}
        for kind, stored in as_dict(data.get("blocks")).items():
            entry = FileEntry.from_state(stored)
            if entry is not None:
                blocks[str(kind)] = entry
        observed = {
            str(key): str(sha) for key, sha in as_dict(data.get("observed")).items()
        }
        seen = data.get("compaction_seen")
        mounted = data.get("files_mounted")
        channels = data.get("channels_enabled")
        wakeups = data.get("wakeups_enabled")
        configuration = data.get("configuration")
        return cls(
            epoch=int(data.get("epoch") or 0),
            built_at=str(data.get("built_at") or ""),
            reason=str(data.get("reason") or ""),
            workspace=Workspace.from_state(data.get("workspace")),
            identity=Identity.from_state(data.get("identity")),
            profile=ProfileSnapshot.from_state(data.get("profile")),
            memo=MemoRef.from_state(data.get("memo")),
            agent_md=FileEntry.from_state(data.get("agent_md")),
            memory=memory,
            blocks=blocks,
            compaction_seen=seen if isinstance(seen, str) else None,
            incomplete=bool(data.get("incomplete")),
            cursor=ObservationCursor(
                observed=observed,
                drift_updates=int(data.get("drift_updates") or 0),
                profile=ProfileSnapshot.from_state(data.get("profile_seen")),
            ),
            files_mounted=mounted if isinstance(mounted, bool) else None,
            channels_enabled=channels if isinstance(channels, bool) else None,
            wakeups_enabled=wakeups if isinstance(wakeups, bool) else None,
            configuration=configuration if isinstance(configuration, str) else None,
            stored=bool(data),
        )

    def to_state(self) -> dict[str, Any]:
        """The plain dict the checkpoint stores."""
        state: dict[str, Any] = {
            "epoch": self.epoch,
            "built_at": self.built_at,
            "reason": self.reason,
            "workspace": self.workspace.to_state(),
            "identity": (self.identity or Identity()).to_state(),
            "profile": self.profile.to_state() if self.profile is not None else {},
            "memory": {tier: entry.to_state() for tier, entry in self.memory.items()},
            "blocks": {kind: entry.to_state() for kind, entry in self.blocks.items()},
            "compaction_seen": self.compaction_seen,
            "observed": dict(self.cursor.observed),
            "drift_updates": self.cursor.drift_updates,
            "incomplete": self.incomplete,
        }
        if self.agent_md is not None:
            state["agent_md"] = self.agent_md.to_state()
        if self.memo is not None:
            state["memo"] = self.memo.to_state()
        if self.files_mounted is not None:
            state["files_mounted"] = self.files_mounted
        if self.channels_enabled is not None:
            state["channels_enabled"] = self.channels_enabled
        if self.wakeups_enabled is not None:
            state["wakeups_enabled"] = self.wakeups_enabled
        if self.configuration is not None:
            state["configuration"] = self.configuration
        if self.cursor.profile is not None and self.cursor.profile != self.profile:
            # Left out when it is the frozen copy, which the hash then names.
            state["profile_seen"] = self.cursor.profile.to_state()
        return state

    def source_entry(self, kind: str) -> FileEntry | None:
        """The frozen copy for one read source, or None when the epoch froze none."""
        if kind == "agent_md":
            return self.agent_md
        if kind.startswith("memory:"):
            return self.memory.get(kind.split(":", 1)[1])
        return self.blocks.get(kind)

    def source_kinds(self) -> set[str]:
        """Every read source this epoch froze a copy of."""
        kinds = {f"memory:{tier}" for tier in self.memory} | set(self.blocks)
        if self.agent_md is not None:
            kinds.add("agent_md")
        return kinds

    @property
    def has_files(self) -> bool:
        return self.agent_md is not None or bool(self.memory)


@dataclass(frozen=True, slots=True)
class Observations:
    """Everything one turn boundary saw, plus the settings it read under.

    Handed whole to :func:`advance_epoch` so that deciding between a rebuild and
    a set of rows is a pure function of the turn: nothing downstream of here
    reads a clock, a store or the sandbox.
    """

    now: datetime
    workspace: Workspace = field(default_factory=Workspace)
    identity: Identity = field(default_factory=Identity)
    profile: ProfileSnapshot = field(default_factory=ProfileSnapshot)
    reads: tuple[SourceRead, ...] = ()
    compaction: str | None = None
    rebuild_after_updates: int = 0
    # The kinds of the change rows the compaction cutoff left where the model
    # can still read them, one entry per row. A rebuild folds their content
    # into the blocks, but the rows keep claiming to supersede the block, so a
    # rebuild with any of them in view files one more row that hands authority
    # back. The kinds say which rows a partial rebuild must leave in force.
    retained_rows: tuple[str, ...] = ()
    # False when the platform read behind ``profile`` or ``workspace`` did not
    # answer this turn. A failed read is not a cleared profile or an unnamed
    # workspace, so the change detector skips the source and a rebuild keeps
    # the previous copy, the way ``_entry`` does for a file. The turn's own
    # keys in ``profile`` are the exception: the turn adds them rather than
    # the read, so they are measured either way.
    profile_available: bool = True
    workspace_available: bool = True
    # False for a build with no workspace to read at all (a subagent). Such a
    # build is not blind to the workspace, it has none, so a rebuild drops
    # any workspace an earlier epoch froze instead of carrying it forward.
    workspace_configured: bool = True
    # Whether the file mount serves as this turn's agent was built. None for
    # a build whose prompt says nothing about it.
    files_mounted: bool | None = None
    # Whether this turn's agent has the chat-app settings folder. None for a
    # build whose block says nothing about it.
    channels_enabled: bool | None = None
    # Whether this turn's agent has ``schedule_wakeup``. None for a build
    # whose block says nothing about it.
    wakeups_enabled: bool | None = None
    # The turn's configuration (``release.configuration``). None for a build
    # that does not say.
    configuration: str | None = None
    # Whether reasoning bound to its prefix (``thinking_binding``) is in what
    # the next call sends. It stays valid only while the system prompt in
    # front of it is sent as it was, so while any is in view the block is
    # never rebuilt: what a rebuild would have said goes into rows instead.
    thinking_bound: bool = False
    # What the newest summary leaves for the turns after it to read, carried
    # by the row filed once that summary is seen. None when it leaves nothing.
    compaction_note: str | None = None
    # Whether the call that answered from that summary was sent its note
    # already, so the rows after it restate without it.
    compaction_note_sent: bool = False
    # The role this turn's agent runs in, for the rows whose wording differs
    # by role.
    role: AgentRole = "analyst"


# ---------------------------------------------------------------------------
# Advancing the epoch
# ---------------------------------------------------------------------------


Plan = Literal["observe", "rebuild", "restate", "state_sources"]


def advance_epoch(
    epoch: BaselineEpoch,
    observations: Observations,
    render: Callable[[BaselineEpoch], dict[str, str]],
) -> tuple[BaselineEpoch | None, list[DurableUpdate]]:
    """The epoch this turn leaves behind, and the rows it owes the model.

    One decision for all of it (:func:`_plan`). Either the epoch is rebuilt,
    and no row is owed because the block itself now says what the sources
    hold, or the block stands and every source that moved since it was last
    observed files a row. Returns ``(None, [])`` when nothing moved, which is
    the common case and writes no state at all. ``render`` gives each section
    of an epoch's block, which is how a row states a section whole where the
    block stands with a rebuild due.
    """
    plan, reason = _plan(epoch, observations)
    if plan == "rebuild":
        return _rebuild(epoch, observations, reason)
    if plan == "restate":
        return restate(epoch, _freeze(epoch, observations, reason), observations, render)
    rows, cursor = _observe(epoch, observations)
    if plan == "state_sources":
        rebuilt = _freeze(epoch, observations, reason)
        stated, cursor = stated_sources(epoch, rebuilt, observations, cursor, render)
        if stated is not None:
            rows.append(stated)
    # An epoch stored before the cursor kept the profile has a hash that a row
    # since may have moved off the frozen copy. A read that answers says what
    # it names; kept, a later turn whose read does not answer can still
    # measure its own keys against it.
    backfilled = (
        epoch.profile is not None
        and _seen_profile(epoch) is None
        and cursor.profile is not None
    )
    adopted = {}
    for name in ("files_mounted", "channels_enabled", "wakeups_enabled"):
        value = getattr(observations, name)
        if getattr(epoch, name) is None and value is not None:
            adopted[name] = value
    if epoch.configuration is None and observations.configuration == release.UNSCOPED:
        # Only the value it was frozen under: another is a change, which
        # rebuilds the block or, while reasoning binds it, waits for one.
        adopted["configuration"] = observations.configuration
    if adopted:
        # An epoch stored before it froze a value takes this turn's, as its
        # rebuild would have: no row, since no prompt stated another.
        epoch = replace(epoch, **adopted)
        backfilled = True
    if not rows and not backfilled:
        return None, []
    return replace(epoch, cursor=cursor), rows


def rebuild_after_summary(
    epoch: BaselineEpoch, observations: Observations
) -> tuple[BaselineEpoch, list[DurableUpdate]] | None:
    """The epoch the call answering from a summary that kept no turn is sent,
    and the rows it owes, where a rebuild was due before the summary and the
    block stood only for the reasoning bound to it (``state_sources``): none
    is in view now. Rebuilt for the reason that was due, taking the summary in
    as ``compaction`` would. None where nothing but the summary moved, whose
    block the next boundary restates as before.

    The epoch's ``files_mounted`` stays, since it is what the static prompt
    this call is already sent says (``prompt_says_mounted``)."""
    before = replace(observations, compaction=epoch.compaction_seen)
    reason = _rebuild_reason(epoch, before)
    if reason is None:
        return None
    mounted = epoch.files_mounted if epoch.files_mounted is not None else observations.files_mounted
    return _rebuild(epoch, replace(observations, thinking_bound=False, files_mounted=mounted), reason)


def _plan(epoch: BaselineEpoch, obs: Observations) -> tuple[Plan, str | None]:
    """How this turn advances the epoch, and the rebuild reason behind it.

    ``observe`` files a row for each source that moved, and ``rebuild``
    freezes a new block. A block that bound reasoning was produced on stands
    even when a rebuild is due, since rebuilding it would invalidate all the
    reasoning after it, so what the rebuild would have said goes into rows
    instead: ``restate`` after a summary, and otherwise ``state_sources``,
    which observes as well.
    """
    reason = _rebuild_reason(epoch, obs)
    if reason is None:
        return "observe", None
    if not (epoch.stored and obs.thinking_bound):
        return "rebuild", reason
    if _summarized(epoch, obs):
        return "restate", reason
    return "state_sources", reason


def _rebuild(
    epoch: BaselineEpoch, obs: Observations, reason: str
) -> tuple[BaselineEpoch, list[DurableUpdate]]:
    """The rebuilt epoch, and the rows that hand authority back to its block."""
    rebuilt = _freeze(epoch, obs, reason)
    # A rebuild that carried a source's old copy forward has not folded
    # that source's rows in, so they stay the current word on it and the
    # retiring row names them as the exception; every other row is
    # retired now, whether or not the epoch is complete, since a source
    # that stays unavailable would otherwise keep a row about a folded
    # source in force for as long as the retries run. A file read that
    # failed is retried by the incomplete epoch; a platform read that did
    # not answer is measured again by the change detector next turn.
    carried = _carried_row_kinds(obs)
    folded = [kind for kind in obs.retained_rows if kind not in carried]
    rows: list[DurableUpdate] = []
    if folded:
        still = sorted({kind for kind in obs.retained_rows if kind in carried})
        rows.append(_rebuilt_row(obs.now, folded, still))
    if not obs.profile_available:
        # The rebuilt block states this turn's own keys, but a profile row
        # it leaves in force can still state the ones before them.
        profile_row, seen = _profile_step(rebuilt, obs)
        if profile_row is not None and seen is not None:
            rows.append(profile_row)
            rebuilt = replace(
                rebuilt,
                cursor=ObservationCursor(
                    observed={**rebuilt.cursor.observed, "profile": seen.sha()},
                    drift_updates=rebuilt.cursor.drift_updates + 1,
                    profile=seen,
                ),
            )
    if _summarized(epoch, obs) and obs.compaction_note:
        rows.insert(0, restated_row(obs, [], [], after_summary=True))
    return rebuilt, rows


def _summarized(epoch: BaselineEpoch, obs: Observations) -> bool:
    """Whether a summary the epoch has not taken in is in view."""
    return obs.compaction is not None and epoch.compaction_seen != obs.compaction


def compaction_fingerprint(event: Any) -> str | None:
    """A stable id for one compaction event.

    ``CompactionEvent`` carries no id of its own, so the fingerprint is the
    boundary it drew plus the summary it wrote: both change together on a new
    compaction and neither changes without one.
    """
    if not isinstance(event, dict):
        return None
    summary = event.get("summary_message")
    summary_id = getattr(summary, "id", None)
    if summary_id is None and isinstance(summary, dict):
        summary_id = summary.get("id")
    return f"{event.get('cutoff_index')}:{event.get('anchor_message_id')}:{summary_id}"


def _carried_row_kinds(obs: Observations) -> set[str]:
    """The row kinds whose source this turn's rebuild carries forward unread."""
    kinds = {read.update_kind for read in obs.reads if not read.available}
    if not obs.profile_available:
        kinds.add("profile_changed")
    if obs.workspace_configured and not obs.workspace_available:
        kinds.add("workspace_changed")
    return kinds


def _rebuilt_row(now: datetime, folded: list[str], still: list[str]) -> DurableUpdate:
    """The row that retires the change rows a rebuild folded in.

    Rows are never deleted (a compaction's stored cutoff is positional), and
    each one says to trust it over the frozen block. Once the block is rebuilt
    that is backwards, so the rebuild files the one row that can outrank them:
    it is later than all of them, and it says the blocks are current again.
    ``still`` names the rows the rebuild could not fold in, by the block each
    speaks for, so the model keeps trusting those over their block.
    """
    provenance: dict[str, Any] = {"source": "harness"}
    if still:
        provenance["still_in_force"] = sorted({row_block(kind) for kind in still})
        # The kinds behind the labels, for the next rebuild's retained-row
        # scan: a compaction can take the change rows this row keeps in force
        # while keeping this row, and the exception has to outlive them.
        provenance["carried"] = sorted(set(still))
    return DurableUpdate(
        kind="baseline_rebuilt",
        schema_version=UPDATE_SCHEMA_VERSION,
        text=f"{len(folded)} earlier change row(s) folded in.",
        provenance=provenance,
        created_at=now,
    )


def _rebuild_reason(epoch: BaselineEpoch, obs: Observations) -> str | None:
    if not epoch.stored:
        return "first_turn"
    if epoch.incomplete:
        return "incomplete"
    if any(read.available and epoch.source_entry(read.kind) is None for read in obs.reads):
        # A source this build reads that the stored epoch never froze: the
        # thread predates the source (a deploy added one), and without a
        # frozen copy there is neither a block nor a delta to file a row from.
        return "new_source"
    if epoch.source_kinds() - {read.kind for read in obs.reads}:
        # The inverse: the stored epoch froze a source this build does not
        # read (a deploy retired it, or a block an earlier build stated, such
        # as the scratchpad, this one does not). The block would keep rendering
        # it and the change detector would never look at it again.
        return "source_removed"
    if _summarized(epoch, obs):
        return "compaction"
    if (
        obs.rebuild_after_updates
        and epoch.cursor.drift_updates >= obs.rebuild_after_updates
    ):
        return "drift"
    if obs.configuration is not None and (
        release.configuration_of(epoch.configuration) != obs.configuration
    ):
        return "reconfigured"
    # TODO(2026-11-25): delete 30 days after this ships, once the threads written before it have aged out. None then means off.
    if None not in (epoch.wakeups_enabled, obs.wakeups_enabled) and (
        epoch.wakeups_enabled != obs.wakeups_enabled
    ):
        return "switches"
    return None


def _freeze(
    previous: BaselineEpoch, obs: Observations, reason: str
) -> BaselineEpoch:
    """The next epoch from this turn's reads, carrying failures forward."""
    incomplete = any(not read.available for read in obs.reads)

    # Every entry comes from this build's reads; a failed read carries the
    # previous copy forward through ``_entry``, a source with no read at all
    # is dropped, which is what a rebuild for ``source_removed`` is for.
    agent_md: FileEntry | None = None
    memory: dict[str, FileEntry] = {}
    blocks: dict[str, FileEntry] = {}
    for read in obs.reads:
        if read.kind == "agent_md":
            agent_md = _entry(read, previous.agent_md)
        elif read.kind.startswith("memory:"):
            tier = read.kind.split(":", 1)[1]
            entry = _entry(read, previous.memory.get(tier))
            if entry is not None:
                memory[tier] = entry
        else:
            # The file kinds are closed; every other source is harness-authored
            # text, frozen the same way and told apart only by the trust
            # preface, which the file kinds alone carry.
            entry = _entry(read, previous.blocks.get(read.kind))
            if entry is not None:
                blocks[read.kind] = entry

    workspace_carried = obs.workspace_configured and not obs.workspace_available
    if obs.workspace_available:
        workspace = obs.workspace
    elif workspace_carried:
        workspace = previous.workspace
    else:
        workspace = Workspace()
    profile = obs.profile
    identity = obs.identity
    profile_carried = not obs.profile_available and previous.profile is not None
    if profile_carried:
        profile = previous.profile.with_turn_keys_of(obs.profile)
        # The identity block is derived from the same read, so a read that
        # did not answer keeps both: the defaults it would render otherwise
        # are nobody's name, zone or market.
        identity = previous.identity or identity

    observed: dict[str, str] = {}
    if agent_md is not None:
        observed["agent_md"] = agent_md.sha256
    for tier, entry in memory.items():
        observed[f"memory:{tier}"] = entry.sha256
    for kind, entry in blocks.items():
        observed[kind] = entry.sha256
    observed["profile"] = profile.sha()

    # A carried source measures from the last value the model can still read:
    # the previous cursor when its row survived the cutoff, the frozen copy
    # otherwise. A value that returns to the block during the outage then
    # files the row that takes the surviving one back, and a value the cutoff
    # took with its row is stated again rather than counted as seen.
    retained = set(obs.retained_rows)
    for key, carried, kind in (
        ("profile", profile_carried, "profile_changed"),
        ("workspace", workspace_carried, "workspace_changed"),
    ):
        if carried and kind in retained and key in previous.cursor.observed:
            observed[key] = previous.cursor.observed[key]
    # The loop above may have kept the previous cursor's hash, and with it the
    # profile behind that hash.
    seen = profile if observed["profile"] == profile.sha() else _seen_profile(previous)

    return BaselineEpoch(
        epoch=previous.epoch + 1,
        built_at=obs.now.isoformat(),
        reason=reason,
        workspace=workspace,
        identity=identity,
        profile=profile,
        agent_md=agent_md,
        memory=memory,
        blocks=blocks,
        compaction_seen=obs.compaction,
        incomplete=incomplete,
        cursor=ObservationCursor(observed=observed, drift_updates=0, profile=seen),
        files_mounted=obs.files_mounted,
        channels_enabled=obs.channels_enabled,
        wakeups_enabled=obs.wakeups_enabled,
        configuration=obs.configuration,
        stored=True,
    )


def _observe(
    epoch: BaselineEpoch, obs: Observations
) -> tuple[list[DurableUpdate], ObservationCursor]:
    """Every row this turn owes, and where the cursor lands once they are written."""
    observed = dict(epoch.cursor.observed)
    rows: list[DurableUpdate] = []

    for read in obs.reads:
        row = _file_row(epoch, read, observed, obs.now)
        if row is not None:
            rows.append(row)

    if obs.workspace_available:
        workspace_row = _workspace_row(epoch, obs, observed.get("workspace"))
        if workspace_row is not None:
            rows.append(workspace_row)
        observed["workspace"] = obs.workspace.sha()

    profile_row, seen = _profile_step(epoch, obs)
    if profile_row is not None:
        rows.append(profile_row)
    if seen is not None:
        # Advanced whether or not a row was written: a change the rows cannot
        # describe still counts as seen, and a later return to the frozen
        # values has to read as a change from what was seen last.
        observed["profile"] = seen.sha()

    return rows, ObservationCursor(
        observed=observed,
        drift_updates=epoch.cursor.drift_updates + len(rows),
        profile=seen or epoch.cursor.profile,
    )


def _file_row(
    epoch: BaselineEpoch, read: SourceRead, observed: dict[str, str], now: datetime
) -> DurableUpdate | None:
    """One file source's row, and the cursor entry it advances in place."""
    if not read.available:
        return None
    entry = epoch.source_entry(read.kind)
    if entry is None:
        # The epoch never froze this source, so there is no baseline to measure
        # a delta from. Nothing the model can act on.
        return None
    current_sha = sha256_text(read.content)
    if observed.get(read.kind) == current_sha:
        return None
    observed[read.kind] = current_sha
    harness = harness_block_for(read.update_kind)
    if harness is not None and harness.value_intro:
        # A value block's row states the value outright, a return to the
        # frozen copy included.
        text = read.content
    elif entry.sha256 == current_sha:
        # Back to what the baseline block already says. Still a row: it
        # supersedes an earlier "changed" notice that is now wrong.
        text = f"{read.path} matches its frozen copy again."
    else:
        # Diffed as the model would see it, cut as the frozen copy was, so the
        # part the cut hides never arrives through a change row.
        current = read.content if read.cap is None else visible(read.cap, read.content)
        if current == entry.text:
            text = f"{read.path} changed past the part shown in its frozen copy; Read it for the rest."
        else:
            # A harness block has no file behind it for the model to open.
            text = render_diff(
                entry.text,
                current,
                read.path,
                readable=harness is None,
            )
    return DurableUpdate(
        kind=read.update_kind,
        schema_version=UPDATE_SCHEMA_VERSION,
        text=text,
        provenance=dict(read.provenance),
        created_at=now,
    )


def _workspace_row(
    epoch: BaselineEpoch, obs: Observations, last: str | None
) -> DurableUpdate | None:
    """A row when the name, description, computer or machine changed since last seen.

    The static prompt names <workspace> as the one authoritative place for the
    name, so a rename has to reach the model without the block, and the cache
    behind it, being rewritten.
    """
    frozen = epoch.workspace
    current_sha = obs.workspace.sha()
    if (last or frozen.sha()) == current_sha:
        return None
    if current_sha == frozen.sha():
        text = "The workspace is back to what <workspace> says."
    else:
        lines = workspace_diff_lines(frozen, obs.workspace)
        if obs.role != "chief_of_staff" and obs.workspace.computer and not frozen.computer:
            # A block frozen with one computer never said what a workspace on
            # another one means.
            lines.append(OTHER_COMPUTERS)
        if obs.workspace.memory and not frozen.memory:
            lines.append(GROWING_MEMORY)
        lines.extend(moved_lines(frozen, obs.workspace, obs.role))
        text = "\n".join(lines)
    return DurableUpdate(
        kind="workspace_changed",
        schema_version=UPDATE_SCHEMA_VERSION,
        text=text,
        provenance={"source": "platform", "tier": "workspace"},
        created_at=obs.now,
    )


def _seen_profile(epoch: BaselineEpoch) -> ProfileSnapshot | None:
    """The profile the cursor last measured, or None when the epoch cannot say.

    An epoch stored before the cursor kept it has the hash alone, which names
    the frozen copy only when no row has moved it since.
    """
    if epoch.cursor.profile is not None:
        return epoch.cursor.profile
    frozen = epoch.profile
    if (
        frozen is not None
        and epoch.cursor.observed.get("profile", frozen.sha()) == frozen.sha()
    ):
        return frozen
    return None


def _profile_step(
    epoch: BaselineEpoch, obs: Observations
) -> tuple[DurableUpdate | None, ProfileSnapshot | None]:
    """The profile row this turn owes, if any, and the profile the cursor moves to.

    A turn whose profile reads did not answer still has its own keys, which
    the turn adds from what it bound rather than from the read, so they are
    measured against the rest of the profile as last seen rather than skipped
    with it.
    """
    if obs.profile_available:
        current = obs.profile
    else:
        seen = _seen_profile(epoch)
        if seen is None:
            return None, None
        current = seen.with_turn_keys_of(obs.profile)
    return _profile_row(epoch, current, obs.now), current


def _profile_row(
    epoch: BaselineEpoch, current: ProfileSnapshot, now: datetime
) -> DurableUpdate | None:
    """A row when the profile or the data counts moved since they were last seen.

    The row lists each field as the frozen block has it and as it is now, so a
    preference the user changed mid-thread takes effect on the next turn without
    the block, and everything cached behind it, being rewritten.
    """
    frozen = epoch.profile
    if frozen is None:
        # An epoch from before profiles were frozen: nothing to measure against
        # until the next rebuild carries a snapshot.
        return None
    current_sha = current.sha()
    frozen_sha = frozen.sha()
    if (epoch.cursor.observed.get("profile") or frozen_sha) == current_sha:
        return None
    if current_sha == frozen_sha:
        # Back to what the block already says. Still a row: it supersedes an
        # earlier "changed" notice that is now wrong.
        seen = _seen_profile(epoch)
        lines = profile_return_lines(seen, frozen) if seen is not None else []
        text = "\n".join([*lines, "Every field is back to the value in <user_profile>."])
    else:
        text = "\n".join(profile_diff_lines(frozen, current))
    return DurableUpdate(
        kind="profile_changed",
        schema_version=UPDATE_SCHEMA_VERSION,
        text=text,
        provenance={"source": "platform", "tier": "profile"},
        created_at=now,
    )


def _entry(read: SourceRead, previous: FileEntry | None) -> FileEntry | None:
    """The frozen copy for one source.

    A failed read carries the previous epoch's entry forward rather than
    freezing an absence: the model keeps what it had instead of being told to
    recreate a file the sandbox merely failed to hand over.
    """
    if not read.available:
        return previous
    raw = read.content
    return FileEntry(
        path=read.path,
        text=raw if read.cap is None else visible(read.cap, raw),
        sha256=sha256_text(raw),
        exists=read.text is not None,
    )
