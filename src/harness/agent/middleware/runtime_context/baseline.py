"""The per-thread baseline: one frozen context block, re-rendered byte-identically.

Everything here used to be read on every model call by three separate
middlewares, each appending its own system block. Between the static prefix and
the conversation, that meant every agent.md write re-wrote the entire message
history at the write rate instead of the read rate.

The baseline instead reads once per turn in ``before_agent``, freezes the result
into checkpoint state, and re-renders from that state on every call. What the
model sees is stable for an epoch, so a cache breakpoint can sit on it. What
changed underneath reaches the model as a durable row written into history
(see ``epoch.py`` and ``durable.py``), not as an edit to a block it already has.

An epoch survives until compaction, because compaction is the one event that can
remove the block from the model's retained history: "the file did not change" is
not enough after a summarization dropped the injection it is measured against.
Where reasoning bound to the prefix is in view (see ``thinking_binding``) the
block outlives that too, since that reasoning was produced on it: nothing
rebuilds it, and after a summary one row restates every section that moved
instead.

The split of work is the point. This module does the IO and the rendering; the
record itself, and the decision between rebuilding it and filing rows against
it, are pure and live in ``epoch.py``.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from html import escape
from typing import Any

from langchain.agents.middleware.types import (
    AgentMiddleware,
    ExtendedModelResponse,
    ModelRequest,
    ModelResponse,
)
from langchain_core.messages import SystemMessage
from langgraph.types import Command

from harness.agent.middleware.utils import append_to_system_message, run_ids
from harness.agent.middleware.provider_cache import (
    breakpoint_marker,
    tag_last_text_block,
)
from harness.agent.middleware.runtime_context.changes import SourceRead, diff_shows_all
from harness.agent.middleware.runtime_context.clock import calendar_default
from harness.agent.middleware.runtime_context.durable import (
    build_update_message,
    messages_in_view,
    rows_in_view,
)
from harness.agent.middleware.thinking_binding import holds_bound_thinking
from harness.agent.middleware.runtime_context.epoch import (
    MEMORY_TIERS,
    GROWING_MEMORY,
    OTHER_COMPUTERS,
    BaselineEpoch,
    Identity,
    Observations,
    Workspace,
    advance_epoch,
    compaction_fingerprint,
    machine_lines,
    rebuild_after_summary,
)
from harness.agent.middleware.runtime_context.harness_blocks import (
    HARNESS_BLOCKS,
    MCP_SERVERS_BLOCK,
    SKILLS_BLOCK,
    harness_update_kind,
)
from harness.agent.middleware.runtime_context.profile import (
    ProfileSnapshot,
    ProfileSwitches,
    profile_read_answered,
    render_user_profile,
)
from harness.agent.middleware.runtime_context.restate import (
    SECTION_FILES,
    SECTION_IDENTITY,
    SECTION_MEMO,
    SECTION_PROFILE,
    SECTION_WORKSPACE,
    note_sent,
)
from harness.agent.middleware.runtime_context.state import (
    STATE_BASELINE,
    rebuilt_summary,
    state_get,
)
from harness.agent.bot_memory import OPEN_WORK_TIER
from harness.agent.middleware.runtime_context.templates import render_template
from harness.agent.middleware.runtime_context.turn import (
    NON_CHANGE_ROW_KINDS,
    NOTICE_ROW_KINDS,
)
from harness.agent.prompts import release
from harness.agent.roles import AgentRole
from harness.agent.tools.context_file_policy import AGENT_MD, MEMORY_INDEX, OPEN_WORK, visible
from harness.core.paths import MEMORY_INDEX_FILENAME, lexical_path

logger = logging.getLogger(__name__)

# agent.md's identity in a row's provenance, and the path an epoch frozen
# before the block printed the real one still renders. What the model reads is
# the absolute path the read resolved, as the file tools print it.
AGENT_MD_PATH = "/agent.md"

# The sections rendered from a file read, keyed by its read kind: agent.md's,
# and one per memory tier, ``memory:<tier>``.
SECTION_AGENT_MD = "agent_md"
SECTION_MEMORY_PREFIX = "memory:"



def _retained_change_rows(state: Any) -> tuple[str, ...]:
    """The kinds of the change rows the model can still read.

    A rebuilt row that kept earlier rows in force stands in for them: once a
    compaction has taken those rows and kept it, it is the only word left that
    their source was carried unread, and the next rebuild has to keep carrying
    it or fold it.
    """
    kinds: list[str] = []
    for update in rows_in_view(state):
        if update.kind in NON_CHANGE_ROW_KINDS or update.kind in NOTICE_ROW_KINDS:
            continue
        kinds.append(update.kind)
        if update.kind == "baseline_rebuilt":
            kinds.extend(
                kind
                for kind in update.provenance.get("carried", ())
                if isinstance(kind, str) and kind not in kinds
            )
    return tuple(kinds)


# A store or sandbox read at the turn boundary must not stall the turn.
_READ_TIMEOUT_S = 2.0

# A long-running thread that never compacts would otherwise accumulate durable
# rows forever, each one measured from a baseline that drifted further from the
# truth. Folding the drift back into the block after this many rows keeps the
# diff honest and the history short. A judgement call, not a measured constant.
DEFAULT_REBUILD_AFTER_UPDATES = 20

# Epochs whose rendered block is kept: one for the main agent, one per run in
# flight for a subagent's definition.
_BLOCK_CACHE_SIZE = 8

NamespaceFactory = Callable[[], tuple[str, ...]]

#: Reads the current text of one harness-authored block from the turn's agent
#: state. ``None`` means the source has not answered yet, which freezes nothing
#: and marks the epoch incomplete; a string, empty included, is the text.
BlockReader = Callable[[Any], str | None]

# The harness-authored blocks, in the order they render (see harness_blocks.py).
BLOCK_KINDS: tuple[str, ...] = tuple(HARNESS_BLOCKS)


# ---------------------------------------------------------------------------
# Where the baseline reads from
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class MemoryTierSource:
    """One memory tier: where it lives in the store, and how the model sees it."""

    namespace_factory: NamespaceFactory
    display_path: str
    #: The file read, when it is not the sources' ``index_key``.
    key: str | None = None
    #: Told the file's text when the turn's own context shows all of it.
    shown: Callable[[str], None] | None = None


@dataclass(frozen=True, slots=True)
class BaselineSources:
    """The store-backed tiers the baseline reads at the turn boundary.

    One value rather than a spray of constructor keywords, because every field
    comes from the same gate resolution and the same namespace closures at agent
    build, so they are decided together and are only ever passed together.
    """

    store: Any | None = None
    store_cache: Any | None = None
    memory: dict[str, MemoryTierSource] = field(default_factory=dict)
    index_key: str = MEMORY_INDEX_FILENAME
    #: Whether the block shows the workspace folder's agent.md. A bot that
    #: works in Home is not shown the Chief of Staff's.
    agent_md: bool = True


class BaselineContextMiddleware(AgentMiddleware):
    """Freezes the per-thread baseline in ``before_agent``, renders it per call.

    Args:
        session: Workspace session, the agent.md read path. None disables the
            agent.md tier entirely.
        workspace: The workspace as its row had it at agent build, or None
            when that read did not answer.
        sources: Store-backed memory tiers to read. None reads none.
        blocks: Harness-authored text this build states, keyed by read kind
            (see :data:`BlockReader`). A kind with no reader is a block this
            build does not have, which renders nothing and files no row.
        user_profile: Identity plus the steering it carries (locale language
            rule, agent preferences, output routing).
        user_data_counts: The installed parts' counts about the user, snapshot
            at agent build. Counts drift within a turn, so the snapshot is what
            renders rather than a live read.
        sandbox_enabled: Whether the agent can open files. False for a
            subagent without file tools: its memory index renders read-only,
            since the detail files it points to cannot be opened.
        preferred_market: Market the identity block reports, from
            ``resolve_preferred_market``.
        timezone: The turn's zone, which the identity block states ahead of
            the profile's own, so it agrees with the stamp.
        guidance: Resolved prompt guidance level; None resolves it lazily.
        model_name: Model the turn resolved to, used only for guidance.
        rebuild_after_updates: Durable rows since the last epoch that force a
            rebuild. Zero disables the safety valve.
        read_timeout_s: Ceiling on any one turn-boundary read.
        files_mounted: Whether the file mount served as the agent was built,
            which a rebuild freezes for the static prompt to state. None for
            a build whose prompt says nothing about the mount.
        role: The role the agent runs in, for the wording of the blocks that
            differ by role. Fixed per build, so the block stays deterministic.
        switches: What the build has that the profile block points to. A
            rebuild freezes ``channels`` (the chat-app settings folder) for
            the block to state. ``wakeups`` (``schedule_wakeup``, which the
            Automations paragraph names) is read from the build rather than
            frozen: it changes only when the user flips the setting, and a
            block that kept naming a tool the turn no longer has would
            contradict the row that says it is gone.
        subagent: A subagent's baseline. It has no workspace block and a
            profile without the main agent's filesystem steering, reads memory
            without being told to write it, and its scratchpad has no notes.
            One instance serves every run of its definition in a parent turn,
            each with its own epoch in that run's checkpoint.
        shared: A shared workspace's baseline, built with no profile and no
            zone: its identity block states nothing of one person and says
            instead that each member message names its writer. Fixed for the
            workspace's life, as its owner is, so the block holds still
            within an epoch.
    """

    def __init__(
        self,
        *,
        session: Any | None = None,
        workspace: Workspace | None = None,
        sources: BaselineSources | None = None,
        blocks: dict[str, BlockReader] | None = None,
        user_profile: dict[str, Any] | None = None,
        user_data_counts: dict[str, Any] | None = None,
        sandbox_enabled: bool = True,
        preferred_market: str | None = None,
        timezone: str | None = None,
        guidance: str | None = None,
        model_name: str | None = None,
        rebuild_after_updates: int = DEFAULT_REBUILD_AFTER_UPDATES,
        read_timeout_s: float = _READ_TIMEOUT_S,
        files_mounted: bool | None = None,
        role: AgentRole = "analyst",
        switches: ProfileSwitches = ProfileSwitches(),
        subagent: bool = False,
        shared: bool = False,
    ) -> None:
        super().__init__()
        self._subagent = subagent
        self._shared = shared
        self._session = session
        self._role = role
        self._files_mounted = files_mounted
        self._switches = switches
        # None is a read that did not answer; an empty name is a workspace
        # with no name. Only the first is kept out of change detection.
        self._workspace_available = workspace is not None
        self._workspace = workspace or Workspace()
        resolved = sources or BaselineSources()
        self._store = resolved.store
        self._store_cache = resolved.store_cache
        self._index_key = resolved.index_key
        self._shows_agent_md = resolved.agent_md
        # A tier without a store can only ever read as "unavailable", which
        # would mark every epoch incomplete and rebuild the block on every
        # turn. A factory with no store is a wiring bug; drop the tier instead.
        self._memory: dict[str, MemoryTierSource] = (
            {
                tier: resolved.memory[tier]
                for tier in MEMORY_TIERS
                if tier in resolved.memory
            }
            if resolved.store is not None
            else {}
        )
        self._blocks: dict[str, BlockReader] = {
            kind: reader
            for kind, reader in (blocks or {}).items()
            if kind in HARNESS_BLOCKS
        }
        # Both platform reads answer with a dict or None, and None is either
        # a failure or no user at all; neither is a profile the user cleared.
        self._profile_available = (
            profile_read_answered(user_profile) and user_data_counts is not None
        )
        self._user_profile = user_profile or {}
        self._user_data_counts = user_data_counts
        self._sandbox_enabled = sandbox_enabled
        self._preferred_market = preferred_market
        self._timezone = timezone
        self._guidance_value = guidance
        # Set once the turn-boundary read has run on this instance; see
        # ``abefore_model``.
        self._opened = False
        self._model_name = model_name
        self._rebuild_after_updates = max(0, rebuild_after_updates)
        self._read_timeout_s = read_timeout_s
        # Each block's rendered sections, memoized per epoch. The memo is what makes
        # byte-identity a property of the code rather than of the templates
        # happening to be deterministic. More than one entry because a
        # subagent's instance renders for every run of its definition at once,
        # and the scratchpad is in the key because it is what tells two runs'
        # blocks apart.
        self._block_cache: dict[tuple[Any, ...], dict[str, str]] = {}

    # -- rendering inputs ---------------------------------------------------

    def _guidance(self) -> str:
        if self._guidance_value is None:
            from harness.agent.prompts import resolve_prompt_guidance

            self._guidance_value = resolve_prompt_guidance(self._model_name)
        return self._guidance_value

    def _identity(self) -> Identity:
        profile = self._user_profile
        return Identity(
            name=profile.get("name") or "User",
            timezone=self._timezone or profile.get("timezone") or "UTC",
            locale=profile.get("locale") or "en-US",
            preferred_market=self._preferred_market or calendar_default(),
        )

    def _profile_snapshot(self) -> ProfileSnapshot:
        """The profile as this turn sees it, in the shape the epoch freezes.

        Frozen into the epoch rather than re-read per turn, so the block stays
        byte-identical for the epoch; a change underneath it arrives as a
        `profile_changed` row instead.
        """
        return ProfileSnapshot(
            user_profile=dict(self._user_profile),
            user_data_counts=dict(self._user_data_counts or {}),
            preferred_market=self._preferred_market or calendar_default(),
        )

    # -- turn-boundary read -------------------------------------------------

    async def abefore_agent(
        self, state: Any, runtime: Any = None
    ) -> dict[str, Any] | None:
        """Freeze or refresh the baseline, and record what moved underneath it.

        Runs once per turn. Either it rebuilds the epoch (first turn, a new
        compaction event, or accumulated drift) or it leaves the frozen block
        alone and writes a durable row into history for every source that moved.

        The rows land after the turn's own user message, which is already in
        state by the time this hook runs. That ordering is what every carrier
        shape needs, so it is a property of the hook rather than of the carrier.
        """
        self._opened = True
        try:
            epoch = BaselineEpoch.from_state(state_get(state, STATE_BASELINE))
            obs = await self.read_observations(state)
            advanced, rows = advance_epoch(epoch, obs, self._render_sections)
            self._say_what_was_shown(advanced or epoch, obs)
            if advanced is None:
                return None
            if advanced.epoch != epoch.epoch:
                thread_id, agent = run_ids()
                logger.info(
                    "[Baseline] rebuilt reason=%s epoch=%d thread_id=%s agent=%s",
                    advanced.reason, advanced.epoch, thread_id, agent,
                )
            written: dict[str, Any] = {STATE_BASELINE: advanced.to_state()}
            if rows:
                written["messages"] = [build_update_message(row) for row in rows]
            return written
        except Exception:  # noqa: BLE001 - context is never worth failing a turn for
            logger.warning("[Baseline] turn-boundary read failed", exc_info=True)
            return None

    def _say_what_was_shown(self, epoch: BaselineEpoch, obs: Observations) -> None:
        """Tell each tier that asks (``MemoryTierSource.shown``) of a file the
        block and its row show whole. A subagent's context is not the turn's."""
        if self._subagent:
            return
        reads = {read.kind: read for read in obs.reads if read.available}
        for tier, source in self._memory.items():
            read, entry = reads.get(f"memory:{tier}"), epoch.source_entry(f"memory:{tier}")
            if source.shown is None or read is None or entry is None:
                continue
            whole = read.cap is None or visible(read.cap, read.content) == read.content
            if whole and diff_shows_all(entry.text, read.content, read.path):
                source.shown(read.content)

    def before_agent(self, state: Any, runtime: Any = None) -> dict[str, Any] | None:
        # Sync fallback: the async agent won't call this but the protocol requires it.
        return None

    async def abefore_model(
        self, state: Any, runtime: Any = None
    ) -> dict[str, Any] | None:
        # A turn that resumes an interrupt re-enters the graph at the
        # interrupted node, never at the entry node, so ``abefore_agent`` does
        # not run for it. A main agent's instance is built per request, so a
        # first model call on one that never opened a turn is that resume: the
        # boundary read runs here instead, after the tool result the resume
        # produced. A subagent's instance serves every run of its definition in
        # the parent's turn, and each of those runs enters through
        # ``abefore_agent``. A summary written mid-turn is read here too, on
        # the call after it, so the row it owes follows the first user-side
        # message after the turns the summary kept rather than waiting a turn.
        if self._opened and not _unseen_compaction(state):
            return None
        return await self.abefore_agent(state, runtime)

    def before_model(self, state: Any, runtime: Any = None) -> dict[str, Any] | None:
        # Sync fallback: the async agent won't call this but the protocol requires it.
        return None

    async def read_observations(
        self, state: Any, *, sending: Sequence[Any] = ()
    ) -> Observations:
        """Everything one turn boundary reads, in one pass.

        The profile and the compaction fingerprint are already in hand.
        ``sending`` is what the call is sent beside the state's history,
        where a summary's note may already ride (``note_sent``).
        """
        reads = await self._read_sources(state)
        event = state_get(state, "_summarization_event")
        summary = event.get("summary_message") if isinstance(event, dict) else None
        summary_id = getattr(summary, "id", None)
        sent = note_sent(messages_in_view(state), summary_id) or note_sent(sending, summary_id)
        return Observations(
            now=datetime.now(tz=UTC),
            workspace=self._workspace,
            identity=self._identity(),
            profile=self._profile_snapshot(),
            reads=tuple(reads),
            compaction=compaction_fingerprint(event),
            rebuild_after_updates=self._rebuild_after_updates,
            retained_rows=_retained_change_rows(state),
            profile_available=self._profile_available,
            workspace_available=self._workspace_available,
            workspace_configured=not self._subagent,
            files_mounted=self._files_mounted,
            channels_enabled=self._switches.channels,
            wakeups_enabled=self._switches.wakeups,
            configuration=release.configuration(),
            thinking_bound=holds_bound_thinking(messages_in_view(state)),
            compaction_note=None if sent else _compaction_note(event),
            compaction_note_sent=sent,
            role=self._role,
        )

    async def _read_sources(self, state: Any) -> list[SourceRead]:
        """Every source this turn boundary reads: the files concurrently, then the blocks.

        The block readers are in-memory by construction (what the harness
        already resolved for this turn), so they are called after the awaits
        rather than given a task each.
        """
        jobs: list[Awaitable[SourceRead]] = []
        if self._session is not None and self._shows_agent_md:
            jobs.append(self._read_agent_md())
        for tier in MEMORY_TIERS:
            if tier in self._memory:
                jobs.append(self._read_memory(tier))
        reads = list(await asyncio.gather(*jobs)) if jobs else []
        reads.extend(
            self._read_block(kind, state)
            for kind in BLOCK_KINDS
            if kind in self._blocks
        )
        return reads

    def _read_block(self, kind: str, state: Any) -> SourceRead:
        """One harness-authored block as this turn sees it."""
        read = SourceRead(
            kind=kind,
            update_kind=harness_update_kind(kind),
            path=HARNESS_BLOCKS[kind].label,
            available=False,
            provenance={"source": "harness"},
        )
        try:
            text = self._blocks[kind](state)
        except Exception:  # noqa: BLE001 - a source that threw is not an empty one
            logger.warning("[Baseline] %s read failed", kind, exc_info=True)
            return read
        if text is None:
            return read
        read.available = True
        read.text = text
        return read

    async def _read_agent_md(self) -> SourceRead:
        """agent.md straight from the sandbox, never from a per-process cache.

        The file has writers on other workers (the workspace-files API, a
        subagent, another turn of the same thread), and a cache in this
        process cannot see any of them. One uncached read per turn is what
        makes the content hash a cross-worker truth.
        """
        provenance: dict[str, Any] = {"source": "sandbox", "path": AGENT_MD_PATH}
        # Taken, not read: the stamp describes one write, and this read is the
        # first to observe it. Left in place it would label every later change,
        # including one made from another worker, with a writer it never had.
        take_writer = getattr(self._session, "take_agent_md_writer", None)
        writer = take_writer() if callable(take_writer) else None
        if isinstance(writer, dict) and writer:
            provenance = {**provenance, **writer}
        path = AGENT_MD_PATH
        try:
            location = _sandbox_location(self._session, "agent.md")
            if location is not None:
                path = lexical_path(location)
            content = await asyncio.wait_for(
                _read_sandbox_text(self._session, location),
                timeout=self._read_timeout_s,
            )
        except Exception:  # noqa: BLE001 - a failed read is not an empty file
            logger.warning("[Baseline] agent.md read failed", exc_info=True)
            return SourceRead(
                kind="agent_md",
                update_kind="agent_md_changed",
                path=path,
                available=False,
                provenance=provenance,
                cap=AGENT_MD,
            )
        return SourceRead(
            kind="agent_md",
            update_kind="agent_md_changed",
            path=path,
            text=content,
            provenance=provenance,
            cap=AGENT_MD,
        )

    async def _read_memory(self, tier: str) -> SourceRead:
        source = self._memory[tier]
        return await self._read_stored(
            source,
            SourceRead(
                kind=f"memory:{tier}",
                update_kind=f"memory_changed:{tier}",
                path=source.display_path,
                available=False,
                provenance={"source": "store", "tier": tier},
                cap=OPEN_WORK if tier == OPEN_WORK_TIER else MEMORY_INDEX,
            ),
        )

    async def _read_stored(self, source: MemoryTierSource, read: SourceRead) -> SourceRead:
        """``read`` answered from the store file ``source`` names."""
        key = source.key or self._index_key
        try:
            namespace = source.namespace_factory()
        except Exception:  # noqa: BLE001
            logger.warning("[Baseline] memory namespace resolution failed", exc_info=True)
            return read
        getter = (
            (lambda: self._store_cache.aget(self._store, namespace, key))
            if self._store_cache is not None
            else (lambda: self._store.aget(namespace, key))
        )
        try:
            item = await asyncio.wait_for(getter(), timeout=self._read_timeout_s)
        except Exception:  # noqa: BLE001 - a failed read is not an empty tier
            logger.warning("[Baseline] %s read failed", key, exc_info=True)
            return read
        read.available = True
        if item is None:
            return read
        value = getattr(item, "value", None)
        read.text = _content_from_value(value)
        # The store value has no writer field, so the closest thing to a writer
        # is when it was last written. See the module note in changes.py.
        if isinstance(value, dict) and isinstance(value.get("modified_at"), str):
            read.provenance["modified_at"] = value["modified_at"]
        return read

    # -- rendering ----------------------------------------------------------

    def _render_block(self, epoch: BaselineEpoch) -> str:
        """The whole baseline block, in its fixed order.

        Reads the frozen epoch and nothing else, which is what makes the block
        byte-identical for the life of that epoch.
        """
        return block_of(self._render_sections(epoch))

    def _render_sections(self, epoch: BaselineEpoch) -> dict[str, str]:
        """Each section of the block, in its fixed order, keyed by what it states.

        A source's section is keyed by its read kind, the rest by the
        ``SECTION_*`` names, so a row can state one section whole. An empty
        section is left out. The file blocks carry their own one-paragraph
        trust preface, rendered here rather than in the system prefix so the
        rule sits next to the text it governs; it is emitted only when there
        is a file block for it to govern, and the harness blocks go above it
        so nothing stands between the preface and the files it names.
        """
        guidance = self._guidance()
        parts: dict[str, str] = {}

        parts[SECTION_WORKSPACE] = _workspace_block(epoch.workspace, self._role)
        parts[SECTION_PROFILE] = self._user_profile_block(
            epoch.profile, epoch.channels_enabled, epoch.wakeups_enabled
        )

        identity = epoch.identity or self._identity()
        parts[SECTION_IDENTITY] = render_template(
            "envelope/baseline_identity.md.j2",
            guidance=guidance,
            shared=self._shared,
            **identity.to_state(),
        )

        for kind in BLOCK_KINDS:
            entry = epoch.blocks.get(kind)
            if entry is None:
                continue
            parts[kind] = render_template(
                HARNESS_BLOCKS[kind].template,
                content=entry.text,
                guidance=guidance,
                subagent=self._subagent,
            )

        if epoch.has_files:
            parts[SECTION_FILES] = render_template(
                "envelope/baseline_files.md.j2",
                guidance=guidance,
                open_work=OPEN_WORK_TIER in epoch.memory,
            )

        if epoch.agent_md is not None:
            parts[SECTION_AGENT_MD] = render_template(
                "envelope/baseline_agentmd.md.j2",
                path=epoch.agent_md.path or AGENT_MD_PATH,
                content=epoch.agent_md.text,
                guidance=guidance,
                role=self._role,
            )

        for tier in MEMORY_TIERS:
            entry = epoch.memory.get(tier)
            if entry is None:
                continue
            parts[f"{SECTION_MEMORY_PREFIX}{tier}"] = render_template(
                "envelope/baseline_open_work.md.j2"
                if tier == OPEN_WORK_TIER
                else "envelope/baseline_memory.md.j2",
                path=entry.path or tier,
                content=entry.text,
                readonly=not self._sandbox_enabled,
                subagent=self._subagent,
                guidance=guidance,
            )

        # Only an epoch frozen before memos stopped being announced holds one.
        if epoch.memo is not None and epoch.memo.display:
            parts[SECTION_MEMO] = (
                f'<memo-index count="{epoch.memo.display}" path="{epoch.memo.path}"/>'
            )

        return {key: part for key, part in parts.items() if part}

    def _user_profile_block(
        self,
        frozen: ProfileSnapshot | None,
        channels: bool | None = None,
        wakeups: bool | None = None,
    ) -> str:
        """The ``<user_profile>`` component: identity plus the steering it carries.

        Rendered from the epoch's frozen snapshot so the block never moves
        inside an epoch for what the profile says. A preference or count that
        changes mid-thread reaches the model as a `profile_changed` row on the
        next turn. An epoch frozen before profiles were captured falls back to
        this turn's snapshot, and one that froze no ``channels`` or
        ``wakeups`` to this build's.
        """
        if self._shared:
            # Built with no profile; a thread that froze its first sender's
            # before shared baselines left it out carries that one forward
            # (``profile_available`` is false here), and it is not the
            # thread's either.
            return ""
        snapshot = frozen if frozen is not None else self._profile_snapshot()
        if channels is None:
            channels = self._switches.channels
        if wakeups is None:
            wakeups = self._switches.wakeups
        if not snapshot.user_profile and not snapshot.user_data_counts:
            return ""
        # A subagent's profile leaves out what only the main agent acts on:
        # the profile files, the delivery format and where settings live.
        # The role words the research-depth guidance around the Chief of
        # Staff's hand-offs.
        try:
            content = render_user_profile(
                snapshot.user_profile,
                snapshot.user_data_counts or None,
                main_agent_steering=not self._subagent,
                switches=replace(self._switches, channels=channels, wakeups=wakeups),
                role=self._role,
            )
        except Exception:  # noqa: BLE001 - one component is not the whole block
            logger.warning("[Baseline] user_profile render failed", exc_info=True)
            return ""
        return f"<user_profile>\n{content}\n</user_profile>"

    # -- middleware hooks ---------------------------------------------------

    def wrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], ModelResponse],
    ) -> ModelResponse:
        # Sync fallback: the async agent won't call this but the protocol requires it.
        return handler(request)

    async def awrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ModelResponse | ExtendedModelResponse:
        """Append the frozen baseline as one system block and pin breakpoint 3.

        No IO here by construction: everything this renders was read at the turn
        boundary or captured at agent build. A read on this path is what made
        the old middlewares re-write the whole history at the write rate. The
        one exception is the call answering from a rebuild whose block waited
        on bound reasoning, which reads the sources once to rebuild it
        (``_rebuilt_after_summary``): that call writes the cache whole anyway.
        """
        rebuilt = await self._rebuilt_after_summary(request)
        if rebuilt is not None:
            epoch_state, rows = rebuilt
            request = request.override(
                state={**request.state, STATE_BASELINE: epoch_state},
                messages=[*request.messages, *rows],
            )
        block = self.sent_block(getattr(request, "state", None))
        if not block:
            response = await handler(request)
        else:
            system_message = append_to_system_message(request.system_message, block)
            marker = breakpoint_marker(getattr(request, "model", None))
            if marker is not None:
                tagged = tag_last_text_block(system_message.content, *marker)
                if tagged is not None:
                    system_message = SystemMessage(content=tagged)
            response = await handler(request.override(system_message=system_message))
        if rebuilt is None:
            return response
        if rows:
            # Into history ahead of the answer produced behind them, as the
            # summary's own rows go.
            response = replace(response, result=[*rows, *response.result])
        return ExtendedModelResponse(
            model_response=response, command=Command(update={STATE_BASELINE: epoch_state})
        )

    async def _rebuilt_after_summary(
        self, request: ModelRequest
    ) -> tuple[dict[str, Any], list[Any]] | None:
        """The epoch a call answering from a rebuild (``answering_from_rebuild``)
        is sent and records, and the rows it sends and keeps, where the block
        waited on a rebuild (``rebuild_after_summary``): reasoning bound to it
        was in view at the boundary, and none is now. Without it the pin the
        call writes would hold the new prompt with the old block, a changed
        configuration's capability blocks among it, for as long as reasoning
        keeps binding that block. The reads run again, on this one call."""
        update = rebuilt_summary()
        if update is None or holds_bound_thinking(request.messages):
            return None
        try:
            state = {**request.state, **update}
            epoch = BaselineEpoch.from_state(state_get(state, STATE_BASELINE))
            # The call already carries the summary's note where compaction
            # wrote one, ahead of the history the state holds.
            observations = await self.read_observations(state, sending=request.messages)
            rebuilt = rebuild_after_summary(epoch, observations)
            if rebuilt is None:
                return None
            advanced, rows = rebuilt
            thread_id, agent = run_ids()
            logger.info(
                "[Baseline] rebuilt reason=%s epoch=%d after=summary thread_id=%s agent=%s",
                advanced.reason, advanced.epoch, thread_id, agent,
            )
            return advanced.to_state(), [build_update_message(row) for row in rows]
        except Exception:  # noqa: BLE001 - context is never worth failing a turn for
            logger.warning("[Baseline] rebuild after summary failed", exc_info=True)
            return None

    def sent_block(self, state: Any) -> str:
        """The block a call is sent for the epoch frozen in ``state``, or ""
        when it fails to render, so the call goes without it: context is never
        worth failing a turn for."""
        return block_of(self.sent_sections(state))

    def sent_sections(self, state: Any) -> dict[str, str]:
        """The sections of the block a call is sent, keyed as
        ``_render_sections`` keys them, for a reader that sizes each; empty
        where ``sent_block`` is."""
        try:
            return self.frozen_sections(state)[1]
        except Exception:  # noqa: BLE001
            logger.warning("[Baseline] render failed; sending the call without it", exc_info=True)
            return {}

    def frozen_sections(self, state: Any) -> tuple[str, dict[str, str]]:
        """The epoch key and its sections. Claude Code counts the sections
        even when its session already holds the block."""
        epoch = BaselineEpoch.from_state(state_get(state, STATE_BASELINE))
        return f"{epoch.epoch}:{epoch.built_at}", self._cached_sections(epoch)

    def _cached_sections(self, epoch: BaselineEpoch) -> dict[str, str]:
        scratchpad = epoch.blocks.get("scratchpad")
        key = (epoch.epoch, epoch.built_at, scratchpad.text if scratchpad else None)
        sections = self._block_cache.get(key)
        if sections is None:
            sections = self._render_sections(epoch)
            if len(self._block_cache) >= _BLOCK_CACHE_SIZE:
                self._block_cache.pop(next(iter(self._block_cache)))
            self._block_cache[key] = sections
        return sections


# ---------------------------------------------------------------------------
# Reading and rendering helpers (kept out of the class: pure over their inputs)
# ---------------------------------------------------------------------------


def block_of(sections: Mapping[str, str]) -> str:
    """The one block ``sections`` are sent as."""
    return "\n\n".join(sections.values())


#: The part of the context panel a section counts under, by its key; any other
#: section is the environment the agent runs in.
_SECTION_PARTS = {
    MCP_SERVERS_BLOCK: "mcp",
    SKILLS_BLOCK: "skills",
    SECTION_AGENT_MD: "memory",
    SECTION_MEMO: "memory",
}


def section_part(key: str) -> str:
    """The part of the context a section keyed ``key`` (``_render_sections``) is shown under."""
    if key.startswith(SECTION_MEMORY_PREFIX):
        return "memory"
    return _SECTION_PARTS.get(key, "environment")



def _workspace_block(workspace: Workspace, role: AgentRole = "analyst") -> str:
    """What the workspace is called, and the computer it is on, as element text.

    Text rather than attributes: a name is free text the user typed, and as text
    an escape of ``<`` and ``&`` is the whole obligation, with no quoting rule to
    get wrong and an apostrophe surviving as an apostrophe.
    """
    name = workspace.name.strip()
    if not name:
        return ""
    lines = [f"Name: {escape(name, quote=False)}"]
    description = workspace.description.strip()
    if description:
        lines.append(f"Description: {escape(description, quote=False)}")
    computer = workspace.computer.strip()
    if computer:
        lines.append(f"Computer: {escape(computer, quote=False)}")
        if role != "chief_of_staff":
            lines.append(OTHER_COMPUTERS)
    if workspace.memory:
        lines.append(f"Memory: {workspace.memory}. {GROWING_MEMORY}")
    lines.extend(machine_lines(workspace, role))
    body = "\n".join(lines)
    return f"<workspace>\n{body}\n</workspace>"


def _unseen_compaction(state: Any) -> bool:
    """Whether the newest summary in state is one the epoch has not taken in."""
    seen = compaction_fingerprint(state_get(state, "_summarization_event"))
    epoch = BaselineEpoch.from_state(state_get(state, STATE_BASELINE))
    return seen is not None and seen != epoch.compaction_seen


def _compaction_note(event: Any) -> str | None:
    """What the newest summary leaves for the turns after it to read, if anything."""
    from src.llms.provider_compaction import deferred_text

    return deferred_text(event.get("summary_message") if isinstance(event, dict) else None)


def _sandbox_location(session: Any, relative_path: str) -> str | None:
    """Where one workspace file sits on the computer, or None with no sandbox."""
    sandbox = getattr(session, "sandbox", None)
    if sandbox is None:
        return None
    return sandbox.normalize_path(relative_path)


async def _read_sandbox_text(session: Any, location: str | None) -> str | None:
    """One workspace file's text, or None when the file does not exist.

    A session without a sandbox (a test double) reads as absent rather
    than as an error, since there is no file for it to have.
    """
    if location is None:
        return None
    return await session.sandbox.aread_file_text(location)


def _content_from_value(value: Any) -> str | None:
    if not isinstance(value, dict):
        return None
    raw = value.get("content")
    if isinstance(raw, str):
        return raw
    # Legacy v1 stored lines as list[str].
    if isinstance(raw, list):
        return "\n".join(raw)
    return None
