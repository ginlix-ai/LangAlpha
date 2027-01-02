"""Value types and module constants shared by the ComputerManager mixins."""

import asyncio
import json
import time
from collections import OrderedDict
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Optional, Set, Tuple

from harness.core.mcp_composite import builtin_registry_of
from harness.core.mcp_registry import get_global_registry
from harness.core.sandbox.browser_runtime.protocol import Choices
from harness.core.sandbox.providers import provider_class
from harness.core.sandbox.runtime import SandboxProvider
from harness.core.session import Session
from src.server.database.sql_fences import StartClaim
from src.server.services import browser_settings
from src.server.services.livefs.drive_mount import DriveRuns
from src.server.services.livefs.tracker import MountTracker
from src.server.services.turn_profile import NOTHING

if TYPE_CHECKING:
    from src.server.services.computer_manager._bringup import BringUp


def builtin_without(registry: Any, hidden: frozenset[str] = frozenset()) -> Any:
    """The built-in registry less ``hidden`` and less every built-in with an
    audience: what a workspace is given when no resolve of its own stands
    behind its view, which cannot say whom an audience admits. The registry
    itself when there is nothing to leave out."""
    from harness.core.mcp_registry import build_composite_registry
    from src.server.services.mcp_audience import audience_limited

    names = frozenset(hidden) | audience_limited()
    if registry is None or not names:
        return registry
    return build_composite_registry(registry, [], {}, names)


# This cache stores which projects this process has already materialised on a
# sandbox, not authority over any of it: every step behind it is guarded by its
# own on-disk marker.
_PROJECTS_ATTACHED_CAP = 4096
_WORKSPACE_TOOL_VIEWS_CAP = 64
# Folders filled at once on a sandbox just built: it is one small machine, and
# may already be busy with the turn that had it built.
RESTORES_AT_ONCE = 3
# How long a warm session keeps the servers it resolved before it looks at them
# again, which is what finds a tool list due (``mcp_discovery.relist_due``).
_RESOLVE_AFTER_S = 24 * 60 * 60

# The decision key is shared with egress grant sync and platform-secret sweeps,
# so brief contention is expected.
_MACHINE_DECISION_LOCK_TIMEOUT_MS = 30_000

_SEEDED_AGENT_MD = """# Project

<!--
This is a starter template. Replace these comments with real content
as you work. The system prompt has full guidelines on what to maintain.
-->

## Goal

## Ground rules

## Need to know
"""

_OLDER_SEEDED_AGENT_MD = """# Workspace Notes

<!--
This is a starter template. Replace these comments with real content
as you work. The system prompt has full guidelines on what to maintain.
-->

## Purpose

## Reusable

## Open

## Deliverables
"""

#: Every starter a folder may hold: an agent.md that is one was never written in.
STARTER_AGENT_MDS = (_SEEDED_AGENT_MD, _OLDER_SEEDED_AGENT_MD)


def row_facts(row: Mapping[str, Any]) -> Dict[str, Any]:
    """What a binding takes from the computer's row for the machine's sync to
    hand on: its owner's browser settings and the tool table it was last seen
    current at."""
    return {
        "browser": browser_settings.read(row),
        "toolset_version": row.get("toolset_version"),
    }


@dataclass(frozen=True)
class ComputerBinding:
    """Which machine a project is on, and how to reach that machine's backend.

    An empty workspace_id is a machine operation that names no project, and
    such a binding carries no folder either. dir_name is the project's folder
    on the machine, resolved in the same read as the machine itself. A folder
    moves to follow a rename only in an acquisition's settle, before that
    acquisition resolves the binding it hands out. None on a workspace binding
    means only that this read did not answer for the folder, so the layout
    resolves it from the row; a caller that builds a workspace binding out of a
    machine row has to supply it. files_epoch names the last arrival of the
    project's files on this machine, a move or a settled restore offer, None if
    none has come. files_backup is the machine's switch for routine backups,
    off only where its owner chose. browser is what its owner chose for its
    browser, None where the binding was made without the row, which hands
    nothing. toolset_version is the tool table its sandbox was last seen
    current at, None until one was, or where the binding was made without
    the row."""

    workspace_id: str
    computer_id: str
    kind: str
    dir_name: Optional[str] = None
    root_dir: Optional[str] = None
    provider_ref: Optional[str] = None
    resource_tier: Optional[str] = None
    is_always_on: bool = False
    provider_config: Optional[Dict[str, Any]] = None
    files_epoch: Optional[str] = None
    files_backup: bool = True
    #: The machine's owner, whose policy decides whether work runs on it.
    user_id: Optional[str] = None
    browser: Optional[Choices] = None
    #: The folder layout the machine's last sync reported; None until one has.
    layout_version: Optional[int] = None
    toolset_version: Optional[str] = None
    #: The start claim this caller holds on the machine's row, which the
    #: start's own writes fence on; None for a caller that holds none.
    start_claim: Optional[StartClaim] = None

    def with_row(self, row: Mapping[str, Any]) -> "ComputerBinding":
        """This binding with what *row*, a fresher read of the computer, says
        of the facts its machine is handed after a sync."""
        return replace(self, **row_facts(row))

    @property
    def provider_identity(self) -> Tuple[str, str]:
        """Row-level provider overrides distinguish backends of the same kind."""
        return (self.kind, json.dumps(self.provider_config or {}, sort_keys=True))

    @property
    def provider(self) -> type[SandboxProvider]:
        """The machine's provider class, for the facts its kind fixes; an
        unknown kind raises, since nothing can reach such a machine."""
        return provider_class(self.kind)


@dataclass(frozen=True)
class MachineTarget:
    """The root and target a computer's row names now, read from Postgres by
    the request that asks for a cached session.

    An ssh computer keeps its provider_ref through a reinstall or reconnect
    another worker ran, so a sandbox id cannot fence a session built before
    either, and no channel tells this worker it happened."""

    kind: Optional[str]
    root_dir: Optional[str] = None
    provider_config: Optional[Dict[str, Any]] = None

    @classmethod
    def of_computer(cls, computer: Mapping[str, Any] | None) -> "MachineTarget":
        computer = computer or {}
        return cls(
            kind=computer.get("kind"),
            root_dir=computer.get("root_dir"),
            provider_config=computer.get("provider_config") or None,
        )

    @classmethod
    def of_workspace(cls, workspace: Mapping[str, Any] | None) -> "MachineTarget":
        """From a workspace row that joined its computer as ``computer_*``."""
        workspace = workspace or {}
        return cls(
            kind=workspace.get("computer_kind"),
            root_dir=workspace.get("computer_root_dir"),
            provider_config=workspace.get("computer_provider_config") or None,
        )


@dataclass(frozen=True)
class WorkspaceToolView:
    """One project's tool configuration, frozen for the turn that follows.

    The session is the machine's, and its MCP fields are rewritten by whichever
    sibling resolved last, outside the machine lock. A turn that read them at
    build time could carry a sibling's registry and direct tools; it reads
    this instead, taken the moment this project's composite was installed."""

    workspace_id: str
    session: Session
    mcp_registry: Any
    mcp_tool_summary: Optional[str]
    direct_mcp_tools: Mapping[str, Any]
    egress_binding: Any
    mcp_config_version: Optional[int]
    mcp_servers: tuple[Any, ...] = ()
    mcp_settled_servers: frozenset[str] = frozenset()
    # What the running packs add to the turn's profile, off the same resolve
    # as the direct tools but not out of them: a server whose tools no
    # snapshot or grant lets bind still has the settings it describes.
    turn_profile: Mapping[str, Any] = field(default_factory=lambda: NOTHING)
    #: The organization's connector list this view was resolved from
    #: (``ResolvedMCP.org_digest``); "" when it lists none.
    org_digest: str = ""
    #: Which of its servers were last listed long enough ago to be asked again,
    #: by the side that listed them: one the host cannot reach stays the sandbox's.
    mcp_relist_on_host: frozenset[str] = frozenset()
    mcp_relist_in_sandbox: frozenset[str] = frozenset()
    built_at: float = field(default_factory=time.monotonic)
    #: When its servers were resolved; ``built_at`` also moves on use.
    resolved_at: float = field(default_factory=time.monotonic)

    @classmethod
    def from_session(cls, workspace_id: str, session: Session) -> "WorkspaceToolView":
        return cls(
            workspace_id=workspace_id,
            session=session,
            mcp_registry=session.mcp_registry,
            mcp_tool_summary=session.mcp_tool_summary,
            direct_mcp_tools=MappingProxyType(dict(session.direct_mcp_tools or {})),
            egress_binding=session.egress_binding,
            mcp_config_version=session.mcp_config_version,
            mcp_servers=tuple(getattr(session.config.mcp, "servers", ()) or ()),
            mcp_settled_servers=frozenset(
                getattr(session, "mcp_settled_servers", ()) or ()
            ),
            turn_profile=getattr(session, "turn_profile", None) or NOTHING,
        )

    def outdated(self) -> bool:
        """Whether this view has to be resolved again though its config version
        stands: a built-in server came back, or a warm session has held it so
        long that its servers are due to be listed again."""
        return (
            self.builtins_superseded()
            or time.monotonic() - self.resolved_at >= _RESOLVE_AFTER_S
        )

    def builtins_superseded(self) -> bool:
        """Whether a reconnected built-in server has replaced the snapshot this
        view was built on, so its tools, its prompt summary and the wrappers
        synced from it all still lack that server until the view is rebuilt."""
        if self.mcp_registry is None or self.session._owns_mcp_registry:
            return False
        current = get_global_registry()
        return current is not None and builtin_registry_of(self.mcp_registry) is not current

    @classmethod
    def builtin_only(
        cls, workspace_id: str, session: Session, owner_id: str | None = None
    ) -> "WorkspaceToolView":
        """What a project gets when its own composite never installed: the
        built-in servers and no directly bound tools, never a sibling's set.
        Without those its audiences leave out (``builtin_without``), and,
        unless ``owner_id`` (the computer's owner, None when this worker has
        not resolved for it) is a person, without those a shared workspace's
        holder goes without, as its resolve would leave them out."""
        from src.server.database.shared_workspaces import is_holder
        from src.server.services.mcp_audience import audience_limited
        from src.server.services.shared_workspaces.holder import withheld_from_holder

        servers = tuple(getattr(session, "_pristine_mcp_servers", ()) or ())
        hidden = audience_limited()
        if owner_id is None or is_holder(owner_id):
            hidden |= frozenset(s.name for s in servers if withheld_from_holder(s))
        return cls(
            workspace_id=workspace_id,
            session=session,
            mcp_registry=builtin_without(
                session._builtin_mcp_registry or session.mcp_registry, hidden
            ),
            mcp_tool_summary=None,
            direct_mcp_tools=MappingProxyType({}),
            egress_binding=None,
            mcp_config_version=None,
            mcp_servers=tuple(s for s in servers if s.name not in hidden),
            mcp_settled_servers=frozenset(),
        )


@dataclass
class SessionMetadata:
    """A NULL workspace_id represents a computer with no project."""

    workspace_id: Optional[str] = None
    computer_id: Optional[str] = None
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    last_active: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    sandbox_id: Optional[str] = None
    request_count: int = 0

    def touch(self) -> None:
        self.last_active = datetime.now(timezone.utc)
        self.request_count += 1


@dataclass
class MachineState:
    """This worker's execution context for one machine, never authority over it.

    One record per machine, so a teardown drops the whole context in a single
    move and no part of it outlives the session it describes."""

    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    session: Optional[Session] = None
    meta: Optional[SessionMetadata] = None
    # Whom the machine's workspaces resolve their servers for, as the last
    # resolve here named them; a view no resolve stands behind reads it.
    owner_id: Optional[str] = None
    # Which folder holds the machine's root files; see _layout_root_owner_dir.
    # A machine's root owner never changes, so one read per machine per process
    # is enough. root_owner_read distinguishes "read, has none" from "unread",
    # which keeps a failed read out of the cache.
    root_owner_dir: Optional[str] = None
    root_owner_read: bool = False
    # The claim of the unpromoted lazy start this worker owns, which its
    # Phase 2 fences on in whichever acquire runs it; see pending_lazy_sync.
    lazy_start_claim: Optional[StartClaim] = None
    # Elevated tier seen at restart; Phase 2 rechecks the entitlement without an
    # extra read for standard-tier machines.
    pending_tier_recheck: bool = False
    # A withheld version stamp is read only on the slow path, so this marker
    # bypasses cooldown rather than leaving a superseded session live for 30s.
    resolve_superseded: Set[str] = field(default_factory=set)
    # Phase 2 runs outside the machine lock; racing warm and chat callers wait
    # on the owner's event instead of duplicating readiness and asset sync.
    phase2_event: Optional[asyncio.Event] = None
    last_sync_at: Optional[float] = None
    # What the idle sweep could not stop, so it stops retrying and re-logging
    # every cycle. Execution context, never read as truth about the machine.
    idle_reap_failures: int = 0
    idle_reap_backoff_until: float = 0.0
    # Discovery runs outside the response path and the machine lock because
    # stdio cold starts take up to 30s. Tracked per machine so teardown cancels
    # the probes before they write orphan schemas.
    discovery_tasks: Set[asyncio.Task] = field(default_factory=set)
    # Each project's frozen tool configuration, keyed by workspace; see
    # WorkspaceToolView. Execution context, dropped with the session.
    tool_views: OrderedDict[str, WorkspaceToolView] = field(default_factory=OrderedDict)
    livefs: MountTracker = field(default_factory=MountTracker)
    # The Drive mount's converge in flight on this worker.
    drive: DriveRuns = field(default_factory=DriveRuns)
    # The background restore and transcript sync of the sandbox in the slot.
    bring_up: Optional["BringUp"] = None
    # The asset catch-ups still running for each workspace, in the order they
    # were handed over, each run after the one before; see _catch_up.py.
    # Cancelled with the session.
    catch_ups: Dict[str, List[asyncio.Task]] = field(default_factory=dict)
    # Workspaces whose asset sync this worker took on and has not seen
    # finish, which the next acquire that syncs runs again: the session's
    # stamps (tool view version, skills signature) say nothing of a sync cut
    # short. Each under the token of the latest sync taken on for it, which
    # only that sync's end settles: an earlier one may have started before
    # what the later one was taken on for.
    sync_owed: Dict[str, object] = field(default_factory=dict)
    # A catch-up here ran into its deadline, so acquires sync on their own
    # path, with no deadline, for the rest of the session.
    catch_up_cut: bool = False

    @property
    def pending_lazy_sync(self) -> bool:
        """This worker owns an unpromoted lazy start: it promotes on success
        and reverts on failure, so no other path may retire or reap the row."""
        return self.lazy_start_claim is not None

    def forget_session(self) -> None:
        """Drop everything the session owned, keeping the lock its caller may hold.

        The lock belongs to the machine and outlives any session on it:
        replacing it under a holder would let the next caller build a second one
        and run alongside."""
        self.session = None
        self.meta = None
        self.lazy_start_claim = None
        self.pending_tier_recheck = False
        self.resolve_superseded.clear()
        self.phase2_event = None
        self.last_sync_at = None
        self.tool_views.clear()
        self.livefs.forget()
        if self.bring_up is not None:
            self.cancel_bring_up(self.bring_up.sandbox_id)
        # A catch-up that found its sandbox gone clears the session itself,
        # and must run on to open its gate.
        if self.catch_ups:
            current = asyncio.current_task()
            for task in self.running_catch_ups():
                if task is not current:
                    task.cancel()
            self.catch_ups.clear()
        self.sync_owed.clear()
        self.catch_up_cut = False

    def running_catch_ups(self) -> List[asyncio.Task]:
        return [
            task
            for queue in self.catch_ups.values()
            for task in queue
            if not task.done()
        ]

    def cancel_bring_up(self, sandbox_id: Optional[str]) -> None:
        """Stop the bring-up running against ``sandbox_id``, before that sandbox goes.

        A job for another sandbox belongs to a replacement installed meanwhile."""
        job = self.bring_up
        if job is not None and job.sandbox_id == sandbox_id:
            self.bring_up = None
            job.cancel()
