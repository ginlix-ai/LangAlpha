"""The store-backed routes mounted over a build's sandbox filesystem.

Memory, workflows and what the installed parts serve (the user's own data)
all reach the agent as files under the sandbox root, each served by a route
rather than the sandbox. Which of them exist is a single question
about identity, so the gates that answer it live here with the mounting they
gate.

The user tier hangs off the computer root; workspace memory hangs off the
turn's own folder, so two workspaces sharing a computer do not share a
memory file. Nothing here touches disk: moving a mount moves a prefix, and
the namespace behind it -- which is what holds the bytes -- never changes.
"""

from __future__ import annotations

from dataclasses import dataclass
from collections.abc import Mapping, Sequence
from typing import Any

from harness.agent.backends import (
    SHARED_BOT_MEMORY_NOTE,
    SHARED_BOT_OPEN_WORK_NOTE,
    SHARED_MEMORY_NOTE,
    CompositeFilesystemBackend,
    NamespaceFactory,
    RequestScopedStoreCache,
    StoreBackend,
    WorkflowsBackend,
    prebuilt_workflow_backend,
    user_memory_namespace,
    workflow_namespace,
    workspace_memory_namespace,
)
from harness.agent.backends.rewrite_guards import IndexGuard, WholeFileGuard
from harness.agent.bot_memory import (
    BOT_TIER,
    INDEX_KEY,
    OPEN_WORK_KEY,
    OPEN_WORK_TIER,
    BotMemory,
    USER_TIER,
    WORKSPACE_TIER,
    file_refusal,
)
from harness.agent.middleware.background_subagent.workflow.prebuilt import (
    get_prebuilt_workflows,
)
from harness.agent.middleware.runtime_context import (
    BaselineSources,
    MemoryTierSource,
)
from harness.core.paths import (
    MEMORY_INDEX_FILENAME,
    MEMORY_USER_DIR,
    WORKFLOW_DIR,
    SandboxLayout,
    WorkspaceLayout,
)
from harness.agent.parts import RouteBuild, installed
from harness.core.sandbox.livefs_mount import CallContext


@dataclass(frozen=True)
class DriveView:
    """What of the Drive a build, and its subagents, point the agent at.

    One value computed once per build, so the prompt and each subagent's
    section cannot disagree about which spaces exist.
    """

    # The user's own Drive (``IdentityGates.drive``).
    personal: bool = False
    # The person's or workspace's team and organization files.
    shared: bool = False
    # The knowledge bases: with the Drive, or alone for a shared workspace's holder.
    knowledge: bool = False

    @property
    def any(self) -> bool:
        """Whether there is a Drive section to render at all."""
        return self.personal or self.shared or self.knowledge

    def prompt_vars(self) -> dict[str, bool]:
        """The prompt templates' variables for it."""
        return {
            "drive_enabled": self.personal,
            "drive_shared": self.shared,
            "drive_knowledge": self.knowledge,
        }


@dataclass(frozen=True)
class IdentityGates:
    """Which identity-derived surfaces a build gets.

    Memory and the workflow store are opt-in on identity: without a user
    id they are disabled entirely rather than falling back to a shared
    namespace that would cross-pollinate unauthenticated sessions.
    """

    user_memory: bool
    workspace_memory: bool
    user_data: bool
    workflow: bool
    workflow_fs: bool
    workflow_tool: bool
    # The user's chat-app settings, for the file tools only: the mount never
    # asks for them, so they are no mount tier.
    channels: bool = False
    # The user's Drive, when they have the feature on.
    drive: bool = False
    # The shared computer's Drive route for knowledge bases and granted files.
    workspace_drive: bool = False

    @property
    def memory(self) -> bool:
        return self.user_memory or self.workspace_memory

    def prompt_vars(self) -> dict[str, bool]:
        """What a prompt may point at of the person's own, beside memory:
        their memory tier, and the data of theirs a computer of theirs
        holds (profile and automation files, vault secrets, other
        workspaces). A shared workspace has neither, so its prompts, the
        main agent's and its subagents', leave both out."""
        return {"user_memory_enabled": self.user_memory, "user_data_enabled": self.user_data}


def resolve_identity_gates(
    *,
    store: Any | None,
    user_id: str | None,
    own_data: bool,
    workspace_id: str | None,
    disable_subagents: bool,
    channels: bool = False,
    drive: bool = False,
) -> IdentityGates:
    from src.config.settings import get_workflow_orchestration_config

    workflow = get_workflow_orchestration_config().enabled
    identified = store is not None and bool(user_id)
    if not own_data:
        # A shared workspace: its computer and its memory are a holder's,
        # which has no person behind it. Only the workspace's own memory is
        # there; nothing of any one member's (their memory, profile
        # and automation files, workflows, chat-app settings, Drive) is.
        # Its holder reaches the workspace's grants and knowledge bases.
        return IdentityGates(
            user_memory=False,
            workspace_memory=identified and bool(workspace_id),
            user_data=False,
            workflow=workflow,
            workflow_fs=False,
            workflow_tool=False,
            channels=False,
            workspace_drive=drive and bool(user_id),
        )
    return IdentityGates(
        user_memory=identified,
        workspace_memory=identified and bool(workspace_id),
        # Independent of `store`: the user's data files (profile and
        # automations) talk to the application DB tables, not the LangGraph
        # store.
        user_data=bool(user_id),
        workflow=workflow,
        workflow_fs=workflow and identified,
        # RunWorkflow dispatches subagents, so it drops with the recursion
        # gate. The skill that advertises it is gated on the same flag:
        # advertising a skill whose tool this build never registers strands
        # the agent.
        workflow_tool=workflow and not disable_subagents,
        # Asked for by a build whose deployment has the channel gateway.
        channels=channels and bool(user_id),
        # Asked for by a build whose user has the feature on.
        drive=drive and bool(user_id),
    )


#: What a subagent's Write or Edit gets in memory, which its prompt leaves to
#: the parent agent.
SUBAGENT_MEMORY_REFUSAL = (
    "Memory is the parent agent's to write. Put anything it may want to keep "
    "in your result as a proposed memory."
)


def subagent_refusals(refusals: Mapping[str, str] | None) -> dict[str, str]:
    """What a subagent may not save to: every memory, which its prompt leaves
    to the parent, and what the turn it works for may not (``refusals``)."""
    tiers = (USER_TIER, WORKSPACE_TIER, BOT_TIER, OPEN_WORK_TIER)
    return {**(refusals or {}), **dict.fromkeys(tiers, SUBAGENT_MEMORY_REFUSAL)}


def refusing(backend: Any, refusals: Mapping[str, str] | None) -> Any:
    """``backend`` for an agent that may not save to ``refusals``
    (``file_refusal``): the mount holds its Bash and code to the same."""

    def refuse(path: str) -> str | None:
        return file_refusal(
            path,
            refusals or {},
            workspace_dir=backend.workspace_dir,
            computer_root=backend.computer_root,
        )

    if isinstance(backend, CompositeFilesystemBackend):
        return backend.refusing(refuse)
    return CompositeFilesystemBackend(sandbox=backend, routes=[], refuse=refuse) if refusals else backend


def for_subagent(backend: Any, refusals: Mapping[str, str] | None) -> Any:
    """``backend`` for a subagent's own file tools (``subagent_refusals``). It
    reads past its parent's rewrite guards, or a list it read would count as
    seen by the parent, who could then undo what another conversation saved."""
    if isinstance(backend, CompositeFilesystemBackend):
        routes = [r.unguarded() if isinstance(r, StoreBackend) else r for r in backend.routes]
        backend = CompositeFilesystemBackend(sandbox=backend.sandbox, routes=routes)
    return refusing(backend, subagent_refusals(refusals))


def bot_prefix(backend: Any, bot: BotMemory) -> str:
    """Where what ``bot`` keeps for itself mounts over ``backend``."""
    return f"{backend.computer_root.rstrip('/')}/{bot.folder}/"


def _open_work_guard(bot: BotMemory) -> WholeFileGuard:
    return WholeFileGuard(note=SHARED_BOT_OPEN_WORK_NOTE if bot.shared else None)


def bot_store(
    backend: Any,
    bot: BotMemory,
    store: Any,
    *,
    cache: RequestScopedStoreCache | None = None,
    open_work: WholeFileGuard | None = None,
) -> StoreBackend:
    """What ``bot`` keeps for itself, as a filesystem route over ``backend``;
    ``open_work`` is its list's guard, for a turn whose context shows it."""
    return StoreBackend(
        store=store,
        namespace_factory=lambda: bot.namespace,
        root_prefix=bot_prefix(backend, bot),
        sandbox_backend=backend,
        cache=cache,
        guards={
            INDEX_KEY: IndexGuard(),
            OPEN_WORK_KEY: open_work or _open_work_guard(bot),
        },
        save_note=SHARED_BOT_MEMORY_NOTE if bot.shared else None,
    )


def _one_per_root(owned: Sequence[tuple[str, Any]]) -> list[Any]:
    """The routes of ``(owner, route)`` pairs, refusing two with one root:
    the composite picks a route by its longest prefix, so which of two equal
    ones served a path would depend on their order."""
    owners: dict[str, tuple[str, Any]] = {}
    for owner, route in owned:
        if route.root_prefix in owners:
            first_owner, first = owners[route.root_prefix]
            raise ValueError(
                f"{owner} mounts {type(route).__name__} at {route.root_prefix!r}, "
                f"where {first_owner} mounts {type(first).__name__}"
            )
        owners[route.root_prefix] = (owner, route)
    return [route for _, route in owned]


def build_filesystem_backend(
    *,
    backend: Any,
    gates: IdentityGates,
    store: Any | None,
    user_id: str | None,
    workspace_id: str | None,
    layout: WorkspaceLayout | None = None,
    call: CallContext | None = None,
    history_routes: Sequence[Any] = (),
    bot: BotMemory | None = None,
) -> tuple[Any, BaselineSources | None]:
    """Mount the store-backed routes over the sandbox filesystem.

    Returns the backend the filesystem tools should see, and the store-tier
    sources the runtime-context baseline reads at the turn boundary (the
    memory namespaces), one value
    because they are all derived from the same gate resolution and namespace
    closures.

    ``layout`` is the turn's workspace folder, which the workspace memory
    mount hangs off. Omitted, the workspace owns the computer root.
    ``call`` is who the files are written for, which a new automation
    defaults to: this workspace, this conversation for ``thread: "current"``,
    and this clock, else the user's own. ``history_routes`` are past threads
    the host serves where no file mount shows them (``HistoryFiles``). The
    installed parts' routes (``AgentPart.file_routes``) follow the agent's
    own.

    ``bot`` is the bot whose own conversation the turn is on: its folder is
    mounted, and its index and open work join the baseline. One in Home is
    shown neither Home's memory, mounted still, nor its agent.md.
    """
    sandbox_root = backend.computer_root.rstrip("/")
    part_routes = [
        (f"the {part.name!r} agent part", route)
        for part in installed()
        if part.file_routes is not None
        for route in part.file_routes(
            RouteBuild(
                gates=gates,
                user_id=user_id,
                call=call,
                sandbox=backend,
                sandbox_root=sandbox_root,
            )
        )
    ]
    if not (
        gates.memory
        or gates.user_data
        or gates.workflow
        or gates.channels
        or gates.drive
        or history_routes
    ):
        # Nothing to route but what the parts serve with no gate open.
        return CompositeFilesystemBackend(
            sandbox=backend, routes=_one_per_root(part_routes)
        ), None

    # One cache per agent (≈ per request). Shared by every memory and workflow
    # backend route and the baseline's turn-boundary read, so a turn pays
    # one set of store reads even when the agent also touches the files.
    # Agent-side writes invalidate the affected key so reads in later
    # rounds within the same turn see the fresh value.
    store_cache: RequestScopedStoreCache | None = (
        RequestScopedStoreCache()
        if (gates.memory or gates.workflow_fs)
        else None
    )
    layout = layout or SandboxLayout(sandbox_root).for_workspace(None)
    user_memory = f"{sandbox_root}/{MEMORY_USER_DIR}/"
    workspace_memory = f"{layout.memory}/"

    # INVARIANT: these closures capture identity at agent-creation time
    # (``user_id`` is bound once per call). Safe only because one agent
    # is built per request. If an orchestrator ever reuses agent instances
    # across requests, memory will cross-pollinate between users. Resolve
    # identity at call time (e.g. via `langgraph.runtime.get_runtime()`)
    # before introducing reuse.
    routes: list[Any] = list(history_routes)
    user_namespace_factory: NamespaceFactory | None = None
    workspace_namespace_factory: NamespaceFactory | None = None

    if gates.user_memory:

        def _user_namespace() -> tuple[str, ...]:
            return user_memory_namespace(user_id)

        user_namespace_factory = _user_namespace
        routes.append(
            StoreBackend(
                store=store,
                namespace_factory=_user_namespace,
                root_prefix=user_memory,
                sandbox_backend=backend,
                cache=store_cache,
                guards={MEMORY_INDEX_FILENAME: IndexGuard()},
            )
        )

    if gates.workspace_memory:

        def _workspace_namespace() -> tuple[str, ...]:
            return workspace_memory_namespace(user_id, workspace_id)

        workspace_namespace_factory = _workspace_namespace
        routes.append(
            StoreBackend(
                store=store,
                namespace_factory=_workspace_namespace,
                root_prefix=workspace_memory,
                sandbox_backend=backend,
                cache=store_cache,
                guards={MEMORY_INDEX_FILENAME: IndexGuard()},
                # A shared workspace's build has its memory and no person's.
                save_note=None if gates.user_memory else SHARED_MEMORY_NOTE,
            )
        )

    open_work: WholeFileGuard | None = None
    if bot is not None and gates.memory:
        open_work = _open_work_guard(bot)
        routes.append(bot_store(backend, bot, store, cache=store_cache, open_work=open_work))

    if gates.workflow:
        workflow_root = f"{sandbox_root}/{WORKFLOW_DIR}/"
        prebuilt_route = prebuilt_workflow_backend(
            files=get_prebuilt_workflows().files(),
            root_prefix=workflow_root,
            sandbox_backend=backend,
        )
        if gates.workflow_fs:

            def _workflow_namespace() -> tuple[str, ...]:
                return workflow_namespace(user_id)

            routes.append(
                WorkflowsBackend(
                    store_backend=StoreBackend(
                        store=store,
                        namespace_factory=_workflow_namespace,
                        root_prefix=workflow_root,
                        sandbox_backend=backend,
                        cache=store_cache,
                    ),
                    prebuilt_backend=prebuilt_route,
                )
            )
        else:
            routes.append(prebuilt_route)

    # A tier the gates left without a namespace has nowhere to read from, so
    # it is left out rather than carried as a source that always fails. Each
    # shows its real path, as the file tools print it.
    tier_factories = (
        {
            "user": (
                user_namespace_factory,
                f"{user_memory}{MEMORY_INDEX_FILENAME}",
            ),
            "workspace": (
                workspace_namespace_factory,
                f"{workspace_memory}{MEMORY_INDEX_FILENAME}",
            ),
        }
        if gates.memory
        else {}
    )
    memory_tiers: dict[str, MemoryTierSource] = {
        tier: MemoryTierSource(namespace_factory=factory, display_path=display)
        for tier, (factory, display) in tier_factories.items()
        if factory is not None
    }

    if bot is not None and gates.memory:
        own = bot_prefix(backend, bot)
        memory_tiers[BOT_TIER] = MemoryTierSource(
            namespace_factory=lambda: bot.namespace,
            display_path=f"{own}{INDEX_KEY}",
            key=INDEX_KEY,
        )
        memory_tiers[OPEN_WORK_TIER] = MemoryTierSource(
            namespace_factory=lambda: bot.namespace,
            display_path=f"{own}{OPEN_WORK_KEY}",
            key=OPEN_WORK_KEY,
            shown=open_work.was_shown if open_work is not None else None,
        )
        if bot.in_home:
            memory_tiers.pop("workspace", None)

    return (
        CompositeFilesystemBackend(
            sandbox=backend,
            routes=_one_per_root([*(("the agent", route) for route in routes), *part_routes]),
        ),
        BaselineSources(
            store=store,
            store_cache=store_cache,
            memory=memory_tiers,
            index_key=MEMORY_INDEX_FILENAME,
            agent_md=bot is None or not bot.in_home,
        ),
    )
