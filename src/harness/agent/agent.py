"""The agent's builder: langchain's create_agent with the Programmatic Tool Calling pattern.

This module builds the agent, which:
- Uses langchain's create_agent with custom middleware stack
- Integrates sandbox via SandboxBackend
- Provides MCP tools through execute_code
- Supports sub-agent delegation for specialized tasks
"""

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime
from functools import cache, partial
from typing import TYPE_CHECKING, Any

import structlog
from langchain.agents import create_agent

from harness.agent.backends import SandboxBackend
from harness.core.paths import LANGALPHA_CONFIG_SPELLINGS, SandboxLayout, WorkspaceLayout
from harness.core.project_context import ProjectContext
from harness.agent.limits import UNBOUNDED_RECURSION_LIMIT
from harness.agent.main_state import MainAgentState
from deepagents.middleware.patch_tool_calls import PatchToolCallsMiddleware
from langchain_anthropic.middleware import AnthropicPromptCachingMiddleware

from harness.agent.host import ComputerWatch
from harness.agent.middleware import (
    AssetGateMiddleware,
    AskUserMiddleware,
    BackgroundSubagentMiddleware,
    BackgroundSubagentOrchestrator,
    MultimodalMiddleware,
    MultimodalStripMiddleware,
    CodeValidationMiddleware,
    ComputerArgumentGuardMiddleware,
    ComputerUnreachableStopMiddleware,
    CreditGateMiddleware,
    EmptyToolCallRetryMiddleware,
    LeakDetectionMiddleware,
    ProtectedPathMiddleware,
    ToolArgumentParsingMiddleware,
    ToolErrorHandlingMiddleware,
    ToolResultNormalizationMiddleware,
    UnfinishedCallMiddleware,
    FileOperationMiddleware,
    ProvenanceMiddleware,
    SkillsMiddleware,
    CompactionMiddleware,
    LargeResultEvictionMiddleware,
    SteeringMiddleware,
    SubagentSteeringMiddleware,
    ReasoningCompatibilityMiddleware,
    StreamHeartbeatMiddleware,
    RepeatCallGuardMiddleware,
)
from harness.agent.middleware.background_subagent import (
    SubagentEventCaptureMiddleware,
    SubagentToolResultCaptureMiddleware,
)
from harness.agent.middleware.background_subagent.subagent import (
    ClaudeCodeSubagent,
    run_on_by_type,
)
from harness.agent.transcript.classify import MARKET_ALERT_SENDER, WAKEUP_SENDER
from harness.agent.transcript.store import TranscriptOrigin
from harness.agent.middleware.compaction.notes import (
    NotesDueMiddleware,
    NotesOffMiddleware,
    ThreadScratchpad,
    notes_window_carry,
)
from harness.agent.middleware.compaction.rebuild import TurnStartRebuilds
from harness.agent.middleware.compaction.window import WindowCoverage
from harness.agent.middleware.direct_mcp import (
    DirectToolSet,
    direct_tool_meta,
    direct_tool_middleware,
    direct_tool_summary,
)
from harness.agent.middleware.file_mount_notice import FileMountNoticeMiddleware
from harness.agent.middleware.comment_guidance import CommentGuidanceMiddleware
from harness.agent.middleware.turn_end import TurnEndGuardMiddleware
from harness.agent.middleware.subagent_switch import (
    SubagentSwitchMiddleware,
    SubagentSwitchReader,
    subagents_window_carry,
)
from harness.agent.middleware.wakeups import TOOL_NAME as WAKEUP_TOOL_NAME
from harness.agent.middleware.wakeups import (
    CancelNotices,
    WakeupCancelNoticeMiddleware,
    wakeup_cancels_window_carry,
)
from harness.agent.context_stack import build_context_middleware
from harness.agent.roles import AgentRole
from harness.agent.filesystem_routes import (
    DriveView,
    build_filesystem_backend,
    for_subagent,
    refusing,
    resolve_identity_gates,
)
from harness.agent.middleware.background_subagent.workflow.prebuilt import (
    get_prebuilt_workflows,
)
from harness.agent.middleware.image_capture import ImageCaptureMiddleware
from harness.agent.middleware.system_prompt_caching import SystemPromptCacheMiddleware
from harness.agent.middleware.only_tools import OnlyToolsMiddleware
from harness.agent.middleware.tool_surface import ToolSurfaceMiddleware
from harness.agent.middleware.runtime_context.frozen_prompt import SystemPinMiddleware
from harness.agent.middleware.runtime_context import (
    BaselineContextMiddleware,
    FrozenPromptMiddleware,
    RowCarrierMiddleware,
    TimeUpToolStopMiddleware,
    TurnContext,
    TurnContextMiddleware,
)
from harness.agent.middleware.runtime_context.epoch import Workspace
from harness.agent.middleware.runtime_context.profile import ProfileSwitches, profile_at_build
from harness.agent.middleware.sender_naming import SenderNamingMiddleware
from harness.agent.middleware.background_subagent.registry import (
    BackgroundTaskRegistry,
)
from harness.agent.middleware.skills.discovery import SkillMetadata
from harness.agent.middleware.skills.registry import (
    subagent_withheld_skills,
    turn_skill_registry,
)
from harness.agent.prompts import (
    build_tool_summary_from_registry,
    format_current_time,
    read_registry_tools,
    format_subagent_summary,
    get_loader,
    guidance_template_vars,
    part_prompt_vars,
    workspace_path_vars,
)
from harness.agent.subagents import create_subagents
from harness.agent.subagents.assembly import subagent_compiler, task_middleware
from harness.agent.subagents.merge import turn_roster
from harness.agent.tools import (
    create_execute_bash_tool,
    create_execute_code_tool,
    create_filesystem_tools,
    create_glob_tool,
    create_grep_tool,
)
from harness.agent.tools.context_file_policy import agent_md_for
from harness.agent.tools.copy_file import create_copy_file_tool
from harness.agent.middleware.member_context import (
    MemberContext,
    MemberContextMiddleware,
    close_members,
    member_memory,
)
from harness.agent.tools.computer_reach import (
    REACHABLE_TOOLS,
    ComputerReach,
    ComputerTarget,
    ComputerTools,
)
from harness.agent.parts import (
    DirectToolBuild,
    DirectToolGuard,
    PromptBuild,
    RowBuild,
    SkillBuild,
    AFTER_PLAN,
    BEFORE_PLAN,
    LAST,
    LEAD,
    PLACES,
    ToolBuild,
    ToolSet,
    merge_by_part,
    web_tools,
)
from harness.agent import parts as agent_parts
from harness.agent.bot_memory import BotMemory, refusals_in
from harness.agent.parts import installed as installed_parts
from harness.agent.subagents.ceiling import (
    CeilingPlan,
    ToolCeiling,
    registry_servers,
    sets_off,
    shell_reach,
    turn_reach,
)
from src.config.features import knows_kb
from src.config.settings import channel_gateway_configured
from src.llms.claude_code import ClaudeCodeTarget
from harness.agent.tools.plan import build_update_plan_tool
from harness.agent.middleware.plan import PlanOffMiddleware, PlanStateMiddleware
from harness.agent.middleware.plan_close_out import PlanCloseOutMiddleware
from harness.config import AgentConfig
from harness.config.agent import Admitted, TaskModel
from harness.core.mcp_registry import MCPRegistry
from harness.core.sandbox import Sandbox
from harness.core.sandbox.livefs_mount import CallContext, HistoryFiles
from harness.agent.tools.command_handoff import HandOff
from harness.agent.host import host
from harness.agent.tools.command_wake import TaskWake, ThreadWake

from harness.agent.turn import build_model_resilience_middleware, turn_model

if TYPE_CHECKING:
    from harness.agent.claude_code.launcher import Launcher

try:
    from langgraph.types import Checkpointer
except ImportError:
    Checkpointer = None  # type: ignore[misc,assignment]

logger = structlog.get_logger(__name__)


DEFAULT_MAX_CONCURRENT_TASK_UNITS = 3


def _direct_tool_guard(part: str, guard: Any) -> Any:
    """``guard`` once it is known to be a ``DirectToolGuard``, which only a
    Claude Code turn reads, so a part's guard missing a member is refused at
    every build rather than on the first such turn."""
    if not isinstance(guard, DirectToolGuard):
        raise TypeError(
            f"the {part!r} agent part gives the direct-tool guard "
            f"{type(guard).__name__}, which is not a DirectToolGuard"
        )
    return guard


def _check_tool_set(part_name: str, tool_set: ToolSet) -> None:
    """Refuse a set its build could not bind where its part means it to."""
    if tool_set.place and tool_set.place not in PLACES:
        raise ValueError(
            f"the {part_name!r} agent part places the tool set {tool_set.name!r} "
            f"at {tool_set.place!r}, which is no place the agent has"
        )
    if tool_set.place:
        if tool_set.skill is not None:
            raise ValueError(
                f"the {part_name!r} agent part gates the tool set {tool_set.name!r} "
                f"at the place {tool_set.place!r} on a skill, which only a "
                "main-only set with no place may be"
            )
        if tool_set.main_only is (tool_set.place == LEAD):
            raise ValueError(
                f"the {part_name!r} agent part gives the tool set {tool_set.name!r} "
                f"at the place {tool_set.place!r} with main_only="
                f"{tool_set.main_only}, which that place's tools are not"
            )
    elif tool_set.skill is not None and not tool_set.main_only:
        raise ValueError(
            f"the {part_name!r} agent part gates the shared tool set "
            f"{tool_set.name!r} on a skill, which only a main-only "
            "set may be"
        )


class AgentBuilder:
    """Holds an agent's config and builds the agent's graph from it.

    One builder per config; ``build`` runs once per turn over that turn's
    sandbox, MCP servers and inputs, and returns the compiled graph.
    """

    def __init__(self, config: AgentConfig) -> None:
        self.config = config
        self.llm: Any = config.get_llm_client()

    def _build_system_prompt(
        self,
        guidance: str,
        thread_id: str | None = None,
        memory_enabled: bool = True,
        user_memory_enabled: bool = True,
        user_data_enabled: bool = True,
        drive: DriveView | None = None,
        plan_enabled: bool = False,
        web_enabled: bool = True,
        bash_enabled: bool = True,
        code_enabled: bool = True,
        crawl_enabled: bool = False,
        scratchpad_enabled: bool = False,
        direct_tool_summary: str = "",
        workspace: WorkspaceLayout | None = None,
        legacy_layout: bool = False,
        files_mounted: bool = False,
        history_files: bool = False,
        role: AgentRole = "analyst",
        channels_enabled: bool = False,
        claude_code: bool = False,
        langalpha_doc_enabled: bool = False,
        part_build: PromptBuild | None = None,
        ask_user_enabled: bool = True,
        saves_nothing: bool = False,
        bot: BotMemory | None = None,
    ) -> str:
        """Build the static system prompt (excludes time/profile for cacheability).

        ``guidance`` shapes the cached prefix, so the prefix varies by (model,
        guidance) rather than (model), which only splits when a user pins the
        level themselves. The workspace folder varies it too, but a thread
        lives in one workspace, so a thread still reuses its own prefix.
        ``channels_enabled`` adds the chat-app section; it follows the
        deployment's messaging service and the turn having a user, neither of
        which moves between a thread's turns. ``history_files`` says the file
        tools read past threads with no mount, which follows the computer's
        kind, so it does not move between them either. ``claude_code`` asks
        for one question per call, since a Claude Code turn holds one call for
        the user at a time. ``user_memory_enabled`` and ``user_data_enabled``
        are ``IdentityGates.prompt_vars``: a shared workspace's prompt points
        at no memory tier or data of one member's, since none is there.
        ``langalpha_doc_enabled`` follows the user's switch for that skill:
        its section names files only a workspace with the skill holds.
        ``web_enabled`` is whether the build binds the web tools,
        ``bash_enabled`` whether it binds Bash, and ``code_enabled`` whether
        it binds ExecuteCode, the only way into the MCP wrappers;
        ``saves_nothing`` puts one section on reading in place of those on
        doing and keeping work, and takes the widget text out, which is
        otherwise the part's that gives the tool.
        ``drive`` is what of the Drive the section names: the team and
        organization spaces only a user in an organization has, and the
        knowledge bases.
        ``bot`` is the bot whose own conversation the prompt is for, which
        has a memory of its own; the prompt says what it is for and leaves its
        path, which differs by bot, to the baseline, so bots share a prefix.
        ``part_build`` is what the installed parts read to set their
        variables (``part_prompt_vars``), passed beside the agent's own; None
        renders none of theirs.
        """
        own = dict(
            **guidance_template_vars(guidance),
            **workspace_path_vars(
                workspace,
                root=self.config.filesystem.working_directory,
                legacy_layout=legacy_layout,
            ),
            max_concurrent_task_units=DEFAULT_MAX_CONCURRENT_TASK_UNITS,
            ask_user_enabled=ask_user_enabled,
            include_examples=True,
            include_anti_patterns=True,
            thread_id=thread_id or "",
            memory_enabled=memory_enabled,
            user_memory_enabled=user_memory_enabled,
            user_data_enabled=user_data_enabled,
            **(drive or DriveView()).prompt_vars(),
            bot_memory=bot is not None,
            **(bot.prompt_vars() if bot is not None else {}),
            plan_enabled=plan_enabled,
            web_enabled=web_enabled,
            bash_enabled=bash_enabled,
            code_enabled=code_enabled,
            crawl_enabled=crawl_enabled,
            scratchpad_enabled=scratchpad_enabled,
            direct_tool_summary=direct_tool_summary,
            files_mounted=files_mounted,
            history_files=history_files,
            role=role,
            channels_enabled=channels_enabled,
            claude_code=claude_code,
            langalpha_doc_enabled=langalpha_doc_enabled,
            **({"reads_only": True, "show_widget_enabled": False} if saves_nothing else {}),
        )
        part_vars = (
            part_prompt_vars(part_build, taken=dict.fromkeys(own, "the agent"))
            if part_build is not None
            else {}
        )
        return get_loader().get_system_prompt(**own, **part_vars)

    def _get_tool_summary(
        self, mcp_registry: MCPRegistry, *, servers: frozenset[str] | None = None, tools: Any = None
    ) -> str:
        return build_tool_summary_from_registry(
            mcp_registry, mode=self.config.mcp.tool_exposure_mode, servers=servers, tools=tools
        )

    def build(
        self,
        sandbox: Sandbox,
        mcp_registry: MCPRegistry,
        additional_subagents: list[dict[str, Any]] | None = None,
        background_timeout: float = 300.0,
        checkpointer: Any | None = None,
        session: Any | None = None,
        llm: Any | None = None,
        operation_callback: Any | None = None,
        background_registry: BackgroundTaskRegistry | None = None,
        namespace_owner: Any | None = None,
        user_profile: dict | None = None,
        thread_id: str | None = None,
        workspace: Workspace | None = None,
        on_agent_md_write: Any | None = None,
        store: Any | None = None,
        on_signed_url: Any | None = None,
        vault_secrets: dict[str, str] | None = None,
        vault_refresh: Callable[[], Awaitable[Mapping[str, str] | None]] | None = None,
        user_id: str | None = None,
        owner_id: str | None = None,
        own_data: bool = True,
        user_data_counts: dict[str, Any] | None = None,
        tool_summary: str | None = None,
        disable_subagents: bool = False,
        direct_mcp: DirectToolSet | None = None,
        part_inputs: Mapping[str, Any] | None = None,
        turn_context: TurnContext | None = None,
        project: ProjectContext | None = None,
        role: AgentRole = "analyst",
        harness_blocks: Mapping[str, str | None] | None = None,
        subagent_switch: SubagentSwitchReader | None = None,
        window_coverage: WindowCoverage | None = None,
        cancel_notices: CancelNotices | None = None,
        computers: ComputerReach | None = None,
        claude_code_launcher: "Callable[..., Launcher] | None" = None,
        thread_history: HistoryFiles | None = None,
        transcript_origin: TranscriptOrigin | None = None,
        member_context: MemberContext | None = None,
        tool_ceiling: ToolCeiling | None = None,
        attended: bool = True,
        memory_refusals: Mapping[str, str] | None = None,
        computer_watch: ComputerWatch | None = None,
    ) -> Any:
        """Create a deepagent with PTC pattern capabilities.

        Key non-obvious parameters:
            attended: Whether someone sits in the thread to answer the agent
                and take what it sets for later. False builds no
                ``AskUserQuestion`` and no wakeups, and its prompt names
                neither, and keeps every command in the turn (``HandOff``
                ``background`` false: ``run_in_background`` is refused and a
                command still running at its wait is stopped): a
                conversation many people call in turn, where the one whose
                call a turn answers is gone once it ends.
            computer_watch: What the turn does when its computer stops
                answering (``ComputerUnreachableStopMiddleware``). None for a
                build that runs without one.
            memory_refusals: The memory tiers (``user``, ``workspace``,
                ``bot``, ``open_work``) and the ``agent_md`` this turn may read
                and not save to, through the file
                tools or the file mount, each with what a save is told. The
                turn's bot, whose own tier the build mounts, comes from its
                scope (``parts.bot_memory``).
            tool_ceiling: The most this turn's main agent and every subagent
                it starts may use (``ToolCeiling``); None is no limit. The
                servers it and the turn's parts scope leave the turn
                (``turn_reach``) are neither listed nor callable. One that
                saves nothing also builds no subagents, scratchpad or
                transcript pointer, is unattended, and keeps the harness's
                own writes off the computer (``SandboxBackend``).
            disable_subagents: Build the agent WITHOUT the subagent machinery
                (no Task/TaskOutput tools, no SubAgentMiddleware) — the
                structural recursion gate for synthetic notification turns.
            namespace_owner: Writer fence for background-subagent checkpoint
                namespaces (acquire_task_ns/release_task_ns, e.g. the run's
                WriterGuard). None = no fence (single-writer deployment).
            thread_id: First 8 chars used as thread directory name under
                ``.agents/threads/{id}/``.
            user_id: The turn's sender: whose commands, wakeups, approvals
                and Claude Code session these are.
            owner_id: The workspace's owner, the first component of the
                memory-namespace tuples and whose files the file tools mount.
                Without one, memory is disabled entirely rather than falling
                back to a shared namespace that would cross-pollinate
                unauthenticated sessions.
            own_data: Whether the build may use the sender's own data (their
                memory, profile and automation files, workflows, chat
                apps). False where other people read what the agent says and
                steer it, as in a shared workspace.
            on_agent_md_write: Invalidates the Session's agent.md cache on write
                and records the write's last-writer stamp.
            turn_context: What this turn knows about itself (when the previous
                one ran, the surface it arrived on and that surface's delivery
                rules, the zone its clock is stamped in), for the turn anchor
                row. None for a context-free build such as thread maintenance.
            project: The workspace folder this turn runs in. Passed rather
                than read from the ambient context because the build happens
                before the run's own task binds it.
            role: The Chief of Staff gets its role section and its
                coordination tools, which subagents never see, and only the
                subagents listed for its role (``SubagentDefinition.roles``).
            harness_blocks: The baseline blocks this build's role adds, keyed
                by kind (see ``HARNESS_BLOCKS``), each the text its read
                returned before the build, or None when that read did not
                answer, which the baseline takes as a hole to read again.
            subagent_switch: Reads the user's subagent switch for this
                thread, fresh on every call. None for a build with no thread
                row to read (thread maintenance, a synthetic turn), which
                leaves subagents as built. It never changes the tools or the
                prompt: it adds a history row and refuses launches instead.
            window_coverage: Asks the server whether turn slices hold the
                runs the main agent's window would trim from its checkpoint
                (see ``compaction.window``). None for a build with no server
                behind it, which never trims.
            cancel_notices: The user's cancels of wakeups on this thread,
                read before every call. None for a build with no thread row
                to read, which tells the agent of none.
            computers: The other computers the main agent's own Bash,
                ExecuteCode and file tools take a ``computer`` to run on: the
                user's, for the Chief of Staff, and the shared workspaces' a
                bot is seated in, for a bot in either role. The host decides
                which. None leaves every tool on this computer.
            claude_code_launcher: Where a Claude Code CLI runs, given the
                sandbox and what admission let it run on (``Admitted``): the
                turn's (``claude_code_admitted``), or its subagents' Claude
                Code pins' on a turn of another model (``claude_code_pins``);
                the server picks it, and the token it signs in with.
            thread_history: The thread's own transcript, served to the file
                tools in process where what serves the computer's past threads
                leaves this thread out (a thread kept private in a shared
                workspace); the agent's transcripts are saved and pointed at
                there. Its subagents share it, as they share the computer's.
            transcript_origin: A snapshot fork's turns before its own, whose
                files are in the transcripts of the chats it was forked from:
                the server reads them with the thread, and every pointer the
                main agent's compaction writes names them there.
            member_context: In a shared workspace whose member's organization
                lets their own context reach it, the member this turn is for:
                the main agent alone is given their answer preferences and
                memory index on their messages (``MemberContextMiddleware``).
                None for every other build.
            part_inputs: What the server made for this turn for each
                installed part, by part name, handed to that part as it is.
                Injected rather than made by the part from the turn's ids, so
                a build with no server behind it can hand in its own.

        Returns:
            Configured BackgroundSubagentOrchestrator wrapping the deepagent.
        """
        saves_nothing = tool_ceiling is not None and tool_ceiling.saves_nothing
        if saves_nothing:
            disable_subagents, attended = True, False
        turn = turn_model(self.config, llm, self.llm, background=False)
        claude_code = isinstance(turn.client, ClaudeCodeTarget)
        # Where a Claude Code CLI here runs and what it signs in with: the
        # turn's own, else its subagents' Claude Code pins' on a turn of
        # another model.
        claude_code_cli = self.config.claude_code_admitted if claude_code else self.config.claude_code_pins
        if claude_code_cli is not None and claude_code_launcher is None:
            raise RuntimeError("a Claude Code CLI needs a claude_code_launcher")

        # Freeze current time for this request (refreshes on each new query)
        request_time = datetime.now(tz=UTC)
        timezone_str = turn_context.timezone if turn_context else None
        current_time = format_current_time(request_time, timezone_str)

        # Compute short thread ID for thread-scoped storage
        short_thread_id = thread_id[:8] if thread_id else ""
        # A wakeup belongs to a thread, so a build outside one has none.
        wakeups_on = attended and bool(thread_id) and self.config.feature_enabled("wakeups")

        preview_owner = project.workspace_id if project else None
        backend = SandboxBackend(
            sandbox,
            operation_callback=operation_callback,
            preview_owner=preview_owner,
            history=thread_history,
            transcript_origin=transcript_origin,
            saves_nothing=saves_nothing,
        )
        # The one workspace root this build uses, read off the live computer
        # root plus the turn's folder rather than the config default.
        workspace_layout = sandbox.workspace(project)
        # The scratchpad is named after its thread, so a build with no thread
        # gets neither the prompt section nor the folder.
        scratchpad = (
            ThreadScratchpad.resolve(self.config, workspace_layout.workspace, thread_id)
            if not saves_nothing
            else None
        )

        # Memory is opt-in: disabled entirely when identity is missing rather
        # than falling back to a shared namespace that would cross-pollinate
        # unauthenticated sessions. The workspace comes from the project: the
        # session is per computer and several workspaces share it, so its own
        # id names whichever one acquired it first. It is the one the turn
        # works for (Home, for a Home turn in its stand-in); the folder's own
        # id is what commands and transcripts are found by on its computer.
        workspace_id_for_memory = project.owner_id if project else None
        folder_workspace_id = project.workspace_id if project else None
        # A shared workspace's knowledge bases are its holder's, open as its
        # organization grants them, as the Drive reaches them for it: not as
        # the sender set their own Drive.
        kb_flags = self.config.features if own_data else self.config.holder_features
        gates = resolve_identity_gates(
            store=store,
            user_id=owner_id,
            own_data=own_data,
            workspace_id=workspace_id_for_memory,
            disable_subagents=disable_subagents,
            channels=channel_gateway_configured(),
            drive=(
                self.config.feature_enabled("drive")
                if own_data else knows_kb(kb_flags) or self.config.holder_drive
            ),
        )
        # ``teams`` is on exactly when the user's account has an organization,
        # and with it the Drive's team and organization spaces.
        drive_shared = gates.drive and self.config.feature_enabled("teams")
        # Every member of an organization with the knowledge base reaches its
        # organization's, made on the first listing, and so does a shared
        # workspace's holder.
        drive_view = DriveView(
            personal=gates.drive,
            shared=drive_shared or (gates.workspace_drive and self.config.holder_drive),
            knowledge=(drive_shared or gates.workspace_drive) and knows_kb(kb_flags),
        )
        if store is not None and not gates.memory:
            logger.warning(
                "memory disabled due to missing identity",
                user_id_present=bool(owner_id),
                workspace_id_present=bool(workspace_id_for_memory),
            )

        # Who this turn writes for: a new automation's defaults, for the
        # file tools and for a save through the file mount alike. With the
        # turn's ceiling taking Bash off, no agent of the turn binds it, the
        # main agent included (``CeilingPlan.cap``).
        bash_off = "bash" in sets_off(tool_ceiling)
        bot = agent_parts.bot_memory() if gates.memory else None
        if bot is not None:
            memory_refusals = bot.refusals(memory_refusals)
        agent_md = agent_md_for(role)
        call_context = CallContext(
            workspace_id=workspace_id_for_memory,
            thread_id=thread_id,
            timezone=turn_context.tool_timezone if turn_context else None,
            no_bash=(
                *(("main",) if bash_off else ()),
                *(
                    name
                    for name, defn in turn_roster(self.config.subagents).definitions.items()
                    if bash_off or "bash" not in defn.tools
                ),
            ),
            bot_id=bot.bot_id if bot is not None else None,
            memory_refusals=dict(memory_refusals) if memory_refusals else None,
        )
        # Past threads the file tools read in process, on a machine no file
        # mount ever serves; where one may, its links show them instead.
        history = None if sandbox.mounts_livefs else sandbox.history
        history_routes = history.routes(backend) if history is not None else []
        if thread_history is not None:
            history_routes = [*history_routes, *thread_history.routes(backend)]
        filesystem_backend, baseline_store_sources = build_filesystem_backend(
            backend=backend,
            gates=gates,
            store=store,
            user_id=owner_id,
            workspace_id=workspace_id_for_memory,
            layout=workspace_layout,
            call=call_context,
            history_routes=history_routes,
            bot=bot,
        )
        filesystem_backend = refusing(filesystem_backend, memory_refusals)

        # No member's memory is on a shared workspace's computer: its folder
        # is closed to every agent of the turn, so nothing left on the disk
        # there passes for one (``MembersClosed``). It reads nothing from the
        # store, so it closes the folder when the store is down too.
        if not own_data:
            filesystem_backend = close_members(
                filesystem_backend, store=store, sandbox=backend, layout=workspace_layout
            )

        # A member's own context never rides a Claude Code turn, whose
        # runtime takes no per-call context: no block to add, no read to fill
        # back in.
        if claude_code:
            member_context = None
        # A shared workspace member's own memory, read-only to the main
        # agent's own file tools on their turn alone, every entry under an
        # alias; every other tool, a subagent's among them, is built over
        # ``filesystem_backend``, which does not have it.
        member_mount = (
            member_memory(
                member_context,
                store=store,
                files=filesystem_backend,
                sandbox=backend,
                layout=workspace_layout,
                operation_callback=operation_callback,
                agent_md=agent_md,
            )
            if member_context is not None and store is not None
            else None
        )

        # The folders only the file tools reach, which Bash and code refuse.
        file_tools_only = (
            *((SandboxLayout.CHANNELS_DIR,) if gates.channels else ()),
            *((WorkspaceLayout.MEMBERS_DIR,) if not own_data else ()),
        )

        # The main agent's Bash and ExecuteCode hand a command still running at
        # their wait to the thread, which needs the host's command ledger and a
        # thread, a user and a workspace to record it under; without them a
        # call waits until its command ends, as a subagent's does.
        away = turn_context.home_away if turn_context else None
        hand_off = (
            HandOff(
                thread_id=thread_id,
                user_id=str(user_id),
                # A command runs, and is found again, on the computer the
                # folder is on.
                workspace_id=folder_workspace_id,
                wakeups=wakeups_on,
                # An unattended turn's commands stay in it: nothing may run on
                # to report after the turn, to someone gone once it ends.
                background=attended,
                # In Home's stand-in, the log stays on the stand-in's
                # computer, which Home's later turns reach by name.
                **(
                    {
                        "computer": away.cloud_name,
                        "computer_id": away.cloud_computer_id,
                        "whole": True,
                    }
                    if away
                    else {}
                ),
            )
            if host().commands is not None and thread_id and user_id and folder_workspace_id
            else None
        )

        _bg_registry = background_registry or BackgroundTaskRegistry()

        # What the main agent's next model call takes in. Without subagents
        # there is no TaskOutput to read a task report's result with, nor a
        # task to resume, so only steers are taken in. A Claude Code turn
        # takes the other reports in either way (a command's end, a wakeup,
        # an alert), which its tool hook hands Claude mid-turn, and resumes
        # only as it opens.
        steer_kinds = (
            ("report", "steer") if claude_code and disable_subagents
            else ("steer",) if disable_subagents
            else ("report", "steer", "resume")
        )
        # What cuts a command's wait short for each: what its next model call
        # would take in.
        main_wake = (
            ThreadWake(_bg_registry, thread_id, steer_kinds) if thread_id and attended else None
        )
        task_wake = TaskWake(_bg_registry)

        # The servers this turn may call, None for every one the registry
        # holds; a subagent reaches no further (``SubagentCompiler``).
        server_reach = turn_reach(registry_servers(mcp_registry), tool_ceiling)
        # The sets the turn's ceiling takes off. With code among them, a
        # script Bash runs reaches no server (``shell_reach``).
        tool_sets_off = sets_off(tool_ceiling)
        code_on = "execute_code" not in tool_sets_off
        bash_servers = shell_reach(server_reach, code=code_on)
        # The registry's tools, read once, for the summaries of the build and
        # of its subagents.
        registry_tools = cache(partial(read_registry_tools, mcp_registry))

        # Create the execute_code tool for MCP invocation. The builders are
        # kept for the subagents, which get their own: theirs wait until a run
        # ends, and one limited to some servers gets a copy of its own.
        code_tool = partial(
            create_execute_code_tool,
            backend,
            mcp_registry,
            allowed_servers=server_reach,
            thread_id=short_thread_id,
            session=session,
            call_context=call_context,
            file_tools_only=file_tools_only,
        )
        execute_code_tool = code_tool(hand_off=hand_off, wake=main_wake)

        # Create the Bash tool for shell command execution
        shell_tool = partial(
            create_execute_bash_tool,
            backend,
            allowed_servers=bash_servers,
            thread_id=short_thread_id,
            session=session,
            call_context=call_context,
            file_tools_only=file_tools_only,
        )
        bash_tool = shell_tool(hand_off=hand_off, wake=main_wake)
        # A subagent already runs in the background, so its calls wait for
        # their commands instead of handing them off: nothing reports back to
        # a subagent that may have finished.
        sub_code_tool = code_tool(wake=task_wake)
        sub_bash_tool = shell_tool(wake=task_wake)

        # What the installed parts add to every agent of the build. A set
        # with no place follows the agent's own shared tools, or, when
        # main-only, binds after the subagent snapshot further down; a set
        # at a named place binds where that place is.
        workspace_id = project.workspace_id if project else ""
        part_build = ToolBuild(
            feature_enabled=self.config.feature_enabled,
            filesystem_backend=filesystem_backend,
            role=role,
            own_data=own_data,
            thread_id=thread_id,
            user_id=str(user_id) if user_id else None,
            # The user's own computers alone: a send's files name no other.
            computers=(
                computers
                if role == "chief_of_staff" and computers is not None and computers.user_computers
                else None
            ),
            tasks=_bg_registry,
            wakeups=wakeups_on,
            sandbox=backend,
            workspace_id=workspace_id,
            on_signed_url=on_signed_url,
        )
        given_tool_sets = [
            (
                part.name,
                part.tool_sets(
                    replace(part_build, inputs=(part_inputs or {}).get(part.name))
                ),
            )
            for part in installed_parts()
            if part.tool_sets is not None
        ]
        # A subagent asks for a set by name, so two of one name would leave
        # which one it binds to the order of the parts.
        merge_by_part(
            "tool set",
            (
                (name, {tool_set.name: tool_set})
                for name, tool_sets in given_tool_sets
                for tool_set in tool_sets
            ),
        )
        part_tool_sets: list[ToolSet] = []
        main_only_tool_sets: list[ToolSet] = []
        placed_tool_sets: dict[str, list[ToolSet]] = {place: [] for place in PLACES}
        for part_name, tool_sets in given_tool_sets:
            for tool_set in tool_sets:
                _check_tool_set(part_name, tool_set)
                if tool_set.place:
                    placed_tool_sets[tool_set.place].append(tool_set)
                elif tool_set.main_only:
                    main_only_tool_sets.append(tool_set)
                else:
                    part_tool_sets.append(tool_set)
        # Whether a part binds the agent ``schedule_wakeup``, which the profile
        # block's steering points to only where the agent has it.
        wakeup_tool_bound = any(
            tool.name == WAKEUP_TOOL_NAME
            for _, tool_sets in given_tool_sets
            for tool_set in tool_sets
            for tool in tool_set.tools
        )

        direct_tools = list(direct_mcp.tools) if direct_mcp is not None else []
        if server_reach is not None:
            direct_tools = [
                tool
                for tool in direct_tools
                if (direct_tool_meta(tool) or {}).get("server") in server_reach
            ]
        # Per-user registry under the turn's ceiling and scope, as a slash
        # command's detection reads it: this build's feature gate (the
        # registry default only applies the system gate), builtin disables,
        # user skills, and the skills of servers the agent cannot call. A
        # server is the agent's through its code, or its direct tools where
        # the ceiling takes code off, as a subagent's is through its code
        # alone (``SubagentCompiler``).
        skill_registry, withheld = turn_skill_registry(
            self.config,
            tool_ceiling,
            reach=server_reach,
            connected=mcp_registry.connectors.keys() if mcp_registry is not None else (),
            direct_tools=direct_tools,
        )
        # RunWorkflow is skill-gated: the run-workflow skill hides the tool from
        # model requests until the agent reads its SKILL.md. Drop the skill on
        # any build that registers no tool for it to gate.
        if not gates.workflow_tool:
            skill_registry.pop("run-workflow", None)
        if user_profile:
            # Read before the parts withhold any skill below: what a part adds
            # here follows the user's switches, not which tools this turn bound.
            added = profile_at_build(user_profile, skill_registry)
            if added:
                user_profile = {**user_profile, **added}
        # The skills the installed parts have no use for in this build, such
        # as a guide to tools this turn did not bind.
        skill_build = SkillBuild(direct_tools=tuple(direct_tools))
        for part in installed_parts():
            if part.withheld_skills is not None:
                for name in part.withheld_skills(skill_build):
                    skill_registry.pop(name, None)
        # What the build binds under the turn's ceiling, worked out once: the
        # main agent's sets, which its prompt and rows describe, the tools of
        # the sets above it, which neither it nor the subagents' snapshot of
        # its tools binds, and the cap every subagent takes.
        ceiling = CeilingPlan.plan(
            tool_ceiling,
            own_tools={"execute_code": [execute_code_tool], "bash": [bash_tool]},
            given=(tool_set for _, tool_sets in given_tool_sets for tool_set in tool_sets),
            skills=skill_registry,
        )

        # The tools the main agent and its subagents share. Each binds its own
        # ExecuteCode and Bash ahead of them: the main agent's hand off, a
        # subagent's wait (sub_code_tool, sub_bash_tool).
        shared_tools: list[Any] = []
        for tool_set in placed_tool_sets[LEAD]:
            shared_tools.extend(tool_set.tools)

        # Create custom filesystem tools (override deepagents middleware tools).
        # `filesystem_backend` is the composite when a store is wired; otherwise
        # it's the plain sandbox backend. Tools see a uniform rich-method
        # surface either way.
        read_file, write_file, edit_file = create_filesystem_tools(
            filesystem_backend,
            operation_callback=operation_callback,
            record_creators=True,
            agent_md=agent_md,
        )
        search_tools = [
            create_glob_tool(filesystem_backend),  # overrides middleware glob
            create_grep_tool(filesystem_backend),  # overrides middleware grep
        ]
        filesystem_tools = [
            read_file,  # overrides middleware read_file
            write_file,  # overrides middleware write_file
            edit_file,  # overrides middleware edit_file
            *search_tools,
        ]
        shared_tools.extend(filesystem_tools)
        # A subagent's own Read, Write and Edit, which save no memory. Glob
        # and Grep never write, so they are shared.
        subagent_filesystem_tools = [
            *create_filesystem_tools(
                for_subagent(filesystem_backend, memory_refusals),
                operation_callback=operation_callback,
                record_creators=True,
                agent_md=agent_md,
            ),
            *search_tools,
        ]

        # WebSearch and WebFetch, from the installed part that gives them;
        # with none the build binds no web tool and ``web`` binds nothing.
        # ``search_tool`` is kept for a subagent set to another provider or
        # depth.
        web = web_tools() if ceiling.web else None
        search_tool = web.search if web is not None else None
        web_main_tools: list[Any] = []
        if web is not None:
            web_main_tools = [
                web.search(provider=self.config.search_api, depth=self.config.search_depth),
                web.fetch(),
            ]
        shared_tools.extend(web_main_tools)

        # Site-crawl tools: experimental opt-in feature, further
        # tier-gated at resolve time. The factory returns [] when the crawl
        # provider's API key is unset.
        crawl_tools: list[Any] = []
        if self.config.feature_enabled("site_crawl") and web is not None:
            crawl_tools = list(web.crawl(filesystem_backend))
            shared_tools.extend(crawl_tools)

        # The parts' shared sets with no place, after the agent's own shared
        # tools.
        for tool_set in part_tool_sets:
            shared_tools.extend(tool_set.tools)

        # --- Build shared middleware (for both main agent and subagents) ---
        shared_middleware: list[Any] = []

        # Holds a call that may run on the computer until the host has
        # brought its synced files up to date, which a turn's first model
        # call does not wait for. The tools named here reach only the
        # server; the rest are named where they are built.
        asset_gate = AssetGateMiddleware(sandbox.assets, workspace_id=workspace_id or None)
        for tool_set in placed_tool_sets[LEAD]:
            if tool_set.free_of_computer:
                asset_gate.free_of_computer(tool_set.free_of_computer)
        if web_main_tools:
            asset_gate.free_of_computer(tool.name for tool in web_main_tools)
        for tool_set in part_tool_sets:
            asset_gate.free_of_computer(tool_set.free_of_computer)

        leak_detection = LeakDetectionMiddleware(
            mcp_servers=self.config.mcp.servers,
            vault_secrets=vault_secrets,
            vault_refresh=vault_refresh,
        )
        shared_middleware.extend(
            [
                # First so a stop fires before any per-boundary work below;
                # shared placement gives subagent lanes the same gate. Inert
                # unless the server installed a gate state for the lane.
                CreditGateMiddleware(),
                # Ahead of every tool wrapper below, so a call it refuses as
                # a repeat reaches none of them.
                RepeatCallGuardMiddleware(),
                # Outside the error handler below, which would turn its stop
                # back into a tool result.
                ComputerUnreachableStopMiddleware(
                    sandbox,
                    computer_id=getattr(session, "computer_id", None),
                    stop=turn_context is not None and turn_context.unwatched,
                    watch=computer_watch,
                ),
                ToolArgumentParsingMiddleware(),
                ComputerArgumentGuardMiddleware(),
                ProtectedPathMiddleware(
                    denied_directories=self.config.filesystem.denied_directories,
                    denied_patterns=(LANGALPHA_CONFIG_SPELLINGS,),
                ),
                CodeValidationMiddleware(),
                ToolErrorHandlingMiddleware(),
                leak_detection,
                ToolResultNormalizationMiddleware(),
                # Inside every wrapper above that can refuse a call, so a
                # refusal answers at once, and outside the ones below that
                # reach the computer for a call they let through.
                asset_gate,
            ]
        )

        shared_middleware.append(
            FileOperationMiddleware(
                on_agent_md_write=on_agent_md_write,
                # The workspace root: the hook fires on ``agent.md``, which
                # lives in the folder, and a path measured from the computer
                # root keeps the folder name in front of it.
                work_dir=workspace_layout.workspace,
                thread_id=thread_id,
            )
        )
        # Shared placement gives subagents provenance coverage too. The leak
        # detector's redactor scrubs secrets from snippets the content-only scan
        # never sees (provenance fingerprints the raw result/artifact).
        shared_middleware.append(
            ProvenanceMiddleware(
                redactor=leak_detection.redact,
                refresh=leak_detection.refresh,
                sandbox_root=sandbox.working_dir,
                user_id=user_id,
            )
        )

        # The computer's own skills folder: the sync delivers to it under the
        # live root, which a root the deployment default does not name moves.
        skill_sources = (
            [f"{sandbox.layout.skills}/"] if self.config.skills.enabled else []
        )

        known_skills: dict[str, Any] = {}
        if backend.skills_manifest and backend.skills_manifest.get("skills"):
            known_skills = {
                name: SkillMetadata(**meta)
                for name, meta in backend.skills_manifest["skills"].items()
            }

        # What the installed parts render into the prompt, read off the
        # registry once their skills are withheld.
        part_build_prompt = PromptBuild(
            feature_enabled=self.config.feature_enabled,
            main_agent=True,
            skills=frozenset(skill_registry),
            tool_sets=ceiling.kept,
        )
        # The chart-annotation skill no longer gates its tools, but its switch
        # still does: a user who turned it off, or the plugin that ships it,
        # gets neither the tools (their set names the skill) nor the prompt
        # line naming them.
        chart_annotation = "chart-annotation" in skill_registry
        # Its prompt section names the skill's pages, which a build without
        # skills, or a user who switched the skill off, has no copy of.
        langalpha_doc = self.config.skills.enabled and "langalpha-doc" in skill_registry
        # Subagents never bind the annotation tools (see where they are
        # appended), so neither their manifest nor a preload may offer the
        # guide to them.
        withheld_from_subagents = subagent_withheld_skills()
        subagent_skill_registry = {
            name: skill
            for name, skill in skill_registry.items()
            if name not in withheld_from_subagents
        }

        # One per stack rather than one shared instance, because the two stacks
        # differ in the one skill above. Both freeze the manifest into their
        # baseline rather than appending it per call.
        skills_middleware = partial(
            SkillsMiddleware,
            backend=backend,
            sources=skill_sources,
            known_skills=known_skills,
            skill_dirs=self.config.skills.local_skill_dirs(),
            # A shipped skill the registry does not know reaches the manifest
            # through the filesystem scan, which only this set keeps it out of.
            disabled_skills=self.config.disabled_skills | withheld,
        )
        skill_loader_middleware = skills_middleware(
            skill_registry=skill_registry, inject_manifest=False
        )
        subagent_skill_middleware = skills_middleware(
            skill_registry=subagent_skill_registry, inject_manifest=False
        )

        # --- Build main-only middleware (NOT passed to subagents) ---
        main_only_middleware: list[Any] = []

        # Must be first: steering context must be visible before any other
        # middleware, and its tool hook must wrap the Task interceptor so a
        # resume it calls settles on that call's result.
        steering = SteeringMiddleware(
            report_inbox=_bg_registry.report_inbox, kinds=steer_kinds
        )
        main_only_middleware.append(steering)

        # How to answer the comments a send carries, after the steering, whose
        # message a send mid-turn arrives in.
        comment_guidance = CommentGuidanceMiddleware(drawing=chart_annotation)
        main_only_middleware.append(comment_guidance)

        # The user's cancels of wakeups the agent set, after the steers that
        # reached this call. Whether or not wakeups are on, so the row saying
        # they were turned off arrives.
        if cancel_notices is not None:
            main_only_middleware.append(WakeupCancelNoticeMiddleware(cancel_notices))

        # After steering, so a steer and a flip sent together reach the
        # model in that order, with the operator-role row last. Its tool hook
        # wraps BackgroundSubagentMiddleware (the one Task interceptor) and the
        # tool node (RunWorkflow), so a refused launch starts nothing; the
        # outer wrappers only parse, normalize and record, as for any result.
        if subagent_switch is not None and not disable_subagents:
            main_only_middleware.append(SubagentSwitchMiddleware(subagent_switch))

        # Consent is re-read per call, inside the guards the installed parts
        # put around the turn's direct tools, each handed what the server made
        # for its part this turn.
        direct_guards: tuple[Any, ...] = ()
        if direct_tools:
            direct_guards = tuple(
                _direct_tool_guard(part.name, guard)
                for part in installed_parts()
                if part.direct_tool_guards is not None
                for guard in part.direct_tool_guards(
                    DirectToolBuild(
                        tools=tuple(direct_tools),
                        inputs=(part_inputs or {}).get(part.name),
                    )
                )
            )
        main_only_middleware.extend(direct_tool_middleware(direct_mcp, direct_guards))

        # Recursion gate: no subagents compiled, a <subagents> block that says
        # "No sub-agents configured.", no Task tool below.
        subagents: list[dict[str, Any]] = []
        if not disable_subagents:
            compiler = subagent_compiler(
                self.config,
                sandbox=sandbox,
                mcp_registry=mcp_registry,
                execute_code=sub_code_tool,
                bash=sub_bash_tool,
                filesystem=subagent_filesystem_tools,
                web=list(web_main_tools),
                added={tool_set.name: list(tool_set.tools) for tool_set in part_tool_sets},
                search_tool=search_tool,
                sandbox_tools=lambda allowed, *, sets_aside: [
                    code_tool(allowed_servers=allowed, wake=task_wake if sets_aside else None),
                    shell_tool(allowed_servers=allowed, wake=task_wake),
                ],
                turn_context=turn_context,
                user_profile=user_profile,
                user_data_counts=user_data_counts,
                current_time=current_time,
                thread_id=short_thread_id,
                project=project,
                sources=baseline_store_sources,
                skills=subagent_skill_middleware.build_manifest,
                skill_registry=subagent_skill_registry,
                scratchpad=scratchpad.folder if scratchpad is not None else None,
                model=turn.role_label,
                prompt_vars={**gates.prompt_vars(), "bot_in_home": bot is not None and bot.in_home},
                shared=not own_data,
                drive=drive_view,
                ceiling=ceiling,
                reach=server_reach,
                registry=registry_tools,
            )
            subagents = create_subagents(turn_roster(self.config.subagents), compiler, role)
            subagents.extend(additional_subagents or [])

        background_middleware = BackgroundSubagentMiddleware(
            timeout=background_timeout,
            subagent_types=frozenset(spec["name"] for spec in subagents),
            enabled=not disable_subagents,
            registry=_bg_registry,
            checkpointer=checkpointer,
            namespace_owner=namespace_owner,
            run_on=run_on_by_type(
                subagents, default_model=turn.role_client, models=self.config.subagent_models,
                claude_code=claude_code_cli,
            ),
            task_models=self.config.task_models,
        )
        main_only_middleware.append(background_middleware)
        if not disable_subagents:
            shared_tools.extend(background_middleware.tools)

        ask_user_middleware = AskUserMiddleware()
        if attended:
            main_only_middleware.append(ask_user_middleware)

        # Holds the plan UpdatePlan resolves its ``advance`` against, and
        # checks in when a running step stops moving. Wraps no tool call, so
        # it sits clear of the steering and Task interceptor chain above.
        # Main agent only, as is the tool (bound below): a subagent's steps
        # show under its own card.
        # Off, a plan an earlier turn left is taken away instead, so nothing
        # lists one the agent can no longer move.
        plan_on = self.config.feature_enabled("agent_plan")
        plan_state = (
            PlanStateMiddleware(continues=bool(turn_context and turn_context.continues_request))
            if plan_on
            else PlanOffMiddleware()
        )
        main_only_middleware.append(plan_state)
        # After a final answer that left plan steps unfinished, one silent call
        # to mark what was done, unless something will report back to the
        # thread and bring the agent to the plan later. Needs the thread, and
        # a host that lists what is pending in it. Mounted by the turn-end
        # guard below.
        plan_close_out = (
            PlanCloseOutMiddleware.for_thread(
                str(thread_id),
                str(user_id) if user_id else None,
                analysts=role == "chief_of_staff",
            )
            if plan_on and thread_id
            else None
        )
        if attended:
            shared_tools.extend(ask_user_middleware.tools)
        # A subagent's own calls wait at the gate it shares; starting one,
        # reading its result and asking the user reach only the server.
        asset_gate.free_of_computer(
            tool.name for tool in (*background_middleware.tools, *ask_user_middleware.tools)
        )

        tools: list[Any] = [execute_code_tool, bash_tool, *shared_tools]
        if member_mount is not None:
            tools = member_mount.over(tools)

        def tools_on(target: ComputerTarget) -> dict[str, Any]:
            """The machine tools over another computer's session. Each command
            is still this thread's, so it hands off to it, where the computer
            lets one move to the background; the mount serves it the
            computer's root, which is no workspace's folder."""
            # None of its workspaces is the turn's own.
            elsewhere = refusals_in(memory_refusals, here=False)
            there = SandboxBackend(target.sandbox, operation_callback=operation_callback)
            there_call = CallContext(
                workspace_id=None,
                thread_id=thread_id,
                timezone=call_context.timezone,
                memory_refusals=elsewhere,
            )
            machine = {
                "thread_id": short_thread_id,
                "session": target.session,
                "call_context": there_call,
                "file_tools_only": file_tools_only,
                "hand_off": (
                    replace(
                        hand_off,
                        computer=target.name,
                        computer_id=target.computer_id,
                        background=hand_off.background and target.background,
                    )
                    if hand_off is not None
                    else None
                ),
                # A wait cut short hands its command off, which a computer
                # whose commands stay in the call has no room for.
                "wake": main_wake if target.background else None,
            }
            built = [
                create_execute_code_tool(there, mcp_registry, allowed_servers=server_reach, **machine),
                create_execute_bash_tool(there, allowed_servers=bash_servers, **machine),
                *create_filesystem_tools(
                    refusing(there, elsewhere),
                    operation_callback=operation_callback,
                    agent_md=agent_md,
                ),
                create_glob_tool(there),
                create_grep_tool(there),
            ]
            return {tool.name: tool for tool in built}

        # The main agent's own, wherever the host gave a reach (the Chief of
        # Staff's, and a seated bot's in either role): a subagent's tools
        # stay on this computer.
        reach = computers
        if reach is not None:
            computer_tools = ComputerTools(reach, tools_on, sandbox)
            tools = [
                computer_tools.wrap(tool) if tool.name in REACHABLE_TOOLS else tool
                for tool in tools
            ]
            if reach.user_computers:
                # Its words name the user's computers alone.
                tools.append(create_copy_file_tool(reach))

        for part in installed_parts():
            if part.main_middleware is not None:
                main_only_middleware.extend(part.main_middleware(part_build))

        # The roster the baseline freezes into <mcp-servers>. Prefer the
        # session-cached summary (precomputed once per session in the
        # WorkspaceManager) so the hot path never recomputes it; fall back to
        # computing from the registry for callers without a cached summary
        # (tests, the SessionProvider path). Resolved to a string here rather
        # than read live at the turn boundary: a source that answers None
        # marks the epoch incomplete, and a build with no session cache would
        # then rebuild the block on every turn.
        # Every server on the roster is reached through ExecuteCode, so a
        # turn above whose ceiling it sits has none to list; one that reaches
        # fewer servers than the registry holds lists its own.
        if not ceiling.code:
            tool_summary = ""
        elif server_reach is not None or tool_summary is None:
            tool_summary = self._get_tool_summary(
                mcp_registry, servers=server_reach, tools=registry_tools()
            )
        # The roster the baseline freezes into <subagents>, resolved here for
        # the same reason. Not the static prompt: a user's edit to their own
        # subagent, or a request naming the ones it runs, would move the
        # cached prefix there.
        subagent_roster = format_subagent_summary(subagents)

        eviction_dir = (
            WorkspaceLayout.large_results_subdir(short_thread_id)
            if short_thread_id
            else WorkspaceLayout.LARGE_TOOL_RESULTS_DIR
        )

        render_prompt = partial(
            self._build_system_prompt,
            turn.guidance,
            thread_id=short_thread_id,
            memory_enabled=gates.memory,
            **gates.prompt_vars(),
            drive=drive_view,
            plan_enabled=plan_on,
            web_enabled=bool(web_main_tools),
            bash_enabled=ceiling.bash,
            code_enabled=ceiling.code,
            crawl_enabled=bool(crawl_tools),
            scratchpad_enabled=scratchpad is not None,
            direct_tool_summary=direct_tool_summary(direct_tools, sandbox=ceiling.code),
            workspace=workspace_layout,
            legacy_layout=bool(project is not None and project.layout_origin == 3),
            role=role,
            channels_enabled=gates.channels,
            claude_code=claude_code,
            langalpha_doc_enabled=langalpha_doc,
            part_build=part_build_prompt,
            ask_user_enabled=attended,
            saves_nothing=saves_nothing,
            bot=bot,
        )
        # Read once: the baseline freezes this value per epoch, and the
        # prompt is sent with the frozen one (FrozenPromptMiddleware).
        files_mounted = sandbox.livefs is not None
        # By the machine's kind, not by whether its past threads loaded, so
        # the prompt cannot flip between a thread's turns.
        history_files = not sandbox.mounts_livefs
        system_prompt = render_prompt(
            files_mounted=files_mounted, history_files=history_files
        )

        logger.debug(
            "Creating agent with custom middleware stack",
            tool_count=len(tools),
            subagent_count=len(subagents),
            skills_enabled=self.config.skills.enabled,
        )

        # --- Build final middleware stacks ---
        # The strip goes inside model_resilience so it judges the post-fallback
        # model: a vision primary falling back to a text-only candidate would
        # otherwise replay image/PDF blocks and earn the 400 the fallback exists
        # to avoid. Both halves go in both stacks because a subagent on its own
        # model needs the same treatment; the strip reads that model off each
        # request, so the two stacks share one instance rather than one apiece.
        #
        # Unconditional, unlike the read half's old combined form, because the
        # two halves are no longer switched on together. ``model_name`` only
        # decides whether the user's per-model override applies; the target is
        # read off each request, and an unresolvable one is judged text-only. So
        # a config with no llm gets a strip that removes everything rather than
        # no strip at all, which is the safe direction: without it the read half
        # would keep attaching blocks that nothing removes.
        multimodal_strip = MultimodalStripMiddleware.for_config(self.config)
        # Compaction counts only the attachments the strip leaves a model, as
        # it judges them, and a PDF page at what that model's vendor charges,
        # so a target that reads none, or pays little, is not summarized early.
        compaction = CompactionMiddleware.for_agent(
            self.config,
            backend=backend,
            # The folder a transcript pointer is read from, which the mount
            # serves: the stand-in's on a Home turn there.
            workspace_id=folder_workspace_id,
            receives=multimodal_strip.receives,
            page_tokens=multimodal_strip.pdf_page_tokens,
            large_results_dir=eviction_dir,
            shared=not own_data,
        )
        # The main agent is asked to update its scratchpad notes before each
        # summary, and its summaries name them; a subagent's do not. Without
        # the scratchpad, rows asked while it was on stay out of the calls.
        main_compaction, notes_rows = compaction, None
        if scratchpad is None:
            notes_rows = NotesOffMiddleware()
        elif compaction is not None:
            main_compaction = compaction.with_scratchpad_notes(scratchpad.notes_dir)
            notes_rows = NotesDueMiddleware(scratchpad, main_compaction, turn.client)
        # Each carry writes a field ``MainAgentState`` declares, so a build
        # without the carry's reader (a notification turn has no switch)
        # trims too.
        if main_compaction and window_coverage and thread_id:
            main_compaction = main_compaction.with_window(
                window_coverage,
                [
                    notes_window_carry(thread_id),
                    subagents_window_carry,
                    wakeup_cancels_window_carry,
                ],
            )
        if main_compaction is not None:
            main_compaction = main_compaction.with_turn_start_rebuilds(
                TurnStartRebuilds(
                    self.config.compaction.rebuild_floor_tokens,
                    settled_at=turn_context.previous_run_settled_at if turn_context else None,
                    cold_tokens=self.config.compaction.cold_compact_tokens,
                    idle_tokens=self.config.compaction.idle_tokens,
                    idle_compaction=self.config.feature_enabled("idle_compaction"),
                    keep_full_context=bool(turn_context and turn_context.keep_full_context),
                    sent_at=turn_context.sent_at if turn_context else None,
                )
            )

        model_resilience = [build_model_resilience_middleware(self.config, turn)]

        # Through the file tools' backend, so a file a route holds (the
        # Drive's) is read from where the Read tool read it.
        multimodal_read = MultimodalMiddleware(sandbox=filesystem_backend, computers=reach)

        # Placed before (outer to) model_resilience so sandbox images are
        # captured once, on the final response only — not per retry attempt.
        image_capture = (
            ImageCaptureMiddleware(session=session) if session is not None else None
        )

        # SubagentSteeringMiddleware must be first so follow-up messages are visible before other middleware.
        subagent_steering = SubagentSteeringMiddleware(registry=background_middleware.registry)
        subagent_turn_context = TurnContextMiddleware(
            timezone=timezone_str or "UTC",
            is_subagent=True,
        )
        subagent_middleware = [
            m
            for m in [
                subagent_steering,
                # Outermost of the tool wrappers, so each result streams as
                # the checkpoint keeps it, the time-up refusal included, and
                # live agrees with replay. It acts only on what comes back,
                # and nothing between it and eviction changes a result.
                SubagentToolResultCaptureMiddleware(
                    registry=background_middleware.registry
                ),
                # Outside every tool wrapper below, so a call refused in the
                # last minutes of the run's clock, or cut off before its
                # arguments were whole, reaches none of them.
                TimeUpToolStopMiddleware(),
                UnfinishedCallMiddleware(),
                # The turn row a subagent can act on: when its turn opened,
                # and that it is a child rather than the main agent. The user's
                # context is in its definition's baseline, appended last by the
                # compiler. Its rows go into history from the agent and model
                # hooks, so where it
                # sits among the tool wrappers below does not matter. No clock
                # is injected: this stack is built once per parent turn and run
                # for every subagent, so the row reads the clock when its own
                # turn opens.
                subagent_turn_context,
                LargeResultEvictionMiddleware(
                    backend=backend, eviction_dir=eviction_dir
                ),
                *shared_middleware,
                subagent_skill_middleware,
                image_capture,
                StreamHeartbeatMiddleware(),
                compaction,
                *model_resilience,
                multimodal_strip,
                multimodal_read,
                AnthropicPromptCachingMiddleware(unsupported_model_behavior="ignore"),
                SystemPromptCacheMiddleware(),
                ToolSurfaceMiddleware(),
                EmptyToolCallRetryMiddleware(),
                PatchToolCallsMiddleware(),
                # Innermost: carries the turn's rows in the shape this model
                # accepts and pins the tail breakpoint on the last block.
                RowCarrierMiddleware(),
                SystemPinMiddleware(),
                ReasoningCompatibilityMiddleware(),
                # Last, so it sits innermost in every subagent built on this
                # stack: it captures the tool calls of the response the model
                # returned and counts only the calls that reach their tool.
                SubagentEventCaptureMiddleware(
                    registry=background_middleware.registry
                ),
            ]
            if m is not None
        ]

        # The turn row, the per-thread baseline and the row carrier, wired
        # for the main agent: the baseline is agent.md, the memory indices and
        # the user's identity + steering. A subagent's
        # baseline is its definition's (SubagentContext): the profile, its
        # roster, skills and scratchpad, and memory when its switch is on.
        # Where each of the three has to sit is on ContextMiddleware.
        context = build_context_middleware(
            now=request_time,
            guidance=turn.guidance,
            model_name=turn.name or None,
            turn_context=turn_context,
            user_profile=user_profile,
            session=session,
            workspace=workspace,
            sources=baseline_store_sources,
            files_mounted=files_mounted,
            switches=ProfileSwitches(channels=gates.channels, wakeups=wakeup_tool_bound),
            blocks={
                "model": lambda _state, label=turn.label: label,
                "mcp_servers": lambda _state: tool_summary,
                "skills": lambda state: skill_loader_middleware.build_manifest(state)
                or "",
                **{
                    kind: (lambda _state, text=text: text)
                    for kind, text in (harness_blocks or {}).items()
                },
                # Its path names the thread, which the static prompt must not.
                **(
                    {"scratchpad": lambda _state: scratchpad.folder}
                    if scratchpad is not None
                    else {}
                ),
                # Always, so the prompt's pointer at <subagents> finds it:
                # an agent with none says so there.
                "subagents": lambda _state: subagent_roster,
            },
            user_data_counts=user_data_counts,
            role=role,
            # A build without the sender's own data is a shared workspace's.
            shared=not own_data,
        )
        if main_compaction is not None:
            main_compaction = main_compaction.with_baseline(context.baseline.sent_sections)
            main_compaction = main_compaction.with_restated(context.turn.restated_after_summary)

        # A shared workspace member's own context, on their messages alone:
        # their preferences always, their memory where it is mounted.
        member_middleware = (
            MemberContextMiddleware(member_context, mount=member_mount)
            if member_context is not None
            else None
        )

        # Compiled subagent graphs live on this middleware; the RunWorkflow
        # dispatcher below shares the same instances so direct dispatches get
        # identical model resolution and middleware wiring. Its tools are a
        # snapshot of the main agent's (see ``task_middleware``). Absent
        # entirely under the recursion gate: this middleware is the sole
        # provider of the Task tool, so skipping it (plus the TaskOutput extend
        # above) makes a notification turn structurally unable to spawn
        # subagents, and RunWorkflow drops with it below.
        # A subagent on a Claude Code row runs each of its runs in a Claude
        # Code CLI of its own, where a Claude Code turn runs its CLI. As that
        # turn does, it takes its prompt, tools and stack from its compiled
        # agent, opens with the hooks that write its rows, and takes in what
        # is sent into its task between calls.
        claude_code_launcher_for = (
            partial(claude_code_launcher, sandbox, claude_code_cli)
            if claude_code_cli is not None and claude_code_launcher is not None
            else None
        )

        def claude_code_subagent(admitted: Admitted) -> ClaudeCodeSubagent:
            launcher_for = partial(claude_code_launcher, sandbox, admitted)

            def build(compiled: Any, spec: Any, target: ClaudeCodeTarget) -> Any:
                from harness.agent.claude_code.agent import claude_code_graph
                from harness.agent.claude_code.compaction import CompactionRules
                from harness.agent.claude_code.mid_turn import TaskSteering
                from harness.agent.claude_code.ssh_launcher import SUBAGENT_CLI_SLOT_WAIT_S

                own = list(spec.get("middleware") or [])
                baseline = next((m for m in own if isinstance(m, BaselineContextMiddleware)), None)
                return claude_code_graph(
                    compiled, system_prompt=spec["system_prompt"], target=target,
                    user_id=user_id, checkpointer=checkpointer,
                    # Not told of its waits: a subagent waits briefly, under the
                    # count its launch was admitted by, and shows none.
                    launcher=lambda _waits: launcher_for(slot_wait_s=SUBAGENT_CLI_SLOT_WAIT_S),
                    entry=(subagent_skill_middleware, subagent_turn_context, *own),
                    middleware=[*subagent_middleware, *own],
                    baseline=baseline.frozen_sections if baseline is not None else None,
                    steering=TaskSteering(subagent_steering),
                    shared=not own_data,
                    compaction=CompactionRules.of_subagent(self.config.compaction, backend=backend,
                                                          workspace_id=folder_workspace_id,
                                                          shared=not own_data),
                )

            return build

        def compile_on(subagent_type: str, on: TaskModel) -> dict[str, Any]:
            """A type's spec on the model a Task names, compiled from its
            definition so its prompt is scaffolded for that model."""
            return compiler.compile(
                turn_roster(self.config.subagents).definitions[subagent_type],
                client=on.client, guidance=on.guidance,
            )

        subagent_task_middleware = (
            task_middleware(
                subagents,
                model=turn.role_client,
                tools=[
                    tool
                    for tool in (sub_code_tool, sub_bash_tool, *shared_tools)
                    if tool.name not in ceiling.above
                ],
                middleware=subagent_middleware,
                registry=background_middleware.registry,
                checkpointer=checkpointer,
                claude_code=(
                    claude_code_subagent(claude_code_cli)
                    if claude_code_launcher_for is not None
                    else None
                ),
                compile_on=compile_on if self.config.task_models is not None else None,
                claude_code_on=claude_code_subagent if claude_code_launcher is not None else None,
            )
            if not disable_subagents
            else None
        )

        # RunWorkflow: programmatic subagent orchestration (main agent only —
        # deliberately absent from subagent tool sets, so children can't nest
        # workflows).
        if gates.workflow_tool and subagent_task_middleware is not None:
            from harness.agent.middleware.background_subagent.dispatch import (
                SubagentDispatcher,
            )
            from harness.agent.middleware.background_subagent.workflow import (
                create_run_workflow_tool,
            )

            subagent_dispatcher = SubagentDispatcher(
                background_middleware,
                subagent_task_middleware.subagent_graphs,
                thread_id or "",
            )
            run_workflow_tool = create_run_workflow_tool(
                dispatcher=subagent_dispatcher,
                backend=filesystem_backend,
                thread_id=thread_id or "",
                short_thread_id=short_thread_id,
                store=store,
                # The workflow store the file tools mount (``workflow_fs``).
                user_id=owner_id,
                prebuilt_workflows=get_prebuilt_workflows(),
            )
            tools.append(run_workflow_tool)

        # The parts' main-only sets: appended after the subagent snapshot
        # above, which the default general-purpose subagent is built from. A
        # drawing on a chart is part of the reply the user sees, and a
        # subagent answers the main agent, not the user. A set whose skill
        # the user switched off is not bound, nor exempted from the gate.
        for tool_set in main_only_tool_sets:
            if tool_set.skill is None or tool_set.skill in skill_registry:
                tools.extend(tool_set.tools)
                asset_gate.free_of_computer(tool_set.free_of_computer)

        # The parts' main-only sets placed before the plan.
        for tool_set in placed_tool_sets[BEFORE_PLAN]:
            tools.extend(tool_set.tools)
            asset_gate.free_of_computer(tool_set.free_of_computer)

        # The plan the user follows while the agent works, main agent only:
        # it is drawn in the thread's chat, which a subagent has no part of.
        if plan_on:
            plan_tool = build_update_plan_tool()
            tools.append(plan_tool)
            asset_gate.free_of_computer([plan_tool.name])

        # The parts' main-only sets placed after the plan.
        for tool_set in placed_tool_sets[AFTER_PLAN]:
            tools.extend(tool_set.tools)
            asset_gate.free_of_computer(tool_set.free_of_computer)

        # Main agent middleware (includes SubAgentMiddleware + main_only)
        # Ordering matters for prompt caching:
        #   - AnthropicPromptCachingMiddleware (cache_control) and
        #     SystemPromptCacheMiddleware (prompt_cache_breakpoint for OpenAI,
        #     cache_control for Claude over OpenRouter) each place their
        #     provider's breakpoint on the last system message block they
        #     see, which is the static prompt's own: the skills manifest, the
        #     MCP roster and the subagent roster ride in the baseline now.
        #     Each no-ops for other providers.
        #   - TurnContextMiddleware runs before BaselineContextMiddleware so
        #     the turn row is written into history ahead of the change rows.
        #   - BaselineContextMiddleware is innermost on the system message: it
        #     appends the frozen per-thread baseline AFTER their breakpoint as
        #     one block and pins breakpoint 3 on it, so the static prefix stays
        #     shareable while the baseline caches per thread.
        #   - NotesDueMiddleware (NotesOffMiddleware without the scratchpad)
        #     sits after the turn and baseline rows, so a reminder written on
        #     a resumed turn follows its anchor, and inside compaction, so it
        #     sees the summary each call is sent with and drops the reminders
        #     that summary answered.
        #   - RowCarrierMiddleware is innermost overall. It carries this
        #     turn's rows and pins the tail cache breakpoint, so nothing may
        #     be appended after it.
        #   - SystemPinMiddleware sits inside every middleware that writes the
        #     system message, so what it keeps for the thread is the whole
        #     message, baseline included. It touches no message.
        # On the wire that is: tools (bp1), static system (bp2), baseline block
        # (bp3), messages ending in the turn's rows (bp4), the four Anthropic
        # allows.
        # A turn that saves nothing binds an allowlist, checked again on every
        # request and call for a tool a middleware adds.
        only = (
            ceiling.allowed
            | {tool.name for tool in (read_file, *search_tools, *web_main_tools)}
            | ({plan_tool.name} if plan_on else frozenset())
            if ceiling.allowed is not None
            else None
        )
        deepagent_middleware = [
            m
            for m in [
                # Outermost, since it replaces the prompt every middleware
                # below appends to.
                FrozenPromptMiddleware(
                    files_mounted=files_mounted,
                    render=lambda mounted: render_prompt(
                        files_mounted=mounted, history_files=history_files
                    ),
                ),
                # Outside every tool wrapper below, so a call refused in the
                # last minutes of the turn reaches none of them: not the Task
                # interceptor, which would spawn the subagent, nor the file-op
                # stream, which would show a refused write as done. The same
                # holds for a call its reply was cut off in.
                TimeUpToolStopMiddleware(),
                UnfinishedCallMiddleware(),
                LargeResultEvictionMiddleware(
                    backend=backend, eviction_dir=eviction_dir, saves=not saves_nothing
                ),
                subagent_task_middleware,
                # Ends the run after a step whose results end the turn (a
                # bot's final message, a quiet wake turn) before the credit
                # gate, steering and the context rows run, so a call that
                # never happens takes in nothing and writes nothing.
                TurnEndGuardMiddleware(),
                # Ends the run once the plan's close-out has run, for the same
                # reason and so in the same place. That also makes it the
                # outermost after-model hook: it runs once every other one has
                # read the answer (approvals and orders first, which must see
                # the model's own message newest), and its jump back to the
                # model then skips none.
                plan_close_out,
                *shared_middleware,
                skill_loader_middleware,
                *main_only_middleware,
                image_capture,
                StreamHeartbeatMiddleware(),
                main_compaction,
                *model_resilience,
                multimodal_strip,
                multimodal_read,
                AnthropicPromptCachingMiddleware(unsupported_model_behavior="ignore"),
                SystemPromptCacheMiddleware(),
                # Outside the tool array's keeper, which sends what it is
                # offered.
                OnlyToolsMiddleware(only) if only is not None else None,
                ToolSurfaceMiddleware(),
                EmptyToolCallRetryMiddleware(),
                PatchToolCallsMiddleware(),
                context.turn,
                context.baseline,
                # After the baseline, whose epoch holds what the prompt says
                # of the mount.
                FileMountNoticeMiddleware(
                    sandbox, files_mounted=files_mounted, waits_for_start=claude_code
                ),
                notes_rows,
                # The installed parts' row writers (main agent only). Their
                # before_model runs after every other row writer, so a row
                # of theirs follows the turn's anchor.
                *(
                    writer
                    for part in installed_parts()
                    if part.row_writers is not None
                    for writer in part.row_writers(
                        RowBuild(
                            feature_enabled=self.config.feature_enabled,
                            guidance=turn.guidance,
                            tool_sets=ceiling.kept,
                        )
                    )
                ),
                # A shared workspace's member messages open with their
                # writer's tag, outside the carrier so the request it
                # composes is named. Only there: no other message has one.
                SenderNamingMiddleware() if not own_data else None,
                # Inside the naming, so the block it adds to a streak's first
                # message follows that message's tag, and just outside the
                # carrier, so what it adds is composed into the request copy
                # and never reaches the checkpoint.
                member_middleware,
                context.tail,
                SystemPinMiddleware(),
                ReasoningCompatibilityMiddleware(),
            ]
            if m is not None
        ]

        # Main agent only, added after the subagent snapshot was taken above:
        # directly bound MCP tools are the ones a policy has to see every
        # call, and a subagent runs no main-only middleware.
        for tool_set in placed_tool_sets[LAST]:
            tools = [*tools, *tool_set.tools]
            asset_gate.free_of_computer(tool_set.free_of_computer)
        if direct_tools:
            tools = [*tools, *direct_tools]
            # Dialed from the server through the relay, never from the computer.
            asset_gate.free_of_computer(tool.name for tool in direct_tools)

        tools = [tool for tool in tools if tool.name not in ceiling.above]
        if only is not None:
            tools = [tool for tool in tools if tool.name in only]
        agent: Any = create_agent(
            turn.client,
            system_prompt=system_prompt,
            tools=tools,
            middleware=deepagent_middleware,
            checkpointer=checkpointer,
            store=store,
            state_schema=MainAgentState,
        ).with_config({"recursion_limit": UNBOUNDED_RECURSION_LIMIT})

        alert_senders = frozenset(
            sender
            for sender, on in (
                (MARKET_ALERT_SENDER, self.config.feature_enabled("market_watch")),
                (WAKEUP_SENDER, wakeups_on),
            )
            if on
        )
        if claude_code:
            from harness.agent.claude_code.agent import claude_code_graph
            from harness.agent.claude_code.agent_plan import AgentPlan
            from harness.agent.claude_code.compaction import CompactionRules

            return claude_code_graph(
                agent, system_prompt=system_prompt, target=turn.client,
                user_id=user_id, checkpointer=checkpointer,
                launcher=claude_code_launcher_for,
                # The plan's turn entry clears a plan an earlier request left,
                # so ``advance`` cannot move it here either. Its check-in,
                # nudge and close-out are model-call hooks, which Claude
                # Code's own loop never runs: the runtime asks them itself
                # (``claude_code/agent_plan.py``).
                entry=(skill_loader_middleware, context.turn, context.baseline, plan_state),
                plan=AgentPlan(plan_close_out) if plan_on else None,
                shared=not own_data,
                comment_guidance=comment_guidance,
                middleware=deepagent_middleware,
                guards=direct_guards,
                baseline=context.baseline.frozen_sections,
                steering=steering,
                alert_senders=alert_senders,
                compaction=CompactionRules.of(self.config.compaction, turn_context, backend=backend,
                                              workspace_id=folder_workspace_id, shared=not own_data),
            )

        return BackgroundSubagentOrchestrator(
            agent=agent,
            middleware=background_middleware,
            auto_wait=self.config.background_auto_wait,
            alert_senders=alert_senders,
        )
