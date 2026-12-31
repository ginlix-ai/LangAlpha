"""The server's per-turn agent build: what the server reads for a turn's
agent (the user's computers and the reach of its tools, the workspace's name
and computer, the Chief of Staff's activity, the owner's vault), read before
the harness builds it."""

import asyncio
import logging
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from harness.agent import parts
from harness.agent.agent import AgentBuilder, AgentRole
from harness.agent.graph import fetch_user_data_counts
from harness.agent.middleware.compaction.window import WindowCoverage
from harness.agent.middleware.runtime_context import TurnContext
from harness.agent.middleware.runtime_context.epoch import Workspace
from harness.agent.middleware.subagent_switch import SubagentSwitchReader
from harness.agent.middleware.wakeups import CancelNotices
from harness.agent.tools.computer_reach import ComputerReach
from harness.config import AgentConfig
from harness.core.project_context import ProjectContext
from harness.core.session import Session

from src.server.agent_runtime.part import RUNTIME, RuntimeInputs

if TYPE_CHECKING:
    from harness.agent.bot_memory import BotMemory
    from harness.agent.host import ComputerWatch
    from harness.agent.parts import AgentPart
    from harness.agent.subagents.ceiling import ToolCeiling
    from src.server.contracts.group_chat import GroupBot
    from src.server.contracts.message_refs import OwnChat

if TYPE_CHECKING:
    from src.server.services.forks.start import TranscriptOrigin

logger = logging.getLogger(__name__)


_HOME_DESCRIPTION = (
    "Your own folder: everything you produce is kept here, "
    "whether it spans workspaces or belongs to none."
)


# The `<workspace>` block's facts of the computer, as get_workspace_naming reads them.
_COMPUTER_FACTS = (
    "computer_name", "computers", "computer_kind", "provider_config", "root_dir", "resource_tier",
)


async def _read_harness_blocks(
    user_id: str | None,
    session: Session,
    home_id: str,
    thread_id: str | None,
    turn_context: TurnContext | None,
    role: AgentRole,
    touched: set[str] | None = None,
    group_bot: "GroupBot | None" = None,
    own_data: bool = True,
) -> tuple[dict[str, str | None], ComputerReach | None]:
    """The baseline blocks the role adds, keyed by kind, read before the build,
    and the reach of its tools.

    A kind left out is a block this build does not have, so the analyst's
    build reads nothing. A None value is a read that did not answer, which the
    baseline marks as a hole and asks again next turn. A Chief of Staff with
    no user has no activity to read, so its build leaves the block out rather
    than marking a hole that no later turn could fill. The user's computers
    are read once for both: ``<activity>`` tells the agent which computers to
    name, and the reach is None when there is no other, which leaves the
    ``computer`` argument off its tools.

    A bot seated on shared workspaces (``group_bot``), in either role, also
    reaches their computers (``SeatedComputers``); an analyst bot reaches
    those alone, never the user's other computers.
    """
    from src.server.services.computer_reach import turn_computers

    seated, shared = await _seated_computers(user_id, group_bot, own_data)
    if role != "chief_of_staff" or not user_id:
        reach = (
            turn_computers(
                user_id, session.computer_id, session, (), touched,
                user_computers=False, seated=seated, shared=shared,
            )
            if user_id
            else None
        )
        return {}, reach
    from src.server.database.computer import get_computer_roster
    from src.tools.secretary.activity import read_activity

    try:
        computers = _home_where_the_turn_runs(
            await get_computer_roster(user_id), session.computer_id
        )
    except Exception:  # noqa: BLE001 - the turn runs on its own computer
        logger.warning("Could not read the computers of %s", user_id, exc_info=True)
        reach = turn_computers(
            user_id, session.computer_id, session, (), touched,
            user_computers=False, seated=seated, shared=shared,
        )
        return {"activity": None}, reach
    activity = await read_activity(
        user_id,
        home_id=home_id,
        thread_id=thread_id,
        timezone=turn_context.tool_timezone if turn_context else "UTC",
        computers=computers,
    )
    reach = turn_computers(
        user_id, session.computer_id, session, computers, touched, seated=seated, shared=shared
    )
    return {"activity": activity}, reach


async def _seated_computers(
    user_id: str | None, group_bot: "GroupBot | None", own_data: bool
) -> tuple[Any, list[dict[str, Any]]]:
    """The shared workspaces' computers a bot's turn may reach, as a reader
    each call asks again, and what it answers now; none for any other turn,
    for a turn in a shared workspace itself, and when the read fails, which
    leaves the turn without them. A workspace bot sits nowhere: its turns
    have its own workspace's computer and no other."""
    from src.server.services.computer_reach import SeatedComputers

    if group_bot is None or not user_id:
        return None, []
    if group_bot.shared or group_bot.owner_id != user_id or not own_data:
        return None, []
    seated = SeatedComputers(group_bot.owner_id, group_bot.bot_id)
    try:
        return seated, list(await seated())
    except Exception:  # noqa: BLE001 - the turn runs without them
        logger.warning(
            "Could not read the shared computers of bot %s", group_bot.bot_id, exc_info=True
        )
        return None, []


async def _answers_a_chat(group_bot: "GroupBot | None", thread_id: str | None) -> bool:
    """Whether the turn is in a workspace bot's conversation for a group
    chat, which only a workspace bot's turn reads."""
    if group_bot is None or not group_bot.shared or not thread_id:
        return False
    from src.server.contracts.group_chat import is_chat_conversation
    from src.server.database.conversation import get_thread_auth_meta

    return is_chat_conversation(await get_thread_auth_meta(thread_id))


def _home_where_the_turn_runs(
    computers: list[dict[str, Any]], computer_id: str | None
) -> list[dict[str, Any]]:
    """The roster with ``is_home`` on the computer the turn runs on.

    The same computer as Home's, except on a Home turn in its stand-in, which
    runs on a cloud computer while the machine Home is on can't be reached:
    there Home's tools run on the cloud computer, and the machine is one of
    the others.
    """
    if not computer_id:
        return computers
    return [
        {**c, "is_home": str(c["computer_id"]) == str(computer_id)} for c in computers
    ]


def _untold_memory(row: Mapping[str, Any]) -> str:
    """The computer's memory where the computer itself shows less than it has."""
    from harness.core.sandbox.providers import GROWING_MEMORY_KINDS
    from src.server.services.computer_usage.transitions import resolve_spec

    kind = row.get("computer_kind")
    if kind not in GROWING_MEMORY_KINDS:
        return ""
    _, memory_gb, _ = resolve_spec({**row, "kind": kind})
    return f"{memory_gb:g} GB" if memory_gb else ""


async def _read_workspace_naming(
    workspace_id: str, role: AgentRole = "analyst", *, runs_in: str | None = None
) -> Workspace | None:
    """The workspace's name, description and computer for the `<workspace>` block.

    Read once here rather than inside the model call, so the values are bound
    when the turn's agent is built and the model never sees the name change
    under it mid-answer. The baseline freezes them per epoch; a rename
    reaches the model as a `workspace_changed` row on the next turn. A read
    that fails answers None, not an empty name: the baseline must not file a
    row saying the workspace lost its name. The Chief of Staff's Home is named
    for its folder, not for the row it is stored in.
    """
    if not workspace_id:
        return None
    try:
        from src.server.database.workspace import get_workspace_naming

        row = await get_workspace_naming(workspace_id) or {}
        if runs_in and runs_in != workspace_id:
            # The computer is the one the folder the turn runs in is on:
            # Home's stand-in's, for a Home turn there.
            placed = await get_workspace_naming(runs_in) or {}
            row = {**row, **{key: placed.get(key) for key in _COMPUTER_FACTS}}
    except Exception as e:
        logger.warning(f"Failed to read the name of workspace {workspace_id}: {e}")
        return None
    from src.tools.secretary.utils import computer_label, computer_machine

    computer = computer_label(row.get("computer_name"), row.get("computers") or 0) or ""
    # Whose machine it is matters with one computer too: it is where the work runs.
    machine = computer_machine(row.get("computer_kind"), row.get("provider_config"))
    root = (row.get("root_dir") or "") if machine else ""
    memory = _untold_memory(row)
    if role == "chief_of_staff":
        from src.server.database.workspace_names import HOME_FOLDER

        return Workspace(
            name=HOME_FOLDER,
            description=_HOME_DESCRIPTION,
            computer=computer,
            machine=machine,
            root=root,
            memory=memory,
        )
    return Workspace(
        name=(row.get("name") or "").strip(),
        description=(row.get("description") or "").strip(),
        computer=computer,
        machine=machine,
        root=root,
        memory=memory,
    )



async def build_agent_graph_with_session(
    session: Session,
    config: AgentConfig,
    operation_callback: Any | None = None,
    checkpointer: Any | None = None,
    background_registry: Any | None = None,
    user_id: str | None = None,
    owner_id: str | None = None,
    own_data: bool = True,
    user_profile: dict[str, Any] | None = None,
    thread_id: str | None = None,
    store: Any | None = None,
    on_signed_url: Any | None = None,
    namespace_owner: Any | None = None,
    disable_subagents: bool = False,
    direct_mcp: Any | None = None,
    part_inputs: Mapping[str, Any] | None = None,
    turn_context: TurnContext | None = None,
    project: ProjectContext | None = None,
    tool_view: Any | None = None,
    role: AgentRole = "analyst",
    subagent_switch: SubagentSwitchReader | None = None,
    window_coverage: WindowCoverage | None = None,
    cancel_notices: CancelNotices | None = None,
    reached_computers: set[str] | None = None,
    computer_watch: "ComputerWatch | None" = None,
    claude_code_launcher: Any | None = None,
    thread_history: Any | None = None,
    transcript_origin: "TranscriptOrigin | None" = None,
    member_context: Any | None = None,
    group_bot: "GroupBot | None" = None,
    own_chat: "OwnChat | None" = None,
    parts_scope: "tuple[AgentPart, ...] | None" = None,
    tool_ceiling: "ToolCeiling | None" = None,
    bot_memory: "BotMemory | None" = None,
    memory_refusals: Mapping[str, str] | None = None,
) -> Any:
    """Build a BackgroundSubagentOrchestrator from a pre-acquired session (WorkspaceManager path).

    ``turn_context`` is what this turn knows about itself, for the turn anchor
    row. It is optional because this builder also serves context-free callers
    (thread maintenance) that have no turn. ``user_profile`` is the caller's
    read of the profile, the one its ``turn_context`` zone came from, so the
    identity block and the stamp never answer from two different reads.

    ``project`` is the workspace folder the turn runs in. The build happens
    before the run's task binds it, so it travels as an argument.

    ``tool_view`` is the project's frozen registry and summary. The session's
    own fields belong to whichever project on the machine resolved last.

    ``user_id`` is the turn's sender, ``owner_id`` the workspace's owner and
    ``own_data`` whether the build may use the sender's own data
    (``AgentBuilder.build``).

    ``subagent_switch`` reads the thread's subagent switch on every call; a
    build without one leaves subagents as built. ``window_coverage`` lets the
    main agent trim its checkpoint to its window (see ``compaction.window``);
    a build without one never trims. ``cancel_notices`` tells the agent of
    the user's cancels of its wakeups; a build without one tells it of none.
    ``reached_computers`` collects the other computers a turn's calls ran on
    (the user's, for a Chief of Staff, and a seated bot's shared workspaces'),
    for the turn's end to back up. ``claude_code_launcher``
    says where a Claude Code turn's CLI runs (``AgentBuilder.build``), and
    ``thread_history`` serves the thread's own transcript to the file tools,
    ``transcript_origin`` names a snapshot fork's borrowed transcript files,
    ``member_context`` names the member whose own context a shared
    workspace's turn carries, ``own_chat`` is the chat of a bot that talks
    in its thread by the messages it posts, and ``group_bot`` the bot seated
    on a shared workspace it is, which reads and answers the group chats it
    is called in there (both ``RuntimeInputs``).

    ``parts_scope`` is the agent parts the turn is built with
    (``harness.agent.parts.scope``), None for every installed one, and
    ``tool_ceiling`` the most its agents may use (``AgentBuilder.build``) and
    ``bot_memory`` what the bot keeps for itself; all three come from the bot
    whose conversation the thread is (``AgentInputs.scope``).
    The run's own task sets the same scope (``AgentInputs.scoped``), which the
    middleware reads as it runs. ``memory_refusals`` are the memory tiers this
    turn may not save to.
    """
    # Every part the build reads is the turn's: the scope is set for the
    # whole build, the tasks it starts included.
    with parts.scope(parts_scope, ceiling=tool_ceiling, bot_memory=bot_memory):
        if not any(part is RUNTIME for part in parts.installed()):
            # Without it the build still succeeds, as the agent alone, so a
            # process that skipped the install would serve turns without the
            # server's tools and say nothing.
            raise RuntimeError(
                "The server's agent part is not installed; call "
                "install_agent_runtime() where the process starts"
            )
        mcp_registry = (
            tool_view.mcp_registry if tool_view is not None else session.mcp_registry
        )
        tool_summary = (
            tool_view.mcp_tool_summary
            if tool_view is not None
            else getattr(session, "mcp_tool_summary", None)
        )
        # From the project, never from the session: the session is cached per
        # computer and several workspaces share it, so its own label names
        # whichever workspace happened to acquire it first.
        workspace_id = project.workspace_id if project else ""
        logger.debug(f"Building agent graph with session for workspace: {workspace_id}")

        if not session.sandbox or not mcp_registry:
            raise RuntimeError(
                f"Session for workspace {workspace_id} is not properly initialized"
            )

        (
            user_data_counts,
            builder,
            workspace,
            (harness_blocks, computers),
        ) = await asyncio.gather(
            fetch_user_data_counts(user_id if own_data else None),
            asyncio.to_thread(AgentBuilder, config),
            _read_workspace_naming(
                project.owner_id if project else "",
                role,
                runs_in=project.workspace_id if project else None,
            ),
            _read_harness_blocks(
                user_id, session, project.owner_id if project else "", thread_id,
                turn_context, role, reached_computers, group_bot, own_data,
            ),
        )

        vault_refresh = None
        if workspace_id and owner_id:
            from src.server.database.user_vault_secrets import get_user_secrets_decrypted
            from src.server.services import vault_generation

            # Leak detection redacts the owner's whole vault, read fresh: every
            # workspace can read every secret, and the sandbox's cached copy is
            # process-local, so a rotation handled by another worker leaves it stale.
            # The generation first, so a write landing between the two reads is read again.
            generation = await vault_generation.read(owner_id)
            vault_secrets = await get_user_secrets_decrypted(owner_id)
            vault_refresh = vault_generation.follower(owner_id, generation)
        else:
            vault_secrets = dict(getattr(session.sandbox, "vault_secrets", None) or {})

        # A workspace bot's conversation for a group chat is called by many
        # in turn, and the one whose call a turn answers is gone once it ends:
        # nothing may ask them, and nothing may run on past the turn to answer
        # later, so ``attended=False`` builds no question, no wakeup, no
        # subagent, and keeps every command in the turn (no
        # ``run_in_background``, no hand-off of a command still running at
        # its wait). Decided by the thread, so the prompt of each thread
        # stays one for its cache; a private chat is its person's, attended
        # as a person's bot is.
        unattended = await _answers_a_chat(group_bot, thread_id)
        inner_agent = builder.build(
            sandbox=session.sandbox,
            mcp_registry=mcp_registry,
            disable_subagents=disable_subagents or unattended,
            attended=not unattended,
            operation_callback=operation_callback,
            checkpointer=checkpointer,
            background_registry=background_registry,
            namespace_owner=namespace_owner,
            user_profile=user_profile,
            session=session,
            thread_id=thread_id,
            workspace=workspace,
            on_agent_md_write=session.note_agent_md_write,
            store=store,
            on_signed_url=on_signed_url,
            vault_secrets=vault_secrets,
            vault_refresh=vault_refresh,
            user_id=user_id,
            owner_id=owner_id,
            own_data=own_data,
            user_data_counts=user_data_counts,
            # Session-cached tool summary (precomputed once per session) so the per
            # turn build never recomputes it, which keeps the prompt-cache prefix
            # byte-stable. None → build computes from the registry.
            tool_summary=tool_summary,
            direct_mcp=direct_mcp,
            # The server's own part reads its input where a pack's part reads one.
            part_inputs={
                **(part_inputs or {}),
                RUNTIME.name: RuntimeInputs(
                    group_bot=group_bot,
                    own_chat=own_chat,
                ),
            },
            turn_context=turn_context,
            project=project,
            role=role,
            harness_blocks=harness_blocks,
            subagent_switch=subagent_switch,
            window_coverage=window_coverage,
            cancel_notices=cancel_notices,
            computer_watch=computer_watch,
            computers=computers,
            claude_code_launcher=claude_code_launcher,
            thread_history=thread_history,
            transcript_origin=transcript_origin,
            member_context=member_context,
            tool_ceiling=tool_ceiling,
            memory_refusals=memory_refusals,
        )

        logger.debug(
            f"Created agent for workspace {workspace_id} "
            f"(checkpointer={'enabled' if checkpointer else 'disabled'})"
        )

        return inner_agent
