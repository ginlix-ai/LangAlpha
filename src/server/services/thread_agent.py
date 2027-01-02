"""A thread's agent, resolved and built as its turns resolve and build it.

A model call made between turns (manual /compact, the hand-off at a model
switch) is checked by the provider against the turn's own request: the
prompt, the tools and the thinking it was sent with, which its cache and the
thinking in the kept turns are verified against. So a turn and a call between
turns read those inputs here, and an input added for one reaches the other.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Any

from fastapi import HTTPException
from harness.core.project_context import ProjectContext
from src.llms.preferences import RunUse
from src.server.ports.workspace_layout import resolve_project_placement
from src.server.contracts.message_refs import OwnChat
from src.server.services.agent_profiles import EVERY_PART, NO_BOT, TurnBot, TurnScope
from src.server.services.shared_workspaces.turn import TurnIdentity

if TYPE_CHECKING:
    from harness.agent.claude_code.launcher import Launcher
    from harness.agent.parts import AgentPart
    from harness.agent.middleware.member_context import MemberContext
    from harness.agent.roles import AgentRole
    from harness.agent.transcript import TranscriptOrigin
    from harness.config.agent import Admitted, AgentConfig
    from harness.core.claude_code_clis import CliQueue
    from src.packs import TurnIds
    from harness.core.sandbox import Sandbox
    from src.server.services.computer_manager._types import WorkspaceToolView
    from src.server.services.egress.direct_tools import DirectMCPBinding
    from src.server.services.forks.model import ForkLineage
    from src.server.services.bots.profile import BotTurn
    from src.server.services.livefs.history_files import ThreadHistory
    from src.server.services.turn_runtime import TurnRoute


logger = logging.getLogger(__name__)


def thread_resolver(
    user_id: str,
    thread_id: str,
    route: TurnRoute,
    *,
    identity: TurnIdentity,
    thread: Mapping[str, Any] | None,
    is_byok: bool,
    reasoning_effort: str | None = None,
    speed: str | None = None,
    use: RunUse = "chat",
    enabled_subagents: list[str] | None = None,
    bot: TurnBot | None = None,
) -> Callable[[str | None], Awaitable[AgentConfig]]:
    """Maps a model name (None for the account default) to the config a turn
    on the thread runs it under, in the route's workspace and role.

    Omitted effort and speed follow the thread's row, then the user's
    Settings. A client sends what its composer shows, so the row decides only
    for a turn no composer started: a report-back, a resume after a reload, a
    call between turns. ``use`` is ``wakeup`` for a turn a wake-up starts,
    whose own speed setting stands in front of the thread's.

    A bot's own conversation resolves under the bot's profile
    (``agent_profiles.TurnScope``): the subagent roster names the tool sets
    of the parts its turns run. ``bot`` is the turn's read of it, which its
    build and run take too (``AgentInputs.read``); with none, the resolver
    reads it once.
    """
    from src.server import runtime
    from src.server.services.llm.config import resolve_llm_config

    row = thread or {}
    effort = reasoning_effort or row.get("reasoning_effort")
    speed = speed or row.get("speed")
    read: list[TurnBot] = [bot] if bot is not None else []

    async def resolve(model: str | None) -> AgentConfig:
        if not read:
            # The bot whose own conversation it is: a thread a bot handed
            # work to runs with every part.
            read.append(await TurnBot.of_thread(thread, user_id=identity.owner))
        with read[0].scope.bound():
            return await resolve_llm_config(
                runtime.agent_config,
                user_id,
                model,
                is_byok,
                reasoning_effort=effort,
                speed=speed,
                use=use,
                thread_id=thread_id,
                enabled_subagents=enabled_subagents,
                workspace_id=route.workspace_id,
                identity=identity,
                role=route.role,
            )

    return resolve


async def thread_route(thread_id: str, user_id: str) -> tuple[dict[str, Any], TurnRoute]:
    """The thread's row and where its next turn runs, decided as a send on
    the thread decides it."""
    from src.server.database.conversation import get_thread_auth_meta
    from src.server.database.workspace import get_workspace
    from src.server.services.turn_runtime import turn_route

    row = await get_thread_auth_meta(thread_id)
    if not row or not row.get("workspace_id"):
        raise HTTPException(status_code=404, detail=f"Thread not found: {thread_id}")
    workspace = await get_workspace(str(row["workspace_id"]))
    return row, turn_route(user_id, workspace)


async def resolve_project_context(session: Any, workspace_id: str) -> ProjectContext | None:
    """The workspace folder a turn on ``workspace_id`` runs in, for the
    sandbox path layer; None for a session with no sandbox.

    One read: the folder, and the folders parked beside it on the same machine
    so the agent can name a sibling directory as someone else's work rather
    than as material it is expected to read.

    Propagates ``WorkspaceLayoutUnavailable``, which fails the turn. The turn
    would otherwise run at the computer root, where it writes into a shared
    directory and mirrors every sibling's files back as its own.
    """
    sandbox = getattr(session, "sandbox", None)
    return None if sandbox is None else await project_on(sandbox, workspace_id)


async def project_on(sandbox: Any, workspace_id: str) -> ProjectContext:
    """``resolve_project_context`` for work that holds the sandbox itself."""
    placement = await resolve_project_placement(workspace_id, root=sandbox.working_dir)
    return ProjectContext(
        workspace_id=workspace_id,
        dir_name=placement.dir_name,
        sibling_dir_names=placement.sibling_dir_names,
        layout_origin=placement.layout_origin,
        previous_dir_names=placement.previous_dir_names,
    )


async def _chat_handle(thread_id: str | None) -> str | None:
    """A bot chat's handle, which its message ids start with. One that cannot
    be read leaves them bare numbers: an id is never why a turn fails."""
    if thread_id is None:
        return None
    from src.server.database.thread_handles import current_handles

    try:
        return (await current_handles([thread_id])).get(thread_id)
    except Exception:
        logger.warning(f"[OWN_CHAT] no handle read for {thread_id}", exc_info=True)
        return None


@dataclass(frozen=True)
class AgentInputs:
    """What the agent is built from that its prompt and tools depend on, read
    as a turn reads it. A run adds what only it has (its saver, its guard,
    its turn row, the order ledger) beside ``build_kwargs``."""

    #: The sender, and the workspace's owner: whose connectors are bound,
    #: whose vault is redacted, and whose memory and files the agent mounts.
    identity: TurnIdentity
    thread_id: str
    workspace_id: str
    role: AgentRole
    #: The workspace folder the turn runs in; the run binds it too.
    project: ProjectContext | None
    #: The project's frozen registry and summary: the session's own fields
    #: belong to whichever sibling on the machine resolved last.
    tool_view: WorkspaceToolView
    #: The turn's profile (``TurnIdentity.profile``), with what the running
    #: packs add from the workspace's resolve.
    user_profile: dict[str, Any] | None
    #: The directly bound tools, unopened: a run opens them (``drive``).
    direct_mcp: DirectMCPBinding
    #: The computer the session runs on, where a Claude Code turn's CLI may.
    computer_id: str | None
    #: The thread's own transcript, for the file tools of a turn in a thread
    #: its sender keeps private in a shared workspace or of a workspace bot's
    #: conversation (``ThreadHistory``).
    thread_history: ThreadHistory | None = None
    #: A snapshot fork's turns before its own, whose files its transcript
    #: pointers name in the chats it was forked from (``ThreadStart``).
    transcript_origin: TranscriptOrigin | None = None
    #: In a shared workspace, the member whose own context the turn carries
    #: (``shared_workspaces_member_context``); None for a call between
    #: turns and for every other turn.
    member_context: MemberContext | None = None
    #: The bot whose own conversation the thread is, read once here: its
    #: profile key, its messaging and where its hand-offs go follow from it.
    bot: BotTurn | None = None
    #: That conversation's thread handle, which opens its messages' ids.
    chat_handle: str | None = None
    #: The agent parts and the tool ceiling the bot's profile and switches
    #: run with, every installed part and none for any other thread: the
    #: build and the run both take it (``build_kwargs``, ``scoped``).
    scope: TurnScope = EVERY_PART
    #: What the turn may not save to, by tier, each with what a save is
    #: told (``bots.memory.refusals``).
    memory_refusals: Mapping[str, str] | None = None

    @property
    def parts_scope(self) -> tuple[AgentPart, ...] | None:
        return self.scope.parts

    @classmethod
    async def read(
        cls,
        session: Any,
        *,
        identity: TurnIdentity,
        workspace_id: str,
        thread_id: str,
        role: AgentRole,
        user_profile: dict[str, Any] | None,
        acting_for: str | None = None,
        member_context: MemberContext | None = None,
        fork: ForkLineage | None = None,
        bot: TurnBot = NO_BOT,
        answers: str | None = None,
        call: tuple[str | None, str | None, str | None] = (None, None, None),
        teammate: str | None = None,
        ask_every_order: bool = False,
    ) -> AgentInputs:
        """``workspace_id`` is the one whose folder the turn runs in;
        ``acting_for`` the thread's, when that is another (Home's turn in its
        stand-in). ``fork`` is the thread's lineage, read by the caller with
        its row, and ``bot`` the turn's one read of the bot whose own
        conversation the thread is (``TurnBot.read``), which its config was
        resolved under. ``answers`` is the group chat post whose call the
        turn answers, which the bot's posts name, and ``call`` that call, its
        caller and its chat's workspace as the turn's stamp keeps them
        (``mention.call_of``). A workspace bot's caller is the turn's sender,
        whose call every one of its turns answers. ``teammate`` is the member
        whose call led to a turn of another person's bot
        (``bots.teammate_turns``). ``ask_every_order`` puts each order to the
        user first (``DirectMCPBinding.ask_every_order``), and so does a
        teammate's call."""
        from dataclasses import replace

        from harness.agent.subagents.ceiling import registry_servers, turn_reach
        from src.server.services.bots import memory as bot_memory
        from src.server.services.egress.direct_tools import direct_tools_for_turn
        from src.server.services.forks.start import ThreadStart
        from src.server.services.livefs.history_files import private_thread_history
        from src.server.services.turn_profile import with_pack_profile
        from src.server.services.workspace_manager import WorkspaceManager

        tool_view = WorkspaceManager.get_instance().tool_view(session, workspace_id)
        start = ThreadStart.of(fork)

        async def project_reads() -> tuple[Any, ...]:
            project = await resolve_project_context(session, workspace_id)
            if project is not None and acting_for and acting_for != workspace_id:
                project = replace(project, acting_for=acting_for)
            history = (
                await private_thread_history(
                    workspace_id,
                    project.dir_name if project is not None else None,
                    thread_id,
                    identity.sender,
                    start.history_sources,
                )
                if identity.shared and thread_id
                else None
            )
            return project, history

        # The bot's scope and ceiling decide the servers the direct tools may
        # bind: one out of the turn's reach spends none of the budget and
        # opens no client.
        scope = bot.scope
        with scope.bound():
            reach = turn_reach(registry_servers(tool_view.mcp_registry), scope.ceiling)
        # Independent reads; a failed one raises out of the gather.
        (project, thread_history), direct_mcp, chat_handle, refused = await asyncio.gather(
            project_reads(),
            # The connectors are the workspace owner's, as on the computer.
            direct_tools_for_turn(
                session,
                user_id=identity.owner,
                workspace_id=workspace_id,
                view=tool_view,
                servers=reach,
            ),
            _chat_handle(thread_id if bot.bot_id else None),
            bot_memory.refusals(bot, sender=identity.sender, teammate=teammate),
        )
        # A teammate's call runs as the owner, who said yes in advance to their
        # own agents' orders alone.
        if ask_every_order or teammate is not None:
            direct_mcp.ask_every_order()
        if bot.bot is not None and bot.bot.memory_from_home:
            # Before the build, whose first read of the bot's memory finds it.
            await bot_memory.copy_from_home(
                session, bot.bot.memory.bot_id, owner_id=identity.owner,
                home_id=acting_for or workspace_id, project=project,
                away=acting_for not in (None, workspace_id),
            )
        own_bot = bot.bot
        # Off the resolve, not the bind, so it moves only when a setting does.
        user_profile = with_pack_profile(user_profile, tool_view.turn_profile)
        if own_bot is not None:
            # A new dict: the profile read may be the cached one, shared.
            user_profile = {**(user_profile or {}), **own_bot.profile(role)}
            if own_bot.group_bot is not None:
                _post, caller, _chat_workspace = call
                if own_bot.group_bot.shared:
                    caller = identity.sender
                # Its files are read from where the turn runs.
                own_bot = replace(
                    own_bot,
                    group_bot=replace(
                        own_bot.group_bot,
                        workspace_id=workspace_id,
                        answers=answers,
                        caller=caller,
                        chat=bot.chat,
                    ),
                )
        return cls(
            identity=identity,
            thread_id=thread_id,
            workspace_id=workspace_id,
            role=role,
            project=project,
            tool_view=tool_view,
            user_profile=user_profile,
            direct_mcp=direct_mcp,
            computer_id=session.computer_id,
            thread_history=thread_history,
            transcript_origin=start.origin,
            member_context=member_context,
            bot=own_bot,
            chat_handle=chat_handle,
            scope=scope,
            memory_refusals=refused,
        )

    def own_chat(self, turn_index: int | None = None) -> OwnChat | None:
        """The bot's own chat, for a bot that answers in messages: it talks
        there by what it posts, and may quote the chat's messages. None for
        any other agent. ``turn_index`` is the turn's; a build between turns
        has none."""
        if self.bot is None or not self.bot.answers_in_messages:
            return None
        return OwnChat(self.thread_id, self.chat_handle, turn_index)

    def build_kwargs(self, turn: TurnIds | None = None) -> dict[str, Any]:
        """The arguments ``build_agent_graph_with_session`` takes from these.
        ``turn`` names a turn's run, for what the packs make per turn
        (``turn_inputs``); a call between turns has none."""
        from src.packs import turn_inputs
        from src.server import runtime
        from src.server.services.preview_links import cache_tool_preview

        return {
            "user_id": self.identity.sender,
            "owner_id": self.identity.owner,
            "own_data": not self.identity.shared,
            "user_profile": self.user_profile,
            "thread_id": self.thread_id,
            "store": runtime.store,
            "on_signed_url": partial(cache_tool_preview, workspace_id=self.workspace_id),
            "direct_mcp": self.direct_mcp,
            "project": self.project,
            "tool_view": self.tool_view,
            "role": self.role,
            "claude_code_launcher": self.claude_code_launcher,
            "thread_history": self.thread_history,
            "transcript_origin": self.transcript_origin,
            "member_context": self.member_context,
            # A bot that answers in messages talks in its conversation by
            # what it posts there.
            "own_chat": self.own_chat(turn.turn_index if turn is not None else None),
            # A seated bot reads the group chats it is called in, and one
            # that speaks in messages posts in them.
            "group_bot": self.bot.group_bot if self.bot is not None else None,
            "part_inputs": self._in_scope(turn_inputs(turn)) if turn is not None else {},
            "parts_scope": self.scope.parts,
            "tool_ceiling": self.scope.ceiling,
            "bot_memory": self.scope.bot_memory,
            "memory_refusals": self.memory_refusals,
        }

    def _in_scope(self, inputs: dict[str, Any]) -> dict[str, Any]:
        """The packs' turn inputs, less those of the packs the turn's scope
        leaves out, which nothing in its build reads."""
        if self.parts_scope is None:
            return inputs
        running = {part.name for part in self.parts_scope}
        return {name: value for name, value in inputs.items() if name in running}

    async def scoped(self, stream: AsyncIterator[Any]) -> AsyncIterator[Any]:
        """Drive a run's stream with the turn's agent parts
        (``harness.agent.parts.scope``), in the run's own task, so the
        middleware reads, as it runs, the parts the agent was built with;
        what the run starts inherits them. Every turn sets it, a thread with
        no bot to every installed part, so a turn started from another's
        task never runs with that one's."""
        from contextlib import aclosing

        with self.scope.bound():
            async with aclosing(stream):
                async for event in stream:
                    yield event

    def claude_code_launcher(
        self, sandbox: Sandbox, admitted: Admitted, queue: CliQueue | None = None, *,
        slot_wait_s: float | None = None,
    ) -> Launcher:
        """Where a Claude Code CLI runs, a turn's or a subagent's, and the token
        it signs in with, by what admission let it run on (``admitted``).
        ``slot_wait_s`` is how long a CLI on an own computer waits for a slot
        there, a subagent's shorter than a turn's, and ``queue`` is told while
        it waits. Imported here, never at the top: the SDK loads only for such a CLI."""
        from src.server.services.claude_code.launchers import turn_launcher

        return turn_launcher(
            sandbox, computer_id=self.computer_id, workspace_id=self.workspace_id, user_id=self.identity.sender,
            admitted=admitted, slot_wait_s=slot_wait_s, queue=queue,
        )
