"""The agent profiles a bot may run with: which running packs' agent parts
its turns are built and run with.

Derived from the running packs, never stored: ``general`` carries no pack,
each running pack with an agent part gives a profile named after it,
carrying that pack alone, and where two or more do, ``all`` carries every
one. ``src.packs`` refuses a pack named after either of the base's two.
Every deployment has a default (``default_profile``), the profile that
carries every installed part: ``general`` with no pack, the one pack with
one, ``all`` with several. A bot with no profile runs with it, as a thread
with no bot runs; a bot whose profile no longer runs (its pack was taken out
of the config) runs with ``general``, never with packs it was not set to.

A turn reads its bot's profile and tool switches once, where it starts
(``TurnScope``), and binds them around everything it resolves, reads, builds
and runs.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from harness.agent.bot_memory import BotMemory
    from harness.agent.parts import AgentPart
    from harness.agent.subagents.ceiling import ToolCeiling
    from src.server.contracts.group_chat import ChatFor
    from src.server.models.bot import BotToolsSettings
    from src.server.services.bots.profile import BotTurn

logger = logging.getLogger(__name__)

#: The profile with no pack.
GENERAL = "general"
#: The profile with every running pack, where two or more run.
ALL = "all"


@dataclass(frozen=True)
class AgentProfile:
    #: ``general``, ``all`` or a running pack's name.
    name: str
    #: The names of the packs whose agent parts it carries.
    packs: tuple[str, ...]


def _pack_parts() -> tuple[AgentPart, ...]:
    from src.packs import agent_parts

    return agent_parts()


def profiles() -> tuple[AgentProfile, ...]:
    """``general``, then one per running pack with an agent part, in pack
    order, then ``all`` where there are two or more."""
    packs = tuple(part.name for part in _pack_parts())
    return (
        AgentProfile(GENERAL, ()),
        *(AgentProfile(name, (name,)) for name in packs),
        *((AgentProfile(ALL, packs),) if len(packs) > 1 else ()),
    )


def get_profile(name: str) -> AgentProfile | None:
    return next((profile for profile in profiles() if profile.name == name), None)


def _carries_all(profile: AgentProfile) -> bool:
    return set(profile.packs) == {part.name for part in _pack_parts()}


def default_profile() -> str:
    """The profile a bot with none runs with: the one that carries every
    running pack."""
    return next(profile.name for profile in profiles() if _carries_all(profile))


def running_name(name: str | None) -> str | None:
    """The profile a bot whose stored profile is ``name`` runs with: None
    (the default) for None, ``general`` for a name no profile has now (its
    pack left out of the config), never another pack's parts the person did
    not choose."""
    if name is None or get_profile(name) is not None:
        return name
    return GENERAL


def _resolved(name: str | None) -> AgentProfile:
    """The profile ``name`` runs with (``running_name``), with a log line for
    a stored one that no longer runs."""
    running = running_name(name)
    if running != name:
        logger.warning("[BOT_PROFILE] no agent profile %r runs here; running %r", name, running)
    profile = get_profile(running if running is not None else default_profile())
    assert profile is not None
    return profile


def _parts_of(profile: AgentProfile) -> tuple[AgentPart, ...]:
    """The server's own part, which runs in every profile, then the agent
    parts of the profile's packs, in install order
    (``install_agent_runtime``)."""
    from src.server.agent_runtime.part import RUNTIME

    return (RUNTIME, *(part for part in _pack_parts() if part.name in profile.packs))


def scope_parts(name: str | None) -> tuple[AgentPart, ...] | None:
    """The agent parts a turn of profile ``name`` runs with, for
    ``harness.agent.parts.scope``; None where that is every installed part,
    so such a turn runs exactly as one with no profile."""
    profile = _resolved(name)
    return None if _carries_all(profile) else _parts_of(profile)


@contextmanager
def _under(name: str) -> Iterator[None]:
    from harness.agent import parts

    with parts.scope(scope_parts(name)):
        yield


def tool_words(name: str) -> tuple[str, ...]:
    """The tool words a bot of profile ``name`` may switch off, in the order
    a reader lists them: every installed part's, under that profile."""
    from harness.agent.subagents.ceiling import tool_word_sets

    with _under(name):
        return tuple(tool_word_sets())


def switches(name: str) -> tuple[str, ...]:
    """The switches over servers a bot of profile ``name`` has:
    ``connectors``, then each class of server its parts tell apart."""
    from harness.agent.subagents.ceiling import CONNECTORS, server_classes

    with _under(name):
        return (CONNECTORS, *server_classes())


def tool_ceiling(tools: BotToolsSettings | None) -> ToolCeiling | None:
    """A bot's stored tool settings (``words_off``, ``switches_off``) as the
    ceiling its turns run under; None where they leave every tool on."""
    from harness.agent.subagents.ceiling import ToolCeiling

    if tools is None:
        return None
    return ToolCeiling.of(tools.words_off, tools.switches_off)


def declared_scopes() -> tuple[tuple[AgentPart, ...], ...]:
    """Every profile's parts that are not every installed part, for
    ``harness.agent.parts.install`` to put together at start."""
    return tuple(
        _parts_of(profile) for profile in profiles() if not _carries_all(profile)
    )


@dataclass(frozen=True)
class TurnScope:
    """The agent parts and the tool ceiling a turn runs with, read once where
    the turn starts from the bot whose own conversation the thread is: every
    installed part and no ceiling on any other thread, a thread a bot hands
    work to included. ``bound`` sets the parts and the ceiling for the
    block (``harness.agent.parts.scope``), so whatever it resolves, reads,
    builds and runs sees one set of parts, and a reader between turns the
    configuration the thread's pin is compared with. A workspace bot's
    conversation for another workspace's chat saves nothing
    (``ToolCeiling.saves_nothing``), its bot deleted since or not: the
    bot's whole workspace reads what a turn leaves there, and that chat is
    not theirs to read."""

    parts: tuple[AgentPart, ...] | None = None
    ceiling: ToolCeiling | None = None
    #: What the bot keeps for itself, which its prompt describes.
    bot_memory: BotMemory | None = None

    @classmethod
    def of(cls, bot: BotTurn | None, *, saves_nothing: bool = False) -> TurnScope:
        scope = EVERY_PART if bot is None else cls(
            scope_parts(bot.profile_name), tool_ceiling(bot.tools), bot.memory
        )
        if not saves_nothing:
            return scope
        from harness.agent.subagents.ceiling import ToolCeiling

        return replace(scope, ceiling=replace(scope.ceiling or ToolCeiling(), saves_nothing=True))

    @property
    def saves_nothing(self) -> bool:
        return self.ceiling is not None and self.ceiling.saves_nothing

    @contextmanager
    def bound(self) -> Iterator[None]:
        from harness.agent import parts

        with parts.scope(self.parts, ceiling=self.ceiling, bot_memory=self.bot_memory):
            yield


def _outside(chat: ChatFor | None) -> bool:
    return chat is not None and chat.outside


#: A thread with no bot's.
EVERY_PART = TurnScope()


@dataclass(frozen=True)
class TurnBot:
    """The bot whose own conversation a turn's thread is, read once where
    the turn starts (``read``), and passed to everything the turn resolves,
    builds and runs: the scope its config is resolved under is the one its
    agent is built and run with, and the bot its build reads is the one that
    scope came from, whatever a settings save or a delete writes in between. ``bot`` is
    None for a thread no bot holds and for a bot deleted since.
    ``chat`` is the group chat the thread is for (``group_chat.chat_for``),
    its bot deleted since or not, which every reader states, so none can
    build a turn for another workspace's chat with the bot's whole tools by
    leaving it out."""

    bot_id: str | None = None
    bot: BotTurn | None = None
    chat: ChatFor | None = None

    @property
    def scope(self) -> TurnScope:
        return TurnScope.of(self.bot, saves_nothing=_outside(self.chat))

    @classmethod
    async def read(
        cls, bot_id: str | None, *, user_id: str, chat: ChatFor | None
    ) -> TurnBot:
        """One read of the bot and its seat (``read_bot_turn``); none for a
        thread no bot holds. A failed read raises: the turn is refused rather
        than run as an ordinary agent."""
        if not bot_id:
            return cls(chat=chat) if chat is not None else NO_BOT
        from src.server.services.bots.profile import read_bot_turn

        bot = await read_bot_turn(bot_id, user_id=user_id)
        if bot is not None and _outside(chat):
            bot = replace(bot, reads_only=True)
        return cls(str(bot_id), bot, chat)

    @classmethod
    async def of_thread(cls, thread: Mapping[str, Any] | None, *, user_id: str) -> TurnBot:
        """The same from the thread's row (``get_thread_auth_meta``)."""
        from src.server.contracts.group_chat import chat_for
        from src.server.models.bot import conversation_bot_id

        return await cls.read(
            conversation_bot_id(thread), user_id=user_id, chat=chat_for(thread)
        )


#: A thread no bot holds.
NO_BOT = TurnBot()


async def read_turn_scope(thread: Mapping[str, Any] | None, *, user_id: str) -> TurnScope:
    """The scope of a turn on ``thread`` (``get_thread_auth_meta``), a bot's
    conversation or not, read where nothing has read the bot yet: before a
    turn's config is resolved. One read of the bot's row, which gives the
    profile and switches the turn's own read does (``read_bot_turn``, which
    reads its seat too); a failed read raises, as that one does."""
    from src.server.contracts.group_chat import chat_for
    from src.server.database.bots import get_turn_bot
    from src.server.models.bot import conversation_bot_id
    from src.server.services.bots.profile import BotTurn

    bot_id = conversation_bot_id(thread)
    row = await get_turn_bot(bot_id, user_id) if bot_id is not None else None
    return TurnScope.of(
        BotTurn.of_row(row) if row is not None else None,
        saves_nothing=_outside(chat_for(thread)),
    )


async def read_thread_scope(thread_id: str) -> TurnScope:
    """The scope the next turn on ``thread_id`` runs with, for a reader
    between turns that compares the thread's pin with it as that turn start
    would (``release.configuration``): the scope of the bot whose own
    conversation it is, every part for any other thread. One read of the
    thread's row, and one of the bot's for a bot's conversation."""
    from src.server.database.conversation.threads_read import get_thread_auth_meta

    row = await get_thread_auth_meta(thread_id)
    if row is None:
        return EVERY_PART
    return await read_turn_scope(row, user_id=str(row["user_id"]))
