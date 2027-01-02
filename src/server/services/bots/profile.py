"""Who the agent is on a turn in a bot's own conversation: the bot's name, what
the person asked of it and how it works.

The bot is read once, when its turn is admitted (``read_bot_turn``), into a
``BotTurn``: the prompt section, whether ``send_message`` posts into the
conversation and where a hand-off goes by default all follow from that one
read. A turn on a bot's thread that cannot read its bot is refused rather
than run as an ordinary agent.

A bot that keeps its own description (``keeps_description``) reads it as
notes the server keeps from the conversation (``notes.py``), never as what
the person asked of it, and a bot with none yet is told the person left its
purpose to the conversation. A description the person wrote reads as it
always has.

It rides the profile block as a turn key rather than the static prompt: the
person edits a bot while its conversation is weeks old, and the static prompt
is pinned per thread, while a profile change reaches the next turn as a
``profile_changed`` row against a block that stays as it was. The server adds
the key only for a thread that is a bot's conversation, so every other
thread's block, a subagent's and a shared workspace's are as they were. Its
section is ``slots/user_profile.sections/runtime.md.j2`` beside the server's
agent part.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from typing import Any, Optional

from harness.agent.bot_memory import BotMemory
from harness.agent.roles import AgentRole
from src.server.contracts.group_chat import GroupBot
from src.server.contracts.turn_kinds import posted_by_server
from src.server.models.bot import BotTone, BotToolsSettings, ReplyStyle, WorkStyle, settings_of

#: The profile key a bot conversation's turn adds.
BOT_KEY = "bot"

#: The Chief of Staff's default for work beyond a quick answer, by the bot's
#: ``work_style``. ``auto`` has none: ``<role>`` already says what to hand off.
#: An analyst has no analysts to hand to, so its turn carries no style.
WORK_STYLES = {
    "hand_off": (
        "Hand work off by default: anything beyond a quick answer goes to an "
        "analyst with `delegate_to_analyst`. Do it here yourself when it is "
        "light, when it draws several workspaces together, or when the user "
        "asks you to."
    ),
    "in_chat": (
        "Do the work here in this conversation by default, research included: "
        "the user set you up that way, and it holds over any preference to hand "
        "work off. Hand it to an analyst when they ask, or when it is long work "
        "a workspace should keep."
    ),
}

#: What a Chief of Staff's turn is told of the workspace the person set for
#: its bot, by name: the bot's work stays there unless they explicitly ask
#: otherwise. The bot itself runs in Home, so its work stays in the workspace
#: by being handed to it. Without the sentence the bot cannot tell that a
#: hand-off may leave ``workspace_id`` out, and deepseek-flash asked to create
#: a workspace named after the company on 2 of 6 hand-offs.
HANDS_TO = (
    'Keep work in the "{name}" workspace, the one the user set for you: beyond a quick '
    "answer, hand it off there rather than doing it here, unless they explicitly ask otherwise."
)

#: The same for a bot set to do its work in the chat, whose own work the
#: person asked for here: only its hand-offs are the workspace's.
HANDS_TO_IN_CHAT = (
    'Keep the work you hand off in the "{name}" workspace, the one the user set for you, '
    "unless they explicitly ask for another."
)

#: What a bot that answers in messages is told of its replies, by its
#: ``reply_style``. ``one_answer`` has none: its turn answers as any other
#: does, in its final answer, and its section is as it was before bots
#: could send messages. The prompt says only that its messages are what the
#: user sees: the app hides its closing prose, and still shows a final answer
#: as the reply when a turn posted nothing, a fallback the model is not told.
#: ``final`` on the last message ends the turn there, so no closing prose is
#: written: without the stop, models recapped what they had just sent on
#: most turns, whatever the prompt said of the flag.
_MESSAGES = (
    "Talk like a colleague in a chat: everything the user should see goes "
    "out through send_message, one message per call, which they see the "
    "moment you send it. When the work takes more than a quick look, your "
    "first call is a send_message saying in a line what you are on; then "
    "send the result when you have it, and nothing for the steps between. "
    "Keep each message short, the result or what you did first, with no "
    "headings, long lists or reports; {long} When you answer or come "
    "back to a message that is not the newest in the chat, pass its id as "
    "quote. Assume send_message is "
    "the only way the user sees anything from you: nothing you write outside "
    "it reaches them. Send the message that finishes your reply with final "
    "set; nothing runs after that step{last}."
)
REPLY_STYLES = {
    "messages": _MESSAGES.format(
        long="put anything long in a file and say where it is.",
        last=", so save anything first or in the same step",
    ),
}
#: The same on a turn that saves nothing, which has no file to put it in.
READS_ONLY_REPLY_STYLES = {
    "messages": _MESSAGES.format(
        long=(
            "you can save no file here, so what needs more room goes in "
            "further messages."
        ),
        last="",
    ),
}

#: How replies read, by the bot's ``tone``. A bot with none has no line.
TONES: dict[BotTone, str] = {
    "brief": "Keep replies short: lead with the answer or result, then only what they need.",
    "warm": "Write warmly and personally, as a friendly colleague who knows them.",
    "formal": "Write in a measured register: complete sentences, no slang or casual phrasing.",
}

#: How wide a bubble is, by the device the turn was sent from (``--bot-cap``
#: in the web's ``botSurface.css`` on a desktop; the phone's column on a phone).
_BUBBLE_WIDTH = {"desktop": " up to 576 px wide", "phone": " about 350 px wide"}
#: How much wider a widget is drawn than that: on a desktop it fills the chat
#: column, in the frame its render check uses (``WIDGET_WIDTH`` in
#: ``widget_render.py``); on a phone both are the column.
_WIDGET_WIDTH = {"desktop": " up to 754 px wide"}


def surface_rules(device: Optional[str], *, sends_messages: bool) -> str:
    """The surface paragraph of every turn in a bot's own conversation, in
    place of the web line, which describes a column of prose rather than the
    chat bubbles the app draws there. The server draws that chat, so it states
    the paragraph as a client states its own (``ChatRequest.surface_rules``),
    on every turn whatever client or path sent it, and the thread states it
    once rather than taking it back on a turn that names no surface.

    ``device`` is the request's; with none the paragraph names no width. A bot
    that answers in messages is told the bubbles are what it sends with
    ``send_message``: without that, deepseek-flash answered a quick question
    in prose on 2 of 8 turns, and on none of 8 with it."""
    on = f", on a {device}" if device in _BUBBLE_WIDTH else ""
    read = "; they read what you send with send_message," if sends_messages else ","
    return (
        f"Surface web{on}: this is your chat with the user in the app{read} drawn "
        f"as chat bubbles{_BUBBLE_WIDTH.get(device or '', '')}. Markdown renders "
        "in a bubble; a widget or chart you show appears as its own bubble"
        f"{_WIDGET_WIDTH.get(device or '', '')}, and a "
        "file you link is attached under your message. Link a conversation you "
        "name as [its title](/chat/t/<handle or thread_id>), which opens it in "
        "the app."
    )


#: What a change row says of a bot set to give one answer a turn. Its block
#: prints nothing for it, so this reaches the model only as the row a switch
#: from messages files, where the frozen block still tells it to send them.
ONE_ANSWER_ROW = (
    "One answer a turn: your final answer is your reply, and send_message does "
    "not post in this conversation."
)

#: The change row's label for kept notes, where a written description's is
#: "Your instructions from the user".
NOTES_LABEL = "Notes on what the user uses you for"

#: The notes field's value for a bot that keeps its description and has none
#: yet: what its block says in their place, so handing the description to the
#: bot states the rule that replaces it, and the first notes read as a change.
NO_NOTES_ROW = (
    "none yet: help with whatever the user brings, without asking them to "
    "define your job"
)

# The tags around the person's words; their words may not open or close one.
_TAGS = re.compile(r"<(?=/?(?:bot_instructions|bot_notes|user_profile)\b)", re.IGNORECASE)


def _quoted(text: Any) -> str:
    """The person's words with no ``<bot_instructions>``, ``<bot_notes>`` or
    ``<user_profile>`` tag left in them, as ``escape_tag`` keeps the
    harness's own tags."""
    return _TAGS.sub("&lt;", str(text or ""))


@dataclass(frozen=True)
class BotTurn:
    """A bot as a turn in its own conversation runs it, read once at the
    turn's admission. ``hands_to`` is the workspace a bot of reach ``all``
    hands work to when a hand-off names none (``BOT_HANDS_TO_CONFIG_KEY``);
    the hand-off checks it as it checks a named one, so a workspace deleted
    since is refused as not found. ``hands_to_name`` is that workspace's
    name, where the read gave one (``get_turn_bot``)."""

    name: str
    handle: str
    description: str
    keeps_description: bool
    work_style: WorkStyle
    reply_style: ReplyStyle
    hands_to: Optional[str]
    hands_to_name: Optional[str] = None
    #: The bot as it posts in group chats, when it has a seat that counts on a
    #: shared workspace (answering in messages, with ``send_message``). A bot
    #: with none has its tools as they were.
    group_bot: Optional[GroupBot] = None
    #: The profile the bot runs under, its tool ceiling and its tone, as the
    #: person set them; None is the deployment's default and no limit.
    profile_name: Optional[str] = None
    tone: Optional[BotTone] = None
    tools: Optional[BotToolsSettings] = None
    #: For a workspace bot, where it was set up, as its section names it
    #: (:func:`shared_by`); None for a person's.
    shared_by: Optional[str] = None
    #: Whether its turn saves nothing (``TurnScope``), so its section points
    #: at no file or memory to keep anything in.
    reads_only: bool = False
    #: What it keeps for itself; None for a turn read with no bot row's id.
    memory: Optional[BotMemory] = None
    #: Whether Home's memory and agent.md, which it kept before it had its
    #: own, are still to be copied to it (``bots.memory.copy_from_home``):
    #: ``all``, ``open_work`` or None.
    memory_from_home: Optional[str] = None

    @classmethod
    def of_row(cls, row: Mapping[str, Any]) -> BotTurn:
        from src.server.database.shared_workspaces import is_holder

        settings = settings_of(row)
        shared = is_holder(row.get("user_id"))
        hands_to = row.get("reach") == "all" and row.get("workspace_id")
        return cls(
            shared_by=shared_by(row),
            name=row["name"],
            handle=row["handle"],
            description=row["description"],
            keeps_description=settings.keeps_description,
            work_style=settings.work_style,
            reply_style=settings.reply_style,
            hands_to=str(row["workspace_id"]) if hands_to else None,
            hands_to_name=(row.get("workspace_name") or None) if hands_to else None,
            profile_name=settings.profile,
            tone=settings.tone,
            tools=settings.tools,
            memory=BotMemory(
                str(row["bot_id"]), in_home=row.get("reach") == "all" and not shared, shared=shared
            ),
            memory_from_home=row.get("memory_from_home"),
        )

    @property
    def answers_in_messages(self) -> bool:
        """Whether the bot talks in its own conversation by the messages it
        posts there, so ``send_message`` with no target posts in it."""
        return self.reply_style == "messages"

    def shows_only_posts(self, query_type: Optional[str], platform: Optional[str]) -> bool:
        """Whether the chat draws a turn of this bot's conversation by what it
        posts alone: one the server posted (``posted_by_server``: a wake, a
        report-back, another agent's message, a restart's resume) in the
        conversation of a bot that answers in messages. Nobody asked it
        anything, so its prose is work the chat keeps shut, and one that
        posted nothing shows nothing (``conversationVoice`` in the app)."""
        return self.answers_in_messages and posted_by_server(query_type, platform)

    def surface_rules(self, device: Optional[str]) -> str:
        """This bot's surface paragraph (:func:`surface_rules`)."""
        return surface_rules(device, sends_messages=self.answers_in_messages)

    def profile(self, role: AgentRole) -> dict[str, Any]:
        """The key the turn adds to the profile: what the bot's section and
        its change rows read."""
        bot: dict[str, Any] = {
            "name": self.name,
            "handle": self.handle,
            "instructions": self.description,
        }
        if self.keeps_description:
            # Only when on, so a bot whose person wrote its description reads
            # exactly as before.
            bot["keeps_description"] = True
        if role == "chief_of_staff":
            bot["work_style"] = self.work_style
            if self.hands_to_name:
                bot["hands_to"] = self.hands_to_name
        bot["reply_style"] = self.reply_style
        if self.tone:
            bot["tone"] = self.tone
        if self.shared_by:
            bot["shared_by"] = self.shared_by
        if self.reads_only:
            bot["reads_only"] = True
        return {BOT_KEY: bot}


def shared_by(row: Mapping[str, Any]) -> Optional[str]:
    """Where a workspace bot was set up, as its section's first sentence
    names it: its shared workspace, by the name it has now
    (``get_turn_bot``'s ``workspace_name``); None for a person's bot."""
    from src.server.database.shared_workspaces import is_holder

    if not is_holder(row.get("user_id")):
        return None
    name = " ".join(str(row.get("workspace_name") or "").split())
    return f'The "{_quoted(name)}" shared workspace' if name else "A shared workspace"


async def read_bot_turn(bot_id: Optional[str], *, user_id: str) -> Optional[BotTurn]:
    """The bot whose own conversation a turn is on, or None for any other
    thread and for a bot deleted since the thread was read, whose thread is
    then an ordinary one. A failed read raises, so the turn is refused, as a
    database error is, rather than run as an ordinary agent."""
    if not bot_id:
        return None
    from src.server.database.bots import get_turn_bot

    row = await get_turn_bot(bot_id, user_id)
    if row is None:
        return None
    from src.server.services.bots.seats import has_counting_seat

    bot = BotTurn.of_row(row)
    if bot.shared_by is not None:
        # A workspace bot sits nowhere: a turn in its conversation for a
        # chat answers one call, as its caller (``GroupBot.caller``, filled
        # from the turn's stamp), and posts where that caller may call it.
        return replace(bot, group_bot=GroupBot(str(bot_id), user_id, shared=True))
    if not await has_counting_seat(user_id, str(bot_id)):
        return bot
    return replace(bot, group_bot=GroupBot(str(bot_id), user_id))


@dataclass(frozen=True)
class _Section:
    """The bot as its profile key states it, which its section and rows
    print: the person's words quoted, the styles as the text they print.
    ``replies`` is the block's text, ``reply_row`` a change row's, which
    alone names a bot that gives one answer a turn."""

    name: str
    handle: str
    instructions: str
    keeps_description: bool
    work_style: Optional[str]
    replies: Optional[str]
    reply_row: Optional[str]
    hands_to: str
    tone: Optional[str] = None
    shared_by: Optional[str] = None
    reads_only: bool = False

    @classmethod
    def of(cls, user_profile: Mapping[str, Any]) -> Optional[_Section]:
        bot = user_profile.get(BOT_KEY)
        if not isinstance(bot, Mapping) or not bot.get("name"):
            return None
        work_style = bot.get("work_style")
        reply_style = bot.get("reply_style")
        reads_only = bool(bot.get("reads_only"))
        styles = READS_ONLY_REPLY_STYLES if reads_only else REPLY_STYLES
        replies = styles.get(reply_style) if isinstance(reply_style, str) else None
        hands_to = bot.get("hands_to")
        tone = bot.get("tone")
        return cls(
            name=_quoted(bot["name"]),
            handle=_quoted(bot.get("handle")),
            instructions=_quoted(bot.get("instructions")).strip(),
            keeps_description=bool(bot.get("keeps_description")),
            work_style=WORK_STYLES.get(work_style) if isinstance(work_style, str) else None,
            replies=replies,
            tone=TONES.get(tone) if isinstance(tone, str) else None,
            reply_row=ONE_ANSWER_ROW if reply_style == "one_answer" else replies,
            shared_by=_quoted(bot["shared_by"]) if bot.get("shared_by") else None,
            reads_only=reads_only,
            hands_to=(
                (HANDS_TO_IN_CHAT if work_style == "in_chat" else HANDS_TO).format(
                    name=_quoted(hands_to)
                )
                if hands_to
                else ""
            ),
        )


class _BotProfile:
    """The bot's section of the profile block and the lines its rows name."""

    turn_keys = (BOT_KEY,)

    def fields(self, snapshot: Any) -> Mapping[str, str]:
        """Each line on its own, so an edit to the instructions names only
        them. The instructions read on one line in a row, which lists a field
        per line. Kept notes are a field of their own, which before any are
        written says what the block says in their place, so the first ones
        arrive as a changed field and a person taking the description over
        reads as the notes going."""
        bot = _Section.of(snapshot.user_profile)
        if bot is None:
            return {}
        rendered = {"Your name": f"{bot.name} (`@{bot.handle}`)"}
        description = " ".join(bot.instructions.split())
        if bot.shared_by:
            rendered["Your instructions"] = description
        elif not bot.keeps_description:
            rendered["Your instructions from the user"] = description
        else:
            rendered[NOTES_LABEL] = description or NO_NOTES_ROW
        if bot.work_style:
            rendered["Your work style"] = bot.work_style
        if bot.hands_to:
            rendered["Your workspace"] = bot.hands_to
        if bot.reply_row:
            rendered["Your replies"] = bot.reply_row
        if bot.tone:
            rendered["Your tone"] = bot.tone
        return rendered

    def template_vars(
        self,
        user_profile: Mapping[str, Any],
        user_data_counts: Mapping[str, Any] | None,
    ) -> Mapping[str, Any]:
        bot = _Section.of(user_profile)
        if bot is None:
            return {"bot": None}
        return {
            "bot": {
                "name": bot.name,
                "handle": bot.handle,
                "instructions": bot.instructions,
                "keeps_description": bot.keeps_description,
                "work_style": bot.work_style,
                "hands_to": bot.hands_to,
                "reply_style": bot.replies,
                "tone": bot.tone,
                "shared_by": bot.shared_by,
                "reads_only": bot.reads_only,
            }
        }

    def at_build(
        self, user_profile: Mapping[str, Any], skills: Iterable[str]
    ) -> Mapping[str, Any]:
        return {}


PROFILE = _BotProfile()
