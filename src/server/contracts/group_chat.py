"""Group chats: a shared workspace's threads where its members write to each
other and call their own bots, and the workspace's agent never runs.

A thread is one from when it is made (``conversation_threads.group_chat``,
migration 179) and never stops being one. :func:`is_group_chat` is the one
Python test of it, as ``database.conversation._sql.group_chat`` is the one
SQL test, and :func:`refuse_turn` the one refusal every way into a turn of
the thread's agent answers with.

The words a bot reads for one come from here too: the mention's frame
(``report_back.mention``), ``send_message``'s target
(``src/tools/messaging/group_chat.py``) and ``la groups``
(``thread_posts.bot_reads``). "Thread" stays
the word for the user's own conversations (thread handles, ``la threads``,
``message_agent``), so a bot never mistakes one for the other.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Optional

from src.server.contracts.message_refs import message_ref
from src.server.contracts.refusals import Refusal

GROUP_CHAT = "group chat"
GROUP_CHATS = "group chats"
#: The address of one, before its thread's handle: ``group:tsmc-capex-4248``.
GROUP_PREFIX = "group:"
#: The block a mention quotes the group chat's recent messages in.
MESSAGES_TAG = "group_chat_messages"
#: The most a spot's anchor holds, as text; migration 179 holds the same check.
ANCHOR_MAX_BYTES = 65536

#: The code of :func:`refuse_turn`.
TURN_REFUSED = "group_chat"
#: The code of :func:`refuse_chat_conversation`.
CHAT_CONVERSATION_REFUSED = "bot_chat_conversation"

#: The run config key naming the member whose call to another person's bot
#: the turn answers (``bots.teammate_turns``), or that led to it. The turn runs as
#: the bot's owner, but a teammate's words carry none of the owner's
#: authority: the tools that act past the turn's own computer and chat on
#: the owner's say read it (:func:`teammate_call`).
TEAMMATE_CALL_CONFIG_KEY = "teammate_call"


def teammate_call(config: Optional[Mapping[str, Any]]) -> Optional[str]:
    """The member whose call a run with ``config`` answers when that is not
    the bot's owner; None for any other run."""
    configurable = (config or {}).get("configurable") or {}
    return configurable.get(TEAMMATE_CALL_CONFIG_KEY) or None


@dataclass(frozen=True)
class ChatFor:
    """The group chat a workspace bot's conversation is for."""

    thread_id: str
    #: Whether the chat is another workspace's.
    outside: bool


@dataclass(frozen=True)
class GroupBot:
    """The bot a turn reads and posts in group chats as."""

    bot_id: str
    owner_id: str
    #: Where its turn runs, which its files are read from; None for a post with none.
    workspace_id: Optional[str] = None
    #: The post whose call the turn answers; None for a turn no call opened.
    answers: Optional[str] = None
    #: The person whose post called the bot; None means its owner, or a turn
    #: no call opened.
    caller: Optional[str] = None
    #: A workspace bot, whose owner is its shared workspace's holder: each
    #: call runs as its caller, who is then the person it works for
    #: (:attr:`user`), and it posts only where it may be called for them.
    shared: bool = False
    #: The group chat its turn's conversation is for, in a workspace bot's
    #: conversation for one, which bounds the chats the turn may name
    #: (:meth:`names`). None for any other turn, a private chat's included.
    chat: Optional[ChatFor] = None

    @property
    def user(self) -> str:
        """The person the bot works for: a workspace bot's caller, any other
        bot's owner. A workspace bot with no call has none, and reads as
        itself (its holder), in the chats ``shared_calls.readable`` allows."""
        return self.caller if self.shared and self.caller else self.owner_id

    def names(self, thread_id: str, workspace_id: str) -> bool:
        """Whether the turn may name the group chat ``thread_id`` of
        ``workspace_id`` at all. In a conversation for a chat, more people
        than the caller read what the turn is told: for another workspace's
        chat that chat alone, so what it read there goes to no other, and
        else the chats of the bot's own workspace, whose people all read the
        conversation and may not reach the caller's other workspaces."""
        if self.chat is None:
            return True
        if self.chat.outside:
            return str(thread_id).lower() == self.chat.thread_id
        return str(workspace_id).lower() == str(self.workspace_id).lower()


def is_group_chat(thread: Optional[Mapping[str, Any]]) -> bool:
    """Whether a thread row (any read carrying ``group_chat``) is one."""
    return bool(thread and thread.get("group_chat"))


def turn_refusal() -> Refusal:
    return Refusal(
        status_code=409,
        detail={
            "code": TURN_REFUSED,
            "type": TURN_REFUSED,
            "message": "This is a group chat: only the bots members call answer here, "
            "and no agent runs in it.",
        },
    )


def refuse_turn(thread: Optional[Mapping[str, Any]]) -> None:
    """Refuse what would start or change a turn of the thread's agent, or
    make the thread something a group chat is not, when it is one."""
    if is_group_chat(thread):
        raise turn_refusal()


def is_chat_conversation(thread: Optional[Mapping[str, Any]]) -> bool:
    """Whether a thread row is a workspace bot's conversation for one group
    chat, which that chat's calls alone run turns in: not once a reset, a
    move or a delete took the bot off it.

    This and :func:`chat_for` index the row: one read without the deciding
    columns raises, since it would pass for an ordinary thread."""
    return thread is not None and (
        thread["bot_chat_id"] is not None
        and thread["bot_id"] is not None
        and thread["bot_role"] == "conversation"
    )


def chat_for(thread: Optional[Mapping[str, Any]]) -> Optional[ChatFor]:
    """The group chat a workspace bot's conversation is for; None for any
    other thread. It holds once the bot is off the conversation too, which
    keeps what the chat said: a turn in one for another workspace's chat
    saves nothing to the bot's workspace, whose people may not read that
    chat."""
    if thread is None:
        return None
    chat, shared = thread["bot_chat_id"], thread["workspace_shared_at"]
    return None if chat is None else ChatFor(str(chat).lower(), outside=shared is None)


def is_outside_conversation(thread: Optional[Mapping[str, Any]]) -> bool:
    """Whether it is one for another workspace's group chat."""
    chat = chat_for(thread)
    return chat is not None and chat.outside


def refuse_chat_conversation(thread: Optional[Mapping[str, Any]]) -> None:
    """Refuse what a person would start or change in such a conversation."""
    if is_chat_conversation(thread):
        raise Refusal(
            status_code=409,
            detail={
                "code": CHAT_CONVERSATION_REFUSED,
                "type": CHAT_CONVERSATION_REFUSED,
                "message": "The bot answers a group chat here. Reply in the group chat.",
            },
        )


def group_address(handle: str) -> str:
    return f"{GROUP_PREFIX}{handle}"


def is_group_address(target: str | None) -> bool:
    return (target or "").strip().lower().startswith(GROUP_PREFIX)


def group_ref(target: str) -> str:
    """The handle (or id) a group chat's address names, with the message's
    number when it names one; ``target`` itself without the prefix."""
    target = target.strip()
    return target[len(GROUP_PREFIX):].strip() if is_group_address(target) else target


def message_address(handle: str, number: int) -> str:
    """The address of one post, ``group:<handle>#<number>``."""
    return group_address(message_ref(handle, number))
