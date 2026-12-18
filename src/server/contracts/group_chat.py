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


@dataclass(frozen=True)
class GroupBot:
    """The bot a turn reads and posts in group chats as."""

    bot_id: str
    owner_id: str
    #: Where its turn runs, which its files are read from; None for a post with none.
    workspace_id: Optional[str] = None
    #: The post whose call the turn answers; None for a turn no call opened.
    answers: Optional[str] = None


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
