"""Which group chat, and which message of it, a bot's address names.

A bot names them ``group:<handle>`` and ``group:<handle>#<number>``, in
``send_message`` (``src/tools/messaging/group_chat.py``) and in ``la groups``
(``thread_posts.bot_reads``), and both refuse what it may not reach in the
words here.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Optional

from src.server.contracts.group_chat import (
    GROUP_CHAT,
    GROUP_CHATS,
    GroupBot,
    group_address,
    group_ref,
)
from src.server.contracts.message_refs import message_ref, split_ref
from src.server.database import thread_posts as posts_db
from src.server.utils.pg_sanitize import normalize_uuid

#: Why a bot may not use a group chat, by ``service.BotRefusal``.
REFUSALS = {
    "not_seated": (
        f"You are not in that {GROUP_CHAT}. The user can add you if its "
        "workspace allows members' bots."
    ),
    "not_called": (
        f"You were never called in that {GROUP_CHAT}, so you cannot read it until the user "
        "calls you there. You can still post in it."
    ),
    "access_changed": (
        f"Who can reach that {GROUP_CHAT} changed while you sent this, so nothing was sent. "
        "Send it again."
    ),
    "files_held_full": (
        f"The space for files in {GROUP_CHATS} is full, so nothing was sent. Send the text "
        "alone, or smaller files."
    ),
}


class Unreached(Exception):
    """An address the bot may not use: ``code``, and the line it reads."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def refused(reason: str, ref: str) -> Unreached:
    """A ``service.BotRefusal`` of the chat or message ``ref`` names."""
    if reason == "thread_not_found":
        return Unreached(
            "group_chat_not_found",
            f'No {GROUP_CHAT} you can reach is "{ref}". `la message targets` lists the ones you '
            "can.",
        )
    if reason == "message_not_found":
        handle, number = split_ref(ref)
        return Unreached(
            reason,
            f"{group_address(handle)} has no message #{number}. "
            f"`la groups read {group_address(handle)}` shows its latest, if you were called "
            "there.",
        )
    return Unreached(reason, REFUSALS[reason])


@dataclass(frozen=True)
class Reached:
    thread_id: str
    #: The chat's handle as the bot addresses it.
    handle: str
    title: Optional[str]
    #: The post the address's number names, a comment's included.
    post: Optional[dict[str, Any]] = None
    #: The chat's id where the address gave one, which is how the listing
    #: names a chat whose handle another shares.
    by_id: bool = False

    @property
    def named(self) -> str:
        """What an address of this chat names it by: as the bot named it, so
        an address it reads back reaches the same chat."""
        return self.thread_id if self.by_id else self.handle

    def ref(self, number: int) -> str:
        """A message of this chat, named as the chat is."""
        return message_ref(self.named, number)

    @property
    def top_id(self) -> Optional[str]:
        """The message the post is, or is a comment on."""
        return (self.post.get("parent_id") or self.post["post_id"]) if self.post else None

    @property
    def top_number(self) -> Optional[int]:
        return (self.post.get("parent_number") or self.post["number"]) if self.post else None


async def _read_by(bot: GroupBot) -> list[str]:
    """The workspaces whose group chats a workspace bot reads as itself."""
    from src.server.database.shared_bots import callees
    from src.server.services.bots.shared_calls import readable_workspaces

    row = (await callees([bot.bot_id])).get(bot.bot_id)
    if row is None or bot.workspace_id is None:
        return []
    found = await readable_workspaces(row, holder_id=bot.owner_id, workspace_id=bot.workspace_id)
    return [str(s["workspace_id"]) for s in found]


async def reach(bot: GroupBot, address: str, *, to_read: bool = False) -> Reached:
    """The chat ``address`` names for ``bot`` (with or without ``group:``),
    which it may post in now, or with ``to_read`` read, and the post its
    number names. Raises :class:`Unreached`."""
    from src.server.services import thread_handles
    from src.server.services.thread_posts.service import bot_may_post, bot_may_read

    ref, number = split_ref(group_ref(address))
    # A chat is named as the person the bot works for names it: a workspace
    # bot's caller, whose reach is all it has; a workspace bot with no call
    # reads as itself, in the workspaces whose chats it reads.
    within = await _read_by(bot) if bot.shared and not bot.caller else None
    found = await thread_handles.resolve(bot.user, ref, within=within) if ref else None
    # Before anything of the chat is read into an answer.
    if found is None or not bot.names(found.thread_id, found.workspace_id):
        raise refused("thread_not_found", ref)
    allowed = bot_may_read if to_read else bot_may_post
    if reason := await allowed(bot.bot_id, bot.owner_id, found.thread_id, caller=bot.caller):
        raise refused(reason, ref)
    by_id = normalize_uuid(ref) is not None
    reached = Reached(found.thread_id, found.handle or ref, found.title, by_id=by_id)
    if number is None:
        return reached
    post = await posts_db.numbered(found.thread_id, number)
    if post is None:
        raise refused("message_not_found", reached.ref(number))
    return replace(reached, post=post)
