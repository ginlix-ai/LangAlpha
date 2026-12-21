"""Reading ``message_agent``'s ``target``: a thread id or handle, a link to the
thread, or a bot's ``@handle``, which names the bot's conversation.

The app's "Copy link" gives ``https://<host>/chat/t/<thread id>``, and the
agent links a thread as ``[title](/chat/t/<handle or thread id>)``, so any
text holding ``/chat/t/<uuid>`` names that thread, whatever comes before or
after it, and one holding ``/chat/t/<handle>`` names the thread of that
handle, which the caller resolves.
"""

from __future__ import annotations

import re
import uuid

from src.server.models.bot import HANDLE_PATTERN as BOT_HANDLE
from src.server.services.thread_handles import is_handle

_UUID = r"[0-9a-fA-F]{8}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{12}"
# A link's thread: an id, which no hex digit or hyphen may follow, else the
# words a handle is spelled in.
_LINK = re.compile(rf"/chat/t/(?:({_UUID})(?![0-9a-fA-F-])|([A-Za-z0-9]+(?:-[A-Za-z0-9]+)*))")


def thread_ref(to: str | None) -> str | None:
    """The thread ``to`` names: its id, canonical, where ``to`` is one or a
    link anywhere in it holds one; else the handle ``to`` is, or the first
    link holds, as written. None when it names neither."""
    to = to or ""
    text = to.strip().strip("<>").strip()
    if not text:
        return None
    links = list(_LINK.finditer(text))
    linked_id = next((link.group(1) for link in links if link.group(1)), None)
    try:
        return str(uuid.UUID(linked_id or text))
    except ValueError:
        pass
    if is_handle(to):
        return to.strip()
    linked = links[0].group(2) if links else None
    return linked if linked and is_handle(linked) else None


def bot_handle(to: str | None) -> str | None:
    """The bot handle ``to`` is, with or without its ``@``, in lower case;
    None when it is not spelled as one. Read only where ``thread_ref`` named
    nothing, so a thread's handle never reads as a bot's."""
    text = (to or "").strip().removeprefix("@").lower()
    return text if BOT_HANDLE.match(text) else None
