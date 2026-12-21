"""``la message agents``: where ``message_agent`` reaches, for the turn whose
command asks. ``la message targets`` is its counterpart for ``send_message``,
and each names the other in its first lines.

The first page opens with the user's bots whose conversations the turn
reaches, by ``@handle``. The conversations follow, paged: the ones this
conversation started, the one that started it, then the rest by workspace,
the workspace with the latest active thread first, latest active first
within each. A bot's conversation is listed only as the bot. A workspace
filter keeps one workspace's bots and conversations. The reads filter by the
rule ``send`` weighs one thread by (``agent_messages.place_refusal``), so
the listing never offers one the send refuses.

A command is answered for the turn that filed it, when that turn's thread is
the caller's own; any other (a person's command, a thread in a shared
workspace, which its holder owns) is answered for no conversation.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime
from typing import Any, Optional

from src.server.database import agent_messages as db
from src.server.database.home_workspace import is_home_id
from src.server.services import thread_handles
from src.server.services.automation_delivery import one_line
from src.server.services.message_targets import age
from src.server.services.report_back.agent_message import plain_name

logger = logging.getLogger(__name__)

INTRO = "Where message_agent reaches. Pass what a row starts with, a bot's @handle or a conversation's handle, as `target`."
SEE_TARGETS = "For people and chat apps, which send_message reaches, run `la message targets`."
NO_TURN = "This command is not running in a conversation, so there is nothing to send from."
NOTHING = "No other conversation or bot is in reach."
NOTHING_IN_WORKSPACE = "No conversation or bot in that workspace is in reach."
PAST_THE_END = "No conversations past --offset {offset}; there are fewer."
BOTS_UNKNOWN = "The user's bots could not be read right now."
THREADS_UNKNOWN = "The conversations could not be read right now."
MORE = "Showing conversations {first}-{last} of {total}; pass --offset {last} for the next ones."
MORE_BY_WORKSPACE = " --workspace lists one workspace's."
STARTED_HERE = "== Started from this conversation =="
STARTED_ASKER = "== Started this conversation =="
OTHERS = "== Other conversations, by workspace =="
#: Conversations a page names unless the command asks for another number.
PAGE = 20
#: The most a page names.
PAGE_MAX = 100
#: Characters of a bot's description its line keeps.
DESCRIPTION_CHARS = 100
#: Spaces between an address and what it is, after the longest address.
_GAP = "   "


def _ago(when: Any) -> Optional[str]:
    """How long ago ``when`` was, or None when it is not a time."""
    return age(int(when.timestamp())) if isinstance(when, datetime) else None


def _where(user_id: str, row: dict[str, Any]) -> str:
    if is_home_id(user_id, row.get("workspace_id")):
        return "in Home"
    return f'in "{plain_name(row.get("workspace_name"))}"'


# -- what is read -----------------------------------------------------------------


async def _bots(
    user_id: str, asker: dict[str, Any], workspace_id: Optional[str]
) -> Optional[list[dict[str, Any]]]:
    """The user's bots whose conversation the turn reaches, oldest first,
    only ``workspace_id``'s when it is given; None when they could not be
    read."""
    try:
        return await db.read_reached_bots(
            user_id, sender_thread_id=asker["thread_id"], workspace_id=workspace_id
        )
    except Exception:
        logger.warning("[agent_targets] bots not read", exc_info=True)
        return None


async def _threads(
    user_id: str,
    asker: dict[str, Any],
    workspace_id: Optional[str],
    limit: int,
    offset: int,
) -> Optional[tuple[list[dict[str, Any]], int]]:
    """One page of the conversations the turn reaches, as
    ``db.read_reached_page`` orders them, and how many there are; None when
    they could not be read. Each goes by its handle where that names it for
    the user, as ``message_agent`` resolves one, and by its id otherwise."""
    try:
        rows, total = await db.read_reached_page(
            user_id,
            sender_thread_id=asker["thread_id"],
            started_by=asker.get("started_by"),
            workspace_id=workspace_id,
            limit=limit,
            offset=offset,
        )
    except Exception:
        logger.warning("[agent_targets] conversations not read", exc_info=True)
        return None
    held = {r["thread_id"]: r["handle"] for r in rows if r.get("handle")}
    try:
        named = await thread_handles.reaching(user_id, held) if held else set()
    except Exception:
        logger.warning("[agent_targets] handles not read", exc_info=True)
        named = set()
    shown = [
        {**r, "shown": r["handle"] if r["thread_id"] in named else r["thread_id"]}
        for r in rows
    ]
    return shown, total


# -- what is said -----------------------------------------------------------------


def _bot_section(user_id: str, bots: Optional[list[dict[str, Any]]]) -> list[str]:
    lines = ["== The user's bots =="]
    if bots is None:
        return lines + [BOTS_UNKNOWN]
    width = max(len(b["handle"]) for b in bots) + 1 + len(_GAP)
    for bot in bots:
        said = f'"{plain_name(bot.get("name"))}", {_where(user_id, bot)}'
        if description := one_line(bot.get("description"), DESCRIPTION_CHARS):
            said += f": {plain_name(description)}"
        lines.append(f"@{bot['handle']}".ljust(width) + said)
    return lines


def _thread_line(user_id: str, thread: dict[str, Any], width: int, *, where: bool) -> str:
    said = f'"{plain_name(thread["title"])}"' if thread.get("title") else ""
    if where:
        said = f"{said} {_where(user_id, thread)}".lstrip()
    if age := _ago(thread.get("updated_at")):
        said = f"{said}, {age}" if said else age
    return thread["shown"].ljust(width) + said


def _thread_sections(user_id: str, threads: list[dict[str, Any]]) -> list[list[str]]:
    """The page's conversations under their headings. A thread this
    conversation started, or the one that started it, says where it is; the
    rest sit under their workspace's name."""
    width = max(len(t["shown"]) for t in threads) + len(_GAP)
    headings = {db.STARTED_HERE: STARTED_HERE, db.STARTED_ASKER: STARTED_ASKER, db.OTHER: OTHERS}
    sections: list[list[str]] = []
    workspace = None
    for thread in threads:
        place = thread.get("place", db.OTHER)
        if not sections or sections[-1][0] != headings[place]:
            sections.append([headings[place]])
            workspace = None
        if place != db.OTHER:
            sections[-1].append(_thread_line(user_id, thread, width, where=True))
            continue
        if thread["workspace_id"] != workspace:
            workspace = thread["workspace_id"]
            sections[-1].append("I" + _where(user_id, thread)[1:] + ":")
        sections[-1].append("  " + _thread_line(user_id, thread, width, where=False))
    return sections


async def listing(
    user_id: str,
    thread_id: Optional[str],
    *,
    workspace_id: Optional[str] = None,
    limit: int = PAGE,
    offset: int = 0,
) -> str:
    """Where a ``message_agent`` of the turn in ``thread_id`` reaches, as the
    command prints it: from the ``offset``-th conversation, at most ``limit``
    of them, only ``workspace_id``'s when it is given. ``thread_id`` is the
    thread the command filed; one that is not ``user_id``'s reads as none.
    Only the first page carries the opening lines and the bots."""
    head = [INTRO, SEE_TARGETS]
    asker = await db.read_thread(thread_id) if thread_id else None
    if asker is None or str(asker.get("user_id")) != str(user_id):
        return "\n".join([*head, "", NO_TURN])
    first_page = offset == 0
    if first_page:
        bots, page = await asyncio.gather(
            _bots(user_id, asker, workspace_id),
            _threads(user_id, asker, workspace_id, limit, offset),
        )
    else:
        bots, page = [], await _threads(user_id, asker, workspace_id, limit, offset)
    sections = [head] if first_page else []
    if bots != []:
        sections.append(_bot_section(user_id, bots))
    if page is None:
        sections.append([THREADS_UNKNOWN])
    elif page[0]:
        rows, total = page
        sections.extend(_thread_sections(user_id, rows))
        last = offset + len(rows)
        if last < total:
            more = MORE.format(first=offset + 1, last=last, total=total)
            sections.append([more + ("" if workspace_id else MORE_BY_WORKSPACE)])
    elif not first_page:
        sections.append([PAST_THE_END.format(offset=offset)])
    if sections == [head]:
        sections.append([NOTHING_IN_WORKSPACE if workspace_id else NOTHING])
    return "\n\n".join("\n".join(s) for s in sections)
