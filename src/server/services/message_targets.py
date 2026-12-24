"""``la message targets``: every place ``send_message`` can reach people,
for the turn whose command asks.

Three sections, in this order: the conversation the turn is in, the group
chats of the shared workspaces a bot sits on, and the chat apps connected
to the user's account, which the channel gateway lists. The agent reads it
when it needs to, so it costs no context until then. Every address is one
``send_message`` checks again when it is used, so nothing here grants
reach. Only people's places are listed: where ``message_agent`` reaches is
``la message agents`` (``services.agent_targets``), which the first lines
name.

Which sections a turn gets follows what its ``send_message`` was built
with (``agent_runtime.part``): a bot that answers in messages posts in its
own conversation and in the group chats its seats that count cover, and
any sender reaches the apps where a gateway is configured.

What a group chat's members see, and how a bot gets in, is said once at the
top of its section rather than on every chat, and each workspace names its
computer and folder once above its chats.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, replace
from typing import Any, Optional

import httpx

from src.config.product import get_product
from src.config.settings import channel_gateway_configured
from src.server.contracts.group_chat import GROUP_CHATS, group_address
from src.server.database import thread_posts as posts_db
from src.server.database.bots import get_turn_bot
from src.server.database.conversation import get_thread_auth_meta
from src.server.database.user import names_of
from src.server.models.bot import conversation_bot_id
from src.server.services import thread_handles
from src.server.services.automation_delivery import app_name
from src.server.services.bots import seats
from src.server.services.bots.profile import BotTurn
from src.server.services.computer_reach import shared_folder
from src.server.services.report_back.agent_message import quote_name
from src.server.services.thread_posts.bot_reads import Chat, named_chats
from src.tools.messaging import tools as messaging

logger = logging.getLogger(__name__)

#: Where the agent's messages to other agents are listed, which the first
#: line names so an agent that opened this one for those finds them.
SEE_AGENTS = "For other agents and the user's bots, which message_agent reaches, run `la message agents`."
INTRO = f"Where send_message can reach people. Pass an address as target.\n{SEE_AGENTS}"
NOT_SET_UP = f"Messaging is not set up on this server, so there is nowhere to send.\n{SEE_AGENTS}"
NOT_IN_A_CONVERSATION = (
    "This turn is not in a messaging conversation, so every send needs a target."
)
HERE_UNKNOWN = (
    "The messaging service did not answer, so whether this turn is in a messaging "
    "conversation is unknown right now."
)
APPS_UNKNOWN = (
    "The messaging service could not list the apps. "
    "Where you can send on them is unknown right now."
)
#: The group chats a workspace's block names, latest active first.
CHATS_PER_WORKSPACE = 20
#: Spaces between an address and what it is, after the longest address.
_GAP = "   "
_TIMEOUT = httpx.Timeout(20.0, connect=5.0)


@dataclass(frozen=True)
class Asker:
    """Who runs the command, and the turn it runs in, as its call filed it."""

    user_id: str
    thread_id: Optional[str] = None
    run_id: Optional[str] = None
    platform: Optional[str] = None


@dataclass(frozen=True)
class _Workspace:
    """A shared workspace a bot's seats cover, as its block says it."""

    name: Optional[str]
    #: Its computer, as the bot's tools name it, and its folder there.
    folder: Optional[tuple[str, str]]
    #: The chats the bot may post in now, latest active first.
    chats: list[Chat]
    #: Whether its seats cover more than those.
    more: bool
    #: Those of ``chats`` it was never called in, which it cannot read.
    post_only: frozenset[str]


def _now() -> float:
    """The clock the listing's ages are read against; tests replace it."""
    return time.time()


def age(epoch: Any) -> Optional[str]:
    """How long ago an epoch-seconds time was, or None when it is not one.
    ``la message agents`` words its ages with it too."""
    if isinstance(epoch, bool) or not isinstance(epoch, int):
        return None
    seconds = max(0, int(_now()) - epoch)
    if seconds < 60:
        return "just now"
    if seconds < 3600:
        return f"{seconds // 60}m ago"
    if seconds < 48 * 3600:
        return f"{seconds // 3600}h ago"
    return f"{seconds // 86400}d ago"


# -- what is read -----------------------------------------------------------------


async def _nothing() -> None:
    return None


async def _own_thread(asker: Asker) -> Optional[dict[str, Any]]:
    """The thread the command filed, when it is the asker's; None for any
    other, which is read as no thread."""
    if not asker.thread_id:
        return None
    meta = await get_thread_auth_meta(asker.thread_id)
    if meta is None or str(meta["user_id"]) != str(asker.user_id):
        return None
    return meta


async def _bot_turn(bot_id: str, user_id: str) -> Optional[BotTurn]:
    row = await get_turn_bot(bot_id, user_id)
    return BotTurn.of_row(row) if row is not None else None


async def _user_name(user_id: str) -> Optional[str]:
    """The name the user goes by, or None when they have none or it cannot
    be read: the listing then says only "the user"."""
    try:
        name = (await names_of([user_id])).get(user_id)
    except Exception:
        logger.warning("[message_targets] user name not read", exc_info=True)
        return None
    return (name or "").strip() or None


def _listing_failed(data: dict[str, Any]) -> bool:
    """Whether the answer is the one the messaging service gives when the
    listing itself failed: nothing reachable, and every app it names
    unavailable. Its current conversation is then unknown, not absent."""
    current = data.get("current")
    if (isinstance(current, dict) and current.get("address")) or data.get("targets"):
        return False
    unavailable = [u for u in data.get("unavailable") or [] if isinstance(u, dict)]
    return bool(unavailable) and all(u.get("reason") == "unavailable" for u in unavailable)


async def _gateway_listing(asker: Asker) -> Optional[dict[str, Any]]:
    """The gateway's listing for the turn, or None when it could not say."""
    params = {
        key: value
        for key, value in (
            ("thread_id", asker.thread_id),
            ("run_id", asker.run_id),
            ("turn_platform", asker.platform),
        )
        if value
    }
    try:
        data = await messaging.gateway_call(
            "GET", "/agent/targets", user_id=asker.user_id, timeout=_TIMEOUT, params=params
        )
    except messaging.GatewayError as e:
        logger.info("[message_targets] no listing from the messaging service: %s", e.message)
        return None
    return None if _listing_failed(data) else data


async def _folder(workspace_id: str) -> Optional[tuple[str, str]]:
    try:
        return await shared_folder(workspace_id)
    except Exception:
        logger.warning("[message_targets] no folder read for %s", workspace_id, exc_info=True)
        return None


async def _workspaces(bot_id: str, owner_id: str) -> list[_Workspace]:
    """The shared workspaces the bot's seats that count cover, by name."""
    counted = await seats.counting_seats_of_bot(owner_id, bot_id)
    if not counted:
        return []
    names: dict[str, Optional[str]] = {}
    for seat in counted:
        names.setdefault(str(seat["workspace_id"]), seat.get("workspace_name"))
    rows, folders = await asyncio.gather(
        posts_db.seat_chats(bot_id, counted, per_workspace=CHATS_PER_WORKSPACE + 1),
        asyncio.gather(*(_folder(w) for w in names)),
    )
    covered: dict[str, list[dict[str, Any]]] = {w: [] for w in names}
    for row in rows:
        covered.setdefault(row["workspace_id"], []).append(row)
    # Only the chats a block shows are named: naming one may draw its handle.
    shown = {w: chats[:CHATS_PER_WORKSPACE] for w, chats in covered.items()}
    named = {c.thread_id: c for c in await named_chats([r for c in shown.values() for r in c])}
    # A handle is one person's: the owner's own thread, or a second thread
    # they may see, can hold the same one, and it then names that thread or
    # none. Such a chat goes by its id, which names itself.
    reached = await thread_handles.reaching(owner_id, {t: c.handle for t, c in named.items()})
    named = {t: c if t in reached else replace(c, handle=t) for t, c in named.items()}
    out = [
        _Workspace(
            name=names[w],
            folder=folder,
            chats=[named[r["thread_id"]] for r in shown[w]],
            more=len(covered[w]) > CHATS_PER_WORKSPACE,
            post_only=frozenset(r["thread_id"] for r in shown[w] if not r["called"]),
        )
        for w, folder in zip(names, folders)
    ]
    return sorted(out, key=lambda w: (w.name or "").casefold())


# -- what is said -----------------------------------------------------------------


def _here(
    bot: Optional[BotTurn], user_name: Optional[str], data: Optional[dict[str, Any]]
) -> list[str]:
    """Where a send with no target goes. In the conversation of a bot that
    answers in messages that is the conversation itself, whatever app the
    turn came from (``conversation._route``), and its user is named once,
    beside the word the prompt calls them by: a bot that reads several
    people's messages can then tell which one that is. For any other sender
    it is the app conversation the gateway says the turn is in."""
    lines = ["== This conversation =="]
    current = (data or {}).get("current")
    address = str(current["address"]) if isinstance(current, dict) and current.get("address") else None
    if bot is not None and bot.answers_in_messages:
        user = f"the user, {quote_name(user_name)}" if user_name else "the user"
        lines += [
            f"Your {get_product().name} DM with {user}. Private.",
            "Omit target to post here.",
        ]
        if address:
            lines.append(
                f"{address}{_GAP}this turn's conversation on {app_name(address)}. "
                "Pass it as target to answer there."
            )
        return lines
    if data is None:
        return lines + [HERE_UNKNOWN]
    if address:
        return lines + [
            f"{address}{_GAP}this conversation on {app_name(address)}. Omit target to send here."
        ]
    return lines + [NOT_IN_A_CONVERSATION]


def _group_section(bot: BotTurn, workspaces: list[_Workspace]) -> list[str]:
    lines = [
        f"== {get_product().name} group chats ==",
        "Every member of a chat's shared workspace reads what you post.",
        "You can post in every chat listed, and read one with `la groups` once the user has "
        f"called you there with @{bot.handle}.",
    ]
    if any(w.folder for w in workspaces):
        lines.append(
            "Your Bash, ExecuteCode and file tools reach a workspace's folder when you pass "
            "its `computer`."
        )
    address = {c.thread_id: group_address(c.handle) for w in workspaces for c in w.chats}
    width = max(map(len, address.values()), default=0) + len(_GAP)
    for w in workspaces:
        lines += ["", f'"{quote_name(w.name)}"']
        if w.folder:
            # Raw, as the tools take them back: this is a command's output,
            # with no frame around it for a name to close.
            computer, path = w.folder
            lines += [f"  computer: {computer}", f"  folder:   {path}"]
        # The chats it can read first, then the rest under one line that
        # says so, so no row repeats it.
        readable = [c for c in w.chats if c.thread_id not in w.post_only]
        post_only = [c for c in w.chats if c.thread_id in w.post_only]
        for chats, heading in ((readable, None), (post_only, "  not called yet, so post only:")):
            if chats and heading:
                lines.append(heading)
            for chat in chats:
                title = f'"{quote_name(chat.title)}"' if chat.title else ""
                lines.append(f"  {address[chat.thread_id].ljust(width)}{title}".rstrip())
        if w.more:
            lines.append("  older ones not listed")
        if not w.chats:
            lines.append(f"  no {GROUP_CHATS} yet")
    return lines


def _target_said(target: dict[str, Any], named_dm: bool) -> str:
    """What a target is: its kind, its name (a DM's only where the app has
    several, one per Slack workspace), whether it is preferred, and where
    this conversation's thread is."""
    dm = target.get("kind") == "dm"
    said = "DM" if dm else str(target.get("kind") or "")
    if target.get("name") and (named_dm or not dm):
        said = f'{said} "{quote_name(str(target["name"]))}"'.strip()
    if target.get("preferred") is True:
        said = f"{said}, preferred" if said else "preferred"
    thread = target.get("thread")
    if ago := age(thread.get("last_used_at") if isinstance(thread, dict) else None):
        said += f"; this conversation's thread is here, last used {ago}"
    return said


def _apps_section(data: Optional[dict[str, Any]]) -> list[str]:
    """The gateway's targets by app, in its order, then the apps it cannot
    reach and why."""
    lines = ["== Messaging apps =="]
    if data is None:
        return lines + [APPS_UNKNOWN]
    by_app: dict[str, list[dict[str, Any]]] = {}
    for target in data.get("targets") or []:
        if isinstance(target, dict) and target.get("address"):
            by_app.setdefault(app_name(str(target.get("platform") or target["address"])), []).append(target)
    unavailable = [
        u for u in data.get("unavailable") or [] if isinstance(u, dict) and u.get("platform")
    ]
    settings = [f"Settings: {data['settings_url']}"] if data.get("settings_url") else []
    if not by_app and not unavailable:
        return lines + ["No app is connected.", *settings]
    if by_app:
        lines.append("A DM is private to the user. A group or channel is read by its members.")
        width = max(len(str(t["address"])) for ts in by_app.values() for t in ts) + len(_GAP)
        for name, targets in by_app.items():
            named_dm = sum(t.get("kind") == "dm" for t in targets) > 1
            lines += ["", name]
            lines += [
                f"  {str(t['address']).ljust(width)}{_target_said(t, named_dm)}" for t in targets
            ]
    not_linked = [app_name(str(u["platform"])) for u in unavailable if u.get("reason") == "not_linked"]
    tail = [f"Not connected: {', '.join(not_linked)}"] if not_linked else []
    tail += [
        f"{app_name(str(u['platform']))}: {u.get('message') or u.get('reason') or 'unavailable'}"
        for u in unavailable
        if u.get("reason") != "not_linked"
    ]
    tail += settings
    return lines + ([""] if by_app and tail else []) + tail


async def listing(asker: Asker) -> str:
    """Every place a ``send_message`` of ``asker``'s turn can reach people,
    as the command prints it."""
    meta = await _own_thread(asker)
    if meta is None:
        asker = Asker(asker.user_id)
    bot_id = conversation_bot_id(meta)
    bot, user_name = None, None
    if bot_id:
        bot, user_name = await asyncio.gather(
            _bot_turn(bot_id, asker.user_id), _user_name(asker.user_id)
        )
    posts_here = bot is not None and bot.answers_in_messages
    gateway = channel_gateway_configured()
    if not (gateway or posts_here):
        return NOT_SET_UP
    data, workspaces = await asyncio.gather(
        _gateway_listing(asker) if gateway else _nothing(),
        _workspaces(bot_id, asker.user_id) if bot_id and posts_here else _nothing(),
    )
    sections = [[INTRO], _here(bot, user_name, data)]
    if bot is not None and workspaces:
        sections.append(_group_section(bot, workspaces))
    if gateway:
        sections.append(_apps_section(data))
    return "\n\n".join("\n".join(s) for s in sections)
