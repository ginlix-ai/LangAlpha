"""Calling a workspace bot in a group chat.

A workspace bot (``bots.user_id`` a shared workspace's holder) has no seats:
it lives in its workspace and may be called in every group chat there by
anyone who reaches that chat, whether or not the workspace lets members'
own bots in. A call from another workspace's chat is let in only while all
of these hold, each read again at every check (:func:`verdict`):

- the caller reaches the bot's workspace as well as the chat;
- the bot's workspace lets its bots answer other workspaces' calls
  (``SharedRow.bot_outside_calls``, off by default);
- the chat's workspace lets members' bots in (``SharedRow.member_bots``);
- the bot's workspace lets the caller take its work outside it
  (``share_out.may_share_out``), since the answer carries it there.

Nothing is asked of who else can read either side, because nothing of the
chat is kept where the bot's workspace reads: each chat's calls run in a
conversation of their own, and one for another workspace's chat is open only
to those who can open that chat too (``access.thread_access``) and saves
nothing to the workspace (``agent_build``).

Each call runs one turn as the caller, who is billed for it, so where the
turn may post is a chat its caller reaches (:func:`reached`). ``la groups``
reads as the bot itself, no caller (:func:`readable`): the chats of its own
workspace it was called in. A chat whose workspace was deleted is none any
of these reach, so a call from it waiting for delivery is dropped.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, Optional

from src.server.contracts.group_chat import is_group_chat
from src.server.database import shared_workspaces as shared_db
from src.server.database.conversation import get_thread_auth_meta
from src.server.database.shared_workspaces import SharedRow, is_holder
from src.server.models.bot import BotUnavailable
from src.server.services import account
from src.server.services.shared_workspaces import access

#: Why a call or a post is refused: the chat is none the caller reaches
#: (``thread_not_found``, as every thread route answers), or the bot is not
#: callable there (``not_seated``, the word a seated bot's refusal uses).
Refused = Literal["thread_not_found", "not_seated"]
#: A verdict on a workspace bot in a chat: callable, one the caller does not
#: reach at all (so it is not listed there), or why it is greyed out.
Verdict = Literal["callable", "not_for_you"] | BotUnavailable


def deployment_on() -> bool:
    from src.server.services.bots import seats
    from src.server.services.bots.shared_rights import deployment_on as workspace_bots_on

    return seats.may_read() and workspace_bots_on()


async def org_allows(home: SharedRow, *, sender: Optional[str] = None) -> Optional[bool]:
    """Whether the organization of the bot's workspace ``home`` has
    ``workspace_bots`` on, as its routes read it for its people
    (``features.shared_org_flags``), through ``sender``'s account first when
    a person asks; None while no account of it can be read now."""
    from src.server.services.bots.shared_rights import FEATURE
    from src.server.services.features import shared_org_flags

    flags = await shared_org_flags(home, sender=sender)
    return None if flags is None else bool(flags.get(FEATURE))


async def _org_has_them(home: access.SharedAccess) -> bool:
    allowed = await org_allows(home.row, sender=home.caller)
    if allowed is None:
        raise account.AccountUnknown()
    return allowed


def is_workspace_bot(bot: Optional[Mapping[str, Any]]) -> bool:
    """Whether a ``bots`` row (``user_id``) or a ``callees`` row
    (``holder_id``) is a workspace bot's."""
    if not bot:
        return False
    return is_holder(bot.get("holder_id") or bot.get("user_id"))


def _holder(bot: Mapping[str, Any]) -> str:
    return str(bot.get("holder_id") or bot.get("user_id"))


async def kept_from(shared: access.SharedAccess) -> bool:
    """Whether a workspace keeps its work inside it from the caller
    ``shared`` is the access of (``share_out.may_share_out``, the rule a
    link or a publish from it follows)."""
    from src.server.services.shared_workspaces import share_out

    return not share_out.may_share_out(*await share_out.rule_for(shared))


async def verdict_from(home: access.SharedAccess, chat: access.SharedAccess) -> Verdict:
    """:func:`verdict` once the caller's access to the bot's workspace
    (``home``) and to the chat's (``chat``) are known."""
    if chat.workspace_id == home.workspace_id:
        return "callable"
    if not home.row.bot_outside_calls:
        return "outside_calls_off"
    if not chat.row.member_bots:
        return "members_bots_off"
    return "kept_inside" if await kept_from(home) else "callable"


async def verdict(bot: Mapping[str, Any], chat: access.SharedAccess) -> Verdict:
    """Whether the caller of ``chat`` (their access to a group chat's
    workspace) may call the workspace bot ``bot`` there now, which its
    organization must have on (:func:`org_allows`). Raises ``AccountUnknown``
    while the caller's account, or whether the organization has them on,
    cannot be read."""
    return (await held_verdict(bot, chat))[0]


async def held_verdict(
    bot: Mapping[str, Any], chat: access.SharedAccess
) -> tuple[Verdict, dict[str, int]]:
    """:func:`verdict`, with the access revision of each workspace it was
    read at for a call from another workspace's chat (the bot's and the
    chat's), which a post holds to its commit (``thread_posts.Member``);
    none for a chat of the bot's own."""
    own = chat.workspace_id == str(bot.get("workspace_id"))
    if own and not await _org_has_them(chat):
        return "not_for_you", {}
    if own:
        return "callable", {}
    try:
        home = await access.shared_access(str(bot.get("workspace_id")), _holder(bot), chat.caller)
    except (access.NoAccess, account.AccountSuspended):
        return "not_for_you", {}
    assert home.shared is not None
    if not await _org_has_them(home.shared):
        return "not_for_you", {}
    revisions = {
        home.shared.workspace_id: home.shared.row.access_revision,
        chat.workspace_id: chat.row.access_revision,
    }
    return await verdict_from(home.shared, chat), revisions


async def reached(
    bot: Mapping[str, Any],
    caller: Optional[str],
    thread_id: str,
    *,
    unknown_raises: bool = False,
) -> Refused | tuple[access.Access, dict[str, int]]:
    """The caller's access to the group chat ``thread_id`` while the
    workspace bot ``bot`` (a ``callees`` row) may be called there for them,
    with the revisions that was read at (:func:`held_verdict`), which the
    bot's post holds to its commit; or why not. A caller whose account cannot be read reaches nothing, or
    with ``unknown_raises`` raises ``AccountUnknown``, for a job that retries
    rather than drops."""
    if not deployment_on() or not caller:
        return "not_seated"
    meta = await get_thread_auth_meta(thread_id)
    if not is_group_chat(meta) or _deleted(meta):
        return "thread_not_found"
    try:
        found = await access.thread_access(thread_id, caller, meta=meta)
        if found.shared is None:
            return "thread_not_found"
        said, revisions = await held_verdict(bot, found.shared)
    except (access.NoAccess, account.AccountSuspended):
        return "thread_not_found"
    except account.AccountUnknown:
        if unknown_raises:
            raise
        return "thread_not_found"
    return (found, revisions) if said == "callable" else "not_seated"


def _deleted(meta: Mapping[str, Any]) -> bool:
    """Whether the chat's workspace was deleted: a call from it, or a read
    of it, is over for good, never retried."""
    return meta.get("workspace_status") == "deleted"


async def readable(
    bot: Mapping[str, Any], thread_id: str, *, meta: Optional[dict[str, Any]] = None
) -> Optional[Refused]:
    """Why the workspace bot ``bot`` may not read the group chat
    ``thread_id`` as itself (``la groups``, no caller), or None when it may:
    a live chat of its own workspace, which everyone who reads the bot's
    work there can open. Whether it was called there is the caller's to ask
    (``thread_posts.service.bot_may_read``)."""
    if not deployment_on():
        return "not_seated"
    if meta is None:
        meta = await get_thread_auth_meta(thread_id)
    if not is_group_chat(meta) or _deleted(meta):
        return "thread_not_found"
    return None if str(meta["workspace_id"]) == str(bot.get("workspace_id")) else "thread_not_found"


async def readable_workspaces(
    bot: Mapping[str, Any], *, holder_id: str, workspace_id: str
) -> list[dict[str, Any]]:
    """The workspace whose group chats the workspace bot ``bot`` reads as
    itself (:func:`readable`), its own, as a whole-workspace seat reads
    (``workspace_id``, ``thread_id`` None), for the reads that go by seats
    (``thread_posts.called_threads``). Bound to the holder and workspace the
    request was let in for: a bot moved since reads nothing, so a request its
    old workspace's computer filed never reads with the new one's reach; the
    reads that follow bind them again (``called_threads``)."""
    own = str(bot.get("workspace_id"))
    if _holder(bot) != holder_id or own != workspace_id or not deployment_on():
        return []
    home = await shared_db.get_shared_workspace(own)
    if home is None or home.holder_id != holder_id:
        return []
    return [{"workspace_id": own, "thread_id": None}]
