"""Bots seated in shared workspaces.

A person seats a bot of theirs on a shared workspace they reach, the whole
of it or some of its group chats, never both; its members then see it
there, and its owner can call it in the group chats its seat covers
(``services/thread_posts``), as can the others there once its owner lets
them (``services/bots/calling.py``). A seat counts only while all of this
holds, which :func:`_counts` alone decides and every reader goes through:
the bot's owner still reaches the workspace and has this feature on (read
again from their account on every request), the workspace's managers let
members bring their bots (``SharedRow.member_bots``), and a chat's seat only
while that chat is in the workspace. A row is never
cleaned up when one stops holding, and counts again when it holds again.
Seating is a relation of its own, so it leaves ``service.own_workspace_id``
(where a bot lives or sends work) as it is.

Every refusal is an ``HTTPException`` whose ``detail`` carries ``type`` and
``message``.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable
from typing import Any, NoReturn, Optional

from fastapi import HTTPException

from src.server.contracts.group_chat import is_group_chat
from src.server.database import bot_seats as seats_db
from src.server.database import bots as bots_db
from src.server.database.conversation import get_thread_auth_meta
from src.server.database.workspace import get_workspace
from src.server.services import account
from src.server.services.bots import calling
from src.server.services.bots.service import _bot_id, _not_found, _workspace_not_found
from src.config.features import is_feature_enabled_system
from src.server.services.features import user_feature_enabled
from src.server.services.shared_workspaces import access
from src.server.utils.bounded import gather_bounded
from src.server.utils.pg_sanitize import normalize_uuid

FEATURE = "bots_in_shared_workspaces"


def may_read() -> bool:
    """Whether a thread's posts and a workspace's seated bots may be read at
    all: the deployment has the feature on. Reading one also needs what
    reading its thread or workspace needs, never the reader's own value of
    the feature, so a member who has no bots of their own still reads what a
    colleague's bot posted where they both are."""
    return is_feature_enabled_system(FEATURE)


async def may_act(user_id: str) -> bool:
    """Whether the person may use bots here: seat or unseat their own, call
    one with a post, and have a seat count. Needs the feature on for them,
    and so their own ``bots``."""
    return await user_feature_enabled(user_id, FEATURE)


async def seat_of(user_id: str, *, unknown_raises: bool = False) -> Optional[access.Seat]:
    """``user_id``'s place in their organization while they may have bots
    in its shared workspaces; None otherwise, and while their account cannot
    be read or is suspended, so an outage seats no one. ``unknown_raises``
    is for a job that retries: an account that cannot be read raises
    ``AccountUnknown`` rather than reading as no seat, which would drop it."""
    try:
        seat = await access.caller_seat(user_id)
        if seat is None or not await may_act(user_id):
            return None
    except account.AccountUnknown:
        if unknown_raises:
            raise
        return None
    except account.AccountSuspended:
        return None
    return seat


async def _seats_by_owner(owners: Iterable[str]) -> dict[str, Optional[access.Seat]]:
    unique = sorted(set(owners))
    return dict(zip(unique, await asyncio.gather(*map(seat_of, unique))))


def _counts(seat: dict[str, Any], owner_seat: Optional[access.Seat]) -> bool:
    """Whether a ``bot_seats`` row counts now: the one rule (see the module)."""
    return (
        owner_seat is not None
        and seat["shared"].member_bots
        and bool(seat["chat_open"])
        and owner_seat.reaches(seat["shared"], seat["owner_role"])
    )


def thread_not_found() -> NoReturn:
    # The thread access check's own answer, so a refusal here says no more.
    raise HTTPException(status_code=404, detail="Thread not found")


def member_bots_off() -> NoReturn:
    raise HTTPException(
        status_code=403,
        detail={
            "type": "member_bots_off",
            "message": "This workspace does not allow members' bots. A manager can turn that on.",
        },
    )


async def counting(seats: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Those of ``seats`` (``bot_seats`` rows) that count now."""
    by_owner = await _seats_by_owner(s["owner_id"] for s in seats)
    return [s for s in seats if _counts(s, by_owner[s["owner_id"]])]


def _places(seats: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """A bot's counting seats (oldest first) as one place per workspace:
    ``workspace_id``, ``workspace_name``, ``added_at`` (its oldest seat
    there), ``place`` (``workspace`` for the whole of it, ``chats`` for some
    of its chats) and ``chats`` (``thread_id``, ``title``, ``added_at``)."""
    out: dict[str, dict[str, Any]] = {}
    for seat in seats:
        found = out.setdefault(seat["workspace_id"], {
            "workspace_id": seat["workspace_id"],
            "workspace_name": seat["workspace_name"],
            "added_at": seat["added_at"],
            "place": "chats",
            "chats": [],
        })
        found["added_at"] = min(found["added_at"], seat["added_at"])
        if seat["thread_id"] is None:
            found["place"] = "workspace"
        else:
            found["chats"].append({
                "thread_id": seat["thread_id"],
                "title": seat["thread_title"],
                "added_at": seat["added_at"],
            })
    return list(out.values())


async def bot_seats(user_id: str, bot_ids: Iterable[str]) -> dict[str, list[dict[str, Any]]]:
    """Where each of the person's bots named sits, by bot: one place per
    workspace (:func:`_places`), from its seats that count. Every bot has
    none while the feature is off for them."""
    found: dict[str, list[dict[str, Any]]] = {b: [] for b in bot_ids}
    if not (found and may_read()):
        return found
    owner = await seat_of(user_id)
    if owner is None:
        return found
    for seat in await seats_db.seats_of_owner(user_id):
        if seat["bot_id"] in found and _counts(seat, owner):
            found[seat["bot_id"]].append(seat)
    return {bot: _places(rows) for bot, rows in found.items()}


async def counting_seats_of_bot(
    owner_id: str, bot_id: str, *, unknown_raises: bool = False
) -> list[dict[str, Any]]:
    """The bot's seats that count now, for its owner ``owner_id``. Its rows
    are read first, so a bot with none asks nothing of the account.
    ``unknown_raises`` as :func:`seat_of` takes it."""
    if not may_read():
        return []
    rows = [s for s in await seats_db.seats_of_bot(bot_id) if s["owner_id"] == owner_id]
    if not rows:
        return []
    owner = await seat_of(owner_id, unknown_raises=unknown_raises)
    return [s for s in rows if _counts(s, owner)]


async def has_counting_seat(user_id: str, bot_id: str) -> bool:
    """Whether the person's bot has a seat that counts, on a workspace or in
    a chat."""
    return bool(await counting_seats_of_bot(user_id, bot_id))


async def with_seats(user_id: str, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The person's bot rows, each with ``seats`` (:func:`bot_seats`)."""
    seats = await bot_seats(user_id, [r["bot_id"] for r in rows])
    return [{**r, "seats": seats[r["bot_id"]]} for r in rows]


async def _reached_shared(caller: str, workspace_id: str) -> access.SharedAccess:
    """The caller's access to a shared workspace they reach; 404
    ``workspace_not_found`` for any other, so its id says nothing."""
    try:
        found = await access.workspace_access(await get_workspace(workspace_id), caller)
    except (access.NoAccess, account.AccountSuspended):
        _workspace_not_found()
    if found.shared is None:
        _workspace_not_found()
    return found.shared


async def seat_bot(
    user_id: str, bot_id: str, workspace_id: str, thread_id: Optional[str] = None
) -> dict[str, Any]:
    """Put the person's bot on the whole of a shared workspace they reach,
    which takes it out of each chat it sat in there, or with ``thread_id``
    in that chat, which takes it off the whole workspace and keeps the other
    chats it is in; the bot with its seats. A chat is a group chat of the
    workspace: any other thread answers as no thread. Refused while the workspace's managers do not let members
    bring their bots."""
    bot_id = _bot_id(bot_id)
    if not await bots_db.has_bot(bot_id, user_id):
        _not_found()
    shared = await _reached_shared(user_id, workspace_id)
    if not shared.row.member_bots:
        member_bots_off()
    if thread_id is not None and (thread_id := normalize_uuid(thread_id)) is None:
        thread_not_found()
    try:
        placed = await seats_db.place_bot(bot_id, user_id, shared.workspace_id, thread_id)
    except bots_db.WorkspaceGone:
        _workspace_not_found()
    if placed == "bot":
        _not_found()
    if placed == "thread":
        thread_not_found()
    if placed == "off":
        member_bots_off()
    row = await bots_db.get_bot(bot_id, user_id)
    if row is None:
        _not_found()
    return (await with_seats(user_id, [row]))[0]


async def unseat_bot(
    user_id: str, bot_id: str, workspace_id: str, thread_id: Optional[str] = None
) -> None:
    """Take the person's bot out of a workspace and each of its chats, or
    with ``thread_id`` out of that chat alone, whether or not they reach it
    now: a seat left on one they lost would count again were they to come
    back. Nothing to take out is not an error, a bot on the whole workspace
    asked out of one chat included."""
    bot_id = _bot_id(bot_id)
    if not await bots_db.has_bot(bot_id, user_id):
        _not_found()
    workspace_id = normalize_uuid(workspace_id)
    if thread_id is not None and (thread_id := normalize_uuid(thread_id)) is None:
        return
    if workspace_id is not None:
        await seats_db.remove_seats(bot_id, workspace_id, thread_id)


async def workspace_bots(
    caller: str, workspace_id: str, thread_id: Optional[str] = None
) -> tuple[bool, list[dict[str, Any]]]:
    """Whether a shared workspace the caller reaches lets members bring
    their bots, and the bots whose seats there count, oldest seat first:
    each with ``mine``, ``callable`` (the caller's, or one whose owner lets
    others call it, ``bots.calling``), ``denied_by`` (who set the rule that
    closes another person's to the caller, None when its owner does), ``place`` (``workspace`` or
    ``chats``) and ``chat_count``. With ``thread_id``, a thread of it the
    caller reaches, only those that may be called there; 404 for any other
    thread."""
    shared = await _reached_shared(caller, workspace_id)
    if thread_id is not None:
        meta = await get_thread_auth_meta(thread_id)
        if meta is None or str(meta["workspace_id"]) != shared.workspace_id:
            thread_not_found()
        await access.thread_access(thread_id, caller, meta=meta)
        if not is_group_chat(meta):
            # Bots are called in a group chat alone.
            return shared.row.member_bots, []
        thread_id = normalize_uuid(thread_id)
    found = await seated_bots(shared.workspace_id, caller, thread_id)
    theirs = {
        b["bot_id"]: b["owner_id"]
        for b in found
        if not b["mine"] and b.get("kind", "person") == "person"
    }
    allowing = await calling.owners_allowing(theirs.values())
    closed = {bot for bot, owner in theirs.items() if owner not in allowing}
    denied_by = await calling.denied_by(caller) if closed else None
    return shared.row.member_bots, [
        {
            **b,
            "callable": b.get("callable") or b["mine"] or b["owner_id"] in allowing,
            "denied_by": denied_by if b["bot_id"] in closed else None,
        }
        for b in found
    ]


async def seated_bots(
    workspace_id: str, caller: str, thread_id: Optional[str] = None
) -> list[dict[str, Any]]:
    """:func:`workspace_bots`' list, for a caller already known to reach the
    workspace and, with ``thread_id``, that group chat of it: the seated
    bots, then the workspace bots listed in every chat of it
    (:func:`_workspace_bots`)."""
    seated, living = await asyncio.gather(
        _seated_bots(workspace_id, caller, thread_id), _workspace_bots(workspace_id, caller)
    )
    return seated + living


def _listed(bot: dict[str, Any], workspace_id: str, verdict: str) -> dict[str, Any]:
    """A workspace bot as a seat on the whole workspace ``workspace_id``
    reads, for the list of the bots there."""
    home = {"workspace_id": bot["workspace_id"], "name": bot.get("workspace_name")}
    return {
        "bot_id": bot["bot_id"],
        "bot_name": bot["name"],
        "bot_handle": bot["handle"],
        "bot_look": bot.get("look"),
        "owner_id": bot["holder_id"],
        # Whose it is: its workspace's, by the workspace's name now.
        "owner_name": bot.get("workspace_name"),
        "workspace_id": workspace_id,
        "added_at": bot["created_at"],
        "mine": False,
        "callable": verdict == "callable",
        "place": "workspace",
        "chat_count": 0,
        "kind": "workspace",
        "home_workspace": home,
        "unavailable": None if verdict == "callable" else verdict,
    }


async def _workspace_bots(workspace_id: str, caller: str) -> list[dict[str, Any]]:
    """The workspace bots listed in the workspace's chats, each as a seat on
    the whole workspace reads, with ``kind`` ``workspace``,
    ``home_workspace``, ``callable`` and ``unavailable``: those living in it,
    which anyone who reaches a chat of it may call, then those of the other
    shared workspaces the caller reaches, each callable here only while
    ``shared_calls.held_verdict`` lets it be (greyed with its reason otherwise,
    ``outside_calls_off`` by default).
    None while the deployment or the workspace's organization has workspace
    bots off or that cannot be read, as the bot list leaves them out in an
    outage; only its own while the caller's account cannot be read, and for a
    holder, who reaches no other workspace."""
    from src.server.database import shared_bots as shared_bots_db
    from src.server.database import shared_workspaces as shared_db
    from src.server.database.shared_workspaces import is_holder
    from src.server.services.bots import shared_calls

    if not shared_calls.deployment_on():
        return []
    row = await shared_db.get_shared_workspace(workspace_id)
    if row is None:
        return []
    if not await shared_calls.org_allows(row, sender=None if is_holder(caller) else caller):
        return []
    own = [
        _listed(b, workspace_id, "callable")
        for b in await shared_bots_db.living_in([workspace_id])
    ]
    if is_holder(caller):
        return own
    try:
        seat = await access.caller_seat(caller)
    except (account.AccountSuspended, account.AccountUnknown):
        return own
    if seat is None or seat.org_id != row.org_id:
        return own
    homes = {
        home.workspace_id: seat.access(home, caller, role)
        for home, role in await shared_db.list_for_member(caller, seat.org_id, sorted(seat.team_ids))
        if home.workspace_id != row.workspace_id
    }
    others = await shared_bots_db.living_in(sorted(homes))
    living = [homes[h] for h in dict.fromkeys(str(b["workspace_id"]) for b in others)]
    # What a call is judged by there is the chat's workspace, not the caller's
    # role in it, so none is read.
    chat = seat.access(row, caller, None)
    said = await gather_bounded(lambda home: shared_calls.verdict_from(home, chat), living)
    verdicts = {home.workspace_id: verdict for home, verdict in zip(living, said)}
    return own + [
        _listed(b, workspace_id, verdicts[str(b["workspace_id"])])
        for b in others
        if str(b["workspace_id"]) in verdicts
    ]


async def _seated_bots(
    workspace_id: str, caller: str, thread_id: Optional[str]
) -> list[dict[str, Any]]:
    bots: dict[str, dict[str, Any]] = {}
    covers: set[str] = set()
    for seat in await counting(await seats_db.seats_on_workspace(workspace_id)):
        bot = bots.setdefault(seat["bot_id"], {
            **{k: v for k, v in seat.items() if k not in ("thread_id", "thread_title", "chat_open")},
            "mine": seat["owner_id"] == caller,
            "place": "chats",
            "chat_count": 0,
        })
        bot["added_at"] = min(bot["added_at"], seat["added_at"])
        if seat["thread_id"] is None:
            bot["place"] = "workspace"
            covers.add(seat["bot_id"])
        else:
            bot["chat_count"] += 1
            if seat["thread_id"] == thread_id:
                covers.add(seat["bot_id"])
    found = sorted(bots.values(), key=lambda b: (b["added_at"], b["bot_id"]))
    if thread_id is not None:
        found = [b for b in found if b["bot_id"] in covers]
    return found


async def seat_counts(
    bot_id: str, workspace_id: str, thread_id: str, *, unknown_raises: bool = False
) -> Optional[dict[str, Any]]:
    """The bot's seat that covers a thread of the workspace (on the whole
    workspace, or in that thread) while it counts, with the bot's
    ``owner_id``, ``bot_name`` and ``bot_handle`` and the workspace's
    ``shared`` row; None when it has none or it does not count.
    ``unknown_raises`` as :func:`seat_of` takes it."""
    bot_id, workspace_id = normalize_uuid(bot_id), normalize_uuid(workspace_id)
    thread_id = normalize_uuid(thread_id)
    if bot_id is None or workspace_id is None or thread_id is None or not may_read():
        return None
    seat = await seats_db.seat_for_thread(bot_id, workspace_id, thread_id)
    if seat is None:
        return None
    owner = await seat_of(seat["owner_id"], unknown_raises=unknown_raises)
    if not _counts(seat, owner):
        return None
    return seat
