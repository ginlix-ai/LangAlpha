"""A person's bots: made, read, changed and deleted.

A bot's conversation is a thread made with it, in one transaction: in the
person's Home for reach ``all``, so its turns take the Chief of Staff's role
through the usual route, or in the workspace a bot of reach ``workspace``
lives in. That thread carries the bot's name as its title; renaming the bot
renames it, and the thread routes refuse to rename, archive or delete it.

A bot's model and effort are its conversation thread's ``llm_model`` and
``reasoning_effort``: set here when the bot is made, then changed on the
thread (``PATCH /threads/{id}``) as any thread's are, so a turn resolves them
as on any thread. The bot reads them back as its ``conversation``.

Every refusal is an ``HTTPException`` whose ``detail`` carries ``type`` and
``message``.
"""

from __future__ import annotations

import logging
import uuid
from typing import Any, NoReturn

from fastapi import HTTPException

from src.server.database import bots as bots_db
from src.server.database import pool
from src.server.database.conversation import create_thread
from src.server.database.conversation.threads_write import BotConversation
from src.server.database.home_workspace import is_reserved_row
from src.server.database.workspace import (
    HomeWorkspaceTaken,
    get_or_create_home_workspace,
    get_workspace,
)
from src.server.models.bot import (
    DESCRIPTION_REQUIRED,
    BotCreateIn,
    BotSettings,
    BotUpdateIn,
    stored_tools,
)
from src.server.services.features import user_feature_enabled
from src.server.services.llm.thread_model import require_selectable_model
from src.server.services.thread_handles import issue_new
from src.server.utils.pg_sanitize import normalize_uuid

logger = logging.getLogger(__name__)

FEATURE = "bots"


def _refuse(status: int, type: str, message: str, field: str | None = None) -> NoReturn:
    detail = {"type": type, "message": message}
    if field:
        detail["field"] = field
    raise HTTPException(status_code=status, detail=detail)


def _sent_settings(settings: BotSettings | None) -> dict[str, Any]:
    """The keys of ``settings`` the client sent, a look whole: its defaults
    are part of the look the person saw, so they are stored with it. Tools
    go as stored: only the lists with something off, null for nothing."""
    if settings is None:
        return {}
    sent = settings.model_dump(exclude_unset=True)
    if sent.get("avatar") is not None and settings.avatar is not None:
        sent["avatar"] = settings.avatar.model_dump()
    if "tools" in sent:
        sent["tools"] = settings.tools.stored() if settings.tools is not None else None
    return sent


def profiles_module() -> Any:
    from src.server.services import agent_profiles

    return agent_profiles


def _check_look_and_tools(
    settings: dict[str, Any], stored: dict[str, Any] | None = None
) -> None:
    """Refuse the picks of a profile, a look and tools that cannot hold, each
    with the ``field`` the web shows it on. ``settings`` holds the keys sent,
    ``stored`` the bot's settings before them.

    A tool name is checked against every profile of the deployment, not the
    bot's own: a name its profile lacks is kept and does nothing, so it comes
    back with the profile that has it. A name the bot already has off is
    taken too, even when no profile running has it (its pack was taken
    away): it does nothing, and a client resending the list it read must
    not be refused for it."""
    avatar = settings.get("avatar")
    if avatar is not None and avatar.get("kind") == "photo":
        _refuse(
            422,
            "avatar_photo_upload_only",
            "A photo is set by uploading it, not by sending its address.",
            "avatar",
        )
    tools = settings.get("tools")
    if settings.get("profile") is None and not tools:
        return
    profiles = profiles_module()
    names = [p.name for p in profiles.profiles()]
    if settings.get("profile") is not None and settings["profile"] not in names:
        _refuse(
            422,
            "unknown_profile",
            f"Unknown profile: {settings['profile']}. Use {', '.join(names)}.",
            "profile",
        )
    if not tools:
        return
    kept = stored_tools((stored or {}).get("tools")) or {}
    for field, kind, known_of in (
        ("words_off", "tool", profiles.tool_words),
        ("switches_off", "switch", profiles.switches),
    ):
        sent = tools.get(field)
        if not sent:
            continue
        known = list(dict.fromkeys(n for name in names for n in known_of(name)))
        unknown = [n for n in sent if n not in known and n not in kept.get(field, ())]
        if unknown:
            _refuse(
                422,
                f"unknown_{kind}",
                f"Unknown {kind}: {', '.join(unknown)}. Use {', '.join(known) or 'none'}.",
                f"tools.{field}",
            )
        # Canonical order, then the names kept from before.
        tools[field] = [n for n in known if n in sent] + [n for n in sent if n not in known]


def _not_found() -> NoReturn:
    _refuse(404, "bot_not_found", "That bot was not found.")


def _handle_taken(handle: str) -> NoReturn:
    _refuse(409, "handle_taken", f"You already have a bot with the handle @{handle}.")


def _description_required() -> NoReturn:
    _refuse(422, "description_required", DESCRIPTION_REQUIRED)


def _workspace_not_found() -> NoReturn:
    _refuse(404, "workspace_not_found", "That workspace was not found.")


async def enabled(user_id: str) -> bool:
    return await user_feature_enabled(user_id, FEATURE)


def _bot_id(bot_id: str) -> str:
    normalized = normalize_uuid(bot_id)
    if normalized is None:
        _not_found()
    return normalized


async def own_workspace_id(user_id: str, workspace_id: str) -> str:
    """``workspace_id`` once it is one of the person's own workspaces, Home
    and its stand-in aside: the places a bot can live in or send work to."""
    row = await get_workspace(workspace_id)
    if row is None or str(row.get("user_id")) != user_id or is_reserved_row(row):
        _workspace_not_found()
    return str(row["workspace_id"])


async def list_bots(user_id: str) -> list[dict[str, Any]]:
    """The person's bots as ``bots_db`` reads them, each with its
    conversation."""
    return await bots_db.list_bots(user_id)


async def get_bot(user_id: str, bot_id: str) -> dict[str, Any]:
    row = await bots_db.get_bot(_bot_id(bot_id), user_id)
    if row is None:
        _not_found()
    return row


async def create_bot(user_id: str, body: BotCreateIn) -> dict[str, Any]:
    """The bot and its conversation's thread, in one transaction. Home's
    row is made first when the bot lives there: that upsert is idempotent
    and the app makes it on every load anyway, so a bot refused after it
    leaves nothing that would not be there."""
    workspace_id = (
        await own_workspace_id(user_id, body.workspace_id)
        if body.workspace_id is not None
        else None
    )
    if body.model is not None:
        # Refused here, as a thread's pick is, not on the bot's first turn.
        await require_selectable_model(user_id, body.model)
    if body.reach == "workspace":
        if workspace_id is None:
            _refuse(422, "workspace_required", "Pick the workspace the bot works in.")
        thread_workspace_id = workspace_id
    else:
        try:
            home = await get_or_create_home_workspace(user_id)
        except HomeWorkspaceTaken:
            _refuse(403, "forbidden", "Forbidden")
        thread_workspace_id = str(home["workspace_id"])

    settings = _sent_settings(body.settings)
    _check_look_and_tools(settings)
    keeps = bool(settings.pop("keeps_description", False))
    bot_id, thread_id = str(uuid.uuid4()), str(uuid.uuid4())
    try:
        async with pool.get_db_connection() as conn, conn.transaction():
            await bots_db.insert_bot(
                conn,
                bot_id=bot_id,
                user_id=user_id,
                name=body.name,
                handle=body.handle,
                description=body.description,
                reach=body.reach,
                workspace_id=workspace_id,
                settings=settings,
                keeps_description=keeps,
            )
            await create_thread(
                conversation_thread_id=thread_id,
                workspace_id=thread_workspace_id,
                current_status="completed",
                title=body.name,
                llm_model=body.model,
                reasoning_effort=body.effort,
                bot=BotConversation(bot_id),
                conn=conn,
            )
            # Titled with the bot's name, so no title call names it.
            await issue_new(thread_id, body.name, conn=conn)
            # Read in the transaction that made it, which no delete can pass.
            row = await bots_db.get_bot(bot_id, user_id, conn=conn)
    except bots_db.HandleTaken as e:
        _handle_taken(e.handle)
    except bots_db.DescriptionRequired:
        _description_required()
    except bots_db.WorkspaceGone:
        _workspace_not_found()
    logger.info("[bots] created bot_id=%s thread_id=%s", bot_id, thread_id)
    assert row is not None
    return row


async def update_bot(user_id: str, bot_id: str, body: BotUpdateIn) -> dict[str, Any]:
    """Apply the fields sent in one statement. A field sent as null other
    than ``workspace_id`` changes nothing; reach never changes, so the
    workspace a bot of reach ``workspace`` lives in cannot either.

    A non-empty description the person sends is theirs: unless the same
    change sets ``keeps_description``, it turns that off. The database
    refuses a change that leaves the description empty while it is off
    (``ck_bots_description``), whatever another change did meanwhile."""
    bot_id = _bot_id(bot_id)
    sent = body.model_fields_set
    changes: dict[str, Any] = {
        field: getattr(body, field)
        for field in ("name", "handle", "description")
        if field in sent and getattr(body, field) is not None
    }
    settings = _sent_settings(body.settings) if "settings" in sent else {}
    # What the tools check compares against.
    before = (
        await bots_db.get_bot(bot_id, user_id)
        if settings.get("tools") or "avatar" in settings
        else None
    )
    _check_look_and_tools(settings, (before or {}).get("settings"))
    keeps = settings.pop("keeps_description", None)
    if keeps is None and changes.get("description"):
        keeps = False
    if keeps is not None:
        changes["keeps_description"] = keeps
    if settings:
        changes["settings"] = settings
    if "workspace_id" in sent:
        changes["workspace_id"] = (
            None
            if body.workspace_id is None
            else await own_workspace_id(user_id, body.workspace_id)
        )
    # The look a new one replaces, read by the write itself.
    replaced: list[Any] = []
    if "avatar" in settings:
        changes["replaced_look"] = replaced
    try:
        row = await bots_db.update_bot(bot_id, user_id, **changes)
    except bots_db.HandleTaken:
        _handle_taken(changes.get("handle", ""))
    except bots_db.DescriptionRequired:
        _description_required()
    except bots_db.WorkspaceFixed:
        _refuse(422, "workspace_fixed", "A bot that lives in a workspace stays in it.")
    except bots_db.WorkspaceGone:
        _workspace_not_found()
    if row is None:
        _not_found()
    if "avatar" in settings:
        from src.server.services.bots.avatar import drop_replaced

        await drop_replaced(bot_id, (replaced or [None])[0], row)
    conversation = row.get("conversation")
    if "name" in changes and conversation is not None:
        from src.server.services.thread_feed import publish_thread_title

        await publish_thread_title(
            user_id=user_id,
            thread_id=row["thread_id"],
            workspace_id=str(conversation["workspace_id"]),
            title=changes["name"],
            # The title write's own time, which a client orders title events by.
            updated_at=conversation["updated_at"],
        )
    return row


async def delete_bot(user_id: str, bot_id: str) -> None:
    """Archive the bot's conversation and delete the bot in one transaction,
    then end what archiving a thread ends (its wakeups and background
    commands), and delete its photo. The threads it handed work to stay
    where they are, unmarked."""
    from src.server.services.bots.avatar import drop_removed
    from src.server.services.thread_archive import thread_archived

    deleted = await bots_db.delete_bot(_bot_id(bot_id), user_id)
    if deleted is None:
        _not_found()
    archived, removed = deleted
    if archived:
        await thread_archived(
            user_id=user_id,
            thread_id=archived["thread_id"],
            workspace_id=archived["workspace_id"],
        )
    logger.info("[bots] deleted bot_id=%s", bot_id)
    # Last: a slow or failed storage call must not hold up or skip what
    # archiving ends, and a photo left behind is only storage.
    await drop_removed(removed)


async def bot_work_threads(
    user_id: str, bot_id: str, *, limit: int, offset: int
) -> tuple[list[dict[str, Any]], int]:
    """The rows of the threads the bot handed work to, newest first, as the
    thread list reads them."""
    from src.server.database.conversation import get_threads_for_user

    bot_id = _bot_id(bot_id)
    if not await bots_db.has_bot(bot_id, user_id):
        _not_found()
    return await get_threads_for_user(
        user_id, limit=limit, offset=offset, sort_by="created_at", work_of_bot=bot_id
    )


async def set_avatar(
    user_id: str, bot_id: str, avatar: dict[str, Any]
) -> tuple[dict[str, Any], Any]:
    """Store ``avatar``, a photo the upload made, as the bot's look, and
    return the bot and the look it replaced. The person's own bot only; any
    other look is a settings write."""
    replaced: list[Any] = []
    row = await bots_db.update_bot(
        _bot_id(bot_id), user_id, settings={"avatar": avatar}, replaced_look=replaced
    )
    if row is None:
        _not_found()
    return row, (replaced or [None])[0]
