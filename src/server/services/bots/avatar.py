"""A bot's own photo: checked by what the bytes are, stored under
``avatars/bots/``, and written to ``settings.avatar`` as a photo look. A
photo the bot no longer shows is deleted: replaced by another upload or a
character, or its bot deleted, alone or with the workspace it lived in."""

from __future__ import annotations

import asyncio
import logging
import re
import secrets
from collections.abc import Awaitable, Callable, Iterable, Mapping
from typing import Any, NoReturn, Optional

from fastapi import HTTPException

from src.server.database import bots as bots_db
from src.server.services.bots import service as bots
from src.utils import storage

logger = logging.getLogger(__name__)

_PREFIX = "avatars/bots/"

#: The largest photo taken; ``GET /bots/options`` tells the web.
MAX_BYTES = 5 * 1024 * 1024

#: Content type and file extension by what the first bytes say.
_KINDS = {
    "jpeg": ("image/jpeg", "jpg"),
    "png": ("image/png", "png"),
    "gif": ("image/gif", "gif"),
    "webp": ("image/webp", "webp"),
}
#: The types taken, as ``GET /bots/options`` lists them for the file picker.
ALLOWED_TYPES = tuple(t for t, _ in _KINDS.values())


def sniff(data: bytes) -> Optional[str]:
    """The image kind the leading bytes say, or None."""
    if data.startswith(b"\xff\xd8\xff"):
        return "jpeg"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "png"
    if data[:6] in (b"GIF87a", b"GIF89a"):
        return "gif"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "webp"
    return None


def refuse(status: int, type: str, message: str) -> NoReturn:
    raise HTTPException(
        status_code=status, detail={"type": type, "message": message, "field": "avatar"}
    )


def require_storage() -> None:
    if not storage.is_storage_enabled():
        refuse(503, "photo_upload_unavailable", "This deployment has nowhere to keep photos.")


def refuse_too_large() -> NoReturn:
    refuse(413, "avatar_too_large", "The photo can be at most 5 MB.")


async def upload_photo(
    user_id: str,
    bot_id: str,
    read: Callable[[], Awaitable[bytes]],
    *,
    hold: Optional[Callable[[Any], Awaitable[None]]] = None,
) -> dict[str, Any]:
    """Store the photo ``read`` gives as the bot's photo and return the
    updated bot row. ``read`` is called only once storage is on and the bot is
    the person's, so a refused upload's body is never read; it gives at most
    ``MAX_BYTES + 1`` bytes or refuses itself. The bytes are what is checked;
    the type the browser claimed says nothing. ``hold`` is what the write
    rests on beside the owner (``bots_db.update_bot``)."""
    require_storage()
    # The bot is the person's before anything is read or stored for it.
    row = await bots.get_bot(user_id, bot_id)
    data = await read()
    if len(data) > MAX_BYTES:
        refuse_too_large()
    kind = sniff(data)
    if kind is None:
        refuse(400, "avatar_type", "That file is not a JPEG, PNG, GIF or WebP image.")
    mime, ext = _KINDS[kind]
    bot_id = str(row["bot_id"])
    key = f"{_PREFIX}{bot_id}-{secrets.token_hex(4)}.{ext}"
    # A synchronous client call: off the event loop.
    try:
        stored = await asyncio.to_thread(storage.upload_bytes, key, data, content_type=mime)
    except Exception:
        logger.warning("[bots] could not store photo %s", key, exc_info=True)
        stored = False
    if not stored:
        refuse(502, "avatar_upload_failed", "The photo could not be stored. Try again.")
    photo = {"kind": "photo", "url": storage.get_public_url(key)}
    try:
        updated, replaced = await bots.set_avatar(user_id, bot_id, photo, hold=hold)
    except BaseException:
        # The bot went while the photo was stored, or the write failed, or
        # only its acknowledgement did.
        await _drop_unless_shown(user_id, bot_id, photo)
        raise
    await drop_replaced(bot_id, replaced, updated)
    return updated


async def _drop_unless_shown(user_id: str, bot_id: str, photo: Mapping[str, Any]) -> None:
    """Delete the new ``photo`` after its write raised, unless the bot's row
    shows it: a commit whose acknowledgement was lost still landed. When the
    row cannot be read the photo stays, an orphan costing only storage. The
    read takes the row's share lock, so a write still settling is waited out
    rather than read past."""
    try:
        look = await bots_db.get_bot_look_locked(bot_id, user_id)
    except Exception:
        logger.warning("[bots] kept photo %s: could not read its bot", photo["url"], exc_info=True)
        return
    if photo_key(bot_id, look) != photo_key(bot_id, photo):
        await drop_photo(bot_id, photo)


def photo_key(bot_id: str, avatar: object) -> Optional[str]:
    """The storage key of ``avatar`` when it is a photo this bot's upload
    stored; None for any other look or address, which is never deleted."""
    if not isinstance(avatar, Mapping) or avatar.get("kind") != "photo":
        return None
    url, base = avatar.get("url"), storage.get_public_url(_PREFIX)
    if not isinstance(url, str) or not base or not url.startswith(base):
        return None
    name = url[len(base):]
    if not re.fullmatch(rf"{re.escape(bot_id)}-[0-9a-f]{{8}}\.(?:jpg|png|gif|webp)", name):
        return None
    return _PREFIX + name


async def drop_photo(bot_id: str, avatar: object) -> None:
    """Delete the photo ``avatar`` is, if this bot's upload stored it. Best
    effort: a failed delete is logged and leaves the caller's write alone."""
    key = photo_key(bot_id, avatar)
    if key is None:
        return
    try:
        deleted = await asyncio.to_thread(storage.delete_object, key)
    except Exception:
        logger.warning("[bots] could not delete photo %s", key, exc_info=True)
        return
    if not deleted:
        logger.warning("[bots] could not delete photo %s", key)


async def drop_removed(removed: Iterable[Mapping[str, Any]]) -> None:
    """Delete the photos of the bots a delete removed, each ``bot_id`` and
    ``avatar`` as ``bots_db._delete_bots`` returns them. Called once that
    delete has committed, so a delete rolled back leaves its photos."""
    for bot in removed:
        await drop_photo(str(bot["bot_id"]), bot.get("avatar"))


def _look(row: Optional[Mapping[str, Any]]) -> object:
    return ((row or {}).get("settings") or {}).get("avatar")


async def drop_replaced(
    bot_id: str, old: object, after: Optional[Mapping[str, Any]]
) -> None:
    """Delete the photo look ``old``, which a write replaced (``update_bot``'s
    ``replaced_look``), unless ``after`` (None: the bot is gone) still shows
    it."""
    key = photo_key(bot_id, old)
    if key is not None and key != photo_key(bot_id, _look(after)):
        await drop_photo(bot_id, old)
