"""Which state of a user's vault a reader last saw, so a running turn and an
open app learn they are behind.

A turn reads the vault once as it starts, but a secret can be saved while it
runs (``la vault request``) and printed by its next command, on another
worker than the write. The generation is read from the vault's own rows, not
kept beside them, so no write can leave it behind: leak detection reads it
after each tool call, and the app's feed snapshot carries it.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping

from src.server.database.user_vault_secrets import (
    get_user_secrets_decrypted,
    get_user_vault_generation,
)

logger = logging.getLogger(__name__)

#: What a read answers when the database can't be asked: no change is known.
UNKNOWN = object()


async def read(user_id: str) -> object:
    """The generation as a string, or ``UNKNOWN``."""
    try:
        return await get_user_vault_generation(user_id)
    except Exception:
        logger.warning("[vault] generation read failed for user %s", user_id, exc_info=True)
        return UNKNOWN


async def read_vault(
    user_id: str,
) -> tuple[dict[str, str], Callable[[], Awaitable[Mapping[str, str] | None]]]:
    """The person's whole vault, and its ``follower``, for leak detection:
    every workspace can read every secret, and the sandbox's cached copy is
    process-local, so a rotation handled by another worker leaves it stale."""
    # The generation first, so a write landing between the two reads is read again.
    generation = await read(user_id)
    return await get_user_secrets_decrypted(user_id), follower(user_id, generation)


def follower(
    user_id: str, seen: object
) -> Callable[[], Awaitable[Mapping[str, str] | None]]:
    """The vault again whenever its generation moved past ``seen`` (read
    before the vault the turn started with), else None."""

    async def refresh() -> Mapping[str, str] | None:
        nonlocal seen
        now = await read(user_id)
        if now is UNKNOWN or now == seen:
            return None
        vault = await get_user_secrets_decrypted(user_id)
        seen = now
        return vault

    return refresh
