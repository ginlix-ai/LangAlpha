"""The token the ``la`` CLI presents from inside a computer.

The agent's commands call the API as the computer's user through ``la``, so
the server writes each computer a token of its own: ``lac1.<computer>.<secret>``,
opaque and stored as a digest like the file mount's (see
``src.server.auth.computer_token_core``), but its own kind. It differs from
the mount's in who may read it, since agent code reads this one by design,
and in what it reaches: the API routes that declare a scope in
``COMPUTER_SCOPES``, for every computer of the user's and Home, under the
rules every computer's token shares (``src.server.dependencies.principal``), among them the user's
OK in the app before it starts work on another computer.

A shared workspace's computer acts as its holder, with the scopes of what
it serves alone: the Drive scopes, accepted only by Drive routes (files
require a current grant, and as on the mount, enabled Knowledge Bases are
read-only and follow the workspace's organization and invited teams
independently of those grants), and while bots live in the workspace
``groups:read``, for ``la groups``, which reads as the bot whose turn filed
the command (``app.bot_group_chats``).

Same lifecycle as the market-data token: written on acquire, start and
reconnect, and by the sweep (``cli_token_sweep``) for a computer left
running, whenever the sandbox holds none with ``REFRESH_BELOW`` left;
revoked at stop and delete, so a copy taken out of the sandbox stops working within the hour, and at once
when the computer stops. Unlike that token it needs no platform: a
self-hosted server mints it too.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from src.server.auth import computer_token_core as core
from src.server.database import computer_cli_tokens as db
from src.utils.cache.redis_cache import get_cache_client
from src.server.database.shared_workspaces import is_holder

logger = logging.getLogger(__name__)

PREFIX = "lac1"
# Write a fresh token once less than this is left. It has to outlast the
# longest a sandbox goes between two writes: the sweep's interval, and a
# failed write or two.
REFRESH_BELOW = timedelta(minutes=30)

# What a computer's token may do: every one may do the same, so the row keeps
# none. Approvals and orders are not scopes at all: the principal refuses
# them to a computer whatever it holds, and the deletes it may make wait for
# the user's OK in the app (``dependencies.cli_approval``).
SCOPES: tuple[str, ...] = (
    "agent:read",
    "agent:run",
    "workspace:write",
    "computer:write",
    "data:read",
    "drive:read",
    "drive:write",
)
#: ``la groups``, which reads only for a bot's conversation the command runs
#: in. Held by every computer's token, never asked of a person's sign-in
#: (``SCOPES`` is what the CLI's sign-in asks for), since it reads nothing
#: outside a computer.
GROUPS_READ = "groups:read"
COMPUTER_SCOPES: tuple[str, ...] = (*SCOPES, GROUPS_READ)
#: A shared workspace's holder's computer: its Drive.
DRIVE_HOLDER_SCOPES: tuple[str, ...] = ("drive:read", "drive:write")
#: The same computer while bots live in its workspace: its Drive, and the
#: group chats its bots are called in.
BOT_HOLDER_SCOPES: tuple[str, ...] = (*DRIVE_HOLDER_SCOPES, GROUPS_READ)


def _client() -> Any:
    cache = get_cache_client()
    return cache.client if cache.enabled and cache.client else None


KIND = core.Kind(
    PREFIX,
    lambda computer_id: f"clitoken:{{{computer_id}}}",
    # Per computer. The CLI makes a handful of calls per command; this binds
    # only on a loop, or a token taken out of the sandbox.
    rate_per_s=10,
    burst=60,
    ttl=timedelta(hours=1),
    client=lambda: _client(),
)

#: Writes the token file into a sandbox; True only once the write is confirmed.
Write = Callable[[dict[str, Any]], Awaitable[bool]]

#: A live token whose computer is past its request rate.
Throttled = core.Throttled


@dataclass(frozen=True)
class CliIdentity:
    computer_id: str
    user_id: str
    scopes: tuple[str, ...] = COMPUTER_SCOPES


def is_cli_token(token: str) -> bool:
    return token.startswith(f"{PREFIX}.")


async def authenticate(token: str) -> CliIdentity:
    """Who a token acts for, counted against its computer's rate.

    ``core.Refused`` for a token that is not live, ``Throttled`` once the
    computer is past its rate.
    """
    computer_id, digest = core.parse(token, PREFIX)
    loaded: list[dict[str, Any]] = []

    async def load() -> dict[str, Any] | None:
        row = await db.load_token(computer_id)
        if row is not None:
            loaded.append(row)
        return row

    admitted = await core.admit(
        KIND,
        computer_id,
        digest,
        load,
        lambda row: row["user_id"],
        # Membership edits revoke a running holder in Postgres. A worker
        # can still have a warm mirror if the editor died just after commit.
        # Its row says what it holds, so a holder is always read from it.
        recheck_cached=is_holder,
    )
    if not is_holder(admitted.who):
        return CliIdentity(computer_id, admitted.who)
    if loaded and loaded[-1].get("holds_bot"):
        return CliIdentity(computer_id, admitted.who, BOT_HOLDER_SCOPES)
    return CliIdentity(computer_id, admitted.who, DRIVE_HOLDER_SCOPES)


def payload(minted: core.Minted, computer_id: str, base_url: str) -> dict[str, Any]:
    return {
        "token": minted.token,
        # What the sandbox orders writes by: one that stalled across a newer
        # write must not put the older token back. Dated by the mint, not the
        # write, since an older mint's write can resume last.
        "iat_ms": int(minted.issued_at.timestamp() * 1000),
        "computer_id": computer_id,
        # The address this computer reaches the server at, which is not the
        # one a browser uses: the CLI reads it so it needs no configuration.
        "base_url": base_url.rstrip("/"),
        "expires_at": minted.expires_at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


async def keep(
    computer_id: Any,
    user_id: str | None,
    sandbox_id: str | None,
    provider: str | None,
    write: Write,
) -> bool:
    """Write a fresh token into ``sandbox_id``, the computer's own sandbox on
    ``provider``, when it is owed one; True once one is written. Never
    raises: a computer without the CLI's token still runs every turn."""
    from src.server.services.egress.reachability import effective_relay_base_url

    if not user_id or not sandbox_id or not provider:
        return False
    computer_id = str(computer_id)
    try:
        # The address the file mount dials too, from the same provider.
        base_url = effective_relay_base_url(provider)
        if not base_url:
            return False
        row = await db.current(computer_id)
        if not core.due(row, sandbox_id, REFRESH_BELOW):
            return False
        minted = await core.mint(
            KIND,
            computer_id,
            lambda digest, expires_at: db.save_token(
                computer_id, user_id, digest, expires_at, row.expires_at
            ),
        )
        if minted is None:
            # The computer is leaving service, or another mint replaced the
            # row since it was read and writes its own token.
            return False
        if not await write(payload(minted, computer_id, base_url)):
            return False
        # A removal may have expired it while the sandbox write was in flight.
        return await db.mark_held(computer_id, sandbox_id, minted.expires_at)
    except Exception as e:
        logger.warning(
            "CLI token not kept for computer %s (%s)", computer_id, type(e).__name__
        )
        return False


async def rotate_shared(computer_id: Any, through: datetime) -> None:
    """Invalidate copied credentials and leave the running computer due for renewal."""
    computer_id = str(computer_id)
    try:
        await core.revoke(KIND, computer_id, lambda: db.expire_shared(computer_id, through))
    except core.RevocationPending:
        # Holders also check Postgres on every admission. The row has
        # expired, and core is already retrying the mirror drop.
        pass


async def revoke(computer_id: Any) -> None:
    """End every token the computer was given, at a stop or delete. Best
    effort: never fails the stop."""
    computer_id = str(computer_id)
    try:
        await core.revoke(KIND, computer_id, lambda: db.delete_token(computer_id))
    except Exception as e:
        # The load is fenced on the computer serving, so a stopped computer's
        # row authenticates nothing once the mirror is gone, and the revoke
        # drops that whether or not the row went.
        logger.warning(
            "CLI token row not revoked for computer %s (%s)",
            computer_id,
            type(e).__name__,
        )
