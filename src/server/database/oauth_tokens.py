"""
Database CRUD for user OAuth tokens (encrypted at rest).

Stores access/refresh tokens for OAuth-connected providers (e.g. Codex).
Same pgp_sym_encrypt/decrypt pattern as api_keys.py. The writers keep the
``has_any_oauth_token`` cache current themselves.
"""

import logging
from collections.abc import Collection
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Dict, Optional

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from src.config import settings
from src.llms.codex_wire import CODEX_PROVIDER

from src.server.database.encrypted_columns import PGP_SYM_OPTIONS
from src.server.database.pool import get_db_connection
from src.config.encryption import get_encryption_key
from src.server.database.session_lock import try_own_session_lock
from src.server.database.sql_fences import advisory_key

logger = logging.getLogger(__name__)

#: Claude Code's setup token, kept here with no refresh token. It pays only for
#: Claude Code turns, so it never counts as a credential that runs any turn.
CLAUDE_CODE_PROVIDER = "claude-code"
RELAY_PRESENT = "model_preference->'chatgpt_relay'->>'computer_id' IS NOT NULL"


async def update_relay_plan(user_id: str, previous: dict, plan_type: str) -> bool:
    """A slow list read must not change a newer choice, even on the same machine."""
    async with get_db_connection() as conn:
        result = await conn.execute(
            """
            UPDATE user_preferences SET model_preference = jsonb_set(
                model_preference, '{chatgpt_relay,plan_type}', %s
            ), updated_at = NOW()
            WHERE user_id = %s AND jsonb_strip_nulls(model_preference->'chatgpt_relay') = %s
            """,
            (Jsonb(plan_type), user_id, Jsonb(previous)),
        )
        return result.rowcount == 1


# A flag counts only while it is newer than the row's last write. Code from
# before the flag existed (an older worker mid-deploy, or a rollback) saves
# fresh tokens without clearing it, and that save is what moves updated_at.
_LIVE_FLAG = """
    CASE WHEN needs_reauth_at >= updated_at THEN needs_reauth_at END AS needs_reauth_at,
    CASE WHEN needs_reauth_at >= updated_at THEN last_error_code END AS last_error_code
"""


@asynccontextmanager
async def connection_change(user_id: str, provider: str):
    """Hold one connection's writer lock, so a sign-in's save and a disconnect
    queue rather than interleave: a disconnect landing between a save's claim
    and its write would delete nothing, and the write would bring the
    connection back after it. The lock is Postgres's and lasts the
    transaction, so unlike a timed lease it cannot lapse under a slow write.

    Writes made inside pass the yielded connection (``conn=``); the cached
    ``has_any_oauth_token`` is dropped once they commit.
    """
    async with get_db_connection() as conn, conn.transaction():
        await conn.execute(
            "SELECT pg_advisory_xact_lock(%s)", (advisory_key("OAUTH", user_id, provider),)
        )
        yield conn
    await invalidate_oauth_active_cache(user_id)


@asynccontextmanager
async def try_relay_change(user_id: str, *, logout: bool = False):
    """Logout commits its revision before SSH, keeping the same lock across
    commits. Other operations must not queue pooled connections behind SSH."""
    key = advisory_key("OAUTH", user_id, CODEX_PROVIDER + ":relay")
    if logout:
        async with try_own_session_lock(key) as conn:
            yield conn
        return
    async with get_db_connection() as conn, conn.transaction():
        cur = await conn.execute("SELECT pg_try_advisory_xact_lock(%s)", (key,))
        yield conn if (await cur.fetchone())[0] else None


@asynccontextmanager
async def _connection(conn):
    if conn is not None:
        yield conn
        return
    async with get_db_connection() as own:
        yield own


async def upsert_oauth_tokens(
    user_id: str,
    provider: str,
    access_token: str,
    refresh_token: str,
    account_id: str,
    email: Optional[str] = None,
    plan_type: Optional[str] = None,
    expires_at: Optional[datetime] = None,
    conn=None,
) -> None:
    """Insert or update OAuth tokens for a provider (encrypted).

    Fresh tokens are a working connection, so this also clears a needs-reauth
    flag: a connect and a successful refresh both come through here.
    """
    enc_key = get_encryption_key()
    async with _connection(conn) as db, db.cursor() as cur:
        await cur.execute(
            f"""
            INSERT INTO user_oauth_tokens
                (user_id, provider, access_token, refresh_token,
                 account_id, email, plan_type, expires_at, created_at, updated_at)
            VALUES
                (%s, %s, pgp_sym_encrypt(%s, %s, '{PGP_SYM_OPTIONS}'),
                 pgp_sym_encrypt(%s, %s, '{PGP_SYM_OPTIONS}'),
                 %s, %s, %s, %s, NOW(), NOW())
            ON CONFLICT (user_id, provider) DO UPDATE SET
                access_token  = EXCLUDED.access_token,
                refresh_token = EXCLUDED.refresh_token,
                account_id    = EXCLUDED.account_id,
                email         = EXCLUDED.email,
                plan_type     = EXCLUDED.plan_type,
                expires_at    = EXCLUDED.expires_at,
                needs_reauth_at = NULL,
                last_error_code = NULL,
                updated_at    = NOW()
            """,
            (
                user_id, provider,
                access_token, enc_key,
                refresh_token, enc_key,
                account_id, email, plan_type, expires_at,
            ),
        )
        logger.debug(
            f"[oauth_tokens] upsert user_id={user_id} provider={provider}"
        )
    # A lock holder drops it once its transaction commits.
    if conn is None:
        await invalidate_oauth_active_cache(user_id)


async def replace_refreshed_tokens(
    user_id: str,
    provider: str,
    *,
    spent_refresh_token: str,
    access_token: str,
    refresh_token: str,
    account_id: str,
    email: Optional[str],
    plan_type: Optional[str],
    expires_at: Optional[datetime],
) -> bool:
    """Store a refresh's tokens over the ones it spent; False when the row moved on.

    Conditioned on ``spent_refresh_token``, the one the refresh used, still being
    stored: a user who disconnected while it ran must not find the connection
    back, nor one who reconnected find the old account over the new one.
    """
    enc_key = get_encryption_key()
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                UPDATE user_oauth_tokens
                SET access_token  = pgp_sym_encrypt(%s, %s, '{PGP_SYM_OPTIONS}'),
                    refresh_token = pgp_sym_encrypt(%s, %s, '{PGP_SYM_OPTIONS}'),
                    account_id    = %s,
                    email         = %s,
                    plan_type     = %s,
                    expires_at    = %s,
                    needs_reauth_at = NULL,
                    last_error_code = NULL,
                    updated_at    = NOW()
                WHERE user_id = %s AND provider = %s
                  AND pgp_sym_decrypt(refresh_token, %s) = %s
                """,
                (
                    access_token, enc_key,
                    refresh_token, enc_key,
                    account_id, email, plan_type, expires_at,
                    user_id, provider, enc_key, spent_refresh_token,
                ),
            )
            replaced = cur.rowcount > 0
    if replaced:
        await invalidate_oauth_active_cache(user_id)
    return replaced


async def get_oauth_tokens(
    user_id: str, provider: str, *, conn=None
) -> Optional[Dict[str, Any]]:
    """
    Get decrypted OAuth tokens for a provider, on ``conn`` where a caller
    holding locks on it passes one.

    Returns:
        {access_token, refresh_token, account_id, email, plan_type, expires_at,
        updated_at, needs_reauth_at, last_error_code} or None if not found.
    """
    enc_key = get_encryption_key()
    async with get_db_connection(conn) as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT
                    pgp_sym_decrypt(access_token, %s)  AS access_token,
                    pgp_sym_decrypt(refresh_token, %s)  AS refresh_token,
                    account_id, email, plan_type, expires_at, updated_at,"""
                + _LIVE_FLAG
                + """
                FROM user_oauth_tokens
                WHERE user_id = %s AND provider = %s
                """,
                (enc_key, enc_key, user_id, provider),
            )
            row = await cur.fetchone()
            if row:
                # pgp_sym_decrypt returns text but psycopg3 may yield
                # bytes/memoryview for BYTEA columns — ensure str
                row["access_token"] = str(row["access_token"]) if row["access_token"] else ""
                row["refresh_token"] = str(row["refresh_token"]) if row["refresh_token"] else ""
            return row


async def delete_oauth_tokens(user_id: str, provider: str, conn=None) -> None:
    """Remove OAuth tokens for a provider."""
    async with _connection(conn) as db, db.cursor() as cur:
        await cur.execute(
            "DELETE FROM user_oauth_tokens WHERE user_id = %s AND provider = %s",
            (user_id, provider),
        )
        logger.info(f"[oauth_tokens] deleted user_id={user_id} provider={provider}")
    # A lock holder drops it once its transaction commits.
    if conn is None:
        await invalidate_oauth_active_cache(user_id)


async def get_oauth_connection(
    user_id: str, provider: str, *, conn=None, include_disabled: bool = False
) -> Optional[Dict[str, Any]]:
    """The stored connection without its tokens (no decryption), or None.

    Returns:
        {account_id, email, plan_type, expires_at, needs_reauth_at,
        last_error_code}
    """
    row, _ = await get_oauth_snapshot(user_id, provider, conn=conn)
    if row and row.get("computer_id") and not (include_disabled or settings.chatgpt_relay_enabled()):
        return None
    return row


async def get_oauth_snapshot(user_id: str, provider: str, *, conn=None) -> tuple[dict | None, str | None]:
    """Read the connection and its route revision in one snapshot. Returning
    to the server leaves a revision even when no server login exists."""
    async with _connection(conn) as db, db.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"""
            WITH prefs AS (
                SELECT model_preference FROM user_preferences WHERE user_id = %s AND %s
            ), chosen AS (
                SELECT model_preference->'chatgpt_relay'->>'account_id' AS account_id,
                       NULL AS email, model_preference->'chatgpt_relay'->>'plan_type' AS plan_type,
                       NULL::timestamptz AS expires_at,
                       NULL::timestamptz AS needs_reauth_at, NULL AS last_error_code,
                       model_preference->'chatgpt_relay'->>'computer_id' AS computer_id,
                       COALESCE(model_preference->'chatgpt_relay'->>'method', 'official') AS relay_method
                FROM prefs WHERE {RELAY_PRESENT}
                UNION ALL
                SELECT account_id, email, plan_type, expires_at, {_LIVE_FLAG},
                       NULL AS computer_id, NULL AS relay_method FROM user_oauth_tokens
                WHERE user_id = %s AND provider = %s
                ORDER BY computer_id NULLS LAST LIMIT 1
            )
            SELECT chosen.*, chosen IS DISTINCT FROM NULL AS stored,
                   prefs.model_preference->>'chatgpt_relay_revision' AS relay_revision
            FROM prefs FULL JOIN chosen ON TRUE
            """,
            (user_id, provider == CODEX_PROVIDER, user_id, provider),
        )
        row = await cur.fetchone()
        if row is None:
            return None, None
        revision = row.pop("relay_revision")
        return (row if row.pop("stored") else None), revision


async def mark_oauth_needs_reauth(
    user_id: str, provider: str, *, refresh_token: str, error_code: str
) -> bool:
    """Flag the connection as needing sign-in; False when the row moved on.

    Conditioned on ``refresh_token`` still being the stored one. A refresh
    that failed because another request had already rotated the token (Codex
    refresh tokens are single use), or because the user reconnected while it
    ran, must not flag the working connection that replaced it.
    """
    return await _flag(user_id, provider, "pgp_sym_decrypt(refresh_token, %s) = %s", error_code, refresh_token)


#: The row as a caller read it: its access token hashing to the given hex,
#: and saved when it read it. A refusal that raced a save, of another token
#: or of the same one again, then changes nothing the save made.
_SAME_SAVE = "encode(digest(pgp_sym_decrypt(access_token, %s), 'sha256'), 'hex') = %s AND updated_at = %s"


async def mark_access_token_refused(
    user_id: str, provider: str, *, access_token_sha256: str, saved_at: datetime, error_code: str
) -> bool:
    """Flag a connection whose access token the provider refused, for one no
    refresh can replace (Claude Code's setup token); False when the row moved
    on since the caller read it (``_SAME_SAVE``), which needs to hold only the
    hash its check is kept by and the row's ``updated_at``. Each refusal
    stamps the flag anew, so a clear made on the stamp it read
    (``clear_access_token_refused``) leaves a refusal recorded since.
    """
    return await _flag(user_id, provider, _SAME_SAVE, error_code, access_token_sha256, saved_at, restamp=True)


async def clear_access_token_refused(
    user_id: str, provider: str, *, access_token_sha256: str, saved_at: datetime, flagged_at: datetime
) -> bool:
    """Clear the flag ``mark_access_token_refused`` set at ``flagged_at``,
    once the provider served the token after all; False when that flag is
    gone, a refusal stamped it since, or the row moved on. The row's save
    time stays, so no flag the save itself cleared returns."""
    async with get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            f"""
            UPDATE user_oauth_tokens SET needs_reauth_at = NULL, last_error_code = NULL
            WHERE user_id = %s AND provider = %s AND needs_reauth_at = %s AND {_SAME_SAVE}
            """,
            (user_id, provider, flagged_at, get_encryption_key(), access_token_sha256, saved_at),
        )
        cleared = cur.rowcount > 0
    if cleared:
        logger.info(f"[oauth_tokens] needs_reauth cleared user_id={user_id} provider={provider}")
        await invalidate_oauth_active_cache(user_id)
    return cleared


async def _flag(
    user_id: str, provider: str, matches: str, error_code: str, *values: Any, restamp: bool = False,
) -> bool:
    """Set the needs-reauth flag on the row whose token ``matches`` (SQL of
    this module's own, taking the key then ``values``), keeping an earlier
    flag's time unless ``restamp``."""
    flagged_at = "NOW()" if restamp else "CASE WHEN needs_reauth_at >= updated_at THEN needs_reauth_at ELSE NOW() END"
    enc_key = get_encryption_key()
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                f"""
                UPDATE user_oauth_tokens
                SET needs_reauth_at = {flagged_at},
                    last_error_code = %s
                WHERE user_id = %s AND provider = %s AND {matches}
                """,
                (error_code, user_id, provider, enc_key, *values),
            )
            flagged = cur.rowcount > 0
    logger.info(
        f"[oauth_tokens] needs_reauth user_id={user_id} provider={provider} "
        f"code={error_code} applied={flagged}"
    )
    if flagged:
        await invalidate_oauth_active_cache(user_id)
    return flagged


async def flagged_oauth_connection(user_id: str) -> Optional[Dict[str, Any]]:
    """The user's most recently flagged subscription, ``{provider,
    last_error_code}``, or None when none needs signing in again. Claude
    Code's setup token is left out: it pays for no turn but its own, so it
    never stands in for the subscription a turn needs reconnected."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT provider, last_error_code FROM user_oauth_tokens
                WHERE user_id = %s AND provider <> %s AND needs_reauth_at >= updated_at
                  AND NOT (provider = %s AND EXISTS (
                      SELECT 1 FROM user_preferences p WHERE p.user_id = user_oauth_tokens.user_id
                      AND {RELAY_PRESENT}))
                ORDER BY needs_reauth_at DESC LIMIT 1
                """,
                (user_id, CLAUDE_CODE_PROVIDER, CODEX_PROVIDER),
            )
            return await cur.fetchone()


async def expire_oauth_access_token(user_id: str, provider: str) -> bool:
    """Mark the stored access token as spent, so the next use refreshes it.

    For an access token the provider refused before its stated expiry. The
    refresh then decides whether the connection is gone, from the token
    endpoint's own answer. Not conditioned on which token was refused: if it
    was already replaced, the cost is one early refresh, made under the same
    lock as any other.
    """
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE user_oauth_tokens
                SET expires_at = LEAST(expires_at, NOW())
                WHERE user_id = %s AND provider = %s
                  AND NOT COALESCE(needs_reauth_at >= updated_at, FALSE)
                  AND expires_at > NOW()
                """,
                (user_id, provider),
            )
            return cur.rowcount > 0


# Writers invalidate it. Short all the same, since a worker on the build before
# a key change, as during a rollout, clears only the keys it knows.
_OAUTH_ACTIVE_TTL = 600


def _active_key(user_id: str, enabled: bool) -> str:
    # A deployment can disable the relay without a write to any account.
    return f"oauth_active:v4:{int(enabled)}:{user_id}"


async def has_any_oauth_token(user_id: str, providers: Collection[str]) -> bool:
    """Quick check: does the user have a working connection to any of
    ``providers``, the subscriptions this build signs in to? Another
    provider's row, such as one a build before its removal stored, runs no turn.

    A connection that needs signing in is not one: it cannot pay for any turn,
    so the user is gated as one with no own credential until they reconnect.

    Result is cached in Redis for up to ``_OAUTH_ACTIVE_TTL`` seconds.
    Every writer here that changes the answer (upsert, delete, flag)
    invalidates it.
    """
    from src.utils.cache.redis_cache import get_cache_client

    enabled = settings.chatgpt_relay_enabled()
    cache_key = _active_key(user_id, enabled)
    cache = get_cache_client()
    if cache.enabled and cache.client:
        try:
            cached = await cache.client.get(cache_key)
            if cached is not None:
                return cached == b"1"
        except Exception:
            pass  # Redis down — fall through to DB

    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                WITH relay AS (SELECT 1 FROM user_preferences WHERE user_id = %s AND {RELAY_PRESENT})
                SELECT 1 FROM user_oauth_tokens WHERE user_id = %s AND provider = ANY(%s)
                  AND NOT COALESCE(needs_reauth_at >= updated_at, FALSE)
                  AND NOT (provider = %s AND EXISTS (SELECT 1 FROM relay))
                UNION ALL SELECT 1 FROM relay WHERE %s LIMIT 1
                """,
                (user_id, user_id, list(providers), CODEX_PROVIDER, enabled and CODEX_PROVIDER in providers),
            )
            result = (await cur.fetchone()) is not None

    if cache.enabled and cache.client:
        try:
            await cache.client.set(cache_key, b"1" if result else b"0", ex=_OAUTH_ACTIVE_TTL)
        except Exception:
            pass

    return result


async def invalidate_oauth_active_cache(user_id: str) -> None:
    """Delete the cached ``has_any_oauth_token`` result so the next call hits
    the DB. Fails open: a write that landed is never reported as failed
    because Redis was not there to hear of it."""
    from src.utils.cache.redis_cache import get_cache_client

    try:
        cache = get_cache_client()
        if cache.enabled and cache.client:
            # Also clear the previous version while older workers are still running.
            await cache.client.delete(_active_key(user_id, True), _active_key(user_id, False), f"oauth_active:v3:{user_id}")
    except Exception:
        logger.debug("[oauth_tokens] oauth_active invalidation failed", exc_info=True)
