"""
Database utility functions for user management.

Provides functions for creating, retrieving, and managing users and
user preferences in PostgreSQL.
"""

import logging
from collections.abc import Collection
from datetime import datetime
from typing import Any, Dict, Optional
from uuid import uuid4

from psycopg.rows import dict_row, tuple_row
from psycopg.types.json import Json

from src.llms.preferences import MOVED_MODEL_KEYS, TuningError
from src.server.database.oauth_tokens import CLAUDE_CODE_PROVIDER
from src.server.database.pool import get_db_connection
from src.server.database.shared_workspaces import HOLDER_PREFIX
from src.server.database.user_lock import lock_user_profile
from src.server.models.onboarding import ACCOUNT_SETUP_KEY
from src.server.models.profile_vocabulary import structured_preferences
from src.server.utils.db import UpdateQueryBuilder
from src.utils.refusals import refused

logger = logging.getLogger(__name__)

def _has_oauth(alias: str = "users") -> str:
    return (
        f"EXISTS (SELECT 1 FROM user_oauth_tokens WHERE user_oauth_tokens.user_id = {alias}.user_id"
        f" AND user_oauth_tokens.provider <> '{CLAUDE_CODE_PROVIDER}') AS has_oauth_token"
    )


# Computed columns appended to user SELECT queries for gate logic.
def _gate_cols(alias: str = "users") -> str:
    """Return the has_api_key + has_oauth_token EXISTS subqueries for a given table alias."""
    return (
        f"EXISTS (SELECT 1 FROM user_api_keys WHERE user_api_keys.user_id = {alias}.user_id) AS has_api_key,\n"
        f"                    {_has_oauth(alias)}"
    )

_HAS_API_KEY = "EXISTS (SELECT 1 FROM user_api_keys WHERE user_api_keys.user_id = users.user_id) AS has_api_key"
_HAS_OAUTH = _has_oauth()


# ==================== User Operations ====================


async def create_user(
    user_id: str,
    email: Optional[str] = None,
    name: Optional[str] = None,
    avatar_url: Optional[str] = None,
    timezone: Optional[str] = None,
    locale: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Create a new user.

    Args:
        user_id: External auth ID (e.g., from Clerk, Auth0)
        email: User email
        name: User display name
        avatar_url: URL to user avatar
        timezone: User timezone (e.g., 'America/New_York')
        locale: User locale (e.g., 'en-US')

    Returns:
        Created user dict

    Raises:
        ValueError: If user already exists
    """
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            # Check if user already exists
            await cur.execute(
                "SELECT user_id FROM users WHERE user_id = %s",
                (user_id,)
            )
            existing = await cur.fetchone()
            if existing:
                raise ValueError(f"User {user_id} already exists")

            # Insert new user
            await cur.execute("""
                INSERT INTO users (
                    user_id, email, name, avatar_url, timezone, locale,
                    onboarding_completed, created_at, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, FALSE, NOW(), NOW())
                RETURNING
                    user_id, email, name, avatar_url, timezone, locale,
                    onboarding_completed,
                    COALESCE(personalization_completed, FALSE) AS personalization_completed,
                    auth_provider,
                    created_at, updated_at, last_login_at,
                    """ + _HAS_API_KEY + """,
                    """ + _HAS_OAUTH + """
            """, (user_id, email, name, avatar_url, timezone, locale))

            result = await cur.fetchone()

            # Ensure a preferences row exists so the user can configure
            # models/BYOK without completing onboarding first.
            await cur.execute("""
                INSERT INTO user_preferences (user_preference_id, user_id, created_at, updated_at)
                VALUES (gen_random_uuid(), %s, NOW(), NOW())
                ON CONFLICT (user_id) DO NOTHING
            """, (user_id,))

            logger.info(f"[user_db] create_user user_id={user_id}")
            return dict(result)


# A row made before this moment was never tied to a signed-in identity.
# Every row made since
# was made by a verified sign-in, and belongs to it.
SIGNED_SIGN_IN_SINCE = "2026-02-10T04:54:20Z"


async def claim_legacy_user(
    email: str, user_id: str, auth_provider: Optional[str] = None
) -> Optional[Dict[str, Any]]:
    """Re-key the one pre-sign-in row registered under ``email`` to ``user_id``.

    ``email`` must be the address in the caller's verified token. Only a row
    made before ``SIGNED_SIGN_IN_SINCE`` that no sign-in has touched since
    (no ``auth_provider``, no ``last_login_at``: a claim and every sign-in
    stamp them) is matched, and only when the address names exactly one such
    row, compared case-insensitively. A row any signed-in account made or used
    is never moved to another. One statement, so of two syncs racing for the
    row one claims it and the other matches nothing. Child rows follow only
    through ``ON UPDATE CASCADE`` foreign keys, as with ``migrate_user_id``.
    """
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("""
                WITH candidates AS (
                    SELECT user_id FROM users
                    WHERE lower(email) = lower(%(email)s)
                      AND created_at < %(since)s::timestamptz
                      AND auth_provider IS NULL
                      AND last_login_at IS NULL
                    LIMIT 2
                ),
                legacy AS (
                    SELECT user_id AS legacy_id FROM candidates
                    WHERE (SELECT count(*) FROM candidates) = 1
                )
                UPDATE users
                SET user_id = %(user_id)s,
                    email = %(email)s,
                    auth_provider = %(auth_provider)s,
                    last_login_at = NOW(),
                    updated_at = NOW()
                FROM legacy
                WHERE users.user_id = legacy.legacy_id
                  AND users.auth_provider IS NULL
                  AND users.last_login_at IS NULL
                RETURNING
                    legacy.legacy_id,
                    user_id, email, name, avatar_url, timezone, locale,
                    onboarding_completed,
                    COALESCE(personalization_completed, FALSE) AS personalization_completed,
                    auth_provider,
                    created_at, updated_at, last_login_at,
                    """ + _HAS_API_KEY + """,
                    """ + _HAS_OAUTH + """
            """, {
                "email": email,
                "user_id": user_id,
                "auth_provider": auth_provider,
                "since": SIGNED_SIGN_IN_SINCE,
            })
            result = await cur.fetchone()
            if not result:
                await _note_unclaimed(cur, email, user_id)
                return None
            user = dict(result)
            legacy_id = user.pop("legacy_id")
            logger.info(f"[user_db] claim_legacy_user {legacy_id} -> {user_id}")
            return user


async def _note_unclaimed(cur, email: str, user_id: str) -> None:
    """Log rows under ``email`` that ``claim_legacy_user`` left where they are,
    when there are any: the signed-in user then starts a new account."""
    await cur.execute(
        """
        SELECT
            count(*) AS rows,
            count(*) FILTER (
                WHERE created_at < %(since)s::timestamptz
                  AND auth_provider IS NULL
                  AND last_login_at IS NULL
            ) AS claimable
        FROM users
        WHERE lower(email) = lower(%(email)s) AND user_id <> %(user_id)s
        """,
        {"email": email, "user_id": user_id, "since": SIGNED_SIGN_IN_SINCE},
    )
    found = await cur.fetchone()
    if not found or not found["rows"]:
        return
    if found["claimable"] > 1:
        reason = f"{found['claimable']} rows made before signed sign-in share its address"
    else:
        reason = "the row under its address was made or used by a signed-in account"
    refused(
        logger,
        "users.legacy_claim",
        "Did not move an existing account row to user %s: %s; a new account is made instead",
        user_id,
        reason,
        key=user_id,
    )


async def migrate_user_id(old_user_id: str, new_user_id: str) -> Optional[Dict[str, Any]]:
    """Update a user's PK from old_user_id to new_user_id.

    Requires ON UPDATE CASCADE on all FK constraints so child tables
    (workspaces among them) update automatically.
    """
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("""
                UPDATE users SET user_id = %s, updated_at = NOW()
                WHERE user_id = %s
                RETURNING
                    user_id, email, name, avatar_url, timezone, locale,
                    onboarding_completed,
                    COALESCE(personalization_completed, FALSE) AS personalization_completed,
                    auth_provider,
                    created_at, updated_at, last_login_at,
                    """ + _HAS_API_KEY + """,
                    """ + _HAS_OAUTH + """
            """, (new_user_id, old_user_id))
            result = await cur.fetchone()
            if result:
                logger.info(f"[user_db] migrate_user_id {old_user_id} -> {new_user_id}")
            return dict(result) if result else None


async def create_user_from_auth(
    user_id: str,
    email: Optional[str] = None,
    name: Optional[str] = None,
    avatar_url: Optional[str] = None,
    auth_provider: Optional[str] = None,
    timezone: Optional[str] = None,
    locale: Optional[str] = None,
    *,
    email_kept_for: Collection[str] = (),
    own_rows_only: bool = False,
    conn=None,
) -> Optional[Dict[str, Any]]:
    """Create a new user from Supabase auth data.

    Uses ON CONFLICT DO UPDATE so it's idempotent — if the user already
    exists it just refreshes their profile fields.  ``auth_provider`` is
    only written when the existing value is NULL or empty (lazy backfill on
    next login); ``timezone`` and ``locale`` replace what is stored when
    given.

    ``email_kept_for`` names the providers whose rows keep their email: a row
    that already exists under one of them takes everything here but the
    address (``src.server.services.account_providers``).

    ``own_rows_only`` writes an existing row only where it records this
    provider, or records none (NULL or empty) and holds no email (a stub no sign-in has
    given an address); any other row is left as it is and None returned. A
    pack writes only accounts of its own provider. ``conn`` is a connection
    of the caller's to write on.
    """
    async with get_db_connection(conn) as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("""
                INSERT INTO users (
                    user_id, email, name, avatar_url, auth_provider,
                    timezone, locale,
                    onboarding_completed, created_at, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, FALSE, NOW(), NOW())
                ON CONFLICT (user_id) DO UPDATE
                SET
                    email = CASE
                        WHEN users.auth_provider = ANY(%s::text[]) THEN users.email
                        ELSE COALESCE(EXCLUDED.email, users.email)
                    END,
                    name = COALESCE(EXCLUDED.name, users.name),
                    avatar_url = COALESCE(EXCLUDED.avatar_url, users.avatar_url),
                    auth_provider = COALESCE(NULLIF(users.auth_provider, ''), EXCLUDED.auth_provider),
                    timezone = COALESCE(EXCLUDED.timezone, users.timezone),
                    locale = COALESCE(EXCLUDED.locale, users.locale),
                    updated_at = NOW()
                WHERE NOT %s
                   OR users.auth_provider = EXCLUDED.auth_provider
                   OR (NULLIF(users.auth_provider, '') IS NULL
                       AND """ + _BLANK.format("users.email") + """)
                RETURNING
                    user_id, email, name, avatar_url, timezone, locale,
                    onboarding_completed,
                    COALESCE(personalization_completed, FALSE) AS personalization_completed,
                    auth_provider,
                    created_at, updated_at, last_login_at,
                    """ + _HAS_API_KEY + """,
                    """ + _HAS_OAUTH + """
            """, (
                user_id, email, name, avatar_url, auth_provider, timezone, locale,
                list(email_kept_for), own_rows_only,
            ))
            result = await cur.fetchone()
            if result is None:
                # ``own_rows_only``, and the row is another provider's.
                return None

            # Ensure a preferences row exists so the user can configure
            # models/BYOK without completing onboarding first.
            await cur.execute("""
                INSERT INTO user_preferences (user_preference_id, user_id, created_at, updated_at)
                VALUES (gen_random_uuid(), %s, NOW(), NOW())
                ON CONFLICT (user_id) DO NOTHING
            """, (user_id,))

            logger.info(f"[user_db] create_user_from_auth user_id={user_id}")
            return dict(result)


async def get_user(user_id: str) -> Optional[Dict[str, Any]]:
    """
    Get user by ID.

    Args:
        user_id: User ID

    Returns:
        User dict or None if not found
    """
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("""
                SELECT
                    user_id, email, name, avatar_url, timezone, locale,
                    onboarding_completed,
                    COALESCE(personalization_completed, FALSE) AS personalization_completed,
                    auth_provider, computer_choice,
                    created_at, updated_at, last_login_at,
                    """ + _HAS_API_KEY + """,
                    """ + _HAS_OAUTH + """
                FROM users
                WHERE user_id = %s
            """, (user_id,))

            result = await cur.fetchone()
            return dict(result) if result else None


async def update_user(
    user_id: str,
    email: Optional[str] = None,
    name: Optional[str] = None,
    avatar_url: Optional[str] = None,
    timezone: Optional[str] = None,
    locale: Optional[str] = None,
    onboarding_completed: Optional[bool] = None,
    personalization_completed: Optional[bool] = None,
    last_login_at: Optional[datetime] = None,
    auth_provider: Optional[str] = None,
    computer_choice: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """
    Update user profile fields.

    Only updates fields that are provided (not None).

    Args:
        user_id: User ID
        email: New email
        name: New name
        avatar_url: New avatar URL
        timezone: New timezone
        locale: New locale
        onboarding_completed: New onboarding status
        personalization_completed: New personalization status
        last_login_at: New last login timestamp
        auth_provider: Authentication provider (e.g. google, github, email)
        computer_choice: Where the user works, ``own_machine`` or ``cloud``

    Returns:
        Updated user dict or None if user not found
    """
    builder = UpdateQueryBuilder()
    builder.add_field("email", email)
    builder.add_field("name", name)
    builder.add_field("avatar_url", avatar_url)
    builder.add_field("timezone", timezone)
    builder.add_field("locale", locale)
    builder.add_field("onboarding_completed", onboarding_completed)
    builder.add_field("personalization_completed", personalization_completed)
    builder.add_field("last_login_at", last_login_at)
    builder.add_field("auth_provider", auth_provider)
    builder.add_field("computer_choice", computer_choice)

    if not builder.has_updates():
        return await get_user(user_id)

    returning_columns = [
        "user_id", "email", "name", "avatar_url", "timezone", "locale",
        "onboarding_completed",
        "COALESCE(personalization_completed, FALSE) AS personalization_completed",
        "auth_provider", "computer_choice",
        "created_at", "updated_at", "last_login_at",
        _HAS_API_KEY,
        _HAS_OAUTH,
    ]

    query, params = builder.build(
        table="users",
        where_clause="user_id = %s",
        where_params=[user_id],
        returning_columns=returning_columns,
    )

    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(query, params)

            result = await cur.fetchone()
            if result:
                logger.info(f"[user_db] update_user user_id={user_id}")
            return dict(result) if result else None


async def refresh_sign_in(
    user_id: str,
    *,
    email: Optional[str],
    auth_provider: Optional[str],
    email_kept_for: Collection[str],
) -> Optional[Dict[str, Any]]:
    """Give an existing account what a sign-in carries: the token's email,
    unless the row's provider, as it stands when this writes, is one of
    ``email_kept_for``; and the token's provider where the row records none.
    Decided at write time, so a pack's write that lands after the caller read
    the row is never overwritten. The row's ``email`` and ``auth_provider``
    once written, or None where nothing changed (or there is no row).
    """
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            """
            UPDATE users SET
                email = CASE
                    WHEN %(email)s::text IS NULL
                      OR auth_provider = ANY(%(kept)s::text[]) THEN email
                    ELSE %(email)s
                END,
                auth_provider = COALESCE(NULLIF(auth_provider, ''), %(auth_provider)s),
                updated_at = NOW()
            WHERE user_id = %(user_id)s
              AND (
                (%(auth_provider)s::text IS NOT NULL AND NULLIF(auth_provider, '') IS NULL)
                OR (
                    %(email)s::text IS NOT NULL
                    AND email IS DISTINCT FROM %(email)s
                    AND (auth_provider IS NULL OR NOT auth_provider = ANY(%(kept)s::text[]))
                )
              )
            RETURNING email, auth_provider
            """,
            {
                "user_id": user_id,
                "email": email,
                "auth_provider": auth_provider,
                "kept": list(email_kept_for),
            },
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def backfill_user_name(user_id: str, name: str, *, replacing: str | None) -> bool:
    """Name an account whose name the caller read as ``replacing`` (none, or
    a blank one). Decided at write time, so a name saved after that read is
    never overwritten. Whether it wrote."""
    async with get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            "UPDATE users SET name = %s, updated_at = NOW()"
            " WHERE user_id = %s AND name IS NOT DISTINCT FROM %s",
            (name, user_id, replacing),
        )
        return cur.rowcount > 0


async def upsert_user(
    user_id: str,
    email: Optional[str] = None,
    name: Optional[str] = None,
    avatar_url: Optional[str] = None,
    timezone: Optional[str] = None,
    locale: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Create or update user (upsert).

    If user exists, updates their profile. If not, creates a new user.

    Args:
        user_id: External auth ID
        email: User email
        name: User display name
        avatar_url: URL to user avatar
        timezone: User timezone
        locale: User locale

    Returns:
        User dict (created or updated)
    """
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("""
                INSERT INTO users (
                    user_id, email, name, avatar_url, timezone, locale,
                    onboarding_completed, created_at, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, FALSE, NOW(), NOW())
                ON CONFLICT (user_id) DO UPDATE
                SET
                    email = COALESCE(EXCLUDED.email, users.email),
                    name = COALESCE(EXCLUDED.name, users.name),
                    avatar_url = COALESCE(EXCLUDED.avatar_url, users.avatar_url),
                    timezone = COALESCE(EXCLUDED.timezone, users.timezone),
                    locale = COALESCE(EXCLUDED.locale, users.locale),
                    updated_at = NOW()
                RETURNING
                    user_id, email, name, avatar_url, timezone, locale,
                    onboarding_completed,
                    COALESCE(personalization_completed, FALSE) AS personalization_completed,
                    auth_provider,
                    created_at, updated_at, last_login_at,
                    """ + _HAS_API_KEY + """,
                    """ + _HAS_OAUTH + """
            """, (user_id, email, name, avatar_url, timezone, locale))

            result = await cur.fetchone()
            logger.info(f"[user_db] upsert_user user_id={user_id}")
            return dict(result)


# ==================== User Preferences Operations ====================


_USER_PREFS_TTL = 86400  # 24h — freshness via explicit invalidation

# Cached-shape version, as for the profile below. A migration that rewrites
# these rows in raw SQL, as 072 renamed the Background slot's keys, 193
# retired the Claude sign-in and 199 made Fast mode a speed, passes no application write path, so it bumps
# this to retire every row cached before.
_USER_PREFS_SHAPE = 5


def _user_prefs_cache_keys(user_id: str) -> tuple[str, str]:
    return f"user_prefs:v{_USER_PREFS_SHAPE}:{user_id}", f"user_prefs_epoch:{user_id}"


async def get_user_preferences(user_id: str, *, cached: bool = True) -> Optional[Dict[str, Any]]:
    """
    Get user preferences (cached in Redis).

    Result is cached for up to ``_USER_PREFS_TTL`` seconds.  The cache is
    explicitly invalidated by ``invalidate_user_prefs_cache`` whenever
    preferences are written or deleted.

    Args:
        user_id: User ID
        cached: False reads the row itself and leaves the cache alone, for a
            read that must see the latest write even if invalidation failed.

    Returns:
        Preferences dict or None if not found
    """
    import json as _json
    from src.utils.cache.redis_cache import get_cache_client

    cache_key, epoch_key = _user_prefs_cache_keys(user_id)
    cache = get_cache_client()
    epoch = None
    if cached and cache.enabled and cache.client:
        try:
            hit, generation = await cache.client.mget([cache_key, epoch_key])
            epoch = int(generation or 0)
            # A worker on another shape version, as during a rollout, bumps the
            # epoch it shares with this one but deletes only its own key.
            if hit is not None and (entry := _json.loads(hit))["epoch"] == epoch:
                return entry["row"]
        except Exception:
            pass  # Without a generation, read Postgres but skip the cache fill.

    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("""
                SELECT
                    user_preference_id, user_id,
                    risk_preference, investment_preference,
                    agent_preference, other_preference, model_preference,
                    created_at, updated_at
                FROM user_preferences
                WHERE user_id = %s
            """, (user_id,))

            row = await cur.fetchone()
            result = dict(row) if row else None

    if epoch is not None:
        # A preference save that overtook this SELECT invalidated its result.
        await cache.set_many_fenced(
            [(cache_key, {"epoch": epoch, "row": result}, _USER_PREFS_TTL)],
            counter=(epoch_key, epoch, _USER_PREFS_TTL),
        )

    return result


async def read_feature_overrides(user_id: str) -> dict[str, Any]:
    """Read committed overrides so a failed cache invalidation cannot undo an opt-out."""
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            "SELECT other_preference -> 'feature_overrides' FROM user_preferences WHERE user_id = %s",
            (user_id,),
        )
        row = await cur.fetchone()
        return row[0] if row and isinstance(row[0], dict) else {}


async def users_with_feature_override(key: str) -> list[str]:
    """Everyone whose override turns ``key`` on."""
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            "SELECT user_id FROM user_preferences"
            " WHERE other_preference -> 'feature_overrides' -> %s = 'true'::jsonb"
            " ORDER BY user_id",
            (key,),
        )
        return [row[0] for row in await cur.fetchall()]


async def invalidate_user_prefs_cache(user_id: str) -> None:
    """Delete the cached ``get_user_preferences`` result so the next call hits the DB."""
    await _invalidate(_user_prefs_cache_keys(user_id), _USER_PREFS_TTL, "preferences", user_id)


async def _invalidate(keys: tuple[str, str], ttl: int, what: str, user_id: str) -> None:
    """Delete a cache entry and advance its generation, so no read a save
    overtook can put it back. Asks twice; a second failure is logged, not
    raised, since the write it follows has committed."""
    from src.utils.cache.redis_cache import get_cache_client

    cache = get_cache_client()
    if not cache.enabled or not cache.client:
        return
    key, epoch_key = keys
    for attempt in range(2):
        try:
            # A lost reply can mean the first bump committed. Advancing twice is
            # safe: readers only check whether the generation is unchanged.
            await cache.bump(epoch_key, ttl, also_delete=(key,))
            return
        except Exception as exc:
            if attempt:
                logger.error(
                    "Failed to invalidate %s after two attempts for user_id=%s (%s)",
                    what, user_id, type(exc).__name__,
                )


def _split_updates_and_deletes(data: Optional[Dict[str, Any]]) -> tuple[Dict[str, Any], list[str]]:
    """Split a patch into the keys it sets and the keys it deletes (value ``None``)."""
    if not data:
        return {}, []
    updates = {}
    deletes = []
    for key, value in data.items():
        if value is None:
            deletes.append(key)
        else:
            updates[key] = value
    return updates, deletes


def _mirror_moved_deletes(
    model_preference: Optional[Dict[str, Any]],
    other_preference: Optional[Dict[str, Any]],
) -> Optional[Dict[str, Any]]:
    """Clear a moved key out of the pre-move column when the model column clears it.

    The deep merge reads ``null`` as a delete rather than storing it, and
    ``get_model_preference`` reads ``other_preference`` underneath for exactly
    these keys, so a clear applied to one column alone is answered by the old
    value on the next read. Done here because every writer reaches this
    function, and one that forgot would resurrect a setting the user cleared.
    """
    deletes = {
        key: None
        for key, value in (model_preference or {}).items()
        if value is None and key in MOVED_MODEL_KEYS
    }
    if not deletes:
        return other_preference
    # An explicit value from the caller wins: it named the column outright.
    return {**deletes, **(other_preference or {})}


def _validate_model_shape(model_preference: Optional[Dict[str, Any]]) -> None:
    """Reject a ``profiles`` bag the merge cannot interpret.

    Enforced here rather than at the HTTP layer because other writers reach this
    function directly, and a shape error raised past them would surface as a 500
    where the same payload gets a 400 through the API.
    """
    profiles = (model_preference or {}).get("profiles")
    if profiles is None:
        return
    if not isinstance(profiles, dict):
        raise TuningError(
            "profiles",
            "model_preference.profiles must be a map of model name to settings",
        )
    for name, entry in profiles.items():
        if entry is not None and not isinstance(entry, dict):
            raise TuningError(
                "profiles",
                f"model_preference.profiles[{name}] must be an object or null",
            )


#: The JSONB preference columns, and whether a patch merges into nested objects.
#: Only ``model_preference`` does: its ``profiles`` bag is keyed by model name,
#: so a patch for one model has to leave the other models standing. The four
#: beside it are rewritten whole by their callers, which depend on a shallow
#: write to shrink a nested bag — ``other_preference.feature_overrides`` loses a
#: key exactly that way.
_PREF_COLUMNS: tuple[tuple[str, bool], ...] = (
    ("risk_preference", False),
    ("investment_preference", False),
    ("agent_preference", False),
    ("other_preference", False),
    ("model_preference", True),
)


def _insert_value(deep: bool) -> str:
    """The column's value on a fresh row. A deep column runs its patch through
    the merge so a ``null`` deletes rather than being stored literally."""
    return "jsonb_deep_merge('{}'::jsonb, %s::jsonb)" if deep else "%s::jsonb"


def _merge_clause(column: str, deep: bool) -> str:
    existing = f"COALESCE(user_preferences.{column}, '{{}}'::jsonb)"
    if deep:
        return f"{column} = jsonb_deep_merge({existing}, COALESCE(%s::jsonb, '{{}}'::jsonb))"
    return f"{column} = ({existing} - %s::text[]) || COALESCE(%s::jsonb, '{{}}'::jsonb)"


def _replace_clause(column: str, deep: bool) -> str:
    return f"{column} = CASE WHEN %s THEN {_insert_value(deep)} ELSE user_preferences.{column} END"


_SET_JOIN = ",\n                        "
_PREF_COLUMN_LIST = ", ".join(column for column, _ in _PREF_COLUMNS)
_PREF_INSERT_VALUES = ", ".join(_insert_value(deep) for _, deep in _PREF_COLUMNS)
_PREF_MERGE_SET = _SET_JOIN.join(_merge_clause(c, d) for c, d in _PREF_COLUMNS)
_PREF_REPLACE_SET = _SET_JOIN.join(_replace_clause(c, d) for c, d in _PREF_COLUMNS)
_PREF_RETURNING = (
    f"user_preference_id, user_id, {_PREF_COLUMN_LIST}, created_at, updated_at"
)


class PreferenceChanged(Exception):
    """A write expected keys of ``other_preference`` to hold values they no
    longer hold, so nothing was written."""

    def __init__(self, keys: list[str]):
        super().__init__(f"other_preference changed: {', '.join(keys)}")
        self.keys = keys


def _expectation_sql(expected: Dict[str, Any]) -> tuple[str, list[Any]]:
    """The update's guard: each named key still holds what the caller read.

    A stored JSON ``null`` reads as absent, as the merge never keeps one, so
    an expectation of ``None`` matches a missing key either way.
    """
    clauses = [
        "NULLIF(user_preferences.other_preference -> %s::text, 'null'::jsonb) IS NOT DISTINCT FROM %s::jsonb"
        for _ in expected
    ]
    params: list[Any] = []
    for key, value in expected.items():
        params.extend([key, None if value is None else Json(value)])
    return " AND ".join(clauses), params


async def upsert_user_preferences(
    user_id: str,
    risk_preference: Optional[Dict[str, Any]] = None,
    investment_preference: Optional[Dict[str, Any]] = None,
    agent_preference: Optional[Dict[str, Any]] = None,
    other_preference: Optional[Dict[str, Any]] = None,
    model_preference: Optional[Dict[str, Any]] = None,
    replace: bool = False,
    conn=None,
    expect_other_preference: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Create or update a user's preferences, merging each column that is passed.

    A ``None`` value deletes its key; under ``model_preference`` that holds at
    any depth, so ``{"profiles": {"m1": None}}`` drops one model's overrides and
    leaves its siblings, and clearing a key 034 moved clears its pre-move copy
    too. ``replace=True`` overwrites each provided column whole.

    ``expect_other_preference`` names keys with the value each held when the
    caller read it (``None`` = absent). The write lands only if all still do,
    checked by the statement that writes, else ``PreferenceChanged``: a key
    written whole from a stale read would otherwise drop another device's
    change, a revoked grant coming back among them.
    """
    _validate_model_shape(model_preference)
    other_preference = _mirror_moved_deletes(model_preference, other_preference)

    patches: dict[str, Optional[Dict[str, Any]]] = {
        "risk_preference": risk_preference,
        "investment_preference": investment_preference,
        "agent_preference": agent_preference,
        "other_preference": other_preference,
        "model_preference": model_preference,
    }

    insert_params: list[Any] = []
    set_params: list[Any] = []
    for column, deep in _PREF_COLUMNS:
        patch = patches[column]
        # A deep column keeps its nulls: the merge function reads them as
        # deletes, wherever they sit. A shallow one has them split off into the
        # ``- text[]`` its clause subtracts.
        value = patch if deep else _split_updates_and_deletes(patch)[0]
        insert_params.append(Json(value or {}))
        if replace:
            set_params.extend([patch is not None, Json(value or {})])
        elif deep:
            set_params.append(Json(patch) if patch else None)
        else:
            updates, deletes = _split_updates_and_deletes(patch)
            set_params.extend([deletes, Json(updates) if updates else None])

    row_params = [str(uuid4()), user_id, *insert_params]
    if expect_other_preference:
        # With no row every key is absent, so a fresh row is made only when
        # every expectation is None; an existing row goes to the update's guard.
        guard, guard_params = _expectation_sql(expect_other_preference)
        source = (
            f"SELECT %s::uuid, %s, {_PREF_INSERT_VALUES}, NOW(), NOW()\n"
            "        WHERE %s OR EXISTS (SELECT 1 FROM user_preferences WHERE user_id = %s)"
        )
        row_params += [
            all(v is None for v in expect_other_preference.values()),
            user_id,
        ]
        where = f"\n        WHERE {guard}"
    else:
        source = f"VALUES (%s, %s, {_PREF_INSERT_VALUES}, NOW(), NOW())"
        guard_params, where = [], ""

    sql = f"""
        INSERT INTO user_preferences (
            user_preference_id, user_id, {_PREF_COLUMN_LIST}, created_at, updated_at
        )
        {source}
        ON CONFLICT (user_id) DO UPDATE
        SET
                        {_PREF_REPLACE_SET if replace else _PREF_MERGE_SET},
                        updated_at = NOW(){where}
        RETURNING {_PREF_RETURNING}
    """

    async with get_db_connection(conn) as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await lock_user_profile(cur, user_id)
            await cur.execute(sql, [*row_params, *set_params, *guard_params])
            result = await cur.fetchone()
            if result is None:
                raise PreferenceChanged(sorted(expect_other_preference or {}))
            logger.info(f"[user_db] upsert_user_preferences user_id={user_id} replace={replace}")
            return dict(result)


async def lock_user_preferences(user_id: str, *, conn) -> Optional[Dict[str, Any]]:
    """Take the profile lock in the caller's transaction and read the row under it.

    For a write that acts on the value it replaces: the cached read can be
    stale, and a read before the lock can be overtaken by another write.
    """
    async with conn.cursor(row_factory=dict_row) as cur:
        await lock_user_profile(cur, user_id)
        await cur.execute(
            f"SELECT {_PREF_RETURNING} FROM user_preferences WHERE user_id = %s",
            (user_id,),
        )
        row = await cur.fetchone()
        return dict(row) if row else None


#: Model settings that live in ``other_preference``: the legacy copies of the
#: moved keys, and the model-adjacent keys that stay there by design (the web's
#: ``MODEL_PREF_KEYS`` names the same split).
_KEPT_MODEL_KEYS: frozenset[str] = frozenset(MOVED_MODEL_KEYS) | {
    "starred_models",
    "hidden_quick_access_models",
    "favorites_starred_only",
    "claude_code_plan_out",
    "search_provider",
    "search_depth",
}

#: Other settings a reset of the profile leaves alone, being no part of it.
_KEPT_KEYS: frozenset[str] = _KEPT_MODEL_KEYS | {"computer_readiness"}


async def delete_user_preferences(user_id: str) -> bool:
    """Reset the investing profile and agent settings. Keep model settings,
    how long computers stay up, all feature switches (including opt-outs and
    server grants), and the account setup stamp. Return whether a row existed.
    """
    async with get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await lock_user_profile(cur, user_id)
            await cur.execute(
                "DELETE FROM user_preferences WHERE user_id = %s"
                " RETURNING other_preference, model_preference",
                (user_id,),
            )
            deleted = cur.rowcount > 0
            row = await cur.fetchone() if deleted else None
            other = (row or {}).get("other_preference")
            other = other if isinstance(other, dict) else {}
            model = (row or {}).get("model_preference")
            model = model if isinstance(model, dict) else {}
            overrides = other.get("feature_overrides")
            saved: dict[str, Any] = {k: v for k, v in other.items() if k in _KEPT_KEYS}
            if isinstance(overrides, dict) and overrides:
                saved["feature_overrides"] = overrides
            if other.get(ACCOUNT_SETUP_KEY) is not None:
                saved[ACCOUNT_SETUP_KEY] = other[ACCOUNT_SETUP_KEY]
            if saved or model:
                await cur.execute(
                    "INSERT INTO user_preferences (user_id, other_preference, model_preference)"
                    " VALUES (%s, %s, %s)",
                    (user_id, Json(saved), Json(model)),
                )
            logger.info(f"[user_db] delete_user_preferences user_id={user_id} deleted={deleted}")
            return deleted


async def get_user_with_preferences(user_id: str) -> Optional[Dict[str, Any]]:
    """
    Get user with their preferences in a single query.

    Args:
        user_id: User ID

    Returns:
        Dict with 'user' and 'preferences' keys, or None if user not found
    """
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("""
                SELECT
                    u.user_id, u.email, u.name, u.avatar_url, u.timezone, u.locale,
                    u.onboarding_completed,
                    COALESCE(u.personalization_completed, FALSE) AS personalization_completed,
                    u.auth_provider, u.computer_choice,
                    u.created_at, u.updated_at, u.last_login_at,
                    """ + _gate_cols("u") + """,
                    p.user_preference_id, p.risk_preference, p.investment_preference,
                    p.agent_preference, p.other_preference, p.model_preference,
                    p.created_at as pref_created_at, p.updated_at as pref_updated_at
                FROM users u
                LEFT JOIN user_preferences p ON u.user_id = p.user_id
                WHERE u.user_id = %s
            """, (user_id,))

            result = await cur.fetchone()
            if not result:
                return None

            # Split into user and preferences
            user = {
                'user_id': result['user_id'],
                'email': result['email'],
                'name': result['name'],
                'avatar_url': result['avatar_url'],
                'timezone': result['timezone'],
                'locale': result['locale'],
                'onboarding_completed': result['onboarding_completed'],
                'personalization_completed': result['personalization_completed'],
                'has_api_key': result['has_api_key'],
                'has_oauth_token': result['has_oauth_token'],
                'auth_provider': result['auth_provider'],
                'computer_choice': result['computer_choice'],
                'created_at': result['created_at'],
                'updated_at': result['updated_at'],
                'last_login_at': result['last_login_at'],
            }

            preferences = None
            if result['user_preference_id']:
                preferences = {
                    'user_preference_id': result['user_preference_id'],
                    'user_id': result['user_id'],
                    'risk_preference': result['risk_preference'],
                    'investment_preference': result['investment_preference'],
                    'agent_preference': result['agent_preference'],
                    'other_preference': result['other_preference'],
                    'model_preference': result['model_preference'],
                    'created_at': result['pref_created_at'],
                    'updated_at': result['pref_updated_at'],
                }

            return {'user': user, 'preferences': preferences}


# ==================== Profile for the prompt ====================
#
# Here rather than beside the prompt that reads it: every writer of these
# rows drops the cache, the profile files' saves among them, and those are
# imported by the agent package the prompt lives in.

_USER_PROFILE_TTL = 86400  # 24h, kept fresh by explicit invalidation

# Cached-shape version, part of the key so a bump retires every entry the
# previous shape wrote. Bump it whenever the dict below changes keys: a
# migration can move preference data in raw SQL, under no application write
# path, and nothing invalidates a profile cached before it ran.
_USER_PROFILE_SHAPE = 2


def _user_profile_cache_keys(user_id: str) -> tuple[str, str]:
    """The entry and the generation that fences its fill. The entry holds the
    bare profile, which workers of an earlier release read and delete too."""
    return f"user_profile_prompt:v{_USER_PROFILE_SHAPE}:{user_id}", f"user_profile_epoch:{user_id}"


async def get_user_profile_for_prompt(user_id: str) -> Optional[Dict[str, Any]]:
    """Fetch user profile for system prompt injection, cached in Redis for up to ``_USER_PROFILE_TTL`` seconds.

    Explicitly invalidated by ``invalidate_user_profile_cache`` on profile/preferences updates.
    Returns None on DB error; callers silently omit the profile block.
    """
    import json as _json
    from src.utils.cache.redis_cache import get_cache_client

    cache_key, epoch_key = _user_profile_cache_keys(user_id)
    cache = get_cache_client()
    epoch = None
    if cache.enabled and cache.client:
        try:
            cached, generation = await cache.client.mget([cache_key, epoch_key])
            epoch = int(generation or 0)
            if cached is not None:
                return _json.loads(cached)
        except Exception:
            pass  # Without a generation, read Postgres but skip the cache fill.

    profile = None
    try:
        result = await get_user_with_preferences(user_id)
        if result:
            user = result.get("user", {})
            preferences = result.get("preferences", {}) or {}
            profile = {
                "name": user.get("name"),
                "timezone": user.get("timezone"),
                "locale": user.get("locale"),
                "agent_preference": preferences.get("agent_preference"),
                # Only the structured keys: the free-text ones written before
                # them stay in the profile file, where the agent reads them
                # when it needs them, rather than in every turn's prompt.
                "investment_profile": structured_preferences(preferences),
            }
    except Exception as e:
        logger.warning(f"Failed to fetch user profile for {user_id}: {e}")
        return None

    if epoch is not None:
        await cache.set_many_fenced(
            [(cache_key, profile, _USER_PROFILE_TTL)],
            counter=(epoch_key, epoch, _USER_PROFILE_TTL),
        )
    return profile


async def invalidate_user_profile_cache(user_id: str) -> None:
    """Delete the cached ``get_user_profile_for_prompt`` result."""
    await _invalidate(_user_profile_cache_keys(user_id), _USER_PROFILE_TTL, "profile", user_id)


async def names_of(user_ids: list[str]) -> dict[str, Optional[str]]:
    """Display names by id, for people named as senders or starters."""
    if not user_ids:
        return {}
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            "SELECT user_id, name FROM users WHERE user_id = ANY(%s)", (list(user_ids),)
        )
        return {r[0]: r[1] for r in await cur.fetchall()}


async def avatars_of(user_ids: list[str]) -> dict[str, Optional[str]]:
    """Avatar URLs by id, for people another service names."""
    if not user_ids:
        return {}
    async with get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            "SELECT user_id, avatar_url FROM users WHERE user_id = ANY(%s)", (list(user_ids),)
        )
        return {r[0]: r[1] for r in await cur.fetchall()}


async def user_by_email(email: str) -> Optional[dict[str, Any]]:
    """The one person an address names; a shared workspace's holder is not
    one."""
    async with get_db_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT user_id, name, email FROM users WHERE lower(email) = lower(%s) "
            f"AND user_id NOT LIKE '{HOLDER_PREFIX}%%' ORDER BY created_at LIMIT 2",
            (email.strip(),),
        )
        rows = await cur.fetchall()
    # Two accounts under one address cannot be told apart by it.
    return dict(rows[0]) if len(rows) == 1 else None


#: A column holding no character but whitespace, or none at all.
_BLANK = "COALESCE({0}, '') !~ '\\S'"


async def fill_profile(
    user_id: str,
    *,
    auth_provider: str,
    name: str | None,
    avatar_url: str | None,
    email: str | None = None,
    conn=None,
) -> bool | None:
    """Set the name, picture and email given, each only where the row has
    none (NULL or blank), so a value already there is never replaced, on a
    row recorded under ``auth_provider``; whether the row changed. False for
    no row, and None, writing nothing, for a row recorded under another
    provider or none (``src.server.services.account_providers``). ``conn``
    is a connection of the caller's to write on.

    The cached profile the agent's prompt reads the name from is dropped
    whenever the row is under ``auth_provider``, changed or not, so a call
    repeated after one cut short before its drop still drops it. On a
    ``conn`` in a transaction of the caller's, that is before the caller's
    commit.
    """
    columns = {"name": name, "avatar_url": avatar_url, "email": email}
    sets = ",\n".join(
        f"{c} = CASE WHEN {_BLANK.format(c)} THEN COALESCE(%({c})s, {c}) ELSE {c} END"
        for c in columns
    )
    wanted = " OR ".join(
        f"(%({c})s::text IS NOT NULL AND {_BLANK.format(c)})" for c in columns
    )
    # One statement: the provider is checked by the write itself, and the
    # row read beside it only says why nothing was written.
    async with get_db_connection(conn) as conn, conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            f"""
            WITH filled AS (
                UPDATE users SET {sets}, updated_at = NOW()
                WHERE user_id = %(user_id)s
                  AND auth_provider = %(auth_provider)s
                  AND ({wanted})
                RETURNING 1
            )
            SELECT
                EXISTS (SELECT 1 FROM filled),
                EXISTS (SELECT 1 FROM users WHERE user_id = %(user_id)s),
                EXISTS (
                    SELECT 1 FROM users
                    WHERE user_id = %(user_id)s AND auth_provider = %(auth_provider)s
                )
            """,
            {"user_id": user_id, "auth_provider": auth_provider, **columns},
        )
        changed, found, owned = await cur.fetchone()
    if found and not owned:
        return None
    if owned:
        await invalidate_user_profile_cache(user_id)
    return changed
