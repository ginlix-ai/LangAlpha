"""
Tests for src/server/database/user.py

Verifies user CRUD, upsert, preferences, and get_user_with_preferences.
"""

import json
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


# ---------------------------------------------------------------------------
# Fixture: patch get_db_connection at the user module's import location
# ---------------------------------------------------------------------------

@pytest.fixture
def mock_cursor():
    """AsyncMock cursor with execute/fetchone/fetchall."""
    cursor = AsyncMock()
    cursor.execute = AsyncMock()
    cursor.fetchone = AsyncMock(return_value=None)
    cursor.fetchall = AsyncMock(return_value=[])
    cursor.rowcount = 0
    return cursor


@pytest.fixture
def mock_connection(mock_cursor):
    conn = AsyncMock()

    @asynccontextmanager
    async def _cursor_cm(**kwargs):
        yield mock_cursor

    conn.cursor = _cursor_cm
    @asynccontextmanager
    async def _transaction_cm():
        yield

    conn.transaction = _transaction_cm
    return conn


@pytest.fixture
def user_mock_db(mock_connection):
    """Patch get_db_connection in the user module (its import location)."""

    @asynccontextmanager
    async def _fake():
        yield mock_connection

    with patch(
        "src.server.database.user.get_db_connection",
        new=_fake,
    ):
        yield mock_connection


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _user_row(user_id="user-1", **overrides):
    now = datetime.now(timezone.utc)
    row = {
        "user_id": user_id,
        "email": "test@example.com",
        "name": "Test User",
        "avatar_url": None,
        "timezone": "UTC",
        "locale": "en-US",
        "onboarding_completed": False,
        "personalization_completed": False,
        "has_api_key": False,
        "auth_provider": None,
        "created_at": now,
        "updated_at": now,
        "last_login_at": None,
    }
    row.update(overrides)
    return row


def _prefs_row(user_id="user-1", **overrides):
    now = datetime.now(timezone.utc)
    row = {
        "user_preference_id": str(uuid.uuid4()),
        "user_id": user_id,
        "risk_preference": {},
        "investment_preference": {},
        "agent_preference": {},
        "other_preference": {},
        "created_at": now,
        "updated_at": now,
    }
    row.update(overrides)
    return row


# ===========================================================================
# Tests
# ===========================================================================


@pytest.mark.asyncio
async def test_get_user_found(user_mock_db, mock_cursor):
    """get_user returns user dict when found."""
    from src.server.database.user import get_user

    row = _user_row()
    mock_cursor.fetchone.return_value = row

    result = await get_user("user-1")

    assert result is not None
    assert result["user_id"] == "user-1"
    sql = mock_cursor.execute.call_args[0][0]
    assert "FROM users" in sql
    assert "WHERE user_id = %s" in sql


@pytest.mark.asyncio
async def test_get_user_not_found(user_mock_db, mock_cursor):
    """get_user returns None when user does not exist."""
    from src.server.database.user import get_user

    mock_cursor.fetchone.return_value = None

    result = await get_user("nonexistent")
    assert result is None


@pytest.mark.asyncio
async def test_create_user(user_mock_db, mock_cursor):
    """create_user inserts a new user and creates preferences row."""
    from src.server.database.user import create_user

    row = _user_row()
    # First fetchone: check existing (None); second: INSERT RETURNING
    mock_cursor.fetchone.side_effect = [None, row]

    result = await create_user("user-1", email="test@example.com", name="Test User")

    assert result["user_id"] == "user-1"
    # Verify at least 3 execute calls: check existing, insert user, insert prefs
    assert mock_cursor.execute.await_count >= 3


@pytest.mark.asyncio
async def test_create_user_already_exists(user_mock_db, mock_cursor):
    """create_user raises ValueError when user already exists."""
    from src.server.database.user import create_user

    mock_cursor.fetchone.return_value = {"user_id": "user-1"}

    with pytest.raises(ValueError, match="already exists"):
        await create_user("user-1")


@pytest.mark.asyncio
async def test_upsert_user(user_mock_db, mock_cursor):
    """upsert_user uses ON CONFLICT DO UPDATE and returns user dict."""
    from src.server.database.user import upsert_user

    row = _user_row()
    mock_cursor.fetchone.return_value = row

    result = await upsert_user("user-1", email="test@example.com")

    assert result["user_id"] == "user-1"
    sql = mock_cursor.execute.call_args[0][0]
    assert "ON CONFLICT" in sql


@pytest.mark.asyncio
async def test_claim_legacy_user_matches_only_one_untouched_pre_sign_in_row(
    user_mock_db, mock_cursor
):
    """The claim re-keys a row by email only when it predates verified
    sign-in, no sign-in has touched it, and the address names no other such
    row; it stamps the row so it never matches again. Real-row behaviour is
    pinned in tests/integration/test_user_crud.py."""
    from src.server.database.user import SIGNED_SIGN_IN_SINCE, claim_legacy_user

    mock_cursor.fetchone.return_value = _user_row(
        "new-uuid", email="legacy@example.com", legacy_id="old-uuid"
    )

    result = await claim_legacy_user("legacy@example.com", "new-uuid", "google")

    assert result["user_id"] == "new-uuid"
    assert "legacy_id" not in result
    sql, params = mock_cursor.execute.call_args[0]
    assert "lower(email) = lower(%(email)s)" in sql
    assert "created_at < %(since)s::timestamptz" in sql
    assert "(SELECT count(*) FROM candidates) = 1" in sql
    assert "auth_provider IS NULL" in sql
    assert "last_login_at IS NULL" in sql
    assert "last_login_at = NOW()" in sql
    assert params == {
        "email": "legacy@example.com",
        "user_id": "new-uuid",
        "auth_provider": "google",
        "since": SIGNED_SIGN_IN_SINCE,
    }


@pytest.mark.asyncio
async def test_claim_legacy_user_not_found(user_mock_db, mock_cursor):
    from src.server.database.user import claim_legacy_user

    mock_cursor.fetchone.return_value = None

    assert await claim_legacy_user("missing@example.com", "new-uuid") is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("found", "logged"),
    [
        ({"rows": 0, "claimable": 0}, None),
        ({"rows": 1, "claimable": 0}, "made or used by a signed-in account"),
        ({"rows": 3, "claimable": 2}, "2 rows made before signed sign-in"),
    ],
)
async def test_claim_legacy_user_logs_rows_it_leaves(
    user_mock_db, mock_cursor, caplog, monkeypatch, found, logged
):
    from src.server.database.user import claim_legacy_user

    monkeypatch.setattr("src.utils.refusals._seen", {})
    mock_cursor.fetchone.side_effect = [None, found]

    assert await claim_legacy_user("someone@example.com", "new-uuid") is None
    lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith("[guard:")]
    if logged is None:
        assert lines == []
    else:
        (line,) = lines
        assert line.startswith("[guard:users.legacy_claim]")
        assert logged in line and "new-uuid" in line and "someone@" not in line


@pytest.mark.asyncio
async def test_get_user_preferences(user_mock_db, mock_cursor):
    """get_user_preferences returns preferences dict."""
    from src.server.database.user import get_user_preferences

    row = _prefs_row()
    mock_cursor.fetchone.return_value = row

    result = await get_user_preferences("user-1")

    assert result is not None
    assert result["user_id"] == "user-1"
    sql = mock_cursor.execute.call_args[0][0]
    assert "FROM user_preferences" in sql


@pytest.mark.asyncio
async def test_get_user_preferences_not_found(user_mock_db, mock_cursor):
    """get_user_preferences returns None when no preferences exist."""
    from src.server.database.user import get_user_preferences

    mock_cursor.fetchone.return_value = None

    result = await get_user_preferences("user-1")
    assert result is None


@pytest.mark.asyncio
async def test_get_user_with_preferences(user_mock_db, mock_cursor):
    """get_user_with_preferences returns combined user + preferences dict."""
    from src.server.database.user import get_user_with_preferences

    now = datetime.now(timezone.utc)
    combined_row = {
        "user_id": "user-1",
        "email": "test@example.com",
        "name": "Test",
        "avatar_url": None,
        "timezone": "UTC",
        "locale": "en-US",
        "onboarding_completed": False,
        "personalization_completed": False,
        "has_api_key": False,
        "has_oauth_token": False,
        "auth_provider": None,
        "computer_choice": None,
        "created_at": now,
        "updated_at": now,
        "last_login_at": None,
        "user_preference_id": "pref-1",
        "risk_preference": {"level": "high"},
        "investment_preference": {},
        "agent_preference": {},
        "other_preference": {},
        "model_preference": {},
        "pref_created_at": now,
        "pref_updated_at": now,
    }
    mock_cursor.fetchone.return_value = combined_row

    result = await get_user_with_preferences("user-1")

    assert result is not None
    assert "user" in result
    assert "preferences" in result
    assert result["user"]["user_id"] == "user-1"
    assert result["preferences"]["risk_preference"] == {"level": "high"}


@pytest.mark.asyncio
async def test_get_user_with_preferences_no_prefs(user_mock_db, mock_cursor):
    """get_user_with_preferences returns None preferences when no prefs row."""
    from src.server.database.user import get_user_with_preferences

    now = datetime.now(timezone.utc)
    combined_row = {
        "user_id": "user-1",
        "email": "test@example.com",
        "name": "Test",
        "avatar_url": None,
        "timezone": "UTC",
        "locale": "en-US",
        "onboarding_completed": False,
        "personalization_completed": False,
        "has_api_key": False,
        "has_oauth_token": False,
        "auth_provider": None,
        "computer_choice": None,
        "created_at": now,
        "updated_at": now,
        "last_login_at": None,
        "user_preference_id": None,  # No preferences
        "risk_preference": None,
        "investment_preference": None,
        "agent_preference": None,
        "other_preference": None,
        "pref_created_at": None,
        "pref_updated_at": None,
    }
    mock_cursor.fetchone.return_value = combined_row

    result = await get_user_with_preferences("user-1")

    assert result is not None
    assert result["preferences"] is None


@pytest.mark.asyncio
async def test_get_user_with_preferences_user_not_found(user_mock_db, mock_cursor):
    """get_user_with_preferences returns None when user does not exist."""
    from src.server.database.user import get_user_with_preferences

    mock_cursor.fetchone.return_value = None

    result = await get_user_with_preferences("nonexistent")
    assert result is None


@pytest.mark.asyncio
async def test_delete_user_preferences(user_mock_db, mock_cursor):
    """delete_user_preferences deletes row and returns True."""
    from src.server.database.user import delete_user_preferences

    mock_cursor.rowcount = 1

    result = await delete_user_preferences("user-1")

    assert result is True
    sql = mock_cursor.execute.call_args[0][0]
    assert "DELETE FROM user_preferences" in sql


@pytest.mark.asyncio
async def test_delete_user_preferences_keeps_all_feature_switches(user_mock_db, mock_cursor):
    """A reset preserves opt-ins, opt-outs and server grants."""
    from src.server.database.user import delete_user_preferences

    mock_cursor.rowcount = 1
    overrides = {"org_connectors": True, "market_watch": True, "finder_sync": False, "browser": False, "bots": False}
    mock_cursor.fetchone.return_value = {
        "other_preference": {"theme": "dark", "feature_overrides": overrides},
    }

    assert await delete_user_preferences("user-1") is True
    sql, params = mock_cursor.execute.call_args[0]
    assert "INSERT INTO user_preferences" in sql
    assert params[0] == "user-1"
    assert params[1].obj == {"feature_overrides": overrides}
    assert params[2].obj == {}


@pytest.mark.asyncio
async def test_delete_user_preferences_keeps_model_settings(user_mock_db, mock_cursor):
    """Reset clears the investing profile, never the models turns run on."""
    from src.server.database.user import delete_user_preferences

    mock_cursor.rowcount = 1
    model = {"preferred_model": "deepseek-flash", "custom_providers": [{"name": "mine"}]}
    mock_cursor.fetchone.return_value = {
        "other_preference": {
            "theme": "dark",
            "starred_models": ["deepseek-flash"],
            "claude_code_plan_out": "credits",
            "search_provider": "tavily",
            "preferred_background_model": "legacy-copy",
        },
        "model_preference": model,
    }

    assert await delete_user_preferences("user-1") is True
    sql, params = mock_cursor.execute.call_args[0]
    assert "INSERT INTO user_preferences" in sql
    assert params[1].obj == {
        "starred_models": ["deepseek-flash"],
        "claude_code_plan_out": "credits",
        "search_provider": "tavily",
        "preferred_background_model": "legacy-copy",
    }
    assert params[2].obj == model


@pytest.mark.asyncio
async def test_delete_user_preferences_writes_nothing_back_without_a_kept_override(user_mock_db, mock_cursor):
    from src.server.database.user import delete_user_preferences

    mock_cursor.rowcount = 1
    mock_cursor.fetchone.return_value = {"other_preference": {"feature_overrides": {}}}

    await delete_user_preferences("user-1")
    assert "DELETE FROM user_preferences" in mock_cursor.execute.call_args[0][0]


@pytest.mark.asyncio
async def test_delete_user_preferences_not_found(user_mock_db, mock_cursor):
    """delete_user_preferences returns False when no row exists."""
    from src.server.database.user import delete_user_preferences

    mock_cursor.rowcount = 0

    result = await delete_user_preferences("user-1")
    assert result is False


# ===========================================================================
# get_user_preferences cache behavior
# ===========================================================================


def _make_cache(enabled=True, get_return=None):
    """Simulate a preference read at generation 7."""
    cache = MagicMock()
    cache.enabled = enabled
    cache.client = AsyncMock()
    cache.client.mget = AsyncMock(return_value=[get_return, b"7"])
    cache.set_many_fenced = AsyncMock()
    cache.bump = AsyncMock()
    return cache


@pytest.mark.asyncio
async def test_get_user_preferences_cache_hit():
    """Cache returns JSON bytes -> parsed dict returned without DB call."""
    prefs = _prefs_row()
    cache = _make_cache(get_return=json.dumps({"epoch": 7, "row": prefs}, default=str).encode())

    cursor = AsyncMock()
    cursor.execute = AsyncMock()
    conn = AsyncMock()

    @asynccontextmanager
    async def _cursor_cm(**kwargs):
        yield cursor

    conn.cursor = _cursor_cm

    @asynccontextmanager
    async def _fake_db():
        yield conn

    with patch(
        "src.utils.cache.redis_cache.get_cache_client", return_value=cache
    ), patch(
        "src.server.database.user.get_db_connection", new=_fake_db
    ):
        from src.server.database.user import get_user_preferences

        result = await get_user_preferences("user-1")

    assert result is not None
    assert result["user_id"] == "user-1"
    cache.client.mget.assert_awaited_once_with(["user_prefs:v5:user-1", "user_prefs_epoch:user-1"])
    # DB should NOT have been called
    cursor.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_get_user_preferences_cache_miss():
    """A fill can only publish under the generation read before the query."""
    cache = _make_cache(get_return=None)
    prefs = _prefs_row()

    cursor = AsyncMock()
    cursor.execute = AsyncMock()
    cursor.fetchone = AsyncMock(return_value=prefs)
    conn = AsyncMock()

    @asynccontextmanager
    async def _cursor_cm(**kwargs):
        yield cursor

    conn.cursor = _cursor_cm

    @asynccontextmanager
    async def _fake_db():
        yield conn

    with patch(
        "src.utils.cache.redis_cache.get_cache_client", return_value=cache
    ), patch(
        "src.server.database.user.get_db_connection", new=_fake_db
    ):
        from src.server.database.user import get_user_preferences

        result = await get_user_preferences("user-1")

    assert result is not None
    assert result["user_id"] == "user-1"
    # DB was queried
    cursor.execute.assert_awaited_once()
    cache.set_many_fenced.assert_awaited_once_with(
        [("user_prefs:v5:user-1", {"epoch": 7, "row": prefs}, 86400)],
        counter=("user_prefs_epoch:user-1", 7, 86400),
    )


@pytest.mark.asyncio
async def test_an_entry_from_before_the_last_save_is_read_again(user_mock_db, mock_cursor):
    """A worker on another shape version bumps the shared epoch and leaves this
    version's key, so an entry counts only under the epoch it was read at."""
    from src.server.database.user import get_user_preferences

    cache = _make_cache(get_return=json.dumps({"epoch": 6, "row": {"user_id": "stale"}}).encode())
    mock_cursor.fetchone.return_value = _prefs_row()
    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        assert (await get_user_preferences("user-1"))["user_id"] == "user-1"
    cache.set_many_fenced.assert_awaited_once()


@pytest.mark.asyncio
async def test_failed_generation_read_skips_fill(user_mock_db, mock_cursor):
    from src.server.database.user import get_user_preferences

    cache = _make_cache()
    cache.client.mget.side_effect = ConnectionError()
    mock_cursor.fetchone.return_value = _prefs_row()
    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        assert (await get_user_preferences("user-1"))["user_id"] == "user-1"
    cache.set_many_fenced.assert_not_awaited()


@pytest.mark.asyncio
async def test_get_user_preferences_uncached_reads_the_row_and_leaves_the_cache_alone():
    """A read that must see the latest write skips a stale cached copy and never writes one."""
    cache = _make_cache(get_return=json.dumps({"user_id": "stale"}).encode())
    cursor = AsyncMock()
    cursor.fetchone = AsyncMock(return_value=_prefs_row())
    conn = AsyncMock()

    @asynccontextmanager
    async def _cursor_cm(**kwargs):
        yield cursor

    conn.cursor = _cursor_cm

    @asynccontextmanager
    async def _fake_db():
        yield conn

    with patch(
        "src.utils.cache.redis_cache.get_cache_client", return_value=cache
    ), patch(
        "src.server.database.user.get_db_connection", new=_fake_db
    ):
        from src.server.database.user import get_user_preferences

        result = await get_user_preferences("user-1", cached=False)

    assert result["user_id"] == "user-1"
    cache.client.mget.assert_not_awaited()
    cache.set_many_fenced.assert_not_awaited()


@pytest.mark.asyncio
async def test_invalidate_user_prefs_cache():
    """invalidate_user_prefs_cache deletes the correct cache key."""
    cache = _make_cache()

    with patch(
        "src.utils.cache.redis_cache.get_cache_client", return_value=cache
    ):
        from src.server.database.user import invalidate_user_prefs_cache

        await invalidate_user_prefs_cache("user1")

    cache.bump.assert_awaited_once_with("user_prefs_epoch:user1", 86400, also_delete=("user_prefs:v5:user1",))


@pytest.mark.asyncio
@pytest.mark.parametrize("retry_fails", [False, True])
async def test_preference_invalidation_retries_once_after_commit(retry_fails, caplog):
    from src.server.database.user import invalidate_user_prefs_cache

    cache = _make_cache()
    cache.bump.side_effect = [ConnectionError(), TimeoutError() if retry_fails else 2]
    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        await invalidate_user_prefs_cache("user1")

    first, retry = cache.bump.await_args_list
    assert first == retry
    errors = [r for r in caplog.records if r.levelname == "ERROR" and r.name == "src.server.database.user"]
    if retry_fails:
        assert len(errors) == 1
        assert "Failed to invalidate preferences" in errors[0].message
    else:
        assert not errors
