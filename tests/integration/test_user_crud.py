"""Integration tests for user CRUD and preferences against real PostgreSQL."""

from __future__ import annotations

from uuid import uuid4

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


class TestCreateUser:
    """Test user creation flows."""

    async def test_create_user(self, patched_get_db_connection):
        from src.server.database.user import create_user

        user = await create_user(
            user_id="user-create-test",
            email="alice@example.com",
            name="Alice",
        )

        assert user["user_id"] == "user-create-test"
        assert user["email"] == "alice@example.com"
        assert user["name"] == "Alice"
        assert user["onboarding_completed"] is False
        assert user["created_at"] is not None

    async def test_create_user_duplicate_raises(self, patched_get_db_connection):
        from src.server.database.user import create_user

        await create_user(user_id="dup-user", email="dup@example.com")

        with pytest.raises(ValueError, match="already exists"):
            await create_user(user_id="dup-user", email="dup2@example.com")

    async def test_create_user_from_auth_idempotent(
        self, patched_get_db_connection
    ):
        from src.server.database.user import create_user_from_auth, get_user

        # First call creates
        user1 = await create_user_from_auth(
            user_id="auth-user-1",
            email="auth@example.com",
            name="Auth User",
            auth_provider="google",
        )
        assert user1["auth_provider"] == "google"

        # Second call is idempotent upsert
        user2 = await create_user_from_auth(
            user_id="auth-user-1",
            email="auth-updated@example.com",
            name="Auth User v2",
            auth_provider="github",  # should NOT overwrite existing provider
        )

        # Email should be updated, auth_provider should remain google (COALESCE logic)
        assert user2["email"] == "auth-updated@example.com"
        assert user2["auth_provider"] == "google"


class TestGetUser:
    """Test user retrieval."""

    async def test_get_user_exists(self, seed_user, patched_get_db_connection):
        from src.server.database.user import get_user

        user = await get_user(seed_user["user_id"])
        assert user is not None
        assert user["email"] == "test@example.com"

    async def test_get_user_not_found(self, patched_get_db_connection):
        from src.server.database.user import get_user

        user = await get_user("nonexistent-user-id")
        assert user is None


class TestUpdateUser:
    """Test user update operations."""

    async def test_update_user_fields(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.user import update_user

        updated = await update_user(
            user_id=seed_user["user_id"],
            name="Updated Name",
            timezone="America/New_York",
            locale="en-US",
        )

        assert updated is not None
        assert updated["name"] == "Updated Name"
        assert updated["timezone"] == "America/New_York"
        assert updated["locale"] == "en-US"
        # Email should be unchanged
        assert updated["email"] == "test@example.com"

    async def test_update_onboarding_completed(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.user import update_user

        updated = await update_user(
            user_id=seed_user["user_id"],
            onboarding_completed=True,
        )

        assert updated is not None
        assert updated["onboarding_completed"] is True

    async def test_upsert_user_creates_if_missing(
        self, patched_get_db_connection
    ):
        from src.server.database.user import get_user, upsert_user

        result = await upsert_user(
            user_id="upsert-new-user",
            email="upsert@example.com",
            name="Upsert User",
        )

        assert result["user_id"] == "upsert-new-user"
        assert result["email"] == "upsert@example.com"

        # Should be retrievable
        fetched = await get_user("upsert-new-user")
        assert fetched is not None

    async def test_upsert_user_updates_if_exists(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.user import upsert_user

        result = await upsert_user(
            user_id=seed_user["user_id"],
            name="Upserted Name",
        )

        assert result["name"] == "Upserted Name"
        # Email should be preserved (COALESCE)
        assert result["email"] == "test@example.com"


class TestUserPreferences:
    """Test user preferences CRUD."""

    async def test_get_preferences_created_with_user(
        self, seed_user, patched_get_db_connection
    ):
        """create_user auto-creates a preferences row."""
        from src.server.database.user import get_user_preferences

        prefs = await get_user_preferences(seed_user["user_id"])
        assert prefs is not None
        assert prefs["user_id"] == seed_user["user_id"]

    async def test_upsert_preferences_merge(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.user import (
            get_user_preferences,
            upsert_user_preferences,
        )

        # Set initial preferences
        result = await upsert_user_preferences(
            user_id=seed_user["user_id"],
            agent_preference={"default_model": "claude-sonnet"},
        )
        assert result["agent_preference"]["default_model"] == "claude-sonnet"

        # Merge additional field
        result2 = await upsert_user_preferences(
            user_id=seed_user["user_id"],
            agent_preference={"temperature": 0.7},
        )

        # Both fields should be present after merge
        assert result2["agent_preference"]["default_model"] == "claude-sonnet"
        assert result2["agent_preference"]["temperature"] == 0.7

    async def test_upsert_preferences_replace(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.user import upsert_user_preferences

        # Set initial
        await upsert_user_preferences(
            user_id=seed_user["user_id"],
            risk_preference={"risk_level": "high", "notes": "aggressive"},
        )

        # Replace mode: only the new value should remain
        result = await upsert_user_preferences(
            user_id=seed_user["user_id"],
            risk_preference={"risk_level": "low"},
            replace=True,
        )

        assert result["risk_preference"] == {"risk_level": "low"}

    async def test_delete_preferences(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.user import (
            delete_user_preferences,
            get_user_preferences,
        )

        deleted = await delete_user_preferences(seed_user["user_id"])
        assert deleted is True

        prefs = await get_user_preferences(seed_user["user_id"])
        assert prefs is None

    async def test_get_user_with_preferences(
        self, seed_user, patched_get_db_connection
    ):
        from src.server.database.user import (
            get_user_with_preferences,
            upsert_user_preferences,
        )

        await upsert_user_preferences(
            user_id=seed_user["user_id"],
            investment_preference={"sectors": ["tech", "healthcare"]},
        )

        result = await get_user_with_preferences(seed_user["user_id"])
        assert result is not None
        assert result["user"]["email"] == "test@example.com"
        assert result["preferences"] is not None
        assert result["preferences"]["investment_preference"]["sectors"] == [
            "tech",
            "healthcare",
        ]


class TestClaimLegacyUser:
    """The auth-sync claim of a pre-sign-in row, against real rows."""

    LEGACY_EMAIL = "legacy@example.com"
    CALLER = "9b2f4c1e-3a7d-4e6b-8c0f-5d1a2b3c4d5e"
    BEFORE = "2026-01-25T12:00:00Z"

    @staticmethod
    async def _insert(conn_factory, user_id, email, created_at=None, **cols):
        columns = {"user_id": user_id, "email": email, **cols}
        if created_at is not None:
            columns["created_at"] = created_at
        names = ", ".join(columns)
        marks = ", ".join(["%s"] * len(columns))
        async with conn_factory() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"INSERT INTO users ({names}) VALUES ({marks})",
                    tuple(columns.values()),
                )

    async def test_claims_an_untouched_pre_sign_in_row_once(
        self, patched_get_db_connection, cleanup_tables
    ):
        from src.server.database.user import claim_legacy_user, get_user

        old_id = "2d7c9a10-55e1-4b8e-9f3a-6c4b1e0d2a77"
        await self._insert(patched_get_db_connection, old_id, self.LEGACY_EMAIL, self.BEFORE)

        claimed = await claim_legacy_user(self.LEGACY_EMAIL, self.CALLER, "google")

        assert claimed["user_id"] == self.CALLER
        assert claimed["auth_provider"] == "google"
        assert claimed["last_login_at"] is not None
        assert await get_user(old_id) is None

        # Claimed once, it is no longer legacy: the same email claims nothing.
        assert await claim_legacy_user(self.LEGACY_EMAIL, str(uuid4()), "google") is None
        assert (await get_user(self.CALLER))["email"] == self.LEGACY_EMAIL

    async def test_matches_the_address_in_any_case(
        self, patched_get_db_connection, cleanup_tables
    ):
        from src.server.database.user import claim_legacy_user

        await self._insert(
            patched_get_db_connection, "Legacy@Example.com", "Legacy@Example.com", self.BEFORE
        )

        claimed = await claim_legacy_user(self.LEGACY_EMAIL, self.CALLER)

        assert claimed["user_id"] == self.CALLER
        assert claimed["email"] == self.LEGACY_EMAIL

    async def test_claims_nothing_when_the_address_names_two_rows(
        self, patched_get_db_connection, cleanup_tables
    ):
        from src.server.database.user import claim_legacy_user, get_user

        await self._insert(patched_get_db_connection, "legacy-a", self.LEGACY_EMAIL, self.BEFORE)
        await self._insert(patched_get_db_connection, "legacy-b", "LEGACY@example.com", self.BEFORE)

        assert await claim_legacy_user(self.LEGACY_EMAIL, self.CALLER) is None
        assert await get_user("legacy-a") is not None
        assert await get_user("legacy-b") is not None

    async def test_never_claims_a_row_made_since_verified_sign_in(
        self, patched_get_db_connection, cleanup_tables
    ):
        """A row made since belongs to the account that made it, even one that
        never signed in again and carries someone else's email."""
        from src.server.database.user import claim_legacy_user, get_user

        owner = "4e8a1f2c-7b3d-4a9e-8c6f-1d2e3f4a5b6c"
        await self._insert(patched_get_db_connection, owner, self.LEGACY_EMAIL)

        assert await claim_legacy_user(self.LEGACY_EMAIL, self.CALLER) is None
        assert await get_user(owner) is not None
        assert await get_user(self.CALLER) is None

    @pytest.mark.parametrize(
        "signed_in",
        [{"auth_provider": "google"}, {"last_login_at": "2026-03-01T09:00:00Z"}],
        ids=["provider", "last-login"],
    )
    async def test_never_claims_a_pre_sign_in_row_already_signed_into(
        self, patched_get_db_connection, cleanup_tables, signed_in
    ):
        from src.server.database.user import claim_legacy_user, get_user

        owner = "7a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
        await self._insert(
            patched_get_db_connection, owner, self.LEGACY_EMAIL, self.BEFORE, **signed_in
        )

        assert await claim_legacy_user(self.LEGACY_EMAIL, self.CALLER) is None
        assert await get_user(owner) is not None

    async def test_claims_nothing_under_another_email(
        self, patched_get_db_connection, cleanup_tables
    ):
        from src.server.database.user import claim_legacy_user

        await self._insert(
            patched_get_db_connection,
            "2d7c9a10-55e1-4b8e-9f3a-6c4b1e0d2a77",
            self.LEGACY_EMAIL,
            self.BEFORE,
        )

        assert await claim_legacy_user("someone@example.com", self.CALLER) is None

    async def test_of_two_racing_claims_one_wins(
        self, patched_get_db_connection, cleanup_tables
    ):
        import asyncio

        from src.server.database.user import claim_legacy_user

        await self._insert(patched_get_db_connection, "legacy-race", self.LEGACY_EMAIL, self.BEFORE)
        other = str(uuid4())

        results = await asyncio.gather(
            claim_legacy_user(self.LEGACY_EMAIL, self.CALLER),
            claim_legacy_user(self.LEGACY_EMAIL, other),
        )

        assert sum(r is not None for r in results) == 1
