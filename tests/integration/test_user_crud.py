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

    async def test_create_user_from_auth_leaves_a_kept_provider_s_email(
        self, patched_get_db_connection
    ):
        """A row its own sign-in route wrote keeps its address when a sign-in
        arrives for it; one of another provider still takes the new address."""
        from src.server.database.user import create_user_from_auth

        for user_id, provider in (("kept-user", "kiosk_staff"), ("plain-user", "google")):
            await create_user_from_auth(
                user_id=user_id, email=f"{user_id}@example.com", auth_provider=provider
            )

        kept = await create_user_from_auth(
            user_id="kept-user",
            email="placeholder@example.com",
            name="Kept User",
            auth_provider="email",
            email_kept_for=frozenset({"kiosk_staff"}),
        )
        plain = await create_user_from_auth(
            user_id="plain-user",
            email="moved@example.com",
            auth_provider="google",
            email_kept_for=frozenset({"kiosk_staff"}),
        )
        unlisted = await create_user_from_auth(
            user_id="kept-user", email="placeholder@example.com", auth_provider="email"
        )

        assert kept["email"] == "kept-user@example.com"
        assert kept["name"] == "Kept User" and kept["auth_provider"] == "kiosk_staff"
        assert plain["email"] == "moved@example.com"
        assert unlisted["email"] == "placeholder@example.com"

    async def test_a_packs_write_leaves_another_providers_account_as_it_is(
        self, patched_get_db_connection
    ):
        """A pack writes its own provider's accounts, and a stub that records
        no provider and holds no email; an account another provider's sign-in
        owns, or one that records none but holds an address, is left as it
        is."""
        from src.server.database.user import create_user_from_auth, get_user

        await create_user_from_auth(
            user_id="signed-up", email="mine@example.com", auth_provider="google"
        )
        await create_user_from_auth(user_id="unrecorded", email="old@example.com")
        await create_user_from_auth(user_id="stub", name="Stub")

        def write(user_id, email):
            return create_user_from_auth(
                user_id=user_id, email=email, auth_provider="kiosk_staff", own_rows_only=True
            )

        taken = await write("signed-up", "pack@example.com")
        addressed = await write("unrecorded", "pack@example.com")
        made = await write("new-kiosk", "new@example.com")
        again = await write("new-kiosk", "moved@example.com")
        adopted = await write("stub", "pack@example.com")

        assert taken is None and addressed is None
        assert (await get_user("signed-up"))["email"] == "mine@example.com"
        unrecorded = await get_user("unrecorded")
        assert (unrecorded["email"], unrecorded["auth_provider"]) == ("old@example.com", None)
        assert made["auth_provider"] == "kiosk_staff" and made["email"] == "new@example.com"
        assert again["email"] == "moved@example.com"
        assert adopted["auth_provider"] == "kiosk_staff"
        assert (adopted["email"], adopted["name"]) == ("pack@example.com", "Stub")

    async def test_an_empty_provider_counts_as_none_in_every_write(
        self, patched_get_db_connection, deploy
    ):
        """A row recording ``''`` is a row recording no provider: a pack takes
        it as a stub only with no email, never fills it in, and a sign-in
        backfills it."""
        from src.server.database.user import (
            create_user_from_auth,
            get_user,
            refresh_sign_in,
        )
        from src.server.pack_api.users import AccountRefused, fill_profile

        deploy("kiosk", on_disk=(_writes("kiosk", "kiosk_staff"),))
        for user_id, email in (
            ("empty-stub", None), ("empty-addressed", "old@example.com"),
            ("empty-filled", None), ("empty-signed-in", "old@example.com"),
        ):
            await create_user_from_auth(user_id=user_id, email=email, auth_provider="")

        adopted = await create_user_from_auth(
            user_id="empty-stub", email="pack@example.com", auth_provider="kiosk_staff",
            own_rows_only=True,
        )
        addressed = await create_user_from_auth(
            user_id="empty-addressed", email="pack@example.com", auth_provider="kiosk_staff",
            own_rows_only=True,
        )
        with pytest.raises(AccountRefused):
            await fill_profile("empty-filled", auth_provider="kiosk_staff", name="Ann", avatar_url=None)
        signed_in = await refresh_sign_in(
            "empty-signed-in", email="old@example.com", auth_provider="google",
            email_kept_for=frozenset({"kiosk_staff"}),
        )

        assert (adopted["auth_provider"], adopted["email"]) == ("kiosk_staff", "pack@example.com")
        assert addressed is None
        assert (await get_user("empty-addressed"))["email"] == "old@example.com"
        assert (await get_user("empty-filled"))["name"] is None
        assert signed_in == {"email": "old@example.com", "auth_provider": "google"}

    async def test_a_sign_in_never_takes_an_account_a_pack_wrote_after_it_read(
        self, patched_get_db_connection
    ):
        """The sync reads a row, then a pack writes it, then the sync writes:
        the write decides on the row as it stands, so the pack's address and
        provider stay."""
        from src.server.database.user import (
            create_user_from_auth,
            get_user,
            refresh_sign_in,
        )

        await create_user_from_auth(user_id="raced", name="Stub")  # what the sync read
        await create_user_from_auth(
            user_id="raced", email="real@example.com", auth_provider="kiosk_staff",
            own_rows_only=True,
        )

        written = await refresh_sign_in(
            "raced", email="placeholder@example.com", auth_provider="email",
            email_kept_for=frozenset({"kiosk_staff"}),
        )

        assert written is None  # nothing to change
        user = await get_user("raced")
        assert (user["email"], user["auth_provider"]) == ("real@example.com", "kiosk_staff")

    async def test_a_sign_in_names_only_an_account_with_no_name(self, patched_get_db_connection):
        """The sync read a nameless row; a name saved before its write stays."""
        from src.server.database.user import backfill_user_name, create_user_from_auth, get_user

        await create_user_from_auth(user_id="nameless")
        await create_user_from_auth(user_id="named-since", name="Chosen")
        await create_user_from_auth(user_id="blank", name="\t\n ")

        assert await backfill_user_name("nameless", "Ada", replacing=None) is True
        # The sync read no name; one was saved before its write.
        assert await backfill_user_name("named-since", "Ada", replacing=None) is False
        assert await backfill_user_name("blank", "Ada", replacing="\t\n ") is True
        assert (await get_user("nameless"))["name"] == "Ada"
        assert (await get_user("named-since"))["name"] == "Chosen"
        assert (await get_user("blank"))["name"] == "Ada"

    async def test_a_sign_in_refreshes_an_account_of_its_own(self, patched_get_db_connection):
        from src.server.database.user import create_user_from_auth, refresh_sign_in

        await create_user_from_auth(user_id="own", email="old@example.com")

        written = await refresh_sign_in(
            "own", email="new@example.com", auth_provider="google",
            email_kept_for=frozenset({"kiosk_staff"}),
        )
        again = await refresh_sign_in(
            "own", email="new@example.com", auth_provider="github",
            email_kept_for=frozenset({"kiosk_staff"}),
        )

        assert written == {"email": "new@example.com", "auth_provider": "google"}
        assert again is None  # the provider is filled only where none is recorded

    async def test_fill_profile_sets_only_what_a_packs_account_lacks(
        self, patched_get_db_connection, deploy
    ):
        from src.server.database.user import create_user_from_auth, get_user
        from src.server.pack_api.users import fill_profile

        deploy("kiosk", on_disk=(_writes("kiosk", "kiosk_staff"),))
        await create_user_from_auth(
            user_id="fill-user", email="real@example.com", name="   ", auth_provider="kiosk_staff"
        )

        def fill(user_id, **given):
            return fill_profile(user_id, auth_provider="kiosk_staff", **given)

        assert await fill(
            "fill-user", name="Ann", avatar_url="https://example.com/a.png",
            email="placeholder@example.com",
        )
        user = await get_user("fill-user")
        assert user["name"] == "Ann"  # a blank name counts as none
        assert user["avatar_url"] == "https://example.com/a.png"
        assert user["email"] == "real@example.com"  # one already there stays
        # Nothing left to fill: the row is not written.
        assert not await fill("fill-user", name="Bob", avatar_url=None)
        assert (await get_user("fill-user"))["name"] == "Ann"
        # No row: nothing to fill, and nothing refused.
        assert await fill("no-such-user", name="Ann", avatar_url=None) is False

    async def test_fill_profile_drops_the_cached_profile_of_its_own_account_alone(
        self, patched_get_db_connection, deploy, monkeypatch
    ):
        """Changed or not, so a call repeated after one cut short before its
        drop still drops it; never another provider's, never a missing one."""
        from unittest.mock import AsyncMock

        from src.server.database import user as user_db
        from src.server.pack_api.users import AccountRefused, fill_profile

        deploy("kiosk", on_disk=(_writes("kiosk", "kiosk_staff"),))
        await user_db.create_user_from_auth(
            user_id="cached", name="Ann", auth_provider="kiosk_staff"
        )
        await user_db.create_user_from_auth(user_id="cached-other", auth_provider="google")
        dropped = AsyncMock()
        monkeypatch.setattr(user_db, "invalidate_user_profile_cache", dropped)

        assert await fill_profile("cached", auth_provider="kiosk_staff", name="Ann", avatar_url=None) is False
        with pytest.raises(AccountRefused):
            await fill_profile("cached-other", auth_provider="kiosk_staff", name="Ann", avatar_url=None)
        assert await fill_profile("cached-none", auth_provider="kiosk_staff", name="Ann", avatar_url=None) is False

        dropped.assert_awaited_once_with("cached")

    async def test_a_pack_writes_on_its_own_connection_only_outside_a_transaction(
        self, patched_get_db_connection, deploy, test_db_uri
    ):
        """A write inside the caller's transaction block would commit after
        the cached profile is dropped: it is refused and writes nothing,
        while the same connection outside a block writes at once."""
        import logging

        import psycopg

        from src.server.services import account_providers

        # Collected on the guard's own logger, not through ``caplog``: that
        # captures on the root logger, whose handlers ``configure_logging``
        # removes, and what else has run in the session decides whether it has.
        lines: list[str] = []

        class _Collector(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                lines.append(record.getMessage())

        said = logging.getLogger(account_providers.__name__)
        collector = _Collector(level=logging.WARNING)
        was_disabled, said.disabled = said.disabled, False
        said.addHandler(collector)

        from src.server.database.user import get_user
        from src.server.pack_api.users import create_user_from_auth, fill_profile

        deploy("kiosk", on_disk=(_writes("kiosk", "kiosk_staff"),))
        # The caller's own, beside the pool, as a pack's command opens one.
        db_conn = await psycopg.AsyncConnection.connect(
            test_db_uri, autocommit=True, prepare_threshold=None
        )
        try:
            async with db_conn.transaction():
                with pytest.raises(ValueError, match="autocommit"):
                    await create_user_from_auth(
                        "in-block", auth_provider="kiosk_staff",
                        email="secret@example.com", conn=db_conn,
                    )
                with pytest.raises(ValueError, match="autocommit"):
                    await fill_profile(
                        "in-block", auth_provider="kiosk_staff", name="Ann",
                        avatar_url=None, email="secret@example.com", conn=db_conn,
                    )
            assert await get_user("in-block") is None
            refusals = [line for line in lines if "[guard:users.conn_in_transaction]" in line]
            assert refusals and not any("example.com" in line for line in refusals)

            row = await create_user_from_auth(
                "outside-block", auth_provider="kiosk_staff", email="ann@example.com", conn=db_conn
            )
            assert await fill_profile(
                "outside-block", auth_provider="kiosk_staff", name="Ann", avatar_url=None,
                conn=db_conn,
            )
            assert row["email"] == "ann@example.com"
            assert (await get_user("outside-block"))["name"] == "Ann"
        finally:
            said.removeHandler(collector)
            said.disabled = was_disabled
            await db_conn.close()

    @pytest.mark.parametrize("provider", ["google", None, "reader_x"])
    async def test_fill_profile_leaves_an_account_of_another_provider_as_it_is(
        self, patched_get_db_connection, deploy, provider
    ):
        """One the sign-in server signed up, one recording no provider, and
        one another running pack wrote."""
        from src.server.database.user import create_user_from_auth, get_user
        from src.server.pack_api.users import AccountRefused, fill_profile

        deploy(
            "kiosk", "reader",
            on_disk=(_writes("kiosk", "kiosk_staff"), _writes("reader", "reader_x")),
        )
        user_id = f"not-kiosks-{provider}"
        await create_user_from_auth(user_id=user_id, auth_provider=provider)

        with pytest.raises(AccountRefused):
            await fill_profile(
                user_id, auth_provider="kiosk_staff", name="Ann",
                avatar_url="https://example.com/a.png", email="placeholder@example.com",
            )
        user = await get_user(user_id)
        assert (user["name"], user["avatar_url"], user["email"]) == (None, None, None)
        assert user["auth_provider"] == provider

    async def test_a_pack_stores_the_address_as_the_sign_in_server_does(
        self, patched_get_db_connection, deploy
    ):
        from src.server.database.user import user_by_email
        from src.server.pack_api.users import create_user_from_auth

        deploy("kiosk", on_disk=(_writes("kiosk", "kiosk_staff"),))
        row = await create_user_from_auth(
            "cased", auth_provider="kiosk_staff", email="  Ann.Lee@Example.COM "
        )

        assert row["email"] == "ann.lee@example.com"
        assert (await user_by_email("ANN.LEE@example.com"))["user_id"] == "cased"
        # An address another account holds is not refused; a lookup by it
        # then finds neither account.
        await create_user_from_auth("twin", auth_provider="kiosk_staff", email="ann.lee@example.com")
        assert await user_by_email("ann.lee@example.com") is None


def _writes(name: str, *providers: str):
    from src.packs import Pack, ServerPart

    return Pack(name=name, server=ServerPart(auth_providers=providers))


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
