"""
Tests for the Users API router (src/server/app/users.py).

Covers user CRUD, preferences CRUD, delete-preferences (reset onboarding),
platform access tier from the platform service, and the auth-sync endpoint
(which reads its identity from get_current_auth_info, overridden per test).
"""

import logging
import uuid
from contextlib import asynccontextmanager, nullcontext
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, patch

import httpx
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from src.server.services.account_contract import ACCOUNT_CONTRACT
from tests.conftest import create_test_app

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

NOW = datetime.now(timezone.utc)
PREF_ID = str(uuid.uuid4())


def _user(user_id="test-user-123", **overrides):
    data = {
        "user_id": user_id,
        "email": "test@example.com",
        "name": "Test User",
        "avatar_url": None,
        "timezone": "America/New_York",
        "locale": "en-US",
        "onboarding_completed": False,
        "personalization_completed": False,
        "has_api_key": False,
        "has_oauth_token": False,
        "auth_provider": "google",
        "created_at": NOW,
        "updated_at": NOW,
        "last_login_at": None,
    }
    data.update(overrides)
    return data


def _prefs(user_id="test-user-123"):
    return {
        "user_preference_id": PREF_ID,
        "user_id": user_id,
        "risk_preference": {"risk_tolerance": "moderate"},
        "investment_preference": {},
        "agent_preference": {},
        "other_preference": {},
        "created_at": NOW,
        "updated_at": NOW,
    }


@pytest_asyncio.fixture
async def client():
    from src.server.app.users import router

    app = create_test_app(router)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c


DB = "src.server.app.users"


@pytest.fixture(autouse=True)
def _preferences_transaction():
    """The preferences PUT writes in one transaction; each test stubs the
    statements in it, so the connection only has to open and close."""
    conn = SimpleNamespace(transaction=nullcontext)
    with (
        patch(f"{DB}.get_db_connection", lambda: nullcontext(conn)),
        patch(f"{DB}.db_lock_user_preferences", new_callable=AsyncMock, return_value=None),
    ):
        yield


# ---------------------------------------------------------------------------
# POST /api/v1/users — create user
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_create_user(client):
    user = _user()
    with patch(
        f"{DB}.db_create_user",
        new_callable=AsyncMock,
        return_value=user,
    ):
        resp = await client.post(
            "/api/v1/users",
            json={"email": "test@example.com", "name": "Test User"},
        )

    assert resp.status_code == 201
    assert resp.json()["user_id"] == "test-user-123"


@pytest.mark.asyncio
async def test_create_user_takes_no_email_from_the_body(client):
    """An address is the sign-in identity's: a body naming one stores none."""
    with patch(
        f"{DB}.db_create_user", new_callable=AsyncMock, return_value=_user(email=None)
    ) as create:
        resp = await client.post(
            "/api/v1/users", json={"email": "victim@example.com", "name": "Me"}
        )

    assert resp.status_code == 201
    assert create.await_args.kwargs.get("email") is None
    assert create.await_args.kwargs["name"] == "Me"


@pytest.mark.asyncio
async def test_create_user_duplicate_409(client):
    with patch(
        f"{DB}.db_create_user",
        new_callable=AsyncMock,
        side_effect=ValueError("User already exists"),
    ):
        resp = await client.post(
            "/api/v1/users",
            json={"email": "test@example.com"},
        )

    assert resp.status_code == 409


# ---------------------------------------------------------------------------
# GET /api/v1/users/me — get current user
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_get_current_user(client):
    result = {"user": _user(), "preferences": _prefs()}
    # The profile, not the plan: an .env in platform mode would ask the platform.
    with (
        patch(
            f"{DB}.get_user_with_preferences",
            new_callable=AsyncMock,
            return_value=result,
        ),
        patch("src.server.dependencies.usage_limits.HOST_MODE", "oss"),
        patch("src.server.services.platform_client.HOST_MODE", "oss"),
    ):
        resp = await client.get("/api/v1/users/me")

    assert resp.status_code == 200
    body = resp.json()
    assert body["user"]["user_id"] == "test-user-123"
    assert body["preferences"] is not None


@pytest.mark.asyncio
async def test_get_current_user_no_preferences(client):
    result = {"user": _user(), "preferences": None}
    with (
        patch(
            f"{DB}.get_user_with_preferences",
            new_callable=AsyncMock,
            return_value=result,
        ),
        patch("src.server.dependencies.usage_limits.HOST_MODE", "oss"),
        patch("src.server.services.platform_client.HOST_MODE", "oss"),
    ):
        resp = await client.get("/api/v1/users/me")

    assert resp.status_code == 200
    assert resp.json()["preferences"] is None


@pytest.mark.asyncio
async def test_get_current_user_not_found(client):
    with patch(
        f"{DB}.get_user_with_preferences",
        new_callable=AsyncMock,
        return_value=None,
    ):
        resp = await client.get("/api/v1/users/me")

    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# PUT /api/v1/users/me — update current user
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_update_current_user(client):
    user = _user()
    updated = {**user, "name": "New Name"}
    with (
        patch(
            f"{DB}.db_get_user",
            new_callable=AsyncMock,
            return_value=user,
        ),
        patch(
            f"{DB}.db_update_user",
            new_callable=AsyncMock,
            return_value=updated,
        ),
        patch(
            f"{DB}.db_get_user_preferences",
            new_callable=AsyncMock,
            return_value=_prefs(),
        ),
    ):
        resp = await client.put(
            "/api/v1/users/me",
            json={"name": "New Name"},
        )

    assert resp.status_code == 200
    assert resp.json()["user"]["name"] == "New Name"


@pytest.mark.asyncio
async def test_update_current_user_cannot_change_email(client):
    """The email is the sign-in identity's: a PUT that sends one changes the
    rest and leaves it alone."""
    user = _user()
    with (
        patch(f"{DB}.db_get_user", new_callable=AsyncMock, return_value=user),
        patch(
            f"{DB}.db_update_user",
            new_callable=AsyncMock,
            return_value={**user, "name": "New Name"},
        ) as update,
        patch(f"{DB}.db_get_user_preferences", new_callable=AsyncMock, return_value=None),
    ):
        resp = await client.put(
            "/api/v1/users/me",
            json={"email": "victim@example.com", "name": "New Name"},
        )

    assert resp.status_code == 200
    assert update.await_args.kwargs["name"] == "New Name"
    assert "email" not in update.await_args.kwargs
    assert resp.json()["user"]["email"] == "test@example.com"


@pytest.mark.asyncio
async def test_where_the_user_works_is_a_field_of_the_user(client):
    """The desktop first run's answer is written and read back with the
    profile; only the two values are taken."""
    updated = _user(computer_choice="own_machine")
    with (
        patch(f"{DB}.db_get_user", new_callable=AsyncMock, return_value=_user()),
        patch(
            f"{DB}.db_update_user", new_callable=AsyncMock, return_value=updated
        ) as write,
        patch(f"{DB}.db_get_user_preferences", new_callable=AsyncMock, return_value=None),
    ):
        resp = await client.put(
            "/api/v1/users/me", json={"computer_choice": "own_machine"}
        )
        refused = await client.put(
            "/api/v1/users/me", json={"computer_choice": "laptop"}
        )

    assert resp.status_code == 200
    assert resp.json()["user"]["computer_choice"] == "own_machine"
    assert write.await_args.kwargs["computer_choice"] == "own_machine"
    assert refused.status_code == 422
    assert write.await_count == 1


@pytest.mark.asyncio
async def test_update_current_user_not_found(client):
    with patch(
        f"{DB}.db_get_user",
        new_callable=AsyncMock,
        return_value=None,
    ):
        resp = await client.put(
            "/api/v1/users/me",
            json={"name": "X"},
        )

    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_update_current_user_db_returns_none(client):
    user = _user()
    with (
        patch(
            f"{DB}.db_get_user",
            new_callable=AsyncMock,
            return_value=user,
        ),
        patch(
            f"{DB}.db_update_user",
            new_callable=AsyncMock,
            return_value=None,
        ),
    ):
        resp = await client.put(
            "/api/v1/users/me",
            json={"name": "X"},
        )

    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# POST /api/v1/auth/sync
# ---------------------------------------------------------------------------

SUPABASE_ID = str(uuid.uuid4())


def _sync_client(auth_info):
    from src.server.app.users import router
    from src.server.auth.jwt_bearer import get_current_auth_info

    app = create_test_app(router)
    app.dependency_overrides[get_current_auth_info] = lambda: auth_info
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


def _first_sync(claimed=None):
    """Patches for a caller with no row yet; ``claimed`` is the pre-sign-in
    row claim_legacy_user re-keys to them, if any."""
    return (
        patch(f"{DB}.db_get_user", new_callable=AsyncMock, return_value=None),
        patch(f"{DB}.claim_legacy_user", new_callable=AsyncMock, return_value=claimed),
        patch(
            f"{DB}.get_user_with_preferences",
            new_callable=AsyncMock,
            return_value={"user": claimed, "preferences": None} if claimed else None,
        ),
        patch(
            f"{DB}.create_user_from_auth",
            new_callable=AsyncMock,
            return_value=_user(SUPABASE_ID, email="me@example.com"),
        ),
    )


def _guard_lines(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.getMessage().startswith("[guard:")]


@pytest.mark.asyncio
async def test_sync_claims_a_legacy_row_only_under_the_token_email(caplog, monkeypatch):
    """A body naming another account's email cannot pick the row: the claim
    and the new row both take the signed token's email."""
    from src.server.auth.jwt_bearer import AuthInfo

    monkeypatch.setattr("src.utils.refusals._seen", {})
    info = AuthInfo(user_id=SUPABASE_ID, auth_provider="google", email="me@example.com")
    get_user, claim, read, create = _first_sync()
    async with _sync_client(info) as c:
        with get_user, claim as claim_mock, read, create as create_mock:
            resp = await c.post("/api/v1/auth/sync", json={"email": "victim@example.com"})

    assert resp.status_code == 200
    claim_mock.assert_awaited_once_with("me@example.com", SUPABASE_ID, "google")
    assert create_mock.await_args.kwargs["email"] == "me@example.com"
    (line,) = _guard_lines(caplog)
    assert line.startswith("[guard:users.body_email]") and SUPABASE_ID in line
    assert "victim@example.com" not in line and "me@example.com" not in line


@pytest.mark.asyncio
async def test_sync_with_the_token_s_own_email_in_the_body_logs_nothing(caplog):
    from src.server.auth.jwt_bearer import AuthInfo

    info = AuthInfo(user_id=SUPABASE_ID, auth_provider="google", email="me@example.com")
    get_user, claim, read, create = _first_sync()
    async with _sync_client(info) as c:
        with get_user, claim, read, create:
            resp = await c.post("/api/v1/auth/sync", json={"email": "Me@Example.com"})
    assert resp.status_code == 200
    assert _guard_lines(caplog) == []


@pytest.mark.asyncio
async def test_sync_without_a_usable_token_email_claims_nothing_and_stores_none():
    """No email in the token (or one it marks unconfirmed) claims no row and
    stores no address, whatever the body says."""
    from src.server.auth.jwt_bearer import AuthInfo

    info = AuthInfo(user_id=SUPABASE_ID, auth_provider="phone", email=None)
    get_user, claim, read, create = _first_sync()
    async with _sync_client(info) as c:
        with get_user, claim as claim_mock, read, create as create_mock:
            resp = await c.post("/api/v1/auth/sync", json={"email": "victim@example.com"})

    assert resp.status_code == 200
    claim_mock.assert_not_awaited()
    assert create_mock.await_args.kwargs["user_id"] == SUPABASE_ID
    assert create_mock.await_args.kwargs["email"] is None


@pytest.mark.asyncio
async def test_sync_answers_with_the_claimed_legacy_row():
    from src.server.auth.jwt_bearer import AuthInfo

    info = AuthInfo(user_id=SUPABASE_ID, auth_provider="google", email="legacy@example.com")
    claimed = _user(SUPABASE_ID, email="legacy@example.com", name="Legacy User")
    get_user, claim, read, create = _first_sync(claimed=claimed)
    async with _sync_client(info) as c:
        with get_user, claim, read, create as create_mock:
            resp = await c.post("/api/v1/auth/sync", json={})

    assert resp.status_code == 200
    assert resp.json()["user"]["user_id"] == SUPABASE_ID
    assert resp.json()["user"]["name"] == "Legacy User"
    create_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_sync_of_an_existing_row_takes_the_token_email_never_the_body():
    """A returning user's row follows the address their sign-in carries; a
    body's address is never written, and no claim is tried."""
    from src.server.auth.jwt_bearer import AuthInfo

    existing = _user(SUPABASE_ID, email="old@example.com", last_login_at=NOW)
    info = AuthInfo(user_id=SUPABASE_ID, auth_provider="google", email="new@example.com")
    with (
        patch(f"{DB}.db_get_user", new_callable=AsyncMock, return_value=existing),
        patch(f"{DB}.db_update_user", new_callable=AsyncMock) as update,
        patch(
            f"{DB}.db_refresh_sign_in",
            new_callable=AsyncMock,
            return_value={"email": "new@example.com", "auth_provider": "google"},
        ) as refresh,
        patch(f"{DB}.claim_legacy_user", new_callable=AsyncMock) as claim,
        patch(
            f"{DB}.get_user_with_preferences",
            new_callable=AsyncMock,
            return_value={"user": {**existing, "email": "new@example.com"}, "preferences": None},
        ),
    ):
        async with _sync_client(info) as c:
            resp = await c.post("/api/v1/auth/sync", json={"email": "victim@example.com"})
        async with _sync_client(
            AuthInfo(user_id=SUPABASE_ID, auth_provider="google", email=None)
        ) as c:
            unchanged = await c.post("/api/v1/auth/sync", json={"email": "victim@example.com"})

    assert resp.status_code == 200 and unchanged.status_code == 200
    # The address is written where the row's provider is decided, at write time.
    from src.server.services.account_providers import kept_email_providers

    refresh.assert_awaited_once_with(
        SUPABASE_ID,
        email="new@example.com",
        auth_provider="google",
        email_kept_for=kept_email_providers(),
    )
    update.assert_not_awaited()  # the sign-in was recorded within the hour
    claim.assert_not_awaited()


def _kiosk(*providers: str):
    """A pack that writes the accounts of the people it signs in under the
    providers given."""
    from src.packs import Pack, ServerPart

    return Pack(name="kiosk", server=ServerPart(auth_providers=providers))


def _existing_sync(existing, written=None):
    return (
        patch(f"{DB}.db_get_user", new_callable=AsyncMock, return_value=existing),
        patch(f"{DB}.db_update_user", new_callable=AsyncMock),
        patch(f"{DB}.db_refresh_sign_in", new_callable=AsyncMock, return_value=written),
        patch(
            f"{DB}.get_user_with_preferences",
            new_callable=AsyncMock,
            return_value={"user": existing, "preferences": None},
        ),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("running", "declared", "row_provider", "kept"),
    [
        # The pack that wrote the row keeps its address, running or not.
        (("kiosk",), ("kiosk_staff",), "kiosk_staff", {"kiosk_staff"}),
        ((), ("kiosk_staff",), "kiosk_staff", {"kiosk_staff"}),
        # Another account on the same server still follows the token.
        (("kiosk",), ("kiosk_staff",), "google", {"kiosk_staff"}),
        # Undeclared, a provider's name alone changes nothing.
        (("kiosk",), (), "kiosk_staff", set()),
        # A row with no provider recorded follows the token.
        (("kiosk",), ("kiosk_staff",), None, {"kiosk_staff"}),
    ],
)
async def test_sync_leaves_the_email_of_an_account_whose_provider_keeps_it(
    deploy, running, declared, row_provider, kept
):
    """A pack declares the provider it records on the accounts it writes
    (``ServerPart.auth_providers``), whose address the sign-in server never
    sees; a sign-in then writes the rest of the row and leaves that address
    alone, also while the pack is left out of ``packs``. The write is told
    which providers keep their address, and decides on the row as it stands
    then; the read before it only skips a write that would change nothing."""
    from src.server.auth.jwt_bearer import AuthInfo

    deploy(*running, on_disk=(_kiosk(*declared),))
    existing = _user(
        SUPABASE_ID, email="real@example.com", auth_provider=row_provider, last_login_at=None
    )
    info = AuthInfo(user_id=SUPABASE_ID, auth_provider="email", email="placeholder@example.com")
    get_user, update, refresh, read = _existing_sync(existing)
    with get_user, update as update_mock, refresh as refresh_mock, read:
        async with _sync_client(info) as c:
            resp = await c.post("/api/v1/auth/sync", json={})

    assert resp.status_code == 200
    written = update_mock.await_args.kwargs
    assert "last_login_at" in written  # the sign-in is still recorded
    assert "email" not in written and "auth_provider" not in written
    if row_provider in kept:
        refresh_mock.assert_not_awaited()
    else:
        refresh_mock.assert_awaited_once_with(
            SUPABASE_ID,
            email="placeholder@example.com",
            auth_provider="email",
            email_kept_for=frozenset(kept),
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row_provider", "old_email", "said"),
    [
        ("notes_staff", "real@example.com", True),  # recorded under another provider
        ("notes_staff", None, False),  # no address to replace
        ("notes_staff", "  ", False),  # a blank one is none
        ("email", "real@example.com", False),  # the sign-in's own provider
        (None, "real@example.com", False),  # none recorded: backfilled with the sign-in's
        ("kiosk_staff", "real@example.com", False),  # kept, so not replaced at all
    ],
)
async def test_a_replaced_email_of_an_account_under_another_provider_is_said(
    deploy, caplog, monkeypatch, row_provider, old_email, said
):
    """The write stands, and the log says it happened, naming the account
    and its provider, never an address."""
    from src.server.auth.jwt_bearer import AuthInfo

    monkeypatch.setattr("src.utils.refusals._seen", {})
    deploy(on_disk=(_kiosk("kiosk_staff"),))
    existing = _user(
        SUPABASE_ID, email=old_email, auth_provider=row_provider, last_login_at=NOW
    )
    written = {"email": "placeholder@example.com", "auth_provider": row_provider or "email"}
    info = AuthInfo(user_id=SUPABASE_ID, auth_provider="email", email="placeholder@example.com")
    get_user, update, refresh, read = _existing_sync(existing, written)
    with get_user, update, refresh, read, caplog.at_level(logging.WARNING):
        async with _sync_client(info) as c:
            resp = await c.post("/api/v1/auth/sync", json={})

    assert resp.status_code == 200
    lines = [r.getMessage() for r in caplog.records if "[guard:users.email_replaced]" in r.getMessage()]
    assert lines == (
        [
            f"[guard:users.email_replaced] A sign-in replaced the address of account "
            f"{SUPABASE_ID}, recorded under another sign-in provider, {row_provider!r}"
        ]
        if said
        else []
    )


@pytest.mark.asyncio
async def test_a_time_zone_longer_than_its_column_is_refused_before_any_write():
    """The sync writes the address and the other columns in two statements,
    so a value the second could not store is refused before the first."""
    from src.server.auth.jwt_bearer import AuthInfo

    existing = _user(SUPABASE_ID, email="old@example.com", timezone=None, last_login_at=None)
    info = AuthInfo(user_id=SUPABASE_ID, auth_provider="google", email="new@example.com")
    get_user, update, refresh, read = _existing_sync(existing)
    with get_user, update as update_mock, refresh as refresh_mock, read:
        async with _sync_client(info) as c:
            resp = await c.post("/api/v1/auth/sync", json={"timezone": "x" * 101})

    assert resp.status_code == 422
    refresh_mock.assert_not_awaited()
    update_mock.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stored", "sent", "written", "landed"),
    [
        (None, "  Ada Lovelace ", "Ada Lovelace", True),  # none stored: the sign-in's
        (None, "Ada Lovelace", "Ada Lovelace", False),  # one saved since the read stays
        ("Kept Name", "Ada Lovelace", None, False),  # one stored is the user's
        (None, "   ", None, False),  # a blank one is no name
        ("\t ", "Ada Lovelace", "Ada Lovelace", True),  # nor is a blank one stored
    ],
)
async def test_sync_backfills_a_name_only_where_the_account_has_none(stored, sent, written, landed):
    """An account made by a sign-in that carried no name takes the one a
    later sign-in brings; a name already stored is never replaced."""
    from src.server.auth.jwt_bearer import AuthInfo

    existing = _user(SUPABASE_ID, email="a@example.com", name=stored, last_login_at=NOW)
    info = AuthInfo(user_id=SUPABASE_ID, auth_provider="google", email="a@example.com")
    get_user, update, refresh, read = _existing_sync(existing)
    with (
        get_user,
        update as update_mock,
        refresh,
        read,
        patch(f"{DB}.db_backfill_user_name", new_callable=AsyncMock, return_value=landed) as backfill,
        patch(f"{DB}.invalidate_user_profile_cache", new_callable=AsyncMock) as invalidate,
    ):
        async with _sync_client(info) as c:
            resp = await c.post("/api/v1/auth/sync", json={"name": sent})

    assert resp.status_code == 200
    update_mock.assert_not_awaited()
    if written:
        backfill.assert_awaited_once_with(SUPABASE_ID, written, replacing=stored)
    else:
        backfill.assert_not_awaited()
    if landed:
        invalidate.assert_awaited_once_with(SUPABASE_ID)
    else:
        invalidate.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(("stored", "written"), [(None, "Ada Lovelace"), ("Kept Name", None)])
async def test_a_claimed_legacy_account_with_no_name_takes_the_sign_ins(stored, written):
    from src.server.auth.jwt_bearer import AuthInfo

    info = AuthInfo(user_id=SUPABASE_ID, auth_provider="google", email="me@example.com")
    get_user, claim, read, create = _first_sync(_user(SUPABASE_ID, email="me@example.com", name=stored))
    with (
        get_user,
        claim,
        read,
        create as create_mock,
        patch(f"{DB}.db_backfill_user_name", new_callable=AsyncMock, return_value=True) as backfill,
        patch(f"{DB}.invalidate_user_profile_cache", new_callable=AsyncMock),
    ):
        async with _sync_client(info) as c:
            resp = await c.post("/api/v1/auth/sync", json={"name": " Ada Lovelace "})

    assert resp.status_code == 200
    create_mock.assert_not_awaited()
    if written:
        backfill.assert_awaited_once_with(SUPABASE_ID, written, replacing=stored)
    else:
        backfill.assert_not_awaited()


@pytest.mark.asyncio
async def test_sync_that_finds_no_row_hands_the_kept_providers_to_the_insert(deploy):
    """The pack's own write can land between this sync's read and its
    insert, so the insert is told which providers' rows keep their address."""
    from src.server.auth.jwt_bearer import AuthInfo

    deploy(on_disk=(_kiosk("kiosk_staff"),))
    info = AuthInfo(user_id=SUPABASE_ID, auth_provider="email", email="placeholder@example.com")
    get_user, claim, read, create = _first_sync()
    async with _sync_client(info) as c:
        with get_user, claim, read, create as create_mock:
            resp = await c.post("/api/v1/auth/sync", json={})

    assert resp.status_code == 200
    assert create_mock.await_args.kwargs["email_kept_for"] == frozenset({"kiosk_staff"})


# ---------------------------------------------------------------------------
# GET /api/v1/users/me/preferences
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_get_preferences(client):
    user = _user()
    prefs = _prefs()
    with (
        patch(
            f"{DB}.db_get_user",
            new_callable=AsyncMock,
            return_value=user,
        ),
        patch(
            f"{DB}.db_get_user_preferences",
            new_callable=AsyncMock,
            return_value=prefs,
        ),
    ):
        resp = await client.get("/api/v1/users/me/preferences")

    assert resp.status_code == 200
    assert resp.json()["user_id"] == "test-user-123"


@pytest.mark.asyncio
async def test_get_preferences_user_not_found(client):
    with patch(
        f"{DB}.db_get_user",
        new_callable=AsyncMock,
        return_value=None,
    ):
        resp = await client.get("/api/v1/users/me/preferences")

    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_get_preferences_prefs_not_found(client):
    user = _user()
    with (
        patch(
            f"{DB}.db_get_user",
            new_callable=AsyncMock,
            return_value=user,
        ),
        patch(
            f"{DB}.db_get_user_preferences",
            new_callable=AsyncMock,
            return_value=None,
        ),
    ):
        resp = await client.get("/api/v1/users/me/preferences")

    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# PUT /api/v1/users/me/preferences
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_update_preferences(client):
    user = _user()
    prefs = _prefs()
    with (
        patch(
            f"{DB}.db_get_user",
            new_callable=AsyncMock,
            return_value=user,
        ),
        patch(
            f"{DB}.upsert_user_preferences",
            new_callable=AsyncMock,
            return_value=prefs,
        ),
        patch(
            f"{DB}.maybe_complete_onboarding",
            new_callable=AsyncMock,
        ),
    ):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={
                "risk_preference": {"risk_tolerance": "moderate"},
            },
        )

    assert resp.status_code == 200
    body = resp.json()
    assert body["user_id"] == "test-user-123"


@pytest.mark.asyncio
@pytest.mark.parametrize(("out", "forgets"), [("credits", True), ("stop", False)])
async def test_choosing_usage_credits_forgets_what_the_plan_said_of_them(client, out, forgets):
    with (
        patch(f"{DB}.db_get_user", new_callable=AsyncMock, return_value=_user()),
        patch(f"{DB}.upsert_user_preferences", new_callable=AsyncMock, return_value=_prefs()),
        patch(f"{DB}.maybe_complete_onboarding", new_callable=AsyncMock),
        patch(f"{DB}.credits_unknown", new_callable=AsyncMock) as unknown,
    ):
        resp = await client.put(
            "/api/v1/users/me/preferences", json={"other_preference": {"claude_code_plan_out": out}},
        )
    assert resp.status_code == 200
    assert unknown.await_count == (1 if forgets else 0), "the next turn's first request says whether they pay"


@pytest.mark.asyncio
async def test_update_preferences_user_not_found(client):
    with patch(
        f"{DB}.db_get_user",
        new_callable=AsyncMock,
        return_value=None,
    ):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={},
        )

    assert resp.status_code == 404


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_value", ["not-an-engine", {"engine": "serper"}, 123])
async def test_update_preferences_invalid_search_provider_rejected(client, bad_value):
    """Unknown engine strings and non-string values both get a clean 400."""
    user = _user()
    with patch(
        f"{DB}.db_get_user",
        new_callable=AsyncMock,
        return_value=user,
    ):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"other_preference": {"search_provider": bad_value}},
        )

    assert resp.status_code == 400
    assert "search_provider" in resp.json()["detail"]


@pytest.mark.asyncio
@pytest.mark.parametrize("value", ["serper", None])
async def test_update_preferences_search_provider_valid_or_none_accepted(client, value):
    """A valid engine is accepted; None (key deletion) passes validation."""
    user = _user()
    prefs = _prefs()
    with (
        patch(
            f"{DB}.db_get_user",
            new_callable=AsyncMock,
            return_value=user,
        ),
        patch(
            f"{DB}.upsert_user_preferences",
            new_callable=AsyncMock,
            return_value=prefs,
        ),
        patch(
            f"{DB}.maybe_complete_onboarding",
            new_callable=AsyncMock,
        ),
    ):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"other_preference": {"search_provider": value}},
        )

    assert resp.status_code == 200


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_value", ["not-a-depth", {"level": "deep"}, 123])
async def test_update_preferences_invalid_search_depth_rejected(client, bad_value):
    """Unknown level names and non-string values both get a clean 400."""
    user = _user()
    with patch(
        f"{DB}.db_get_user",
        new_callable=AsyncMock,
        return_value=user,
    ):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"other_preference": {"search_depth": bad_value}},
        )

    assert resp.status_code == 400
    assert "search_depth" in resp.json()["detail"]


@pytest.mark.asyncio
async def test_update_preferences_depth_must_belong_to_payload_provider(client):
    """When the payload also sets a provider, the depth must be one of THAT
    provider's levels — 'deep' is a tavily level, not a serper one."""
    user = _user()
    with patch(
        f"{DB}.db_get_user",
        new_callable=AsyncMock,
        return_value=user,
    ):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"other_preference": {"search_provider": "serper", "search_depth": "deep"}},
        )

    assert resp.status_code == 400
    assert "search_depth" in resp.json()["detail"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "payload",
    [
        # Provider + matching depth.
        {"search_provider": "tavily", "search_depth": "deep"},
        # No provider in payload → any provider's level passes shape validation
        # (the resolve-time gate checks it against the effective provider).
        {"search_depth": "deep"},
        # None = key deletion.
        {"search_depth": None},
    ],
)
async def test_update_preferences_valid_search_depth_accepted(client, payload):
    user = _user()
    prefs = _prefs()
    with (
        patch(
            f"{DB}.db_get_user",
            new_callable=AsyncMock,
            return_value=user,
        ),
        patch(
            f"{DB}.upsert_user_preferences",
            new_callable=AsyncMock,
            return_value=prefs,
        ),
        patch(
            f"{DB}.maybe_complete_onboarding",
            new_callable=AsyncMock,
        ),
    ):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"other_preference": payload},
        )

    assert resp.status_code == 200


@pytest.mark.asyncio
@pytest.mark.parametrize("key", ["auto_approve_handoffs", "auto_approve_workspace_creation"])
@pytest.mark.parametrize("bad_value", ["true", 1, 0, {"on": True}])
async def test_update_preferences_non_boolean_auto_approve_rejected(client, key, bad_value):
    """A setting that skips approval cards is refused unless it is a real
    boolean, rather than guessed from "true", 1 or 0."""
    with patch(
        f"{DB}.upsert_user_preferences",
        new_callable=AsyncMock,
    ) as mock_upsert:
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"other_preference": {key: bad_value}},
        )

    assert resp.status_code == 422
    locs = [error["loc"] for error in resp.json()["detail"]]
    assert any(key in loc for loc in locs)
    mock_upsert.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("key", ["auto_approve_handoffs", "auto_approve_workspace_creation"])
@pytest.mark.parametrize("value", [True, False, None])
async def test_update_preferences_auto_approve_boolean_or_none_accepted(client, key, value):
    """``None`` must reach the merge as ``{key: None}``, which deletes the
    key: turning a setting off goes back to asking."""
    with (
        patch(
            f"{DB}.db_get_user",
            new_callable=AsyncMock,
            return_value=_user(),
        ),
        patch(
            f"{DB}.upsert_user_preferences",
            new_callable=AsyncMock,
            return_value=_prefs(),
        ) as mock_upsert,
        patch(
            f"{DB}.maybe_complete_onboarding",
            new_callable=AsyncMock,
        ),
    ):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"other_preference": {key: value}},
        )

    assert resp.status_code == 200
    assert mock_upsert.await_args.kwargs["other_preference"] == {key: value}


@pytest.mark.asyncio
async def test_update_preferences_unrelated_other_preference_keys_untouched(client):
    """A patch that never mentions the auto-approve keys must not leak them in
    as ``None`` alongside the key the client actually sent, or it would delete
    an auto-approve setting the client never touched."""
    with (
        patch(
            f"{DB}.db_get_user",
            new_callable=AsyncMock,
            return_value=_user(),
        ),
        patch(
            f"{DB}.upsert_user_preferences",
            new_callable=AsyncMock,
            return_value=_prefs(),
        ) as mock_upsert,
        patch(
            f"{DB}.maybe_complete_onboarding",
            new_callable=AsyncMock,
        ),
    ):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"other_preference": {"voice_input_enabled": True}},
        )

    assert resp.status_code == 200
    assert mock_upsert.await_args.kwargs["other_preference"] == {"voice_input_enabled": True}


@pytest.mark.asyncio
@pytest.mark.parametrize("column", ["other_preference", "model_preference"])
async def test_update_preferences_refuses_feature_overrides(client, column):
    """A grant is the server's to write: through this route a user could grant
    themselves a feature the ``grant`` gate keeps from them."""
    with (
        patch(f"{DB}.db_get_user", new_callable=AsyncMock, return_value=_user()),
        patch(f"{DB}.upsert_user_preferences", new_callable=AsyncMock) as mock_upsert,
    ):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={column: {"feature_overrides": {"org_connectors": True}}},
        )

    assert resp.status_code == 422
    mock_upsert.assert_not_awaited()


# ---------------------------------------------------------------------------
# DELETE /api/v1/users/me/preferences
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_delete_preferences(client):
    user = _user()
    with (
        patch(
            f"{DB}.db_get_user",
            new_callable=AsyncMock,
            return_value=user,
        ),
        patch(
            f"{DB}.db_delete_user_preferences",
            new_callable=AsyncMock,
        ) as delete,
        patch(
            f"{DB}.db_update_user",
            new_callable=AsyncMock,
        ),
    ):
        resp = await client.delete("/api/v1/users/me/preferences")

    assert resp.status_code == 200
    body = resp.json()
    assert body["success"] is True
    delete.assert_awaited_once_with("test-user-123")


@pytest.mark.asyncio
async def test_delete_preferences_user_not_found(client):
    with patch(
        f"{DB}.db_get_user",
        new_callable=AsyncMock,
        return_value=None,
    ):
        resp = await client.delete("/api/v1/users/me/preferences")

    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# GET /api/v1/users/me — access_tier from platform
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_get_user_access_tier_has_access(client):
    """When platform returns access_tier=0, user response reflects it."""
    result = {"user": _user(), "preferences": _prefs()}
    with (
        patch(
            f"{DB}.get_user_with_preferences",
            new_callable=AsyncMock,
            return_value=result,
        ),
        patch(
            "src.server.services.membership.read_membership",
            new_callable=AsyncMock,
            return_value={"access_tier": 0, "plan_display_name": "Pro"},
        ),
    ):
        resp = await client.get("/api/v1/users/me")

    assert resp.status_code == 200
    assert resp.json()["user"]["access_tier"] == 0
    assert resp.json()["user"]["plan_display_name"] == "Pro"


@pytest.mark.asyncio
async def test_get_user_access_tier_no_access(client):
    """When PLATFORM_SERVICE_URL is unset, access_tier defaults to -1."""
    result = {"user": _user(), "preferences": _prefs()}
    with (
        patch(
            f"{DB}.get_user_with_preferences",
            new_callable=AsyncMock,
            return_value=result,
        ),
        patch(
            "src.server.services.membership.read_membership",
            new_callable=AsyncMock,
            return_value={"access_tier": -1, "plan_display_name": None},
        ),
    ):
        resp = await client.get("/api/v1/users/me")

    assert resp.status_code == 200
    assert resp.json()["user"]["access_tier"] == -1
    assert resp.json()["user"]["plan_display_name"] is None


@pytest.mark.asyncio
async def test_get_user_unknown_membership_is_503_not_no_access(client):
    """The web sends a user whose tier reads -1 to the setup wizard, so a tier
    nobody could read answers 503 with the credit gate's shape instead."""
    result = {"user": _user(), "preferences": _prefs()}
    with (
        patch(
            f"{DB}.get_user_with_preferences",
            new_callable=AsyncMock,
            return_value=result,
        ),
        patch(
            "src.server.services.membership.read_membership",
            new_callable=AsyncMock,
            return_value=None,
        ),
    ):
        resp = await client.get("/api/v1/users/me")

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "15"
    assert resp.json()["detail"]["type"] == "service_unavailable"


@pytest.mark.asyncio
async def test_get_user_refresh_tier_asks_past_the_cache(client):
    result = {"user": _user(), "preferences": _prefs()}
    fetch = AsyncMock(return_value={"access_tier": 1, "plan_display_name": "Plus"})
    with (
        patch(
            f"{DB}.get_user_with_preferences",
            new_callable=AsyncMock,
            return_value=result,
        ),
        patch("src.server.services.membership.read_membership", new=fetch),
    ):
        resp = await client.get("/api/v1/users/me?refresh_tier=true")

    assert resp.status_code == 200
    assert fetch.await_args.kwargs == {"refresh": True}


@pytest.mark.asyncio
async def test_get_user_names_the_organization_only_through_the_door(client):
    from src.server.services.account_contract import NO_ORG, Account, Org
    from src.server.services.account import Standing

    result = {"user": _user(), "preferences": _prefs()}
    member = Account(org=Org(id="org-1", name="Acme"), features={"teams": True})
    seen = []
    for account in (member, NO_ORG, None):
        with (
            patch(f"{DB}.get_user_with_preferences", new_callable=AsyncMock, return_value=result),
            patch(
                "src.server.services.membership.read_membership",
                new_callable=AsyncMock,
                return_value={"access_tier": 0, "plan_display_name": "Pro"},
            ),
            patch(
                "src.server.services.account.read_standing",
                new_callable=AsyncMock,
                return_value=Standing(account, account),
            ),
        ):
            resp = await client.get("/api/v1/users/me")
        seen.append(resp.json()["user"]["organization"])
    assert seen == [{"id": "org-1", "name": "Acme", "suspended": False, "teams": []}, None, None]


@pytest.mark.asyncio
async def test_get_user_reports_the_effective_policy(client):
    from src.config.models import PolicyLayer
    from src.server.services.account_contract import NO_ORG, Account, Org
    from src.server.services.account import Standing

    result = {"user": _user(), "preferences": _prefs()}
    member = Account(
        org=Org(id="org-1", name="Acme"),
        features={"teams": True},
        policy=PolicyLayer.model_validate(
            {"models": {"allowed": ["m-b", "m-a"]}, "own_model_access": {"api_keys": False}}
        ),
    )
    seen = []
    for account in (member, NO_ORG, None):
        with (
            patch(f"{DB}.get_user_with_preferences", new_callable=AsyncMock, return_value=result),
            patch(
                "src.server.services.membership.read_membership",
                new_callable=AsyncMock,
                return_value={"access_tier": 0, "plan_display_name": "Pro"},
            ),
            patch(
                "src.server.services.account.read_standing",
                new_callable=AsyncMock,
                return_value=Standing(account, account),
            ),
            patch("src.server.services.account.deployment_policy", return_value=None),
        ):
            resp = await client.get("/api/v1/users/me")
        seen.append(resp.json()["user"]["policy"])
    assert seen == [
        {
            "models": {"allowed": ["m-b", "m-a"]},
            "own_model_access": {"api_keys": False, "subscriptions": True},
            "public_links": True,
            "trading": True,
            "own_machines": True,
            "user_connectors": True,
            "set_by": {
                "models.allowed": "organization",
                "own_model_access.api_keys": "organization",
            },
        },
        {
            "models": {"allowed": None},
            "own_model_access": {"api_keys": True, "subscriptions": True},
            "public_links": True,
            "trading": True,
            "own_machines": True,
            "user_connectors": True,
            "set_by": {},
        },
        None,
    ]


@pytest.mark.asyncio
async def test_a_membership_change_notice_takes_the_service_token_only(client):
    forget = AsyncMock()
    with (
        patch("src.server.utils.api._SERVICE_TOKEN", "svc"),
        patch("src.server.services.membership.forget_membership", new=forget),
    ):
        refused = await client.post("/api/v1/users/me/membership-changed")
        wrong = await client.post(
            "/api/v1/users/me/membership-changed",
            headers={"X-Service-Token": "nope", "X-User-Id": "user-9"},
        )
        ok = await client.post(
            "/api/v1/users/me/membership-changed",
            headers={"X-Service-Token": "svc", "X-User-Id": "user-9"},
        )
    assert (refused.status_code, wrong.status_code, ok.status_code) == (401, 401, 204)
    forget.assert_awaited_once_with("user-9", suspended=None)


@pytest.mark.asyncio
async def test_forgetting_a_membership_drops_the_entry_and_the_pause_only():
    cache = AsyncMock()
    with _platform(AsyncMock(), cache):
        from src.server.services.membership import forget_membership

        await forget_membership("user-123")
    cache.bump.assert_awaited_once_with(
        "platform_membership:epoch:user-123", 31 * 24 * 3600, also_set=None, also_delete=()
    )
    deleted = [c.args[0] for c in cache.delete.await_args_list]
    assert deleted == [
        "platform_membership:user-123",
        "platform_membership:unreachable:user-123",
    ]


class _MemoryCache:
    """The cache calls the membership read makes, kept in a dict, with the
    counter-guarded write checked at write time as Redis checks it."""

    def __init__(self):
        self.store: dict = {}

    async def mget(self, keys, strict=False):
        return [self.store.get(k) for k in keys]

    async def set(self, key, value, ttl=None):
        self.store[key] = value
        return True

    async def set_many(self, items):
        for key, value, _ttl in items:
            self.store[key] = value
        return True

    async def set_many_fenced(self, items, *, counter, delete=()):
        key, expected, _ttl = counter
        if int(self.store.get(key) or 0) != expected:
            return False
        await self.set_many(items)
        for key in delete:
            self.store.pop(key, None)
        return True

    async def delete(self, key, *more):
        return any([self.store.pop(k, None) is not None for k in (key, *more)])

    async def bump(self, key, ttl, *, also_set=None, also_delete=()):
        self.store[key] = int(self.store.get(key) or 0) + 1
        if also_set is not None:
            self.store[also_set[0]] = also_set[1]
        for k in also_delete:
            self.store.pop(k, None)
        return self.store[key]


@pytest.mark.asyncio
async def test_an_answer_given_before_a_change_notice_never_lands_after_it():
    """An ask that left before the notice and answers after it must not stand
    for five minutes, nor replace the fresher last-known record."""
    import asyncio

    member = {"valid": True, "access_tier": 2, "org": {"id": "o", "name": "Acme"}}
    removed = {"valid": True, "access_tier": 2}
    answers = [asyncio.Event(), asyncio.Event()]
    bodies = [member, removed]
    calls = []

    async def post(*_args, **_kwargs):
        n = len(calls)
        calls.append(n)
        await answers[n].wait()
        return httpx.Response(200, json=bodies[n])

    mock_client = AsyncMock()
    mock_client.post = AsyncMock(side_effect=post)
    cache = _MemoryCache()

    with _platform(mock_client, cache, door=True):
        from src.server.services.membership import (
            read_membership,
            forget_membership,
        )

        stale = asyncio.create_task(read_membership("u"))
        while not calls:
            await asyncio.sleep(0)
        await forget_membership("u")
        fresh = asyncio.create_task(read_membership("u"))
        answers[1].set()
        assert "org" not in await fresh
        answers[0].set()
        # The caller that asked first still gets the answer it waited for.
        assert (await stale)["org"] == {"id": "o", "name": "Acme"}

        assert len(calls) == 2
        again = await read_membership("u")
        assert len(calls) == 2, "the fresh entry serves the next read"
        assert "org" not in again
        assert "org" not in cache.store[f"platform_membership:last_known:v{ACCOUNT_CONTRACT}:u"]


@pytest.mark.asyncio
async def test_an_entry_from_before_the_epoch_reads_as_absent():
    """An entry written unguarded (an older worker) after a notice is not used."""
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(
        return_value=httpx.Response(200, json={"valid": True, "access_tier": 3})
    )
    cache = _mock_cache(PRO, last_known=PRO, epoch=1)

    with _platform(mock_client, cache, door=True):
        from src.server.services.membership import read_membership

        result = await read_membership("user-123")

    assert result == {"access_tier": 3, "plan_display_name": None}
    stamped = cache.set_many_fenced.await_args.args[0][0][1]
    assert stamped["membership_epoch"] == 1
    assert cache.set_many_fenced.await_args.kwargs["counter"] == (
        "platform_membership:epoch:user-123", 1, 31 * 24 * 3600
    )


@pytest.mark.asyncio
async def test_a_last_known_record_from_before_a_notice_keeps_only_its_plan():
    """The plan still stands in during an outage; the organization it names
    is from before the change and reads as unknown."""
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(side_effect=httpx.ConnectError("refused"))
    org = {"org": {"id": "o", "name": "Acme"}, "policy": {"x": 1}}
    cache = _mock_cache(
        None, last_known={**PRO, **org, "membership_epoch": 1}, epoch=4
    )

    with _platform(mock_client, cache, door=True):
        from src.server.services.membership import read_membership

        assert await read_membership("user-123") == {
            **PRO, "account_unknown": True,
        }


@pytest.mark.asyncio
async def test_a_last_known_record_under_the_current_epoch_stands_in_whole():
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(side_effect=httpx.ConnectError("refused"))
    org = {"org": {"id": "o", "name": "Acme"}}
    cache = _mock_cache(None, last_known={**PRO, **org, "membership_epoch": 4}, epoch=4)

    with _platform(mock_client, cache, door=True):
        from src.server.services.membership import read_membership

        assert await read_membership("user-123") == {**PRO, **org}


@pytest.mark.asyncio
async def test_a_notice_then_an_outage_leaves_the_organization_unknown():
    """The organization tightens and says so; the next ask times out. The
    answer from before the notice must not decide the organization."""
    member = {"valid": True, "access_tier": 2, "plan_display_name": "Pro",
              "org": {"id": "o", "name": "Acme"},
              "features": {"teams": True}}
    answers = [httpx.Response(200, json=member), httpx.ConnectError("timed out")]
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(side_effect=answers)
    cache = _MemoryCache()

    with (
        _platform(mock_client, cache, door=True),
        patch("src.server.services.account.is_feature_enabled_system", lambda k: True),
        patch("src.server.services.membership.is_feature_enabled_system", lambda k: True),
    ):
        from src.server.services.membership import forget_membership
        from src.server.services.membership import access_tier
        from src.server.services.account import account_for

        assert (await account_for("u")).org.name == "Acme"
        await forget_membership("u")
        assert await account_for("u") is None
        assert await access_tier("u") == 2, "the plan still stands in"


@pytest.mark.asyncio
async def test_an_ask_failing_after_a_notice_does_not_pause_the_user():
    """An ask out when the notice cleared the pause must not put it back, or
    reads would serve the old record without asking a reachable service."""
    import asyncio

    gate = asyncio.Event()

    async def post(*_args, **_kwargs):
        await gate.wait()
        raise httpx.ConnectError("timed out")

    mock_client = AsyncMock()
    mock_client.post = AsyncMock(side_effect=post)
    cache = _MemoryCache()

    with _platform(mock_client, cache, door=True):
        from src.server.services.membership import (
            read_membership,
            forget_membership,
        )

        stale = asyncio.create_task(read_membership("u"))
        while not mock_client.post.await_count:
            await asyncio.sleep(0)
        await forget_membership("u")
        gate.set()
        await stale
    assert "platform_membership:unreachable:u" not in cache.store


# ---------------------------------------------------------------------------
# read_membership / access_tier — direct unit tests
# ---------------------------------------------------------------------------


def _mock_cache(cached_value=None, *, last_known=None, paused=None, epoch=None):
    """A cache holding the 5-minute entry, the last-known membership, the
    unreachable pause and the change epoch, in the order the membership read
    asks for them."""
    cache = AsyncMock()
    cache.mget = AsyncMock(return_value=[cached_value, last_known, paused, epoch, None])
    cache.set = AsyncMock(return_value=True)
    cache.set_many = AsyncMock(return_value=True)
    cache.set_many_fenced = AsyncMock(return_value=True)
    return cache


LIMITS = "src.server.dependencies.usage_limits"


def _assert_paused_only(cache):
    """The failed ask wrote the pause, as the read always has, and nothing else."""
    cache.set_many.assert_not_awaited()
    cache.set_many_fenced.assert_not_awaited()
    cache.set.assert_awaited_once_with(
        "platform_membership:unreachable:user-123", True, ttl=15
    )


@pytest.mark.asyncio
async def test_access_tier_no_service_url():
    """Returns -1 immediately when PLATFORM_SERVICE_URL is unset."""
    with (
        patch(f"{LIMITS}.HOST_MODE", "platform"),
        patch("src.server.services.platform_client.HOST_MODE", "platform"),
        patch(f"{LIMITS}.PLATFORM_SERVICE_URL", ""),
        patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", ""),
    ):
        from src.server.services.membership import access_tier

        result = await access_tier("user-123")

    assert result == -1


@pytest.mark.asyncio
async def test_fetch_platform_membership_oss_mode_short_circuits():
    """HOST_MODE=oss skips the platform call even if PLATFORM_SERVICE_URL is set."""
    mock_client = AsyncMock()
    with (
        patch(f"{LIMITS}.HOST_MODE", "oss"),
        patch("src.server.services.platform_client.HOST_MODE", "oss"),
        patch(f"{LIMITS}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch("src.server.services.platform_client.get_http_client", return_value=mock_client),
    ):
        from src.server.services.membership import read_membership

        result = await read_membership("user-123")

    assert result == {"access_tier": -1, "plan_display_name": None}
    mock_client.post.assert_not_called()


@pytest.mark.asyncio
async def test_access_tier_returns_tier():
    """Returns tier when platform responds with access_tier."""
    mock_response = httpx.Response(
        200, json={"valid": True, "access_tier": 0}
    )
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(return_value=mock_response)
    cache = _mock_cache(cached_value=None)  # cache miss

    with (
        patch(f"{LIMITS}.HOST_MODE", "platform"),
        patch("src.server.services.platform_client.HOST_MODE", "platform"),
        patch(f"{LIMITS}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch(
            "src.server.services.platform_client.get_http_client",
            return_value=mock_client,
        ),
        patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
        patch("os.getenv", return_value="service-token"),
    ):
        from src.server.services.membership import access_tier

        result = await access_tier("user-123")

    assert result == 0

    (fresh_key, _, fresh_ttl), (known_key, _, known_ttl) = cache.set_many.await_args.args[0]
    assert fresh_key == "platform_membership:user-123"
    assert fresh_ttl == 300
    assert known_key == "platform_membership:last_known:user-123"
    assert known_ttl > fresh_ttl
    cache.set.assert_not_awaited()


@pytest.mark.asyncio
async def test_access_tier_cache_hit():
    """Returns cached value without calling platform."""
    cache = _mock_cache(cached_value={"access_tier": 1, "plan_display_name": "Pro"})
    mock_client = AsyncMock()

    with (
        patch(f"{LIMITS}.HOST_MODE", "platform"),
        patch("src.server.services.platform_client.HOST_MODE", "platform"),
        patch(f"{LIMITS}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch(
            "src.server.services.platform_client.get_http_client",
            return_value=mock_client,
        ),
        patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
    ):
        from src.server.services.membership import access_tier

        result = await access_tier("user-123")

    assert result == 1
    mock_client.post.assert_not_called()  # no HTTP call on cache hit


@pytest.mark.asyncio
async def test_fetch_platform_membership_caches_tier_and_plan_display_name_together():
    """Both fields share one cache entry — only one HTTP round-trip per 5 min."""
    mock_response = httpx.Response(
        200, json={"valid": True, "access_tier": 2, "plan_display_name": "Premium"}
    )
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(return_value=mock_response)
    cache = _mock_cache(cached_value=None)

    with (
        patch(f"{LIMITS}.HOST_MODE", "platform"),
        patch("src.server.services.platform_client.HOST_MODE", "platform"),
        patch(f"{LIMITS}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch("src.server.services.platform_client.get_http_client", return_value=mock_client),
        patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
        patch("os.getenv", return_value="token"),
    ):
        from src.server.services.membership import read_membership

        result = await read_membership("user-123")

    assert result == {"access_tier": 2, "plan_display_name": "Premium"}
    # The cached value carries both fields so a follow-up tier-only read is free.
    cached_value = cache.set_many.await_args.args[0][0][1]
    assert cached_value["access_tier"] == 2
    assert cached_value["plan_display_name"] == "Premium"


@pytest.mark.asyncio
async def test_access_tier_platform_error():
    """A 5xx is no answer: the tier is unknown, not -1, and nothing is cached
    in the membership's place."""
    mock_response = httpx.Response(500, text="Internal Server Error")
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(return_value=mock_response)
    cache = _mock_cache(cached_value=None)

    with (
        patch(f"{LIMITS}.HOST_MODE", "platform"),
        patch("src.server.services.platform_client.HOST_MODE", "platform"),
        patch(f"{LIMITS}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch(
            "src.server.services.platform_client.get_http_client",
            return_value=mock_client,
        ),
        patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
        patch("os.getenv", return_value="token"),
    ):
        from src.server.services.membership import access_tier

        result = await access_tier("user-123")

    assert result is None
    _assert_paused_only(cache)


@pytest.mark.asyncio
async def test_access_tier_network_error():
    """A refused connection is the platform restarting, not the user's plan."""
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(side_effect=httpx.ConnectError("refused"))
    cache = _mock_cache(cached_value=None)

    with (
        patch(f"{LIMITS}.HOST_MODE", "platform"),
        patch("src.server.services.platform_client.HOST_MODE", "platform"),
        patch(f"{LIMITS}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch(
            "src.server.services.platform_client.get_http_client",
            return_value=mock_client,
        ),
        patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
        patch("os.getenv", return_value="token"),
    ):
        from src.server.services.membership import access_tier

        result = await access_tier("user-123")

    assert result is None
    _assert_paused_only(cache)


def _platform(mock_client, cache, *, door=False):
    """The auth service asked about users; ``door`` opens ``teams`` too."""
    from contextlib import ExitStack

    stack = ExitStack()
    stack.enter_context(
        patch("src.server.services.account.is_feature_enabled_system", lambda k: door)
    )
    stack.enter_context(
        patch("src.server.services.membership.is_feature_enabled_system", lambda k: door)
    )
    stack.enter_context(patch(f"{LIMITS}.HOST_MODE", "platform"))
    stack.enter_context(patch("src.server.services.platform_client.HOST_MODE", "platform"))
    stack.enter_context(patch(f"{LIMITS}.PLATFORM_SERVICE_URL", "http://localhost:8003"))
    stack.enter_context(patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"))
    stack.enter_context(patch("src.server.services.platform_client.get_http_client", return_value=mock_client))
    stack.enter_context(
        patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache)
    )
    stack.enter_context(patch("os.getenv", return_value="token"))
    return stack


PRO = {"access_tier": 2, "plan_display_name": "Pro"}


@pytest.mark.asyncio
async def test_unreachable_platform_stands_in_the_last_known_membership():
    """The 5-minute entry running out mid-outage must not cost a paying user
    their plan: the last answer the platform gave stands in."""
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(side_effect=httpx.ConnectError("refused"))
    cache = _mock_cache(None, last_known=PRO)

    with _platform(mock_client, cache):
        from src.server.services.membership import read_membership

        assert await read_membership("user-123") == PRO

    _assert_paused_only(cache)


@pytest.mark.asyncio
async def test_an_answered_only_read_takes_no_stand_in():
    """A grant that must be the auth service's word now reads an outage as
    unknown, past the pause too, rather than as the last answer."""
    for paused in (False, True):
        mock_client = AsyncMock()
        mock_client.post = AsyncMock(side_effect=httpx.ConnectError("refused"))
        cache = _mock_cache(None, last_known=PRO, paused=paused)

        with _platform(mock_client, cache):
            from src.server.services.membership import read_membership

            assert await read_membership("user-123", recheck=True, answered_only=True) is None


@pytest.mark.asyncio
async def test_a_paused_user_is_not_asked_again():
    """A down or hanging platform is asked once per user per pause, not on
    every request, and the pause does not change what the user is told."""
    mock_client = AsyncMock()
    cache = _mock_cache(None, last_known=PRO, paused=True)

    with _platform(mock_client, cache):
        from src.server.services.membership import read_membership

        assert await read_membership("user-123") == PRO

    mock_client.post.assert_not_called()


@pytest.mark.asyncio
async def test_a_paused_user_with_nothing_on_record_is_unknown():
    mock_client = AsyncMock()
    cache = _mock_cache(None, paused=True)

    with _platform(mock_client, cache):
        from src.server.services.membership import access_tier

        assert await access_tier("user-123") is None

    mock_client.post.assert_not_called()


@pytest.mark.asyncio
async def test_refresh_asks_past_the_cache_and_the_pause():
    """Redeeming an invitation has to show the new plan at once."""
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(
        return_value=httpx.Response(200, json={"valid": True, "access_tier": 3})
    )
    cache = _mock_cache(PRO, last_known=PRO, paused=True)

    with _platform(mock_client, cache):
        from src.server.services.membership import read_membership

        result = await read_membership("user-123", refresh=True)

    assert result["access_tier"] == 3
    mock_client.post.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_failed_refresh_does_not_keep_the_plan_it_replaces():
    """The 5-minute entry goes even when the ask fails, so once the pause runs
    out the next request asks again rather than reading the old plan back."""
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(side_effect=httpx.ConnectError("refused"))
    cache = _mock_cache(PRO, last_known=PRO)

    with _platform(mock_client, cache):
        from src.server.services.membership import read_membership

        assert await read_membership("user-123", refresh=True) == PRO

    cache.delete.assert_awaited_once_with("platform_membership:user-123")


@pytest.mark.asyncio
async def test_a_refusal_asks_past_the_cache_and_leaves_it_in_place():
    """A plan bought minutes ago must count, and the cached plan must stay for
    the user's other reads while the ask is out, or each would ask too."""
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(
        return_value=httpx.Response(200, json={"valid": True, "access_tier": 3})
    )
    cache = _mock_cache(PRO, last_known=PRO)

    with _platform(mock_client, cache):
        from src.server.services.membership import access_tier

        assert await access_tier("user-123", recheck=True) == 3

    mock_client.post.assert_awaited_once()
    cache.delete.assert_not_awaited()
    cache.set_many.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_refusal_during_the_outage_pause_takes_the_last_known_plan():
    """A client retrying a refused model must not reach a platform that has
    just failed to answer: the pause holds for a refusal too."""
    mock_client = AsyncMock()
    cache = _mock_cache(PRO, last_known=PRO, paused=True)

    with _platform(mock_client, cache):
        from src.server.services.membership import access_tier

        assert await access_tier("user-123", recheck=True) == 2

    mock_client.post.assert_not_called()


@pytest.mark.asyncio
async def test_an_entry_without_a_last_known_record_seeds_one():
    """An older worker's entry carries no last-known record; without one, its
    expiry during an outage would leave the user with no plan on record."""
    mock_client = AsyncMock()
    cache = _mock_cache(PRO)

    with _platform(mock_client, cache):
        from src.server.services.membership import read_membership

        assert await read_membership("user-123") == PRO

    cache.set.assert_awaited_once_with(
        "platform_membership:last_known:user-123", PRO, ttl=30 * 24 * 3600
    )
    mock_client.post.assert_not_called()


@pytest.mark.asyncio
async def test_a_cached_no_plan_seeds_nothing():
    """An older worker caches -1 for a failed ask too, which is no answer."""
    cache = _mock_cache({"access_tier": -1, "plan_display_name": None})

    with _platform(AsyncMock(), cache):
        from src.server.services.membership import read_membership

        await read_membership("user-123")

    cache.set.assert_not_awaited()


@pytest.mark.asyncio
async def test_access_tier_missing_field():
    """Returns -1 when response lacks access_tier field."""
    mock_response = httpx.Response(200, json={"valid": True})
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(return_value=mock_response)
    cache = _mock_cache(cached_value=None)

    with (
        patch(f"{LIMITS}.HOST_MODE", "platform"),
        patch("src.server.services.platform_client.HOST_MODE", "platform"),
        patch(f"{LIMITS}.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch("src.server.services.platform_client.PLATFORM_SERVICE_URL", "http://localhost:8003"),
        patch(
            "src.server.services.platform_client.get_http_client",
            return_value=mock_client,
        ),
        patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
        patch("os.getenv", return_value="token"),
    ):
        from src.server.services.membership import access_tier

        result = await access_tier("user-123")

    assert result == -1


# ---------------------------------------------------------------------------
# PUT /api/v1/users/me/preferences — model_preference validation
# ---------------------------------------------------------------------------


@asynccontextmanager
async def _prefs_endpoint(stored_model_preference=None):
    """The preferences PUT with its DB reads stubbed, yielding the upsert mock."""
    upsert = AsyncMock(return_value=_prefs())
    with (
        patch(f"{DB}.db_get_user", new_callable=AsyncMock, return_value=_user()),
        patch(
            f"{DB}.db_get_user_preferences",
            new_callable=AsyncMock,
            return_value={"model_preference": stored_model_preference or {}},
        ),
        patch(f"{DB}.upsert_user_preferences", new=upsert),
        patch(f"{DB}.maybe_complete_onboarding", new_callable=AsyncMock),
    ):
        yield upsert


@pytest.mark.parametrize(
    "model_preference",
    [
        {"speed": "turbo"},
        {"speed": True},
        {"background_speed": "fast"},
        {"profiles": {"some-model": {"automation_speed": "flex"}}},
        {"prompt_guidance": "verbose"},
        {"compaction_profile": "enormous"},
        {"profiles": {"some-model": {"speed": "turbo"}}},
        {"native_compaction": "on"},
        {"profiles": {"some-model": {"native_compaction": "on"}}},
    ],
)
@pytest.mark.asyncio
async def test_bad_tuning_is_rejected_on_either_level(client, model_preference):
    """The account level is a real write path, not just a fallback for profiles.

    It used to skip validation entirely whenever ``profiles`` was absent, so a
    value the resolver knows nothing of reached the column it reads.
    """
    async with _prefs_endpoint() as upsert:
        resp = await client.put(
            "/api/v1/users/me/preferences", json={"model_preference": model_preference}
        )

    assert resp.status_code == 400
    upsert.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_summary_after_a_break_is_set_for_the_account_and_never_per_model(client):
    async with _prefs_endpoint() as upsert:
        refused = await client.put(
            "/api/v1/users/me/preferences",
            json={"model_preference": {"profiles": {"some-model": {"cold_compaction": True}}}},
        )
        saved = await client.put(
            "/api/v1/users/me/preferences", json={"model_preference": {"cold_compaction": False}}
        )

    assert refused.status_code == 400
    assert "unknown settings ['cold_compaction']" in refused.json()["detail"]
    assert saved.status_code == 200
    upsert.assert_awaited_once()


@pytest.mark.asyncio
async def test_what_a_suggestion_reads_is_one_of_two_or_automatic(client):
    async with _prefs_endpoint() as upsert:
        statuses = [
            (
                await client.put(
                    "/api/v1/users/me/preferences", json={"model_preference": {"suggestion_context": value}}
                )
            ).status_code
            for value in ("digest", "thread", None, "auto_thread", [])
        ]

    assert statuses == [200, 200, 200, 400, 400]
    assert upsert.await_count == 3


@pytest.mark.asyncio
async def test_valid_tuning_is_accepted_on_the_account_level(client):
    async with _prefs_endpoint() as upsert:
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"model_preference": {
                "speed": "fast", "wakeup_speed": "chat", "automation_speed": "chat",
                "background_speed": "flex", "prompt_guidance": "lean",
            }},
        )

    assert resp.status_code == 200
    upsert.assert_awaited_once()


@pytest.mark.asyncio
async def test_deleting_a_provider_a_stored_model_still_needs_is_rejected(client):
    """The invariant holds on the merged row, not on the request.

    A patch that only clears ``custom_providers`` names no model at all, so
    checking the request body alone let it through and left the stored model
    pointing at a provider that no longer existed.
    """
    stored = {
        "custom_providers": [{"name": "my-gw", "parent_provider": "openai"}],
        "custom_models": [
            {"name": "my-model", "model_id": "gpt-x", "provider": "my-gw"}
        ],
    }
    async with _prefs_endpoint(stored) as upsert:
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"model_preference": {"custom_providers": None}},
        )

    assert resp.status_code == 400
    assert "my-gw" in resp.json()["detail"]
    upsert.assert_not_awaited()


@pytest.mark.asyncio
async def test_adding_a_custom_model_the_policy_denies_is_refused_and_editing_one_is_not(client):
    from src.config.models import PolicyLayer
    from src.server.services.policy import merge

    denied = merge(None, PolicyLayer.model_validate({"own_model_access": {"api_keys": False}}))
    stored = {"custom_models": [{"name": "mine", "model_id": "gpt-x", "provider": "openai"}]}
    with patch(
        "src.server.services.account.require_policy", new_callable=AsyncMock, return_value=denied
    ) as policy:
        async with _prefs_endpoint(stored) as upsert:
            added = await client.put(
                "/api/v1/users/me/preferences",
                json={"model_preference": {"custom_models": [
                    *stored["custom_models"],
                    {"name": "new", "model_id": "gpt-y", "provider": "openai"},
                ]}},
            )
            assert added.status_code == 403
            assert added.json()["detail"]["rule"] == "own_model_access.api_keys"
            upsert.assert_not_awaited()

            policy.reset_mock()
            edited = await client.put(
                "/api/v1/users/me/preferences",
                json={"model_preference": {"custom_models": [
                    {"name": "mine", "model_id": "gpt-z", "provider": "openai"},
                ]}},
            )
    assert edited.status_code == 200
    policy.assert_not_awaited()


# ---------------------------------------------------------------------------
# PUT /users/me/preferences: a changed default model and existing threads
# ---------------------------------------------------------------------------


@asynccontextmanager
async def _default_change(moved=0):
    """The PUT with the reassignment stubbed; the before and after views come
    from the row read under the profile lock and the row the upsert returns."""
    carry = AsyncMock(return_value=moved)
    async with _prefs_endpoint() as upsert:
        upsert.return_value = {
            **_prefs(),
            "model_preference": {"preferred_model": "m-b"},
        }
        with (
            patch(
                f"{DB}.db_lock_user_preferences",
                new_callable=AsyncMock,
                return_value={"model_preference": {"preferred_model": "m-a"}},
            ),
            patch(f"{DB}.carry_default_change", new=carry),
        ):
            yield upsert, carry


@pytest.mark.asyncio
async def test_a_default_change_reports_the_threads_it_moved(client):
    async with _default_change(moved=3) as (upsert, carry):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={
                "model_preference": {"preferred_model": "m-b"},
                "apply_default_to": "existing_threads",
            },
        )

    assert resp.status_code == 200
    assert resp.json()["threads_reassigned"] == 3
    carry.assert_awaited_once_with(
        "test-user-123",
        before={"preferred_model": "m-a"},
        after={"preferred_model": "m-b"},
        apply_to="existing_threads",
        conn=ANY,
    )
    # A one-shot answer, never stored.
    assert "apply_default_to" not in upsert.await_args.kwargs
    assert "apply_default_to" not in upsert.await_args.kwargs["model_preference"]


@pytest.mark.asyncio
async def test_a_write_naming_no_default_moves_no_threads(client):
    async with _default_change() as (_upsert, carry):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={
                "model_preference": {"default_model_scope": "existing_threads"},
                "apply_default_to": "existing_threads",
            },
        )

    assert resp.status_code == 200
    assert resp.json()["threads_reassigned"] == 0
    carry.assert_not_awaited()


@pytest.mark.parametrize("scope", ["ask", "new_threads", "existing_threads", None])
@pytest.mark.asyncio
async def test_a_known_default_model_scope_is_saved(client, scope):
    async with _default_change() as (upsert, _carry):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"model_preference": {"default_model_scope": scope}},
        )

    assert resp.status_code == 200
    assert upsert.await_args.kwargs["model_preference"] == {"default_model_scope": scope}


@pytest.mark.parametrize("scope", ["always", 1, ["existing_threads"]])
@pytest.mark.asyncio
async def test_an_unknown_default_model_scope_is_rejected(client, scope):
    async with _default_change() as (upsert, _carry):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"model_preference": {"default_model_scope": scope}},
        )

    assert resp.status_code == 400
    assert "default_model_scope" in resp.json()["detail"]
    upsert.assert_not_awaited()


@pytest.mark.parametrize("follows", ["primary", "deployment", None])
@pytest.mark.asyncio
async def test_a_known_background_follows_is_saved(client, follows):
    async with _default_change() as (upsert, _carry):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"model_preference": {"background_follows": follows}},
        )

    assert resp.status_code == 200
    assert upsert.await_args.kwargs["model_preference"] == {"background_follows": follows}


@pytest.mark.parametrize("follows", ["auto", 1, ["deployment"]])
@pytest.mark.asyncio
async def test_an_unknown_background_follows_is_rejected(client, follows):
    async with _default_change() as (upsert, _carry):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"model_preference": {"background_follows": follows}},
        )

    assert resp.status_code == 400
    assert resp.json()["detail"].startswith("background_follows must be one of")
    upsert.assert_not_awaited()


@pytest.mark.asyncio
async def test_choosing_auto_for_the_background_model_is_a_default_change(client):
    """Auto moves what an unset Background model default runs, so threads on
    the old one move with it like any other default change."""
    async with _default_change(moved=2) as (_upsert, carry):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={
                "model_preference": {"background_follows": "deployment"},
                "apply_default_to": "existing_threads",
            },
        )

    assert resp.status_code == 200
    assert resp.json()["threads_reassigned"] == 2
    carry.assert_awaited_once()


@pytest.mark.asyncio
async def test_an_unknown_apply_default_to_is_422(client):
    async with _default_change() as (upsert, _carry):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={
                "model_preference": {"preferred_model": "m-b"},
                "apply_default_to": "ask",
            },
        )

    assert resp.status_code == 422
    upsert.assert_not_awaited()


# ---------------------------------------------------------------------------
# /users/me/preferences: model keys before their rename
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bag", ["model_preference", "other_preference"])
@pytest.mark.parametrize(
    "old, new, value",
    [
        ("preferred_flash_model", "preferred_background_model", "m-bg"),
        # A deletion is refused too: no reader looks under the old name.
        ("preferred_flash_model", "preferred_background_model", None),
        ("flash_follows", "background_follows", "deployment"),
        ("fast_mode", "speed", True),
        ("profiles", None, {"m-b": {"fast_mode": True}}),
    ],
)
@pytest.mark.asyncio
async def test_an_old_model_key_is_refused_naming_the_new_one(client, bag, old, new, value):
    async with _default_change() as (upsert, _carry):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={bag: {old: value}},
        )

    assert resp.status_code == 400
    renamed = f"{old} was renamed to {new}" if new else "fast_mode was renamed to speed"
    assert resp.json()["detail"] == renamed
    upsert.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_old_model_key_is_refused_beside_its_new_name(client):
    async with _default_change() as (upsert, _carry):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={
                "model_preference": {
                    "preferred_flash_model": "m-old",
                    "preferred_background_model": "m-new",
                }
            },
        )

    assert resp.status_code == 400
    upsert.assert_not_awaited()


@pytest.mark.asyncio
async def test_preferences_answer_under_the_stored_names_only(client):
    stored = {
        "preferred_model": "m-a",
        "preferred_background_model": "m-bg",
        "background_follows": "deployment",
    }
    with (
        patch(f"{DB}.db_get_user", new_callable=AsyncMock, return_value=_user()),
        patch(
            f"{DB}.db_get_user_preferences",
            new_callable=AsyncMock,
            return_value={**_prefs(), "model_preference": dict(stored)},
        ),
    ):
        resp = await client.get("/api/v1/users/me/preferences")

    assert resp.status_code == 200
    assert resp.json()["model_preference"] == stored


# ---------------------------------------------------------------------------
# PUT /users/me/preferences: other_preference.subagents_default
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("value", [True, False, None])
@pytest.mark.asyncio
async def test_a_boolean_subagents_default_is_saved(client, value):
    """true and false are stored; null reaches the merge, which deletes the key."""
    async with _prefs_endpoint() as upsert:
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"other_preference": {"subagents_default": value}},
        )

    assert resp.status_code == 200
    assert upsert.await_args.kwargs["other_preference"] == {"subagents_default": value}


@pytest.mark.parametrize("value", ["false", "nope", 0, 1, {"on": False}, [False]])
@pytest.mark.asyncio
async def test_a_non_boolean_subagents_default_is_rejected(client, value):
    """The thread gate reads only a stored JSON false as off, so anything else
    would look like a choice in Settings and change nothing."""
    async with _prefs_endpoint() as upsert:
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"other_preference": {"subagents_default": value}},
        )

    assert resp.status_code == 400
    assert "subagents_default" in resp.json()["detail"]
    upsert.assert_not_awaited()


# ---------------------------------------------------------------------------
# PUT /users/me/preferences: the structured profile
# ---------------------------------------------------------------------------


@asynccontextmanager
async def _profile_endpoint(stored=None, read_before_lock=None):
    """The preferences PUT with ``stored`` as the row read under the profile
    lock (the one the structured keys are checked against) and
    ``read_before_lock`` as the earlier unlocked read, yielding the upsert,
    the completion check, and the unlocked read."""
    upsert = AsyncMock(return_value=_prefs())
    read = AsyncMock(return_value=read_before_lock)
    with (
        patch(f"{DB}.db_get_user", new_callable=AsyncMock, return_value=_user()),
        patch(f"{DB}.db_get_user_preferences", new=read),
        patch(f"{DB}.db_lock_user_preferences", new_callable=AsyncMock, return_value=stored),
        patch(f"{DB}.upsert_user_preferences", new=upsert),
        patch(f"{DB}.maybe_complete_onboarding", new_callable=AsyncMock) as complete,
    ):
        yield upsert, complete, read


@pytest.mark.asyncio
async def test_the_profile_form_is_saved_in_its_stored_spelling_and_completes_onboarding(client):
    """What is saved is what the check hands back, not what was sent. The
    rules themselves are pinned in ``tests/unit/server/models/
    test_structured_preferences.py``."""
    async with _profile_endpoint() as (upsert, complete, _read):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={
                "risk_preference": {"risk_level": "Moderate"},
                "investment_preference": {"markets": ["us", "HK", "us"], "sectors": ["Real Estate"]},
                "agent_preference": {"research_depth": "Light", "output_format": ["Visual", "text", "visual"], "tone": "terse"},
            },
        )

    assert resp.status_code == 200
    assert upsert.await_args.kwargs["risk_preference"] == {"risk_level": "moderate"}
    assert upsert.await_args.kwargs["investment_preference"] == {
        "markets": ["us", "hk"],
        "sectors": ["real_estate"],
    }
    assert upsert.await_args.kwargs["agent_preference"] == {
        "research_depth": "light",
        "output_format": ["visual", "text"],
        "tone": "terse",
    }
    complete.assert_awaited_once_with("test-user-123")


@pytest.mark.asyncio
async def test_every_bad_value_is_named_in_one_422(client):
    async with _profile_endpoint() as (upsert, complete, _read):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={
                "risk_preference": {"risk_level": "yolo"},
                "investment_preference": {"markets": ["uk"], "horizon": "decades"},
                "agent_preference": {"proactivity": "always"},
            },
        )

    assert resp.status_code == 422
    detail = resp.json()["detail"]
    assert detail.startswith("risk_preference.risk_level: ")
    for path in (
        "risk_preference.risk_level",
        "investment_preference.markets[0]",
        "investment_preference.horizon",
        "agent_preference.proactivity",
    ):
        assert path in detail
    upsert.assert_not_awaited()
    complete.assert_not_awaited()


@pytest.mark.asyncio
async def test_null_reaches_the_merge_as_a_deletion(client):
    async with _profile_endpoint() as (upsert, _complete, _read):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={
                "risk_preference": {"risk_level": None},
                "investment_preference": {"markets": None, "sectors": None},
                "agent_preference": {"research_depth": None, "proactivity": None},
            },
        )

    assert resp.status_code == 200
    assert upsert.await_args.kwargs["risk_preference"] == {"risk_level": None}
    assert upsert.await_args.kwargs["investment_preference"] == {"markets": None, "sectors": None}
    assert upsert.await_args.kwargs["agent_preference"] == {"research_depth": None, "proactivity": None}


@pytest.mark.asyncio
async def test_output_format_is_checked_with_the_structured_keys(client):
    """Settings sends a ranking, or null to let the agent decide; a format
    outside the ranking's vocabulary is a 422 like every structured key's."""
    async with _profile_endpoint() as (upsert, _complete, _read):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"agent_preference": {"research_depth": "thorough", "output_format": ["visual", "pdf"]}},
        )

    assert resp.status_code == 422
    assert resp.json()["detail"].startswith("agent_preference.output_format[1]: 'pdf' is not one of")
    upsert.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_value_the_row_already_holds_passes_whatever_it_is(client):
    """``horizon`` was free text before it had a vocabulary; a form that sends
    the stored value back unchanged must not be refused for it."""
    stored = {"investment_preference": {"horizon": "long_term", "sectors": ["Tech & AI"]}}
    async with _profile_endpoint(stored) as (upsert, _complete, _read):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={
                "investment_preference": {
                    "horizon": "long_term",
                    "sectors": ["Tech & AI"],
                    "markets": ["us"],
                }
            },
        )

    assert resp.status_code == 200
    assert upsert.await_args.kwargs["investment_preference"] == {
        "horizon": "long_term",
        "sectors": ["Tech & AI"],
        "markets": ["us"],
    }


@pytest.mark.asyncio
async def test_a_value_the_row_held_only_before_the_lock_is_checked_again(client):
    """Another write can replace the row between the unlocked read and the
    lock. The unchanged-value exemption holds against the locked row only, so
    the stale ``long_term`` must not be written back over a newer valid one."""
    before_lock = {"investment_preference": {"horizon": "long_term"}}
    under_lock = {"investment_preference": {"horizon": "years"}}
    async with _profile_endpoint(under_lock, read_before_lock=before_lock) as (upsert, complete, _read):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={"investment_preference": {"horizon": "long_term"}},
        )

    assert resp.status_code == 422
    assert resp.json()["detail"].startswith("investment_preference.horizon: ")
    upsert.assert_not_awaited()
    complete.assert_not_awaited()


@pytest.mark.asyncio
async def test_free_text_keys_pass_untouched_without_a_read(client):
    async with _profile_endpoint() as (upsert, _complete, read):
        resp = await client.put(
            "/api/v1/users/me/preferences",
            json={
                "risk_preference": {"risk_level": None, "risk_tolerance": "Whatever I like", "tolerance": 7},
                "investment_preference": {"holding_period": "a few years"},
                "agent_preference": {"output_format": None, "tone": "terse"},
            },
        )

    assert resp.status_code == 200
    assert upsert.await_args.kwargs["risk_preference"] == {
        "risk_level": None,
        "risk_tolerance": "Whatever I like",
        "tolerance": 7,
    }
    assert upsert.await_args.kwargs["agent_preference"] == {"output_format": None, "tone": "terse"}
    # A null sets no structured key, so there is nothing to check it against.
    read.assert_not_awaited()


@pytest.mark.asyncio
async def test_users_me_reports_when_the_account_was_created(client):
    """The web's new-user rule reads it."""
    created = datetime(2026, 10, 1, 12, 0, tzinfo=timezone.utc)
    result = {"user": _user(created_at=created), "preferences": None}
    with (
        patch(f"{DB}.get_user_with_preferences", new_callable=AsyncMock, return_value=result),
        patch(
            "src.server.services.membership.read_membership",
            new_callable=AsyncMock,
            return_value={},
        ),
    ):
        resp = await client.get("/api/v1/users/me")

    assert resp.status_code == 200
    assert resp.json()["user"]["created_at"] == "2026-10-01T12:00:00Z"


@pytest.mark.asyncio
async def test_an_avatar_past_the_storage_cap_is_refused_unread(client):
    from starlette.datastructures import UploadFile

    cap = 10 * 1024 * 1024
    with (
        patch(f"{DB}.db_get_user", AsyncMock(return_value=_user())),
        patch(f"{DB}.upload_bytes") as stored,
        patch.object(UploadFile, "read", AsyncMock()) as read,
    ):
        answer = await client.post(
            "/api/v1/users/me/avatar", files={"file": ("me.png", bytes(cap + 1), "image/png")}
        )

    assert answer.status_code == 413
    read.assert_not_awaited()
    stored.assert_not_called()
