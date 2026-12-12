"""The sign-in providers a pack records on the accounts it writes
(``ServerPart.auth_providers``), and the pack API that writes them
(``src.server.pack_api.users``)."""

from __future__ import annotations

import logging
import sys
import types
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from psycopg.pq import TransactionStatus

import src.packs as packs
from src.config.pack_roots import DEFAULT_ROOT
from src.packs import Pack, PackError, ServerPart
from src.server.database import user as user_db
from src.server.services import account_providers
from src.server.services.account_providers import AccountRefused, kept_email_providers


def _conn(*, autocommit: bool = True, status=TransactionStatus.IDLE) -> SimpleNamespace:
    """A caller's connection, as far as the pack API reads it."""
    return SimpleNamespace(
        autocommit=autocommit, info=SimpleNamespace(transaction_status=status)
    )


def _writes(name: str, *providers: str) -> Pack:
    return Pack(name=name, server=ServerPart(auth_providers=providers))


def _guard_lines(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if "[guard:" in r.getMessage()]


@pytest.fixture(autouse=True)
def _every_refusal_logs(monkeypatch):
    # Every refusal writes its line, whatever an earlier test refused.
    monkeypatch.setattr("src.utils.refusals._seen", {})


@pytest.fixture
def db(monkeypatch) -> AsyncMock:
    """The base's upsert, which a refused write never reaches."""
    upsert = AsyncMock(return_value={"user_id": "u1", "auth_provider": "kiosk_staff"})
    monkeypatch.setattr(user_db, "create_user_from_auth", upsert)
    return upsert


@pytest.fixture
def dropped(monkeypatch) -> AsyncMock:
    """The drop of the cached prompt profile."""
    drop = AsyncMock()
    monkeypatch.setattr(user_db, "invalidate_user_profile_cache", drop)
    return drop


# --- the declaration -------------------------------------------------------------


def test_with_no_pack_on_disk_every_account_follows_its_sign_in(deploy):
    deploy(on_disk=())
    assert kept_email_providers() == frozenset()


@pytest.mark.parametrize("running", [("kiosk",), ()])
def test_a_packs_accounts_keep_their_address_whether_or_not_it_runs(deploy, running):
    deploy(*running, on_disk=(_writes("kiosk", "kiosk_staff", "kiosk_guest"), Pack(name="bare")))
    assert kept_email_providers() == {"kiosk_staff", "kiosk_guest"}


@pytest.mark.parametrize("running", [("one", "one_two"), ("one",), ()])
def test_two_packs_on_disk_declaring_one_provider_are_refused(deploy, running):
    # Both names carry each pack's own: ``one`` + ``_two_x``, ``one_two`` + ``_x``.
    with pytest.raises(
        PackError, match="'one' and 'one_two' both declare the sign-in provider 'one_two_x'"
    ):
        deploy(*running, on_disk=(_writes("one", "one_two_x"), _writes("one_two", "one_two_x")))


def _load(monkeypatch, providers) -> Pack:
    """Loads a pack ``probe`` declaring ``providers``, as a pack on disk is."""
    module = types.ModuleType("src.packs.probe.pack")
    module.PACK = Pack(name="probe", server=ServerPart(auth_providers=providers))
    monkeypatch.setitem(sys.modules, "src.packs.probe", types.ModuleType("src.packs.probe"))
    monkeypatch.setitem(sys.modules, "src.packs.probe.pack", module)
    return packs._load_pack("probe", DEFAULT_ROOT / "probe")


@pytest.mark.parametrize(
    ("providers", "problem"),
    [
        # Names the pack does not own: the sign-in server's, the base's,
        # another pack's, or its own name with nothing after it.
        (("email",), "'email', which is not probe_<word>"),
        (("google",), "'google', which is not probe_<word>"),
        (("shared_workspace",), "'shared_workspace', which is not probe_<word>"),
        (("other_staff",), "'other_staff', which is not probe_<word>"),
        (("probe",), "'probe', which is not probe_<word>"),
        (("probe_",), "'probe_', which is not probe_<word>"),
        # Names no account row could carry.
        (("Probe_staff",), "not an identifier in lower case"),
        ((" probe_staff",), "not an identifier in lower case"),
        (("probe_" + "s" * 45,), "longer than the 50 characters"),
        # Not a tuple of names: a string would be read letter by letter.
        ("probe_staff", "is a tuple of names"),
        (["probe_staff"], "is a tuple of names"),
        ((3,), "is a tuple of names"),
    ],
)
def test_a_provider_that_is_not_the_packs_own_stops_the_load(monkeypatch, providers, problem):
    with pytest.raises(PackError, match=problem):
        _load(monkeypatch, providers)


def test_a_provider_of_the_packs_own_loads(monkeypatch):
    assert _load(monkeypatch, ("probe_staff", "probe_2")).server.auth_providers == (
        "probe_staff",
        "probe_2",
    )


def test_the_bases_holder_provider_is_refused_though_the_pack_name_rule_takes_it(deploy):
    from src.server.database.shared_workspaces import HOLDER_AUTH_PROVIDER

    shared = _writes("shared", HOLDER_AUTH_PROVIDER)
    packs._refuse_foreign_providers(shared, "src/packs/shared/pack.py")  # the rule passes it
    with pytest.raises(
        PackError,
        match=f"the pack 'shared' declares the sign-in provider '{HOLDER_AUTH_PROVIDER}', "
        f"which the base records on a shared workspace's holder rows",
    ):
        deploy(on_disk=(shared,))


def test_one_of_the_servers_own_parts_declaring_a_provider_stops_the_start(monkeypatch):
    from src.server import builtin

    part = Pack(name="server.probe", server=ServerPart(auth_providers=("probe_staff",)))
    monkeypatch.setattr(builtin, "BUILTIN", (*builtin.BUILTIN, part))
    with pytest.raises(PackError, match="the part 'server.probe' declares sign-in providers"):
        builtin.check_clashes()


# --- writing an account ----------------------------------------------------------


@pytest.mark.asyncio
async def test_a_pack_writes_an_account_under_its_own_provider(deploy, db, dropped):
    from src.server.pack_api.users import create_user_from_auth

    deploy("kiosk", on_disk=(_writes("kiosk", "kiosk_staff"),))
    conn = _conn()

    row = await create_user_from_auth(
        "u1", auth_provider="kiosk_staff", email=" Real@Example.COM ", name="Ann", conn=conn
    )

    assert row == {"user_id": "u1", "auth_provider": "kiosk_staff"}
    db.assert_awaited_once_with(
        "u1",
        # Stored as the sign-in server stores an address.
        email="real@example.com",
        name="Ann",
        avatar_url=None,
        auth_provider="kiosk_staff",
        timezone=None,
        locale=None,
        # Another provider's row is never written.
        own_rows_only=True,
        conn=conn,
    )
    # The name may have changed, and the agent's prompt reads it from a cache.
    dropped.assert_awaited_once_with("u1")


@pytest.mark.asyncio
async def test_a_blank_value_given_counts_as_none(deploy, db, dropped):
    from src.server.pack_api.users import create_user_from_auth

    deploy("kiosk", on_disk=(_writes("kiosk", "kiosk_staff"),))
    await create_user_from_auth(
        "u1", auth_provider="kiosk_staff", email="   ", name=" ", avatar_url="",
        timezone="", locale="  ",
    )

    # None keeps what the row holds, so a blank never blanks it out.
    given = db.await_args.kwargs
    assert [given[k] for k in ("email", "name", "avatar_url", "timezone", "locale")] == [None] * 5
    # The profile also carries the time zone and locale: any write drops it.
    dropped.assert_awaited_once_with("u1")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("running", "provider"),
    [
        (("kiosk",), "email"),  # one no pack declares
        ((), "kiosk_staff"),  # one only a pack that does not run declares
    ],
)
async def test_a_write_under_a_provider_no_running_pack_declares_is_refused(
    deploy, db, caplog, running, provider
):
    from src.server.pack_api.users import create_user_from_auth

    deploy(*running, on_disk=(_writes("kiosk", "kiosk_staff"),))

    with caplog.at_level(logging.WARNING), pytest.raises(AccountRefused):
        await create_user_from_auth("u1", auth_provider=provider, email="real@example.com")

    db.assert_not_awaited()
    assert _guard_lines(caplog) == [
        f"[guard:users.provider_undeclared] Did not write account u1 under the sign-in "
        f"provider {provider!r}: no running pack declares it in ServerPart.auth_providers, "
        f"so the account would lose its address at the next sign-in"
    ]


@pytest.mark.asyncio
async def test_an_account_of_another_provider_is_refused(deploy, db, dropped, caplog):
    from src.server.pack_api.users import create_user_from_auth

    deploy("kiosk", on_disk=(_writes("kiosk", "kiosk_staff"),))
    db.return_value = None  # the upsert found the row another provider's

    with caplog.at_level(logging.WARNING), pytest.raises(AccountRefused, match="not one of"):
        await create_user_from_auth(
            "u1", auth_provider="kiosk_staff", email="real@example.com", name="Ann"
        )

    assert _guard_lines(caplog) == [
        "[guard:users.provider_taken] Did not write account u1 under the sign-in provider "
        "'kiosk_staff': the account records another provider, or none and an address, so "
        "its sign-in owns it"
    ]
    dropped.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_address_longer_than_the_column_is_refused(deploy, db, caplog):
    from src.server.pack_api.users import create_user_from_auth

    deploy("kiosk", on_disk=(_writes("kiosk", "kiosk_staff"),))

    with caplog.at_level(logging.WARNING), pytest.raises(AccountRefused, match="255"):
        await create_user_from_auth(
            "u1", auth_provider="kiosk_staff", email="a" * 250 + "@example.com"
        )

    db.assert_not_awaited()
    assert _guard_lines(caplog) == [
        "[guard:users.email_too_long] Did not write account u1: its address is longer than "
        "the 255 characters an account's email holds"
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "conn",
    [
        _conn(autocommit=False),  # commits when the caller says
        _conn(status=TransactionStatus.INTRANS),  # inside the caller's transaction block
        _conn(status=TransactionStatus.INERROR),
    ],
    ids=["not-autocommit", "in-transaction", "failed-transaction"],
)
@pytest.mark.parametrize("call", ["create", "fill"])
async def test_a_connection_that_would_commit_after_the_drop_is_refused(
    deploy, db, filled, dropped, caplog, conn, call
):
    """The cached profile is dropped once the call has written, so the write
    must have committed by then."""
    from src.server.pack_api.users import create_user_from_auth, fill_profile

    deploy("kiosk", on_disk=(_writes("kiosk", "kiosk_staff"),))

    with caplog.at_level(logging.WARNING), pytest.raises(ValueError, match="autocommit"):
        if call == "create":
            await create_user_from_auth(
                "u1", auth_provider="kiosk_staff", email="real@example.com", conn=conn
            )
        else:
            await fill_profile(
                "u1", auth_provider="kiosk_staff", name="Ann", avatar_url=None,
                email="real@example.com", conn=conn,
            )

    db.assert_not_awaited()
    filled.assert_not_awaited()
    dropped.assert_not_awaited()
    doing = "write" if call == "create" else "fill in"
    assert _guard_lines(caplog) == [
        f"[guard:users.conn_in_transaction] Did not {doing} account u1: the connection "
        f"given is not in autocommit outside a transaction, so the write would commit "
        f"after the cached profile is dropped"
    ]


@pytest.mark.asyncio
async def test_the_provider_is_a_keyword_a_write_must_give():
    from src.server.pack_api.users import create_user_from_auth, fill_profile

    with pytest.raises(TypeError):
        await create_user_from_auth("u1", "real@example.com")
    with pytest.raises(TypeError):
        await fill_profile("u1", name="Ann", avatar_url=None)


# --- filling in a profile --------------------------------------------------------


@pytest.fixture
def filled(monkeypatch) -> AsyncMock:
    """The base's fill, as the database answers it."""
    fill = AsyncMock(return_value=True)
    monkeypatch.setattr(user_db, "fill_profile", fill)
    return fill


@pytest.mark.asyncio
async def test_a_profile_is_filled_on_the_named_providers_account(deploy, filled):
    from src.server.pack_api.users import fill_profile

    deploy("kiosk", on_disk=(_writes("kiosk", "kiosk_staff"),))
    conn = _conn()

    assert await fill_profile(
        "u1", auth_provider="kiosk_staff", name="Ann", avatar_url=None,
        email="Ann@Example.com", conn=conn,
    ) is True
    filled.assert_awaited_once_with(
        "u1",
        auth_provider="kiosk_staff",
        name="Ann",
        avatar_url=None,
        email="ann@example.com",
        conn=conn,
    )


@pytest.mark.asyncio
async def test_a_blank_name_or_picture_is_not_filled(deploy, filled):
    from src.server.pack_api.users import fill_profile

    deploy("kiosk", on_disk=(_writes("kiosk", "kiosk_staff"),))
    await fill_profile("u1", auth_provider="kiosk_staff", name="  ", avatar_url="")

    given = filled.await_args.kwargs
    assert (given["name"], given["avatar_url"]) == (None, None)


@pytest.mark.asyncio
async def test_one_pack_cannot_fill_another_packs_account(deploy, filled, caplog):
    from src.server.pack_api.users import fill_profile

    deploy("kiosk", "reader", on_disk=(_writes("kiosk", "kiosk_staff"), _writes("reader", "reader_x")))
    filled.return_value = None  # the row is recorded under ``reader_x``

    with caplog.at_level(logging.WARNING), pytest.raises(AccountRefused):
        await fill_profile("u1", auth_provider="kiosk_staff", name="Ann", avatar_url=None)

    # The write asked for the named provider's row alone, not any running pack's.
    assert filled.await_args.kwargs["auth_provider"] == "kiosk_staff"
    assert _guard_lines(caplog) == [
        "[guard:users.provider_taken] Did not fill in account u1 under the sign-in provider "
        "'kiosk_staff': the account records another provider, or none and an address, so "
        "its sign-in owns it"
    ]


@pytest.mark.asyncio
async def test_a_fill_under_a_provider_no_running_pack_declares_is_refused(
    deploy, filled, caplog
):
    from src.server.pack_api.users import fill_profile

    deploy(on_disk=(_writes("kiosk", "kiosk_staff"),))

    with caplog.at_level(logging.WARNING), pytest.raises(AccountRefused):
        await fill_profile("u1", auth_provider="kiosk_staff", name="Ann", avatar_url=None)

    filled.assert_not_awaited()
    assert _guard_lines(caplog) == [
        "[guard:users.provider_undeclared] Did not fill in account u1 under the sign-in "
        "provider 'kiosk_staff': no running pack declares it in ServerPart.auth_providers, "
        "so the account would lose its address at the next sign-in"
    ]


@pytest.mark.asyncio
async def test_a_missing_account_is_not_filled_and_not_refused(deploy, filled, caplog):
    from src.server.pack_api.users import fill_profile

    deploy("kiosk", on_disk=(_writes("kiosk", "kiosk_staff"),))
    filled.return_value = False

    with caplog.at_level(logging.WARNING):
        assert await fill_profile(
            "u1", auth_provider="kiosk_staff", name="Ann", avatar_url=None
        ) is False
    assert _guard_lines(caplog) == []


def test_the_pack_api_names_the_bases_functions():
    from src.server.pack_api import users

    assert users.create_user_from_auth is account_providers.create_user_from_auth
    assert users.fill_profile is account_providers.fill_profile
    assert users.AccountRefused is AccountRefused
