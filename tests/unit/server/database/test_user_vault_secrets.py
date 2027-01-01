"""Vault CRUD: one vault per user, shared by all of their workspaces."""

from __future__ import annotations

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

import src.server.database.user_vault_secrets as uvs


@pytest.fixture
def vault_mock_db(mock_cursor):
    conn = AsyncMock()

    @asynccontextmanager
    async def _cursor_cm(**kwargs):
        yield mock_cursor

    @asynccontextmanager
    async def _transaction():
        yield

    conn.cursor = _cursor_cm
    conn.transaction = _transaction

    @asynccontextmanager
    async def _fake_connection(conn_in=None):
        yield conn_in if conn_in is not None else conn

    with (
        patch.object(uvs, "get_db_connection", new=_fake_connection),
        patch.object(uvs, "_get_encryption_key", return_value="test-key"),
        patch.object(uvs, "encryption_configured", return_value=True),
    ):
        yield mock_cursor


# ---------------------------------------------------------------------------
# reveal_user_secret
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_reveal_user_secret_returns_the_value(vault_mock_db):
    vault_mock_db.fetchone.return_value = {"plaintext": "sk-test-value"}

    assert await uvs.reveal_user_secret("user-1", "API_KEY") == "sk-test-value"

    sql, params = vault_mock_db.execute.call_args.args
    assert "user_vault_secrets" in sql
    assert params == ("test-key", "user-1", "API_KEY")


@pytest.mark.asyncio
async def test_reveal_user_secret_missing_returns_none(vault_mock_db):
    vault_mock_db.fetchone.return_value = None
    assert await uvs.reveal_user_secret("user-1", "NOPE") is None


@pytest.mark.asyncio
async def test_reveal_user_secret_does_not_decrypt_the_whole_vault(
    vault_mock_db, monkeypatch
):
    """The single-row read is the point: the old path decrypted every secret."""
    whole_vault = AsyncMock()
    monkeypatch.setattr(uvs, "get_user_secrets_decrypted", whole_vault)
    vault_mock_db.fetchone.return_value = {"plaintext": "v"}

    await uvs.reveal_user_secret("user-1", "API_KEY")

    whole_vault.assert_not_awaited()
    # The list and bulk-decrypt reads are fetchall-shaped; a scoped reveal
    # uses none.
    vault_mock_db.fetchall.assert_not_awaited()
    sql = vault_mock_db.execute.call_args.args[0]
    assert "name = %s" in sql


# ---------------------------------------------------------------------------
# get_user_secrets_decrypted
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_named_read_decrypts_only_those_rows(vault_mock_db):
    """The relay resolves one row's refs on every call, and each row decrypted
    is a full S2K derivation, so the narrowing has to reach the statement."""
    vault_mock_db.fetchall.return_value = [{"name": "DESK_KEY", "plaintext": "v"}]

    assert await uvs.get_user_secrets_decrypted("user-1", ["DESK_KEY"]) == {
        "DESK_KEY": "v"
    }

    sql, params = vault_mock_db.execute.call_args.args
    assert "name = ANY(%s)" in sql
    assert params == ("test-key", "user-1", ["DESK_KEY"])


@pytest.mark.asyncio
async def test_an_unnamed_read_still_takes_the_whole_vault(vault_mock_db):
    """The sandbox push and the redactor have no name list; the filter must
    stay opt-in."""
    vault_mock_db.fetchall.return_value = []

    await uvs.get_user_secrets_decrypted("user-1")

    sql, params = vault_mock_db.execute.call_args.args
    assert "name = ANY(%s)" not in sql
    assert params == ("test-key", "user-1")


@pytest.mark.asyncio
async def test_unconfigured_encryption_with_nothing_stored_means_no_secrets(vault_mock_db):
    """Nothing is decrypted, and nothing asks for the missing key."""
    vault_mock_db.fetchone.return_value = None
    with (
        patch.object(uvs, "encryption_configured", return_value=False),
        patch.object(uvs, "_get_encryption_key", side_effect=RuntimeError("no key")),
    ):
        assert await uvs.get_user_secrets_decrypted("user-1", ["API_KEY"]) == {}

    sql, params = vault_mock_db.execute.call_args.args
    assert "pgp_sym_decrypt" not in sql
    assert params == ("user-1", ["API_KEY"])


@pytest.mark.asyncio
async def test_unconfigured_encryption_with_secrets_stored_fails_closed(vault_mock_db):
    """Stored secrets read as absent would reach file output unredacted."""
    vault_mock_db.fetchone.return_value = {"?column?": 1}
    with (
        patch.object(uvs, "encryption_configured", return_value=False),
        patch.object(uvs, "_get_encryption_key", side_effect=RuntimeError("no key")),
        pytest.raises(RuntimeError, match="no key"),
    ):
        await uvs.get_user_secrets_decrypted("user-1")


# ---------------------------------------------------------------------------
# Writes
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_create_refuses_past_the_cap(vault_mock_db):
    vault_mock_db.fetchone.return_value = {"cnt": uvs.MAX_SECRETS_PER_USER}

    with pytest.raises(uvs.SecretLimitReached) as refused:
        await uvs.create_user_secret("user-1", "ONE_MORE", "v")
    assert refused.value.remaining == 0

    assert not any(
        "INSERT" in call.args[0] for call in vault_mock_db.execute.await_args_list
    )


@pytest.mark.asyncio
async def test_a_name_list_decrypts_nothing(vault_mock_db):
    stamp = SimpleNamespace(isoformat=lambda: "2026-12-01T00:00:00+00:00")
    vault_mock_db.fetchall.return_value = [
        {"name": "A", "description": None, "created_at": stamp, "updated_at": stamp}
    ]

    assert await uvs.get_user_secret_meta("user-1") == [
        {"name": "A", "description": "", "created_at": stamp.isoformat(),
         "updated_at": stamp.isoformat()}
    ]
    sql, _ = vault_mock_db.execute.call_args.args
    assert "decrypt" not in sql


@pytest.mark.asyncio
async def test_delete_user_secret_reports_missing_rows(vault_mock_db):
    vault_mock_db.rowcount = 0
    assert await uvs.delete_user_secret("user-1", "GONE") is False

    vault_mock_db.rowcount = 1
    assert await uvs.delete_user_secret("user-1", "THERE") is True


@pytest.mark.asyncio
async def test_the_vault_generation_hashes_every_row_never_a_timestamp(vault_mock_db):
    """A write committing late lands under an older ``updated_at``, so the
    generation hashes each row's name, ciphertext and description instead.
    No value is decrypted."""
    vault_mock_db.fetchone.return_value = {"generation": "abc123"}

    assert await uvs.get_user_vault_generation("user-1") == "abc123"
    sql, params = vault_mock_db.execute.call_args.args
    assert uvs._VAULT_GENERATION in sql
    assert "md5(value)" in sql and "description" in sql
    assert "updated_at" not in sql and "decrypt" not in sql
    assert params == ("user-1",)


@pytest.mark.asyncio
async def test_delete_user_secret_can_be_held_to_one_write(vault_mock_db):
    """An approved delete names the write it was for, so a secret saved again
    after the OK is not the one deleted."""
    vault_mock_db.rowcount = 0
    stamp = "2026-12-09T10:00:00+00:00"

    assert await uvs.delete_user_secret("user-1", "KEY", written=stamp) is False
    sql, params = vault_mock_db.execute.call_args.args
    assert "updated_at = %s::timestamptz" in sql
    assert params == ("user-1", "KEY", stamp, stamp)


@pytest.mark.asyncio
async def test_put_many_reports_what_it_created_and_what_it_replaced(vault_mock_db):
    vault_mock_db.fetchall.return_value = [{"name": "HELD"}]

    created, replaced = await uvs.put_user_secrets(
        "user-1", {"HELD": "new-value", "FRESH": "v"}
    )

    assert (created, replaced) == (["FRESH"], ["HELD"])
    inserts = [c.args for c in vault_mock_db.execute.await_args_list if "INSERT" in c.args[0]]
    assert [params[1] for _, params in inserts] == ["HELD", "FRESH"]


@pytest.mark.asyncio
async def test_put_many_is_all_or_none_past_the_cap(vault_mock_db):
    held = [{"name": f"K{i}"} for i in range(uvs.MAX_SECRETS_PER_USER - 1)]
    vault_mock_db.fetchall.return_value = held

    with pytest.raises(uvs.SecretLimitReached):
        await uvs.put_user_secrets("user-1", {"NEW_1": "a", "NEW_2": "b"})
    assert not any(
        "INSERT" in call.args[0] for call in vault_mock_db.execute.await_args_list
    )

    # One new name fits, and replacing held ones takes no room.
    created, replaced = await uvs.put_user_secrets("user-1", {"NEW_1": "a", "K0": "b"})
    assert (created, replaced) == (["NEW_1"], ["K0"])


@pytest.mark.asyncio
async def test_put_many_into_a_full_vault_still_replaces_held_names(vault_mock_db):
    vault_mock_db.fetchall.return_value = [
        {"name": f"K{i}"} for i in range(uvs.MAX_SECRETS_PER_USER)
    ]

    created, replaced = await uvs.put_user_secrets("user-1", {"K0": "b"})
    assert (created, replaced) == ([], ["K0"])

    with pytest.raises(uvs.SecretLimitReached) as refused:
        await uvs.put_user_secrets("user-1", {"NEW": "a"})
    assert refused.value.remaining == 0


@pytest.mark.asyncio
async def test_put_many_without_replace_leaves_held_names_alone(vault_mock_db):
    vault_mock_db.fetchall.return_value = [{"name": "HELD"}]

    created, replaced = await uvs.put_user_secrets(
        "user-1", {"HELD": "new-value", "FRESH": "v"}, replace=False
    )

    assert (created, replaced) == (["FRESH"], [])
    inserts = [c.args for c in vault_mock_db.execute.await_args_list if "INSERT" in c.args[0]]
    assert [params[1] for _, params in inserts] == ["FRESH"]


@pytest.mark.asyncio
async def test_held_names_without_replace_take_no_room(vault_mock_db):
    vault_mock_db.fetchall.return_value = [
        {"name": f"K{i}"} for i in range(uvs.MAX_SECRETS_PER_USER)
    ]

    assert await uvs.put_user_secrets("user-1", {"K0": "b"}, replace=False) == ([], [])
    with pytest.raises(uvs.SecretLimitReached):
        await uvs.put_user_secrets("user-1", {"K0": "b", "NEW": "a"}, replace=False)


@pytest.mark.asyncio
async def test_put_many_refuses_a_replacement_the_user_was_not_shown(vault_mock_db):
    vault_mock_db.fetchall.return_value = [{"name": "HELD"}, {"name": "SHOWN"}]

    with pytest.raises(uvs.SecretTaken) as refused:
        await uvs.put_user_secrets(
            "user-1", {"HELD": "a", "SHOWN": "b", "FRESH": "c"}, may_replace=["SHOWN"]
        )

    assert (refused.value.status, refused.value.kind) == (409, "secret_taken")
    assert refused.value.detail()["names"] == ["HELD"]
    statements = [c.args[0] for c in vault_mock_db.execute.await_args_list]
    # Read under the per-user lock, and refused before anything is written.
    assert "pg_advisory_xact_lock" in statements[0]
    assert statements[1].startswith("SELECT name FROM user_vault_secrets")
    assert not any("INSERT" in sql for sql in statements)


@pytest.mark.asyncio
async def test_put_many_may_replace_what_was_shown_and_create_what_was_not_held(vault_mock_db):
    vault_mock_db.fetchall.return_value = [{"name": "SHOWN"}]

    # A name shown as a replacement that was deleted meanwhile is just created.
    created, replaced = await uvs.put_user_secrets(
        "user-1", {"SHOWN": "a", "GONE": "b"}, may_replace=["SHOWN", "GONE"]
    )

    assert (created, replaced) == (["GONE"], ["SHOWN"])


@pytest.mark.asyncio
async def test_put_many_without_replace_ignores_may_replace(vault_mock_db):
    vault_mock_db.fetchall.return_value = [{"name": "HELD"}]

    assert await uvs.put_user_secrets(
        "user-1", {"HELD": "a", "FRESH": "b"}, replace=False, may_replace=()
    ) == (["FRESH"], [])


# ---------------------------------------------------------------------------
# Refusals
# ---------------------------------------------------------------------------


def test_check_room_counts_only_names_the_vault_does_not_hold():
    held = {f"K{i}" for i in range(uvs.MAX_SECRETS_PER_USER - 2)}

    uvs.check_room(held, ["NEW_1", "NEW_2"])
    uvs.check_room(held, ["K0", "K1", "NEW_1"])

    with pytest.raises(uvs.SecretLimitReached) as refused:
        uvs.check_room(held, ["NEW_1", "NEW_2", "NEW_3"])
    assert refused.value.remaining == 2


def test_a_full_vault_still_takes_replacements():
    held = {f"K{i}" for i in range(uvs.MAX_SECRETS_PER_USER)}

    uvs.check_room(held, ["K0"])
    with pytest.raises(uvs.SecretLimitReached) as refused:
        uvs.check_room(held, ["NEW"])
    assert refused.value.remaining == 0


def test_a_limit_refusal_says_what_the_client_may_do_about_it():
    refused = uvs.SecretLimitReached(held=48, adding=5)

    assert isinstance(refused, uvs.VaultRefusal)
    assert (refused.status, refused.kind) == (409, "secret_limit")
    assert refused.detail() == {
        "message": (
            f"The vault holds 48 of its {uvs.MAX_SECRETS_PER_USER} secrets, so it "
            "can't take 5 more"
        ),
        "max": uvs.MAX_SECRETS_PER_USER,
        "remaining_slots": uvs.MAX_SECRETS_PER_USER - 48,
    }


# ---------------------------------------------------------------------------
# get_user_secret_names
#
# The blueprints endpoint subtracts what is already set, without paying the
# pgcrypto decryption that reading the secrets costs.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_empty_vault_returns_empty_set(vault_mock_db):
    vault_mock_db.fetchall.return_value = []
    names = await uvs.get_user_secret_names("user-1")
    assert names == set()


@pytest.mark.asyncio
async def test_populated_vault_returns_full_name_set(vault_mock_db):
    vault_mock_db.fetchall.return_value = [
        {"name": "X_BEARER_TOKEN"},
        {"name": "FMP_API_KEY"},
        {"name": "POLYGON_KEY"},
    ]
    names = await uvs.get_user_secret_names("user-1")
    assert names == {"X_BEARER_TOKEN", "FMP_API_KEY", "POLYGON_KEY"}


@pytest.mark.asyncio
async def test_query_does_not_select_value_column(vault_mock_db):
    """Guard rail: ensure we're not accidentally decrypting."""
    await uvs.get_user_secret_names("user-1")
    executed_sql = vault_mock_db.execute.call_args.args[0]
    assert "name" in executed_sql.lower()
    assert "value" not in executed_sql.lower()
    assert "pgp_sym_decrypt" not in executed_sql.lower()


@pytest.mark.asyncio
async def test_query_is_parametrized(vault_mock_db):
    """Guard rail: ensure user_id is passed as a bound parameter, not
    interpolated. Catches accidental f-string regressions that would reintroduce
    SQL-injection risk."""
    await uvs.get_user_secret_names("user-42")
    args = vault_mock_db.execute.call_args.args
    assert args[1] == ("user-42",)
    assert "%s" in args[0]
