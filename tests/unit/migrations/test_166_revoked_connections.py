"""What 166's cleanup of revoked MCP OAuth connections has to keep true."""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path
from unittest.mock import MagicMock

import pytest

_VERSIONS = Path(__file__).resolve().parents[3] / "migrations" / "versions"


@pytest.fixture
def migration(monkeypatch):
    path = _VERSIONS / "166_revoked_connections_hold_no_credentials.py"
    spec = importlib.util.spec_from_file_location("migration_166", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    op = MagicMock()
    monkeypatch.setattr(module, "op", op)
    return module, op


def _sql(op) -> list[str]:
    return [re.sub(r"\s+", " ", str(c.args[0])).strip() for c in op.execute.call_args_list]


def test_it_follows_165(migration):
    module, _ = migration
    assert module.revision == "166"
    assert module.down_revision == "165"


def test_only_revoked_rows_with_something_to_clear_are_touched(migration):
    """A live row keeps its bundle; a revoked one already empty is not
    rewritten."""
    module, op = migration
    module.upgrade()

    lock, update = _sql(op)
    assert lock == "SET LOCAL lock_timeout = '5s'"
    assert update.startswith("UPDATE user_mcp_oauth_connections SET")
    where = update.split(" WHERE ", 1)[1]
    assert where.startswith("status = 'revoked'")
    for column in ("access_token", "refresh_token", "client_secret"):
        assert f"{column} IS NOT NULL" in where


def test_every_credential_is_dropped_and_a_confidential_registration_with_it(
    migration,
):
    module, op = migration
    module.upgrade()

    _, update = _sql(op)
    assignments = update.split(" SET ", 1)[1].split(" WHERE ", 1)[0]
    assert "access_token = NULL" in assignments
    assert "refresh_token = NULL" in assignments
    assert "client_secret = NULL" in assignments
    # Tested against the secret as the row held it: a public client's
    # registration stays for the next connect to reuse.
    assert (
        "client_info = CASE WHEN client_secret IS NULL THEN client_info ELSE NULL END"
        in assignments
    )


def test_downgrade_changes_nothing(migration):
    module, op = migration
    module.downgrade()
    op.execute.assert_not_called()
