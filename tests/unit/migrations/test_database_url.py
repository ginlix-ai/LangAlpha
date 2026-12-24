"""The URL the migration chains connect with returns the credentials it was given."""

import pytest
from sqlalchemy.engine import make_url

from src.config.env import RENAMED_SETTINGS
from src.packs.migrate import _database_module

_ODD = "p a+s@s/w%rd:x"


def _set(monkeypatch, **values):
    for key in ("DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "DB_PASSWORD", "DB_SSLMODE", "DB_SSLROOTCERT"):
        monkeypatch.delenv(key, raising=False)
    for key, value in values.items():
        monkeypatch.setenv(key, value)


def test_the_tls_settings_reach_the_driver(monkeypatch):
    """The chains connect as the server does: DB_SSLROOTCERT alone verifies
    the server's full certificate, and the path comes back exact."""
    _set(monkeypatch, DB_SSLROOTCERT="/etc/ssl/db ca+1.pem")
    url = make_url(_database_module().database_url())
    assert dict(url.query) == {"sslmode": "verify-full", "sslrootcert": "/etc/ssl/db ca+1.pem"}
    _set(monkeypatch)
    assert dict(make_url(_database_module().database_url()).query) == {"sslmode": "prefer"}


def test_a_user_and_password_with_reserved_characters_come_back_exact(monkeypatch):
    _set(monkeypatch, DB_USER="u s+e@r:/%", DB_PASSWORD=_ODD)
    url = make_url(_database_module().database_url())
    assert url.username == "u s+e@r:/%"
    assert url.password == _ODD


def test_a_bracketed_ipv6_host_parses_to_the_address(monkeypatch):
    _set(monkeypatch, DB_HOST="[::1]")
    assert make_url(_database_module().database_url()).host == "::1"


def test_for_config_doubles_percent_signs(monkeypatch):
    _set(monkeypatch, DB_PASSWORD="a b%")
    module = _database_module()
    assert module.for_config(module.database_url()).count("%%") == 2


def test_the_environment_refuses_a_setting_under_its_former_name(monkeypatch):
    """Before any revision reads it: 046 and 055 read the agent's config file,
    and a run that searched past the one the deployment named would backfill
    from another."""
    module = _database_module()
    monkeypatch.setattr(module, "load_dotenv", lambda *args, **kwargs: None)
    monkeypatch.delenv("LANGALPHA_CONFIG_FILE", raising=False)
    monkeypatch.setenv("PTC_CONFIG_FILE", "/srv/agent_config.yaml")
    with pytest.raises(RuntimeError, match="PTC_CONFIG_FILE was renamed to LANGALPHA_CONFIG_FILE"):
        module.load_environment()


def test_the_environment_loads_with_no_former_name_set(monkeypatch):
    module = _database_module()
    monkeypatch.setattr(module, "load_dotenv", lambda *args, **kwargs: None)
    for former in RENAMED_SETTINGS:
        monkeypatch.delenv(former, raising=False)
    module.load_environment()


def test_the_first_migration_hands_the_checkpointer_the_path_exact(monkeypatch):
    """Its psycopg connection is the bind's own, with a CA path that has a
    space and an odd password exactly as set."""
    import importlib.util
    from pathlib import Path
    from types import SimpleNamespace

    from psycopg.conninfo import conninfo_to_dict

    _set(monkeypatch, DB_SSLROOTCERT="/etc/db ca+1.pem", DB_PASSWORD=_ODD)
    path = Path(__file__).resolve().parents[3] / "migrations" / "versions" / "001_initial_schema.py"
    spec = importlib.util.spec_from_file_location("migration_001", path)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    # The bind's database, which a caller may have set apart from DB_*.
    url = make_url(_database_module().database_url()).set(database="bound_elsewhere")
    bind = SimpleNamespace(engine=SimpleNamespace(url=url))
    monkeypatch.setattr(migration, "op", SimpleNamespace(get_bind=lambda: bind))

    parsed = conninfo_to_dict(migration._get_psycopg_url())

    assert parsed["sslrootcert"] == "/etc/db ca+1.pem"
    assert parsed["password"] == _ODD
    assert parsed["dbname"] == "bound_elsewhere"
