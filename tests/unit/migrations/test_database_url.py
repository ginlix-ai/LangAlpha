"""The URL the migration chains connect with returns the credentials it was given."""

from sqlalchemy.engine import make_url

from src.packs.migrate import _database_module

_ODD = "p a+s@s/w%rd:x"


def _set(monkeypatch, **values):
    for key in ("DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "DB_PASSWORD", "DB_SSLMODE"):
        monkeypatch.delenv(key, raising=False)
    for key, value in values.items():
        monkeypatch.setenv(key, value)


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
