"""Every Postgres connection is built from one reading of the DB_* settings,
and libpq and SQLAlchemy both read back exactly what was set."""

from types import SimpleNamespace

import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from sqlalchemy.dialects.postgresql.psycopg import PGDialect_psycopg
from sqlalchemy.engine import make_url

from src.utils import postgres_conninfo as conninfo
from src.utils.postgres_conninfo import (
    connection_kwargs,
    connection_url,
    postgres_target,
    tls_fell_back_to_plaintext,
    tls_settings,
    tls_shortfall,
)

_ODD_PASSWORD = "p a+s@s/w%rd:x&y=z#"
_ODD_PATH = "/etc/ssl/my certs/ca+bundle&x=y#.pem"


def _libpq(url: str) -> dict[str, str]:
    return conninfo_to_dict(url)


def _sqlalchemy(url: str) -> dict:
    _, params = PGDialect_psycopg().create_connect_args(make_url(url))
    return params


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({}, ("prefer", None)),
        ({"DB_SSLMODE": ""}, ("prefer", None)),
        ({"DB_SSLMODE": "  "}, ("prefer", None)),
        ({"DB_SSLMODE": "require"}, ("require", None)),
        ({"DB_SSLMODE": " Verify-Full "}, ("verify-full", None)),
        ({"DB_SSLMODE": "disable"}, ("disable", None)),
        # A root cert alone asks for the mode that uses it.
        ({"DB_SSLROOTCERT": "/ca.pem"}, ("verify-full", "/ca.pem")),
        ({"DB_SSLROOTCERT": "system"}, ("verify-full", "system")),
        ({"DB_SSLROOTCERT": "  "}, ("prefer", None)),
        # A mode set explicitly is kept with a file root cert.
        ({"DB_SSLMODE": "verify-ca", "DB_SSLROOTCERT": "/ca.pem"}, ("verify-ca", "/ca.pem")),
        ({"DB_SSLMODE": "require", "DB_SSLROOTCERT": "/ca.pem"}, ("require", "/ca.pem")),
        ({"DB_SSLMODE": "verify-full", "DB_SSLROOTCERT": "system"}, ("verify-full", "system")),
    ],
)
def test_tls_settings(env, expected):
    assert tls_settings(env) == expected


@pytest.mark.parametrize("mode", ["preferred", "on", "true", "verify_full"])
def test_an_unknown_mode_is_refused_naming_the_setting(mode):
    with pytest.raises(ValueError, match="DB_SSLMODE="):
        tls_settings({"DB_SSLMODE": mode})


@pytest.mark.parametrize("mode", ["prefer", "require", "verify-ca"])
def test_the_system_store_takes_only_verify_full(mode):
    with pytest.raises(ValueError, match="DB_SSLROOTCERT=system"):
        tls_settings({"DB_SSLMODE": mode, "DB_SSLROOTCERT": "system"})


def test_defaults_and_prefix():
    target = postgres_target("MEMORY_DB_", environ={"MEMORY_DB_HOST": "cp", "DB_HOST": "app"})
    assert target == ("cp", "5432", "postgres", "postgres", "postgres", "prefer", None)


def test_tls_is_read_unprefixed_for_every_pool():
    env = {"DB_SSLMODE": "verify-full", "DB_SSLROOTCERT": "/ca.pem", "MEMORY_DB_SSLMODE": "disable"}
    target = postgres_target("MEMORY_DB_", environ=env)
    assert (target.sslmode, target.sslrootcert) == ("verify-full", "/ca.pem")


def test_a_given_value_wins_and_an_empty_one_falls_back():
    env = {"MEMORY_DB_HOST": "env-host", "MEMORY_DB_PORT": "6000"}
    target = postgres_target("MEMORY_DB_", environ=env, host="given", port=None, dbname="")
    assert (target.host, target.port, target.dbname) == ("given", "6000", "postgres")
    assert postgres_target(environ={}, port=5433).port == "5433"


@pytest.mark.parametrize("scheme", ["postgresql", "postgresql+psycopg"])
def test_reserved_characters_come_back_exact(scheme):
    env = {"DB_USER": "u s+e@r:/%", "DB_PASSWORD": _ODD_PASSWORD, "DB_SSLROOTCERT": _ODD_PATH}
    url = connection_url(postgres_target(environ=env), scheme=scheme)
    if scheme == "postgresql":
        params = _libpq(url)
    else:
        params = _sqlalchemy(url)
    assert params["user"] == "u s+e@r:/%"
    assert params["password"] == _ODD_PASSWORD
    assert params["sslrootcert"] == _ODD_PATH
    assert params["sslmode"] == "verify-full"


def test_a_space_in_the_password_is_never_written_as_a_plus():
    url = connection_url(postgres_target(environ={"DB_PASSWORD": "a b"}))
    assert _libpq(url)["password"] == "a b"


def test_no_root_cert_leaves_libpq_its_default():
    url = connection_url(postgres_target(environ={}))
    assert "sslrootcert" not in _libpq(url)
    assert url.endswith("?sslmode=prefer")


def test_system_is_passed_as_a_bundle_path(tmp_path, monkeypatch):
    bundle = tmp_path / "ca.pem"
    bundle.write_text("x")
    monkeypatch.setattr(conninfo, "_default_bundles", lambda: [str(bundle)])
    url = connection_url(postgres_target(environ={"DB_SSLROOTCERT": "system"}))
    assert _libpq(url)["sslrootcert"] == str(bundle)
    assert _libpq(url)["sslmode"] == "verify-full"


def test_system_with_no_bundle_is_left_to_libpq(monkeypatch, caplog):
    monkeypatch.setattr(conninfo, "_default_bundles", lambda: ["/nonexistent/ca.pem"])
    target = postgres_target(environ={"DB_SSLROOTCERT": "system"})
    assert target.sslrootcert == "system"
    (record,) = [r for r in caplog.records if r.getMessage().startswith("[guard:tls.postgres_rootcert]")]
    assert record.levelname == "ERROR" and "DB_SSLROOTCERT" in record.getMessage()


def test_system_resolution_order(tmp_path):
    explicit, os_bundle = tmp_path / "explicit.pem", tmp_path / "os.pem"
    explicit.write_text("x")
    os_bundle.write_text("x")
    missing = str(tmp_path / "missing.pem")
    resolve = conninfo.resolve_system_rootcert
    # SSL_CERT_FILE wins when it is a file.
    assert resolve({"SSL_CERT_FILE": str(explicit)}, [str(os_bundle)]) == str(explicit)
    # A missing SSL_CERT_FILE and missing candidates are skipped in order.
    assert resolve({"SSL_CERT_FILE": missing}, [missing, str(os_bundle)]) == str(os_bundle)
    assert resolve({}, [None, missing]) == "system"


def test_the_default_candidates_end_in_certifi():
    pytest.importorskip("certifi")
    import certifi

    assert conninfo._default_bundles()[-1] == certifi.where()


@pytest.mark.parametrize(
    ("host", "expected"),
    [("[::1]", "::1"), ("::1", "::1"), ("db.example.com", "db.example.com"), ("10.0.0.5", "10.0.0.5")],
)
@pytest.mark.parametrize("scheme", ["postgresql", "postgresql+psycopg"])
def test_hosts_parse_to_the_address(host, expected, scheme):
    url = connection_url(postgres_target(environ={"DB_HOST": host, "DB_PORT": "6543"}), scheme=scheme)
    params = _libpq(url) if scheme == "postgresql" else _sqlalchemy(url)
    assert params["host"] == expected
    assert str(params["port"]) == "6543"


@pytest.mark.parametrize("scheme", ["postgresql", "postgresql+psycopg"])
def test_a_socket_directory_travels_in_the_query(scheme):
    url = connection_url(
        postgres_target(environ={"DB_HOST": "/var/run/postgresql", "DB_PORT": "5433"}), scheme=scheme
    )
    params = _libpq(url) if scheme == "postgresql" else _sqlalchemy(url)
    assert params["host"] == "/var/run/postgresql"
    assert str(params["port"]) == "5433"
    assert params["dbname"] == "postgres"


def test_kwargs_carry_the_same_target():
    env = {"DB_HOST": "[::1]", "DB_PASSWORD": _ODD_PASSWORD, "DB_SSLROOTCERT": _ODD_PATH}
    target = postgres_target(environ=env)
    kwargs = connection_kwargs(target)
    assert kwargs == {
        "host": "::1", "port": "5432", "dbname": "postgres", "user": "postgres",
        "password": _ODD_PASSWORD, "sslmode": "verify-full", "sslrootcert": _ODD_PATH,
    }
    # The same connection as the URL describes.
    assert conninfo_to_dict(make_conninfo(**kwargs)) == _libpq(connection_url(target))
    assert "sslrootcert" not in connection_kwargs(postgres_target(environ={}))


@pytest.mark.parametrize(
    ("mode", "rootcert", "short"),
    [
        ("verify-full", "/ca.pem", None),
        ("verify-full", None, None),
        ("verify-ca", "/ca.pem", "not its host name"),
        ("require", "/ca.pem", "not its host name"),
        ("require", None, "never checked"),
        ("prefer", None, "unencrypted"),
        ("allow", None, "unencrypted"),
        ("disable", None, "unencrypted"),
    ],
)
def test_tls_shortfall(mode, rootcert, short):
    found = tls_shortfall(mode, rootcert)
    if short is None:
        assert found is None
    else:
        assert short in found


@pytest.mark.parametrize(
    ("env", "ssl_in_use", "fell_back"),
    [
        ({}, False, True),
        ({}, True, False),
        ({"DB_SSLMODE": "allow"}, False, True),
        ({"DB_SSLMODE": "disable"}, False, False),
        ({"DB_SSLMODE": "require"}, False, False),
    ],
)
def test_plaintext_fallback(env, ssl_in_use, fell_back):
    conn = SimpleNamespace(pgconn=SimpleNamespace(ssl_in_use=ssl_in_use))
    assert tls_fell_back_to_plaintext(conn, env) is fell_back


def test_the_servers_certifi_default_is_not_the_operators_choice(tmp_path, monkeypatch):
    certifi_file = tmp_path / "certifi.pem"
    os_bundle = tmp_path / "os.pem"
    certifi_file.write_text("x")
    os_bundle.write_text("x")
    monkeypatch.setattr(conninfo, "_certifi_bundle", lambda: str(certifi_file))
    resolve = conninfo.resolve_system_rootcert
    candidates = [str(os_bundle), str(certifi_file)]
    assert resolve({"SSL_CERT_FILE": str(certifi_file)}, candidates) == str(os_bundle)
    assert resolve({"SSL_CERT_FILE": str(certifi_file)}, [str(certifi_file)]) == str(certifi_file)

