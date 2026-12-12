"""A multi-user server warns once at start-up when its Postgres or Redis
connection does not verify the other end; a self-hosted one never does."""

import logging

import pytest

from src.config import connection_tls, settings


@pytest.fixture
def multi_user(monkeypatch):
    monkeypatch.setattr(settings, "HOST_MODE", "platform")


@pytest.fixture
def single_user(monkeypatch):
    monkeypatch.setattr(settings, "HOST_MODE", "oss")


@pytest.mark.parametrize(
    ("env", "warns"),
    [
        ({}, True),
        ({"DB_SSLMODE": "require"}, True),
        ({"DB_SSLMODE": "verify-ca", "DB_SSLROOTCERT": "/ca.pem"}, True),
        ({"DB_SSLMODE": "disable"}, True),
        ({"DB_SSLMODE": "verify-full"}, False),
        ({"DB_SSLROOTCERT": "/ca.pem"}, False),
        ({"DB_SSLROOTCERT": "system"}, False),
    ],
)
def test_postgres_short_of_verify_full_warns_a_multi_user_server(multi_user, env, warns):
    warning = connection_tls.postgres_tls_warning(env)
    assert (warning is not None) is warns
    if warns:
        assert "DB_SSLMODE=verify-full" in warning and "DB_SSLROOTCERT" in warning


@pytest.mark.parametrize("env", [{}, {"DB_SSLMODE": "disable"}, {"DB_SSLMODE": "require"}])
def test_postgres_never_warns_a_self_hosted_server(single_user, env):
    assert connection_tls.postgres_tls_warning(env) is None


@pytest.mark.parametrize(
    ("url", "warns"),
    [
        ("redis://:pw@redis.example.com:6379/0", True),
        ("redis://:pw@10.0.3.7:6379/0", True),
        ("redis://redis:6379/0", True),
        ("rediss://:pw@redis.example.com:6380/0", False),
        ("rediss://redis.example.com/0?ssl_ca_certs=/etc/ca.pem", False),
        ("rediss://redis.example.com/0?ssl_cert_reqs=none", True),
        ("rediss://redis.example.com/0?ssl_cert_reqs=optional", True),
        ("rediss://redis.example.com/0?ssl_check_hostname=False", True),
        ("rediss://redis.example.com/0?ssl_cert_reqs=required", False),
        # redis-py takes the first of a repeated option and decodes it once more.
        ("rediss://redis.example.com/0?ssl_check_hostname=False&ssl_check_hostname=True", True),
        ("rediss://redis.example.com/0?ssl_check_hostname=True&ssl_check_hostname=False", False),
        ("rediss://redis.example.com/0?ssl_cert_reqs=%256eone", True),
        ("redis://localhost:6379/0", False),
        ("redis://:pw@127.0.0.1:6379/0", False),
        ("redis://127.0.0.2:6379/0", False),
        ("redis://[::1]:6379/0", False),
        ("unix:///var/run/redis.sock?db=0", False),
    ],
)
def test_redis_beyond_this_machine_without_verified_tls_warns(multi_user, url, warns):
    warning = connection_tls.redis_tls_warning(url)
    assert (warning is not None) is warns
    if warns:
        assert "pw" not in warning and "example" not in warning


@pytest.mark.parametrize("url", ["redis://[bad", "rediss://:pw@[redis.example.com/0"])
def test_a_redis_url_that_does_not_parse_is_left_to_the_cache_start_up(multi_user, url):
    assert connection_tls.redis_tls_warning(url) is None


@pytest.mark.parametrize("url", ["redis://:pw@redis.example.com:6379/0", "redis://10.0.3.7/0"])
def test_redis_never_warns_a_self_hosted_server(single_user, url):
    assert connection_tls.redis_tls_warning(url) is None


def test_check_at_boot_logs_each_once(multi_user, monkeypatch, caplog):
    monkeypatch.delenv("DB_SSLMODE", raising=False)
    monkeypatch.delenv("DB_SSLROOTCERT", raising=False)
    with caplog.at_level(logging.WARNING, logger=connection_tls.__name__):
        connection_tls.check_at_boot("redis://redis.example.com:6379/0")
    lines = [r.getMessage() for r in caplog.records]
    assert len(lines) == 2
    assert lines[0].startswith("[guard:tls.postgres] DB_SSLMODE=prefer")
    assert lines[1].startswith("[guard:tls.redis] REDIS_URL")


def test_check_at_boot_skips_redis_when_the_cache_is_off(multi_user, monkeypatch, caplog):
    monkeypatch.setenv("DB_SSLMODE", "verify-full")
    with caplog.at_level(logging.WARNING, logger=connection_tls.__name__):
        connection_tls.check_at_boot(None)
    assert caplog.records == []
