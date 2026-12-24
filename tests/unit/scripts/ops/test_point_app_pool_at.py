"""An operator script's URI points the app's pool where the script writes,
TLS settings included, so the pool connects as the script does."""

from __future__ import annotations

import os

import pytest

from scripts.ops._db import point_app_pool_at
from src.utils.postgres_conninfo import tls_settings

_DB_VARS = ("DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "DB_PASSWORD", "DB_SSLMODE", "DB_SSLROOTCERT")


@pytest.fixture(autouse=True)
def _db_env(monkeypatch):
    # Set, then removed: monkeypatch restores each, so the writes the function
    # makes to os.environ do not outlive the test.
    for name in _DB_VARS:
        monkeypatch.setenv(name, "")
        monkeypatch.delenv(name)


def test_a_uri_with_its_own_sslmode_drops_an_inherited_root_certificate(monkeypatch):
    monkeypatch.setenv("DB_SSLROOTCERT", "system")

    point_app_pool_at("postgresql://u:p@db.example.com:5432/app?sslmode=disable")

    assert os.environ["DB_HOST"] == "db.example.com"
    assert os.environ["DB_SSLROOTCERT"] == ""
    assert tls_settings() == ("disable", None)


def test_a_uri_with_its_own_root_certificate_keeps_it(monkeypatch):
    monkeypatch.setenv("DB_SSLROOTCERT", "system")

    point_app_pool_at("postgresql://u:p@db.example.com/app?sslmode=verify-ca&sslrootcert=/etc/ca.pem")

    assert tls_settings() == ("verify-ca", "/etc/ca.pem")


def test_a_uri_without_tls_settings_keeps_the_inherited_pair(monkeypatch):
    monkeypatch.setenv("DB_SSLMODE", "verify-full")
    monkeypatch.setenv("DB_SSLROOTCERT", "/etc/ca.pem")

    point_app_pool_at("postgresql://u:p@db.example.com/app")

    assert tls_settings() == ("verify-full", "/etc/ca.pem")
