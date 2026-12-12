"""A Postgres session that fell back to plaintext is named in the log once per pool."""

from __future__ import annotations

import logging
from types import SimpleNamespace

from src.server.database import pool


def test_a_plaintext_session_is_logged_once_per_pool(monkeypatch, caplog):
    monkeypatch.setattr(pool, "_warned_plaintext", set())
    monkeypatch.setattr(pool, "tls_fell_back_to_plaintext", lambda conn: True)
    conn = SimpleNamespace()

    with caplog.at_level(logging.WARNING):
        pool.warn_if_plaintext(conn)
        pool.warn_if_plaintext(conn)
        pool.warn_if_plaintext(conn, "Checkpoint Postgres")

    lines = [
        r.getMessage() for r in caplog.records if r.getMessage().startswith("[guard:tls.postgres]")
    ]
    assert len(lines) == 2
    assert "Postgres session is unencrypted" in lines[0]
    assert "DB_SSLMODE=verify-full" in lines[0]
    assert lines[1].startswith("[guard:tls.postgres] Checkpoint Postgres session")


def test_an_encrypted_session_is_not_logged(monkeypatch, caplog):
    monkeypatch.setattr(pool, "_warned_plaintext", set())
    monkeypatch.setattr(pool, "tls_fell_back_to_plaintext", lambda conn: False)

    with caplog.at_level(logging.WARNING):
        pool.warn_if_plaintext(SimpleNamespace())

    assert not [r for r in caplog.records if "[guard:tls.postgres]" in r.getMessage()]
