"""The re-encrypt command's statement and its reading of a value's header.

The rewrite has to decrypt and re-encrypt inside the one UPDATE, limited to
values not yet current, so a write the application commits between the page
read and the UPDATE is re-read rather than overwritten.
"""

from __future__ import annotations

import asyncio

from scripts.ops import reencrypt_secrets as r
from src.server.database.encrypted_columns import ENCRYPTED_COLUMNS, PGP_SYM_OPTIONS


def test_describe_reads_cipher_and_digest_from_the_packet_header():
    assert r.describe(bytes.fromhex("c30d04070302")) == "aes128/sha1"  # pgcrypto's defaults
    assert r.describe(bytes.fromhex("c30d04090308")) == "aes256/sha256"
    assert r.describe(b"\x00" * 6) == "unrecognised"


class _Conn:
    def __init__(self):
        self.calls = []

    async def execute(self, query, params):
        self.calls.append((query.as_string(None), params))

        class _Cur:
            rowcount = 2

        return _Cur()


def test_the_rewrite_is_one_guarded_statement_keyed_by_the_primary_key():
    column = next(c for c in ENCRYPTED_COLUMNS if c.table == "user_oauth_tokens")
    conn = _Conn()
    params = {"old": "k", "new": "k", "header": b"\xc3"}

    n = asyncio.run(r._update_rows(conn, column, [("u1", "codex"), ("u2", "codex")], params))

    [(query, bound)] = conn.calls
    assert n == 2
    assert query == (
        f'UPDATE "user_oauth_tokens" SET "{column.column}" = '
        f'pgp_sym_encrypt(pgp_sym_decrypt("{column.column}", %(old)s), %(new)s, '
        f"'{PGP_SYM_OPTIONS}') "
        '''WHERE ("user_id", "provider") IN ((%(k0_0)s, %(k0_1)s), (%(k1_0)s, %(k1_1)s)) '''
        f'AND "{column.column}" IS NOT NULL '
        f'AND substring("{column.column}" from 1 for 6) <> %(header)s'
    )
    assert bound["k1_0"] == "u2" and bound["k1_1"] == "codex"


class _Cursor:
    def __init__(self, rows=(), rowcount=0):
        self._rows, self.rowcount = list(rows), rowcount

    async def fetchall(self):
        return self._rows


class _RotationConn:
    """Stands in for a connection holding values under the old key, the new
    key, or neither. ``states`` maps (table, column) to a list of
    (row key, state); the statements are told apart by their text."""

    def __init__(self, states):
        self.states = states
        self.rotated = []

    def transaction(self):
        conn = self

        class _Savepoint:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *exc):
                return False

        return _Savepoint()

    def _column(self, text):
        for c in ENCRYPTED_COLUMNS:
            if f'"{c.table}"' in text and f'"{c.column}"' in text:
                return c
        raise AssertionError(text)

    async def execute(self, query, params=None):
        text = query.as_string(None)
        if text.startswith("LOCK"):
            return _Cursor()
        column = self._column(text)
        rows = self.states.get((column.table, column.column), [])
        if text.startswith("SELECT") and "ORDER BY" in text:
            return _Cursor([key for key, _ in rows])
        if text.startswith("UPDATE") and "IS NOT NULL" in text:
            if any(state != "old" for _, state in rows):
                raise r.ExternalRoutineInvocationException("bad decrypt")
            self.rotated += [key for key, _ in rows]
            return _Cursor(rowcount=len(rows))
        key = tuple(v for k, v in sorted(params.items()) if k.startswith("k"))
        state = dict(rows)[key]
        if text.startswith("UPDATE"):
            if state != "old":
                raise r.ExternalRoutineInvocationException("bad decrypt")
            self.rotated.append(key)
            return _Cursor(rowcount=1)
        if state == "bad":
            raise r.ExternalRoutineInvocationException("bad decrypt")
        return _Cursor([(True,)])


def _states(**by_column):
    first, second = ENCRYPTED_COLUMNS[0], ENCRYPTED_COLUMNS[1]
    return {
        (first.table, first.column): by_column.get("first", []),
        (second.table, second.column): by_column.get("second", []),
    }


def test_rotation_leaves_a_value_already_under_the_new_key_and_counts_it():
    first = ENCRYPTED_COLUMNS[0]
    width = len(first.key)
    keys = [tuple(f"{n}{i}" for i in range(width)) for n in "abc"]
    conn = _RotationConn(_states(first=[(keys[0], "old"), (keys[1], "new"), (keys[2], "old")]))

    moved, already = asyncio.run(r.rotate(conn, old_key="old", new_key="new"))

    assert already == 1
    assert moved[f"{first.table}.{first.column}"] == 2
    assert conn.rotated == [keys[0], keys[2]]


def test_rotation_with_every_value_under_the_old_key_counts_none_as_done():
    first = ENCRYPTED_COLUMNS[0]
    key = tuple("x" for _ in first.key)
    conn = _RotationConn(_states(first=[(key, "old")]))

    moved, already = asyncio.run(r.rotate(conn, old_key="old", new_key="new"))

    assert already == 0 and moved[f"{first.table}.{first.column}"] == 1


def test_rotation_aborts_on_a_value_neither_key_decrypts():
    import pytest

    first = ENCRYPTED_COLUMNS[0]
    key = tuple("x" for _ in first.key)
    other = tuple("y" for _ in first.key)
    conn = _RotationConn(_states(first=[(key, "new"), (other, "bad")]))

    with pytest.raises(r.ExternalRoutineInvocationException):
        asyncio.run(r.rotate(conn, old_key="old", new_key="new"))


def _apply_run(monkeypatch, *, sample_decrypts):
    """``_run`` with --apply over columns whose every value is current, the
    sampled value decrypting under the key or not."""
    import argparse

    header = bytes.fromhex("c30d04090308")

    class _Connection:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    async def connect(*args, **kwargs):
        return _Connection()

    async def current_header(conn):
        return header

    async def census(conn, column):
        return {r.describe(header): 1}

    async def decrypts(conn, column, key, header):
        return sample_decrypts

    async def rewrite_column(conn, column, **kwargs):
        return 0, 0  # every value is current: nothing selected

    monkeypatch.setenv(r.KEY_ENV, "k")
    monkeypatch.setattr(r, "build_db_uri", lambda: "postgresql://")
    monkeypatch.setattr(r.psycopg.AsyncConnection, "connect", connect)
    for name, fake in [("current_header", current_header), ("census", census),
                       ("decrypts", decrypts), ("rewrite_column", rewrite_column)]:
        monkeypatch.setattr(r, name, fake)
    args = argparse.Namespace(
        apply=True, rotate_from_env=None, application_stopped=False, batch_size=200, pause=0.0
    )
    return asyncio.run(r._run(args))


def test_apply_fails_like_the_dry_run_when_a_value_does_not_decrypt(monkeypatch):
    assert _apply_run(monkeypatch, sample_decrypts=False) == 1


def test_apply_succeeds_when_every_sampled_value_decrypts(monkeypatch):
    assert _apply_run(monkeypatch, sample_decrypts=True) == 0
