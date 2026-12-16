"""What the server keeps: OAuth clients, sign-ins in progress, codes, tokens,
and each connection's Exness credentials.

SQLite, because this is one small service with one writer, and its state is
nothing anyone else reads. Tokens and codes are stored as SHA-256 hashes, so a
copy of the file grants nothing; the Exness API key and private key are
encrypted with the deployment's ``EXNESS_MCP_SECRET_KEY`` (a Fernet key), so the
file alone cannot sign an order either.
"""

from __future__ import annotations

import hashlib
import json
import secrets
import sqlite3
import threading
import time
from dataclasses import dataclass
from typing import Any

from cryptography.fernet import Fernet, InvalidToken

from brokers.exness_mcp.client import Credentials, env_credentials

_SCHEMA = """
CREATE TABLE IF NOT EXISTS clients (
    client_id TEXT PRIMARY KEY,
    info TEXT NOT NULL,
    created REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS pending (
    id TEXT PRIMARY KEY,
    client_id TEXT NOT NULL,
    params TEXT NOT NULL,
    expires REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS codes (
    code_hash TEXT PRIMARY KEY,
    client_id TEXT NOT NULL,
    connection_id TEXT NOT NULL,
    params TEXT NOT NULL,
    expires REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS connections (
    id TEXT PRIMARY KEY,
    secret TEXT NOT NULL,
    account_id TEXT NOT NULL,
    is_demo INTEGER NOT NULL,
    profile TEXT NOT NULL,
    created REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS tokens (
    token_hash TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    client_id TEXT NOT NULL,
    connection_id TEXT NOT NULL,
    scopes TEXT NOT NULL,
    resource TEXT,
    expires REAL
);
CREATE INDEX IF NOT EXISTS tokens_by_connection ON tokens(connection_id);
"""


def digest(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def new_secret(nbytes: int = 32) -> str:
    return secrets.token_urlsafe(nbytes)


@dataclass(frozen=True)
class Connection:
    id: str
    creds: Credentials
    is_demo: bool
    #: What Exness said about the account when it was connected: name, type,
    #: currency, leverage. Shown back, never trusted for a decision.
    profile: dict[str, Any]


@dataclass(frozen=True)
class TokenRow:
    kind: str
    client_id: str
    connection_id: str
    scopes: list[str]
    resource: str | None
    expires: float | None


class Store:
    def __init__(self, path: str, secret_key: str):
        try:
            self._fernet = Fernet(secret_key.encode() if isinstance(secret_key, str) else secret_key)
        except (ValueError, TypeError) as exc:
            raise ValueError(
                "EXNESS_MCP_SECRET_KEY must be a Fernet key "
                "(python -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())')"
            ) from exc
        self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.executescript(_SCHEMA)
        self._lock = threading.Lock()

    def _exec(self, sql: str, args: tuple = ()) -> list[tuple]:
        with self._lock:
            return self._db.execute(sql, args).fetchall()

    def sweep(self) -> None:
        now = time.time()
        with self._lock:
            self._db.execute("DELETE FROM pending WHERE expires < ?", (now,))
            self._db.execute("DELETE FROM codes WHERE expires < ?", (now,))
            self._db.execute(
                "DELETE FROM tokens WHERE expires IS NOT NULL AND expires < ?", (now,)
            )

    # --- clients -----------------------------------------------------------

    def put_client(self, client_id: str, info: dict[str, Any]) -> None:
        self._exec(
            "INSERT OR REPLACE INTO clients VALUES (?, ?, ?)",
            (client_id, json.dumps(info), time.time()),
        )

    def get_client(self, client_id: str) -> dict[str, Any] | None:
        rows = self._exec("SELECT info FROM clients WHERE client_id = ?", (client_id,))
        return json.loads(rows[0][0]) if rows else None

    # --- sign-ins in progress ------------------------------------------------

    def put_pending(self, client_id: str, params: dict[str, Any], ttl_s: float) -> str:
        pending_id = new_secret()
        self._exec(
            "INSERT INTO pending VALUES (?, ?, ?, ?)",
            (pending_id, client_id, json.dumps(params), time.time() + ttl_s),
        )
        return pending_id

    def get_pending(self, pending_id: str) -> tuple[str, dict[str, Any]] | None:
        rows = self._exec(
            "SELECT client_id, params FROM pending WHERE id = ? AND expires >= ?",
            (pending_id, time.time()),
        )
        return (rows[0][0], json.loads(rows[0][1])) if rows else None

    def drop_pending(self, pending_id: str) -> None:
        self._exec("DELETE FROM pending WHERE id = ?", (pending_id,))

    # --- connections ---------------------------------------------------------

    def put_connection(
        self,
        creds: Credentials,
        *,
        is_demo: bool,
        profile: dict[str, Any],
        from_env: bool = False,
    ) -> str:
        """Save a connection. One made from the environment's key keeps no copy
        of it: the key is read from the environment on every use, so rotating
        it there reaches every such connection, and unsetting it ends them."""
        connection_id = new_secret(18)
        stored: dict[str, Any] = (
            {"source": "env"}
            if from_env
            else {
                "api_key": creds.api_key,
                "private_key": creds.private_key,
                "account_id": creds.account_id,
                "gateway": creds.gateway,
            }
        )
        secret = self._fernet.encrypt(json.dumps(stored).encode()).decode()
        self._exec(
            "INSERT INTO connections VALUES (?, ?, ?, ?, ?, ?)",
            (connection_id, secret, creds.account_id, int(is_demo), json.dumps(profile), time.time()),
        )
        return connection_id

    def get_connection(self, connection_id: str) -> Connection | None:
        rows = self._exec(
            "SELECT secret, is_demo, profile, account_id FROM connections WHERE id = ?",
            (connection_id,),
        )
        if not rows:
            return None
        try:
            data = json.loads(self._fernet.decrypt(rows[0][0].encode()))
        except InvalidToken:
            # Written under another secret key: unusable, and the user has to
            # connect again rather than be signed with a key we cannot read.
            return None
        if data.get("source") == "env":
            creds = env_credentials()
            # The environment now names another account, or none: this
            # connection was consented for the one it named then.
            if creds is None or creds.account_id != rows[0][3]:
                return None
        else:
            creds = Credentials(**data)
        return Connection(
            id=connection_id,
            creds=creds,
            is_demo=bool(rows[0][1]),
            profile=json.loads(rows[0][2]),
        )

    def drop_connection(self, connection_id: str) -> None:
        with self._lock:
            self._db.execute("DELETE FROM tokens WHERE connection_id = ?", (connection_id,))
            self._db.execute("DELETE FROM codes WHERE connection_id = ?", (connection_id,))
            self._db.execute("DELETE FROM connections WHERE id = ?", (connection_id,))

    # --- codes and tokens ------------------------------------------------------

    def put_code(
        self, code: str, client_id: str, connection_id: str, params: dict[str, Any], ttl_s: float
    ) -> None:
        self._exec(
            "INSERT INTO codes VALUES (?, ?, ?, ?, ?)",
            (digest(code), client_id, connection_id, json.dumps(params), time.time() + ttl_s),
        )

    def get_code(self, code: str) -> tuple[str, str, dict[str, Any], float] | None:
        rows = self._exec(
            "SELECT client_id, connection_id, params, expires FROM codes WHERE code_hash = ?",
            (digest(code),),
        )
        if not rows:
            return None
        client_id, connection_id, params, expires = rows[0]
        return client_id, connection_id, json.loads(params), expires

    def drop_code(self, code: str) -> None:
        self._exec("DELETE FROM codes WHERE code_hash = ?", (digest(code),))

    def put_token(
        self,
        token: str,
        *,
        kind: str,
        client_id: str,
        connection_id: str,
        scopes: list[str],
        resource: str | None,
        ttl_s: float | None,
    ) -> float | None:
        expires = time.time() + ttl_s if ttl_s else None
        self._exec(
            "INSERT INTO tokens VALUES (?, ?, ?, ?, ?, ?, ?)",
            (digest(token), kind, client_id, connection_id, json.dumps(scopes), resource, expires),
        )
        return expires

    def get_token(self, token: str, kind: str) -> TokenRow | None:
        rows = self._exec(
            "SELECT client_id, connection_id, scopes, resource, expires FROM tokens "
            "WHERE token_hash = ? AND kind = ?",
            (digest(token), kind),
        )
        if not rows:
            return None
        client_id, connection_id, scopes, resource, expires = rows[0]
        if expires is not None and expires < time.time():
            return None
        return TokenRow(kind, client_id, connection_id, json.loads(scopes), resource, expires)

    def drop_token(self, token: str) -> None:
        self._exec("DELETE FROM tokens WHERE token_hash = ?", (digest(token),))
