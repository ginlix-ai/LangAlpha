"""The Postgres URI the operator scripts under ``scripts/ops/`` connect with.

Read from the environment directly rather than importing ``src.config``: that
fires the app's ``load_dotenv()`` and would silently retarget a mutating script
at whatever ``.env`` happens to be on disk. ``src.utils.postgres_conninfo``,
which builds the server's own connections, imports nothing of the app.
"""

from __future__ import annotations

import os

from psycopg.conninfo import conninfo_to_dict

from src.utils.postgres_conninfo import connection_url, postgres_target


def build_db_uri(prefix: str = "DB_") -> str:
    """Assemble ``<prefix>HOST``/``PORT``/``NAME``/``USER``/``PASSWORD`` into a URI.

    ``prefix`` picks the pool: the app data database is ``DB_``, the LangGraph
    checkpointer ``MEMORY_DB_``. TLS policy is one setting for the server, so
    ``DB_SSLMODE`` and ``DB_SSLROOTCERT`` are read unprefixed either way.
    """
    return connection_url(postgres_target(prefix))


def point_app_pool_at(conninfo: str) -> None:
    """Make the app's pool, which builds its target from DB_*, connect where
    the script writes. Must run before the app is imported, whose dotenv
    load fills only what is unset."""
    params = conninfo_to_dict(conninfo)
    for key, param in (
        ("DB_HOST", "host"),
        ("DB_PORT", "port"),
        ("DB_NAME", "dbname"),
        ("DB_USER", "user"),
        ("DB_PASSWORD", "password"),
        ("DB_SSLMODE", "sslmode"),
        ("DB_SSLROOTCERT", "sslrootcert"),
    ):
        if params.get(param):
            os.environ[key] = str(params[param])
    # A URI that chooses its sslmode chooses its root certificate with it, none
    # included: an inherited DB_SSLROOTCERT would otherwise meet a mode it does
    # not go with (system takes verify-full only).
    if params.get("sslmode") and not params.get("sslrootcert"):
        os.environ["DB_SSLROOTCERT"] = ""
