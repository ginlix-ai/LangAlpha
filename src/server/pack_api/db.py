"""Connections to the app database, the locks its writers share, and
parameters made safe for Postgres.

``get_db_connection_string`` is the URL the server's pool connects to, TLS
settings included, for a pack's own command that runs without the pool."""

from src.server.database.pool import get_db_connection as get_db_connection
from src.server.database.pool import get_db_connection_string as get_db_connection_string
from src.server.database.session_lock import try_session_lock as try_session_lock
from src.server.database.user_lock import lock_user_profile as lock_user_profile
from src.server.database.user_lock import lock_user_writes as lock_user_writes
from src.server.utils.db import UpdateQueryBuilder as UpdateQueryBuilder
from src.server.utils.pg_sanitize import SafeJson as SafeJson
from src.server.utils.pg_sanitize import encoded_jsonb as encoded_jsonb
from src.server.utils.pg_sanitize import strip_pg_nul_str as strip_pg_nul_str

__all__ = [
    "SafeJson",
    "UpdateQueryBuilder",
    "encoded_jsonb",
    "get_db_connection",
    "get_db_connection_string",
    "lock_user_profile",
    "lock_user_writes",
    "strip_pg_nul_str",
    "try_session_lock",
]
