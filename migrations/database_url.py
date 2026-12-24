"""The database every migration chain runs against, from the ``DB_*``
variables the rest of the application reads.

Read directly rather than through ``src.config``: migrations must run without
the application stack (and its agent_config.yaml) being importable. The base
chain's ``env.py`` builds its URL here, and so does ``python -m
src.packs.migrate``, which hands it to the packs' environment
(``src/packs/migrations_env/env.py``), so a pack's chain lands in the base's
database.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType

from dotenv import load_dotenv

#: The URL ``alembic.ini`` carries until an environment sets the real one.
PLACEHOLDER = "driver://user:pass@localhost/dbname"


def load_environment() -> None:
    """Loads the repository's ``.env``, which never overrides a variable
    already set, then refuses a setting still under a former name.

    The refusal is ``src/config/env.py``'s, loaded by its path as this file
    is, so a run refuses every former name in its ``RENAMED_SETTINGS`` before
    any revision reads one (046 and 055 read the agent's config file)."""
    repository = Path(__file__).resolve().parent.parent
    load_dotenv(repository / ".env")
    spec = importlib.util.spec_from_file_location(
        "migrations_config_env", repository / "src" / "config" / "env.py"
    )
    spec.loader.exec_module(importlib.util.module_from_spec(spec))


def _conninfo() -> ModuleType:
    """``src/utils/postgres_conninfo.py``, which builds every connection the
    server makes, loaded by its path as ``env.py`` is above."""
    path = Path(__file__).resolve().parent.parent / "src" / "utils" / "postgres_conninfo.py"
    spec = importlib.util.spec_from_file_location("migrations_postgres_conninfo", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def database_url() -> str:
    """The SQLAlchemy URL the ``DB_*`` variables name, TLS settings
    (``DB_SSLMODE``, ``DB_SSLROOTCERT``) included."""
    conninfo = _conninfo()
    return conninfo.connection_url(conninfo.postgres_target("DB_"), scheme="postgresql+psycopg")


def for_config(url: str) -> str:
    """``url`` as an Alembic config option holds it: configparser reads ``%``
    as interpolation."""
    return url.replace("%", "%%")
