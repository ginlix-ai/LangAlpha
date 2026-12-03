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
import os
from pathlib import Path
from urllib.parse import quote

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


def database_url() -> str:
    """The SQLAlchemy URL the ``DB_*`` variables name."""
    db_host = os.getenv("DB_HOST", "localhost")
    db_port = os.getenv("DB_PORT", "5432")
    db_name = os.getenv("DB_NAME", "postgres")
    db_user = os.getenv("DB_USER", "postgres")
    db_password = os.getenv("DB_PASSWORD", "postgres")
    sslmode = os.getenv("DB_SSLMODE", "prefer")
    return (
        f"postgresql+psycopg://{quote(db_user, safe="")}:{quote(db_password, safe="")}"
        f"@{db_host}:{db_port}/{db_name}?sslmode={sslmode}"
    )


def for_config(url: str) -> str:
    """``url`` as an Alembic config option holds it: configparser reads ``%``
    as interpolation."""
    return url.replace("%", "%%")
