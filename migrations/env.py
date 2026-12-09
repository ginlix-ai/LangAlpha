"""Alembic environment configuration for langalpha.

Builds the database URL from DB_* environment variables (same as the rest
of the application).
"""

import importlib.util
from logging.config import fileConfig
from pathlib import Path

from alembic import context
from sqlalchemy import engine_from_config, pool

# Loaded by its path rather than imported: alembic.ini's prepend_sys_path puts
# only the working directory on the path, and the chain runs from any.
_spec = importlib.util.spec_from_file_location(
    "migrations_database_url", Path(__file__).resolve().with_name("database_url.py")
)
_database = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_database)

# Load .env from project root
_database.load_environment()

# Alembic Config object
config = context.config

# Only build from DB_* env vars when the URL hasn't been set programmatically
# (e.g. by the integration test fixture via set_main_option).
current_url = config.get_main_option("sqlalchemy.url")
if not current_url or current_url == _database.PLACEHOLDER:
    config.set_main_option("sqlalchemy.url", _database.for_config(_database.database_url()))

# Python logging
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

# No ORM metadata — langalpha uses raw psycopg3, not SQLAlchemy models.
# Migrations are written as raw SQL via op.execute().
target_metadata = None


def run_migrations_offline() -> None:
    """Run migrations in 'offline' mode (generates SQL script)."""
    url = config.get_main_option("sqlalchemy.url")
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Run migrations in 'online' mode (applies directly to database)."""
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    with connectable.connect() as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
        )

        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
