"""The Alembic environment every pack's migration chain runs in.

``python -m src.packs.migrate`` gives it the pack's revisions, its version
table and the database URL, which the runner builds as the base chain's
``env.py`` does, so a pack's chain lands in the base's database and is
recorded apart from the base's. Run any other way it refuses rather than
record a pack's revisions in the base's version table.
"""

from logging.config import fileConfig

from alembic import context
from sqlalchemy import engine_from_config, pool

from src.packs.migrate import env_refusal

config = context.config

version_table = config.get_main_option("version_table") or ""
url = config.get_main_option("sqlalchemy.url") or ""
refusal = env_refusal(version_table, url)
if refusal is not None:
    raise RuntimeError(refusal)

if config.config_file_name is not None:
    fileConfig(config.config_file_name)


def run_migrations_offline() -> None:
    context.configure(
        url=url,
        target_metadata=None,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        version_table=version_table,
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    with connectable.connect() as connection:
        context.configure(
            connection=connection, target_metadata=None, version_table=version_table
        )
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
