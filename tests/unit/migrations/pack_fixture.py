"""A pack with a migration chain of its own, written into a temp pack root.

``notebook`` owns one table, ``notebook_entries``, with a foreign key to
``users(user_id)`` and a trigger on the base's ``update_updated_at_column()``;
its second revision adds a column. The rule tests hold it to the same rules as
every pack on disk, and the integration test runs it against Postgres.
"""

from __future__ import annotations

from pathlib import Path

from src.server.contracts.pack_schema import BASE_CUT

NAME = "notebook"
TABLES = ("notebook_entries",)

PACK_PY = """\
from src.packs import Pack, ServerPart

PACK = Pack(name="notebook", server=ServerPart(tables=("notebook_entries",)))
"""

FIRST = '''\
"""Notebook 0001: a user's notebook entries.

Rollback: ``python -m src.packs.migrate downgrade notebook base``
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

requires_base = "{requires_base}"


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE notebook_entries (
            entry_id uuid DEFAULT gen_random_uuid() PRIMARY KEY,
            user_id character varying(255) NOT NULL
                REFERENCES users (user_id) ON DELETE CASCADE,
            body text NOT NULL,
            updated_at timestamp with time zone DEFAULT now() NOT NULL
        )
        """
    )
    op.execute("CREATE INDEX idx_notebook_entries_user ON notebook_entries (user_id)")
    op.execute(
        """
        CREATE TRIGGER trg_notebook_entries_updated_at BEFORE UPDATE ON notebook_entries
            FOR EACH ROW EXECUTE FUNCTION update_updated_at_column()
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE notebook_entries")
'''

SECOND = '''\
"""Notebook 0002: an entry can be pinned.

Rollback: ``python -m src.packs.migrate downgrade notebook 0001``
"""

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

requires_base = "{requires_base}"


def upgrade() -> None:
    op.execute(
        "ALTER TABLE notebook_entries ADD COLUMN pinned boolean DEFAULT false NOT NULL"
    )


def downgrade() -> None:
    op.execute("ALTER TABLE notebook_entries DROP COLUMN pinned")
'''


def write_pack(
    root: Path,
    *,
    name: str = NAME,
    revisions: tuple[str, ...] = (FIRST, SECOND),
    requires_base: str | None = BASE_CUT,
) -> Path:
    """Writes the pack into ``root`` and returns its folder; ``revisions``
    are numbered from 0001 and named ``<n>_step.py``; ``requires_base=None``
    leaves the attribute out."""
    folder = root / name
    versions = folder / "migrations" / "versions"
    versions.mkdir(parents=True)
    (folder / "__init__.py").write_text("")
    (folder / "pack.py").write_text(PACK_PY.replace('"notebook"', f'"{name}"'))
    for n, text in enumerate(revisions, start=1):
        if requires_base is None:
            text = text.replace('requires_base = "{requires_base}"\n', "")
        (versions / f"{n:04d}_step.py").write_text(text.replace("{requires_base}", requires_base or ""))
    return folder
