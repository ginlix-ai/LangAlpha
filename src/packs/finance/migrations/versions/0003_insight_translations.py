"""Finance 0003: a market brief carries its translations.

``translations`` maps a language tag to the brief's text in it. Downgrading
deletes them; each brief stays in the language it was written in.
Rollback: ``python -m src.packs.migrate downgrade finance 0002``
"""

from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None
requires_base = "168"


def upgrade() -> None:
    op.execute("ALTER TABLE market_insights ADD COLUMN translations jsonb")


def downgrade() -> None:
    op.execute("ALTER TABLE market_insights DROP COLUMN translations")
