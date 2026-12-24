"""Personal MarketView layouts and proposed revisions.

Back up the table first. Downgrading deletes all layouts, previews and history.
Rollback: ``python -m src.packs.migrate downgrade finance 0001``
"""

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None
requires_base = "168"


def upgrade() -> None:
    op.execute("""
        CREATE TABLE finance_market_layouts (
            id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            user_id varchar(255) NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
            layout jsonb NOT NULL,
            revision integer NOT NULL CHECK (revision >= 0),
            target_id uuid REFERENCES finance_market_layouts(id) ON DELETE CASCADE,
            base_revision integer,
            history jsonb NOT NULL DEFAULT '[]',
            updated_at timestamptz NOT NULL DEFAULT now()
        )
    """)
    op.execute(
        "CREATE INDEX finance_layouts_owner ON finance_market_layouts (user_id, updated_at DESC)"
    )
    op.execute(
        "CREATE INDEX finance_layouts_target ON finance_market_layouts (target_id) "
        "WHERE target_id IS NOT NULL"
    )


def downgrade() -> None:
    op.execute("DROP TABLE finance_market_layouts")
