"""Desk 0001: the trader's tracked plans.

``desk_plans`` holds one row per plan the agent recorded: the instrument and
the venue its levels are quoted on, the bias, the date it holds until, and its
setups, book rules and event calendar as JSON. A newer plan on the same
instrument supersedes the open one, so the Desk shows one live plan each.

Rollback: ``python -m src.packs.migrate downgrade desk base``
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

requires_base = "163"


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE desk_plans (
            plan_id uuid DEFAULT gen_random_uuid() PRIMARY KEY,
            user_id character varying(255) NOT NULL
                REFERENCES users (user_id) ON DELETE CASCADE,
            workspace_id character varying(255),
            thread_id character varying(255),
            instrument character varying(32) NOT NULL,
            quote_symbol character varying(32),
            venue character varying(40) NOT NULL,
            headline text NOT NULL,
            bias text NOT NULL,
            valid_until date NOT NULL,
            setups jsonb NOT NULL,
            rules jsonb NOT NULL DEFAULT '[]'::jsonb,
            events jsonb NOT NULL DEFAULT '[]'::jsonb,
            file_path text,
            status character varying(16) NOT NULL DEFAULT 'open'
                CHECK (status IN ('open', 'closed', 'superseded')),
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now()
        )
        """
    )
    op.execute(
        "CREATE INDEX desk_plans_user_status_idx ON desk_plans (user_id, status, created_at DESC)"
    )
    op.execute(
        """
        CREATE TRIGGER desk_plans_updated_at
            BEFORE UPDATE ON desk_plans
            FOR EACH ROW EXECUTE FUNCTION update_updated_at_column()
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS desk_plans")
