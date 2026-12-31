"""Finance 0005: a paper level, and trading plans the user approves ahead.

``trading_permissions.paper_level`` is NULL until the user chooses one, which
reads as orders in a simulated account going out unasked, as they did before.

A trading plan is what the user approved, so ``terms`` is what is enforced and
``proposed_terms`` what the agent asked for, kept when the user changed it.
Like ``order_attempts`` the table references neither users nor workspaces: it
is the evidence an order that nobody was asked about is read against.
``order_attempts.plan_id`` is the plan an order went out under, and ``plan``
what the order's card says about it: that plan's name, or why none covered it.
``order_attempts.fill_final`` says the answer that ended an order also said how
much of it filled: without that word the plan keeps the order's room.

A server from before this revision reads neither ``paper_level`` nor a plan. It
asks about each live order of a user who chose ``plan_first`` since
(``trading_permission.agreement_stamp``), and lets paper orders out as it did.
Rollback: ``python -m src.packs.migrate downgrade finance 0004``
"""

from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None
requires_base = "168"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    # order_attempts first: a worker sending an order holds it while it reads
    # trading_permissions, so the other order would deadlock with it.
    op.execute(
        "ALTER TABLE order_attempts ADD COLUMN plan_id uuid, "
        "ADD COLUMN plan jsonb, ADD COLUMN fill_final boolean"
    )
    op.execute(
        "CREATE INDEX idx_order_attempts_plan ON order_attempts (plan_id) "
        "WHERE plan_id IS NOT NULL"
    )
    # An order and its changes are read together, whichever went out under one.
    op.execute(
        "CREATE INDEX idx_order_attempts_parent ON order_attempts (parent_attempt_id) "
        "WHERE parent_attempt_id IS NOT NULL"
    )
    op.execute(
        """
        ALTER TABLE trading_permissions
            ADD COLUMN paper_level text
            CONSTRAINT trading_permissions_paper_level_check CHECK (paper_level IN (
                'no_trading', 'approve_each', 'plan_first', 'autonomous'
            ))
        """
    )
    op.execute("ALTER TABLE trading_permission_events ADD COLUMN paper_level text")
    op.execute(
        """
        CREATE TABLE trading_plans (
            plan_id uuid DEFAULT gen_random_uuid() PRIMARY KEY,
            user_id character varying(255) NOT NULL,
            workspace_id uuid,
            thread_id uuid,
            conversation_response_id uuid,
            message_id text NOT NULL,
            tool_call_id text NOT NULL,
            name text NOT NULL,
            reason text NOT NULL,
            mode text NOT NULL CHECK (mode IN ('live', 'paper')),
            terms jsonb NOT NULL,
            proposed_terms jsonb NOT NULL,
            expires_at timestamp with time zone,
            status text NOT NULL DEFAULT 'proposed' CHECK (status IN (
                'proposed', 'active', 'paused', 'stopped', 'rejected', 'refused'
            )),
            status_reason text,
            decision_message text,
            decided_at timestamp with time zone,
            created_at timestamp with time zone DEFAULT now() NOT NULL,
            updated_at timestamp with time zone DEFAULT now() NOT NULL,
            CONSTRAINT trading_plans_call_key UNIQUE (user_id, message_id, tool_call_id)
        )
        """
    )
    op.execute(
        "CREATE INDEX trading_plans_user ON trading_plans (user_id, created_at DESC)"
    )
    op.execute(
        "CREATE INDEX trading_plans_proposed ON trading_plans (thread_id) "
        "WHERE status = 'proposed'"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    # The indexes go with their columns, bar the one on an older column.
    op.execute("DROP INDEX idx_order_attempts_parent")
    op.execute(
        "ALTER TABLE order_attempts DROP COLUMN plan_id, "
        "DROP COLUMN plan, DROP COLUMN fill_final"
    )
    op.execute("DROP TABLE trading_plans")
    op.execute("ALTER TABLE trading_permission_events DROP COLUMN paper_level")
    op.execute("ALTER TABLE trading_permissions DROP COLUMN paper_level")
