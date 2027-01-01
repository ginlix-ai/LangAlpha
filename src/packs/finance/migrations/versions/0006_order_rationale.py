"""Finance 0006: what an order or a trading plan rested on.

``order_attempts.rationale`` is written with the attempt and never changed: the
agent's reason, the files it rested on and the plan it cited, each as they
stood then. ``trading_plans.files`` is the same list of files for a plan, whose
reason it already holds. A file's entry names the object its bytes are in.

``trading_permissions.rationale_rule`` and ``paper_rationale_rule`` say whether
an order needs one, for real money and for simulated accounts. NULL reads as
optional.

A server from before this revision writes orders with no rationale and does not
ask for one where the user requires it.
Rollback: ``python -m src.packs.migrate downgrade finance 0005``
drops the columns, and with them every reason, file list and rule stored since.
"""

from alembic import op

revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None
requires_base = "168"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    # order_attempts first, as in 0005: a worker sending an order holds it
    # while it reads trading_permissions.
    op.execute("ALTER TABLE order_attempts ADD COLUMN rationale jsonb")
    op.execute("ALTER TABLE trading_plans ADD COLUMN files jsonb")
    op.execute(
        """
        ALTER TABLE trading_permissions
            ADD COLUMN rationale_rule text
            CONSTRAINT trading_permissions_rationale_rule_check CHECK (rationale_rule IN (
                'off', 'optional', 'required'
            )),
            ADD COLUMN paper_rationale_rule text
            CONSTRAINT trading_permissions_paper_rationale_rule_check
            CHECK (paper_rationale_rule IN (
                'off', 'optional', 'required'
            ))
        """
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE order_attempts DROP COLUMN rationale")
    op.execute("ALTER TABLE trading_plans DROP COLUMN files")
    op.execute(
        "ALTER TABLE trading_permissions DROP COLUMN rationale_rule, DROP COLUMN paper_rationale_rule"
    )
