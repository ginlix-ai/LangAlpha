"""Keep the identity used to provision each Firecrawl Gateway account.

Existing accounts are identified by email. New accounts can use an external ID.
Neither identifier can be substituted for the other when replacing a key.

Keep the email domain configured on upgrades until all workers, including
the rollback build, understand both identities. Once an external ID exists,
older builds cannot reissue its key safely, even on the upgraded schema.
"""

from alembic import op
from sqlalchemy import text

revision = "177"
down_revision = "176"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE user_firecrawl_accounts
            ADD COLUMN external_user_id TEXT,
            ALTER COLUMN contact_email DROP NOT NULL,
            ADD CONSTRAINT firecrawl_one_identity
                CHECK (num_nonnulls(contact_email, external_user_id) = 1)
    """)


def downgrade_refusal(bind) -> str | None:
    if bind.execute(text("""
        SELECT EXISTS (SELECT FROM user_firecrawl_accounts WHERE external_user_id IS NOT NULL)
    """)).scalar():
        return "Cannot downgrade to 176 while Firecrawl accounts use external IDs."
    return None


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("LOCK TABLE user_firecrawl_accounts IN ACCESS EXCLUSIVE MODE")
    if refusal := downgrade_refusal(op.get_bind()):
        raise RuntimeError(refusal)
    op.execute("""
        ALTER TABLE user_firecrawl_accounts
            DROP CONSTRAINT firecrawl_one_identity,
            ALTER COLUMN contact_email SET NOT NULL,
            DROP COLUMN external_user_id
    """)
