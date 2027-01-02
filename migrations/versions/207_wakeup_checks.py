"""Migration 207: what a wakeup has looked at before it wakes its thread
(``check_spec``, null for one that wakes it directly), and what each look found
(``check_log``, one entry per slot). A series with a check takes up to 100
slots, and one ended by the wakes its looks may make stops for ``woke``."""

from alembic import op

revision = "207"
down_revision = "206"
branch_labels = None
depends_on = None


def _limits(slots: int, stops: str) -> None:
    op.execute(f"""
        ALTER TABLE wakeups
            DROP CONSTRAINT IF EXISTS wakeups_timed,
            ADD CONSTRAINT wakeups_timed CHECK (kind NOT IN ('at', 'cron')
                OR (timezone IS NOT NULL AND cardinality(schedule) BETWEEN 1 AND {slots})),
            DROP CONSTRAINT IF EXISTS wakeups_stop_reason_check,
            ADD CONSTRAINT wakeups_stop_reason_check CHECK (stop_reason IN ({stops}))
    """)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE wakeups
            ADD COLUMN IF NOT EXISTS check_spec JSONB,
            ADD COLUMN IF NOT EXISTS check_log JSONB NOT NULL DEFAULT '[]'
    """)
    _limits(100, "'24', '100', '7day', 'until', 'woke'")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    # Left without its check, a wakeup would start a turn at every slot.
    op.execute("DELETE FROM wakeups WHERE check_spec IS NOT NULL")
    _limits(24, "'24', '7day', 'until'")
    op.execute("ALTER TABLE wakeups DROP COLUMN IF EXISTS check_spec, DROP COLUMN IF EXISTS check_log")
