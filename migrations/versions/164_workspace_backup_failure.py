"""Migration 164: a workspace whose file backups keep failing says so.

``workspaces.files_backed_up_at`` moves only on a complete backup, so a
backup that fails on every pass left it standing still and said nothing
else. ``files_backup_failed_at`` is when the backups of the workspace started
failing, kept at the first failure until one succeeds, and
``files_backup_error`` is a short stable code for the latest failure
(``BackupFailure`` in ``src/server/contracts/backup_failure.py``). The complete
backup that sets ``files_backed_up_at`` clears both, so the two are set
together or not at all, which a check holds, beside one on the code.

Two nullable columns with no default rewrite no rows, and NULL on every
existing row reads as no failure known. The checks are added NOT VALID and
validated after, so the scan of the table blocks no writes. The previous
build never reads the columns.

Rollback: ``alembic downgrade 163`` drops both columns and their checks.
"""

from alembic import op

revision = "164"
down_revision = "163"
branch_labels = None
depends_on = None

_PAIR = "workspaces_files_backup_failure_pair"
_CODE = "workspaces_files_backup_error_code"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(f"""
        ALTER TABLE workspaces
            ADD COLUMN IF NOT EXISTS files_backup_failed_at TIMESTAMPTZ,
            ADD COLUMN IF NOT EXISTS files_backup_error TEXT,
            DROP CONSTRAINT IF EXISTS {_PAIR},
            ADD CONSTRAINT {_PAIR} CHECK (
                (files_backup_failed_at IS NULL) = (files_backup_error IS NULL)
            ) NOT VALID,
            DROP CONSTRAINT IF EXISTS {_CODE},
            ADD CONSTRAINT {_CODE} CHECK (
                files_backup_error IN ('result_too_large', 'unreachable', 'failed')
            ) NOT VALID
    """)
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = 0")
        op.execute(f"ALTER TABLE workspaces VALIDATE CONSTRAINT {_PAIR}")
        op.execute(f"ALTER TABLE workspaces VALIDATE CONSTRAINT {_CODE}")
        op.execute("RESET lock_timeout")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(f"""
        ALTER TABLE workspaces
            DROP CONSTRAINT IF EXISTS {_CODE},
            DROP CONSTRAINT IF EXISTS {_PAIR},
            DROP COLUMN IF EXISTS files_backup_error,
            DROP COLUMN IF EXISTS files_backup_failed_at
    """)
