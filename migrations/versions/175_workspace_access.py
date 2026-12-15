"""Give shared workspaces an access revision, ordered teams and explicit Drive grants.

Requires downtime. Stop old servers and workers before upgrading because
they read the removed columns. Existing workspaces keep their team's
access date and start with no connected Drives. Downgrade with this build
before starting an older one. It keeps only the first team and discards
all grants, pending cleanup and revisions.
"""

from alembic import op

revision = "175"
down_revision = "174"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE shared_workspaces ADD COLUMN IF NOT EXISTS access_revision BIGINT NOT NULL DEFAULT 0
    """)
    op.execute("ALTER TABLE shared_workspaces ADD COLUMN cleanup_due_at TIMESTAMPTZ")
    op.execute("""
        CREATE INDEX ix_shared_workspaces_cleanup_due ON shared_workspaces (cleanup_due_at)
        WHERE cleanup_due_at IS NOT NULL
    """)
    # A thread can disappear before a suspension arrives. Keep only who
    # ran a turn on which shared computer, independent of thread content.
    op.execute("""
        CREATE TABLE shared_workspace_senders (
            workspace_id UUID NOT NULL REFERENCES shared_workspaces ON DELETE CASCADE,
            user_id VARCHAR(255) NOT NULL REFERENCES users ON DELETE CASCADE,
            PRIMARY KEY (user_id, workspace_id)
        )
    """)
    op.execute("""
        CREATE TABLE IF NOT EXISTS shared_workspace_drive (
            workspace_id UUID NOT NULL REFERENCES shared_workspaces ON DELETE CASCADE,
            space_id UUID NOT NULL REFERENCES drive_spaces ON DELETE CASCADE,
            writable BOOLEAN NOT NULL,
            granted_by VARCHAR(255) NOT NULL,
            PRIMARY KEY (workspace_id, space_id)
        )
    """)
    op.execute("""
        CREATE INDEX IF NOT EXISTS ix_shared_workspace_drive_space
        ON shared_workspace_drive (space_id)
    """)
    op.execute("""
        ALTER TABLE shared_workspaces ADD CONSTRAINT shared_workspace_audience
            UNIQUE (workspace_id, everyone)
    """)
    op.execute("""
        CREATE TABLE shared_workspace_teams (
            workspace_id UUID NOT NULL,
            team_id TEXT NOT NULL,
            position INTEGER NOT NULL,
            added_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            everyone BOOLEAN NOT NULL DEFAULT FALSE CHECK (NOT everyone),
            PRIMARY KEY (workspace_id, team_id),
            FOREIGN KEY (workspace_id, everyone)
                REFERENCES shared_workspaces(workspace_id, everyone) ON DELETE CASCADE
        )
    """)
    op.execute("""
        INSERT INTO shared_workspace_teams (workspace_id, team_id, position, added_at)
        SELECT workspace_id, team_id, 1, team_since
          FROM shared_workspaces WHERE team_id IS NOT NULL
    """)
    op.execute("CREATE INDEX ix_workspace_teams_team ON shared_workspace_teams(team_id, workspace_id)")
    op.execute("""
        ALTER TABLE shared_workspaces DROP COLUMN team_id, DROP COLUMN team_since
    """)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE shared_workspaces ADD COLUMN team_id TEXT, ADD COLUMN team_since TIMESTAMPTZ,
            ADD CONSTRAINT shared_workspaces_team_since CHECK ((team_id IS NULL) = (team_since IS NULL)),
            ADD CONSTRAINT shared_workspaces_team_or_everyone CHECK (team_id IS NULL OR NOT everyone)
    """)
    op.execute("""
        UPDATE shared_workspaces s
           SET team_id = t.team_id, team_since = t.added_at
          FROM (SELECT DISTINCT ON (workspace_id) workspace_id, team_id, added_at
                  FROM shared_workspace_teams ORDER BY workspace_id, position, team_id) t
         WHERE t.workspace_id = s.workspace_id
    """)
    op.execute("CREATE INDEX ix_shared_workspaces_team ON shared_workspaces (org_id, team_id) WHERE team_id IS NOT NULL")
    op.execute("DROP TABLE shared_workspace_teams")
    op.execute("ALTER TABLE shared_workspaces DROP CONSTRAINT shared_workspace_audience")
    op.execute("DROP TABLE shared_workspace_senders")
    op.execute("DROP TABLE shared_workspace_drive")
    op.execute("ALTER TABLE shared_workspaces DROP COLUMN cleanup_due_at, DROP COLUMN access_revision")
