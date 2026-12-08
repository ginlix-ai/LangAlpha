"""Migration 163: a Drive space for each team and one for its organization.

``drive_spaces`` held only personal spaces. A team's or an organization's is
a row of kind ``team`` or ``org`` naming the ids the account gives
(``org_id``, ``team_id``: text, no foreign key, as ``shared_workspaces``
keeps them), made the first time a member lists or opens it. Membership is
read from the account on every call, never copied here.

``name`` is the team's or organization's name as a member's account last
showed it, NULL for a personal space, and ``named_at`` when it was last set:
members' accounts learn of a rename at different moments, so a name stands
for a while before another member's account may change it again. ``folder``
is the one path segment a space appears as under the agent's
``.agents/drive/`` and the name a client passes to open it: ``personal``,
``org``, or ``team-<slug>``, unique within the organization so two teams
never share a folder.

``drive_spaces_shape`` replaces ``drive_spaces_personal_owner`` with the three
shapes: a personal space names its owner and no organization, an org space
its organization alone, a team space its organization and team. Each existing
row is a personal one with its owner, so the check holds on every row.

``ix_drive_spaces_org`` serves the read of an organization's bytes, which
runs on every write and usage read in a shared space.

Locking: the first ``ALTER TABLE`` takes an ACCESS EXCLUSIVE lock on
``drive_spaces``, held until the migration's transaction commits (Alembic
runs pending revisions in one transaction, ``migrations/env.py``), so Drive
requests queue behind it for that whole time. The 5 s ``lock_timeout``
bounds only the wait to get the lock. The table is one row per person who
opened the Drive, and the new columns are nullable or take a constant
default, so no row is rewritten and the checks and indexes are quick.

Rollback: roll the code back first, then ``alembic downgrade 162``, which
deletes every team and organization space (the previous build cannot show
them) and, by cascade, their files, versions, trash, memos and memo events,
the comment records on their files with the comments on them, and their
uploads. Their bytes in object storage lose their reference and the blob
sweep collects them; multipart uploads still open in the store for those
spaces are left to the bucket's own lifecycle rule.
"""

from alembic import op

revision = "163"
down_revision = "162"
branch_labels = None
depends_on = None

_SHAPE = "drive_spaces_shape"
_PERSONAL_OWNER = "drive_spaces_personal_owner"
_ORG = "uq_drive_spaces_org"
_TEAM = "uq_drive_spaces_team"
_TEAM_FOLDER = "uq_drive_spaces_team_folder"
_BY_ORG = "ix_drive_spaces_org"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE drive_spaces
            ADD COLUMN IF NOT EXISTS org_id VARCHAR(255),
            ADD COLUMN IF NOT EXISTS team_id VARCHAR(255),
            ADD COLUMN IF NOT EXISTS name TEXT,
            ADD COLUMN IF NOT EXISTS named_at TIMESTAMPTZ,
            ADD COLUMN IF NOT EXISTS folder TEXT NOT NULL DEFAULT 'personal'
    """)
    op.execute(f"""
        ALTER TABLE drive_spaces
            DROP CONSTRAINT IF EXISTS {_PERSONAL_OWNER},
            DROP CONSTRAINT IF EXISTS {_SHAPE},
            ADD CONSTRAINT {_SHAPE} CHECK (
                (kind = 'personal' AND user_id IS NOT NULL
                    AND org_id IS NULL AND team_id IS NULL AND folder = 'personal')
                OR (kind = 'org' AND user_id IS NULL
                    AND org_id IS NOT NULL AND team_id IS NULL AND folder = 'org')
                OR (kind = 'team' AND user_id IS NULL
                    AND org_id IS NOT NULL AND team_id IS NOT NULL
                    AND folder LIKE 'team-_%')
            )
    """)
    op.execute(
        f"CREATE UNIQUE INDEX IF NOT EXISTS {_ORG} ON drive_spaces (org_id) WHERE kind = 'org'"
    )
    op.execute(
        f"CREATE UNIQUE INDEX IF NOT EXISTS {_TEAM} "
        "ON drive_spaces (org_id, team_id) WHERE kind = 'team'"
    )
    op.execute(
        f"CREATE UNIQUE INDEX IF NOT EXISTS {_TEAM_FOLDER} "
        "ON drive_spaces (org_id, folder) WHERE kind = 'team'"
    )
    # Only team and org rows have an organization (the shape check).
    op.execute(f"CREATE INDEX IF NOT EXISTS {_BY_ORG} ON drive_spaces (org_id) WHERE org_id IS NOT NULL")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    # The cascade takes everything that hangs off each space (the docstring
    # lists it).
    op.execute("DELETE FROM drive_spaces WHERE kind <> 'personal'")
    op.execute(f"DROP INDEX IF EXISTS {_BY_ORG}")
    op.execute(f"DROP INDEX IF EXISTS {_TEAM_FOLDER}")
    op.execute(f"DROP INDEX IF EXISTS {_TEAM}")
    op.execute(f"DROP INDEX IF EXISTS {_ORG}")
    op.execute(f"""
        ALTER TABLE drive_spaces
            DROP CONSTRAINT IF EXISTS {_SHAPE},
            DROP CONSTRAINT IF EXISTS {_PERSONAL_OWNER},
            ADD CONSTRAINT {_PERSONAL_OWNER}
                CHECK (kind <> 'personal' OR user_id IS NOT NULL)
    """)
    op.execute("""
        ALTER TABLE drive_spaces
            DROP COLUMN IF EXISTS folder,
            DROP COLUMN IF EXISTS named_at,
            DROP COLUMN IF EXISTS name,
            DROP COLUMN IF EXISTS team_id,
            DROP COLUMN IF EXISTS org_id
    """)
