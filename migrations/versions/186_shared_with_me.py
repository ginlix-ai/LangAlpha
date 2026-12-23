"""Migration 186: files others share with a person: which they opened, which
they took off their list, and which they saved as their own.

A file shared with one of a person's teams is on their Shared with me list
with no row here; one shared with the whole organization or with anyone is
there once they open it, which ``shared_with_me.opened_at`` records.
``removed_at`` is set when they take a file off the list, for a team's file
too, and cleared when they open its link again. Rows go with the link and with
the person.

``idx_share_links_audience_team`` finds the files shared with a team. It is
built CONCURRENTLY in an autocommit block under no lock timeout, bounded by a
statement timeout, its settings reset at the end.

``drive_entries.from_link`` marks what a copy saved from someone's link put in
a Drive, its files and its folders, with an id of that copy's own. A page among
them was written by someone else, so its view reads no further than its copy
(``drive_page_grants``). It goes with the entry wherever it is moved or copied
in the Drive.
``drive_page_grant`` signs the address a Drive page is framed at.

Rollback: ``alembic downgrade 185`` drops them. The previous build reads none.

Revision ID: 186
Revises: 185
"""

from alembic import op

revision = "186"
down_revision = "185"
branch_labels = None
depends_on = None

_INDEX = "idx_share_links_audience_team"
_BUILD_TIMEOUT = "15min"
_KEY = "drive_page_grant"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        CREATE TABLE IF NOT EXISTS shared_with_me (
            user_id VARCHAR(255) NOT NULL
                REFERENCES users(user_id) ON DELETE CASCADE ON UPDATE CASCADE,
            code TEXT NOT NULL REFERENCES share_links(code) ON DELETE CASCADE,
            opened_at TIMESTAMPTZ,
            removed_at TIMESTAMPTZ,
            PRIMARY KEY (user_id, code)
        )
    """)
    # The link's cascade looks rows up by code.
    op.execute("CREATE INDEX IF NOT EXISTS idx_shared_with_me_code ON shared_with_me (code)")
    op.execute("ALTER TABLE drive_entries ADD COLUMN IF NOT EXISTS from_link UUID")
    op.execute(f"""
        INSERT INTO server_keys (name, secret)
        VALUES ('{_KEY}', gen_random_bytes(32))
        ON CONFLICT (name) DO NOTHING
    """)
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = 0")
        op.execute(f"SET statement_timeout = '{_BUILD_TIMEOUT}'")
        try:
            # Dropped first: IF NOT EXISTS would adopt the INVALID index a
            # failed concurrent build leaves.
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_INDEX}")
            op.execute(f"""
                CREATE INDEX CONCURRENTLY {_INDEX}
                ON share_links (audience_team_id)
                WHERE audience_team_id IS NOT NULL AND shared_at IS NOT NULL
            """)
        finally:
            op.execute("RESET statement_timeout")
            op.execute("RESET lock_timeout")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(f"DELETE FROM server_keys WHERE name = '{_KEY}'")
    op.execute("ALTER TABLE drive_entries DROP COLUMN IF EXISTS from_link")
    op.execute("DROP TABLE IF EXISTS shared_with_me")
    op.execute(f"DROP INDEX IF EXISTS {_INDEX}")
