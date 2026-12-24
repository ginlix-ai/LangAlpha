"""Migration 183: a Drive file is shared as an artifact, and a link can open
to one team.

A shared Drive file's record is a ``share_links`` row of ``kind =
'drive_link'``. It belongs to the space its file is in (a person's, a team's
or an organization's), not to a workspace, so ``workspace_id`` is null on it
and on it alone. ``drive_entry_id`` (migration 155) names the file, so the
link follows it through a rename or a move inside its space and goes with it
on a purge. A file has one, whoever shares it. ``path`` repeats the entry id,
as a comment record's (``kind = 'drive'``) does; the file's own path is read
off the entry. A version of it holds paths relative to the folder its files
share, so ``share_links_shared_files`` asks a Drive link only for a list.

``artifact_version_files.drive_entry_id`` names the Drive file each of its
files was read from, and ``drive_seq`` that file's ``changed_seq`` then. A link
kept updated follows those files, never another that took one's place, and is
read again only when one of them changed since. No foreign key: a version
outlives the file. ``artifact_versions.folders_dropped`` counts the folders
above a version's files that its paths leave out, which a reference from the
Drive's top still spells.

``share_links.secrets_of`` names the people whose secrets a Drive link's
versions keep out: who published, and everyone who saved a file it carries,
kept here because a file's own history forgets them.
``drive_entries.past_savers`` keeps, for a file with no link yet, the savers of
the versions it dropped and, for a copy, of the file it came from. It starts
empty: whoever a file forgot before this migration is not known.

``audience_team_id`` narrows a link that opens to the organization to one of
its teams. It is stored beside ``audience = 'organization'`` rather than as an
audience of its own, so the build before this one, which reads only
``audience``, opens such a link to the organization at the widest, never to
anyone.

Online-safe as 155 is: columns nullable or with a constant default, checks added NOT
VALID under a short lock and validated in an autocommit block, indexes built
concurrently. Every row there is satisfies the new checks.

Rollback: roll the code back, then ``alembic downgrade 182``, which deletes
every Drive link with its versions and widens a team's links to the
organization. The previous build can run against this schema: it finds no
``drive_link`` by code. One thing it cannot do is open a team's link to
anyone: it leaves the team in place, which the check refuses, so the change
fails and the link stays the team's.
"""

from alembic import op

revision = "183"
down_revision = "182"
branch_labels = None
depends_on = None

_LOCK_TIMEOUT = "5s"
_BUILD_TIMEOUT = "15min"

_KIND = "share_links_kind_check"
_ARTIFACT_KIND = "share_links_artifact_kind"
_DRIVE_ENTRY = "share_links_drive_entry"
_SHARED_FILES = "share_links_shared_files"
_HOME = "share_links_workspace_or_drive"
_LINK_SHAPE = "share_links_drive_link_shape"
_TEAM = "share_links_audience_team"
_INDEX = "idx_share_links_drive_link"

_CHECKS = {
    _KIND: "kind IN ('file', 'app', 'chart', 'drive', 'drive_link')",
    _ARTIFACT_KIND: """
        kind IN ('file', 'chart', 'drive', 'drive_link') OR (
            created_thread_id IS NULL AND bound_thread_id IS NULL
            AND NOT keep_updated AND latest_seq = 0
            AND last_comment_number = 0
        )""",
    _DRIVE_ENTRY: "(kind IN ('drive', 'drive_link')) = (drive_entry_id IS NOT NULL)",
    _SHARED_FILES: """
        shared_at IS NULL OR (
            files IS NOT NULL AND cardinality(files) > 0
            AND (kind = 'drive_link' OR path = ANY(files))
        )""",
    _HOME: "(kind = 'drive_link') = (workspace_id IS NULL)",
    # Never shared from before versions, kept for a dashboard or commented on.
    _LINK_SHAPE: """
        kind <> 'drive_link' OR (
            path IS NOT NULL AND drive_entry_id::text = path
            AND port IS NULL AND title IS NULL
            AND created_thread_id IS NULL AND bound_thread_id IS NULL
            AND kept_at IS NULL AND legacy_refused IS NULL
            AND last_comment_number = 0
            AND (shared_at IS NULL OR shared_seq > 0)
        )""",
    _TEAM: "audience_team_id IS NULL OR audience IS NOT DISTINCT FROM 'organization'",
}

_BEFORE = {
    _KIND: "kind IN ('file', 'app', 'chart', 'drive')",
    _ARTIFACT_KIND: """
        kind IN ('file', 'chart', 'drive') OR (
            created_thread_id IS NULL AND bound_thread_id IS NULL
            AND NOT keep_updated AND latest_seq = 0
            AND last_comment_number = 0
        )""",
    _DRIVE_ENTRY: "(kind = 'drive') = (drive_entry_id IS NOT NULL)",
    _SHARED_FILES: """
        shared_at IS NULL
        OR (files IS NOT NULL AND cardinality(files) > 0 AND path = ANY(files))""",
}


def _replace(checks: dict[str, str]) -> None:
    op.execute(
        "ALTER TABLE share_links "
        + ", ".join(
            f"DROP CONSTRAINT IF EXISTS {name}, ADD CONSTRAINT {name} CHECK ({check}) NOT VALID"
            for name, check in checks.items()
        )
    )


def _validate(checks: dict[str, str]) -> None:
    for name in checks:
        op.execute(f"ALTER TABLE share_links VALIDATE CONSTRAINT {name}")


def upgrade() -> None:
    op.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
    op.execute("""
        ALTER TABLE share_links
            ADD COLUMN IF NOT EXISTS audience_team_id TEXT,
            ADD COLUMN IF NOT EXISTS secrets_of TEXT[] NOT NULL DEFAULT '{}',
            ALTER COLUMN workspace_id DROP NOT NULL
    """)
    op.execute("""
        ALTER TABLE artifact_version_files
            ADD COLUMN IF NOT EXISTS drive_entry_id UUID,
            ADD COLUMN IF NOT EXISTS drive_seq BIGINT
    """)
    op.execute("""
        ALTER TABLE artifact_versions
            ADD COLUMN IF NOT EXISTS folders_dropped INT NOT NULL DEFAULT 0
    """)
    op.execute("""
        ALTER TABLE drive_entries
            ADD COLUMN IF NOT EXISTS past_savers TEXT[] NOT NULL DEFAULT '{}'
    """)
    _replace(_CHECKS)
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = 0")
        op.execute(f"SET statement_timeout = '{_BUILD_TIMEOUT}'")
        try:
            _validate(_CHECKS)
            # Dropped first: IF NOT EXISTS would adopt the INVALID index a
            # failed concurrent build leaves.
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_INDEX}")
            op.execute(f"""
                CREATE UNIQUE INDEX CONCURRENTLY {_INDEX}
                ON share_links (drive_entry_id) WHERE kind = 'drive_link'
            """)
        finally:
            op.execute("RESET statement_timeout")
            op.execute("RESET lock_timeout")


def downgrade() -> None:
    op.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
    # Held to the commit, so no Drive link lands between the delete and the
    # checks that refuse one.
    op.execute("LOCK TABLE share_links IN ACCESS EXCLUSIVE MODE")
    op.execute("DELETE FROM share_links WHERE kind = 'drive_link'")
    op.execute(f"""
        ALTER TABLE share_links
            DROP CONSTRAINT IF EXISTS {_HOME},
            DROP CONSTRAINT IF EXISTS {_LINK_SHAPE},
            DROP CONSTRAINT IF EXISTS {_TEAM},
            DROP COLUMN IF EXISTS audience_team_id,
            DROP COLUMN IF EXISTS secrets_of,
            ALTER COLUMN workspace_id SET NOT NULL
    """)
    op.execute("""
        ALTER TABLE artifact_version_files
            DROP COLUMN IF EXISTS drive_entry_id,
            DROP COLUMN IF EXISTS drive_seq
    """)
    op.execute("ALTER TABLE artifact_versions DROP COLUMN IF EXISTS folders_dropped")
    op.execute("ALTER TABLE drive_entries DROP COLUMN IF EXISTS past_savers")
    _replace(_BEFORE)
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = 0")
        op.execute(f"SET statement_timeout = '{_BUILD_TIMEOUT}'")
        try:
            _validate(_BEFORE)
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_INDEX}")
        finally:
            op.execute("RESET statement_timeout")
            op.execute("RESET lock_timeout")
