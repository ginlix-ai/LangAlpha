"""Migration 167: an organization's and each team's knowledge base.

A knowledge base is a Drive space of its own kind: ``kb_org``, one per
organization (folder ``kb-org``), and ``kb_team``, one per team
(``kb-team-<slug>``), beside the ``org`` and ``team`` files spaces. Members
read it; it changes only by publishing, which the server checks, not the
table. The server reads a ``kb_*`` row as an org or team space whose
purpose is ``knowledge`` (``database/drive/spaces.py``); the table stores
only the kind, so no query a build before this one makes by kind
(``kind = 'org'``, ``kind = 'team'``) matches a knowledge base; one by id
does, which the guard below keeps such a build from acting on.

``drive_spaces_kind_check`` takes the two kinds, and the shape check ties
each to its folder. The unique indexes on the ``org`` and ``team`` rows stay
as migration 163 made them; ``uq_drive_spaces_kb_org``,
``uq_drive_spaces_kb_team`` and ``uq_drive_spaces_kb_team_folder`` do the same
for the knowledge bases. A folder stays unique within its organization
across both kinds with no index spanning them: a team's files folder starts
``team-`` and its knowledge base's ``kb-team-``, so the two never meet.

``drive_entries.ended`` takes a third value, ``withdrawn``: a file a later
publish no longer contains, deleted from every listing but never in the
trash, so neither the sweep nor the trash's bound purges it and its versions
stay. Its bytes are the entry's history and count against the allowance as
a live file's do: migration 150's counters (``drive_versions_counted``,
``drive_entries_counted``) now count a withdrawn entry's versions as live
references. Unpublishing the entry moves its withdrawn files into the trash
item the entry goes to, which moves their bytes to the trash's count.

``kb_entries`` is one row per entry (``root_entry_id``, the published file
or folder in the knowledge base): who published it first and when, its
count of publishes (``last_seq``) and when the last was made, whether it
was unpublished, and whether a takedown is owed it (``takedown_owed_at``,
with its reason and whose change it follows): marked in the transaction of
the change that owes it, so the obligation outlives the outbox job, which
cascades away with its thread, and the Drive sweep takes down what is owed
still, trying those it tried longest ago last (``takedown_tried_at``), so
entries that keep failing never crowd out the rest; cleared once nothing of
the entry is left, live or in the trash. ``kb_publications`` is one row per publish of an entry,
``seq`` counting from 1: its title and summary, who made it, where it came
from, and in ``produced`` each file it left in the entry with the version it
stands at. The source is a pointer, not a reference: a Drive entry
(``source_space_id``, ``source_entry_id``, ``source_path``) or a thread
(``source_thread_id``), either of which may go while the publication stays;
an entry's source is its last publish's. ``source_thread_ids`` holds every
thread whose turns a thread's publish shows, itself and a fork's sources,
and a publish from another knowledge base's entry every thread that entry
carries, so any of them made private takes the entry down (a GIN index matches them by
overlap). ``source_workspace_ids`` holds the workspaces those threads were in
as it was published, and those a copied entry carries, so a workspace's work
kept inside it or deleted takes the entry down after the thread it came from
is deleted (a GIN index again). ``root_entry_id`` has no foreign key to ``drive_entries`` for the
same reason: an unpublished entry is purged from the trash after its days,
and its rows stay as the record of what was published.

The organization library keeps only skills: threads and files are published
to the knowledge base, so their rows are deleted and the kind check takes
``skill`` alone. The thread and file columns stay for a build before this
one, still serving while a deploy drains, whose reads name them.

Locking: the ``ALTER TABLE`` statements take ACCESS EXCLUSIVE locks on
``drive_spaces`` and ``drive_entries`` until the migration's transaction
commits. No column is added and no row rewritten. The kind and shape checks
scan ``drive_spaces`` (one row per person who opened the Drive, and per team
and organization), and the new indexes build on it. The ``ended`` check is
added ``NOT VALID``: it allows everything the one it replaces did, so
``drive_entries`` is not scanned; new and changed rows are still checked.
The library's kind check scans ``org_library_items`` under its lock, as
its rows are deleted first (none in production on 2026-12-11).

Any build serving beside this migration, one from before it still serving
while a deploy drains included, must carry the guard that makes Drive
access and the maintenance sweep act only on the space kinds the build
knows: such a build never opens a ``kb_*`` space nor sweeps one. A build
without it opens a knowledge base by id as a writable team or organization
space, and its retention recount there counts a withdrawn file as trash,
which the sweep can then delete with its versions. A build from before
this migration has its publishes of a thread or file to the organization
library refused by the kind check until it is gone; its skill publishes are
unchanged.

Rollback: roll the code back first, to a build that carries that guard
(as above: it serves while this migration's rows exist), then ``alembic
downgrade 166``, which drops ``kb_publications`` and ``kb_entries``, deletes
every knowledge space with what it holds (its files, versions, trash and
uploads, by cascade; its bytes in object storage lose their reference and
the blob sweep collects them; only a knowledge space withdraws, so no
withdrawn entry is left), drops the knowledge bases' indexes, puts back the
counters and checks of 166 (the ``ended`` check validated, a scan of
``drive_entries`` under its lock) and the organization library's kind check
of migration 140 (the thread and file rows deleted do not come back). A
build rolled back without the downgrade leaves the knowledge bases' rows in
place, which only that guard keeps it from opening or sweeping.
"""

from alembic import op

revision = "167"
down_revision = "166"
branch_labels = None
depends_on = None

_KIND = "drive_spaces_kind_check"
_SHAPE = "drive_spaces_shape"
_ENDED = "drive_entries_ended"
_KB_ORG = "uq_drive_spaces_kb_org"
_KB_TEAM = "uq_drive_spaces_kb_team"
_KB_TEAM_FOLDER = "uq_drive_spaces_kb_team_folder"
_LIBRARY_KIND = "org_library_items_kind"

#: Migration 163's shapes, which the downgrade puts back.
_SHAPES_163 = """
    (kind = 'personal' AND user_id IS NOT NULL
        AND org_id IS NULL AND team_id IS NULL AND folder = 'personal')
    OR (kind = 'org' AND user_id IS NULL
        AND org_id IS NOT NULL AND team_id IS NULL AND folder = 'org')
    OR (kind = 'team' AND user_id IS NULL
        AND org_id IS NOT NULL AND team_id IS NOT NULL
        AND folder LIKE 'team-_%')
"""

#: Migration 140's library kinds, which the downgrade puts back.
_LIBRARY_KINDS_140 = """
    (kind = 'thread' AND thread_id IS NOT NULL AND artifact_id IS NULL
        AND skill_name IS NULL)
    OR (kind = 'file' AND artifact_id IS NOT NULL AND thread_id IS NULL
        AND skill_name IS NULL)
    OR (kind = 'skill' AND thread_id IS NULL AND artifact_id IS NULL
        AND skill_name IS NOT NULL AND content_hash IS NOT NULL
        AND archive_bytes IS NOT NULL
        AND (archive_key IS NULL) <> (archive_blob IS NULL))
"""


def _counters(counted) -> list[str]:
    """Migration 150's counters (``drive_versions_counted``,
    ``drive_entries_counted``), a version counting as a live reference while
    ``counted(alias)`` holds of its entry and as a gone one otherwise (in the
    trash, a tombstone, or removed: a version deleted with its entry)."""
    return [
        f"""
    CREATE OR REPLACE FUNCTION drive_versions_counted() RETURNS trigger
    LANGUAGE plpgsql AS $$
    BEGIN
        -- A version whose entry is not there was removed with its entry,
        -- which only a purge of a deleted one does.
        IF TG_OP IN ('UPDATE', 'DELETE') THEN
            UPDATE drive_contents c
               SET live_refs = c.live_refs - d.live, gone_refs = c.gone_refs - d.gone
              FROM (SELECT o.space_id, o.sha256,
                           count(*) FILTER (WHERE e.entry_id IS NOT NULL AND {counted("e")}) AS live,
                           count(*) FILTER (WHERE e.entry_id IS NULL OR NOT {counted("e")}) AS gone
                      FROM old_rows o LEFT JOIN drive_entries e ON e.entry_id = o.entry_id
                     GROUP BY o.space_id, o.sha256) d
             WHERE c.space_id = d.space_id AND c.sha256 = d.sha256;
            UPDATE drive_spaces s SET binary_versions = s.binary_versions - d.n
              FROM (SELECT space_id, count(*) AS n FROM old_rows WHERE NOT is_text
                     GROUP BY space_id) d
             WHERE s.space_id = d.space_id;
        END IF;
        IF TG_OP IN ('UPDATE', 'INSERT') THEN
            UPDATE drive_contents c
               SET live_refs = c.live_refs + d.live, gone_refs = c.gone_refs + d.gone
              FROM (SELECT n.space_id, n.sha256,
                           count(*) FILTER (WHERE {counted("e")}) AS live,
                           count(*) FILTER (WHERE NOT {counted("e")}) AS gone
                      FROM new_rows n JOIN drive_entries e ON e.entry_id = n.entry_id
                     GROUP BY n.space_id, n.sha256) d
             WHERE c.space_id = d.space_id AND c.sha256 = d.sha256;
            UPDATE drive_spaces s SET binary_versions = s.binary_versions + d.n
              FROM (SELECT space_id, count(*) AS n FROM new_rows WHERE NOT is_text
                     GROUP BY space_id) d
             WHERE s.space_id = d.space_id;
        END IF;
        RETURN NULL;
    END $$
    """,
        f"""
    CREATE OR REPLACE FUNCTION drive_entries_counted() RETURNS trigger
    LANGUAGE plpgsql AS $$
    BEGIN
        IF TG_OP = 'UPDATE' THEN
            -- A change between counted and not (a delete, a restore)
            -- moves its versions between the counts.
            UPDATE drive_contents c
               SET live_refs = c.live_refs + d.moved, gone_refs = c.gone_refs - d.moved
              FROM (SELECT v.space_id, v.sha256,
                           sum(CASE WHEN {counted("n")} THEN 1 ELSE -1 END) AS moved
                      FROM old_rows o JOIN new_rows n ON n.entry_id = o.entry_id
                      JOIN drive_versions v ON v.entry_id = n.entry_id
                     WHERE {counted("o")} <> {counted("n")}
                     GROUP BY v.space_id, v.sha256) d
             WHERE c.space_id = d.space_id AND c.sha256 = d.sha256;
        ELSIF TG_OP = 'INSERT' THEN
            UPDATE drive_spaces s SET entry_count = s.entry_count + d.n
              FROM (SELECT space_id, count(*) AS n FROM new_rows GROUP BY space_id) d
             WHERE s.space_id = d.space_id;
        ELSE
            UPDATE drive_spaces s SET entry_count = s.entry_count - d.n
              FROM (SELECT space_id, count(*) AS n FROM old_rows GROUP BY space_id) d
             WHERE s.space_id = d.space_id;
        END IF;
        RETURN NULL;
    END $$
    """,
    ]


def _live_or_withdrawn(alias: str) -> str:
    """This migration's rule: a knowledge base entry's withdrawn files are
    its history, counted as live."""
    return f"({alias}.deleted_at IS NULL OR {alias}.ended = 'withdrawn')"


def _live_150(alias: str) -> str:
    return f"({alias}.deleted_at IS NULL)"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(f"""
        ALTER TABLE drive_spaces
            DROP CONSTRAINT IF EXISTS {_KIND},
            ADD CONSTRAINT {_KIND}
                CHECK (kind IN ('personal', 'team', 'org', 'kb_org', 'kb_team')),
            DROP CONSTRAINT IF EXISTS {_SHAPE},
            ADD CONSTRAINT {_SHAPE} CHECK (
                {_SHAPES_163}
                OR (kind = 'kb_org' AND user_id IS NULL
                    AND org_id IS NOT NULL AND team_id IS NULL AND folder = 'kb-org')
                OR (kind = 'kb_team' AND user_id IS NULL
                    AND org_id IS NOT NULL AND team_id IS NOT NULL
                    AND folder LIKE 'kb-team-_%')
            )
    """)
    op.execute(
        f"CREATE UNIQUE INDEX IF NOT EXISTS {_KB_ORG} "
        "ON drive_spaces (org_id) WHERE kind = 'kb_org'"
    )
    op.execute(
        f"CREATE UNIQUE INDEX IF NOT EXISTS {_KB_TEAM} "
        "ON drive_spaces (org_id, team_id) WHERE kind = 'kb_team'"
    )
    op.execute(
        f"CREATE UNIQUE INDEX IF NOT EXISTS {_KB_TEAM_FOLDER} "
        "ON drive_spaces (org_id, folder) WHERE kind = 'kb_team'"
    )
    op.execute(f"""
        ALTER TABLE drive_entries
            DROP CONSTRAINT IF EXISTS {_ENDED},
            ADD CONSTRAINT {_ENDED} CHECK (CASE ended
                WHEN 'trash' THEN deleted_at IS NOT NULL AND trash_id IS NOT NULL
                WHEN 'tombstone' THEN deleted_at IS NOT NULL AND trash_id IS NULL
                WHEN 'withdrawn' THEN deleted_at IS NOT NULL AND trash_id IS NULL
                ELSE ended IS NULL AND deleted_at IS NULL AND trash_id IS NULL END) NOT VALID
    """)
    # No row is withdrawn yet, so every count stands as the new rule reads it.
    for statement in _counters(_live_or_withdrawn):
        op.execute(statement)
    op.execute("""
        CREATE TABLE IF NOT EXISTS kb_entries (
            root_entry_id UUID PRIMARY KEY,
            space_id UUID NOT NULL REFERENCES drive_spaces(space_id) ON DELETE CASCADE,
            first_publisher_id VARCHAR(255) NOT NULL,
            first_published_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            last_seq INT NOT NULL DEFAULT 1 CHECK (last_seq >= 1),
            last_published_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            unpublished_at TIMESTAMPTZ,
            unpublished_by VARCHAR(255),
            takedown_owed_at TIMESTAMPTZ,
            takedown_reason VARCHAR(32),
            takedown_by VARCHAR(255),
            takedown_tried_at TIMESTAMPTZ,
            CONSTRAINT kb_entries_unpublished CHECK (
                (unpublished_at IS NULL) = (unpublished_by IS NULL)
            ),
            CONSTRAINT kb_entries_takedown CHECK (
                (takedown_owed_at IS NULL) = (takedown_reason IS NULL)
                AND (takedown_owed_at IS NULL) = (takedown_by IS NULL)
                AND (takedown_owed_at IS NOT NULL OR takedown_tried_at IS NULL)
            )
        )
    """)
    # The entries owed a takedown, in the order the sweep's backstop tries them.
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_kb_entries_takedown_owed"
        " ON kb_entries ((COALESCE(takedown_tried_at, takedown_owed_at)))"
        " WHERE takedown_owed_at IS NOT NULL"
    )
    # A knowledge base's live entries, newest publish first.
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_kb_entries_live"
        " ON kb_entries (space_id, last_published_at DESC, root_entry_id DESC)"
        " WHERE unpublished_at IS NULL"
    )
    op.execute("""
        CREATE TABLE IF NOT EXISTS kb_publications (
            publication_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            root_entry_id UUID NOT NULL
                REFERENCES kb_entries(root_entry_id) ON DELETE CASCADE,
            seq INT NOT NULL CHECK (seq >= 1),
            title TEXT NOT NULL CHECK (length(title) BETWEEN 1 AND 200),
            summary TEXT NOT NULL DEFAULT '' CHECK (length(summary) <= 1000),
            publisher_id VARCHAR(255) NOT NULL,
            note TEXT CHECK (note IS NULL OR length(note) <= 500),
            source_kind VARCHAR(8) NOT NULL CHECK (source_kind IN ('drive', 'thread')),
            source_space_id UUID,
            source_entry_id UUID,
            source_path TEXT,
            source_thread_id UUID,
            source_thread_ids UUID[] NOT NULL DEFAULT '{}',
            source_workspace_ids UUID[] NOT NULL DEFAULT '{}',
            produced JSONB NOT NULL DEFAULT '{}'::jsonb,
            published_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CONSTRAINT kb_publications_root_seq UNIQUE (root_entry_id, seq),
            CONSTRAINT kb_publications_source CHECK (
                (source_kind = 'drive' AND source_space_id IS NOT NULL
                    AND source_entry_id IS NOT NULL AND source_thread_id IS NULL)
                OR (source_kind = 'thread' AND source_thread_id IS NOT NULL
                    AND source_thread_id = ANY(source_thread_ids)
                    AND source_space_id IS NULL AND source_entry_id IS NULL)
            )
        )
    """)
    # The entries a Drive entry was published as.
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_kb_publications_source"
        " ON kb_publications (source_entry_id) WHERE source_entry_id IS NOT NULL"
    )
    # The entries a thread's turns were published in, its own or a fork's,
    # for taking them down when the thread stops being shareable.
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_kb_publications_threads"
        " ON kb_publications USING GIN (source_thread_ids)"
    )
    # The entries a workspace's threads were published in, for taking them
    # down when its work may no longer leave it.
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_kb_publications_workspaces"
        " ON kb_publications USING GIN (source_workspace_ids)"
    )
    op.execute("DELETE FROM org_library_items WHERE kind <> 'skill'")
    op.execute(f"""
        ALTER TABLE org_library_items
            DROP CONSTRAINT IF EXISTS {_LIBRARY_KIND},
            ADD CONSTRAINT {_LIBRARY_KIND} CHECK (
                kind = 'skill' AND thread_id IS NULL AND artifact_id IS NULL
                AND skill_name IS NOT NULL AND content_hash IS NOT NULL
                AND archive_bytes IS NOT NULL
                AND (archive_key IS NULL) <> (archive_blob IS NULL)
            )
    """)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(f"""
        ALTER TABLE org_library_items
            DROP CONSTRAINT IF EXISTS {_LIBRARY_KIND},
            ADD CONSTRAINT {_LIBRARY_KIND} CHECK ({_LIBRARY_KINDS_140})
    """)
    op.execute("DROP TABLE IF EXISTS kb_publications")
    op.execute("DROP TABLE IF EXISTS kb_entries")
    # The cascade takes everything that hangs off each space (the docstring
    # lists it), withdrawn entries included, so no row is left that the
    # counters below would read differently.
    op.execute("DELETE FROM drive_spaces WHERE kind IN ('kb_org', 'kb_team')")
    for statement in _counters(_live_150):
        op.execute(statement)
    op.execute(f"""
        ALTER TABLE drive_entries
            DROP CONSTRAINT IF EXISTS {_ENDED},
            ADD CONSTRAINT {_ENDED} CHECK (CASE ended
                WHEN 'trash' THEN deleted_at IS NOT NULL AND trash_id IS NOT NULL
                WHEN 'tombstone' THEN deleted_at IS NOT NULL AND trash_id IS NULL
                ELSE ended IS NULL AND deleted_at IS NULL AND trash_id IS NULL END)
    """)
    op.execute(f"DROP INDEX IF EXISTS {_KB_TEAM_FOLDER}")
    op.execute(f"DROP INDEX IF EXISTS {_KB_TEAM}")
    op.execute(f"DROP INDEX IF EXISTS {_KB_ORG}")
    op.execute(f"""
        ALTER TABLE drive_spaces
            DROP CONSTRAINT IF EXISTS {_SHAPE},
            ADD CONSTRAINT {_SHAPE} CHECK ({_SHAPES_163}),
            DROP CONSTRAINT IF EXISTS {_KIND},
            ADD CONSTRAINT {_KIND} CHECK (kind IN ('personal', 'team', 'org'))
    """)
