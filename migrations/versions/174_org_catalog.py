"""Migration 174: the organization catalog.

An item is one skill of an organization, by name. Each publish writes a
version that never changes afterwards; the item points at most at one live
version and one draft. A version records when it first went live: one that
never has (a draft, discarded or passed over) is its maintainers' alone. Who
receives the live version is the item's audience (the whole organization
and/or a set of teams), which a deployer sets; its maintainers publish
versions and choose which one is live.

The organization library's skill items move in: one item per name in an
organization (the most recently updated row wins where two publishers used
one name), its snapshot as version 1, live since the row was last updated,
for the whole organization, its publisher as maintainer. Their archive
objects are reused by key, never copied or deleted. ``org_library_items``
and ``user_skills.org_library_item_id`` stay for a later release to drop.
The library's skill rows refuse every write from before the move reads them,
because a server still on the previous build deletes a library archive once
no library row holds its key, which would take a moved version's archive
with it.

New tables, so nothing the previous build reads changes. Rollback: roll the
code back first, then ``alembic downgrade 173`` drops the library's write
guard and the five tables; the library's rows were only read, so they are as
they were. Every catalog change
since the upgrade is lost, and archives published since stay under
``org-catalog/`` in object storage with no row naming them.
"""

import logging

from alembic import op
from sqlalchemy import text

revision = "174"
down_revision = "173"
branch_labels = None
depends_on = None

logger = logging.getLogger("alembic.runtime.migration")

MOVED_NOTE = "Moved from the organization library"
GUARD = "org_library_skills_read_only"


def upgrade() -> None:
    op.execute("""
        CREATE TABLE IF NOT EXISTS org_catalog_items (
            item_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            org_id TEXT NOT NULL,
            kind TEXT NOT NULL CHECK (kind = 'skill'),
            name VARCHAR(64) NOT NULL,
            audience_org BOOLEAN NOT NULL DEFAULT false,
            audience_team_ids TEXT[] NOT NULL DEFAULT '{}',
            audience_team_names JSONB NOT NULL DEFAULT '{}',
            live_version INT,
            draft_version INT,
            last_version INT NOT NULL DEFAULT 0,
            created_by VARCHAR(255) NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CONSTRAINT uq_org_catalog_items_name UNIQUE (org_id, kind, name)
        )
    """)
    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_org_catalog_items_live
        ON org_catalog_items (org_id) WHERE live_version IS NOT NULL
    """)
    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_org_catalog_items_teams
        ON org_catalog_items USING GIN (audience_team_ids)
    """)
    op.execute("""
        CREATE TABLE IF NOT EXISTS org_catalog_versions (
            item_id UUID NOT NULL REFERENCES org_catalog_items(item_id) ON DELETE CASCADE,
            version INT NOT NULL,
            note VARCHAR(500) NOT NULL CHECK (length(btrim(note)) > 0),
            publisher_id VARCHAR(255) NOT NULL,
            description TEXT NOT NULL DEFAULT '',
            content_hash VARCHAR(71) NOT NULL,
            archive_key TEXT,
            archive_blob BYTEA,
            archive_bytes BIGINT NOT NULL,
            file_count INT NOT NULL DEFAULT 0,
            source_kind TEXT NOT NULL CHECK (source_kind IN ('skill', 'upload', 'library')),
            source_workspace_id UUID,
            published_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            went_live_at TIMESTAMPTZ,
            PRIMARY KEY (item_id, version),
            CONSTRAINT org_catalog_versions_archive
                CHECK ((archive_key IS NULL) <> (archive_blob IS NULL))
        )
    """)
    op.execute("""
        CREATE TABLE IF NOT EXISTS org_catalog_maintainers (
            item_id UUID NOT NULL REFERENCES org_catalog_items(item_id) ON DELETE CASCADE,
            user_id VARCHAR(255) NOT NULL,
            added_by VARCHAR(255) NOT NULL,
            added_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (item_id, user_id)
        )
    """)
    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_org_catalog_maintainers_user
        ON org_catalog_maintainers (user_id)
    """)
    op.execute("""
        CREATE TABLE IF NOT EXISTS org_catalog_requests (
            request_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            item_id UUID NOT NULL REFERENCES org_catalog_items(item_id) ON DELETE CASCADE,
            org BOOLEAN NOT NULL,
            team_ids TEXT[] NOT NULL DEFAULT '{}',
            team_names JSONB NOT NULL DEFAULT '{}',
            note VARCHAR(500) NOT NULL DEFAULT '',
            requested_by VARCHAR(255) NOT NULL,
            requested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            settled_at TIMESTAMPTZ,
            settled_by VARCHAR(255)
        )
    """)
    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_org_catalog_requests_open
        ON org_catalog_requests (item_id) WHERE settled_at IS NULL
    """)
    op.execute("""
        CREATE TABLE IF NOT EXISTS org_catalog_events (
            event_id BIGSERIAL PRIMARY KEY,
            item_id UUID NOT NULL REFERENCES org_catalog_items(item_id) ON DELETE CASCADE,
            org_id TEXT NOT NULL,
            action TEXT NOT NULL,
            actor_id VARCHAR(255) NOT NULL,
            version INT,
            detail JSONB NOT NULL DEFAULT '{}',
            at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """)
    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_org_catalog_events_item
        ON org_catalog_events (item_id, event_id DESC)
    """)
    # The guard goes up first: creating the trigger locks the library against
    # writes until this commits, so a server on the previous build cannot
    # delete or replace a row (and its archive) between the move's read and
    # the guard.
    _guard_library()
    _move_library()


def _guard_library() -> None:
    """Refuse every write to a library skill row. Only skill rows: a thread
    or file row is deleted by its thread's or share link's cascade."""
    op.execute(f"""
        CREATE OR REPLACE FUNCTION {GUARD}() RETURNS trigger
        LANGUAGE plpgsql AS $$
        DECLARE
            skill boolean := false;
        BEGIN
            IF TG_OP <> 'INSERT' THEN
                skill := OLD.kind = 'skill';
            END IF;
            IF TG_OP <> 'DELETE' THEN
                skill := skill OR NEW.kind = 'skill';
            END IF;
            IF skill THEN
                RAISE EXCEPTION 'Library skills are read-only: migration 174 moved them to the organization catalog.'
                    USING ERRCODE = 'read_only_sql_transaction';
            END IF;
            IF TG_OP = 'DELETE' THEN
                RETURN OLD;
            END IF;
            RETURN NEW;
        END
        $$
    """)
    op.execute(f"DROP TRIGGER IF EXISTS {GUARD} ON org_library_items")
    op.execute(f"""
        CREATE TRIGGER {GUARD}
        BEFORE INSERT OR UPDATE OR DELETE ON org_library_items
        FOR EACH ROW EXECUTE FUNCTION {GUARD}()
    """)


def _move_library() -> None:
    """Each library skill becomes an item with its snapshot as version 1.
    ``ON CONFLICT DO NOTHING`` leaves alone a name the catalog already
    holds, should the tables exist with rows before this runs (the
    ``CREATE TABLE IF NOT EXISTS`` above keeps them)."""
    conn = op.get_bind()
    total = conn.execute(
        text("SELECT count(*) FROM org_library_items WHERE kind = 'skill'")
    ).scalar()
    op.execute("""
        CREATE TEMP TABLE _catalog_move ON COMMIT DROP AS
        SELECT DISTINCT ON (org_id, skill_name)
               org_id, skill_name, summary, publisher_id, content_hash,
               archive_key, archive_blob, archive_bytes, updated_at
          FROM org_library_items
         WHERE kind = 'skill'
         ORDER BY org_id, skill_name, updated_at DESC, item_id DESC
    """)
    moved = conn.execute(text("""
        WITH items AS (
            INSERT INTO org_catalog_items AS i
                (org_id, kind, name, audience_org, live_version, last_version,
                 created_by, created_at, updated_at)
            SELECT org_id, 'skill', skill_name, true, 1, 1, publisher_id,
                   updated_at, updated_at
              FROM _catalog_move
            ON CONFLICT (org_id, kind, name) DO NOTHING
            RETURNING i.item_id, i.org_id, i.name
        ), versions AS (
            INSERT INTO org_catalog_versions
                (item_id, version, note, publisher_id, description, content_hash,
                 archive_key, archive_blob, archive_bytes, file_count, source_kind,
                 published_at, went_live_at)
            SELECT items.item_id, 1, :note, m.publisher_id, m.summary,
                   m.content_hash, m.archive_key, m.archive_blob, m.archive_bytes,
                   0, 'library', m.updated_at, m.updated_at
              FROM items
              JOIN _catalog_move m ON m.org_id = items.org_id AND m.skill_name = items.name
            RETURNING item_id
        ), maintainers AS (
            INSERT INTO org_catalog_maintainers (item_id, user_id, added_by, added_at)
            SELECT items.item_id, m.publisher_id, m.publisher_id, m.updated_at
              FROM items
              JOIN _catalog_move m ON m.org_id = items.org_id AND m.skill_name = items.name
            RETURNING item_id
        ), events AS (
            INSERT INTO org_catalog_events (item_id, org_id, action, actor_id, version, at)
            SELECT items.item_id, items.org_id, 'moved', m.publisher_id, 1, m.updated_at
              FROM items
              JOIN _catalog_move m ON m.org_id = items.org_id AND m.skill_name = items.name
            RETURNING item_id
        )
        SELECT (SELECT count(*) FROM items), (SELECT count(*) FROM versions),
               (SELECT count(*) FROM maintainers), (SELECT count(*) FROM events)
    """), {"note": MOVED_NOTE}).fetchone()
    distinct = conn.execute(text("SELECT count(*) FROM _catalog_move")).scalar()
    logger.info(
        "174: moved %s library skills into the catalog as %s items; "
        "%s rows left behind where another publisher's skill of that name was newer",
        total,
        moved[0],
        total - distinct,
    )


def downgrade() -> None:
    op.execute(f"DROP TRIGGER IF EXISTS {GUARD} ON org_library_items")
    op.execute(f"DROP FUNCTION IF EXISTS {GUARD}()")
    op.execute("DROP TABLE IF EXISTS org_catalog_events")
    op.execute("DROP TABLE IF EXISTS org_catalog_requests")
    op.execute("DROP TABLE IF EXISTS org_catalog_maintainers")
    op.execute("DROP TABLE IF EXISTS org_catalog_versions")
    op.execute("DROP TABLE IF EXISTS org_catalog_items")
