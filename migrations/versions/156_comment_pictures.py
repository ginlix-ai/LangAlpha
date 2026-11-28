"""Migration 156: a Drive comment keeps the pictures of its boxes.

A box on a workspace file or a chart has its picture written into the
workspace's folder. A Drive file has no folder of its own, so the picture
the app cut for a box is held here, beside the comment, and the agent opens
it with Read through the Drive's file route. It goes with its comment, so a
deleted comment, record or purged Drive entry takes it by cascade and
nothing needs sweeping.

The server names each picture after its box (``box-<n>.png`` or
``box-<n>.jpg``, n from 1) and writes that name into the box's ``picture``;
the checks hold the name, the type it says and a size bound in the row.

Additive: a new table, empty until this build writes a row. Creating its
foreign key takes a short lock on ``artifact_comments``, bounded by the lock
timeout so a deploy fails rather than queues every comment write behind it.

Rollback: ``alembic downgrade 155`` drops the table and takes out of the
stored anchors what the previous build cannot answer for: a ``quote`` in a
box, and a ``box-<n>`` picture name, which only a Drive comment's box has.
Its response model refuses both, so a list holding such a comment would
fail. A box keeps its place in its anchor, which its picture is numbered by.
"""

from alembic import op

revision = "156"
down_revision = "155"
branch_labels = None
depends_on = None

_LOCK_TIMEOUT = "5s"
# One picture at most, as the create request bounds it.
_MAX_BYTES = 1024 * 1024


def upgrade() -> None:
    op.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
    op.execute(f"""
        CREATE TABLE IF NOT EXISTS artifact_comment_pictures (
            comment_id UUID NOT NULL
                REFERENCES artifact_comments(comment_id) ON DELETE CASCADE,
            name TEXT NOT NULL,
            content_type TEXT NOT NULL,
            content BYTEA NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (comment_id, name),
            CONSTRAINT artifact_comment_pictures_name
                CHECK (name ~ '^box-[1-9][0-9]?\\.(png|jpg)$'),
            CONSTRAINT artifact_comment_pictures_type
                CHECK (content_type IN ('image/png', 'image/jpeg')),
            CONSTRAINT artifact_comment_pictures_name_type
                CHECK ((content_type = 'image/png') = (right(name, 4) = '.png')),
            CONSTRAINT artifact_comment_pictures_size
                CHECK (octet_length(content) BETWEEN 1 AND {_MAX_BYTES})
        )
    """)


def downgrade() -> None:
    op.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
    op.execute(r"""
        UPDATE artifact_comments SET anchor = jsonb_set(anchor, '{boxes}', (
            SELECT jsonb_agg(CASE WHEN b->>'picture' ~ '^box-[0-9]+\.(png|jpg)$'
                                  THEN b - 'quote' - 'picture' ELSE b - 'quote' END
                             ORDER BY i)
              FROM jsonb_array_elements(anchor->'boxes') WITH ORDINALITY AS e(b, i)))
         WHERE anchor->>'kind' = 'region'
           AND jsonb_typeof(anchor->'boxes') = 'array'
           AND jsonb_array_length(anchor->'boxes') > 0
           AND jsonb_path_exists(anchor, '$.boxes[*] ? (exists(@.quote) || @.picture like_regex "^box-[0-9]+\\.(png|jpg)$")')
    """)
    op.execute("DROP TABLE IF EXISTS artifact_comment_pictures")
