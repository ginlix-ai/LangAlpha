"""Migration 189: a member's post in a group chat calls several bots.

``thread_post_calls`` holds the bots a post calls, one row each, in the
order the post names them (``ordinal``, at most :data:`CALLS_MAX`, which the
app's model holds too). ``thread_id`` is the post's chat, written with the
row, so ``idx_thread_post_calls_bot`` serves "has this bot been called in
this chat" without reading the posts. The primary key serves a post's calls,
and the chat's open calls, which walk its newest posts and find their calls
by post. Deleting the post or the bot deletes its rows; a thread's delete
reaches them through its posts.

``run_id`` is the run that took the call: the turn its delivery opened, or
the live turn that read it. It is written with the job that delivers the
call (``thread_posts.took_call``) and outlives it, as a job is kept about a
week, so what became of a call reads the same however old it is. NULL while
the call waits, and for good for one no turn ever took. No foreign key: a
conversation deleted since leaves its calls in the chats they were made in.

``thread_posts.to_bot_id`` (179) stays for one release, written as the
first bot a post calls, because a server on the previous build reads it
during a blue/green cutover. That server writes it alone, so a trigger
mirrors it into ``thread_post_calls`` (``ordinal`` 0) on every insert that
sets it, and a post the previous build writes after this commits still has
its call row. The next release drops the trigger, then the column.

Locking: the table's foreign keys and the trigger lock ``thread_posts`` and
``bots`` against writes, not reads, bounded by ``lock_timeout``. The runner
applies every pending revision in one transaction, so this revision ends
with an empty autocommit block, which commits them: held on into 190, whose
``ALTER TABLE bots`` waits for every reader of ``bots``, they would meet the
previous build's post write, which locks its bot and then inserts into
``thread_posts``, in the other order. The downgrade starts with one for the
same reason, after 190's. The trigger goes up before the backfill, so no
post written meanwhile is missed. Every statement may run again.

Rollback: roll the code back first, then ``alembic downgrade 188``, which
drops the trigger, its function and the table. The previous build reads
``to_bot_id``, which still names each post's first bot; the others are
forgotten.
"""

from alembic import op

revision = "189"
down_revision = "188"
branch_labels = None
depends_on = None

#: The most bots one post calls, which the app's model holds too
#: (``models/thread_post.py``).
CALLS_MAX = 5
_MIRROR = "thread_post_calls_from_to_bot"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(f"""
        CREATE TABLE IF NOT EXISTS thread_post_calls (
            post_id UUID NOT NULL REFERENCES thread_posts(post_id) ON DELETE CASCADE,
            bot_id UUID NOT NULL REFERENCES bots(bot_id) ON DELETE CASCADE,
            thread_id UUID NOT NULL,
            ordinal SMALLINT NOT NULL CHECK (ordinal BETWEEN 0 AND {CALLS_MAX - 1}),
            run_id UUID,
            PRIMARY KEY (post_id, bot_id),
            CONSTRAINT uq_thread_post_calls_ordinal UNIQUE (post_id, ordinal)
        )
    """)
    op.execute(
        "CREATE INDEX IF NOT EXISTS idx_thread_post_calls_bot"
        " ON thread_post_calls (bot_id, thread_id)"
    )
    op.execute(f"""
        CREATE OR REPLACE FUNCTION {_MIRROR}() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO thread_post_calls (post_id, bot_id, thread_id, ordinal)
            VALUES (NEW.post_id, NEW.to_bot_id, NEW.thread_id, 0)
            ON CONFLICT DO NOTHING;
            RETURN NULL;
        END
        $$
    """)
    op.execute(f"DROP TRIGGER IF EXISTS {_MIRROR} ON thread_posts")
    op.execute(f"""
        CREATE TRIGGER {_MIRROR}
        AFTER INSERT ON thread_posts
        FOR EACH ROW WHEN (NEW.to_bot_id IS NOT NULL)
        EXECUTE FUNCTION {_MIRROR}()
    """)
    op.execute("""
        INSERT INTO thread_post_calls (post_id, bot_id, thread_id, ordinal)
        SELECT post_id, to_bot_id, thread_id, 0 FROM thread_posts
         WHERE to_bot_id IS NOT NULL
        ON CONFLICT DO NOTHING
    """)
    _commit()


def _commit() -> None:
    """Commit the run's transaction here, releasing what it holds (see the
    locking note); the block runs nothing."""
    with op.get_context().autocommit_block():
        pass


def downgrade() -> None:
    _commit()
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(f"DROP TRIGGER IF EXISTS {_MIRROR} ON thread_posts")
    op.execute(f"DROP FUNCTION IF EXISTS {_MIRROR}()")
    op.execute("DROP TABLE IF EXISTS thread_post_calls")
