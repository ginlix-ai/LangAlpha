"""Migration 179: group chats, members' bots in them, and their posts.

``conversation_threads.group_chat`` marks a shared workspace's group chat:
a thread where its members write to each other and call their own bots,
and the workspace's agent never runs. It is set when the thread is made and
never changes. ``ck_threads_group_chat`` holds that a group chat is shared
with its workspace (``workspace_shared_at``) and is no bot's thread.
``idx_threads_group_chats`` serves a workspace's group chats, newest first;
partial, as most threads are none.

``shared_workspaces.member_bots`` is a workspace's managers' switch for
members bringing their bots: while it is false no seat on it counts, and
its rows stay, so turning it back on brings every bot back.

``bot_seats`` holds where a bot sits: on a whole shared workspace
(``thread_id`` null), which is every group chat there, or in some of its
group chats, one row each, never both (``database/bot_seats.py``).
``uq_bot_seats`` holds one row per bot and place, the null thread included
(``NULLS NOT DISTINCT``, PostgreSQL 15+, as 025 requires). Whether a seat
counts is read on every request (``services/bots/seats.py``). Deleting the
bot, the workspace's row or the thread deletes its seats; a workspace's soft
delete deletes them in the same transaction (``bots.retire_for_workspace``).

``thread_posts`` holds a group chat's messages, none of which is a turn: a
member's, which may call a bot (``to_bot_id``), and a bot's, written as its
owner (``user_id``, no foreign key, as a thread's ``created_by`` has none)
under the bot's name and handle as of posting, so a deleted bot's posts
still say who wrote them. A bot's post names the call it answers
(``answers_post_id``; no foreign key, the call may go first). ``post_seq``
is drawn from the runs' own sequence (023), so a member's read cursor on a
group chat (``shared_thread_reads.last_seen_run_seq``) moves along its posts
as along a thread's runs. ``number`` counts a chat's posts from 1, comments
included, given under the chat's lock: the short name a bot calls one by. ``request_key`` finds a retried write's first post
(``uq_thread_posts_request``). A post may be a comment under a top-level one
(``parent_post_id``, one level), quote a post of its own place
(``quote_post_id``: the words ``quote_text`` holds, or the whole post), and
a top-level one may open a spot: a file of the chat (``file_id``) and a
place in it (``anchor``). What a check cannot read in another row the
writer holds under the chat's lock (``database/thread_posts.py``).

``thread_post_files`` holds a post's files in order (``ordinal``), each its
store object or, with no object storage, its bytes, exactly one; a bot's
keeps the path it had on the bot's computer (``source_path``), and
``workspace_path`` is where the server put it in the workspace's folder,
null while owed (``place_after``, ``place_attempts``). ``thread_id`` is its
post's chat, written with the file, so ``idx_thread_post_files_unplaced``
serves a chat's owed files and the placer reads only those of running
workspaces. ``file_id``'s foreign
key from ``thread_posts`` is deferred, so a post's insert names a file of
its own written after it. ``bot_file_copies`` records the files copied onto
a bot's computer for a call, so a later call finds them there.

``bot_chat_messages`` numbers the messages of a bot's own chat from 1, as
``number`` does a group chat's: that chat's messages lie in query rows,
steers and tool calls, so the number has a row of its own, with the words a
quote shows and where the app finds the message (``turn_index``,
``request_key``). ``source_key`` finds the number a message already has. A
message an edit or a regenerate took out of the chat, or one a stopped turn
gave back unread, is ``gone``: its number is never given again, and a quote
of it finds nothing.

Every foreign key has its index, and ``idx_thread_posts_seq`` serves a
chat's newest post and the comments past a reader's cursor.

Locking: the new tables come first, their foreign keys taking a lock on
``conversation_threads``, ``workspaces`` and ``bots`` that blocks writes but
not reads; the two ALTERs of tables in use come last, ``conversation_threads``
at the very end, so its exclusive lock waits on no other table before the
commit. Each wait is bounded by ``lock_timeout``. The columns have constant
defaults, which Postgres adds without rewriting a row, and the check is
added NOT VALID; the validation and the partial index then run outside the
transaction, as 172 does. Every statement may run again, so a run that
failed after the transaction committed is retried as it is.

Rollback: roll the code back first, then ``alembic downgrade 178``, which
drops the five tables, the trigger's function, the switch and the column:
the group chats stay as threads with no turns.
"""

from alembic import op

revision = "179"
down_revision = "178"
branch_labels = None
depends_on = None

#: The longest post, and the most of one a quote keeps, which the app's model
#: holds too (``models/thread_post.py``).
POST_MAX = 20000
QUOTE_MAX = 4000
#: The most files one post carries, which the app's model holds too.
FILES_MAX = 10
#: The most a spot's anchor holds, as text; the app's model holds it too.
ANCHOR_MAX_BYTES = 65536
_GROUP_CHAT_CHECK = "ck_threads_group_chat"
_GROUP_CHATS = "idx_threads_group_chats"
#: How long the validation or the index build may wait out the transactions
#: before it, as 172 allows.
_BUILD_TIMEOUT = "15min"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        CREATE TABLE IF NOT EXISTS bot_seats (
            bot_id UUID NOT NULL REFERENCES bots(bot_id) ON DELETE CASCADE,
            workspace_id UUID NOT NULL
                REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
            thread_id UUID
                REFERENCES conversation_threads(conversation_thread_id) ON DELETE CASCADE,
            added_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT uq_bot_seats UNIQUE NULLS NOT DISTINCT (bot_id, workspace_id, thread_id)
        )
    """)
    op.execute(
        "CREATE INDEX IF NOT EXISTS idx_bot_seats_workspace ON bot_seats (workspace_id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS idx_bot_seats_thread ON bot_seats (thread_id)"
        " WHERE thread_id IS NOT NULL"
    )
    op.execute(f"""
        CREATE TABLE IF NOT EXISTS thread_posts (
            post_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            thread_id UUID NOT NULL
                REFERENCES conversation_threads(conversation_thread_id) ON DELETE CASCADE,
            author_kind VARCHAR(10) NOT NULL CHECK (author_kind IN ('member', 'bot')),
            user_id VARCHAR(255) NOT NULL,
            bot_id UUID REFERENCES bots(bot_id) ON DELETE SET NULL,
            bot_name VARCHAR(255),
            bot_handle VARCHAR(64),
            to_bot_id UUID REFERENCES bots(bot_id) ON DELETE SET NULL,
            answers_post_id UUID,
            post_seq BIGINT NOT NULL DEFAULT nextval('conversation_responses_run_seq_seq'),
            number INTEGER NOT NULL CHECK (number > 0),
            text TEXT NOT NULL CHECK (char_length(text) BETWEEN 0 AND {POST_MAX}),
            request_key VARCHAR(255),
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            parent_post_id UUID REFERENCES thread_posts(post_id) ON DELETE CASCADE,
            quote_post_id UUID REFERENCES thread_posts(post_id) ON DELETE SET NULL,
            quote_text TEXT CHECK (char_length(quote_text) BETWEEN 1 AND {QUOTE_MAX}),
            file_id UUID,
            anchor JSONB CHECK (octet_length(anchor::text) <= {ANCHOR_MAX_BYTES}),
            CONSTRAINT uq_thread_posts_number UNIQUE (thread_id, number),
            CONSTRAINT ck_thread_posts_author CHECK (
                CASE author_kind
                    WHEN 'bot' THEN bot_name IS NOT NULL AND bot_handle IS NOT NULL
                    ELSE bot_id IS NULL AND bot_name IS NULL AND bot_handle IS NULL
                END
            ),
            CONSTRAINT ck_thread_posts_spot CHECK (anchor IS NULL OR parent_post_id IS NULL)
        )
    """)
    op.execute(f"""
        CREATE TABLE IF NOT EXISTS thread_post_files (
            file_id UUID PRIMARY KEY,
            post_id UUID NOT NULL REFERENCES thread_posts(post_id) ON DELETE CASCADE,
            thread_id UUID NOT NULL,
            user_id VARCHAR(255) NOT NULL,
            ordinal SMALLINT NOT NULL CHECK (ordinal BETWEEN 0 AND {FILES_MAX - 1}),
            name TEXT NOT NULL,
            mime_type TEXT NOT NULL,
            size BIGINT NOT NULL CHECK (size >= 0),
            object_key TEXT,
            content BYTEA,
            source_path TEXT,
            workspace_path TEXT,
            place_after TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            place_attempts INTEGER NOT NULL DEFAULT 0,
            CONSTRAINT uq_thread_post_files_ordinal UNIQUE (post_id, ordinal),
            CONSTRAINT ck_thread_post_files_bytes CHECK ((object_key IS NULL) <> (content IS NULL))
        )
    """)
    # Each table names the other: the spot's key follows both. Dropped first,
    # so a run that stopped after this transaction committed runs again.
    op.execute("""
        ALTER TABLE thread_posts
            DROP CONSTRAINT IF EXISTS fk_thread_posts_file,
            ADD CONSTRAINT fk_thread_posts_file
            FOREIGN KEY (file_id) REFERENCES thread_post_files(file_id)
            ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED
    """)
    op.execute("""
        CREATE TABLE IF NOT EXISTS bot_file_copies (
            bot_id UUID NOT NULL REFERENCES bots(bot_id) ON DELETE CASCADE,
            file_id UUID NOT NULL REFERENCES thread_post_files(file_id) ON DELETE CASCADE,
            workspace_id UUID NOT NULL,
            path TEXT NOT NULL,
            PRIMARY KEY (bot_id, file_id)
        )
    """)
    op.execute("""
        CREATE TABLE IF NOT EXISTS bot_chat_messages (
            thread_id UUID NOT NULL
                REFERENCES conversation_threads(conversation_thread_id) ON DELETE CASCADE,
            number INTEGER NOT NULL CHECK (number > 0),
            kind VARCHAR(10) NOT NULL CHECK (kind IN ('opener', 'ahead', 'steer', 'post')),
            source_key VARCHAR(255) NOT NULL,
            text TEXT NOT NULL,
            turn_index INTEGER,
            request_key VARCHAR(255),
            gone BOOLEAN NOT NULL DEFAULT false,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (thread_id, number)
        )
    """)
    op.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_bot_chat_messages_source"
        " ON bot_chat_messages (thread_id, source_key) WHERE NOT gone"
    )
    for index in (
        "idx_thread_posts_thread ON thread_posts (thread_id, created_at, post_id)",
        "idx_thread_posts_top ON thread_posts (thread_id, created_at, post_id)"
        " WHERE parent_post_id IS NULL",
        "idx_thread_posts_comments ON thread_posts (parent_post_id, created_at, post_id)"
        " WHERE parent_post_id IS NOT NULL",
        "idx_thread_posts_seq ON thread_posts (thread_id, post_seq)",
        "idx_thread_posts_quote ON thread_posts (quote_post_id) WHERE quote_post_id IS NOT NULL",
        "idx_thread_posts_file ON thread_posts (file_id) WHERE file_id IS NOT NULL",
        "idx_thread_posts_bot ON thread_posts (bot_id) WHERE bot_id IS NOT NULL",
        "idx_thread_posts_to_bot ON thread_posts (to_bot_id, thread_id)"
        " WHERE to_bot_id IS NOT NULL",
        "idx_thread_posts_answers ON thread_posts (answers_post_id)"
        " WHERE answers_post_id IS NOT NULL",
        "idx_thread_post_files_held ON thread_post_files (user_id) WHERE content IS NOT NULL",
        "idx_thread_post_files_unplaced ON thread_post_files (thread_id, place_after)"
        " WHERE workspace_path IS NULL",
        "idx_bot_file_copies_file ON bot_file_copies (file_id)",
    ):
        op.execute(f"CREATE INDEX IF NOT EXISTS {index}")
    op.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_thread_posts_request"
        " ON thread_posts (thread_id, user_id, author_kind, request_key) WHERE request_key IS NOT NULL"
    )
    # The tables in use last, the busiest at the end, so the lock each ALTER
    # takes is held only until the commit, never across a wait above.
    op.execute(
        "ALTER TABLE shared_workspaces "
        "ADD COLUMN IF NOT EXISTS member_bots BOOLEAN NOT NULL DEFAULT TRUE"
    )
    op.execute(f"""
        ALTER TABLE conversation_threads
            ADD COLUMN IF NOT EXISTS group_chat BOOLEAN NOT NULL DEFAULT FALSE,
            DROP CONSTRAINT IF EXISTS {_GROUP_CHAT_CHECK},
            ADD CONSTRAINT {_GROUP_CHAT_CHECK} CHECK (
                NOT group_chat OR (workspace_shared_at IS NOT NULL AND bot_id IS NULL)
            ) NOT VALID
    """)
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = 0")
        op.execute(f"SET statement_timeout = '{_BUILD_TIMEOUT}'")
        try:
            op.execute(
                f"ALTER TABLE conversation_threads VALIDATE CONSTRAINT {_GROUP_CHAT_CHECK}"
            )
            # Drop before create: IF NOT EXISTS matches on the name alone, and
            # would adopt the INVALID index a failed CONCURRENTLY build leaves.
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_GROUP_CHATS}")
            op.execute(f"""
                CREATE INDEX CONCURRENTLY {_GROUP_CHATS}
                ON conversation_threads (workspace_id, updated_at DESC)
                WHERE group_chat
            """)
        finally:
            op.execute("RESET statement_timeout")
            op.execute("RESET lock_timeout")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    # One statement for the tables that name each other.
    op.execute(
        "DROP TABLE IF EXISTS bot_chat_messages, bot_file_copies, thread_post_files,"
        " thread_posts, bot_seats"
    )
    op.execute("ALTER TABLE shared_workspaces DROP COLUMN IF EXISTS member_bots")
    # Dropping the column drops its check and its index.
    op.execute("ALTER TABLE conversation_threads DROP COLUMN IF EXISTS group_chat")
