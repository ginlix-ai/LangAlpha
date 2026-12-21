"""Migration 190: bots that live in a shared workspace.

A workspace bot is a ``bots`` row of reach ``workspace`` whose ``user_id``
is a shared workspace's holder and whose ``workspace_id`` is that
workspace: it runs there, on the workspace's computer, in its folder, with
its memory, for the people the workspace reaches. Its handle is unique
within the workspace through ``uq_bots_user_handle``, since a workspace has
one holder. The columns beside it:

- ``bots.created_by``: the person who made a workspace bot (a user id, no
  foreign key), who may edit it while they still reach its workspace
  (``services/bots/``). NULL for every person's bot.
- ``bots.llm_model`` and ``bots.reasoning_effort``: what a workspace bot's
  editors set it to run on, which each conversation copies when it is made
  (``database/shared_bots.py``). A workspace bot has no conversation before
  it is called or opened, so the bot itself holds them. NULL for a person's
  bot, whose one conversation holds its own.
- ``conversation_threads.bot_member_id`` and
  ``conversation_threads.bot_chat_id``: whose a workspace bot's conversation
  is, both kinds marked ``bot_role = 'conversation'``. A private chat holds
  the person (a user id) in the first, started by them and kept private; a
  chat conversation holds the group chat whose calls run in it in the
  second. A person's bot's one conversation has neither.
  ``uq_threads_bot_conversation`` (migration 172) held one conversation per
  bot, so it is replaced by three partial unique indexes:
  ``uq_threads_bot_calls`` holds a person's bot's one (and serves its read,
  as the old index did), ``uq_threads_bot_member_chat`` one private chat per
  bot and person, and ``uq_threads_bot_chat`` one conversation per bot and
  group chat, which make each get-or-create safe under a race
  (``database/shared_bots.py``). A query names each by spelling its
  predicate (``_sql.conversation_of``, ``_sql.member_chat_of``,
  ``_sql.chat_conversation_of``). No foreign keys: an account that goes
  leaves its conversation readable by nobody new, a chat's delete takes its
  conversations with it itself (``services/thread_delete.py``), and deleting
  the bot clears its role and its bot as every bot delete does. A cleared
  thread keeps these two, so a conversation nobody may read never gets a
  starter, and the chat's delete still finds it, through
  ``idx_threads_bot_chat``, which has every thread with a ``bot_chat_id``.
- ``shared_workspaces.bot_makers``: who may make bots in the workspace,
  ``members`` (anyone it reaches, the default) or ``managers``, set by its
  managers or an organization admin (``ck_shared_workspaces_bot_makers``).
- ``shared_workspaces.bot_outside_calls``: whether the workspace's bots
  answer calls from other workspaces' group chats, off by default, set by
  whoever sets ``bot_makers``.

Locking: the new columns are nullable or have a constant default, so adding
them rewrites no row, and the check is added NOT VALID, which skips the scan
under the ALTER's lock; ``lock_timeout`` bounds the wait for each lock. Each
ALTER commits before the next, through an empty autocommit block as the one
189 ends with. Held on, the first's lock on ``bots`` would deadlock with a
group chat's post, on this build or the previous one: it writes its chat's
row in ``conversation_threads``, which the second ALTER then waits for, and
locks its bot after, which waits for the first. The downgrade's drops commit
one at a time for the same reason. The validation and the indexes then run
outside the transaction, CONCURRENTLY for the indexes, as 172's did, with no lock timeout and a statement timeout
so a stuck build fails the deploy rather than hangs it. The old index is
dropped only once the new ones stand, so a person's bot's conversation is
held unique throughout. Every statement may run again.

Rollback: roll the code back first, then ``alembic downgrade 189``
promptly: until it runs, the previous build reads a bot's conversation by
``bot_role`` alone, so it reads each of a workspace bot's conversations as
another of one bot. The downgrade clears the marks of every one of those: a
private chat stays as a private thread of its person in the workspace, and a
chat conversation as a thread of the workspace, or as one nobody reads where
it was another workspace's chat's. It then rebuilds
``uq_threads_bot_conversation`` and drops the new indexes and the columns.
The marks go before the old index comes back, which they would break. A
workspace bot left behind reads there as its holder's bot, which no one
signs in as, and goes with its workspace.
"""

from alembic import op

revision = "190"
down_revision = "189"
branch_labels = None
depends_on = None

#: Who may make bots in a shared workspace; the app's model holds them too.
BOT_MAKERS = ("members", "managers")
_MAKERS_CHECK = "ck_shared_workspaces_bot_makers"
_OLD = "uq_threads_bot_conversation"
_CALLS = "uq_threads_bot_calls"
_MEMBER_CHAT = "uq_threads_bot_member_chat"
_CHAT = "uq_threads_bot_chat"
_OF_CHAT = "idx_threads_bot_chat"
#: ``_sql.bot_conversation`` in the app, which a query must spell as this for
#: an index to serve it.
_CONVERSATION = "bot_role = 'conversation'"
#: How long a validation or a build may wait out the transactions before it,
#: as 172 allows.
_BUILD_TIMEOUT = "15min"


def _next_alter() -> None:
    """Commit what ran, releasing its locks, and bound the next one's wait
    (see the locking note); the block runs nothing."""
    with op.get_context().autocommit_block():
        pass
    op.execute("SET LOCAL lock_timeout = '5s'")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE bots
            ADD COLUMN IF NOT EXISTS created_by TEXT,
            ADD COLUMN IF NOT EXISTS llm_model TEXT,
            ADD COLUMN IF NOT EXISTS reasoning_effort TEXT
    """)
    _next_alter()
    op.execute("""
        ALTER TABLE conversation_threads
            ADD COLUMN IF NOT EXISTS bot_member_id VARCHAR(255),
            ADD COLUMN IF NOT EXISTS bot_chat_id UUID
    """)
    _next_alter()
    makers = ", ".join(f"'{m}'" for m in BOT_MAKERS)
    op.execute(f"""
        ALTER TABLE shared_workspaces
            ADD COLUMN IF NOT EXISTS bot_makers TEXT NOT NULL DEFAULT 'members',
            ADD COLUMN IF NOT EXISTS bot_outside_calls BOOLEAN NOT NULL DEFAULT false,
            DROP CONSTRAINT IF EXISTS {_MAKERS_CHECK},
            ADD CONSTRAINT {_MAKERS_CHECK} CHECK (bot_makers IN ({makers})) NOT VALID
    """)
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = 0")
        op.execute(f"SET statement_timeout = '{_BUILD_TIMEOUT}'")
        try:
            op.execute(f"ALTER TABLE shared_workspaces VALIDATE CONSTRAINT {_MAKERS_CHECK}")
            # Drop before create: IF NOT EXISTS matches on the name alone, and
            # would adopt the INVALID index a failed CONCURRENTLY build leaves.
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_CALLS}")
            op.execute(f"""
                CREATE UNIQUE INDEX CONCURRENTLY {_CALLS}
                ON conversation_threads (bot_id)
                WHERE {_CONVERSATION} AND bot_member_id IS NULL AND bot_chat_id IS NULL
            """)
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_MEMBER_CHAT}")
            op.execute(f"""
                CREATE UNIQUE INDEX CONCURRENTLY {_MEMBER_CHAT}
                ON conversation_threads (bot_id, bot_member_id)
                WHERE {_CONVERSATION} AND bot_member_id IS NOT NULL
            """)
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_CHAT}")
            op.execute(f"""
                CREATE UNIQUE INDEX CONCURRENTLY {_CHAT}
                ON conversation_threads (bot_id, bot_chat_id)
                WHERE {_CONVERSATION} AND bot_chat_id IS NOT NULL
            """)
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_OF_CHAT}")
            op.execute(f"""
                CREATE INDEX CONCURRENTLY {_OF_CHAT}
                ON conversation_threads (bot_chat_id) WHERE bot_chat_id IS NOT NULL
            """)
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_OLD}")
        finally:
            op.execute("RESET statement_timeout")
            op.execute("RESET lock_timeout")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    # Each spelled with ``_CONVERSATION``, so its partial index finds the rows
    # rather than a scan of every thread. A run that failed after the columns
    # went has cleared them already.
    for mark in ("bot_member_id", "bot_chat_id"):
        op.execute(f"""
            DO $$
            BEGIN
                IF EXISTS (SELECT 1 FROM pg_attribute
                            WHERE attrelid = 'conversation_threads'::regclass
                              AND attname = '{mark}' AND NOT attisdropped) THEN
                    UPDATE conversation_threads SET bot_id = NULL, bot_role = NULL
                     WHERE {_CONVERSATION} AND {mark} IS NOT NULL AND bot_id IS NOT NULL;
                END IF;
            END
            $$
        """)
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = 0")
        op.execute(f"SET statement_timeout = '{_BUILD_TIMEOUT}'")
        try:
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_OLD}")
            op.execute(f"""
                CREATE UNIQUE INDEX CONCURRENTLY {_OLD}
                ON conversation_threads (bot_id) WHERE {_CONVERSATION}
            """)
            for index in (_OF_CHAT, _CHAT, _MEMBER_CHAT, _CALLS):
                op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {index}")
        finally:
            op.execute("RESET statement_timeout")
            op.execute("RESET lock_timeout")
    op.execute("SET LOCAL lock_timeout = '5s'")
    # Dropping a column drops its check.
    op.execute("ALTER TABLE shared_workspaces DROP COLUMN IF EXISTS bot_outside_calls")
    op.execute("ALTER TABLE shared_workspaces DROP COLUMN IF EXISTS bot_makers")
    _next_alter()
    for column in ("bot_chat_id", "bot_member_id"):
        op.execute(f"ALTER TABLE conversation_threads DROP COLUMN IF EXISTS {column}")
    _next_alter()
    for column in ("reasoning_effort", "llm_model", "created_by"):
        op.execute(f"ALTER TABLE bots DROP COLUMN IF EXISTS {column}")
