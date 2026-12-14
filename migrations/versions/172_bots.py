"""Migration 172: bots, each with one conversation that keeps going.

``bots`` holds a person's bots: the name they chose, the ``handle`` they are
mentioned by (unique per person, matched in lower case), the description the
bot works from, its ``reach`` and ``settings``. ``workspace_id`` is the
workspace a bot of reach ``all`` hands work to by default, or the one a bot of
reach ``workspace`` lives in; deleting that row clears it.
``idx_bots_workspace`` serves that delete's foreign-key lookup and the app's
retiring of a workspace's bots (``database/bots.py``), which would otherwise
scan ``bots`` on every workspace delete; partial, as most bots name none.
``keeps_description`` says the server writes the description from the
conversation (notes) rather than the person; ``notes_messages`` is how many of
the person's messages the notes were last written from, NULL before any.
``ck_bots_description`` holds the one rule between them: a description may be
empty only while the bot keeps its own. ``settings`` holds only what the
person picks.

A bot's conversation is a ``conversation_threads`` row, marked by two
nullable columns: ``bot_id``, the bot it belongs to, and ``bot_role``,
``conversation`` for the bot's own conversation or ``work`` for a thread it
handed work to. ``ck_threads_bot_role`` holds the two values, and a role on
every thread that has a bot. ``uq_threads_bot_conversation`` holds one
conversation per bot, and serves the read of it; ``idx_threads_bot`` serves a
bot's handed-off threads newest first, and the foreign key's lookups on a
bot's delete. Every delete of a bot clears both columns on its threads first
(``database/bots.py``); the foreign key alone would leave the role. Only a
person's own delete cascades past that, and it deletes their workspaces and
so every thread their bots marked in the same statement.

Locking: the columns are nullable with no default, so adding them rewrites
no row, and the foreign key and the check are added NOT VALID, which skips
the scan under the ALTER's lock. The validations and the two partial
indexes then run outside the transaction (validation takes a lock that lets
writes through, and the indexes are built CONCURRENTLY, as 152 built its
own), with no lock timeout and a statement timeout so a stuck build fails
the deploy rather than hangs it.

Rollback: ``alembic downgrade 171`` drops the two columns with their key,
check and indexes, then the table. The previous build never reads them. The
bots are lost; the threads they marked stay as ordinary threads.
"""

from alembic import op

revision = "172"
down_revision = "171"
branch_labels = None
depends_on = None

_HANDLE = "uq_bots_user_handle"
_BY_WORKSPACE = "idx_bots_workspace"
_DESCRIPTION = "ck_bots_description"
_THREAD_BOT_FK = "fk_threads_bot"
_THREAD_BOT_ROLE = "ck_threads_bot_role"
_BY_BOT = "idx_threads_bot"
_ONE_CONVERSATION = "uq_threads_bot_conversation"
# ``_sql.bot_conversation`` in the app, which a query must spell as this for
# the index to serve it.
_CONVERSATION = "bot_role = 'conversation'"
# How long a CONCURRENTLY step or a validation may wait out the transactions
# open at its phases before the deploy fails rather than hangs.
_BUILD_TIMEOUT = "15min"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(f"""
        CREATE TABLE IF NOT EXISTS bots (
            bot_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            user_id VARCHAR(255) NOT NULL
                REFERENCES users(user_id) ON DELETE CASCADE,
            name VARCHAR(255) NOT NULL,
            handle VARCHAR(64) NOT NULL
                CHECK (handle ~ '^[a-z0-9][a-z0-9-]{{1,23}}$'),
            description TEXT NOT NULL,
            reach VARCHAR(20) NOT NULL
                CHECK (reach IN ('all', 'workspace')),
            workspace_id UUID
                REFERENCES workspaces(workspace_id) ON DELETE SET NULL,
            settings JSONB NOT NULL DEFAULT '{{}}'::jsonb
                CHECK (jsonb_typeof(settings) = 'object'),
            keeps_description BOOLEAN NOT NULL DEFAULT FALSE,
            notes_messages INT CHECK (notes_messages >= 0),
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT {_DESCRIPTION}
                CHECK (keeps_description OR btrim(description) <> '')
        )
    """)
    # Also serves every read of a person's bots, which filters on user_id.
    op.execute(
        f"CREATE UNIQUE INDEX IF NOT EXISTS {_HANDLE} ON bots (user_id, lower(handle))"
    )
    op.execute(
        f"CREATE INDEX IF NOT EXISTS {_BY_WORKSPACE} ON bots (workspace_id)"
        " WHERE workspace_id IS NOT NULL"
    )
    # A role is one of the two, and a thread with a bot has one. A role with
    # no bot passes, as the foreign key leaves it in a person's delete for
    # the moment before their threads go.
    op.execute(f"""
        ALTER TABLE conversation_threads
            ADD COLUMN IF NOT EXISTS bot_id UUID,
            ADD COLUMN IF NOT EXISTS bot_role VARCHAR(20),
            DROP CONSTRAINT IF EXISTS {_THREAD_BOT_FK},
            ADD CONSTRAINT {_THREAD_BOT_FK} FOREIGN KEY (bot_id)
                REFERENCES bots(bot_id) ON DELETE SET NULL NOT VALID,
            DROP CONSTRAINT IF EXISTS {_THREAD_BOT_ROLE},
            ADD CONSTRAINT {_THREAD_BOT_ROLE} CHECK (
                COALESCE(bot_role IN ('conversation', 'work'), bot_id IS NULL)
            ) NOT VALID
    """)
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = 0")
        op.execute(f"SET statement_timeout = '{_BUILD_TIMEOUT}'")
        try:
            for constraint in (_THREAD_BOT_FK, _THREAD_BOT_ROLE):
                op.execute(
                    f"ALTER TABLE conversation_threads VALIDATE CONSTRAINT {constraint}"
                )
            # Drop before create: IF NOT EXISTS matches on the name alone, and
            # would adopt the INVALID index a failed CONCURRENTLY build leaves.
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_BY_BOT}")
            op.execute(f"""
                CREATE INDEX CONCURRENTLY {_BY_BOT}
                ON conversation_threads (bot_id, created_at DESC, conversation_thread_id DESC)
                WHERE bot_id IS NOT NULL
            """)
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_ONE_CONVERSATION}")
            op.execute(f"""
                CREATE UNIQUE INDEX CONCURRENTLY {_ONE_CONVERSATION}
                ON conversation_threads (bot_id) WHERE {_CONVERSATION}
            """)
        finally:
            op.execute("RESET statement_timeout")
            op.execute("RESET lock_timeout")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    # Dropping a column drops its foreign key, its check and the indexes on it.
    op.execute("""
        ALTER TABLE conversation_threads
            DROP COLUMN IF EXISTS bot_role,
            DROP COLUMN IF EXISTS bot_id
    """)
    op.execute(f"DROP INDEX IF EXISTS {_BY_WORKSPACE}")
    op.execute("DROP TABLE IF EXISTS bots")
