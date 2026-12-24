"""179's group chat column, switch, seats and posts, pinned.

What the app relies on of the two tables and the columns: a group chat is
shared with its workspace and no bot's, the check is validated and the
partial index built apart from the transaction, a post's seq is drawn from
the runs' sequence, a workspace lets
members' bots in until its managers say otherwise, a bot has one seat per
place (its whole workspace, the null thread, included), what a delete of a
bot, a thread or a workspace does to them, the post length the model
allows, and the index a retried post is found by. The tables themselves are proven against
Postgres in ``tests/integration/test_bot_seats_posts_db.py``.
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from src.server.models.thread_post import ANCHOR_MAX_BYTES, FILES_MAX, POST_MAX

_VERSIONS = Path(__file__).resolve().parents[3] / "migrations" / "versions"


def _flat(sql) -> str:
    return re.sub(r"\s+", " ", str(sql)).strip()


@pytest.fixture
def migration(monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "migration_179", _VERSIONS / "179_bot_seats_thread_posts.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    events: list[str] = []
    op = MagicMock()
    op.execute.side_effect = lambda sql: events.append(_flat(sql))
    monkeypatch.setattr(module, "op", op)
    return module, events


def test_it_follows_178(migration):
    module, _events = migration
    assert (module.revision, module.down_revision) == ("179", "178")


def test_a_group_chat_is_shared_with_its_workspace_and_no_bots(migration):
    module, events = migration
    module.upgrade()

    alter = next(e for e in events if e.startswith("ALTER TABLE conversation_threads ADD COLUMN"))
    assert "ADD COLUMN IF NOT EXISTS group_chat BOOLEAN NOT NULL DEFAULT FALSE" in alter
    assert (
        "ADD CONSTRAINT ck_threads_group_chat CHECK ( NOT group_chat OR"
        " (workspace_shared_at IS NOT NULL AND bot_id IS NULL) ) NOT VALID"
    ) in alter


def test_the_check_is_validated_and_the_index_built_outside_the_transaction(migration):
    module, events = migration
    module.upgrade()

    validate = events.index(
        "ALTER TABLE conversation_threads VALIDATE CONSTRAINT ck_threads_group_chat"
    )
    drop = events.index("DROP INDEX CONCURRENTLY IF EXISTS idx_threads_group_chats")
    build = next(i for i, e in enumerate(events) if e.startswith("CREATE INDEX CONCURRENTLY idx_threads_group_chats"))
    assert validate < drop < build
    assert events[build].endswith("(workspace_id, updated_at DESC) WHERE group_chat")


def test_a_posts_seq_is_drawn_from_the_runs_sequence(migration):
    module, events = migration
    module.upgrade()

    posts = next(e for e in events if "CREATE TABLE IF NOT EXISTS thread_posts" in e)
    assert "post_seq BIGINT NOT NULL DEFAULT nextval('conversation_responses_run_seq_seq')" in posts


def test_a_posts_number_counts_its_chat_from_one_comments_included(migration):
    module, events = migration
    module.upgrade()

    posts = next(e for e in events if "CREATE TABLE IF NOT EXISTS thread_posts" in e)
    assert "number INTEGER NOT NULL CHECK (number > 0)" in posts
    assert "CONSTRAINT uq_thread_posts_number UNIQUE (thread_id, number)" in posts


def test_members_bots_are_on_for_every_shared_workspace_until_turned_off(migration):
    module, events = migration
    module.upgrade()

    assert (
        "ALTER TABLE shared_workspaces"
        " ADD COLUMN IF NOT EXISTS member_bots BOOLEAN NOT NULL DEFAULT TRUE"
    ) in events


def test_a_seat_goes_with_its_bot_its_workspace_or_its_thread(migration):
    module, events = migration
    module.upgrade()

    seats = next(e for e in events if "CREATE TABLE IF NOT EXISTS bot_seats" in e)
    assert "bot_id UUID NOT NULL REFERENCES bots(bot_id) ON DELETE CASCADE" in seats
    assert "REFERENCES workspaces(workspace_id) ON DELETE CASCADE" in seats
    # Null for the whole workspace.
    assert (
        "thread_id UUID REFERENCES conversation_threads(conversation_thread_id) ON DELETE CASCADE,"
    ) in seats
    assert "PRIMARY KEY" not in seats


def test_one_seat_per_bot_and_place_the_whole_workspace_included(migration):
    """``place_bot`` inserts ``ON CONFLICT ON CONSTRAINT uq_bot_seats``: a
    plain unique constraint would let a second whole-workspace row in, since
    nulls are distinct by default."""
    module, events = migration
    module.upgrade()

    seats = next(e for e in events if "CREATE TABLE IF NOT EXISTS bot_seats" in e)
    assert (
        "CONSTRAINT uq_bot_seats UNIQUE NULLS NOT DISTINCT (bot_id, workspace_id, thread_id)"
    ) in seats
    assert (
        "CREATE INDEX IF NOT EXISTS idx_bot_seats_thread ON bot_seats (thread_id)"
        " WHERE thread_id IS NOT NULL"
    ) in events
    assert "CREATE INDEX IF NOT EXISTS idx_bot_seats_workspace ON bot_seats (workspace_id)" in events


def test_a_post_goes_with_its_thread_and_outlives_its_bots(migration):
    module, events = migration
    module.upgrade()

    posts = next(e for e in events if "CREATE TABLE IF NOT EXISTS thread_posts" in e)
    assert "REFERENCES conversation_threads(conversation_thread_id) ON DELETE CASCADE" in posts
    assert "bot_id UUID REFERENCES bots(bot_id) ON DELETE SET NULL" in posts
    assert "to_bot_id UUID REFERENCES bots(bot_id) ON DELETE SET NULL" in posts
    # No foreign key on the writer: a post stays after their account goes.
    assert "user_id VARCHAR(255) NOT NULL," in posts
    # Empty for a post of files alone; the writer holds "words or files".
    assert f"CHECK (char_length(text) BETWEEN 0 AND {POST_MAX})" in posts
    assert module.POST_MAX == POST_MAX


def test_a_posts_files_go_with_it_in_order_their_bytes_in_one_place(migration):
    module, events = migration
    module.upgrade()

    files = next(e for e in events if "CREATE TABLE IF NOT EXISTS thread_post_files" in e)
    assert "file_id UUID PRIMARY KEY," in files
    assert "post_id UUID NOT NULL REFERENCES thread_posts(post_id) ON DELETE CASCADE" in files
    # One row per place, which also serves the post's foreign key in order.
    assert "CONSTRAINT uq_thread_post_files_ordinal UNIQUE (post_id, ordinal)" in files
    assert f"CHECK (ordinal BETWEEN 0 AND {FILES_MAX - 1})" in files
    assert module.FILES_MAX == FILES_MAX
    # The store's object, or with no store the bytes: exactly one.
    assert "CHECK ((object_key IS NULL) <> (content IS NULL))" in files
    # After the posts it refers to.
    assert events.index(files) > next(
        i for i, e in enumerate(events) if "CREATE TABLE IF NOT EXISTS thread_posts" in e
    )


def _indexes(events: list[str]) -> list[str]:
    return [e.removeprefix("CREATE INDEX IF NOT EXISTS ") for e in events
            if e.startswith("CREATE INDEX IF NOT EXISTS ")]


def test_a_retry_is_found_by_its_writer_and_key_in_the_thread(migration):
    module, events = migration
    module.upgrade()

    assert (
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_thread_posts_request"
        " ON thread_posts (thread_id, user_id, author_kind, request_key) WHERE request_key IS NOT NULL"
    ) in events
    assert "idx_thread_posts_thread ON thread_posts (thread_id, created_at, post_id)" in _indexes(
        events
    )


def test_a_comment_goes_with_its_message_and_a_quote_keeps_its_words(migration):
    module, events = migration
    module.upgrade()

    posts = next(e for e in events if "CREATE TABLE IF NOT EXISTS thread_posts" in e)
    assert "parent_post_id UUID REFERENCES thread_posts(post_id) ON DELETE CASCADE" in posts
    assert "quote_post_id UUID REFERENCES thread_posts(post_id) ON DELETE SET NULL" in posts
    assert "quote_text TEXT CHECK (char_length(quote_text) BETWEEN 1 AND 4000)" in posts
    assert module.QUOTE_MAX == 4000


def test_each_place_and_foreign_key_has_its_index(migration):
    """The main list reads messages alone, a message its comments by time;
    the whole-chat seq index serves the newest post and the comments past a
    reader's cursor; a bot's answer is found by the call it answers."""
    module, events = migration
    module.upgrade()

    indexes = _indexes(events)
    for index in (
        "idx_thread_posts_top ON thread_posts (thread_id, created_at, post_id)"
        " WHERE parent_post_id IS NULL",
        "idx_thread_posts_comments ON thread_posts (parent_post_id, created_at, post_id)"
        " WHERE parent_post_id IS NOT NULL",
        "idx_thread_posts_seq ON thread_posts (thread_id, post_seq)",
        "idx_thread_posts_quote ON thread_posts (quote_post_id) WHERE quote_post_id IS NOT NULL",
        "idx_thread_posts_answers ON thread_posts (answers_post_id)"
        " WHERE answers_post_id IS NOT NULL",
        "idx_thread_post_files_held ON thread_post_files (user_id) WHERE content IS NOT NULL",
    ):
        assert index in indexes
    assert not any("comment_seq" in e or "idx_thread_posts_spot" in e for e in events)


def test_a_bots_post_names_the_call_it_answers_without_a_key(migration):
    module, events = migration
    module.upgrade()

    posts = next(e for e in events if "CREATE TABLE IF NOT EXISTS thread_posts" in e)
    assert "answers_post_id UUID," in posts


def test_a_bots_own_chat_numbers_each_message_once_from_one_and_goes_with_its_thread(migration):
    """``bot_chat_messages.number_messages`` finds a message's live number by
    its ``source_key`` and draws the next from the chat's highest; a row an
    edit or a regenerate took out stays as ``gone``, so its number is never
    given again while its key is free for a new live row."""
    module, events = migration
    module.upgrade()

    chat = next(e for e in events if "CREATE TABLE IF NOT EXISTS bot_chat_messages" in e)
    assert (
        "thread_id UUID NOT NULL REFERENCES conversation_threads(conversation_thread_id)"
        " ON DELETE CASCADE"
    ) in chat
    assert "number INTEGER NOT NULL CHECK (number > 0)" in chat
    assert "PRIMARY KEY (thread_id, number)" in chat
    assert "kind VARCHAR(10) NOT NULL CHECK (kind IN ('opener', 'ahead', 'steer', 'post'))" in chat
    assert "source_key VARCHAR(255) NOT NULL" in chat
    assert "text TEXT NOT NULL" in chat
    assert "turn_index INTEGER," in chat
    assert "request_key VARCHAR(255)," in chat
    assert "gone BOOLEAN NOT NULL DEFAULT false" in chat
    # The key is unique among live rows only: no table constraint holds it.
    assert "UNIQUE" not in chat
    assert "author" not in chat and "item_id" not in chat
    assert (
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_bot_chat_messages_source"
        " ON bot_chat_messages (thread_id, source_key) WHERE NOT gone"
    ) in events


def test_the_downgrade_drops_the_tables_the_switch_and_the_group_chat_column(migration):
    module, events = migration
    module.downgrade()

    assert events[1:] == [
        "DROP TABLE IF EXISTS bot_chat_messages, bot_file_copies, thread_post_files,"
        " thread_posts, bot_seats",
        "ALTER TABLE shared_workspaces DROP COLUMN IF EXISTS member_bots",
        "ALTER TABLE conversation_threads DROP COLUMN IF EXISTS group_chat",
    ]


def test_a_spot_is_a_file_and_an_anchor_on_a_top_level_post_and_each_is_found_by_an_index(migration):
    """The file a spot is on, checked at commit so a post names one of its
    own; its place (on a top-level post only, as large as the model allows);
    and the copies of carried files a bot's later call finds."""
    module, events = migration
    module.upgrade()

    posts = next(e for e in events if "CREATE TABLE IF NOT EXISTS thread_posts" in e)
    assert "file_id UUID," in posts
    assert f"anchor JSONB CHECK (octet_length(anchor::text) <= {ANCHOR_MAX_BYTES})" in posts
    assert "CONSTRAINT ck_thread_posts_spot CHECK (anchor IS NULL OR parent_post_id IS NULL)" in posts
    key = next(e for e in events if "fk_thread_posts_file" in e)
    assert key == (
        "ALTER TABLE thread_posts DROP CONSTRAINT IF EXISTS fk_thread_posts_file,"
        " ADD CONSTRAINT fk_thread_posts_file FOREIGN KEY (file_id)"
        " REFERENCES thread_post_files(file_id) ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED"
    )
    assert events.index(key) > next(
        i for i, e in enumerate(events) if "CREATE TABLE IF NOT EXISTS thread_post_files" in e
    )
    files = next(e for e in events if "CREATE TABLE IF NOT EXISTS thread_post_files" in e)
    assert "source_path TEXT," in files and "workspace_path TEXT," in files
    assert "created_at" not in files
    assert module.ANCHOR_MAX_BYTES == ANCHOR_MAX_BYTES
    indexes = _indexes(events)
    for index in (
        "idx_thread_posts_file ON thread_posts (file_id) WHERE file_id IS NOT NULL",
        "idx_bot_file_copies_file ON bot_file_copies (file_id)",
        "idx_thread_post_files_unplaced ON thread_post_files (thread_id, place_after)"
        " WHERE workspace_path IS NULL",
    ):
        assert index in indexes
    copies = next(e for e in events if "CREATE TABLE IF NOT EXISTS bot_file_copies" in e)
    assert "bot_id UUID NOT NULL REFERENCES bots(bot_id) ON DELETE CASCADE" in copies
    assert "file_id UUID NOT NULL REFERENCES thread_post_files(file_id) ON DELETE CASCADE" in copies
    assert "PRIMARY KEY (bot_id, file_id)" in copies
    assert "copied_at" not in copies


def test_a_file_carries_its_posts_chat(migration):
    """The placer reaches owed files from a running workspace's chats
    (``thread_post_files.claim_unplaced``), so each file knows its chat,
    written with it; no trigger stands between an insert and its row."""
    module, events = migration
    module.upgrade()

    files = next(e for e in events if "CREATE TABLE IF NOT EXISTS thread_post_files" in e)
    assert "thread_id UUID NOT NULL," in files
    assert not [e for e in events if "TRIGGER" in e or "FUNCTION" in e]


def test_every_statement_of_the_transaction_runs_again(migration):
    """The validation and the index build run after the transaction commits,
    and a failure there leaves the version at 178: the retry runs the whole
    transaction again over what it made."""
    module, events = migration
    module.upgrade()

    first = events[: events.index("SET lock_timeout = 0")]
    for e in first:
        if e.startswith(("CREATE TABLE", "CREATE INDEX", "CREATE UNIQUE INDEX")):
            assert " IF NOT EXISTS " in e, e
        elif e.startswith("CREATE"):
            assert e.startswith("CREATE OR REPLACE "), e
        if "ADD CONSTRAINT" in e:
            name = re.search(r"ADD CONSTRAINT (\w+)", e).group(1)
            assert f"DROP CONSTRAINT IF EXISTS {name}," in e, e
        if "ADD COLUMN" in e:
            assert "ADD COLUMN IF NOT EXISTS" in e, e


def test_the_tables_in_use_are_altered_last_the_threads_at_the_end(migration):
    """Each ALTER of a table in use takes its exclusive lock: last, it is held
    only until the commit, never across a wait on another table's lock."""
    module, events = migration
    module.upgrade()

    first = events[: events.index("SET lock_timeout = 0")]
    shared = next(i for i, e in enumerate(first) if e.startswith("ALTER TABLE shared_workspaces"))
    threads = next(
        i for i, e in enumerate(first) if e.startswith("ALTER TABLE conversation_threads")
    )
    assert threads == len(first) - 1
    assert shared == len(first) - 2
