"""A group chat is in its workspace's list of them and in no other: the one
SQL spelling (``_sql.group_chat``) every other list, search and destination
leaves it out with, and the list that reads it."""

from __future__ import annotations

import re

import pytest

from src.server.database.conversation import _sql, viewer_threads
from src.server.database.conversation.threads_read import list_computer_threads
from src.server.database.search.scope import Scope, listed_sql, reached_sql, said_in_sql

WS = "22222222-2222-4222-8222-222222222222"


def _flat(sql: str) -> str:
    return re.sub(r"\s+", " ", sql)


def test_the_predicate_is_the_columns_own_spelling_so_its_partial_index_serves_it():
    assert _sql.group_chat("t") == "t.group_chat"
    assert _sql.group_chat() == "t.group_chat"


def test_a_thread_list_leaves_out_group_chats_and_bot_conversations():
    listed = _sql.listed("x")
    assert "NOT x.group_chat" in listed and "IS NOT TRUE" in listed


def test_a_search_finds_no_thread_title_of_a_group_chat():
    assert "NOT t.group_chat" in listed_sql(Scope("u-1"))
    # A read with no thread has none to leave out.
    assert "group_chat" not in reached_sql({}, Scope("u-1"))


def test_a_search_reads_a_group_chat_only_for_its_posts_in_a_workspace_reached():
    asked = "OR (t.group_chat AND w.workspace_id = ANY(%(shared)s::uuid[]))"
    assert asked in said_in_sql({}, Scope("u-1", shared=[WS], posts=True))
    assert asked not in said_in_sql({}, Scope("u-1", shared=[WS]))
    assert asked not in said_in_sql({}, Scope("u-1", posts=True))


@pytest.mark.asyncio
@pytest.mark.parametrize("rows", [True, False])
async def test_a_computers_thread_index_leaves_out_group_chats(mock_db_connection, mock_cursor, rows):
    mock_cursor.fetchall.return_value = [{"digest": "d"}]
    await list_computer_threads("c-1", rows=rows)
    assert "NOT t.group_chat" in mock_cursor.execute.call_args.args[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("archived", [False, True])
async def test_a_workspaces_group_chats_are_its_threads_flagged_newest_activity_first(
    mock_db_connection, mock_cursor, archived
):
    mock_cursor.fetchone.return_value = {"total": 0}
    mock_cursor.fetchall.return_value = []

    await viewer_threads.group_chats_for_member(WS, "u-1", archived=archived, limit=5, offset=10)

    count, page = (_flat(c.args[0]) for c in mock_cursor.execute.call_args_list)
    params = mock_cursor.execute.call_args.args[1]
    for statement in (count, page):
        assert "t.workspace_id = %(ws)s AND t.group_chat" in statement
        assert ("t.archived_at IS NOT NULL" if archived else "t.archived_at IS NULL") in statement
    assert "ORDER BY t.updated_at DESC, t.conversation_thread_id DESC LIMIT %(limit)s" in page
    assert "FROM thread_posts p" in page
    assert (params["ws"], params["member"], params["limit"], params["offset"]) == (WS, "u-1", 5, 10)
