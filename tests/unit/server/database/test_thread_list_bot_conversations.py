"""A bot's conversation is reached through its bot, so every thread list leaves
it out of its rows and its total; ``work_of_bot`` lists the threads a bot
handed work to."""

from __future__ import annotations

from contextlib import asynccontextmanager

import pytest

pytestmark = pytest.mark.asyncio

FILTER = "bot_role = 'conversation') IS NOT TRUE"


@pytest.fixture
def statements(mock_connection, mock_cursor, monkeypatch):
    from src.server.database.conversation import threads_read, viewer_threads

    @asynccontextmanager
    async def _get_db_connection(conn=None):
        yield conn if conn is not None else mock_connection

    for module in (threads_read, viewer_threads):
        monkeypatch.setattr(module.pool, "get_db_connection", _get_db_connection)
    mock_cursor.fetchone.return_value = {"total": 0}
    mock_cursor.fetchall.return_value = []
    return mock_cursor


def _sqls(cursor) -> list[str]:
    """The count statement, then the page statement."""
    sqls = [call.args[0] for call in cursor.execute.await_args_list]
    assert len(sqls) == 2 and "COUNT(*)" in sqls[0]
    return sqls


def _run(name):
    from src.server.database.conversation import threads_read, viewer_threads

    return {
        "workspace": lambda **kw: threads_read.get_workspace_threads("ws-1", **kw),
        "user": lambda **kw: threads_read.get_threads_for_user("u-1", **kw),
        "member": lambda **kw: viewer_threads.workspace_threads_for_member(
            "ws-1", "lee", **kw
        ),
        "shared": lambda **kw: viewer_threads.threads_with_shared(
            "u-1", ["ws-2"], **kw
        ),
    }[name]


@pytest.mark.parametrize("name", ["workspace", "user", "member", "shared"])
async def test_a_list_always_leaves_a_bots_conversation_out(statements, name):
    await _run(name)()
    count, page = _sqls(statements)
    assert FILTER in count and FILTER in page


@pytest.mark.parametrize("name", ["workspace", "user", "member", "shared"])
async def test_a_list_reads_each_threads_current_handle_after_the_page(statements, name):
    await _run(name)()
    count, page = _sqls(statements)
    assert "thread_handles" not in count
    # Joined outside the page's subquery, so it never widens the page.
    assert page.rindex("LEFT JOIN thread_handles h") > page.rindex("LIMIT")


async def test_work_of_bot_lists_the_threads_a_bot_handed_work_to(statements):
    await _run("user")(work_of_bot="bot-1", sort_by="created_at")
    count, page = _sqls(statements)
    assert "t.bot_id = %s" in count and FILTER in count
    assert "t.bot_id = %s" in page and "ORDER BY t.created_at DESC" in page
    assert statements.execute.await_args_list[0].args[1] == ("u-1", "bot-1")


async def test_the_filter_sits_beside_the_platform_prefix_without_binding_a_value(
    statements,
):
    await _run("workspace")(platform_prefix="market_view")
    count, _ = _sqls(statements)
    assert FILTER in count and "platform LIKE %s" in count
    # The prefix is the one bound value; the bot filter adds none.
    assert statements.execute.await_args_list[0].args[1] == ("ws-1", "market\\_view%")
