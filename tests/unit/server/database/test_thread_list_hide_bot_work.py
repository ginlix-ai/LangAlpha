"""``hide_bot_work_of`` leaves the work a user's bots handed off out of a
workspace's thread list, in the total and the page alike, so paging holds."""

from __future__ import annotations

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, patch

import pytest

MARK = "IS NOT TRUE"
WORK = "bot_role = 'work' AND"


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


def _run(name):
    from src.server.database.conversation import threads_read, viewer_threads

    return {
        "workspace": lambda **kw: threads_read.get_workspace_threads("ws-1", **kw),
        "member": lambda **kw: viewer_threads.workspace_threads_for_member(
            "ws-1", "lee", **kw
        ),
    }[name]


def _sqls(cursor) -> list[str]:
    return [call.args[0] for call in cursor.execute.await_args_list]


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["workspace", "member"])
async def test_the_predicate_is_in_the_count_and_the_page(statements, name):
    await _run(name)(hide_bot_work_of="u-1")
    count, page = _sqls(statements)
    for sql in (count, page):
        assert WORK in sql and "FROM bots b" in sql and "u-1" not in sql


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["workspace", "member"])
async def test_without_it_the_list_is_unchanged(statements, name):
    await _run(name)()
    assert all("FROM bots" not in sql for sql in _sqls(statements))


@pytest.mark.asyncio
async def test_the_user_id_is_bound_in_order_with_the_other_params(statements):
    await _run("workspace")(hide_bot_work_of="u-1", platform_prefix="web")
    calls = statements.execute.await_args_list
    assert calls[0].args[1] == ("ws-1", "u-1", "web%")
    assert calls[1].args[1] == ("ws-1", "u-1", "web%", 20, 0)


@pytest.mark.asyncio
async def test_the_member_list_binds_the_user_by_name(statements):
    await _run("member")(hide_bot_work_of="u-1")
    for call in statements.execute.await_args_list:
        assert call.args[1]["hide_work_of"] == "u-1"


def test_a_thread_with_no_role_passes_the_predicate():
    from src.server.database.conversation import _sql

    sql = _sql.not_bot_work_of("%s", "x")
    assert sql.endswith(MARK) and not sql.startswith("NOT")


@pytest.mark.asyncio
@pytest.mark.parametrize("shared", [False, True])
@pytest.mark.parametrize(
    "query, workspace, expected",
    [
        ("workspace_id=ws-1", True, None),
        ("workspace_id=ws-1&bot_work=false", True, "test-user-123"),
        ("bot_work=false", False, None),
    ],
)
@pytest.mark.asyncio
async def test_the_route_passes_the_user_only_for_bot_work_false_in_a_workspace(
    threads_client, shared, query, workspace, expected
):
    from types import SimpleNamespace

    own, member, user_list = (AsyncMock(return_value=([], 0)) for _ in range(3))
    access = SimpleNamespace(is_shared=shared, team_ids=())
    with (
        patch("src.server.app.threads.crud.get_workspace_threads", own),
        patch("src.server.app.threads.crud.workspace_threads_for_member", member),
        patch("src.server.app.threads.crud.get_threads_for_user", user_list),
        patch("src.server.app.threads.crud.reach_of", AsyncMock(return_value=None)),
        patch("src.server.database.workspace.get_workspace", AsyncMock(return_value={})),
        patch("src.server.app.threads.crud.workspace_access", AsyncMock(return_value=access)),
    ):
        resp = await threads_client.get(f"/api/v1/threads?{query}")
    assert resp.status_code == 200
    if not workspace:
        assert "hide_bot_work_of" not in user_list.await_args.kwargs
        return
    ran = member if shared else own
    assert ran.await_args.kwargs["hide_bot_work_of"] == expected
