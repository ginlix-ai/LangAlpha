"""The workspace bots routes (``src/server/app/workspace_bots.py``): the
deployment's switch, the shape a bot comes back in, who may make and edit
one, a move's refusals, and its memory file, which is its workspace's."""

from __future__ import annotations

from contextlib import ExitStack, asynccontextmanager, contextmanager
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from tests.conftest import create_test_app
from tests.unit.server.services.bots.test_shared_rights import ORG, viewer

RIGHTS = "src.server.services.bots.shared_rights"
SHARED = "src.server.services.bots.shared"
BOT_ID = "22222222-2222-4222-8222-222222222222"
HOLDER = "shared-5f193e9b-ead2-45b8-8b78-d5b8c2668cc6"
WS = "55555555-5555-4555-8555-555555555555"
WS2 = "77777777-7777-4777-8777-777777777777"
THREAD = "44444444-4444-4444-8444-444444444444"
NOW = datetime.now(timezone.utc)
#: Whom ``create_test_app`` signs every request in as.
CALLER = "test-user-123"


def _row(**overrides):
    row = {
        "bot_id": BOT_ID,
        "user_id": HOLDER,
        "name": "Desk",
        "handle": "desk",
        "description": "Answer the desk.",
        "reach": "workspace",
        "workspace_id": WS,
        "settings": {},
        "keeps_description": False,
        "created_by": "user-2",
        "llm_model": "m-1",
        "reasoning_effort": "high",
        "thread_id": None,
        "conversation": None,
        "created_at": NOW,
        "updated_at": NOW,
    }
    row.update(overrides)
    return row


@pytest_asyncio.fixture
async def client():
    from src.server.app.workspace_bots import router

    app = create_test_app(router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


def _shared_row(**overrides):
    from src.server.database.shared_workspaces import SharedRow

    return replace(SharedRow(WS, HOLDER, ORG, everyone=True, created_by="user-0", share_out="members"), **overrides)


def _as(row=None, *, role=None, admin: bool = False):
    """Workspace bots on, the caller a member of ``ORG`` whom ``row`` (the
    one shared workspace) reaches with ``role``; a listed manager is active."""
    row = row if row is not None else _shared_row()
    from src.server.services.shared_workspaces import access

    return (
        patch("src.server.services.bots.shared_calls.deployment_on", return_value=True),
        patch(f"{RIGHTS}.membership.teams_door_open", return_value=True),
        patch(f"{RIGHTS}.org_member", AsyncMock(return_value=viewer(admin=admin, user_id=CALLER).member)),
        patch(f"{RIGHTS}.shared_db.get_shared_workspace", AsyncMock(return_value=row)),
        patch(f"{RIGHTS}.shared_db.get_member_role", AsyncMock(return_value=role)),
        patch(f"{RIGHTS}.shared_db.list_for_member", AsyncMock(return_value=[(row, role)])),
        patch.object(access, "has_active_manager", AsyncMock(return_value=True)),
        patch(f"{SHARED}.db.workspace_names", AsyncMock(side_effect=lambda ids: {w: "Research" for w in ids})),
    )


@contextmanager
def _on(*patches):
    with ExitStack() as stack:
        yield [stack.enter_context(p) for p in patches]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method, path, body",
    [
        ("get", "/api/v1/workspace-bots", None),
        ("post", "/api/v1/workspace-bots", {"workspace_id": WS, "name": "D", "handle": "dd", "description": "x"}),
        ("get", f"/api/v1/workspace-bots/{BOT_ID}", None),
        ("patch", f"/api/v1/workspace-bots/{BOT_ID}", {"name": "New"}),
        ("delete", f"/api/v1/workspace-bots/{BOT_ID}", None),
        ("post", f"/api/v1/workspace-bots/{BOT_ID}/reset", None),
        ("post", f"/api/v1/workspace-bots/{BOT_ID}/move", {"workspace_id": WS2}),
        ("post", f"/api/v1/workspace-bots/{BOT_ID}/chat", None),
        ("get", f"/api/v1/workspace-bots/{BOT_ID}/calls", None),
        ("get", f"/api/v1/workspace-bots/{BOT_ID}/memory", None),
        ("put", f"/api/v1/workspace-bots/{BOT_ID}/memory", {"content": "x", "workspace_id": WS, "modified_at": None}),
    ],
)
async def test_every_route_is_absent_while_the_deployment_has_it_off(client, method, path, body):
    member = AsyncMock()
    with (
        patch("src.server.services.bots.shared_calls.deployment_on", return_value=False),
        patch(f"{RIGHTS}.org_member", member),
    ):
        kwargs = {"json": body} if body is not None else {}
        resp = await client.request(method.upper(), path, **kwargs)
    assert resp.status_code == 404
    assert resp.json() == {"detail": "Not Found"}
    member.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_member_lists_the_workspaces_bots_with_its_name_and_model(client):
    mine = _row(bot_id="33333333-3333-4333-8333-333333333333", handle="mine", created_by=CALLER)
    with _on(*_as()), patch(f"{SHARED}.db.list_in", AsyncMock(return_value=[_row(), mine])):
        resp = await client.get("/api/v1/workspace-bots")
    assert resp.status_code == 200
    body = resp.json()
    theirs, made = body["bots"]
    assert theirs["workspace"] == {"workspace_id": WS, "name": "Research"}
    assert (theirs["reach"], theirs["llm_model"], theirs["reasoning_effort"]) == (
        "workspace", "m-1", "high"
    )
    # It has no conversation to name: one per chat, found by its calls.
    assert "calls_thread_id" not in theirs
    assert (theirs["thread_id"], theirs["conversation"]) == (None, None)
    # A member edits only the bot they made.
    assert (theirs["can_edit"], made["can_edit"]) == (False, True)
    assert body["may_make"] == {"workspace_ids": [WS]}


@pytest.mark.asyncio
async def test_a_row_held_by_another_holder_is_not_listed(client):
    with _on(*_as()), patch(f"{SHARED}.db.list_in", AsyncMock(return_value=[_row(user_id="shared-x")])):
        resp = await client.get("/api/v1/workspace-bots")
    assert resp.json()["bots"] == []


@pytest.mark.asyncio
async def test_a_manager_edits_every_bot_and_makes_where_only_managers_do(client):
    row = _shared_row(bot_makers="managers")
    with _on(*_as(row, role="manager")), patch(f"{SHARED}.db.list_in", AsyncMock(return_value=[_row()])):
        resp = await client.get("/api/v1/workspace-bots")
    body = resp.json()
    assert body["bots"][0]["can_edit"] is True
    assert body["may_make"] == {"workspace_ids": [WS]}


@pytest.mark.asyncio
async def test_where_only_managers_make_bots_a_member_may_make_none(client):
    row = _shared_row(bot_makers="managers")
    made = AsyncMock()
    with (
        _on(*_as(row)),
        patch(f"{SHARED}.db.list_in", AsyncMock(return_value=[])),
        patch(f"{SHARED}.bots_db.insert_bot", made),
    ):
        listed = await client.get("/api/v1/workspace-bots")
        resp = await client.post(
            "/api/v1/workspace-bots",
            json={"workspace_id": WS, "name": "Desk", "handle": "desk", "description": "Answer."},
        )
    assert listed.json()["may_make"] == {"workspace_ids": []}
    assert resp.status_code == 403
    assert resp.json()["detail"]["type"] == "bot_makers_managers"
    made.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_write_reads_the_callers_account_fresh(client):
    patches = _as()
    with (
        _on(*patches) as entered,
        patch(f"{SHARED}.create_bot", AsyncMock(return_value=_row(created_by=CALLER))),
    ):
        resp = await client.post(
            "/api/v1/workspace-bots",
            json={"workspace_id": WS, "name": "Desk", "handle": "desk", "description": "Answer."},
        )
    assert resp.status_code == 201
    assert resp.json()["can_edit"] is True
    assert entered[2].await_args.kwargs == {"recheck": True}


@pytest.mark.asyncio
async def test_a_workspace_bot_keeping_its_own_description_is_refused(client):
    with _on(*_as()):
        resp = await client.post(
            "/api/v1/workspace-bots",
            json={"workspace_id": WS, "name": "Desk", "handle": "desk",
                  "description": "x", "settings": {"keeps_description": True}},
        )
    assert resp.status_code == 422


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("raised", "status", "type"),
    [
        ("BotBusy", 409, "bot_busy"),
        ("HandleTaken", 409, "handle_taken"),
    ],
)
async def test_a_refused_move_answers_with_its_type(client, mock_db_connection, raised, status, type):
    from src.server.database import bots as bots_db
    from src.server.database import shared_bots

    error = shared_bots.BotBusy() if raised == "BotBusy" else bots_db.HandleTaken("desk")
    other = _shared_row(workspace_id=WS2, holder_id="shared-other")
    patches = list(_as(role="manager"))
    patches[3] = patch(
        f"{RIGHTS}.shared_db.get_shared_workspace",
        AsyncMock(side_effect=lambda w: _shared_row() if w == WS else other),
    )
    with (
        _on(*patches),
        patch(f"{SHARED}.db.get_workspace_bot", AsyncMock(return_value=_row())),
        patch(f"{SHARED}.db.move_bot", AsyncMock(side_effect=error)),
    ):
        resp = await client.post(f"/api/v1/workspace-bots/{BOT_ID}/move", json={"workspace_id": WS2})
    assert resp.status_code == status
    assert resp.json()["detail"]["type"] == type


@pytest.mark.asyncio
async def test_a_member_opens_their_private_chat(client):
    chat = {"thread_id": THREAD, "workspace_id": WS}
    with _on(*_as()), patch(f"{SHARED}.open_chat", AsyncMock(return_value=chat)) as opened:
        resp = await client.post(f"/api/v1/workspace-bots/{BOT_ID}/chat")
    assert (resp.status_code, resp.json()) == (200, chat)
    assert opened.await_args.args[1] == BOT_ID


@asynccontextmanager
async def _no_db(*_args, **_kwargs):
    conn = MagicMock()

    @asynccontextmanager
    async def transaction():
        yield

    conn.transaction = transaction
    yield conn


@pytest.mark.asyncio
async def test_the_memory_file_is_the_workspaces_index_under_its_holder(client):
    from harness.agent.backends import workspace_memory_namespace

    store = MagicMock()
    store.aget = AsyncMock(return_value=SimpleNamespace(value={"content": "old", "created_at": "t0"}))
    store.aput = AsyncMock()
    with (
        _on(*_as(role="manager")),
        patch(f"{SHARED}.db.get_workspace_bot", AsyncMock(return_value=_row())),
        patch(f"{SHARED}.db.hold_for_chat", AsyncMock(return_value={})),
        patch(f"{SHARED}.pool.get_db_connection", _no_db),
        patch("src.server.runtime.store", store),
    ):
        read = await client.get(f"/api/v1/workspace-bots/{BOT_ID}/memory")
        wrote = await client.put(
            f"/api/v1/workspace-bots/{BOT_ID}/memory", json={"content": "new", "workspace_id": WS, "modified_at": None}
        )
        big = await client.put(
            f"/api/v1/workspace-bots/{BOT_ID}/memory",
            json={"content": "x" * (256 * 1024 + 1), "workspace_id": WS, "modified_at": None},
        )
        unnamed = await client.put(f"/api/v1/workspace-bots/{BOT_ID}/memory", json={"content": "new"})
        stale = await client.put(
            f"/api/v1/workspace-bots/{BOT_ID}/memory", json={"content": "old draft", "workspace_id": WS2, "modified_at": None}
        )
        # The bot saved a line while the draft was open: nothing is replaced.
        store.aget.return_value = SimpleNamespace(value={"content": "old\nnew line", "modified_at": "t1"})
        late = await client.put(
            f"/api/v1/workspace-bots/{BOT_ID}/memory",
            json={"content": "draft", "workspace_id": WS, "modified_at": None},
        )
    assert late.status_code == 409 and late.json()["detail"]["type"] == "memory_changed"
    namespace = workspace_memory_namespace(HOLDER, WS)
    assert store.aget.await_args_list[0].args == (namespace, "memory.md")
    assert read.json() == {"content": "old", "modified_at": None, "workspace_id": WS}
    assert unnamed.status_code == 422
    assert stale.status_code == 409 and stale.json()["detail"]["type"] == "bot_moved"
    assert wrote.status_code == 200 and wrote.json()["content"] == "new"
    assert store.aput.await_args.args[:2] == (namespace, "memory.md")
    assert big.status_code == 413
    store.aput.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_member_who_did_not_make_it_reads_its_memory_but_writes_none(client):
    store = MagicMock()
    store.aget = AsyncMock(return_value=None)
    store.aput = AsyncMock()
    with (
        _on(*_as()),
        patch(f"{SHARED}.db.get_workspace_bot", AsyncMock(return_value=_row())),
        patch("src.server.runtime.store", store),
    ):
        read = await client.get(f"/api/v1/workspace-bots/{BOT_ID}/memory")
        wrote = await client.put(
            f"/api/v1/workspace-bots/{BOT_ID}/memory", json={"content": "new", "workspace_id": WS, "modified_at": None}
        )
    assert read.json() == {"content": "", "modified_at": None, "workspace_id": WS}
    assert wrote.status_code == 403
    assert wrote.json()["detail"]["type"] == "not_bot_editor"
    store.aput.assert_not_awaited()


def _call_row(**overrides) -> dict:
    return {
        "post_id": "p-1", "post_seq": 41, "number": 3, "created_at": NOW, "text": "hi @desk",
        "caller_id": "u-cy", "caller_name": "Cy", "parent_post_id": None, "files": [],
        "refused": False, "thread_id": "c-1", "title": "Orchid", "handle": "orchid-1",
        "workspace_id": WS2, "workspace_name": "Macro", "current_id": THREAD,
        "status": "answered", "conversation_id": THREAD,
        "answers": [{"post_id": "p-2", "number": 4, "created_at": NOW, "text": "Up.",
                     "files": [], "joined": False}],
        **overrides,
    }


@pytest.mark.asyncio
async def test_its_calls_come_back_a_page_at_a_time(client):
    page = AsyncMock(return_value=[_call_row(), _call_row(post_id="p-0", post_seq=40, workspace_id=WS)])
    with (
        _on(*_as()),
        patch(f"{SHARED}.db.get_workspace_bot", AsyncMock(return_value=_row())),
        patch(f"{SHARED}.calls_db.page", page),
    ):
        resp = await client.get(f"/api/v1/workspace-bots/{BOT_ID}/calls?limit=1&before=50")
    body = resp.json()
    assert (resp.status_code, body["next_cursor"]) == (200, "41")
    (call,) = body["calls"]
    assert call["chat"] == {
        "thread_id": "c-1", "title": "Orchid", "handle": "orchid-1",
        "workspace_id": WS2, "workspace_name": "Macro",
    }
    assert call["caller"] == {"user_id": "u-cy", "name": "Cy"}
    assert (call["outside"], call["status"], call["conversation_id"]) == (True, "answered", THREAD)
    assert [(a["post_id"], a["number"], a["text"]) for a in call["answers"]] == [("p-2", 4, "Up.")]
    # Only the workspaces the caller reaches are asked for, and one more to
    # know whether there is a next page.
    assert page.await_args.args == (BOT_ID, [WS])
    assert page.await_args.kwargs == {"before": 50, "limit": 2}


@pytest.mark.asyncio
@pytest.mark.parametrize("query", ["limit=0", "limit=101", "before=abc", "before=-1"])
async def test_a_page_of_calls_that_does_not_exist_is_refused(client, query):
    with (
        _on(*_as()),
        patch(f"{SHARED}.db.get_workspace_bot", AsyncMock(return_value=_row())),
        patch(f"{SHARED}.calls_db.page", AsyncMock(return_value=[])),
    ):
        resp = await client.get(f"/api/v1/workspace-bots/{BOT_ID}/calls?{query}")
    assert resp.status_code == 422
