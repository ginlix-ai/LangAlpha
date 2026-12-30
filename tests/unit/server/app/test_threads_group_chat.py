"""A group chat's thread routes: every way into a turn of the agent it has
not is refused (409 ``group_chat``), its list row reads its posts, and its
seen cursor follows them. See ``contracts/group_chat.py``."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest
from pydantic import ValidationError

from src.server.app.threads.crud import ThreadSeenRequest
from src.server.app.threads.items import LAST_POST_CHARS, thread_list_item
from tests.unit.server.access_stub import as_owner
from tests.unit.server.app.test_threads_authz import CALLER, _app_for, _post, _stub_downstream
from tests.unit.server.app.test_threads_stamp import _put, _stamp_app
from tests.unit.server.app.test_threads_subagents_allowed import _request, _row

CRUD = "src.server.app.threads.crud"
MESSAGING = "src.server.app.threads.messaging"
CHAT = {"user_id": "test-user-123", "workspace_id": "ws-1", "group_chat": True, "llm_model": None}


def _group_chat(**more):
    return AsyncMock(return_value={**CHAT, **more})


def _refused(resp) -> None:
    assert resp.status_code == 409
    assert resp.json()["detail"]["code"] == "group_chat"


# -- turns ---------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_message_to_a_group_chat_is_refused_before_the_send_touches_it():
    app = _app_for(CALLER)
    with (
        _stub_downstream(owner_id=CALLER),
        patch(f"{MESSAGING}.get_thread_auth_meta", _group_chat(user_id=CALLER)),
        patch(f"{MESSAGING}._settle_against_branch", new=AsyncMock()) as settle,
    ):
        resp = await _post(app, "/api/v1/threads/tid-chat/messages")
    _refused(resp)
    settle.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_message_to_a_colleagues_group_chat_is_refused_the_same_way():
    app = _app_for(CALLER)
    with (
        _stub_downstream(owner_id="shared-holder"),
        patch(f"{MESSAGING}.get_thread_auth_meta", _group_chat(user_id="shared-holder")),
        patch(f"{MESSAGING}.thread_access", new=AsyncMock()),
        patch(f"{MESSAGING}._settle_against_branch", new=AsyncMock()) as settle,
    ):
        _refused(await _post(app, "/api/v1/threads/tid-chat/messages"))
    settle.assert_not_awaited()


# -- PATCH, external id ------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("body", [{"subagents_allowed": False}, {"title": "x", "speed": "fast"}])
async def test_patching_the_agents_tuning_of_a_group_chat_is_refused(body):
    with (
        as_owner(CRUD),
        patch(f"{CRUD}.get_thread_auth_meta", _group_chat()),
        patch(f"{CRUD}.update_thread_fields", new=AsyncMock()) as update,
    ):
        resp = await _request("PATCH", "/api/v1/threads/t-1", body)
    _refused(resp)
    update.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_group_chat_can_still_be_renamed_pinned_and_archived():
    with (
        as_owner(CRUD),
        patch(f"{CRUD}.get_thread_auth_meta", _group_chat()),
        patch(f"{CRUD}.update_thread_fields", new=AsyncMock(return_value=_row(title="Desk"))) as update,
        patch(f"{CRUD}.publish_thread_title", new=AsyncMock()),
    ):
        resp = await _request("PATCH", "/api/v1/threads/t-1", {"title": "Desk"})
    assert resp.status_code == 200
    update.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_channel_identity_is_never_stamped_on_a_group_chat():
    with (
        as_owner(CRUD),
        patch(f"{CRUD}.get_thread_auth_meta", _group_chat()),
        patch(f"{CRUD}.update_thread_external_id", new=AsyncMock()) as stamp,
    ):
        resp = await _put(_stamp_app(), {"platform": "telegram", "external_id": "chat:42"})
    _refused(resp)
    stamp.assert_not_awaited()


# -- seen --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_group_chat_is_seen_up_to_a_post_not_a_run():
    stamped = {"last_seen_run_seq": 9, "latest_run_seq": 12}
    with (
        as_owner(CRUD),
        patch(f"{CRUD}.get_thread_auth_meta", _group_chat()),
        patch(f"{CRUD}.stamp_member_post_seen", new=AsyncMock(return_value=stamped)) as post_seen,
        patch(f"{CRUD}.stamp_member_seen", new=AsyncMock()) as run_seen,
        patch(f"{CRUD}.stamp_thread_seen", new=AsyncMock()) as own_seen,
    ):
        resp = await _request("POST", "/api/v1/threads/t-1/seen", {"post_id": "p-1"})
    assert (resp.status_code, resp.json()) == (200, stamped)
    post_seen.assert_awaited_once_with("t-1", "test-user-123", "p-1")
    run_seen.assert_not_awaited()
    own_seen.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_group_chat_stamped_from_its_list_row_is_seen_up_to_the_post_it_names():
    """A list row names a chat's newest post as ``latest_run_id``, and a
    client that stamps from the row sends it as ``run_id``: it is the post
    seen, never a run's stamp."""
    stamped = {"last_seen_run_seq": 12, "latest_run_seq": 12}
    with (
        as_owner(CRUD),
        patch(f"{CRUD}.get_thread_auth_meta", _group_chat()),
        patch(f"{CRUD}.stamp_member_post_seen", new=AsyncMock(return_value=stamped)) as post_seen,
        patch(f"{CRUD}.stamp_member_seen", new=AsyncMock()) as run_seen,
        patch(f"{CRUD}.stamp_thread_seen", new=AsyncMock()) as own_seen,
    ):
        resp = await _request("POST", "/api/v1/threads/t-1/seen", {"run_id": "p-12"})
    assert (resp.status_code, resp.json()) == (200, stamped)
    post_seen.assert_awaited_once_with("t-1", "test-user-123", "p-12")
    run_seen.assert_not_awaited()
    own_seen.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_post_that_is_not_the_chats_is_not_seen():
    with (
        as_owner(CRUD),
        patch(f"{CRUD}.get_thread_auth_meta", _group_chat()),
        patch(f"{CRUD}.stamp_member_post_seen", new=AsyncMock(return_value=None)),
    ):
        resp = await _request("POST", "/api/v1/threads/t-1/seen", {"post_id": "other"})
    assert resp.status_code == 409 and resp.json()["detail"]["code"] == "seen_not_applicable"


def test_a_seen_stamp_names_a_run_or_a_post():
    assert ThreadSeenRequest(run_id="r").post_id is None
    assert ThreadSeenRequest(post_id="p").run_id is None
    with pytest.raises(ValidationError):
        ThreadSeenRequest()


# -- lists -------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_group_chats_are_listed_only_when_asked_for_and_in_a_workspace():
    chat = {**_row(group_chat=True, conversation_thread_id="t-chat"), "latest_post_seq": 4,
            "last_seen_run_seq": 4}
    with (
        patch(
            "src.server.services.thread_posts.group_chats.list_group_chats",
            new=AsyncMock(return_value=([chat], 1, {"t-chat": 2})),
        ) as listed,
        patch(f"{CRUD}.name_thread_senders", new=AsyncMock()),
        patch(f"{CRUD}.get_threads_for_user", new=AsyncMock(return_value=([], 0))) as plain,
    ):
        ok = await _request("GET", "/api/v1/threads?workspace_id=ws-1&group_chats=true")
        bare = await _request("GET", "/api/v1/threads?group_chats=true")
    assert ok.status_code == 200
    (item,) = ok.json()["threads"]
    assert (item["group_chat"], item["bot_count"], item["unseen"]) == (True, 2, False)
    listed.assert_awaited_once()
    assert bare.status_code == 400
    plain.assert_not_awaited()


def _chat_row(**more) -> dict:
    now = datetime.now(timezone.utc)
    return {
        **_row(group_chat=True), "latest_post_seq": 10, "last_seen_run_seq": 7,
        "latest_post_id": "p-9", "last_post_author_kind": "member",
        "last_post_author_name": "Alan", "last_post_mine": False,
        "last_post_text": "hello", "last_post_created_at": now, **more,
    }


@pytest.mark.parametrize(("latest", "seen", "unseen"), [(10, 7, True), (7, 7, False), (3, 7, False)])
def test_a_group_chat_is_unseen_while_its_newest_post_is_past_the_readers_cursor(latest, seen, unseen):
    item = thread_list_item(_chat_row(latest_post_seq=latest, last_seen_run_seq=seen))
    assert item.group_chat is True and item.unseen is unseen
    assert item.run_status == "idle"
    assert (item.latest_run_seq, item.latest_run_id) == (latest, "p-9")


def test_a_chat_with_no_post_has_none_to_show_and_nothing_unseen():
    item = thread_list_item(_chat_row(latest_post_seq=0, last_seen_run_seq=0, latest_post_id=None))
    assert item.last_post is None and item.unseen is False


def test_the_last_post_is_one_line_cut_at_the_limit():
    item = thread_list_item(_chat_row(last_post_text="a\n\n  b " + "x" * 400))
    text = item.last_post.text
    assert "\n" not in text and text.startswith("a b x")
    assert len(text) == LAST_POST_CHARS == 140 and text.endswith("…")
    short = thread_list_item(_chat_row(last_post_text="short\ntext"))
    assert short.last_post.text == "short text"


def test_a_comment_as_the_last_post_says_so():
    assert thread_list_item(_chat_row(last_post_comment=True)).last_post.comment is True
    assert thread_list_item(_chat_row()).last_post.comment is False



def test_a_last_post_of_files_alone_names_them():
    item = thread_list_item(_chat_row(
        last_post_text="", last_post_file_names=["a.pdf", "b.png", "c.csv"], last_post_file_count=5,
    ))
    assert item.last_post.text == ""
    assert (item.last_post.file_names, item.last_post.file_count) == (["a.pdf", "b.png", "c.csv"], 5)
    plain = thread_list_item(_chat_row()).last_post
    assert (plain.file_names, plain.file_count) == ([], 0)

def test_a_regular_thread_serializes_with_no_chat_fields():
    now = datetime.now(timezone.utc)
    row = {**_row(), "latest_run_seq": 1, "created_at": now, "updated_at": now + timedelta(seconds=1)}
    dumped = thread_list_item(row).model_dump()
    assert dumped["group_chat"] is False
    assert "last_post" not in dumped and "bot_count" not in dumped
    chat = thread_list_item(_chat_row()).model_dump()
    assert chat["last_post"]["text"] == "hello" and "bot_count" in chat


# -- the other routes that change a turn -------------------------------------------

#: Routes that start or change a turn of the agent, or open a thread by link.
TURN_ROUTES = [
    ("POST", "/api/v1/threads/t-1/summarize", None),
    ("POST", "/api/v1/threads/t-1/offload", None),
    ("POST", "/api/v1/threads/t-1/steers/k-1/send-now", None),
    ("DELETE", "/api/v1/threads/t-1/steers/k-1", None),
    ("POST", "/api/v1/threads/t-1/tasks/a1/messages/i-1/send-now", None),
    ("POST", "/api/v1/threads/t-1/share", {"is_shared": True}),
    ("POST", "/api/v1/threads/t-1/fork", {"cut": "through_turn", "turn_index": 0}),
    ("POST", "/api/v1/threads/t-1/side-chat", None),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(("method", "path", "body"), TURN_ROUTES)
async def test_a_group_chat_is_refused_by_every_route_that_changes_a_turn(method, path, body):
    """The caller reaches the chat (its owner), so the refusal is the chat's own."""
    with (
        patch("src.server.database.conversation.get_thread_auth_meta", _group_chat()),
        patch(
            "src.server.services.shared_workspaces.access.thread_access",
            new=AsyncMock(return_value=AsyncMock()),
        ),
        patch("src.config.env.SIDE_CHAT_CREATION_ENABLED", True),
    ):
        resp = await _request(method, path, body)
    _refused(resp)


@pytest.mark.asyncio
async def test_a_computers_token_takes_back_no_message(monkeypatch):
    """Its agent could drop what the user queued without their knowing."""
    from fastapi import FastAPI
    from httpx import ASGITransport, AsyncClient

    from src.server.app.threads import messaging
    from src.server.utils import api

    monkeypatch.setattr(api, "HOST_MODE", "platform")
    computer = AsyncMock(side_effect=AssertionError("read as a computer's"))
    monkeypatch.setattr("src.server.dependencies.principal._computer_principal", computer)
    app = FastAPI()
    app.include_router(messaging.router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.delete(
            "/api/v1/threads/t-1/steers/k-1", headers={"Authorization": "Bearer lac1.c-1.secret"}
        )
    assert resp.status_code == 401


@pytest.mark.asyncio
async def test_a_message_to_a_shared_bots_conversation_from_someone_it_is_not_for_is_no_thread():
    """Who the bot is for is the access rule's to say: anyone else is answered
    as no thread, and nothing of the turn runs."""
    from fastapi import HTTPException

    app = _app_for(CALLER)
    holder = "shared-5f19e0c2-1b5c-4c7d-9a0b-9e3f2a1d8cc6"
    conversation = {
        **CHAT, "user_id": holder, "group_chat": False, "bot_id": "b-1", "bot_role": "conversation",
    }
    refused = HTTPException(status_code=404, detail="Thread not found")
    with (
        _stub_downstream(owner_id=holder),
        patch(f"{MESSAGING}.get_thread_auth_meta", AsyncMock(return_value=conversation)),
        patch(f"{MESSAGING}.thread_access", new=AsyncMock(side_effect=refused)) as reached,
        patch(f"{MESSAGING}._settle_against_branch", new=AsyncMock()) as settle,
    ):
        resp = await _post(app, "/api/v1/threads/tid-bot/messages")
    assert resp.status_code == 404
    reached.assert_awaited_once()
    settle.assert_not_awaited()
