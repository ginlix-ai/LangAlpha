"""``la groups``' routes (``src/server/app/bot_group_chats.py``): 404 while
the deployment has bots in shared workspaces off, read only as the bot
whose conversation the command runs in (``CliCall.thread_id``), every value
passed to ``bot_reads`` as typed, its refusals mapped to statuses, and a
file's bytes served inert."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from src.server.contracts.group_chat import GroupBot
from src.server.dependencies.principal import CliCall
from src.server.services.thread_posts.bot_reach import Unreached
from tests.conftest import create_test_app

USER = "test-user-123"
CONVERSATION = "44444444-4444-4444-8444-444444444444"
ROUTES = "src.server.app.bot_group_chats"
PRINCIPAL = "src.server.dependencies.principal"
READS = "src.server.services.thread_posts.bot_reads"
SEATS = "src.server.services.bots.seats"
BOT = GroupBot("b-9", USER, workspace_id="w-1")
FILE = "55555555-5555-4555-8555-555555555555"

PATHS = [
    "/api/v1/group-chats",
    "/api/v1/group-chats/messages?chat=group:tsmc-4821",
    "/api/v1/group-chats/members?chat=group:tsmc-4821",
    "/api/v1/group-chats/files?message=group:tsmc-4821/41",
    f"/api/v1/group-chats/files/{FILE}/content",
]


@pytest_asyncio.fixture
async def client():
    from src.server.app.bot_group_chats import router

    app = create_test_app(router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


def _call(call_id: str | None = "c-1", thread_id: str | None = CONVERSATION) -> CliCall:
    return CliCall(MagicMock(), call_id, thread_id)


@pytest.fixture
def caller():
    """The feature is on, and the command runs in the conversation of the
    caller's bot ``b-9``."""
    meta = AsyncMock(
        return_value={
            "user_id": USER, "bot_id": "b-9", "bot_role": "conversation", "workspace_id": "w-1"
        }
    )
    with (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=True) as feature,
        patch(f"{PRINCIPAL}.computer_call", return_value=_call()) as call,
        patch(f"{ROUTES}.get_thread_auth_meta", meta),
    ):
        yield SimpleNamespace(feature=feature, call=call, meta=meta)


@pytest.fixture
def reads():
    mocks = {
        "list_chats": AsyncMock(return_value={"text": "group chats you were called in: none", "chats": []}),
        "read_messages": AsyncMock(return_value={"text": "No messages yet.", "matched": 0, "shown": 0, "messages": []}),
        "message_files": AsyncMock(return_value=[]),
        "readable_file": AsyncMock(),
        "chat_members": AsyncMock(return_value={"text": "People: 1", "people": [], "complete": True, "bots": []}),
    }
    with patch.multiple(READS, **mocks):
        yield SimpleNamespace(**mocks)


@pytest.mark.asyncio
@pytest.mark.parametrize("path", PATHS)
async def test_every_route_is_a_404_while_the_feature_is_off(client, caller, reads, path):
    caller.feature.return_value = False
    resp = await client.get(path)
    assert (resp.status_code, resp.json()) == (404, {"detail": "Not Found"})
    caller.meta.assert_not_awaited()
    for mock in vars(reads).values():
        mock.assert_not_awaited()


NOT_A_BOT = {
    "type": "not_a_bot_conversation",
    "message": "`la groups` reads the group chats of the bot that runs it, so it works only in a "
    "bot's own conversation.",
}


@pytest.mark.asyncio
@pytest.mark.parametrize("path", PATHS)
@pytest.mark.parametrize(
    "call, meta",
    [
        # A person's own command, or the app: no conversation runs it.
        (None, None),
        (_call(call_id=None, thread_id=None), None),
        # A conversation that is gone, or no bot's.
        (_call(), None),
        (_call(), {"user_id": USER, "bot_id": None, "workspace_id": "w-1"}),
        # A thread the bot handed work to: its analyst is not the bot.
        (_call(), {"user_id": USER, "bot_id": "b-9", "bot_role": "work", "workspace_id": "w-1"}),
        # Another person's bot.
        (
            _call(),
            {
                "user_id": "u-other", "bot_id": "b-9", "bot_role": "conversation",
                "workspace_id": "w-1",
            },
        ),
    ],
)
async def test_a_caller_in_no_bot_conversation_of_its_own_is_refused(client, caller, reads, path, call, meta):
    caller.call.return_value = call
    caller.meta.return_value = meta
    resp = await client.get(path)
    assert (resp.status_code, resp.json()) == (403, {"detail": NOT_A_BOT})
    if call is None or call.thread_id is None:
        caller.meta.assert_not_awaited()
    else:
        caller.meta.assert_awaited_once_with(CONVERSATION)
    for mock in vars(reads).values():
        mock.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("path", PATHS)
async def test_a_call_whose_conversation_is_unknown_is_a_503(client, caller, reads, path):
    """The command named its call, but what it filed is gone: which bot asks
    cannot be told, so nothing is read."""
    caller.call.return_value = _call(thread_id=None)
    resp = await client.get(path)
    assert resp.status_code == 503
    assert resp.json()["detail"]["type"] == "call_unknown"
    caller.meta.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_list_is_read_as_the_calling_bot(client, caller, reads):
    resp = await client.get("/api/v1/group-chats")
    assert (resp.status_code, resp.json()) == (200, reads.list_chats.return_value)
    reads.list_chats.assert_awaited_once_with(BOT)
    caller.meta.assert_awaited_once_with(CONVERSATION)


@pytest.mark.asyncio
async def test_a_read_passes_every_value_as_typed(client, caller, reads):
    resp = await client.get(
        "/api/v1/group-chats/messages",
        params={
            "chat": "group:tsmc-4821/#41", "from": "@ada", "grep": "capex|guide", "context": "2",
            "since": "2h", "until": "2026-12-15", "after": "#3", "before": "x", "around": "41",
            "files": "true", "limit": "500",
        },
    )
    assert (resp.status_code, resp.json()) == (200, reads.read_messages.return_value)
    reads.read_messages.assert_awaited_once_with(
        BOT, "group:tsmc-4821/#41", writer="@ada", grep="capex|guide", context=2, since="2h",
        until="2026-12-15", after="#3", before="x", around="41", with_files=True, limit=500,
    )


@pytest.mark.asyncio
async def test_a_read_with_nothing_named_reads_every_chat(client, caller, reads):
    resp = await client.get("/api/v1/group-chats/messages")
    assert resp.status_code == 200
    reads.read_messages.assert_awaited_once_with(
        BOT, None, writer=None, grep=None, context=None, since=None, until=None,
        after=None, before=None, around=None, with_files=False, limit=None,
    )


@pytest.mark.asyncio
async def test_a_messages_files_are_listed(client, caller, reads):
    row = {"file_id": FILE, "name": "q3.xlsx", "size": 12, "path": "work/uploads/q3_555555555555.xlsx"}
    reads.message_files.return_value = [row]
    resp = await client.get("/api/v1/group-chats/files", params={"message": "tsmc-4821/41"})
    assert (resp.status_code, resp.json()) == (200, {"files": [row]})
    reads.message_files.assert_awaited_once_with(BOT, "tsmc-4821/41")


@pytest.mark.asyncio
async def test_a_chats_members_are_read_as_typed(client, caller, reads):
    resp = await client.get("/api/v1/group-chats/members", params={"chat": "group:tsmc-4821"})
    assert (resp.status_code, resp.json()) == (200, reads.chat_members.return_value)
    reads.chat_members.assert_awaited_once_with(BOT, "group:tsmc-4821")


@pytest.mark.asyncio
async def test_members_need_a_chat(client, caller, reads):
    resp = await client.get("/api/v1/group-chats/members")
    assert resp.status_code == 422
    reads.chat_members.assert_not_awaited()


@pytest.mark.asyncio
async def test_files_need_a_message(client, caller, reads):
    resp = await client.get("/api/v1/group-chats/files")
    assert resp.status_code == 422
    reads.message_files.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "code, status",
    [
        ("invalid_request", 422),
        ("group_chat_not_found", 404),
        ("message_not_found", 404),
        ("file_not_found", 404),
        ("not_called", 403),
        ("not_seated", 403),
    ],
)
@pytest.mark.parametrize(
    "path, service",
    [
        ("/api/v1/group-chats/messages?chat=tsmc-4821", "read_messages"),
        ("/api/v1/group-chats/members?chat=tsmc-4821", "chat_members"),
        ("/api/v1/group-chats/files?message=tsmc-4821/41", "message_files"),
        (f"/api/v1/group-chats/files/{FILE}/content", "readable_file"),
    ],
)
async def test_each_refusal_answers_its_status_with_its_words(client, caller, reads, code, status, path, service):
    getattr(reads, service).side_effect = Unreached(code, "Say what to type instead.")
    resp = await client.get(path)
    assert (resp.status_code, resp.json()) == (
        status, {"detail": {"type": code, "message": "Say what to type instead."}}
    )


@pytest.mark.asyncio
async def test_a_files_bytes_are_served_inert(client, caller, reads):
    """Whatever the file says it is, it is served as bytes a browser will
    neither sniff nor run."""
    body = b"<script>alert(1)</script>"
    reads.readable_file.return_value = {
        "file_id": FILE, "name": "page.html", "mime_type": "text/html", "size": len(body),
        "object_key": None, "thread_id": CONVERSATION,
    }

    async def chunks():
        yield body

    with patch(f"{ROUTES}.post_files.stream", AsyncMock(return_value=chunks())) as stream:
        resp = await client.get(f"/api/v1/group-chats/files/{FILE}/content")
    assert resp.status_code == 200 and resp.content == body
    reads.readable_file.assert_awaited_once_with(BOT, FILE)
    found, start, end = stream.await_args.args
    assert (found.file_id, found.object_key, start, end) == (FILE, None, 0, len(body))
    assert resp.headers["content-type"] == "application/octet-stream"
    assert resp.headers["content-length"] == str(len(body))
    assert resp.headers["x-content-type-options"] == "nosniff"
    assert resp.headers["content-security-policy"] == "sandbox; default-src 'none'"
    # The CLI saves it under the name the listing gave: no disposition is sent.
    assert "content-disposition" not in resp.headers


# -- a workspace bot, on its workspace's computer ---------------------------------

HOLDER = "shared-6a3c1f3e-0000-4000-8000-0000000000aa"
RUN = "66666666-6666-4666-8666-666666666666"
CALLER_A = "u-caller-a"


@pytest_asyncio.fixture
async def holder_client():
    from src.server.app.bot_group_chats import router
    from src.server.utils.api import get_current_user_id

    app = create_test_app(router)
    app.dependency_overrides[get_current_user_id] = lambda: HOLDER
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


@pytest.fixture
def shared_caller():
    """The feature is on, and the command runs in a conversation of the
    workspace bot ``b-9``, filed by the run ``RUN``."""
    call = CliCall(MagicMock(), "c-1", CONVERSATION, run_id=RUN)
    meta = AsyncMock(
        return_value={
            "user_id": HOLDER, "bot_id": "b-9", "bot_role": "conversation", "workspace_id": "w-1",
            "bot_member_id": None,
        }
    )
    with (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=True),
        patch(f"{PRINCIPAL}.computer_call", return_value=call) as filed,
        patch(f"{ROUTES}.get_thread_auth_meta", meta),
        patch("src.server.services.bots.shared_calls.deployment_on", return_value=True),
        patch(
            "src.server.services.bots.shared_calls.org_allows", AsyncMock(return_value=True)
        ) as allows,
        patch(
            "src.server.database.shared_workspaces.get_shared_workspace",
            AsyncMock(return_value=MagicMock()),
        ),
    ):
        yield SimpleNamespace(call=filed, meta=meta, allows=allows)


@pytest.mark.asyncio
@pytest.mark.parametrize(("allowed", "status"), [(False, 404), (None, 503)])
async def test_a_workspace_bot_reads_nothing_while_its_organization_has_them_off(
    holder_client, shared_caller, reads, allowed, status
):
    """The holder's token holds ``groups:read`` while bots live there; the
    organization's switch is read at use, as the workspace-bots routes read it."""
    shared_caller.allows.return_value = allowed
    resp = await holder_client.get("/api/v1/group-chats")
    assert resp.status_code == status
    reads.list_chats.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("run_id", [RUN, None])
async def test_a_workspace_bot_reads_as_itself_whoever_filed_the_command(
    holder_client, shared_caller, reads, run_id
):
    # No turn's caller is bound to the command, with a filing run or none.
    shared_caller.call.return_value = CliCall(MagicMock(), "c-1", CONVERSATION, run_id=run_id)
    resp = await holder_client.get("/api/v1/group-chats")
    assert resp.status_code == 200
    reads.list_chats.assert_awaited_once_with(GroupBot("b-9", HOLDER, workspace_id="w-1", shared=True))


@pytest.mark.asyncio
async def test_a_private_chats_turn_reads_as_the_bot_too(holder_client, shared_caller, reads):
    shared_caller.meta.return_value = {
        **shared_caller.meta.return_value, "bot_member_id": CALLER_A,
    }
    resp = await holder_client.get("/api/v1/group-chats")
    assert resp.status_code == 200
    reads.list_chats.assert_awaited_once_with(GroupBot("b-9", HOLDER, workspace_id="w-1", shared=True))
