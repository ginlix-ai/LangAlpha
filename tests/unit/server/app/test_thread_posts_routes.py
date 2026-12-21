"""The routes of bots in shared workspaces answer 404, as a path that does
not exist would, while the deployment has the feature off. With it on,
reading (a thread's posts, a workspace's bots) needs nothing of the
caller's own feature, so a member with no bots reads what a colleague's bot
posted; using bots (seating, calling one with a post) still needs it."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from src.server.models.thread_post import thread_post
from src.server.services.thread_posts.service import PostsPage
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from tests.conftest import create_test_app
from tests.unit.server.thread_rows import thread_row

USER = "test-user-123"
ID = "22222222-2222-4222-8222-222222222222"
SEATS = "src.server.services.bots.seats"

READS = [
    ("get", f"/api/v1/shared-workspaces/{ID}/bots", None),
    ("get", f"/api/v1/threads/{ID}/posts", None),
]
ACTS = [
    ("put", f"/api/v1/bots/{ID}/seats/{ID}", None),
    ("delete", f"/api/v1/bots/{ID}/seats/{ID}", None),
]
# A post is for everyone, and needs the deployment's switch alone.
POST = ("post", f"/api/v1/threads/{ID}/posts", {"text": "hi"})
THREAD = "33333333-3333-4333-8333-333333333333"


@pytest_asyncio.fixture
async def client():
    from src.server.app.bots import router as bots_router
    from src.server.app.thread_posts import router

    app = create_test_app(router)
    app.include_router(bots_router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


async def _call(client, method, path, body):
    kwargs = {"json": body} if body is not None else {}
    return await client.request(method.upper(), path, **kwargs)


@pytest.mark.asyncio
@pytest.mark.parametrize("method, path, body", [*READS, *ACTS, POST])
async def test_every_route_is_a_404_while_the_deployment_has_the_feature_off(
    client, method, path, body
):
    with (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=False),
        patch(f"{SEATS}.user_feature_enabled", new=AsyncMock(return_value=False)),
    ):
        resp = await _call(client, method, path, body)

    assert resp.status_code == 404
    assert resp.json() == {"detail": "Not Found"}


@pytest.mark.asyncio
@pytest.mark.parametrize("method, path, body", ACTS)
async def test_using_bots_is_a_404_while_the_feature_is_off_for_the_caller(
    client, method, path, body
):
    with (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=True),
        patch(f"{SEATS}.user_feature_enabled", new=AsyncMock(return_value=False)) as gate,
    ):
        resp = await _call(client, method, path, body)

    assert resp.status_code == 404
    assert resp.json() == {"detail": "Not Found"}
    gate.assert_awaited_with(USER, "bots_in_shared_workspaces")


@pytest.mark.asyncio
async def test_a_member_without_bots_reads_the_posts_and_the_seated_bots(client):
    with (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=True),
        patch(f"{SEATS}.user_feature_enabled", new=AsyncMock(return_value=False)) as gate,
        patch(f"{SEATS}.workspace_bots", new=AsyncMock(return_value=(True, []))) as bots,
        patch(
            "src.server.services.thread_posts.service.read_posts",
            new=AsyncMock(return_value=PostsPage([], True, [])),
        ) as posts,
    ):
        listed = await client.get(f"/api/v1/shared-workspaces/{ID}/bots")
        read = await client.get(f"/api/v1/threads/{ID}/posts")

    assert (listed.status_code, listed.json()) == (200, {"member_bots": True, "bots": []})
    assert (read.status_code, read.json()) == (
        200, {"posts": [], "has_more": True, "unseen_comments": []}
    )
    bots.assert_awaited_once_with(USER, ID, None)
    posts.assert_awaited_once_with(USER, ID, before=None, limit=50)
    gate.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_reader_sees_whose_bots_are_at_work_and_which_wait(client):
    row = {
        "post_id": "p-1", "answered_in": None, "created_at": "2026-12-17T09:00:00Z",
        "bot_id": "b-1", "name": "Mira", "handle": "mira",
        "owner_id": "u-maya", "owner_name": "Maya", "waits": False,
        "look": {"kind": "photo", "url": "https://example.com/mira.png"},
    }
    with (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=True),
        patch(f"{SERVICE}.reach_chat", new=AsyncMock()) as reach,
        patch(
            f"{SERVICE}.calls_db.open_calls",
            new=AsyncMock(return_value=[row, {**row, "post_id": "p-2", "waits": True}]),
        ),
        patch(f"{SERVICE}.calls_db.refused_calls", new=AsyncMock(return_value=[])),
    ):
        resp = await client.get(f"/api/v1/threads/{ID}/post-calls")

    assert resp.status_code == 200
    first, second = resp.json()["calls"]
    assert first["bot"] == {
        "bot_id": "b-1", "name": "Mira", "handle": "mira",
        "owner": {"user_id": "u-maya", "name": "Maya", "kind": "person", "home_workspace": None},
        "avatar": {"kind": "photo", "url": "https://example.com/mira.png"},
    }
    assert [(c["post_id"], c["state"]) for c in (first, second)] == [
        ("p-1", "working"), ("p-2", "waiting"),
    ]
    reach.assert_awaited_once_with(USER, ID)


@pytest.mark.asyncio
async def test_the_bots_callable_in_a_thread_are_asked_by_its_id(client):
    """``thread_id`` reaches the service, which keeps the bots whose seat
    covers that thread; each says where it sits."""
    found = {
        "bot_id": ID, "bot_name": "Mira", "bot_handle": "mira", "owner_id": "u-maya",
        "owner_name": "Maya", "mine": False, "callable": True,
        "added_at": "2026-12-15T09:00:00Z", "place": "chats", "chat_count": 2,
    }
    with (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=True),
        patch(f"{SEATS}.workspace_bots", new=AsyncMock(return_value=(True, [found]))) as bots,
    ):
        resp = await client.get(f"/api/v1/shared-workspaces/{ID}/bots", params={"thread_id": THREAD})

    assert resp.status_code == 200
    (bot,) = resp.json()["bots"]
    assert (bot["place"], bot["chat_count"], bot["owner"]) == (
        "chats", 2, {"user_id": "u-maya", "name": "Maya"},
    )
    bots.assert_awaited_once_with(USER, ID, THREAD)
    assert bot["avatar"] is None
    # Maya lets others call it.
    assert (bot["mine"], bot["callable"]) == (False, True)


@pytest.mark.asyncio
async def test_another_members_seated_bot_carries_the_look_its_owner_set(client):
    """Every member draws a bot the same: the look comes with the seat, not
    from the viewer's own bots. One this build no longer reads draws from the
    name."""
    look = {"kind": "character", "shape": "gem", "hue": "violet", "eyes": "ovals",
            "accessory": "cap", "face": True, "kit": "standard"}
    seat = {
        "bot_id": ID, "bot_name": "Mira", "bot_handle": "mira", "owner_id": "u-maya",
        "owner_name": "Maya", "mine": False, "added_at": "2026-12-15T09:00:00Z",
        "place": "workspace", "chat_count": 0,
    }
    found = [{**seat, "bot_look": look}, {**seat, "bot_id": THREAD, "bot_look": {"kind": "x"}}]
    with (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=True),
        patch(f"{SEATS}.workspace_bots", new=AsyncMock(return_value=(True, found))),
    ):
        resp = await client.get(f"/api/v1/shared-workspaces/{ID}/bots")

    assert resp.status_code == 200
    assert [b["avatar"] for b in resp.json()["bots"]] == [look, None]


@pytest.mark.asyncio
async def test_a_workspace_with_members_bots_off_lists_none_and_says_so(client):
    with (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=True),
        patch(f"{SEATS}.workspace_bots", new=AsyncMock(return_value=(False, []))),
    ):
        resp = await client.get(f"/api/v1/shared-workspaces/{ID}/bots")

    assert resp.json() == {"member_bots": False, "bots": []}


@pytest.mark.asyncio
async def test_a_seat_in_one_chat_is_named_by_its_thread(client):
    """``thread_id`` on the seat routes reaches the service; without it, the
    whole workspace."""
    from src.server.services.bots import seats

    with (
        patch(f"{SEATS}.user_feature_enabled", new=AsyncMock(return_value=True)),
        patch(f"{SEATS}.seat_bot", new=AsyncMock(side_effect=lambda *a: seats.member_bots_off())) as seat,
        patch(f"{SEATS}.unseat_bot", new=AsyncMock()) as unseat,
    ):
        put = await client.put(f"/api/v1/bots/{ID}/seats/{ID}", params={"thread_id": THREAD})
        gone = await client.delete(f"/api/v1/bots/{ID}/seats/{ID}", params={"thread_id": THREAD})
        whole = await client.delete(f"/api/v1/bots/{ID}/seats/{ID}")

    assert put.status_code == 403 and put.json()["detail"]["type"] == "member_bots_off"
    seat.assert_awaited_once_with(USER, ID, ID, THREAD)
    assert (gone.status_code, whole.status_code) == (204, 204)
    assert [c.args for c in unseat.await_args_list] == [(USER, ID, ID, THREAD), (USER, ID, ID, None)]


SERVICE = "src.server.services.thread_posts.service"
CHAT_META = thread_row(workspace_id=ID, group_chat=True, user_id="holder")


def _member():
    from src.server.database.shared_workspaces import SharedRow
    from src.server.services.shared_workspaces.access import Access, SharedAccess

    row = SharedRow(ID, "holder", "org-1", False, USER, "members")
    return Access("holder", SharedAccess(row, USER, "member"))


def _refusing(reason: str) -> AsyncMock:
    from src.server.database.thread_posts import PostRefused

    return AsyncMock(side_effect=PostRefused(reason))


def _written(row: dict):
    from src.server.database.thread_posts import Written

    return AsyncMock(return_value=Written(row, created=True))


@pytest.mark.asyncio
async def test_a_post_for_everyone_needs_only_the_deployments_switch(client):
    """A person whose own bots feature is off still writes in the chat."""
    from datetime import datetime, timezone

    row = {
        "post_id": ID, "post_seq": 3, "number": 2, "thread_id": THREAD, "author_kind": "member",
        "user_id": USER, "user_name": "Me", "bot_id": None, "bot_name": None, "bot_handle": None,
        "to_bots": [], "text": "hi",
        "created_at": datetime.now(timezone.utc),
    }
    with (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=True),
        patch(f"{SEATS}.user_feature_enabled", new=AsyncMock(return_value=False)) as gate,
        patch(f"{SERVICE}.get_thread_auth_meta", new=AsyncMock(return_value=CHAT_META)),
        patch(f"{SERVICE}.access.shared_access", new=AsyncMock(return_value=_member())),
        patch(f"{SERVICE}.posts_db.write_post", new=_written(row)) as write,
        patch(f"{SERVICE}.publish_user_event", new=AsyncMock()),
    ):
        resp = await client.post(f"/api/v1/threads/{THREAD}/posts", json={"text": "hi"})

    assert resp.status_code == 201 and (resp.json()["seq"], resp.json()["number"]) == (3, 2)
    assert write.await_args.args[0].author.calls == ()
    gate.assert_not_awaited()


@pytest.mark.asyncio
async def test_calling_a_bot_is_a_404_while_the_feature_is_off_for_the_caller(client):
    with (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=True),
        patch(f"{SEATS}.user_feature_enabled", new=AsyncMock(return_value=False)) as gate,
        patch(f"{SERVICE}.get_thread_auth_meta", new=AsyncMock(return_value=CHAT_META)),
        patch(f"{SERVICE}.access.shared_access", new=AsyncMock(return_value=_member())),
        patch(f"{SERVICE}.posts_db.bot_owners", new=AsyncMock(return_value={ID: USER})),
        patch(f"{SERVICE}.posts_db.write_post", new=AsyncMock()) as write,
    ):
        resp = await client.post(
            f"/api/v1/threads/{THREAD}/posts", json={"text": "hi", "bot_id": ID}
        )

    assert (resp.status_code, resp.json()) == (404, {"detail": "Not Found"})
    gate.assert_awaited_with(USER, "bots_in_shared_workspaces")
    write.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        {"bot_ids": [f"{n:08d}-3333-4333-8333-333333333333" for n in range(6)]},
        {"bot_id": ID, "bot_ids": [ID]},
    ],
    ids=["six-bots", "both-fields"],
)
async def test_more_than_five_bots_or_both_fields_is_a_422(client, body):
    with (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=True),
        patch(f"{SERVICE}.posts_db.write_post", new=AsyncMock()) as write,
    ):
        resp = await client.post(f"/api/v1/threads/{THREAD}/posts", json={"text": "hi", **body})

    assert resp.status_code == 422
    write.assert_not_awaited()


@pytest.mark.asyncio
async def test_posts_are_paged_with_before_and_a_limit_of_at_most_two_hundred(client):
    with (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=True),
        patch(f"{SERVICE}.read_posts", new=AsyncMock(return_value=PostsPage([], False, []))) as posts,
    ):
        ok = await client.get(f"/api/v1/threads/{THREAD}/posts", params={"before": ID, "limit": 200})
        too_many = await client.get(f"/api/v1/threads/{THREAD}/posts", params={"limit": 201})

    assert ok.status_code == 200 and too_many.status_code == 422
    posts.assert_awaited_once_with(USER, THREAD, before=ID, limit=200)


@pytest.mark.asyncio
async def test_a_messages_comments_are_read_a_page_at_a_time(client):
    parent = thread_post({
        "post_id": ID, "thread_id": THREAD, "post_seq": 5, "number": 4, "author_kind": "member",
        "user_id": USER, "user_name": "Me", "text": "hi", "created_at": "2026-12-16T10:00:00Z",
    })
    with (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=True),
        patch(
            f"{SERVICE}.read_comments", new=AsyncMock(return_value=(parent, [], True))
        ) as comments,
    ):
        ok = await client.get(
            f"/api/v1/threads/{THREAD}/posts/{ID}/comments", params={"before": ID, "limit": 200}
        )
        too_many = await client.get(f"/api/v1/threads/{THREAD}/posts/{ID}/comments", params={"limit": 201})

    assert ok.status_code == 200 and too_many.status_code == 422
    body = ok.json()
    assert (body["post"]["post_id"], body["posts"], body["has_more"]) == (ID, [], True)
    comments.assert_awaited_once_with(USER, THREAD, ID, before=ID, limit=200)


# -- files --------------------------------------------------------------------

UPLOAD = "55555555-5555-4555-8555-555555555555"
FILES = "src.server.services.thread_posts.files"


def _row(**more) -> dict:
    from datetime import datetime, timezone

    return {
        "post_id": ID, "post_seq": 3, "number": 2, "thread_id": THREAD, "author_kind": "member",
        "user_id": USER, "user_name": "Me", "bot_id": None, "bot_name": None, "bot_handle": None,
        "to_bots": [], "text": "",
        "created_at": datetime.now(timezone.utc),
        "files": [{"file_id": UPLOAD, "name": "deck.pdf", "mime_type": "application/pdf",
                   "size": 10}],
        **more,
    }


def _in_chat(**more):
    return (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=True),
        patch(f"{SERVICE}.get_thread_auth_meta",
              new=AsyncMock(return_value=CHAT_META)),
        patch(f"{SERVICE}.access.shared_access", new=AsyncMock(return_value=_member())),
        patch(f"{SERVICE}.publish_user_event", new=AsyncMock()),
    )


@pytest.mark.asyncio
async def test_files_alone_are_a_message_and_come_back_on_it(client):
    a, b, c, d = _in_chat()
    with a, b, c, d, patch(
        f"{SERVICE}.posts_db.write_post",
        new=_written(_row()),
    ) as write:
        resp = await client.post(
            f"/api/v1/threads/{THREAD}/posts",
            json={"text": "  ", "attachment_ids": [UPLOAD.upper()]},
        )

    assert resp.status_code == 201
    assert resp.json()["files"] == [
        {"file_id": UPLOAD, "name": "deck.pdf", "mime_type": "application/pdf", "size": 10,
         "workspace_path": None}
    ]
    post = write.await_args.args[0]
    assert (post.text, post.attachment_ids) == ("", (UPLOAD,))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        {"text": "  "},
        # A quote alone is still no message.
        {"text": "", "quote": {"post_id": ID}},
        {"text": "hi", "attachment_ids": [UPLOAD, UPLOAD]},
        {"text": "hi", "attachment_ids": [f"{UPLOAD[:-2]}{i:02d}" for i in range(11)]},
    ],
)
async def test_a_post_needs_words_or_files_and_names_each_file_once_ten_at_most(client, body):
    a, b, c, d = _in_chat()
    with a, b, c, d, patch(f"{SERVICE}.posts_db.write_post", new=AsyncMock()) as write:
        resp = await client.post(f"/api/v1/threads/{THREAD}/posts", json=body)

    assert resp.status_code == 422
    write.assert_not_awaited()


SPOT_FILE = "77777777-7777-4777-8777-777777777777"
SPOT_BODY = {"file_id": SPOT_FILE, "anchor": {"kind": "text", "quote": "capex up 12%"}}


@pytest.mark.asyncio
async def test_a_spot_is_a_message_of_its_own_on_a_file_of_the_chat(client):
    a, b, c, d = _in_chat()
    with a, b, c, d, patch(
        f"{SERVICE}.posts_db.write_post",
        new=_written(_row()),
    ) as write:
        resp = await client.post(
            f"/api/v1/threads/{THREAD}/posts", json={"text": "this?", "spot": SPOT_BODY}
        )

    assert resp.status_code == 201
    post = write.await_args.args[0]
    assert post.parent_id is None
    assert post.spot.file_id == SPOT_FILE and post.spot.anchor["quote"] == "capex up 12%"


@pytest.mark.asyncio
async def test_a_spot_with_a_parent_is_refused_as_a_comment(client):
    a, b, c, d = _in_chat()
    with a, b, c, d, patch(f"{SERVICE}.posts_db.write_post", new=AsyncMock()) as write:
        resp = await client.post(
            f"/api/v1/threads/{THREAD}/posts",
            json={"text": "this?", "parent_id": ID, "spot": SPOT_BODY},
        )

    assert resp.status_code == 422
    assert "takes a message of its own, not a comment" in resp.text
    write.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_spot_on_a_file_of_another_chat_is_refused(client):
    a, b, c, d = _in_chat()
    with a, b, c, d, patch(
        f"{SERVICE}.posts_db.write_post", new=_refusing("spot_file_not_found")
    ):
        resp = await client.post(
            f"/api/v1/threads/{THREAD}/posts", json={"text": "this?", "spot": SPOT_BODY}
        )

    assert resp.status_code == 409
    assert resp.json()["detail"]["type"] == "spot_file_elsewhere"


@pytest.mark.asyncio
async def test_the_old_way_to_name_a_spot_is_no_field(client):
    a, b, c, d = _in_chat()
    with a, b, c, d, patch(f"{SERVICE}.posts_db.write_post", new=AsyncMock()) as write:
        resp = await client.post(
            f"/api/v1/threads/{THREAD}/posts",
            json={"text": "hi", "parent_id": ID, "spot_post_id": ID},
        )

    assert resp.status_code == 422
    write.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("ids", [[UPLOAD], ["not-an-id"]])
async def test_an_upload_that_cannot_be_taken_refuses_the_post(client, ids):
    a, b, c, d = _in_chat()
    with a, b, c, d, patch(
        f"{SERVICE}.posts_db.write_post", new=_refusing("attachment_unavailable")
    ):
        resp = await client.post(
            f"/api/v1/threads/{THREAD}/posts", json={"text": "hi", "attachment_ids": ids}
        )

    assert resp.status_code == 409
    assert resp.json()["detail"]["type"] == "attachment_unavailable"
    assert "attach it again" in resp.json()["detail"]["message"]


@pytest.mark.asyncio
async def test_a_retry_answers_the_first_post_before_any_upload_is_looked_at(client):
    a, b, c, d = _in_chat()
    with (
        a, b, c, d,
        patch(f"{SERVICE}.posts_db.by_request_key", new=AsyncMock(return_value=_row())),
        patch(f"{SERVICE}.posts_db.write_post", new=AsyncMock()) as write,
    ):
        resp = await client.post(
            f"/api/v1/threads/{THREAD}/posts",
            json={"text": "", "attachment_ids": [UPLOAD], "request_key": "k-1"},
        )

    assert resp.status_code == 201 and resp.json()["files"][0]["file_id"] == UPLOAD
    write.assert_not_awaited()


def _file(**more) -> dict:
    return {
        "file_id": UPLOAD, "post_id": ID, "name": "deck.pdf", "mime_type": "application/pdf",
        "size": 10, "object_key": f"attachments/{UPLOAD}/deck.pdf", "has_content": False, **more,
    }


LINK = f"/api/v1/threads/{THREAD}/posts/{ID}/files/{UPLOAD}/link"
CONTENT = f"/api/v1/threads/{THREAD}/posts/{ID}/files/{UPLOAD}/content"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mime, download, shown",
    [
        ("application/pdf", False, "inline"),
        ("image/png", False, "inline"),
        ("image/png", True, "attachment"),
        # A type a browser could run never opens in it.
        ("text/html", False, "attachment"),
        ("image/svg+xml", False, "attachment"),
    ],
)
async def test_a_files_link_is_signed_for_its_object_under_its_name(client, mime, download, shown):
    a, b, c, d = _in_chat()
    sign = patch(f"{FILES}.get_signed_url", return_value="https://store.example/x")
    with (
        a, b, c, d, sign as signed,
        patch(f"{FILES}.files_db.file_of_post",
              new=AsyncMock(return_value={"post": True, "file": _file(mime_type=mime)})) as found,
    ):
        resp = await client.get(LINK, params={"download": download})

    assert resp.status_code == 200
    assert resp.json()["url"] == "https://store.example/x" and resp.json()["expires_at"]
    found.assert_awaited_once_with(THREAD, ID, UPLOAD)
    kwargs = signed.call_args.kwargs
    assert kwargs["content_disposition"].startswith(f'{shown}; filename="deck.pdf"')
    assert kwargs["content_type"] == (mime if shown == "inline" or download else "application/octet-stream")


@pytest.mark.asyncio
async def test_a_file_postgres_holds_has_no_link_and_is_served_inert(client):
    a, b, c, d = _in_chat()
    held = _file(object_key=None, has_content=True, mime_type="text/html", name="x.html", size=8)
    with (
        a, b, c, d,
        patch(f"{FILES}.files_db.file_of_post",
              new=AsyncMock(return_value={"post": True, "file": held})),
        patch(f"{FILES}.files_db.file_content_range",
              new=AsyncMock(return_value=b"<script>")),
    ):
        link = await client.get(LINK)
        resp = await client.get(CONTENT)

    assert link.json() == {"url": None, "expires_at": None}
    assert resp.status_code == 200 and resp.content == b"<script>"
    assert resp.headers["content-type"] == "application/octet-stream"
    assert resp.headers["x-content-type-options"] == "nosniff"
    assert resp.headers["content-disposition"].startswith('attachment; filename="x.html"')
    assert resp.headers["cache-control"].startswith("private")
    assert "sandbox" in resp.headers["content-security-policy"]


class _Bytes:
    """A file's bytes in one place, read a range at a time."""

    def __init__(self, data: bytes) -> None:
        self.data, self.asked = data, []

    def read(self, _where, offset, length):
        self.asked.append((offset, length))
        return self.data[offset:offset + length]

    async def aread(self, file_id, offset, length):
        return self.read(file_id, offset, length)


DATA = bytes(range(256)) * 40


def _held(where: str, data: _Bytes):
    """The file's bytes in the store, or in Postgres, served from there."""
    if where == "store":
        row = _file(size=len(DATA))
        reads = patch(f"{FILES}.get_bytes_range", side_effect=data.read)
    else:
        row = _file(size=len(DATA), object_key=None, has_content=True)
        reads = patch(f"{FILES}.files_db.file_content_range", new=AsyncMock(side_effect=data.aread))
    found = patch(f"{FILES}.files_db.file_of_post",
                  new=AsyncMock(return_value={"post": True, "file": row}))
    return found, reads


@pytest.mark.asyncio
@pytest.mark.parametrize("where", ["store", "postgres"])
async def test_content_serves_a_file_wherever_its_bytes_are_held(client, where):
    data = _Bytes(DATA)
    found, reads = _held(where, data)
    a, b, c, d = _in_chat()
    with a, b, c, d, found, reads:
        whole = await client.get(CONTENT)
        part = await client.get(CONTENT, headers={"Range": "bytes=100-199"})
        tail = await client.get(CONTENT, headers={"Range": "bytes=-10"})
        past = await client.get(CONTENT, headers={"Range": f"bytes={len(DATA)}-"})
        same = await client.get(CONTENT, headers={"If-None-Match": f'"{UPLOAD}"'})
        stale = await client.get(CONTENT, headers={"Range": "bytes=0-9", "If-Range": '"other"'})
        saved = await client.get(CONTENT, params={"download": True})

    assert whole.status_code == 200 and whole.content == DATA
    assert whole.headers["etag"] == f'"{UPLOAD}"' and whole.headers["accept-ranges"] == "bytes"
    assert whole.headers["content-length"] == str(len(DATA))
    assert whole.headers["content-type"] == "application/pdf"
    assert whole.headers["content-disposition"].startswith('inline; filename="deck.pdf"')
    assert whole.headers["cache-control"].startswith("private")
    assert whole.headers["x-content-type-options"] == "nosniff"
    assert whole.headers["content-security-policy"] == "sandbox; default-src 'none'"
    assert part.status_code == 206 and part.content == DATA[100:200]
    assert part.headers["content-range"] == f"bytes 100-199/{len(DATA)}"
    assert tail.status_code == 206 and tail.content == DATA[-10:]
    assert past.status_code == 416
    assert past.headers["content-range"] == f"bytes */{len(DATA)}"
    assert same.status_code == 304 and same.content == b""
    # A range of another version is answered whole.
    assert stale.status_code == 200 and stale.content == DATA
    assert saved.headers["content-disposition"].startswith('attachment; filename="deck.pdf"')
    # Read a range at a time, never past what was asked.
    assert (100, 100) in data.asked


@pytest.mark.asyncio
async def test_a_large_file_is_streamed_in_chunks_not_held_whole(client, monkeypatch):
    from src.server.services.thread_posts import files

    monkeypatch.setattr(files, "_STORE_CHUNK", 1000)
    data = _Bytes(DATA)
    found, reads = _held("store", data)
    a, b, c, d = _in_chat()
    with a, b, c, d, found, reads:
        resp = await client.get(CONTENT)
    assert resp.content == DATA
    assert max(n for _, n in data.asked) == 1000 and len(data.asked) == len(DATA) // 1000 + 1


@pytest.mark.asyncio
async def test_a_store_that_does_not_answer_is_a_503_not_a_cut_body(client):
    a, b, c, d = _in_chat()
    with (
        a, b, c, d,
        patch(f"{FILES}.files_db.file_of_post",
              new=AsyncMock(return_value={"post": True, "file": _file()})),
        patch(f"{FILES}.get_bytes_range", return_value=None),
    ):
        resp = await client.get(CONTENT)
    assert resp.status_code == 503


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "found, code",
    [({"post": False}, "post_not_found"), ({"post": True, "file": None}, "file_not_found")],
)
async def test_a_file_of_no_post_of_the_chat_is_not_found(client, found, code):
    a, b, c, d = _in_chat()
    with a, b, c, d, patch(f"{FILES}.files_db.file_of_post", new=AsyncMock(return_value=found)):
        link = await client.get(LINK)
        content = await client.get(CONTENT)

    for resp in (link, content):
        assert resp.status_code == 404 and resp.json()["detail"]["type"] == code


@pytest.mark.asyncio
async def test_a_file_in_a_chat_the_caller_cannot_reach_is_not_found(client):
    from fastapi import HTTPException

    with (
        patch(f"{SEATS}.is_feature_enabled_system", return_value=True),
        patch(f"{SERVICE}.get_thread_auth_meta",
              new=AsyncMock(return_value=CHAT_META)),
        patch(f"{SERVICE}.access.shared_access",
              new=AsyncMock(side_effect=HTTPException(status_code=404, detail="Thread not found"))),
        patch(f"{FILES}.files_db.file_of_post", new=AsyncMock()) as found,
    ):
        link = await client.get(LINK)
        content = await client.get(CONTENT)

    assert link.status_code == content.status_code == 404
    found.assert_not_awaited()


FILE_ROUTES = f"/api/v1/threads/{THREAD}/posts/{ID}/files/{UPLOAD}"


@pytest.mark.asyncio
async def test_a_page_is_served_with_its_bridge_inert_and_keyed_by_the_bridge(client):
    a, b, c, d = _in_chat()
    page = _file(object_key=None, has_content=True, mime_type="text/html", name="brief.html")
    with (
        a, b, c, d,
        patch(f"{FILES}.files_db.file_of_post",
              new=AsyncMock(return_value={"post": True, "file": page})),
        patch("src.server.services.thread_posts.stored_files.files_db.file_content",
              new=AsyncMock(return_value=b"<html><head></head><body>hi</body></html>")),
    ):
        resp = await client.get(f"{FILE_ROUTES}/page", params={"inject": "comments"})
        plain = await client.get(f"{FILE_ROUTES}/page", params={"inject": "nope"})

    assert resp.status_code == 200 and b"<script>" in resp.content
    assert resp.headers["content-type"] == "text/html; charset=utf-8"
    assert resp.headers["content-security-policy"] == "sandbox; default-src 'none'"
    assert resp.headers["x-content-type-options"] == "nosniff"
    assert resp.headers["etag"].startswith(f'"{UPLOAD}.')
    assert plain.status_code == 422 and plain.json()["detail"]["type"] == "invalid_inject"


@pytest.mark.asyncio
async def test_a_files_spots_and_its_save_answer_from_the_service(client):
    a, b, c, d = _in_chat()
    with (
        a, b, c, d,
        patch(f"{FILES}.spots", new=AsyncMock(return_value=[])) as spots,
        patch(f"{FILES}.save", new=AsyncMock(return_value="deck (2).pdf")) as save,
    ):
        listed = await client.get(f"{FILE_ROUTES}/spots")
        saved = await client.post(f"{FILE_ROUTES}/save")

    assert listed.status_code == 200 and listed.json() == {"posts": []}
    assert saved.status_code == 200 and saved.json() == {"path": "deck (2).pdf"}
    spots.assert_awaited_once_with(USER, THREAD, ID, UPLOAD)
    save.assert_awaited_once_with(USER, THREAD, ID, UPLOAD)
