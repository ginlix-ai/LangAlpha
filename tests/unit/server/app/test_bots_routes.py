"""The bots routes (src/server/app/bots.py): the feature gate, and the
contract's rules a client meets first (handle, settings, a taken handle)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from src.server.database import bots as bots_db
from tests.conftest import create_test_app

USER = "test-user-123"
BOT_ID = "22222222-2222-4222-8222-222222222222"
NOW = datetime.now(timezone.utc)
SERVICE = "src.server.services.bots.service"


def _bot_row(**overrides):
    row = {
        "bot_id": BOT_ID,
        "user_id": USER,
        "name": "Mira",
        "handle": "mira",
        "description": "Watch my semis names.",
        "reach": "all",
        "workspace_id": None,
        "settings": {},
        "keeps_description": False,
        "thread_id": "44444444-4444-4444-8444-444444444444",
        "conversation": _conversation(),
        "created_at": NOW,
        "updated_at": NOW,
    }
    row.update(overrides)
    return row


def _conversation(**overrides):
    """The bot's conversation thread as ``bots_db`` reads its row."""
    row = {
        "conversation_thread_id": "44444444-4444-4444-8444-444444444444",
        "workspace_id": "55555555-5555-4555-8555-555555555555",
        "thread_index": 1,
        "current_status": "completed",
        "title": "Mira",
        "subagents_allowed": None,
        "bot_id": BOT_ID,
        "bot_role": "conversation",
        "created_at": NOW,
        "updated_at": NOW,
    }
    row.update(overrides)
    return row


@pytest_asyncio.fixture
async def client():
    from src.server.app.bots import router

    app = create_test_app(router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


@pytest.fixture
def bots_on():
    with patch(f"{SERVICE}.user_feature_enabled", new=AsyncMock(return_value=True)) as gate:
        yield gate


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method, path, body",
    [
        ("get", "/api/v1/bots", None),
        ("post", "/api/v1/bots", {"name": ""}),
        ("post", "/api/v1/bots/suggest", {"description": "x"}),
        ("get", f"/api/v1/bots/{BOT_ID}", None),
        ("patch", f"/api/v1/bots/{BOT_ID}", {"name": "Kai"}),
        ("delete", f"/api/v1/bots/{BOT_ID}", None),
        ("get", f"/api/v1/bots/{BOT_ID}/threads", None),
        ("get", f"/api/v1/bots/{BOT_ID}/usage", None),
    ],
)
async def test_every_route_is_a_404_while_the_feature_is_off_for_the_caller(
    client, method, path, body
):
    """As a path that does not exist answers, before the body is read."""
    reads = AsyncMock()
    with (
        patch(f"{SERVICE}.user_feature_enabled", new=AsyncMock(return_value=False)) as gate,
        patch.object(bots_db, "list_bots", reads),
        patch.object(bots_db, "get_bot", reads),
    ):
        kwargs = {"json": body} if body is not None else {}
        resp = await client.request(method.upper(), path, **kwargs)

    assert resp.status_code == 404
    assert resp.json() == {"detail": "Not Found"}
    gate.assert_awaited_with(USER, "bots")
    reads.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("handle", ["-mira", "m", "mira_lee", "a" * 25, "mïra"])
async def test_a_handle_outside_the_pattern_is_refused(client, bots_on, handle):
    resp = await client.post(
        "/api/v1/bots", json={"description": "x", "name": "Mira", "handle": handle}
    )
    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_a_handle_another_of_the_persons_bots_holds_is_a_409(
    client, bots_on, mock_db_connection
):
    with (
        patch(
            f"{SERVICE}.get_or_create_home_workspace",
            new=AsyncMock(return_value={"workspace_id": "h"}),
        ),
        patch(
            f"{SERVICE}.bots_db.insert_bot",
            new=AsyncMock(side_effect=bots_db.HandleTaken("mira")),
        ),
        patch(f"{SERVICE}.create_thread", new=AsyncMock()) as make_thread,
    ):
        resp = await client.post(
            "/api/v1/bots", json={"description": "x", "name": "Mira", "handle": "Mira"}
        )

    assert resp.status_code == 409
    assert resp.json()["detail"]["type"] == "handle_taken"
    make_thread.assert_not_awaited()


@pytest.mark.asyncio
async def test_settings_take_only_known_keys_and_values(client, bots_on):
    for settings in ({"mood": "warm"}, {"work_style": "sometimes"}, {"tone": "sarcastic"}):
        resp = await client.patch(f"/api/v1/bots/{BOT_ID}", json={"settings": settings})
        assert resp.status_code == 422, settings


@pytest.mark.asyncio
async def test_a_settings_change_merges_only_the_keys_sent(client, bots_on):
    update = AsyncMock(return_value=_bot_row(settings={"work_style": "auto"}))
    with (
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=_bot_row())),
        patch(f"{SERVICE}.bots_db.update_bot", new=update),
    ):
        resp = await client.patch(
            f"/api/v1/bots/{BOT_ID}", json={"settings": {"work_style": "auto"}}
        )

    assert resp.status_code == 200
    assert update.await_args.kwargs == {"settings": {"work_style": "auto"}}
    # The response fills what was never set with its default.
    assert resp.json()["settings"] == {
        "work_style": "auto",
        "reply_style": "messages",
        "keeps_description": False,
        "avatar": None,
        "profile": None,
        "tone": None,
        "tools": None,
    }


@pytest.mark.asyncio
async def test_reach_does_not_change(client, bots_on):
    resp = await client.patch(f"/api/v1/bots/{BOT_ID}", json={"reach": "workspace"})
    assert resp.status_code == 422


# ---------------------------------------------------------------------------
# Creation options: no description yet, model and effort; changing a bot
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body, status",
    [
        ({"name": "Mira", "handle": "mira"}, 422),
        ({"name": "Mira", "handle": "mira", "description": "  "}, 422),
        ({"name": "Mira", "handle": "mira", "settings": {"keeps_description": False}}, 422),
        ({"name": "Mira", "handle": "mira", "effort": "huge", "description": "x"}, 422),
    ],
)
async def test_a_bot_with_no_description_must_keep_its_own(client, bots_on, body, status):
    resp = await client.post("/api/v1/bots", json=body)
    assert resp.status_code == status


async def _create(client, body):
    insert = AsyncMock()
    make_thread = AsyncMock()
    row = _bot_row(
        description="",
        keeps_description=True,
        conversation=_conversation(llm_model="deepseek-flash", reasoning_effort="low"),
    )
    with (
        patch(
            f"{SERVICE}.get_or_create_home_workspace",
            new=AsyncMock(return_value={"workspace_id": "h"}),
        ),
        patch(f"{SERVICE}.require_selectable_model", new=AsyncMock()) as selectable,
        patch(f"{SERVICE}.bots_db.insert_bot", new=insert),
        patch(f"{SERVICE}.create_thread", new=make_thread),
        patch(f"{SERVICE}.bots_db.get_bot", new=AsyncMock(return_value=row)),
    ):
        resp = await client.post("/api/v1/bots", json=body)
    return resp, insert, make_thread, selectable


@pytest.mark.asyncio
async def test_a_bot_made_with_no_description_model_and_effort(
    client, bots_on, mock_db_connection
):
    resp, insert, make_thread, selectable = await _create(
        client,
        {
            "name": "Mira",
            "handle": "mira",
            "settings": {"keeps_description": True},
            "model": "deepseek-flash",
            "effort": "low",
        },
    )

    assert resp.status_code == 201
    out = resp.json()
    assert out["description"] == ""
    # Read back from the conversation thread, the one home of the pick.
    conversation = out["conversation"]
    assert (conversation["llm_model"], conversation["reasoning_effort"]) == (
        "deepseek-flash",
        "low",
    )
    assert out["thread_workspace_id"] == conversation["workspace_id"]
    assert out["settings"]["keeps_description"] is True
    assert insert.await_args.kwargs["description"] == ""
    assert insert.await_args.kwargs["settings"] == {}
    assert insert.await_args.kwargs["keeps_description"] is True
    selectable.assert_awaited_once_with(USER, "deepseek-flash")
    # One home for both: the conversation thread's own columns.
    assert make_thread.await_args.kwargs["llm_model"] == "deepseek-flash"
    assert make_thread.await_args.kwargs["reasoning_effort"] == "low"


@pytest.mark.asyncio
async def test_a_model_the_caller_cannot_run_is_refused_before_anything_is_made(
    client, bots_on
):
    from fastapi import HTTPException

    refused = HTTPException(status_code=400, detail={"type": "model_unavailable", "message": "no"})
    with (
        patch(f"{SERVICE}.require_selectable_model", new=AsyncMock(side_effect=refused)),
        patch(f"{SERVICE}.bots_db.insert_bot", new=AsyncMock()) as insert,
    ):
        resp = await client.post(
            "/api/v1/bots",
            json={"name": "Mira", "handle": "mira", "description": "x", "model": "nope"},
        )
    assert resp.status_code == 400
    assert resp.json()["detail"]["type"] == "model_unavailable"
    insert.assert_not_awaited()


async def _patch(client, body, current=None, after=None, refusal=None):
    update = AsyncMock(
        return_value=after or current or _bot_row(), side_effect=refusal
    )
    with patch(f"{SERVICE}.bots_db.update_bot", new=update):
        resp = await client.patch(f"/api/v1/bots/{BOT_ID}", json=body)
    return resp, update


@pytest.mark.asyncio
async def test_a_description_the_person_writes_turns_keeping_off(client, bots_on):
    kept = _bot_row(description="Notes.", keeps_description=True)
    resp, update = await _patch(client, {"description": "Mine now."}, current=kept)
    assert resp.status_code == 200
    assert update.await_args.kwargs == {
        "description": "Mine now.",
        "keeps_description": False,
    }

    # Sent with keeping on, it stays on.
    resp, update = await _patch(
        client,
        {"description": "Edited notes.", "settings": {"keeps_description": True}},
        current=kept,
    )
    assert update.await_args.kwargs == {
        "description": "Edited notes.",
        "keeps_description": True,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        {"description": ""},
        {"settings": {"keeps_description": False}},
        {"description": "", "settings": {"keeps_description": False}},
    ],
)
async def test_a_change_the_database_refuses_for_an_empty_description_is_a_422(
    client, bots_on, body
):
    resp, _ = await _patch(client, body, refusal=bots_db.DescriptionRequired())
    assert resp.status_code == 422
    assert resp.json()["detail"]["type"] == "description_required"


@pytest.mark.asyncio
async def test_turning_keeping_on_is_sent_as_the_column(client, bots_on):
    """The database starts the notes over when keeping turns on."""
    resp, update = await _patch(client, {"settings": {"keeps_description": True}})
    assert resp.status_code == 200
    assert update.await_args.kwargs == {"keeps_description": True}


@pytest.mark.asyncio
@pytest.mark.parametrize("body", [{"model": "deepseek-flash"}, {"effort": "high"}])
async def test_a_model_or_effort_sent_on_the_bot_is_a_422(client, bots_on, body):
    """Its model and effort are its conversation thread's: PATCH /threads/{id}."""
    resp, update = await _patch(client, body)
    assert resp.status_code == 422
    update.assert_not_awaited()


@pytest.mark.asyncio
async def test_only_the_fields_sent_reach_the_update(client, bots_on):
    resp, update = await _patch(client, {"name": "Kai"})
    assert resp.status_code == 200
    assert update.await_args.kwargs == {"name": "Kai"}


@pytest.mark.asyncio
async def test_a_bot_that_lives_in_a_workspace_refuses_another_with_a_422(client, bots_on):
    with patch(f"{SERVICE}.own_workspace_id", new=AsyncMock(return_value="ws-2")):
        resp, _ = await _patch(
            client, {"workspace_id": "ws-2"}, refusal=bots_db.WorkspaceFixed()
        )
    assert resp.status_code == 422
    assert resp.json()["detail"]["type"] == "workspace_fixed"


@pytest.mark.asyncio
async def test_suggestions_with_no_description_make_no_model_call(client, bots_on):
    from src.server import runtime

    llm = AsyncMock()
    with (
        patch.object(runtime, "llm_service", llm, create=True),
        patch(f"{SERVICE}.bots_db.list_handles", new=AsyncMock(return_value={"ada", "max"})),
        patch("src.server.services.bots.suggest.bots_db.list_handles", new=AsyncMock(return_value={"ada", "max"})),
    ):
        first = (await client.post("/api/v1/bots/suggest", json={})).json()
        second = (await client.post("/api/v1/bots/suggest", json={"description": ""})).json()

    llm.complete.assert_not_awaited()
    for out in (first, second):
        assert out["workspace_id"] is None
        assert len(out["suggestions"]) == 3
        assert not {s["handle"] for s in out["suggestions"]} & {"ada", "max"}


@pytest.mark.asyncio
async def test_a_note_asks_the_model_and_neither_a_description_nor_a_note_draws_a_list(
    client, bots_on
):
    pooled = AsyncMock(return_value={"suggestions": [], "workspace_id": None})
    named = AsyncMock(return_value={"suggestions": [], "workspace_id": None})
    with (
        patch("src.server.app.bots.pooled_bot_names", pooled),
        patch("src.server.app.bots.suggest_bot_names", named),
    ):
        await client.post("/api/v1/bots/suggest", json={"style": "role", "avoid": ["Scout"]})
        await client.post("/api/v1/bots/suggest", json={"note": "  Greek\ngods "})

    pooled.assert_awaited_once_with(USER, style="role", avoid=["Scout"])
    assert named.await_args.kwargs["note"] == "Greek gods"
    assert named.await_args.args[1] == ""


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        {"style": "gothic"},
        {"note": "x" * 121},
        {"avoid": [f"n{i}" for i in range(51)]},
    ],
)
async def test_an_unknown_style_a_long_note_or_too_many_shown_names_is_refused(
    client, bots_on, body
):
    assert (await client.post("/api/v1/bots/suggest", json=body)).status_code == 422



@pytest.mark.asyncio
async def test_asking_the_model_for_names_too_often_is_refused_with_a_429(client, bots_on):
    named = AsyncMock(return_value={"suggestions": [], "workspace_id": None})
    pooled = AsyncMock(return_value={"suggestions": [], "workspace_id": None})
    throttle = AsyncMock(return_value=False)
    with (
        patch("src.server.app.bots.throttle", throttle),
        patch("src.server.app.bots.suggest_bot_names", named),
        patch("src.server.app.bots.pooled_bot_names", pooled),
    ):
        refused = await client.post("/api/v1/bots/suggest", json={"description": "x"})
        drawn = await client.post("/api/v1/bots/suggest", json={})

    assert refused.status_code == 429
    assert refused.json()["detail"]["type"] == "rate_limited"
    assert refused.headers["Retry-After"]
    named.assert_not_awaited()
    # A draw from a fixed list makes no model call and is not counted.
    assert drawn.status_code == 200
    throttle.assert_awaited_once()
    assert USER in throttle.await_args.args[0]


# A bot's last words on GET /bots: its reply in the latest turn with words,
# flattened to one line, else what its person typed there; nothing before any.

TURN_AT = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)


async def _listed(client, *rows):
    with (
        patch(f"{SERVICE}.list_bots", new=AsyncMock(return_value=list(rows))),
        patch("src.server.services.bots.seats.with_seats", new=AsyncMock(side_effect=lambda _u, r: r)),
    ):
        response = await client.get("/api/v1/bots")
    assert response.status_code == 200
    return response.json()["bots"]


def _turn(user: str = "", reply: str = "", **extra):
    return _bot_row(last_user_text=user, last_reply_text=reply, last_turn_at=TURN_AT, **extra)


@pytest.mark.asyncio
async def test_the_reply_is_its_head_as_one_plain_line(client, bots_on):
    (bot,) = await _listed(client, _turn(
        user="How did NVDA do?",
        reply="## Summary\n\nNVDA **beat** on revenue, see [the 10-Q](https://example.com).",
        last_message_pending=False,
    ))
    assert bot["last_message"] == {
        "author": "bot", "text": "Summary NVDA beat on revenue, see the 10-Q.", "at": "2026-12-02T10:00:00Z",
    }
    assert bot["last_message_pending"] is False


@pytest.mark.asyncio
async def test_a_turn_with_no_reply_shows_what_the_person_typed_not_what_they_quoted(client, bots_on):
    (bot,) = await _listed(client, _turn(
        user='<quote source="msg:1">The launch is Friday.</quote><reply>That is **wrong**.</reply>',
    ))
    assert bot["last_message"] == {"author": "user", "text": "That is wrong.", "at": "2026-12-02T10:00:00Z"}


@pytest.mark.asyncio
async def test_a_bot_whose_words_are_coming_says_so_and_one_with_none_yet_has_none(client, bots_on):
    (bot,) = await _listed(client, _bot_row(last_turn_at=None, last_message_pending=True))
    assert bot["last_message"] is None
    assert bot["last_message_pending"] is True


def test_the_list_reads_one_past_what_the_excerpt_reads():
    from src.server.services.automation_excerpt import EXCERPT_RAW_CHARS

    # One more character than the excerpt reads tells it a longer text was cut.
    assert bots_db._READ == EXCERPT_RAW_CHARS + 1


@pytest.mark.asyncio
async def test_a_reply_with_no_words_to_show_falls_back_to_what_the_person_typed(client, bots_on):
    (bot,) = await _listed(client, _turn(user="Show me the script.", reply="```python\nprint(1)\n```"))
    assert bot["last_message"]["author"] == "user"
    assert bot["last_message"]["text"] == "Show me the script."


@pytest.mark.asyncio
async def test_what_the_person_typed_after_a_long_quote_is_theirs(client, bots_on):
    quote = "The launch is Friday. " * 600
    (bot,) = await _listed(client, _turn(
        user=f'<quote source="msg:1">{quote}</quote><reply>That is wrong.</reply>',
    ))
    assert bot["last_message"]["text"] == "That is wrong."


# Workspace bots on GET /bots: each of a shared workspace the caller reaches is
# listed with their own, its workspace beside it and its conversation read as
# a shared thread.

HOLDER = "shared-5f193e9b-ead2-45b8-8b78-d5b8c2668cc6"
SHARED_ID = "33333333-3333-4333-8333-333333333333"
SHARED_THREAD = "66666666-6666-4666-8666-666666666666"
WORKSPACE = "77777777-7777-4777-8777-777777777777"


def _shared_row(**overrides):
    return _bot_row(**{
        "bot_id": SHARED_ID, "user_id": HOLDER, "name": "Desk", "handle": "desk",
        "reach": "workspace", "workspace_id": WORKSPACE, "created_by": None,
        "thread_id": SHARED_THREAD,
        "conversation": _conversation(conversation_thread_id=SHARED_THREAD, bot_id=SHARED_ID),
        **overrides,
    })


@pytest.mark.asyncio
async def test_a_workspace_bot_is_listed_with_its_workspace_and_its_conversation_shared(client, bots_on):
    shared = _shared_row(shared={
        "workspace_id": WORKSPACE, "workspace_name": "Semis", "may_edit": False,
    })
    senders = {SHARED_THREAD: {
        "created_by": None, "last_sender": "u-cy", "last_sender_name": "Cy",
        "shared_with_workspace": True, "others_sent": True,
    }}
    seated = AsyncMock(side_effect=lambda _u, rows: [{**r, "seats": []} for r in rows])
    with (
        patch(f"{SERVICE}.list_bots", new=AsyncMock(return_value=[shared, _bot_row()])),
        patch("src.server.services.bots.seats.with_seats", seated),
        patch(
            "src.server.services.shared_workspaces.viewer.thread_senders",
            AsyncMock(return_value=senders),
        ),
    ):
        response = await client.get("/api/v1/bots")
    shared_out, own = response.json()["bots"]
    # Only the caller's own bots are read for seats: a workspace bot sits nowhere.
    assert [r["bot_id"] for r in seated.await_args.args[1]] == [BOT_ID]
    assert shared_out["shared"] == {
        "workspace_id": WORKSPACE, "workspace_name": "Semis", "may_edit": False,
    }
    assert shared_out["seats"] == []
    assert shared_out["conversation"]["shared"] == {
        "created_by": None,
        "last_sender": {"user_id": "u-cy", "name": "Cy"},
        "shared_with_workspace": True,
        "others_sent": True,
    }
    assert own["shared"] is None and own["conversation"].get("shared") is None


@pytest.mark.asyncio
async def test_a_computers_token_lists_no_workspace_bots(client, bots_on):
    """A computer's token never reaches a workspace bot's threads, so the
    list it reads leaves workspace bots off."""
    from src.server.dependencies import principal as principal_mod
    from src.server.dependencies.principal import Principal

    client._transport.app.dependency_overrides[principal_mod._READ] = lambda: Principal(
        USER, "computer", computer_id="c-1"
    )
    listed = AsyncMock(return_value=[_bot_row()])
    with (
        patch(f"{SERVICE}.list_bots", new=listed),
        patch("src.server.services.bots.seats.with_seats", AsyncMock(side_effect=lambda _u, rows: rows)),
    ):
        response = await client.get("/api/v1/bots")
    assert response.status_code == 200
    listed.assert_awaited_once_with(USER, workspace_bots=False)


def _viewer(editable: set[str]):
    """A stand-in for the caller's viewer: edits the bots whose id is in ``editable``."""
    viewer = MagicMock()
    viewer.org_id = "org-1"
    viewer.seat.team_ids = ("t2", "t1")
    viewer.may_edit = AsyncMock(side_effect=lambda bot: bot["bot_id"] in editable)
    return viewer


def _home(workspace_id: str = WORKSPACE, **overrides):
    return {
        "workspace_id": workspace_id, "workspace_name": "Semis",
        "row": None, **overrides,
    }


@pytest.mark.asyncio
async def test_the_list_reads_the_workspace_bots_the_caller_reaches_and_who_may_edit_them():
    from src.server.services.bots import service

    rows = [
        _shared_row(shared=_home()),
        _shared_row(
            bot_id="b-2", user_id="shared-two", workspace_id="ws-2", created_by=USER,
            shared=_home("ws-2", workspace_name="Acme"),
        ),
        _bot_row(),
    ]
    read = AsyncMock(return_value=rows)
    viewer = _viewer({"b-2"})
    with (
        patch("src.server.services.bots.shared_rights.audience_of", AsyncMock(return_value=viewer)),
        patch.object(service.bots_db, "list_bots", read),
    ):
        listed = await service.list_bots(USER)
    assert read.await_args.kwargs == {"shared": bots_db.SharedReach("org-1", ("t1", "t2"))}
    # Editing is asked of the viewer for each workspace bot, never for the caller's own.
    assert [c.args[0]["bot_id"] for c in viewer.may_edit.await_args_list] == [SHARED_ID, "b-2"]
    assert [r.get("shared") for r in listed] == [
        {"workspace_id": WORKSPACE, "workspace_name": "Semis", "may_edit": False},
        {"workspace_id": "ws-2", "workspace_name": "Acme", "may_edit": True},
        None,
    ]


@pytest.mark.asyncio
async def test_with_workspace_bots_off_the_list_reads_none():
    from src.server.services.bots import service

    audience = AsyncMock(return_value=_viewer(set()))
    read = AsyncMock(return_value=[_bot_row()])
    with (
        patch("src.server.services.bots.shared_rights.audience_of", audience),
        patch.object(service.bots_db, "list_bots", read),
    ):
        listed = await service.list_bots(USER, workspace_bots=False)
    audience.assert_not_awaited()
    assert read.await_args.kwargs == {"shared": None}
    assert [r.get("shared") for r in listed] == [None]


@pytest.mark.asyncio
@pytest.mark.parametrize("audience", [None, "unknown"])
async def test_with_no_organization_or_an_account_unread_the_list_is_the_callers_own(audience):
    from src.server.services import account
    from src.server.services.bots import service

    found = AsyncMock(side_effect=account.AccountUnknown()) if audience else AsyncMock(return_value=None)
    read = AsyncMock(return_value=[_bot_row()])
    with (
        patch("src.server.services.bots.shared_rights.audience_of", found),
        patch.object(service.bots_db, "list_bots", read),
    ):
        listed = await service.list_bots(USER)
    assert read.await_args.kwargs == {"shared": None}
    assert [r.get("shared") for r in listed] == [None]


@pytest.mark.asyncio
async def test_the_usage_of_a_bot_that_is_not_the_callers_is_a_404(client, bots_on):
    threads = AsyncMock(return_value=None)
    with patch.object(bots_db, "usage_threads", threads):
        resp = await client.get(f"/api/v1/bots/{BOT_ID}/usage")

    assert resp.status_code == 404
    threads.assert_awaited_once_with(BOT_ID, USER)


@pytest.mark.asyncio
@pytest.mark.parametrize("asked", ["sort=name", "limit=0", "limit=1001"])
async def test_an_order_or_limit_of_a_bots_usage_out_of_range_is_refused(client, bots_on, asked):
    resp = await client.get(f"/api/v1/bots/{BOT_ID}/usage?{asked}")

    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_a_bots_usage_names_a_hundred_threads_and_more_when_asked(client, bots_on):
    from src.server.models.thread_usage import ThreadUsageTokens, ThreadUsageTools, UsageTotals
    from src.server.services import thread_usage

    born = datetime(2026, 1, 1, tzinfo=timezone.utc)
    threads = [
        {"thread_id": f"t{i}", "title": None, "created_at": born + timedelta(hours=i),
         "is_conversation": False, "can_open": True}
        for i in range(102)
    ]
    totals = UsageTotals(
        tokens=ThreadUsageTokens(input=0, cached=0, cache_write=0, output=0, total=0),
        charged_credits=0, model_credits=0, list_value_usd=0, credits_per_usd=1, models=[],
        tools=ThreadUsageTools(charged_credits=0, services=[]), data_calls=[], computers=[],
    )
    with (
        patch.object(bots_db, "usage_threads",
                     AsyncMock(return_value=bots_db.BotUsageThreads("Mira", threads, []))),
        patch.object(thread_usage, "_read", AsyncMock(return_value=(totals, {"threads": []}))),
    ):
        usual = (await client.get(f"/api/v1/bots/{BOT_ID}/usage")).json()["handed_off"]
        more = (await client.get(f"/api/v1/bots/{BOT_ID}/usage?sort=recent&limit=1000")).json()["handed_off"]

    assert (len(usual["threads"]), usual["thread_count"]) == (100, 102)
    # Never used, so by when they were made.
    assert [t["thread_id"] for t in more["threads"]] == [f"t{i}" for i in reversed(range(102))]


@pytest.mark.asyncio
async def test_a_bots_threads_are_ordered_by_either_time_and_nothing_else(client, bots_on):
    reads = AsyncMock(return_value=([], 0))
    path = f"/api/v1/bots/{BOT_ID}/threads"
    with patch(f"{SERVICE}.bot_work_threads", new=reads):
        assert (await client.get(path)).status_code == 200
        assert reads.await_args.kwargs["sort_by"] == "created_at"
        assert (await client.get(path, params={"sort_by": "updated_at"})).status_code == 200
        assert reads.await_args.kwargs["sort_by"] == "updated_at"
        assert (await client.get(path, params={"sort_by": "title"})).status_code == 422
