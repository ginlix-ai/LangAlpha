"""When a bot's seat in a shared workspace counts (``services/bots/seats.py``):
only while its owner reaches the workspace by their account now, its
managers let members bring their bots, and a chat's seat only while that
thread is in the workspace and shared with it. A seat is never cleaned up
when one stops holding, and an outage seats no one."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from src.server.database.shared_workspaces import SharedRow
from src.server.services import account
from src.server.services.account_contract import Team
from src.server.services.bots import seats
from src.server.services.shared_workspaces import access

ORG = "org-1"
BOT = "11111111-1111-4111-8111-111111111111"
WS = "22222222-2222-4222-8222-222222222222"
THREAD = "33333333-3333-4333-8333-333333333333"
OTHER_THREAD = "44444444-4444-4444-8444-444444444444"
LISTED = SharedRow("ws-listed", "shared-1", ORG, False, "u-a", "members")
TEAMED = SharedRow("ws-team", "shared-2", ORG, False, "u-a", "members", team_ids=("t-1",))
#: Shared with two teams: an owner in either reaches it.
TEAMS = SharedRow("ws-teams", "shared-4", ORG, False, "u-a", "members", team_ids=("t-0", "t-1"))
OPEN = SharedRow("ws-open", "shared-3", ORG, True, "u-a", "members")


def _seat(owner: str, shared: SharedRow, role=None, *, thread=None, chat_open=True) -> dict:
    return {
        "owner_id": owner, "bot_id": f"bot-{owner}", "shared": shared, "owner_role": role,
        "thread_id": thread, "chat_open": chat_open,
    }


@pytest.mark.asyncio
async def test_a_seat_counts_only_while_its_owner_reaches_the_workspace():
    places = {
        "listed": access.Seat(ORG),
        "in-team": access.Seat(ORG, (Team("t-1", "Semis", "member"),)),
        "elsewhere": access.Seat("org-2"),
        "no-team": access.Seat(ORG),
        "gone": None,
    }

    async def caller_seat(user_id):
        if user_id == "unknown":
            raise account.AccountUnknown()
        return places[user_id]

    found = [
        _seat("listed", LISTED, "member"),
        _seat("in-team", TEAMED),
        _seat("in-team", TEAMS),
        _seat("no-team", TEAMED),
        _seat("no-team", TEAMS),
        _seat("elsewhere", OPEN),
        _seat("gone", OPEN),
        _seat("unknown", OPEN),
        _seat("no-team", OPEN),
    ]
    with (
        patch.object(access, "caller_seat", caller_seat),
        patch.object(seats, "user_feature_enabled", AsyncMock(return_value=True)),
    ):
        kept = await seats.counting(found)

    assert [(s["owner_id"], s["shared"].workspace_id) for s in kept] == [
        ("listed", "ws-listed"), ("in-team", "ws-team"), ("in-team", "ws-teams"),
        ("no-team", "ws-open"),
    ]


@pytest.mark.asyncio
async def test_with_the_feature_off_for_its_owner_no_seat_counts():
    with (
        patch.object(access, "caller_seat", AsyncMock(return_value=access.Seat(ORG))),
        patch.object(seats, "user_feature_enabled", AsyncMock(return_value=False)),
        patch.object(seats.seats_db, "seats_of_owner", AsyncMock()) as read,
    ):
        assert await seats.counting([_seat("u-a", OPEN)]) == []
        assert await seats.bot_seats("u-a", ["b-1"]) == {"b-1": []}
    read.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_job_that_retries_hears_an_outage_as_one():
    """A mention or a fallback answer is retried, not dropped, while its bot's
    owner's account cannot be read; a request still reads it as no seat."""
    with (
        patch.object(seats, "is_feature_enabled_system", return_value=True),
        patch.object(access, "caller_seat", AsyncMock(side_effect=account.AccountUnknown())),
        patch.object(seats.seats_db, "seat_for_thread", AsyncMock(return_value=_seat("u-a", OPEN))),
    ):
        assert await seats.seat_counts(BOT, WS, THREAD) is None
        with pytest.raises(account.AccountUnknown):
            await seats.seat_counts(BOT, WS, THREAD, unknown_raises=True)


@pytest.mark.asyncio
async def test_a_suspended_owner_seats_no_bot_even_for_a_job_that_retries():
    suspended = account.AccountSuspended(status_code=403, detail={"message": "suspended"})
    with patch.object(access, "caller_seat", AsyncMock(side_effect=suspended)):
        assert await seats.seat_of("u-a", unknown_raises=True) is None


def test_reading_asks_the_deployment_alone():
    with patch.object(seats, "is_feature_enabled_system", return_value=True) as on:
        assert seats.may_read() is True
    on.assert_called_once_with("bots_in_shared_workspaces")


@pytest.mark.asyncio
async def test_with_the_feature_off_no_seat_is_read():
    """Off for the deployment, every bot reads as seated nowhere, and no
    seat or account is asked for it."""
    with (
        patch.object(seats, "is_feature_enabled_system", return_value=False),
        patch.object(seats.seats_db, "seat_for_thread", AsyncMock()) as one,
        patch.object(seats.seats_db, "seats_of_bot", AsyncMock()) as of_bot,
        patch.object(seats.seats_db, "seats_of_owner", AsyncMock()) as of_owner,
        patch.object(access, "caller_seat", AsyncMock()) as account_read,
    ):
        assert await seats.seat_counts(BOT, WS, THREAD) is None
        assert await seats.counting_seats_of_bot("u-a", BOT) == []
        assert await seats.has_counting_seat("u-a", BOT) is False
        assert await seats.bot_seats("u-a", [BOT]) == {BOT: []}
    for read in (one, of_bot, of_owner, account_read):
        read.assert_not_awaited()


# -- the chat-open rule and the managers' switch ------------------------------


@pytest.fixture
def owners_reach():
    """Every owner reaches every workspace of ORG, with the feature on."""
    with (
        patch.object(seats, "is_feature_enabled_system", return_value=True),
        patch.object(access, "caller_seat", AsyncMock(return_value=access.Seat(ORG))),
        patch.object(seats, "user_feature_enabled", AsyncMock(return_value=True)),
    ):
        yield


@pytest.mark.asyncio
async def test_a_chat_seat_counts_only_while_its_thread_is_shared_with_the_workspace(owners_reach):
    """Made private again, or moved to another workspace, the thread's seat
    stops counting, and its row stays: shared with it again, it counts."""
    whole = _seat("u-a", OPEN)
    chat = _seat("u-b", OPEN, thread=THREAD)
    closed = {**chat, "chat_open": False}

    assert await seats.counting([whole, chat]) == [whole, chat]
    assert await seats.counting([whole, closed]) == [whole]
    assert await seats.counting([chat]) == [chat]


@pytest.mark.asyncio
async def test_with_members_bots_off_no_seat_counts_anywhere(owners_reach):
    """The switch off seats no bot for every reader: the post's check, the
    owner's own list, the bot's group chats and the workspace's list."""
    off = replace(OPEN, workspace_id=WS, member_bots=False)
    whole = {**_seat("u-a", off), "bot_id": BOT, "workspace_id": WS}
    chat = {**whole, "thread_id": THREAD}
    with (
        patch.object(seats.seats_db, "seat_for_thread", AsyncMock(return_value=whole)),
        patch.object(seats.seats_db, "seats_of_bot", AsyncMock(return_value=[whole, chat])),
        patch.object(seats.seats_db, "seats_of_owner", AsyncMock(return_value=[whole, chat])),
        patch.object(seats.seats_db, "seats_on_workspace", AsyncMock(return_value=[whole, chat])),
        patch.object(
            seats, "_reached_shared", AsyncMock(return_value=access.SharedAccess(off, "u-a", "member"))
        ),
    ):
        assert await seats.seat_counts(BOT, WS, THREAD) is None
        assert await seats.has_counting_seat("u-a", BOT) is False
        assert await seats.counting_seats_of_bot("u-a", BOT) == []
        assert await seats.bot_seats("u-a", [BOT]) == {BOT: []}
        assert await seats.workspace_bots("u-a", WS) == (False, [])


@pytest.mark.asyncio
async def test_a_seat_counts_for_the_thread_it_was_read_for(owners_reach):
    """The seat read is the one covering the thread: the whole workspace's,
    or that thread's own."""
    chat = {**_seat("u-a", OPEN, thread=THREAD), "bot_id": BOT}
    with patch.object(seats.seats_db, "seat_for_thread", AsyncMock(return_value=chat)) as read:
        assert await seats.seat_counts(BOT, WS, THREAD) is chat
        assert await seats.seat_counts(BOT, WS, "not-a-thread") is None
    read.assert_awaited_once_with(BOT, WS, THREAD)


T0 = datetime(2026, 12, 15, 9, 0, tzinfo=timezone.utc)


def _row(bot: str, owner: str, *, thread=None, title=None, minutes=0, chat_open=True) -> dict:
    """A ``seats_db`` row as ``_SEAT_SELECT`` reads it."""
    shared = replace(LISTED, workspace_id=WS)
    return {
        "workspace_id": WS, "workspace_name": "Semis desk", "shared": shared,
        "bot_id": bot, "thread_id": thread, "added_at": T0 + timedelta(minutes=minutes),
        "thread_title": title, "chat_open": chat_open, "bot_name": bot.title(),
        "bot_handle": bot, "owner_id": owner, "owner_name": owner.title(),
        "owner_role": "member",
    }


@pytest.mark.asyncio
async def test_a_bots_places_are_one_per_workspace(owners_reach):
    """A bot on the whole workspace lists no chats; one in chats lists those
    that count, oldest first, and its place dates from its oldest seat."""
    rows = [
        _row("mira", "u-a", minutes=5),
        _row("lex", "u-a", thread=THREAD, title="Orchid", minutes=2),
        _row("lex", "u-a", thread=OTHER_THREAD, title="Capex", minutes=7),
        _row("lex", "u-a", thread="t-moved", title="Moved", minutes=1, chat_open=False),
    ]
    with patch.object(seats.seats_db, "seats_of_owner", AsyncMock(return_value=rows)):
        got = await seats.bot_seats("u-a", ["mira", "lex", "idle"])

    assert got["idle"] == []
    assert got["mira"] == [{
        "workspace_id": WS, "workspace_name": "Semis desk", "added_at": T0 + timedelta(minutes=5),
        "place": "workspace", "chats": [],
    }]
    (lex,) = got["lex"]
    assert (lex["place"], lex["added_at"]) == ("chats", T0 + timedelta(minutes=2))
    assert lex["chats"] == [
        {"thread_id": THREAD, "title": "Orchid", "added_at": T0 + timedelta(minutes=2)},
        {"thread_id": OTHER_THREAD, "title": "Capex", "added_at": T0 + timedelta(minutes=7)},
    ]


@pytest.fixture
def desk(owners_reach):
    """The caller reaches the desk and every thread of it."""
    shared = access.SharedAccess(replace(LISTED, workspace_id=WS), "u-a", "member")
    with (
        patch.object(seats, "_reached_shared", AsyncMock(return_value=shared)),
        patch.object(seats, "get_thread_auth_meta", AsyncMock(return_value={"workspace_id": WS, "group_chat": True})) as meta,
        patch.object(access, "thread_access", AsyncMock()) as reach,
    ):
        yield meta, reach


@pytest.mark.asyncio
async def test_a_workspaces_bots_say_where_each_sits(desk):
    """One entry per bot, oldest seat first: ``workspace`` with no chats
    counted, or ``chats`` with how many count; with a thread, only the bots
    whose seat covers it."""
    rows = [
        _row("mira", "u-b", minutes=5),
        _row("lex", "u-a", thread=THREAD, minutes=2),
        _row("lex", "u-a", thread=OTHER_THREAD, minutes=1),
        _row("lex", "u-a", thread="t-private", minutes=0, chat_open=False),
        _row("ivy", "u-b", thread=OTHER_THREAD, minutes=9),
    ]
    with patch.object(seats.seats_db, "seats_on_workspace", AsyncMock(return_value=rows)):
        allowed, every = await seats.workspace_bots("u-a", WS)
        _, here = await seats.workspace_bots("u-a", WS, THREAD)

    assert allowed is True
    assert [(b["bot_id"], b["place"], b["chat_count"], b["mine"]) for b in every] == [
        ("lex", "chats", 2, True), ("mira", "workspace", 0, False), ("ivy", "chats", 1, False),
    ]
    assert every[0]["added_at"] == T0 + timedelta(minutes=1)
    assert not {"thread_id", "thread_title", "chat_open"} & every[0].keys()
    assert [b["bot_id"] for b in here] == ["lex", "mira"]


@pytest.mark.asyncio
async def test_a_thread_that_is_no_group_chat_has_no_bots_to_call(desk):
    """Bots are called in group chats alone, so the agent's own threads list none."""
    desk[0].return_value = {"workspace_id": WS, "group_chat": False}
    with patch.object(seats.seats_db, "seats_on_workspace", AsyncMock()) as read:
        allowed, here = await seats.workspace_bots("u-a", WS, THREAD)
    assert (allowed, here) == (True, [])
    read.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("meta", [None, {"workspace_id": "another-workspace"}])
async def test_a_thread_not_of_the_workspace_is_no_thread(desk, meta):
    desk[0].return_value = meta
    with patch.object(seats.seats_db, "seats_on_workspace", AsyncMock()) as read:
        with pytest.raises(HTTPException) as refused:
            await seats.workspace_bots("u-a", WS, THREAD)
    assert (refused.value.status_code, refused.value.detail) == (404, "Thread not found")
    read.assert_not_awaited()
    desk[1].assert_not_awaited()


@pytest.mark.asyncio
async def test_a_thread_the_caller_cannot_open_answers_as_the_thread_check_does(desk):
    desk[1].side_effect = HTTPException(status_code=404, detail="Thread not found")
    with pytest.raises(HTTPException) as refused:
        await seats.workspace_bots("u-a", WS, THREAD)
    assert refused.value.status_code == 404
    desk[1].assert_awaited_once_with(THREAD, "u-a", meta={"workspace_id": WS, "group_chat": True})


@pytest.fixture
def seating():
    """The caller owns the bot and reaches the desk, its switch on."""
    shared = access.SharedAccess(replace(LISTED, workspace_id=WS), "u-a", "member")
    with (
        patch.object(seats.bots_db, "has_bot", AsyncMock(return_value=True)),
        patch.object(seats, "_reached_shared", AsyncMock(return_value=shared)) as reached,
        patch.object(seats.seats_db, "place_bot", AsyncMock(return_value=True)) as place,
        patch.object(seats.bots_db, "get_bot", AsyncMock(return_value={"bot_id": BOT})),
        patch.object(seats, "with_seats", AsyncMock(side_effect=lambda _u, rows: rows)),
    ):
        yield reached, place


async def _refused(call) -> tuple[int, object]:
    with pytest.raises(HTTPException) as caught:
        await call
    detail = caught.value.detail
    return caught.value.status_code, detail["type"] if isinstance(detail, dict) else detail


@pytest.mark.asyncio
async def test_a_bot_is_placed_on_the_workspace_or_in_one_chat(seating):
    _, place = seating
    await seats.seat_bot("u-a", BOT, WS)
    await seats.seat_bot("u-a", BOT, WS, THREAD.upper())
    assert [c.args for c in place.await_args_list] == [
        (BOT, "u-a", WS, None), (BOT, "u-a", WS, THREAD),
    ]
    assert await _refused(seats.seat_bot("u-a", BOT, WS, "not-a-thread")) == (404, "Thread not found")
    assert place.await_count == 2


@pytest.mark.asyncio
async def test_seating_is_refused_while_members_bots_are_off(seating):
    reached, place = seating
    reached.return_value = access.SharedAccess(
        replace(LISTED, workspace_id=WS, member_bots=False), "u-a", "member"
    )
    assert await _refused(seats.seat_bot("u-a", BOT, WS, THREAD)) == (403, "member_bots_off")
    place.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "placed, refusal",
    [
        # Turned off between the read and the write.
        ("off", (403, "member_bots_off")),
        # Private, moved or no thread of the workspace.
        ("thread", (404, "Thread not found")),
        ("bot", (404, "bot_not_found")),
    ],
)
async def test_what_the_write_refuses_under_its_locks(seating, placed, refusal):
    seating[1].return_value = placed
    assert await _refused(seats.seat_bot("u-a", BOT, WS, THREAD)) == refusal


@pytest.mark.asyncio
async def test_unseating_takes_out_the_whole_place_or_one_chat():
    with (
        patch.object(seats.bots_db, "has_bot", AsyncMock(return_value=True)),
        patch.object(seats.seats_db, "remove_seats", AsyncMock(return_value=1)) as remove,
    ):
        await seats.unseat_bot("u-a", BOT, WS)
        await seats.unseat_bot("u-a", BOT, WS, THREAD)
        # A thread id that names no thread has no seat to take out.
        await seats.unseat_bot("u-a", BOT, WS, "not-a-thread")
    assert [c.args for c in remove.await_args_list] == [(BOT, WS, None), (BOT, WS, THREAD)]


@pytest.mark.asyncio
async def test_a_bots_counting_seats_read_for_its_reach_raise_on_an_unread_account():
    """A call on a shared computer is refused on an outage, not told its
    seat is gone; every other reader still reads an outage as no seat."""
    whole = {**_seat("u-a", OPEN), "bot_id": BOT}
    with (
        patch.object(seats, "is_feature_enabled_system", return_value=True),
        patch.object(seats.seats_db, "seats_of_bot", AsyncMock(return_value=[whole])),
        patch.object(access, "caller_seat", AsyncMock(side_effect=account.AccountUnknown())),
        patch.object(seats, "user_feature_enabled", AsyncMock(return_value=True)),
    ):
        assert await seats.counting_seats_of_bot("u-a", BOT) == []
        with pytest.raises(account.AccountUnknown):
            await seats.counting_seats_of_bot("u-a", BOT, unknown_raises=True)
    with (
        patch.object(seats, "is_feature_enabled_system", return_value=True),
        patch.object(seats.seats_db, "seats_of_bot", AsyncMock(return_value=[whole])),
        patch.object(access, "caller_seat", AsyncMock(return_value=access.Seat(ORG))),
        patch.object(seats, "user_feature_enabled", AsyncMock(return_value=True)),
    ):
        assert await seats.counting_seats_of_bot("u-a", BOT, unknown_raises=True) == [whole]
