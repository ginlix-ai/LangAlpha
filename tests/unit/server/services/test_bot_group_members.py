"""Who ``la groups members`` says is in a group chat
(``thread_posts.bot_reads.chat_members``): the people who can open it, as
far as they can be named, and the bots seated there. The database, the
account reads and the auth service's rosters are mocked."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from src.server.contracts.group_chat import GroupBot
from src.server.database import shared_workspaces as shared_db
from src.server.database import thread_posts as posts_db
from src.server.database.shared_workspaces import SharedRow
from src.server.services import account
from src.server.services.account_contract import Team
from src.server.services.shared_workspaces import teams
from src.server.services.shared_workspaces.access import Seat
from src.server.services.shared_workspaces.turn import short_id
from src.server.services.thread_handles import HandledThread
from src.server.services.thread_posts import bot_reads
from src.server.services.thread_posts.bot_reach import Unreached

THREAD = "11111111-1111-4111-8111-111111111111"
WS = "99999999-9999-4999-8999-999999999999"
ORG = "org-1"
ALAN, BO, CY, DEE, EVE = "u-alan", "u-bo", "u-cy", "u-dee", "u-eve"
BOT = GroupBot("b-ada", ALAN)
FOUND = HandledThread(thread_id=THREAD, workspace_id=WS, handle="tsmc-4821", title="TSMC")
CHAT_LINE = 'group:tsmc-4821 "TSMC capex" in the "Semis coverage" shared workspace'


def label(user_id: str, name: str) -> str:
    return f"{name} ({short_id(user_id)})"


def _row(everyone: bool = False, **more) -> SharedRow:
    return SharedRow(
        workspace_id=WS, holder_id="h-1", org_id=ORG, everyone=everyone, created_by=ALAN,
        share_out="members", **more,
    )


def _member(user_id: str, name: str, role: str = "member") -> dict:
    return {"user_id": user_id, "name": name, "role": role}


def _writer(user_id: str, name: str, kind: str = "member") -> dict:
    return {"thread_id": THREAD, "author_kind": kind, "user_id": user_id, "user_name": name}


def _bot(bot_id: str, name: str, handle: str, owner: str, owner_name: str, place: str) -> dict:
    return {
        "bot_id": bot_id, "bot_name": name, "bot_handle": handle, "owner_id": owner,
        "owner_name": owner_name, "place": place,
    }


BOTS = [
    _bot("b-ada", "Ada", "ada", ALAN, "Alan Archer", "workspace"),
    _bot("b-rex", "Rex", "rex", BO, "Bo Bell", "chats"),
]


@pytest.fixture
def db():
    """A chat the bot may read, on a workspace that lists Alan (a manager),
    Bo and Cy, where Cy has left the organization; Bo and Eve have posted,
    and two bots sit."""
    inactive: set[str] = {CY}
    mocks = SimpleNamespace(
        row=AsyncMock(return_value=_row()),
        members=AsyncMock(
            return_value=[
                _member(ALAN, "Alan Archer", "manager"), _member(BO, "Bo Bell"), _member(CY, "Cy Chen"),
            ]
        ),
        writers=AsyncMock(
            return_value=[
                _writer(EVE, "Eve Ito"), _writer(ALAN, "Alan Archer", "bot"), _writer(BO, "Bo Bell"),
            ]
        ),
        bots=AsyncMock(return_value=BOTS),
        roster=AsyncMock(side_effect=teams.RosterUnavailable("down")),
        active=AsyncMock(side_effect=lambda user, org: user not in inactive),
        may=AsyncMock(return_value=None),
        seat=AsyncMock(return_value=Seat(ORG, (Team("t-1", "Semis desk", "member"),))),
        inactive=inactive,
    )
    with (
        patch("src.server.services.thread_handles.resolve", AsyncMock(return_value=FOUND)),
        patch("src.server.services.thread_posts.service.bot_may_read", mocks.may),
        patch.object(
            bot_reads, "get_thread_auth_meta",
            AsyncMock(return_value={"workspace_id": WS, "user_id": "h-1", "group_chat": True}),
        ),
        patch(
            "src.server.database.agent_messages.read_thread",
            AsyncMock(return_value={"title": "TSMC capex", "workspace_name": "Semis coverage"}),
        ),
        patch.object(shared_db, "get_shared_workspace", mocks.row),
        patch.object(shared_db, "list_members", mocks.members),
        patch.object(posts_db, "writers", mocks.writers),
        patch("src.server.services.bots.seats.seated_bots", mocks.bots),
        patch.object(teams, "read_roster", mocks.roster),
        patch.object(account, "active_in", mocks.active),
        patch("src.server.services.shared_workspaces.access.caller_seat", mocks.seat),
    ):
        yield mocks


@pytest.mark.asyncio
async def test_a_listed_workspace_names_its_people_and_its_bots(db):
    """The listed members still in the organization, each once however many
    ways they reach it, the bot's own user marked; someone who posted but no
    longer reaches it is left out; each bot by whose it is and its seat."""
    got = await bot_reads.chat_members(BOT, "group:tsmc-4821")
    assert got["text"] == "\n".join(
        [
            CHAT_LINE,
            "People: 2",
            f"  {label(ALAN, 'Alan Archer')}: manager, your user",
            f"  {label(BO, 'Bo Bell')}: has posted",
            "Bots: 2",
            f"  Ada (@ada), bot of {label(ALAN, 'Alan Archer')}: you, added to the whole workspace",
            f"  Rex (@rex), bot of {label(BO, 'Bo Bell')}: added to this chat",
        ]
    )
    assert got["complete"] is True
    assert [b["you"] for b in got["bots"]] == [True, False]
    assert [b["place"] for b in got["bots"]] == ["workspace", "chat"]
    db.bots.assert_awaited_once_with(WS, ALAN, THREAD)
    db.may.assert_awaited_once_with("b-ada", ALAN, THREAD, caller=None)
    # Nobody outside the list is asked after where nobody outside it reaches.
    assert {c.args[0] for c in db.active.await_args_list} == {ALAN, BO, CY}


@pytest.mark.asyncio
async def test_a_workspace_open_to_everyone_names_who_it_can_and_says_so(db):
    """Anyone in the organization can open it, so someone who posted there
    and is still in it is named, once, and the list says it is not all."""
    db.row.return_value = _row(everyone=True)
    db.members.return_value = [_member(ALAN, "Alan Archer", "manager")]
    db.writers.return_value = [_writer(EVE, "Eve Ito"), _writer(EVE, "Eve Ito"), _writer(DEE, "Dee Diaz")]
    db.inactive.add(DEE)
    got = await bot_reads.chat_members(BOT, "tsmc-4821")
    lines = got["text"].split("\n")
    assert lines[1:5] == [
        "People: 3 named; anyone else in the organization can open it too",
        f"  {label(ALAN, 'Alan Archer')}: manager, your user",
        f"  {label(BO, 'Bo Bell')}",
        f"  {label(EVE, 'Eve Ito')}: has posted",
    ]
    assert got["complete"] is False


@pytest.mark.asyncio
async def test_a_teams_people_come_from_its_roster(db):
    """The team's active people are named, its admins as managers, each
    once with the listed members."""
    db.row.return_value = _row(team_ids=("t-1",))
    db.roster.side_effect = None
    db.roster.return_value = teams.Roster(
        "t-1", "Semis desk", ORG,
        (
            teams.RosterMember(BO, "Bo Bell", None, "admin", True),
            teams.RosterMember(DEE, "Dee Diaz", None, "member", True),
            teams.RosterMember(EVE, "Eve Ito", None, "member", False),
        ),
    )
    got = await bot_reads.chat_members(BOT, "group:tsmc-4821")
    lines = got["text"].split("\n")
    assert lines[1:5] == [
        "People: 3",
        f"  {label(ALAN, 'Alan Archer')}: manager, your user",
        f"  {label(BO, 'Bo Bell')}: manager, has posted",
        f"  {label(DEE, 'Dee Diaz')}",
    ]
    db.roster.assert_awaited_once_with("t-1", ORG)
    assert got["complete"] is True


@pytest.mark.asyncio
async def test_a_team_whose_roster_cannot_be_read_is_named_instead(db):
    """With no roster, the team is named from the bot's user's own account,
    and whoever posted and is still in the organization may be in it."""
    db.row.return_value = _row(team_ids=("t-1",))
    got = await bot_reads.chat_members(BOT, "group:tsmc-4821")
    lines = got["text"].split("\n")
    assert lines[1] == (
        'People: 3 named; the members of team "Semis desk" can open it too, and could not be '
        "listed now"
    )
    assert f"  {label(EVE, 'Eve Ito')}: has posted" in lines
    assert got["complete"] is False


@pytest.mark.asyncio
async def test_a_team_the_user_is_not_in_is_not_named(db):
    db.row.return_value = _row(team_ids=("t-2",))
    got = await bot_reads.chat_members(BOT, "group:tsmc-4821")
    assert got["text"].split("\n")[1].startswith(
        "People: 3 named; the members of the team it names can open it too"
    )


@pytest.mark.asyncio
async def test_the_bots_user_is_named_where_nothing_else_lists_them(db):
    """The bot's user reaches the chat (its seat counts), listed or not."""
    db.members.return_value = [_member(BO, "Bo Bell")]
    db.bots.return_value = BOTS[1:]
    got = await bot_reads.chat_members(BOT, "group:tsmc-4821")
    assert got["text"].split("\n")[1:4] == [
        "People: 2",
        f"  {label(BO, 'Bo Bell')}: has posted",
        f"  {label(ALAN, 'Member')}: your user",
    ]


@pytest.mark.asyncio
async def test_a_long_list_names_the_first_and_counts_the_rest(db):
    db.members.return_value = [_member(f"u-{n}", f"P{n}") for n in range(bot_reads.PEOPLE + 4)]
    got = await bot_reads.chat_members(BOT, "group:tsmc-4821")
    lines = got["text"].split("\n")
    assert lines[1] == f"People: {bot_reads.PEOPLE + 6}"
    assert "  6 more not listed" in lines
    # The JSON names the same first ones the text does, and counts them all.
    assert len(got["people"]) == bot_reads.PEOPLE
    assert got["people_count"] == bot_reads.PEOPLE + 6
    assert [p["label"] for p in got["people"]] == [line.strip() for line in lines[2:2 + bot_reads.PEOPLE]]


@pytest.mark.asyncio
async def test_each_persons_account_is_read_once_in_one_batch(db):
    """The listed members and the other posters are asked after together,
    each once however many ways they appear, and nobody a roster or a seat
    already names is asked."""
    db.row.return_value = _row(everyone=True)
    db.writers.return_value = [
        _writer(EVE, "Eve Ito"), _writer(EVE, "Eve Ito"), _writer(BO, "Bo Bell"),
        _writer(CY, "Cy Chen"), _writer(DEE, "Dee Diaz"),
    ]
    db.inactive.add(DEE)
    got = await bot_reads.chat_members(BOT, "group:tsmc-4821")
    asked = [c.args[0] for c in db.active.await_args_list]
    assert sorted(asked) == sorted({ALAN, BO, CY, EVE, DEE})
    lines = got["text"].split("\n")
    # Cy left the organization: listed and a poster, read once, named nowhere.
    assert not any(short_id(CY) in line for line in lines)
    assert f"  {label(EVE, 'Eve Ito')}: has posted" in lines
    assert not any(short_id(DEE) in line for line in lines)


@pytest.mark.asyncio
async def test_a_chat_the_bot_may_not_read_is_refused_before_anything_is_read(db):
    db.may.return_value = "not_called"
    with pytest.raises(Unreached) as e:
        await bot_reads.chat_members(BOT, "group:tsmc-4821")
    assert e.value.code == "not_called"
    db.members.assert_not_awaited()
    db.bots.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("chat", ["", "  ", None])
async def test_members_need_a_chat(db, chat):
    with pytest.raises(Unreached) as e:
        await bot_reads.chat_members(BOT, chat)
    assert e.value.code == "invalid_request"
    assert "`la groups list` shows yours" in e.value.message
