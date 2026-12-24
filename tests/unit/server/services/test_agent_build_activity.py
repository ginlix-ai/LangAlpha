"""The role's harness blocks are read before the build, and only for that role.

An empty mapping is a build without the block, so the analyst does no
database round trip on a workspace turn. A None value is a read that did not
answer, which the baseline retries next turn; the two must not collapse.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from src.server.services.agent_build import _read_harness_blocks

HOME = "a0000001-0000-4000-8000-000000000001"
SESSION = SimpleNamespace(computer_id="c-home")
ROSTER = [{"computer_id": "c-home"}, {"computer_id": "c-mac"}]


def _reads(activity="Recent threads, this one aside:", roster=ROSTER):
    read_roster = AsyncMock(
        side_effect=roster if isinstance(roster, Exception) else None,
        return_value=roster,
    )
    return (
        AsyncMock(return_value=activity),
        read_roster,
        patch("src.server.database.computer.get_computer_roster", read_roster),
    )


@pytest.mark.asyncio
async def test_the_analyst_reads_no_block():
    reader, roster, roster_patch = _reads()
    with patch("src.tools.secretary.activity.read_activity", reader), roster_patch:
        assert await _read_harness_blocks("u", SESSION, HOME, "t", None, "analyst") == ({}, None)
    reader.assert_not_awaited()
    roster.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_chief_of_staff_reads_activity_in_the_users_timezone():
    reader, _, roster_patch = _reads()
    turn = SimpleNamespace(tool_timezone="Asia/Shanghai")
    with patch("src.tools.secretary.activity.read_activity", reader), roster_patch:
        blocks, _ = await _read_harness_blocks("u", SESSION, HOME, "t", turn, "chief_of_staff")
    assert blocks == {"activity": "Recent threads, this one aside:"}
    reader.assert_awaited_once_with(
        "u", home_id=HOME, thread_id="t", timezone="Asia/Shanghai",
        computers=[{**c, "is_home": c["computer_id"] == "c-home"} for c in ROSTER],
    )


@pytest.mark.asyncio
async def test_activity_and_the_tools_read_one_roster():
    """A computer added or removed while the build reads must not leave
    ``<activity>`` naming a computer the tools take no argument for."""
    reader, roster, roster_patch = _reads()
    with patch("src.tools.secretary.activity.read_activity", reader), roster_patch:
        _, reach = await _read_harness_blocks("u", SESSION, HOME, "t", None, "chief_of_staff")
    assert reach is not None
    assert roster.await_count == 1
    assert [c["computer_id"] for c in reader.await_args.kwargs["computers"]] == [
        c["computer_id"] for c in ROSTER
    ]


@pytest.mark.asyncio
async def test_one_computer_gives_the_tools_no_reach():
    reader, _, roster_patch = _reads(roster=ROSTER[:1])
    with patch("src.tools.secretary.activity.read_activity", reader), roster_patch:
        _, reach = await _read_harness_blocks("u", SESSION, HOME, "t", None, "chief_of_staff")
    assert reach is None


@pytest.mark.asyncio
async def test_a_read_that_did_not_answer_stays_a_hole():
    """The block is kept with no text, so the baseline marks the epoch
    incomplete and the next turn reads again, instead of losing the block."""
    reader, _, roster_patch = _reads(activity=None)
    with patch("src.tools.secretary.activity.read_activity", reader), roster_patch:
        blocks, _ = await _read_harness_blocks("u", SESSION, HOME, "t", None, "chief_of_staff")
    assert blocks == {"activity": None}


@pytest.mark.asyncio
async def test_a_roster_that_did_not_answer_is_a_hole_and_no_reach():
    reader, _, roster_patch = _reads(roster=RuntimeError("db"))
    with patch("src.tools.secretary.activity.read_activity", reader), roster_patch:
        assert await _read_harness_blocks(
            "u", SESSION, HOME, "t", None, "chief_of_staff"
        ) == ({"activity": None}, None)
    reader.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_home_turn_in_its_stand_in_runs_on_the_cloud_computer_not_homes():
    """Home's machine can't be reached, so the turn runs on a cloud computer:
    the block says that is where the agent runs, and lists Home's machine as
    one of the others."""
    roster = [
        {"computer_id": "c-mac", "is_home": True},
        {"computer_id": "c-cloud", "is_home": False},
    ]
    reader, _, roster_patch = _reads(roster=roster)
    stand_in = SimpleNamespace(computer_id="c-cloud")
    with patch("src.tools.secretary.activity.read_activity", reader), roster_patch:
        await _read_harness_blocks("u", stand_in, HOME, "t", None, "chief_of_staff")
    assert reader.await_args.kwargs["computers"] == [
        {"computer_id": "c-mac", "is_home": False},
        {"computer_id": "c-cloud", "is_home": True},
    ]


# -- a seated bot's reach of the shared workspaces' computers -------------------

SHARED_ROW = {"computer_id": "c-semis", "name": "Semis desk", "user_id": "shared-h"}


def _seated(rows=(SHARED_ROW,)):
    from src.server.contracts.group_chat import GroupBot
    from src.server.services import computer_reach

    read = AsyncMock(return_value=list(rows))
    return (
        GroupBot("bot-1", "u"),
        read,
        patch.object(computer_reach.SeatedComputers, "__call__", read),
    )


@pytest.mark.asyncio
async def test_an_analyst_bot_reaches_its_shared_computers_and_no_roster_is_read():
    bot, read, seated_patch = _seated()
    reader, roster, roster_patch = _reads()
    with patch("src.tools.secretary.activity.read_activity", reader), roster_patch, seated_patch:
        blocks, reach = await _read_harness_blocks(
            "u", SESSION, HOME, "t", None, "analyst", None, bot
        )
    assert blocks == {}
    assert reach is not None and reach.user_computers is False
    read.assert_awaited_once()
    roster.assert_not_awaited()
    reader.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_chief_of_staff_bot_with_one_computer_reaches_its_shared_ones():
    bot, _, seated_patch = _seated()
    reader, _, roster_patch = _reads(roster=ROSTER[:1])
    with patch("src.tools.secretary.activity.read_activity", reader), roster_patch, seated_patch:
        _, reach = await _read_harness_blocks(
            "u", SESSION, HOME, "t", None, "chief_of_staff", None, bot
        )
    assert reach is not None and reach.user_computers is False


@pytest.mark.parametrize(
    "role, kwargs",
    [
        # No seat that counts: the turn is as it was.
        ("analyst", {"rows": ()}),
        # A bot's turn inside a shared workspace reaches nothing more.
        ("analyst", {"own_data": False}),
        # Another person's bot.
        ("analyst", {"owner": "u-other"}),
    ],
)
@pytest.mark.asyncio
async def test_no_reach_of_shared_computers_without_a_counting_seat_of_ones_own(role, kwargs):
    from src.server.contracts.group_chat import GroupBot

    bot, read, seated_patch = _seated(kwargs.get("rows", (SHARED_ROW,)))
    if "owner" in kwargs:
        bot = GroupBot("bot-1", kwargs["owner"])
    with seated_patch:
        _, reach = await _read_harness_blocks(
            "u", SESSION, HOME, "t", None, role, None, bot, kwargs.get("own_data", True)
        )
    assert reach is None


@pytest.mark.asyncio
async def test_a_seat_read_that_fails_leaves_the_turn_without_the_reach():
    bot, read, seated_patch = _seated()
    read.side_effect = RuntimeError("db down")
    with seated_patch:
        _, reach = await _read_harness_blocks("u", SESSION, HOME, "t", None, "analyst", None, bot)
    assert reach is None
