"""``la message agents`` (``services.agent_targets``): where ``message_agent``
reaches, as the text the command prints.

The reads are stubbed where the service imports them (the asking thread, the
bots it reaches, a page of the conversations it reaches, which handles name
their thread). Which bots and threads those reads return, and the page's
order, is the SQL's (``tests/integration/test_agent_targets_page_db.py``).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest

from src.server.database.home_workspace import get_home_workspace_id
from src.server.services import agent_targets as at
from src.server.services import message_targets as mt

USER = "11111111-1111-4111-8111-111111111111"
HOME = get_home_workspace_id(USER)
ASKER = "22222222-2222-4222-8222-222222222222"
WS = "33333333-3333-4333-8333-333333333333"
OTHER_WS = "44444444-4444-4444-4444-444444444444"
NOW = datetime(2026, 12, 19, 12, tzinfo=UTC)
HEAD = [at.INTRO, at.SEE_TARGETS]


def _thread(thread_id: str, workspace_id: str = WS, **extra) -> dict:
    return {
        "thread_id": thread_id,
        "title": "t",
        "archived_at": None,
        "workspace_id": workspace_id,
        "user_id": USER,
        "workspace_name": {WS: "Semis", OTHER_WS: "Rates"}.get(workspace_id, "Home"),
        "workspace_status": "active",
        "personal": True,
        **extra,
    }


def _bot(handle: str, thread_id: str, workspace_id: str = HOME, **extra) -> dict:
    return {
        "handle": handle,
        "name": handle.title(),
        "description": None,
        **_thread(thread_id, workspace_id, title=handle.title()),
        **extra,
    }


class _World:
    def __init__(self) -> None:
        self.asker: dict | None = _thread(ASKER)
        self.bots = AsyncMock(return_value=[])
        self.threads = AsyncMock(return_value=([], 0))
        self.reaching = AsyncMock(side_effect=lambda user, held: set(held))

    async def read_thread(self, thread_id: str) -> dict | None:
        return self.asker if thread_id == ASKER else None


@pytest.fixture
def world(monkeypatch) -> _World:
    state = _World()
    monkeypatch.setattr(mt, "_now", lambda: NOW.timestamp())
    monkeypatch.setattr(at.db, "read_thread", state.read_thread)
    monkeypatch.setattr(at.db, "read_reached_bots", state.bots)
    monkeypatch.setattr(at.db, "read_reached_page", state.threads)
    monkeypatch.setattr(at.thread_handles, "reaching", state.reaching)
    return state


def _sections(text: str) -> list[list[str]]:
    return [block.split("\n") for block in text.split("\n\n")]


@pytest.mark.asyncio
async def test_each_bot_says_where_it_works_and_what_it_does(world):
    """By @handle, name, where it lives and its description trimmed to one
    line."""
    world.bots.return_value = [
        _bot("otto", "t-otto", description="Watches the semis book.\nPosts a brief."),
        _bot("scout", "t-scout", WS),
        _bot("far", "t-far", OTHER_WS),
    ]

    got = await at.listing(USER, ASKER)

    assert _sections(got) == [
        HEAD,
        [
            "== The user's bots ==",
            '@otto    "Otto", in Home: Watches the semis book. Posts a brief.',
            '@scout   "Scout", in "Semis"',
            '@far     "Far", in "Rates"',
        ],
    ]
    assert world.bots.await_args.kwargs == {"sender_thread_id": ASKER, "workspace_id": None}


@pytest.mark.asyncio
async def test_the_chief_of_staff_sees_the_same_list(world):
    world.asker = _thread(ASKER, HOME)
    world.bots.return_value = [_bot("otto", "t-otto"), _bot("scout", "t-scout", WS)]

    got = await at.listing(USER, ASKER)

    assert _sections(got)[1] == [
        "== The user's bots ==",
        '@otto    "Otto", in Home',
        '@scout   "Scout", in "Semis"',
    ]


def _row(thread_id: str, workspace_id: str = WS, place: int = 2, *, handle=None, hours=0, **extra):
    return {
        **_thread(thread_id, workspace_id, **extra),
        "handle": handle,
        "updated_at": NOW - timedelta(hours=hours),
        "place": place,
    }


@pytest.mark.asyncio
async def test_own_threads_come_first_then_the_rest_under_their_workspace(world):
    """A thread this conversation started, and the one that started it, say
    where they are; the rest sit under their workspace's name, in the page's
    order. Each goes by its handle where that names it, by its id otherwise."""
    world.asker = _thread(ASKER, started_by="t-parent")
    world.threads.return_value = (
        [
            _row("t-1", OTHER_WS, at.db.STARTED_HERE, handle="nvda-margins-4821", hours=2,
                 title="NVDA margins"),
            _row("t-parent", HOME, at.db.STARTED_ASKER, handle="plan-1234", hours=30, title=None),
            _row("t-2", WS, handle="taken-1234", hours=1),
            _row("t-3", WS, hours=50),
            _row("t-4", HOME, hours=3, title='say "hi"'),
        ],
        5,
    )
    # Another thread the user sees holds t-2's handle, so t-2 goes by its id.
    world.reaching.side_effect = lambda user, held: {"t-1", "t-parent"}

    got = await at.listing(USER, ASKER)

    assert _sections(got)[1:] == [
        [at.STARTED_HERE, 'nvda-margins-4821   "NVDA margins" in "Rates", 2h ago'],
        [at.STARTED_ASKER, "plan-1234           in Home, 30h ago"],
        [
            at.OTHERS,
            'In "Semis":',
            '  t-2                 "t", 1h ago',
            '  t-3                 "t", 2d ago',
            "In Home:",
            "  t-4                 \"say 'hi'\", 3h ago",
        ],
    ]
    assert world.threads.await_args.kwargs == {
        "sender_thread_id": ASKER,
        "started_by": "t-parent",
        "workspace_id": None,
        "limit": at.PAGE,
        "offset": 0,
    }
    world.reaching.assert_awaited_once_with(
        USER, {"t-1": "nvda-margins-4821", "t-parent": "plan-1234", "t-2": "taken-1234"}
    )


@pytest.mark.asyncio
async def test_a_page_short_of_the_total_says_how_to_get_the_next(world):
    world.threads.return_value = ([_row("t-1"), _row("t-2")], 7)

    got = await at.listing(USER, ASKER, limit=2)

    assert _sections(got)[-1] == [
        at.MORE.format(first=1, last=2, total=7) + at.MORE_BY_WORKSPACE
    ]


@pytest.mark.asyncio
async def test_a_later_page_carries_only_its_conversations(world):
    """No opening lines and no bots past the first page; a workspace cut off
    by the page before names itself again."""
    world.threads.return_value = ([_row("t-3"), _row("t-4", OTHER_WS)], 4)

    got = await at.listing(USER, ASKER, limit=2, offset=2)

    assert _sections(got) == [
        [at.OTHERS, 'In "Semis":', '  t-3   "t", just now', 'In "Rates":', '  t-4   "t", just now'],
    ]
    world.bots.assert_not_awaited()
    assert world.threads.await_args.kwargs["offset"] == 2

    world.threads.return_value = ([], 0)
    got = await at.listing(USER, ASKER, offset=40)
    assert _sections(got) == [[at.PAST_THE_END.format(offset=40)]]


@pytest.mark.asyncio
async def test_a_workspace_keeps_its_own_bots_and_conversations(world):
    world.bots.return_value = [_bot("scout", "t-scout", WS)]
    world.threads.return_value = ([_row("t-1"), _row("t-2")], 3)

    got = await at.listing(USER, ASKER, workspace_id=WS, limit=2)

    sections = _sections(got)
    assert sections[1] == ["== The user's bots ==", '@scout   "Scout", in "Semis"']
    assert world.bots.await_args.kwargs["workspace_id"] == WS
    # The page is already that workspace's, so no pointer to the flag.
    assert sections[-1] == [at.MORE.format(first=1, last=2, total=3)]
    assert world.threads.await_args.kwargs["workspace_id"] == WS

    world.bots.return_value = []
    world.threads.return_value = ([], 0)
    got = await at.listing(USER, ASKER, workspace_id=OTHER_WS)
    assert _sections(got) == [HEAD, [at.NOTHING_IN_WORKSPACE]]


@pytest.mark.asyncio
async def test_nothing_in_reach_says_so(world):
    got = await at.listing(USER, ASKER)

    assert _sections(got) == [HEAD, [at.NOTHING]]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "thread_id, asker",
    [
        pytest.param(None, _thread(ASKER), id="no-thread"),
        pytest.param(ASKER, None, id="no-such-thread"),
        pytest.param(ASKER, _thread(ASKER, user_id="someone-else"), id="anothers"),
        # A shared workspace's thread is its holder's, never the caller's.
        pytest.param(ASKER, _thread(ASKER, user_id="shared-holder", personal=False), id="shared"),
    ],
)
async def test_a_command_outside_the_users_turn_lists_nothing(world, thread_id, asker):
    world.asker = asker

    got = await at.listing(USER, thread_id)

    assert _sections(got) == [HEAD, [at.NO_TURN]]
    world.bots.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_failed_read_says_so_in_its_section_and_keeps_the_other(world):
    world.bots.side_effect = RuntimeError("db down")
    world.threads.return_value = ([_row("t-1")], 1)
    world.reaching.side_effect = RuntimeError("db down")

    got = await at.listing(USER, ASKER)

    assert _sections(got) == [
        HEAD,
        ["== The user's bots ==", at.BOTS_UNKNOWN],
        [at.OTHERS, 'In "Semis":', '  t-1   "t", just now'],
    ]

    world.bots.side_effect = None
    world.threads.side_effect = RuntimeError("db down")
    got = await at.listing(USER, ASKER)
    assert _sections(got) == [HEAD, [at.THREADS_UNKNOWN]]


@pytest.mark.asyncio
async def test_names_print_as_written_on_one_line(world):
    """The command prints plain text, so a name reads as it was written,
    the way ``--workspace`` takes it back: flattened to one line, with its
    double quotes made single, and nothing escaped."""
    world.bots.return_value = [
        _bot("otto", "t-otto", WS, name="M&A <desk>", description='Says "go"\nfor R&D'),
    ]
    world.threads.return_value = (
        [_row("t-1", workspace_name="R&D <core>", title="P&L\nreview")],
        1,
    )

    got = await at.listing(USER, ASKER)

    assert _sections(got)[1:] == [
        ["== The user's bots ==", '@otto   "M&A <desk>", in "Semis": Says \'go\' for R&D'],
        [at.OTHERS, 'In "R&D <core>":', '  t-1   "P&L review", just now'],
    ]
