"""What ``la groups`` answers a bot (``thread_posts.bot_reads``) and which
chat and message its address names (``thread_posts.bot_reach``): the values
it parses and refuses, what reaches the database layer, and the header and
body lines a read is made of. The database is mocked; its SQL is pinned in
``tests/unit/server/database/test_thread_posts_sql.py``."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

import pytest

from src.server.contracts.group_chat import GroupBot
from src.server.database import thread_post_files as files_db
from src.server.database import thread_posts as posts_db
from src.server.services.shared_workspaces.turn import short_id
from src.server.services.thread_handles import HandledThread
from src.server.services.thread_posts import bot_reads
from src.server.services.thread_posts.bot_copies import carried_path
from src.server.services.thread_posts.bot_reach import Unreached, reach
from src.server.services.thread_posts.context import post_author

THREAD = "11111111-1111-4111-8111-111111111111"
OTHER = "22222222-2222-4222-8222-222222222222"
THIRD = "33333333-3333-4333-8333-333333333333"
ALAN = "a1a00000-0000-4000-8000-0000000000a1"
ALANA = "a1a00000-0000-4000-8000-0000000000a2"
BO = "b0b00000-0000-4000-8000-0000000000b0"
BOT = GroupBot("b-1", ALAN)
FOUND = HandledThread(thread_id=THREAD, workspace_id="w-1", handle="tsmc-4821", title="TSMC")
T0 = datetime(2026, 12, 15, 14, 0, tzinfo=UTC)
NY = ZoneInfo("America/New_York")
CHAT_LINE = 'group:tsmc-4821 "TSMC capex" in the "Semis coverage" shared workspace'


def _post(number: int, text: str = "x", *, thread: str = THREAD, parent: int | None = None, **more) -> dict:
    return {
        "post_id": f"p-{number}", "thread_id": thread, "number": number,
        "author_kind": "member", "user_id": ALAN, "user_name": "Alan Archer", "text": text,
        "created_at": T0 + timedelta(minutes=number), "files": [],
        "parent_id": f"p-{parent}" if parent else None, "parent_number": parent, **more,
    }


def _called(thread: str, handle: str, title, workspace: str, minutes: int = 0) -> dict:
    return {
        "thread_id": thread, "handle": handle, "title": title, "workspace_name": workspace,
        "updated_at": T0 - timedelta(minutes=minutes),
    }


CALLED = [
    _called(THREAD, "tsmc-4821", "TSMC capex", "Semis"),
    _called(OTHER, "dram-1234", None, "Memory", 60),
    _called(THIRD, "hbm-5555", "HBM", "Memory", 120),
]


@pytest.fixture
def db():
    """A chat the bot may read (``tsmc-4821``, ``may``) and post in
    (``may_post``), whose posts ``numbered``
    finds up to #100, and the chats it was called in (``CALLED``)."""
    mocks = {
        "matching": AsyncMock(return_value=([], 0, frozenset())),
        "writers": AsyncMock(return_value=[]),
        "numbered": AsyncMock(side_effect=lambda thread, n: _post(n) if n <= 100 else None),
        "comment_summaries": AsyncMock(return_value={}),
        "called_threads": AsyncMock(return_value=CALLED),
    }
    with (
        patch.multiple(posts_db, **mocks),
        patch("src.server.services.thread_handles.resolve", AsyncMock(return_value=FOUND)) as resolve,
        patch("src.server.services.thread_posts.service.bot_may_read", AsyncMock(return_value=None)) as may,
        patch(
            "src.server.services.thread_posts.service.bot_may_post", AsyncMock(return_value=None)
        ) as may_post,
        patch(
            "src.server.database.agent_messages.read_thread",
            AsyncMock(return_value={"title": "TSMC capex", "workspace_name": "Semis coverage"}),
        ),
        patch("src.server.database.automation.get_user_timezone", AsyncMock(return_value="UTC")) as tz,
        patch(
            "src.server.services.bots.seats.counting_seats_of_bot", AsyncMock(return_value=["seat"])
        ) as counting,
        patch(
            "src.server.services.thread_handles.handles",
            AsyncMock(return_value={c["thread_id"]: c["handle"] for c in CALLED}),
        ),
        patch("src.server.services.thread_handles.handle_now", AsyncMock(return_value=None)),
    ):
        yield SimpleNamespace(
            **mocks, resolve=resolve, may=may, may_post=may_post, tz=tz, counting=counting
        )


def found(db, rows: list[dict], matched: int | None = None, hits: list[int] | None = None) -> None:
    """``matching`` gives ``rows``, of which those numbered ``hits`` (all by
    default) match, of ``matched`` in all."""
    picked = [r for r in rows if hits is None or r["number"] in hits]
    db.matching.return_value = (
        rows,
        len(picked) if matched is None else matched,
        frozenset((r["thread_id"], r["number"]) for r in picked),
    )


def asked(db) -> posts_db.Matching:
    return db.matching.await_args.args[1]


async def _refused(call, code: str = "invalid_request") -> str:
    with pytest.raises(Unreached) as e:
        await call
    assert e.value.code == code
    return e.value.message


# -- addresses ---------------------------------------------------------------------


def _read(address: str):
    """``reach`` as the reads call it."""
    return reach(BOT, address, to_read=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("to_read", [True, False], ids=["read", "post"])
async def test_a_read_asks_whether_the_bot_was_called_and_a_post_only_its_seat(db, to_read):
    asked, unasked = (db.may, db.may_post) if to_read else (db.may_post, db.may)
    await reach(BOT, "group:tsmc-4821", to_read=to_read)
    asked.assert_awaited_once_with("b-1", ALAN, THREAD, caller=None)
    unasked.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "address, number",
    [
        ("group:tsmc-4821", None),
        ("tsmc-4821", None),
        (" GROUP: tsmc-4821 ", None),
        ("group:tsmc-4821#41", 41),
        ("tsmc-4821#41", 41),
        ("group:tsmc-4821#41", 41),
        ("tsmc-4821#41", 41),
    ],
)
async def test_an_address_names_the_chat_with_or_without_its_prefix(db, address, number):
    got = await _read(address)
    db.resolve.assert_awaited_once_with(ALAN, "tsmc-4821", within=None)
    db.may.assert_awaited_once_with("b-1", ALAN, THREAD, caller=None)
    assert (got.thread_id, got.handle) == (THREAD, "tsmc-4821")
    if number is None:
        assert got.post is None and got.top_id is None
        db.numbered.assert_not_awaited()
    else:
        db.numbered.assert_awaited_once_with(THREAD, number)
        assert (got.post["number"], got.top_id, got.top_number) == (41, "p-41", 41)


@pytest.mark.asyncio
async def test_the_old_slash_form_is_a_chat_name_not_message_41(db):
    """`tsmc-4821/41` is no longer a message address: the whole string is the chat."""
    db.resolve.return_value = None
    await _refused(_read("tsmc-4821/41"), "group_chat_not_found")
    db.resolve.assert_awaited_once_with(ALAN, "tsmc-4821/41", within=None)
    db.numbered.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_comments_address_reaches_the_comment_under_its_message(db):
    db.numbered.side_effect = lambda thread, n: _post(n, parent=41)
    got = await _read("tsmc-4821#45")
    assert (got.post["post_id"], got.top_id, got.top_number) == ("p-45", "p-41", 41)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reason, words",
    [
        ("not_called", (
            "You were never called in that group chat, so you cannot read it until the user "
            "calls you there. You can still post in it."
        )),
        ("not_seated", "You are not in that group chat"),
        ("thread_not_found", '"tsmc-4821". `la message targets` lists the ones you can.'),
    ],
)
async def test_a_chat_the_bot_may_not_use_tells_it_nothing_of_its_messages(db, reason, words):
    db.may.return_value = reason
    got = await _refused(
        _read("group:tsmc-4821#41"),
        "group_chat_not_found" if reason == "thread_not_found" else reason,
    )
    assert words in got
    db.numbered.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("address, ref", [("group:nope-1", "nope-1"), ("nope-1#41", "nope-1"), ("group:", "")])
async def test_an_unknown_chat_is_refused_pointing_at_the_list(db, address, ref):
    db.resolve.return_value = None
    got = await _refused(_read(address), "group_chat_not_found")
    assert got == f'No group chat you can reach is "{ref}". `la message targets` lists the ones you can.'
    db.may.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_unknown_number_is_refused_pointing_at_the_chats_latest(db):
    got = await _refused(_read("tsmc-4821#101"), "message_not_found")
    assert got == (
        "group:tsmc-4821 has no message #101. `la groups read group:tsmc-4821` shows its latest, "
        "if you were called there."
    )


# -- times -------------------------------------------------------------------------

#: 22:00 on 2026-12-16 in New York, already the 17th in UTC.
NOW = datetime(2026, 12, 17, 3, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    "text, end, expected",
    [
        ("today", False, datetime(2026, 12, 16, tzinfo=NY)),
        ("Today", True, datetime(2026, 12, 17, tzinfo=NY)),
        ("yesterday", False, datetime(2026, 12, 15, tzinfo=NY)),
        ("yesterday", True, datetime(2026, 12, 16, tzinfo=NY)),
        ("2h", False, NOW - timedelta(hours=2)),
        ("2h", True, NOW - timedelta(hours=2)),
        (" 3D ", False, NOW - timedelta(days=3)),
        ("90m", False, NOW - timedelta(minutes=90)),
        ("1w", False, NOW - timedelta(weeks=1)),
        ("2026-12-15", False, datetime(2026, 12, 15, tzinfo=NY)),
        # A day until which a read goes is included whole.
        ("2026-12-15", True, datetime(2026, 12, 16, tzinfo=NY)),
        ("2026-12-15T09:30", False, datetime(2026, 12, 15, 9, 30, tzinfo=NY)),
        ("2026-12-15T09:30", True, datetime(2026, 12, 15, 9, 30, tzinfo=NY)),
        ("2026-12-15 09:30", False, datetime(2026, 12, 15, 9, 30, tzinfo=NY)),
        ("2026-12-15T09:30Z", False, datetime(2026, 12, 15, 9, 30, tzinfo=UTC)),
    ],
)
def test_a_time_is_read_in_the_owners_zone(text, end, expected):
    got = bot_reads.when(text, NY, NOW, end=end)
    assert got == expected and got.tzinfo is not None


@pytest.mark.parametrize(
    "text, end",
    [("soon", False), ("", False), ("2026-13-01", False), ("12/15/2026", False),
     ("10000d", False), ("2 hours", False), ("9999-12-31", True)],
)
def test_a_time_that_is_none_is_refused_with_the_forms_that_are(text, end):
    with pytest.raises(Unreached) as e:
        bot_reads.when(text, NY, NOW, end=end)
    assert e.value.code == "invalid_request"
    assert "is no time" in e.value.message and "2026-12-15T09:30" in e.value.message


def test_a_day_written_without_dashes_is_included_whole_too():
    assert bot_reads.when("20261215", NY, NOW, end=True) == datetime(2026, 12, 16, tzinfo=NY)


# -- writers -------------------------------------------------------------------------


def _writer(kind: str, user: str, name: str, *, bot: str | None = None, handle: str | None = None,
            owner: str | None = None) -> dict:
    return {
        "thread_id": THREAD, "author_kind": kind, "user_id": user, "bot_id": bot,
        "bot_name": name if bot else None, "bot_handle": handle, "key": bot or user,
        "user_name": owner if bot else name,
    }


#: Latest first, as ``writers`` gives them; two members' bots share a handle.
WRITERS = [
    _writer("member", ALAN, "Alan Archer"),
    _writer("member", ALANA, "Alana Bell"),
    _writer("bot", ALAN, "Ada", bot="b-ada", handle="ada", owner="Alan Archer"),
    _writer("bot", BO, "Ada", bot="b-ada2", handle="ada", owner="Bo Bell"),
    _writer("member", BO, "Bo Bell"),
]


@pytest.mark.parametrize(
    "who, key",
    [
        ("me", ("bot", "b-1")),
        (short_id(ALAN), ("member", ALAN)),
        (short_id(ALAN).upper(), ("member", ALAN)),
        (post_author(WRITERS[0]), ("member", ALAN)),
        (f"@ada/{short_id(BO)}", ("bot", "b-ada2")),
        # Whole words of a name come before a part of one: Alan, not Alana.
        ("alan", ("member", ALAN)),
        ("ALAN  archer", ("member", ALAN)),
        ("lana", ("member", ALANA)),
    ],
)
def test_a_writer_is_picked_by_id_then_whole_name_then_part(who, key):
    assert bot_reads.pick_writer(WRITERS, who, BOT) == key


@pytest.mark.parametrize(
    "who, refs",
    [
        ("@ada", [f"@ada/{short_id(ALAN)}", f"@ada/{short_id(BO)}"]),
        ("bell", [short_id(ALANA), short_id(BO)]),
    ],
)
def test_a_name_two_writers_share_is_refused_naming_each_ones_ref(who, refs):
    with pytest.raises(Unreached) as e:
        bot_reads.pick_writer(WRITERS, who, BOT)
    assert e.value.message.startswith(f'More than one writer is "{who}". Pass ')
    for ref in refs:
        assert ref in e.value.message


@pytest.mark.parametrize("who", ["46", "#46"])
def test_a_number_for_from_that_names_nobody_points_at_after(who):
    with pytest.raises(Unreached) as e:
        bot_reads.pick_writer(WRITERS, who, BOT)
    assert e.value.message == "--from takes a writer; for messages past a number, use --after 46."


def test_nobody_matching_is_refused_naming_the_writers_latest_first():
    with pytest.raises(Unreached) as e:
        bot_reads.pick_writer(WRITERS, "zed", BOT)
    assert e.value.message == (
        'Nobody called "zed" has written there. Writers: '
        + "; ".join(post_author(w) for w in WRITERS) + "."
    )
    with pytest.raises(Unreached) as e:
        bot_reads.pick_writer([], "zed", BOT)
    assert e.value.message.endswith("Writers: nobody yet.")


@pytest.mark.asyncio
@pytest.mark.parametrize("who, key", [("me", ("bot", "b-1")), ("alan", ("member", ALAN))])
async def test_from_reaches_the_read_as_the_writers_key(db, who, key):
    db.writers.return_value = WRITERS
    await bot_reads.read_messages(BOT, "tsmc-4821", writer=who)
    db.writers.assert_awaited_once_with([THREAD])
    assert asked(db).writer == key


# -- what a read asks for ----------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("value", ["41", "#41", " #41 ", "# 41"])
async def test_a_number_is_taken_as_an_entry_shows_it(db, value):
    await bot_reads.read_messages(BOT, "tsmc-4821", after=value, before=value)
    assert (asked(db).after, asked(db).before) == (41, 41)


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["after", "before", "around"])
@pytest.mark.parametrize("value", ["4x1", "-1", "", "41.0", "#x", "tsmc-4821#"])
async def test_a_number_that_is_none_is_refused(db, name, value):
    got = await _refused(bot_reads.read_messages(BOT, "tsmc-4821", **{name: value}))
    assert got.startswith(f"--{name} takes a message number, such as 41")
    db.matching.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["after", "before", "around"])
@pytest.mark.parametrize(
    "chat, value",
    [
        ("tsmc-4821", "tsmc-4821#41"),
        ("tsmc-4821", "TSMC-4821#41"),
        ("group:tsmc-4821", "group:tsmc-4821#41"),
        ("tsmc-4821", f"{THREAD}#41"),
    ],
)
async def test_a_whole_id_of_the_chat_being_read_is_its_number(db, name, chat, value):
    await bot_reads.read_messages(BOT, chat, **{name: value})
    db.matching.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["after", "before", "around"])
@pytest.mark.parametrize("value", ["dram-1234#41", "group:dram-1234#41", f"{OTHER}#41"])
async def test_an_id_in_another_chat_is_refused(db, name, value):
    got = await _refused(bot_reads.read_messages(BOT, "tsmc-4821", **{name: value}))
    assert got.startswith(f"--{name} takes a message of the ")
    assert got.endswith("#41 is in another.")
    db.matching.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "name, value, points_at",
    [("after", "yesterday", "--since"), ("before", "2026-12-15", "--until"), ("around", "2h", None)],
)
async def test_a_time_given_for_a_number_points_at_the_option_for_times(db, name, value, points_at):
    got = await _refused(bot_reads.read_messages(BOT, "tsmc-4821", **{name: value}))
    assert got.startswith(f"--{name} takes a message number")
    if points_at:
        assert got.endswith(f"For a time, use {points_at}.")
    else:
        assert "For a time" not in got


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["after", "before", "around"])
@pytest.mark.parametrize("chat", [None, "  "])
async def test_numbers_without_a_chat_are_refused(db, name, chat):
    got = await _refused(bot_reads.read_messages(BOT, chat, **{name: "41"}))
    assert "name it before --after, --before or --around" in got and "`la groups list`" in got
    db.called_threads.assert_not_awaited()
    db.matching.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "args, limit, around",
    [
        ({}, 30, 0),
        ({"limit": 200}, 200, 0),
        # Past the most, the read gives the most: never a refusal.
        ({"limit": 500}, 200, 0),
        ({"grep": "capex", "context": 3}, 30, 3),
        ({"grep": "capex", "context": 50}, 30, 20),
    ],
)
async def test_limit_and_context_are_capped_not_refused(db, args, limit, around):
    await bot_reads.read_messages(BOT, "tsmc-4821", **args)
    assert db.matching.await_args.kwargs == {"limit": limit, "around": around}


@pytest.mark.asyncio
@pytest.mark.parametrize("args", [{"limit": 0}, {"limit": -3}, {"context": -1}])
async def test_a_limit_below_one_or_a_negative_context_is_refused(db, args):
    got = await _refused(bot_reads.read_messages(BOT, "tsmc-4821", **args))
    assert got == "--limit takes 1 or more, and --context 0 or more."


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "args, after, before",
    [
        ({"around": "41"}, 35, 47),  # five either side by default
        ({"around": "#41", "context": 2}, 38, 44),
        ({"around": "41", "context": 0}, 40, 42),
        ({"around": "41", "after": "39"}, 39, 47),
        ({"around": "41", "before": "43"}, 35, 43),
        ({"around": "3"}, 0, 9),
    ],
)
async def test_around_reads_the_numbers_either_side(db, args, after, before):
    await bot_reads.read_messages(BOT, "tsmc-4821", **args)
    assert (asked(db).after, asked(db).before) == (after, before)
    # The neighbours are the read itself, not a match's context.
    assert db.matching.await_args.kwargs["around"] == 0


@pytest.mark.asyncio
async def test_around_with_a_small_limit_still_reads_the_message_it_names(db):
    async def newest(ids, what, *, limit, around):
        numbers = [n for n in range(1, 101) if what.after < n < what.before][-limit:]
        rows = [_post(n) for n in numbers]
        return rows, len(range(what.after + 1, what.before)), frozenset((THREAD, n) for n in numbers)

    db.matching.side_effect = newest
    got = await bot_reads.read_messages(BOT, "tsmc-4821", around="41", limit=3)
    assert 41 in [m["number"] for m in got["messages"]]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "grep, words",
    [
        ("capex", ("capex",)),
        ("Capex | guide", ("Capex", "guide")),
        (r"capex\|guide", ("capex", "guide")),
        ("two   words||", ("two words",)),
    ],
)
async def test_grep_finds_any_of_its_words(db, grep, words):
    await bot_reads.read_messages(BOT, "tsmc-4821", grep=grep)
    assert asked(db).words == words


@pytest.mark.asyncio
@pytest.mark.parametrize("grep", ["", "  ", " | "])
async def test_grep_with_no_text_is_refused(db, grep):
    got = await _refused(bot_reads.read_messages(BOT, "tsmc-4821", grep=grep))
    assert got == "--grep needs some text to find."


@pytest.mark.asyncio
async def test_since_and_until_are_read_in_the_owners_zone_and_files_narrow(db):
    db.tz.return_value = "America/New_York"
    await bot_reads.read_messages(
        BOT, "tsmc-4821", since="2026-12-14", until="2026-12-15", with_files=True
    )
    what = asked(db)
    assert (what.since, what.until) == (datetime(2026, 12, 14, tzinfo=NY), datetime(2026, 12, 16, tzinfo=NY))
    assert what.with_files and what.under is None
    db.tz.assert_awaited_once_with(ALAN)


# -- what a read says ----------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_read_of_one_chat_is_its_line_a_count_and_one_entry_each(db):
    found(db, [_post(40, "first"), _post(41, "second\nline")])
    got = await bot_reads.read_messages(BOT, "group:tsmc-4821")
    me = post_author(_post(40))
    assert got["text"] == (
        f"{CHAT_LINE}\n"
        "2 messages, oldest first; times in UTC\n"
        "\n"
        f"#40 [2026-12-15 14:40] {me}: first\n"
        f"#41 [2026-12-15 14:41] {me}: second\n"
        "  line"
    )
    assert (got["matched"], got["shown"]) == (2, 2)
    assert got["messages"][0] == {
        "chat": "tsmc-4821", "number": 40, "at": "2026-12-15T14:40:00+00:00", "author": me,
        "to": None, "text": "first", "comment_on": None, "files": [],
    }
    db.matching.assert_awaited_once()
    assert db.matching.await_args.args[0] == [THREAD]


@pytest.mark.asyncio
@pytest.mark.parametrize("matched, line", [(3, "1 earlier one: add --before 40"), (5, "3 earlier ones: add --before 40")])
async def test_a_read_that_left_older_matches_says_how_to_read_them(db, matched, line):
    found(db, [_post(40), _post(41)], matched=matched)
    got = await bot_reads.read_messages(BOT, "tsmc-4821", limit=2)
    assert got["text"].split("\n")[2] == line


@pytest.mark.asyncio
async def test_a_read_naming_files_says_how_to_download_them(db):
    found(db, [_post(40, files=[{"file_id": "f-1", "name": "q3.xlsx"}]), _post(41)])
    got = await bot_reads.read_messages(BOT, "tsmc-4821")
    lines = got["text"].split("\n")
    assert lines[2] == "files: `la groups get group:tsmc-4821#<number>` downloads a message's"
    assert "[files: q3.xlsx]" in lines[4]
    assert got["messages"][0]["files"] == ["q3.xlsx"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "args, none",
    [
        ({}, "No messages yet."),
        ({"grep": "zzz"}, "No messages match."),
        ({"before": "3"}, "No messages match."),
        ({"with_files": True}, "No messages match."),
        ({"writer": "me"}, "No messages match."),
    ],
)
async def test_an_empty_read_says_whether_anything_was_asked(db, args, none):
    got = await bot_reads.read_messages(BOT, "tsmc-4821", **args)
    assert got == {"text": f"{CHAT_LINE}\n{none}", "matched": 0, "shown": 0, "messages": []}


@pytest.mark.asyncio
async def test_context_runs_that_do_not_touch_are_parted_by_a_dash_line(db):
    found(db, [_post(n) for n in (9, 10, 11, 12, 13, 19, 20, 21)], hits=[10, 12, 20])
    got = await bot_reads.read_messages(BOT, "tsmc-4821", grep="x", context=1)
    lines = got["text"].split("\n")
    assert lines[1] == "3 matches, with up to 1 message either side of each, oldest first; times in UTC"
    body = [line[:3] for line in lines[3:]]
    assert body == ["#9 ", "#10", "#11", "#12", "#13", "--", "#19", "#20", "#21"]
    assert got["shown"] == 3


@pytest.mark.asyncio
async def test_a_read_without_context_has_no_dash_lines_between_gaps(db):
    found(db, [_post(10), _post(20)])
    got = await bot_reads.read_messages(BOT, "tsmc-4821", grep="x")
    assert "\n--\n" not in got["text"]
    assert got["text"].split("\n")[1].startswith("2 messages,")


@pytest.mark.asyncio
async def test_a_read_of_every_chat_is_one_section_per_chat_with_messages(db):
    found(
        db,
        [_post(3, files=[{"name": "a.pdf"}]), _post(7, thread=OTHER)],
        matched=4,
    )
    got = await bot_reads.read_messages(BOT, writer=None)
    assert db.matching.await_args.args[0] == [THREAD, OTHER, THIRD]
    db.resolve.assert_not_awaited()
    db.counting.assert_awaited_once_with(ALAN, "b-1")
    db.called_threads.assert_awaited_once_with("b-1", ["seat"], limit=None)
    me = post_author(_post(3))
    assert got["text"] == (
        "2 messages in 2 group chats, oldest first; times in UTC\n"
        "2 earlier ones: name one group chat, or narrow the search\n"
        "files: `la groups get <group chat>#<number>` downloads a message's\n"
        "\n"
        'group:tsmc-4821 "TSMC capex" in the "Semis" shared workspace\n'
        f"#3 [2026-12-15 14:03] {me} [files: a.pdf]: x\n"
        "\n"
        'group:dram-1234 in the "Memory" shared workspace\n'
        f"#7 [2026-12-15 14:07] {me}: x"
    )
    assert [m["chat"] for m in got["messages"]] == ["tsmc-4821", "dram-1234"]


@pytest.mark.asyncio
async def test_a_read_of_every_chat_searches_past_what_a_list_names(db):
    """A list names the newest ``CHATS``; a search reads them all, and names
    only the chats its messages are in."""
    many = [_called(f"t-{i}", f"chat-{i}", None, "Semis", i) for i in range(bot_reads.CHATS + 5)]
    oldest = many[-1]["thread_id"]
    db.called_threads.return_value = many
    found(db, [_post(4, thread=oldest)])
    with patch(
        "src.server.services.thread_handles.handles",
        AsyncMock(return_value={c["thread_id"]: c["handle"] for c in many}),
    ) as handles:
        got = await bot_reads.read_messages(BOT, grep="micron")
    assert db.matching.await_args.args[0] == [c["thread_id"] for c in many]
    assert list(handles.await_args.args[0]) == [oldest]
    assert [m["chat"] for m in got["messages"]] == [many[-1]["handle"]]
    assert got["text"].split("\n")[0] == "1 message in 1 group chat, oldest first; times in UTC"


@pytest.mark.asyncio
async def test_a_list_still_names_the_newest_chats_and_says_there_are_more(db):
    many = [_called(f"t-{i}", f"chat-{i}", None, "Semis", i) for i in range(bot_reads.CHATS + 5)]
    db.called_threads.return_value = many[: bot_reads.CHATS + 1]
    with patch(
        "src.server.services.thread_handles.handles",
        AsyncMock(return_value={c["thread_id"]: c["handle"] for c in many}),
    ):
        got = await bot_reads.list_chats(BOT)
    db.called_threads.assert_awaited_once_with("b-1", ["seat"], limit=bot_reads.CHATS + 1)
    assert len(got["chats"]) == bot_reads.CHATS
    assert "older ones not listed" in got["text"].split("\n")[0]


@pytest.mark.asyncio
async def test_a_bot_called_nowhere_reads_nothing(db):
    db.called_threads.return_value = []
    got = await bot_reads.read_messages(BOT)
    assert got["text"] == "No messages yet."
    db.matching.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_message_is_read_whole_with_its_comments_cut(db):
    long = "y" * 5_000
    found(db, [_post(41, long), _post(45, long, parent=41)])
    db.comment_summaries.return_value = {"p-41": {"count": 1}}
    got = await bot_reads.read_messages(BOT, "group:tsmc-4821#41")
    assert asked(db).under == "p-41"
    first, second = got["text"].split("\n")[-2:]
    assert first.endswith(f"[1 comment]: {long}")
    assert "[comment on #41]" in second
    assert second.endswith(
        "[cut at 2,000 of 5,000 characters; `la groups read group:tsmc-4821#45` shows it whole]"
    )
    db.comment_summaries.assert_awaited_once_with(["p-41"])


@pytest.mark.asyncio
async def test_a_message_with_more_comments_than_the_limit_is_still_read(db):
    async def newest(ids, what, *, limit, around):
        rows = [_post(41), *(_post(n, parent=41) for n in range(42, 82))][-limit:]
        return rows, 41, frozenset((THREAD, r["number"]) for r in rows)

    db.matching.side_effect = newest
    got = await bot_reads.read_messages(BOT, "tsmc-4821#41")
    assert got["messages"][0]["number"] == 41


@pytest.mark.asyncio
async def test_a_comment_is_read_whole_and_alone(db):
    long = "z" * 5_000
    db.numbered.side_effect = lambda thread, n: _post(n, parent=41)
    found(db, [_post(45, long, parent=41)])
    got = await bot_reads.read_messages(BOT, "tsmc-4821#45")
    assert asked(db).under == "p-45"
    assert got["text"].endswith(f"[comment on #41]: {long}")
    assert got["messages"][0]["comment_on"] == 41


@pytest.mark.asyncio
async def test_a_long_message_in_a_read_of_the_chat_is_cut(db):
    found(db, [_post(41, "y" * 5_000)])
    got = await bot_reads.read_messages(BOT, "tsmc-4821")
    assert "[cut at 2,000 of 5,000 characters; `la groups read group:tsmc-4821#41`" in got["text"]


# -- a message's files, and one file -----------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("message", ["group:tsmc-4821", "tsmc-4821#x", "tsmc-4821#"])
async def test_files_are_listed_only_for_one_message(db, message):
    got = await _refused(bot_reads.message_files(BOT, message))
    assert got.startswith("Name one message, such as group:<handle>#41")
    db.resolve.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_messages_files_come_with_where_a_call_would_save_them(db):
    row = {"file_id": "abcdef12-3456-4789-8abc-def012345678", "name": "q3.xlsx",
           "mime_type": "application/vnd.ms-excel", "size": 12}
    with patch.object(files_db, "files_named", AsyncMock(return_value=[row])) as named:
        got = await bot_reads.message_files(BOT, "tsmc-4821#41")
    named.assert_awaited_once_with("p-41")
    assert got == [{"file_id": row["file_id"], "name": "q3.xlsx", "size": 12, "path": carried_path(row)}]
    assert got[0]["path"].startswith("work/uploads/q3_abcdef123456")


@pytest.mark.asyncio
async def test_files_of_a_message_the_bot_may_not_read_are_refused(db):
    db.may.return_value = "not_called"
    with patch.object(files_db, "files_named", AsyncMock()) as named:
        await _refused(bot_reads.message_files(BOT, "tsmc-4821#41"), "not_called")
    named.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("row, refusal", [(None, None), ({"thread_id": THREAD}, "not_called")])
async def test_a_file_of_no_chat_the_bot_may_read_is_one_not_found(db, row, refusal):
    db.may.return_value = refusal
    with patch.object(files_db, "file_in_chat", AsyncMock(return_value=row)):
        got = await _refused(bot_reads.readable_file(BOT, "f-1"), "file_not_found")
    assert got == "No file of a group chat you can reach has that id."


@pytest.mark.asyncio
async def test_a_file_the_bot_may_read_is_its_row(db):
    row = {"file_id": "f-1", "thread_id": THREAD}
    with patch.object(files_db, "file_in_chat", AsyncMock(return_value=row)) as get:
        assert await bot_reads.readable_file(BOT, "f-1") == row
    get.assert_awaited_once_with("f-1")
    db.may.assert_awaited_once_with("b-1", ALAN, THREAD, caller=None)


# -- the list ---------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_list_names_each_chat_and_its_writers(db):
    many = [dict(_writer("member", f"u-{i}", f"Member {i}"), thread_id=THREAD) for i in range(14)]
    db.writers.return_value = [*many, dict(WRITERS[0], thread_id=OTHER)]
    got = await bot_reads.list_chats(BOT)
    lines = got["text"].split("\n")
    assert lines[0] == "group chats you were called in: 3, latest active first; times in UTC"
    assert lines[2] == 'group:tsmc-4821 "TSMC capex" in the "Semis" shared workspace, active 2026-12-15 14:00'
    assert lines[3].startswith("  writers: Member 0 (") and lines[3].endswith("; 2 more")
    assert lines[6] == f"  writers: {post_author(WRITERS[0])}"
    assert lines[9] == "  writers: "
    assert [c["handle"] for c in got["chats"]] == ["tsmc-4821", "dram-1234", "hbm-5555"]
    assert len(got["chats"][0]["writers"]) == 14
    db.writers.assert_awaited_once_with([THREAD, OTHER, THIRD])


@pytest.mark.asyncio
async def test_the_list_of_a_bot_called_nowhere_says_none(db):
    db.called_threads.return_value = []
    assert await bot_reads.list_chats(BOT) == {"text": "group chats you were called in: none", "chats": []}


# -- a workspace bot's reads, bound to where its request was let in --------------

HOLDER = "shared-5f19e0c2"
SHARED_BOT = GroupBot("b-1", HOLDER, workspace_id="w-bot", shared=True)


@pytest.mark.asyncio
async def test_a_workspace_bots_list_is_bound_to_its_holder_and_workspace(db):
    """``readable_workspaces`` and the bulk read both name the holder and
    workspace the request was let in for, so a move that commits between
    them reads nothing with the new workspace's reach."""
    callee = {"bot_id": "b-1", "holder_id": HOLDER, "workspace_id": "w-bot"}
    seats = [{"workspace_id": "w-bot", "thread_id": None}]
    with (
        patch(
            "src.server.database.shared_bots.callees", AsyncMock(return_value={"b-1": callee})
        ),
        patch(
            "src.server.services.bots.shared_calls.readable_workspaces",
            AsyncMock(return_value=seats),
        ) as readable,
    ):
        await bot_reads.list_chats(SHARED_BOT)
    readable.assert_awaited_once_with(callee, holder_id=HOLDER, workspace_id="w-bot")
    db.called_threads.assert_awaited_once_with(
        "b-1", seats, limit=bot_reads.CHATS + 1, bound=(HOLDER, "w-bot")
    )
    db.counting.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_workspace_bot_moved_since_reads_no_chat(db):
    """The row read now names the new holder: the real rule reads nothing."""
    moved = {"bot_id": "b-1", "holder_id": "shared-new", "workspace_id": "w-new"}
    db.called_threads.return_value = []
    with (
        patch("src.server.database.shared_bots.callees", AsyncMock(return_value={"b-1": moved})),
        patch("src.server.services.bots.shared_calls.deployment_on", return_value=True),
        patch(
            "src.server.database.shared_workspaces.get_shared_workspace", AsyncMock()
        ) as read,
    ):
        listed = await bot_reads.list_chats(SHARED_BOT)
    assert listed["chats"] == []
    read.assert_not_awaited()
    assert db.called_threads.await_args.args[1] == []
