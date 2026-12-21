"""The statements behind writing a post (``database/thread_posts.py``): the
order its locks are taken in, what each refusal reads, and the text
Postgres is handed."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest

from src.server.contracts.group_chat import GroupBot
from src.server.database import thread_posts
from src.server.database.thread_posts import Member, NewPost, PostRefused, Reach

THREAD = "11111111-1111-4111-8111-111111111111"
WORKSPACE = "22222222-2222-4222-8222-222222222222"
BOT = "33333333-3333-4333-8333-333333333333"
POST = "44444444-4444-4444-8444-444444444444"
CALL = "77777777-7777-4777-8777-777777777777"
REACH = Reach("holder", "org-1", ("t-1",))
ALAN = Member("u-alan")
SCOUT = GroupBot(BOT, "u-alan", "w-bot", answers=CALL)


def _statements(mock_cursor) -> list[str]:
    return [re.sub(r"\s+", " ", c.args[0]) for c in mock_cursor.execute.call_args_list]


def _params(mock_cursor, marker: str):
    return next(
        c.args[1] for c in mock_cursor.execute.call_args_list if marker in c.args[0]
    )


def _bot(user_id: str, **more) -> dict:
    """A ``bots`` row as a call holds it (``_hold_called``)."""
    return {"user_id": user_id, "workspace_id": None, **more}


def _written(**more) -> dict:
    return {
        "post_id": POST, "post_seq": 31, "thread_id": THREAD, "author_kind": "member",
        "user_id": "u-alan", "text": "hi there", **more,
    }


@pytest.fixture(autouse=True)
def held():
    """The writer reaches the workspace; the reach's lock and the seen
    cursor are ``shared_workspaces``' and ``shared_thread_reads``' own."""
    with (
        patch.object(thread_posts, "lock_reach", AsyncMock(return_value=True)) as reach,
        patch.object(thread_posts, "see_post", AsyncMock()) as seen,
    ):
        yield reach, seen


async def _write(author=ALAN, **more):
    return await thread_posts.write_post(NewPost(
        thread_id=THREAD, workspace_id=WORKSPACE, author=author, reach=REACH,
        text=more.pop("text", "hi"), **more,
    ))


async def _refusal(author=ALAN, **more) -> str:
    with pytest.raises(PostRefused) as caught:
        await _write(author, **more)
    return caught.value.reason


@pytest.mark.asyncio
@pytest.mark.parametrize("author, refusal", [(ALAN, "thread"), (SCOUT, "seat")])
async def test_a_post_holds_its_writers_reach_before_anything_else(
    mock_db_connection, mock_cursor, held, author, refusal
):
    """On the post's own connection and first, so a member removed, or a
    workspace narrowed, while the post's files were copied writes nothing,
    and one still to come waits for the post. A bot writes under its
    owner's reach, and without it is seated nowhere."""
    reach, _ = held
    reach.return_value = False

    assert await _refusal(author) == refusal

    reach.assert_awaited_once_with(mock_db_connection, "holder", "u-alan", "org-1", ("t-1",))
    mock_cursor.execute.assert_not_called()


@pytest.mark.asyncio
async def test_a_post_is_written_only_in_a_group_chat_of_its_workspace(
    mock_db_connection, mock_cursor
):
    mock_cursor.rowcount = 0

    assert await _refusal() == "thread"

    (update,) = _statements(mock_cursor)
    assert "UPDATE conversation_threads t" in update and "t.group_chat" in update


@pytest.mark.asyncio
async def test_a_bots_post_locks_the_bot_before_its_seat(mock_db_connection, mock_cursor):
    """A bot's delete holds the bot's row, then its foreign key takes the
    seats: a post that held the seat while it waited on the bot would
    deadlock against it."""
    mock_cursor.rowcount = 1

    assert await _refusal(SCOUT) == "seat"

    held = next(s for s in _statements(mock_cursor) if "FROM bot_seats" in s)
    assert held.rstrip().endswith("LIMIT 1 FOR KEY SHARE OF b, s")
    assert "AND (s.thread_id IS NULL OR s.thread_id = %(thread)s)" in held
    assert "JOIN shared_workspaces sw ON sw.workspace_id = s.workspace_id" in held
    assert "AND sw.member_bots AND (s.thread_id IS NULL OR (ct.workspace_id = s.workspace_id" in held
    assert "ct.group_chat" in held


@pytest.mark.asyncio
async def test_a_seated_bot_nobody_called_writes_its_post(mock_db_connection, mock_cursor):
    """The seat alone lets a bot post: no call to it is looked for."""
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [
        {"name": "Scout", "handle": "scout"}, {"post_id": POST}, _written(author_kind="bot"),
    ]

    assert (await _write(SCOUT)).created

    statements = _statements(mock_cursor)
    assert any("INSERT INTO thread_posts" in s for s in statements)
    assert not any("thread_post_calls WHERE bot_id" in s or "INTO thread_post_calls" in s
                   for s in statements)


@pytest.mark.asyncio
async def test_a_bots_post_names_the_call_it_answers_and_moves_nobodys_cursor(
    mock_db_connection, mock_cursor, held
):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [
        {"name": "Scout", "handle": "scout"}, {"post_id": POST}, _written(author_kind="bot"),
    ]

    assert (await _write(SCOUT)).created

    params = _params(mock_cursor, "INSERT INTO thread_posts")
    assert (params["kind"], params["bot"], params["name"], params["handle"]) == (
        "bot", BOT, "Scout", "scout"
    )
    assert (params["answers"], params["to_bot"]) == (CALL, None)
    held[1].assert_not_awaited()
    assert not any("hook_outbox" in s for s in _statements(mock_cursor))


@pytest.mark.asyncio
async def test_a_post_with_no_bot_holds_no_seat_and_calls_no_one(
    mock_db_connection, mock_cursor
):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [{"post_id": POST}, _written()]

    assert (await _write()).created

    statements = _statements(mock_cursor)
    assert not any(
        "bot_seats" in s or "FROM bots" in s or "hook_outbox" in s or "INTO thread_post_calls" in s
        for s in statements
    )


@pytest.mark.asyncio
async def test_a_post_hands_postgres_no_nul(mock_db_connection, mock_cursor):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [{"post_id": POST}, _written()]

    assert (await _write(text="hi\x00 there")).created
    assert _params(mock_cursor, "INSERT INTO thread_posts")["text"] == "hi there"


@pytest.mark.asyncio
async def test_a_members_post_is_read_by_its_writer_and_unread_to_the_rest(
    mock_db_connection, mock_cursor, held
):
    """The writer's cursor moves to the post, in its transaction."""
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [{"post_id": POST}, _written()]

    await _write()

    held[1].assert_awaited_once_with(mock_cursor, THREAD, "u-alan", POST)


@pytest.mark.asyncio
async def test_a_retry_moves_no_cursor_and_checks_nothing_more(
    mock_db_connection, mock_cursor, held
):
    """Found under the chat's lock before anything else is read, so a retry
    returns the first post whatever its seat, parent or quote now say."""
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [_written()]

    got = await _write(Member("u-alan", calls=(BOT,)), request_key="k", parent_id=POST)

    assert not got.created
    held[1].assert_not_awaited()
    update, found = _statements(mock_cursor)
    assert "UPDATE conversation_threads t" in update and "p.request_key = %s" in found


# -- calling a bot -----------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bot, refusal", [(None, "seat"), (_bot("u-bo"), "not_your_bot")]
)
async def test_a_member_calls_only_a_bot_of_their_own(mock_db_connection, mock_cursor, bot, refusal):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [bot]

    assert await _refusal(Member("u-alan", calls=(BOT,), join=True)) == refusal

    statements = _statements(mock_cursor)
    # A join holds the bot as any placing of it does, so two of them queue.
    assert statements[-1] == (
        "SELECT user_id, workspace_id::text AS workspace_id FROM bots WHERE bot_id = %s"
        " FOR NO KEY UPDATE"
    )
    assert not any("INSERT" in s for s in statements)


def _called(*seat) -> list:
    """The bot is Alan's; then what its seat reads, the post and the job."""
    return [_bot("u-alan"), *seat, {"post_id": POST}, _written(), {"?column?": 1}]


@pytest.mark.asyncio
@pytest.mark.parametrize("join", [False, True])
async def test_a_seat_that_covers_the_chat_is_kept_as_it_is(mock_db_connection, mock_cursor, join):
    """Joining from a page that missed the bot's seat on the whole
    workspace never narrows it to this chat."""
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = _called({"name": "Scout", "handle": "scout"})

    assert (await _write(Member("u-alan", calls=(BOT,), join=join))).created

    statements = _statements(mock_cursor)
    assert not any("INSERT INTO bot_seats" in s for s in statements)
    params = _params(mock_cursor, "INSERT INTO thread_posts")
    assert (params["kind"], params["to_bot"], params["answers"]) == ("member", BOT, None)


@pytest.mark.asyncio
async def test_a_bot_with_no_seat_here_is_called_only_when_it_joins(mock_db_connection, mock_cursor):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [_bot("u-alan"), None]

    assert await _refusal(Member("u-alan", calls=(BOT,))) == "seat"
    assert not any("INSERT" in s for s in _statements(mock_cursor))


@pytest.mark.asyncio
async def test_joining_is_refused_while_the_workspace_keeps_members_bots_out(
    mock_db_connection, mock_cursor
):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [_bot("u-alan"), None, {"member_bots": False}]

    assert await _refusal(Member("u-alan", calls=(BOT,), join=True)) == "member_bots_off"
    assert not any("INSERT" in s for s in _statements(mock_cursor))


@pytest.mark.asyncio
async def test_joining_seats_the_bot_in_this_chat_in_the_posts_transaction(
    mock_db_connection, mock_cursor
):
    """The seat and the post commit together, so a post refused after the
    seat is written leaves no seat behind."""
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = _called(None, {"member_bots": True})

    assert (await _write(Member("u-alan", calls=(BOT,), join=True))).created

    statements = _statements(mock_cursor)
    seated = next(i for i, s in enumerate(statements) if "INSERT INTO bot_seats" in s)
    posted = next(i for i, s in enumerate(statements) if "INSERT INTO thread_posts" in s)
    assert seated < posted
    assert mock_cursor.execute.call_args_list[seated].args[1] == (BOT, WORKSPACE, THREAD)


@pytest.mark.asyncio
async def test_a_call_writes_its_job_with_the_post(mock_db_connection, mock_cursor):
    """In the post's transaction, keyed by the post and the bot, on the bot's own
    conversation's chain, so a retry of either is one delivery."""
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = _called({"name": "Scout", "handle": "scout"})

    await _write(Member("u-alan", calls=(BOT,)))

    statement = next(s for s in _statements(mock_cursor) if "INSERT INTO hook_outbox" in s)
    assert "ON CONFLICT (idempotency_key) DO NOTHING" in statement
    # The bot's owner and the call's writer, read off their rows.
    assert "jsonb_build_object('owner_id', b.user_id, 'caller_id', p.user_id)" in statement
    assert "JOIN thread_posts p ON p.post_id = %(post)s" in statement
    params = _params(mock_cursor, "INSERT INTO hook_outbox")
    assert params["key"] == f"bot_mention:{POST}:{BOT}" and params["bot"] == BOT
    assert params["post"] == POST
    assert params["payload"].obj == {"post_id": POST, "bot_id": BOT, "source_thread_id": THREAD}


@pytest.mark.asyncio
async def test_a_bot_with_no_conversation_still_gets_the_post(mock_db_connection, mock_cursor):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [*_called({"name": "Scout", "handle": "scout"})[:-1], None]

    assert (await _write(Member("u-alan", calls=(BOT,)))).created


REX = "88888888-8888-4888-8888-888888888888"
SEATED = {"name": "Scout", "handle": "scout"}


@pytest.mark.asyncio
async def test_a_post_calling_two_bots_writes_a_call_and_a_job_for_each(
    mock_db_connection, mock_cursor
):
    """The bots are held in id order, so two posts calling the same bots
    queue rather than deadlock; the calls keep the post's order, and the
    column the build before 189 reads names the first."""
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [
        _bot("u-alan"), SEATED, _bot("u-alan"), SEATED,
        {"post_id": POST}, _written(), {"?column?": 1}, {"?column?": 1},
    ]

    assert (await _write(Member("u-alan", calls=(REX, BOT)))).created

    calls = mock_cursor.execute.call_args_list
    held = [c.args[1] for c in calls if "SELECT user_id, workspace_id" in c.args[0]]
    assert held == [(BOT,), (REX,)]
    assert _params(mock_cursor, "INSERT INTO thread_posts")["to_bot"] == REX
    rows = _params(mock_cursor, "INSERT INTO thread_post_calls")
    assert (rows["post"], rows["thread"], rows["bots"]) == (POST, THREAD, [REX, BOT])
    jobs = [c.args[1] for c in calls if "INSERT INTO hook_outbox" in c.args[0]]
    assert [(j["key"], j["bot"]) for j in jobs] == [
        (f"bot_mention:{POST}:{REX}", REX), (f"bot_mention:{POST}:{BOT}", BOT),
    ]


@pytest.mark.asyncio
async def test_one_bot_refused_refuses_the_whole_post(mock_db_connection, mock_cursor):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [_bot("u-alan"), SEATED, _bot("u-bo")]

    assert await _refusal(Member("u-alan", calls=(REX, BOT))) == "not_your_bot"
    assert not any("INSERT" in s for s in _statements(mock_cursor))


@pytest.mark.asyncio
async def test_another_members_bot_is_called_where_it_sits_when_its_owner_lets_them(
    mock_db_connection, mock_cursor
):
    """A bot of Bo's the service found Bo lets others call: held under Bo's
    seat, never Alan's, and its job written like any other."""
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [
        _bot("u-bo"), SEATED, {"post_id": POST}, _written(), {"?column?": 1},
    ]

    assert (await _write(Member("u-alan", calls=(BOT,), others=frozenset({BOT})))).created

    seat = _params(mock_cursor, "FROM bot_seats s")
    assert (seat["bot"], seat["owner"]) == (BOT, "u-bo")
    assert _params(mock_cursor, "INSERT INTO hook_outbox")["bot"] == BOT


@pytest.mark.asyncio
@pytest.mark.parametrize("join", [False, True])
async def test_another_members_bot_is_never_seated_by_a_call(mock_db_connection, mock_cursor, join):
    """Only its owner places it: where no seat of it covers the chat the
    post is refused, a join asked or not, and no seat is made."""
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [_bot("u-bo"), None]

    member = Member("u-alan", calls=(BOT,), join=join, others=frozenset({BOT}))
    assert await _refusal(member) == "seat"
    assert not any("INSERT" in s for s in _statements(mock_cursor))


# -- pages ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_page_is_the_newest_before_a_post_oldest_first(mock_db_connection, mock_cursor):
    mock_cursor.fetchall.return_value = [{"post_id": "c"}, {"post_id": "b"}, {"post_id": "a"}]
    rows, more = await thread_posts.page(THREAD, limit=2, before_post=POST)
    assert [r["post_id"] for r in rows] == ["b", "c"] and more
    (statement,) = _statements(mock_cursor)
    assert "(p.created_at, p.post_id) < ( SELECT b.created_at, b.post_id" in statement
    assert mock_cursor.execute.call_args.args[1]["fetch"] == 3


@pytest.mark.asyncio
async def test_a_page_with_no_before_reads_from_the_newest(mock_db_connection, mock_cursor):
    mock_cursor.fetchall.return_value = []
    assert await thread_posts.page(THREAD, limit=50) == ([], False)
    (statement,) = _statements(mock_cursor)
    assert "ORDER BY p.created_at DESC, p.post_id DESC LIMIT %(fetch)s" in statement
    params = mock_cursor.execute.call_args.args[1]
    assert params["before_post"] is None and params["leave_out"] is None


def test_a_post_reads_with_its_seq_and_its_number():
    assert "p.post_seq, p.number" in thread_posts._POST_SELECT


@pytest.mark.asyncio
async def test_the_chats_page_leaves_comments_out_and_a_messages_reads_its_own(
    mock_db_connection, mock_cursor
):
    mock_cursor.fetchall.return_value = []
    await thread_posts.page(THREAD, limit=5)
    await thread_posts.page(THREAD, limit=5, parent=PARENT)
    main, comments = _statements(mock_cursor)
    assert "p.parent_post_id IS NULL" in main
    assert "p.parent_post_id = %(parent)s" in comments
    assert mock_cursor.execute.call_args.args[1]["parent"] == PARENT


@pytest.mark.asyncio
async def test_called_threads_cover_whole_workspaces_and_single_chats(
    mock_db_connection, mock_cursor
):
    """The seats count, so the owner reaches each of these chats; a group
    chat is shared with its workspace, so no thread rule is read."""
    assert await thread_posts.called_threads(BOT, [], limit=21) == []
    mock_cursor.execute.assert_not_called()
    mock_cursor.fetchall.return_value = []
    other = "55555555-5555-4555-8555-555555555555"
    await thread_posts.called_threads(
        BOT,
        [{"workspace_id": WORKSPACE, "thread_id": None}, {"workspace_id": other, "thread_id": THREAD}],
        limit=21,
    )
    (statement,) = _statements(mock_cursor)
    params = mock_cursor.execute.call_args.args[1]
    assert (
        "(t.workspace_id = ANY(%(workspaces)s::uuid[])"
        " OR t.conversation_thread_id = ANY(%(threads)s::uuid[]))"
    ) in statement
    assert "c.bot_id = %(bot)s AND c.thread_id = t.conversation_thread_id" in statement
    assert "t.group_chat" in statement
    assert (params["workspaces"], params["threads"]) == ([WORKSPACE], [THREAD])


# -- comments and quotes -------------------------------------------------------------

PARENT = "55555555-5555-4555-8555-555555555555"
QUOTED = "66666666-6666-4666-8666-666666666666"


def _pointed(post_id: str, parent: str | None, text: str = "HBM is still sold out") -> dict:
    return {"post_id": post_id, "parent_id": parent, "text": text}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pointed, kwargs, refusal",
    [
        ([None], {"parent_id": PARENT}, "parent_not_found"),
        ([_pointed(PARENT, QUOTED)], {"parent_id": PARENT}, "comment_on_comment"),
        ([None], {"quote_post_id": QUOTED}, "quote_not_found"),
        # In the chat, a comment is of another place.
        ([_pointed(QUOTED, PARENT)], {"quote_post_id": QUOTED}, "quote_elsewhere"),
        # In comments, another message is too.
        ([_pointed(PARENT, None), _pointed(QUOTED, None)],
         {"parent_id": PARENT, "quote_post_id": QUOTED}, "quote_elsewhere"),
    ],
)
async def test_what_a_post_points_at_is_read_under_the_chats_lock(
    mock_db_connection, mock_cursor, pointed, kwargs, refusal
):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = pointed

    assert await _refusal(**kwargs) == refusal
    statements = _statements(mock_cursor)
    assert "UPDATE conversation_threads t" in statements[0]
    assert all("AND thread_id = %s" in s for s in statements[1:])
    assert not any("INSERT INTO thread_posts" in s for s in statements)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pointed, kwargs, kept",
    [
        ([_pointed(QUOTED, None)], {"quote_post_id": QUOTED, "quote_text": " Still SOLD out "},
         (None, QUOTED, "Still SOLD out")),
        ([_pointed(QUOTED, None)], {"quote_post_id": QUOTED, "quote_text": "sold in"},
         (None, QUOTED, None)),
        ([_pointed(QUOTED, None)], {"quote_post_id": QUOTED, "quote_text": "x" * 4001},
         (None, QUOTED, None)),
        # In comments: the message itself, or one of its comments.
        ([_pointed(PARENT, None), _pointed(PARENT, None)],
         {"parent_id": PARENT, "quote_post_id": PARENT}, (PARENT, PARENT, None)),
        ([_pointed(PARENT, None), _pointed(QUOTED, PARENT)],
         {"parent_id": PARENT, "quote_post_id": QUOTED, "quote_text": "HBM"},
         (PARENT, QUOTED, "HBM")),
    ],
)
async def test_a_quote_keeps_its_words_only_when_they_are_in_the_post(
    mock_db_connection, mock_cursor, pointed, kwargs, kept
):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [*pointed, {"post_id": POST}, _written()]

    assert (await _write(**kwargs)).created
    params = _params(mock_cursor, "INSERT INTO thread_posts")
    assert (params["parent"], params["quoted"], params["words"]) == kept


@pytest.mark.asyncio
async def test_a_pages_comment_lines_are_one_statement(mock_db_connection, mock_cursor):
    mock_cursor.fetchall.return_value = [{"parent_id": PARENT, "count": 2}]
    got = await thread_posts.comment_summaries([PARENT, QUOTED, "not-a-uuid"])
    assert got == {PARENT: {"parent_id": PARENT, "count": 2}}
    (statement,) = _statements(mock_cursor)
    assert "FROM unnest(%(parents)s::uuid[]) AS par(id)" in statement
    assert f"LIMIT {thread_posts.COMMENT_PEOPLE}" in statement
    assert mock_cursor.execute.call_args.args[1] == {"parents": [PARENT, QUOTED]}
    mock_cursor.execute.reset_mock()
    assert await thread_posts.comment_summaries([]) == {}
    mock_cursor.execute.assert_not_called()


@pytest.mark.asyncio
async def test_unseen_comments_are_others_past_the_readers_cursor(mock_db_connection, mock_cursor):
    mock_cursor.fetchall.return_value = []
    await thread_posts.unseen_comments(THREAD, "u-alan")
    (statement,) = _statements(mock_cursor)
    # The comments of the chat past the cursor, on idx_thread_posts_seq.
    assert "c.thread_id = %(thread)s AND c.parent_post_id IS NOT NULL" in statement
    assert "c.post_seq > COALESCE(( SELECT sr.last_seen_run_seq FROM shared_thread_reads sr" in statement
    # A member's own comments never count; their bot's do.
    assert "AND NOT (c.author_kind = 'member' AND c.user_id = %(user)s)" in statement
    assert "ORDER BY min(c.post_seq)" in statement
    assert mock_cursor.execute.call_args.args[1]["limit"] == thread_posts.UNSEEN_COMMENTS_MAX == 20


def test_a_post_reads_the_spot_it_opens_or_sits_under_with_the_post_its_file_is_on():
    select = re.sub(r"\s+", " ", thread_posts._POST_SELECT)
    assert (
        "ON sp.post_id = COALESCE(p.parent_post_id, p.post_id) AND sp.anchor IS NOT NULL" in select
    )
    assert "(p.anchor IS NOT NULL) AS spot_opens" in select
    for column in ("spot_file_mime_type", "spot_file_size", "spot_file_workspace_path",
                   "spot_on_post_id", "spot_on_parent_id", "spot_on_created_at",
                   "spot_on_author_kind", "spot_on_user_id", "spot_on_user_name",
                   "spot_on_bot_id", "spot_on_bot_name", "spot_on_bot_handle"):
        assert f"AS {column}" in select
    assert "spot_file_post_id" not in select


def test_a_post_reads_with_its_place_and_its_quote():
    for column in ("p.parent_post_id::text AS parent_id", "pp.number AS parent_number",
                   "q.number AS quote_number", "sp.number AS spot_root_number",
                   "p.quote_text", f"left(q.text, {thread_posts.QUOTED_CHARS})"):
        assert column in thread_posts._POST_SELECT


# -- numbers and reads by number ----------------------------------------------


@pytest.mark.asyncio
async def test_a_posts_number_is_the_chats_next_taken_under_the_chats_lock(
    mock_db_connection, mock_cursor
):
    """The chat's row is updated (locked) before the insert, so two writers
    in one chat take the next number one after the other."""
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [{"post_id": POST}, _written(number=4)]

    assert (await _write()).row["number"] == 4

    statements = _statements(mock_cursor)
    locked = next(i for i, s in enumerate(statements) if "UPDATE conversation_threads" in s)
    posted = next(i for i, s in enumerate(statements) if "INSERT INTO thread_posts" in s)
    assert locked < posted
    assert (
        "(SELECT COALESCE(max(n.number), 0) + 1 FROM thread_posts n"
        " WHERE n.thread_id = %(thread)s)" in statements[posted]
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("number", [0, -1, thread_posts.NUMBER_MAX + 1])
async def test_a_number_out_of_the_columns_range_reads_nothing(
    mock_db_connection, mock_cursor, number
):
    assert await thread_posts.numbered(THREAD, number) is None
    mock_cursor.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_number_is_read_in_its_chat_comments_included(mock_db_connection, mock_cursor):
    mock_cursor.fetchone.return_value = {"post_id": POST, "number": 41}
    assert (await thread_posts.numbered(THREAD, 41))["number"] == 41
    (statement,) = _statements(mock_cursor)
    assert statement.endswith("WHERE p.thread_id = %s AND p.number = %s")
    assert "parent_post_id IS NULL" not in statement.split("WHERE p.thread_id")[1]
    assert mock_cursor.execute.call_args.args[1] == (THREAD, 41)


@pytest.mark.asyncio
async def test_a_top_post_is_a_message_of_the_chat_by_its_id(mock_db_connection, mock_cursor):
    assert await thread_posts.top_post(THREAD, "not-a-uuid") is None
    mock_cursor.execute.assert_not_awaited()

    await thread_posts.top_post(THREAD, POST.upper())
    (statement,) = _statements(mock_cursor)
    assert "p.post_id = %s AND p.thread_id = %s AND p.parent_post_id IS NULL" in statement
    assert mock_cursor.execute.call_args.args[1] == (POST, THREAD)


def _hit(thread: str, number: int, total: int = 2) -> dict:
    return {"thread_id": thread, "number": number, "total": total}


@pytest.mark.asyncio
async def test_matching_finds_nothing_in_one_statement(mock_db_connection, mock_cursor):
    mock_cursor.fetchall.return_value = []
    found = await thread_posts.matching([THREAD], thread_posts.Matching(), limit=30, around=3)
    assert found == ([], 0, frozenset())
    assert len(_statements(mock_cursor)) == 1


@pytest.mark.asyncio
async def test_matching_hands_every_filter_over_as_a_parameter(mock_db_connection, mock_cursor):
    since = datetime(2026, 12, 15, 5, tzinfo=timezone.utc)
    what = thread_posts.Matching(
        writer=("bot", BOT), words=("50%_Capex", "a\\b"), since=since, until=since,
        after=3, before=90, with_files=True, under=PARENT,
    )
    mock_cursor.fetchall.return_value = []
    await thread_posts.matching([THREAD, WORKSPACE], what, limit=7)

    (statement,) = _statements(mock_cursor)
    params = mock_cursor.execute.call_args.args[1]
    assert (params["kind"], params["writer"]) == ("bot", BOT)
    assert params["words"] == ["50%_Capex", "a\\b"] and params["threads"] == [THREAD, WORKSPACE]
    assert (params["since"], params["until"], params["after"], params["before"]) == (
        since, since, 3, 90
    )
    assert (params["with_files"], params["under"], params["limit"]) == (True, PARENT, 7)
    # strpos, not LIKE: a word's %, _ and backslash match only themselves,
    # in the text or in a file's name.
    assert " LIKE " not in statement and " ~" not in statement
    assert "strpos(lower(p.text), lower(w.word)) > 0" in statement
    assert "strpos(lower(f.name), lower(w.word)) > 0" in statement
    assert "p.created_at >= %(since)s" in statement and "p.created_at < %(until)s" in statement
    assert "ORDER BY p.created_at DESC, p.post_seq DESC LIMIT %(limit)s" in statement


@pytest.mark.asyncio
async def test_matching_asks_nothing_of_what_it_is_not_given(mock_db_connection, mock_cursor):
    mock_cursor.fetchall.return_value = []
    await thread_posts.matching([THREAD], thread_posts.Matching(), limit=5)
    params = mock_cursor.execute.call_args.args[1]
    assert params["words"] is None and params["kind"] is None and params["writer"] is None
    assert params["with_files"] is False


@pytest.mark.asyncio
async def test_matching_reads_each_hit_with_the_posts_around_it_by_chat_then_number(
    mock_db_connection, mock_cursor
):
    other = WORKSPACE
    rows = [{"post_id": "r"}]
    mock_cursor.fetchall.side_effect = [
        [_hit(THREAD, 10, 3), _hit(other, 2, 3), _hit(THREAD, 12, 3)], rows,
    ]

    got, total, hits = await thread_posts.matching(
        [THREAD, other], thread_posts.Matching(words=("x",)), limit=3, around=1
    )

    assert (got, total) == (rows, 3)
    assert hits == {(THREAD, 10), (other, 2), (THREAD, 12)}
    _, read = _statements(mock_cursor)
    params = mock_cursor.execute.call_args.args[1]
    shown = sorted(zip(params["threads"], params["numbers"]))
    assert shown == sorted(
        [(THREAD, n) for n in (9, 10, 11, 12, 13)] + [(other, n) for n in (1, 2, 3)]
    )
    assert params["order"] == [THREAD, other]
    assert "ORDER BY array_position(%(order)s::uuid[], p.thread_id), p.number" in read


@pytest.mark.asyncio
async def test_writers_are_one_per_chat_and_writer_latest_first(mock_db_connection, mock_cursor):
    mock_cursor.fetchall.return_value = [{"key": "u-alan"}]
    assert await thread_posts.writers([THREAD]) == [{"key": "u-alan"}]
    (statement,) = _statements(mock_cursor)
    assert "DISTINCT ON (p.thread_id, p.author_kind," in statement
    assert "COALESCE(p.bot_id::text, p.bot_handle)" in statement
    assert statement.rstrip().endswith("ORDER BY w.post_seq DESC")


@pytest.mark.asyncio
@pytest.mark.parametrize("found, moved", [(None, False), ((1,), True)])
async def test_moved_on_is_anyone_but_the_bot_after_the_call_in_its_place(
    mock_db_connection, found, moved
):
    cur = AsyncMock()
    cur.fetchone.return_value = found
    mock_db_connection.execute.return_value = cur

    call = {"thread_id": THREAD, "number": 41}
    assert await thread_posts.moved_on(call, BOT, PARENT) is moved

    sql, params = mock_db_connection.execute.call_args.args
    assert "number > %s" in sql and "parent_post_id IS NOT DISTINCT FROM %s::uuid" in sql
    assert "bot_id IS DISTINCT FROM %s::uuid" in sql
    assert params == (THREAD, 41, PARENT, BOT)


# -- files --------------------------------------------------------------------

UPLOADS = ["55555555-5555-4555-8555-555555555551", "55555555-5555-4555-8555-555555555552"]


@pytest.mark.asyncio
async def test_uploads_are_held_after_the_chat_and_taken_over_after_the_post(
    mock_db_connection, mock_cursor
):
    """The chat's lock first, as every post takes it; then the uploads in id
    order, so two posts naming the same ones queue rather than deadlock.
    Only the writer's ready uploads no message used; the files written
    once the post is, and the upload rows gone with them."""
    mock_cursor.rowcount = 1
    mock_cursor.fetchall.return_value = [{"attachment_id": u} for u in UPLOADS]
    mock_cursor.fetchone.side_effect = [{"post_id": POST}, _written()]

    assert (await _write(text="", attachment_ids=tuple(UPLOADS[::-1]))).created

    statements = _statements(mock_cursor)
    held = next(i for i, s in enumerate(statements) if "FROM chat_attachments" in s)
    post = next(i for i, s in enumerate(statements) if "INSERT INTO thread_posts" in s)
    files = next(i for i, s in enumerate(statements) if "INSERT INTO thread_post_files" in s)
    gone = next(i for i, s in enumerate(statements) if "DELETE FROM chat_attachments" in s)
    assert "UPDATE conversation_threads t" in statements[0]
    assert 0 < held < post < files < gone
    assert "user_id = %(user)s AND state = 'ready' AND sent_at IS NULL" in statements[held]
    assert statements[held].rstrip().endswith("ORDER BY attachment_id FOR UPDATE")
    # In the order the writer gave, the bytes moved in Postgres.
    assert "WITH ORDINALITY AS o(id, n)" in statements[files] and "o.n - 1" in statements[files]
    taken = mock_cursor.execute.call_args_list[files].args[1]
    assert taken == {"post": POST, "ids": UPLOADS[::-1], "first": 0}


@pytest.mark.asyncio
async def test_a_post_whose_uploads_are_not_all_there_is_refused_whole(
    mock_db_connection, mock_cursor
):
    mock_cursor.rowcount = 1
    mock_cursor.fetchall.return_value = [{"attachment_id": UPLOADS[0]}]

    assert await _refusal(attachment_ids=tuple(UPLOADS)) == "attachment_unavailable"
    assert not any("INSERT" in s or "DELETE" in s for s in _statements(mock_cursor))


@pytest.mark.asyncio
async def test_a_post_with_no_words_and_no_files_is_refused(mock_db_connection, mock_cursor):
    mock_cursor.rowcount = 1
    assert await _refusal(text=" \x00 ") == "empty"


def test_every_read_of_a_post_names_its_files_and_never_reads_their_bytes():
    select = re.sub(r"\s+", " ", thread_posts._POST_SELECT)
    assert "FROM thread_post_files f WHERE f.post_id = p.post_id" in select
    assert "ORDER BY f.ordinal" in select
    assert "f.post_id = p.quote_post_id" in select
    assert "content" not in select


# -- spots ---------------------------------------------------------------------------

FILE = "66666666-6666-4666-8666-666666666666"
ANCHOR = {"kind": "text", "quote": "capex up 12%"}


async def _spot(**kwargs):
    return await _write(spot=thread_posts.SpotIn(file_id=FILE, anchor=ANCHOR), **kwargs)


@pytest.mark.asyncio
async def test_a_spot_on_a_file_of_the_chat_is_written_with_its_anchor_and_file(
    mock_db_connection, mock_cursor
):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [{"?column?": 1}, {"n": 40}, {"post_id": POST}, _written()]

    assert (await _spot()).created

    lookup = next(s for s in _statements(mock_cursor) if "FROM thread_post_files f JOIN thread_posts p" in s)
    assert "p.thread_id = %s" in lookup
    params = _params(mock_cursor, "INSERT INTO thread_posts")
    assert params["parent"] is None and params["file"] == FILE
    assert params["anchor"] is not None


@pytest.mark.asyncio
async def test_a_spot_on_a_file_of_another_chat_is_refused(mock_db_connection, mock_cursor):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [None]

    with pytest.raises(PostRefused) as caught:
        await _spot()
    assert caught.value.reason == "spot_file_not_found"
    assert not any("INSERT INTO thread_posts" in s for s in _statements(mock_cursor))


@pytest.mark.asyncio
async def test_a_spot_on_the_messages_own_new_file_looks_nothing_up(mock_db_connection, mock_cursor):
    """Its key to the file, written after the post, is checked at commit."""
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [{"n": 40}, {"post_id": POST}, _written()]

    got = await _spot(new_files=(thread_posts.NewFile(FILE, "a.csv", "text/csv", 3, content=b"1,2"),))

    assert got.created
    statements = _statements(mock_cursor)
    assert not any("FROM thread_post_files f JOIN" in s for s in statements)
    post = next(i for i, s in enumerate(statements) if "INSERT INTO thread_posts" in s)
    files = next(i for i, s in enumerate(statements) if "INSERT INTO thread_post_files" in s)
    assert post < files


@pytest.mark.asyncio
async def test_an_anchor_past_its_cap_as_postgres_writes_it_is_refused(
    mock_db_connection, mock_cursor
):
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [{"?column?": 1}, {"n": thread_posts.ANCHOR_MAX_BYTES + 1}]

    with pytest.raises(PostRefused) as caught:
        await _spot()
    assert caught.value.reason == "anchor_too_large"
    assert not any("INSERT INTO thread_posts" in s for s in _statements(mock_cursor))


# -- calls to several bots -----------------------------------------------------------


@pytest.mark.asyncio
async def test_a_chats_open_calls_are_one_per_post_and_bot(mock_db_connection, mock_cursor):
    """Each bot's job is found by its own key, and a job queued before 189
    by the post's alone, for the bot its payload names."""
    from src.server.database.thread_post_calls import open_calls

    mock_cursor.fetchall.return_value = []
    await open_calls(THREAD)
    (statement,) = _statements(mock_cursor)
    assert "JOIN thread_post_calls k ON k.post_id = p.post_id" in statement
    assert "%(hook)s || ':' || c.post_id || ':' || c.bot_id," in statement
    assert "%(hook)s || ':' || c.post_id, %(hook)s || ':' || c.post_id || ':again')" in statement
    assert "AND o.payload->>'bot_id' = c.bot_id::text" in statement
    assert statement.rstrip().endswith("ORDER BY c.post_seq, c.ordinal")


@pytest.mark.asyncio
async def test_a_call_left_unanswered_goes_again_to_the_bot_its_job_named(
    mock_db_connection, mock_cursor
):
    mock_cursor.fetchall.return_value = [{"post_id": POST, "bot_id": BOT, "thread_id": THREAD}]
    mock_cursor.fetchone.return_value = {"?column?": 1}

    assert await thread_posts.call_again_if_left(mock_db_connection, "conv-1", "run-1") == 1

    read, job = _statements(mock_cursor)
    assert "k.bot_id = (o.payload->>'bot_id')::uuid" in read
    assert "a.bot_id = k.bot_id" in read
    assert mock_cursor.execute.call_args.args[1]["key"] == f"bot_mention:{POST}:{BOT}:again"


def test_a_post_reads_the_bots_it_calls_in_its_order():
    assert "ORDER BY c.ordinal) FROM thread_post_calls c" in re.sub(
        r"\s+", " ", thread_posts._POST_SELECT
    )


# -- a call to another workspace's bot, held at the revisions its verdict read ----

HOME_HOLDER = "shared-home"
HOME_WS = "88888888-8888-4888-8888-888888888888"


def _outside(**revisions) -> Member:
    return Member("u-alan", calls=(BOT,), revisions=revisions)


@pytest.mark.asyncio
async def test_a_call_to_another_workspaces_bot_holds_both_revisions_to_its_commit(
    mock_db_connection, mock_cursor
):
    """After both rows are share-locked (the chat's by the writer's reach,
    the bot's workspace's by the caller's), each workspace's access is held
    at the revision the verdict was read at, in id order; one that moved
    since refuses the post for the service to judge again."""
    from src.server.database.shared_workspaces import AccessChanged

    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [
        {"user_id": HOME_HOLDER, "workspace_id": HOME_WS}, {"member_bots": True},
    ]
    with patch.object(
        thread_posts, "hold_access", AsyncMock(side_effect=[None, AccessChanged()])
    ) as hold:
        assert await _refusal(_outside(**{WORKSPACE: 3, HOME_WS: 7})) == "access_changed"
    assert [c.args[1:] for c in hold.await_args_list] == [(WORKSPACE, 3), (HOME_WS, 7)]


@pytest.mark.asyncio
async def test_a_call_whose_bot_moved_since_its_verdict_is_judged_again(
    mock_db_connection, mock_cursor
):
    """The verdict read no revision of the workspace the bot lives in now."""
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [
        {"user_id": HOME_HOLDER, "workspace_id": HOME_WS}, {"member_bots": True},
    ]
    with patch.object(thread_posts, "hold_access", AsyncMock()) as hold:
        assert await _refusal(_outside(**{WORKSPACE: 3})) == "access_changed"
    hold.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_workspace_bots_answer_in_another_workspaces_chat_needs_outside_calls_on(
    mock_db_connection, mock_cursor
):
    """Read under the share lock its caller's reach holds on the bot's
    workspace's row, so an answer never lands after it was turned off."""
    desk = GroupBot(BOT, HOME_HOLDER, HOME_WS, answers=CALL, caller="u-alan", shared=True)
    mock_cursor.rowcount = 1
    mock_cursor.fetchone.side_effect = [
        {"name": "Desk", "handle": "desk", "user_id": HOME_HOLDER, "workspace_id": HOME_WS},
        {"member_bots": True},
        {"bot_outside_calls": False},
    ]
    with pytest.raises(PostRefused) as caught:
        await thread_posts.write_post(NewPost(
            thread_id=THREAD, workspace_id=WORKSPACE, author=desk, text="hi",
            reach=Reach("holder", "org-1", ("t-1",), user_id="u-alan"),
        ))
    assert caught.value.reason == "seat"
    assert any(
        "SELECT bot_outside_calls FROM shared_workspaces WHERE workspace_id = %s" in s
        for s in _statements(mock_cursor)
    )


@pytest.mark.asyncio
async def test_a_workspace_bots_bulk_read_is_bound_to_its_holder_and_workspace(
    mock_db_connection, mock_cursor
):
    mock_cursor.fetchall.return_value = []
    await thread_posts.called_threads(
        BOT, [{"workspace_id": WORKSPACE, "thread_id": None}], limit=21,
        bound=(HOME_HOLDER, HOME_WS),
    )
    (statement,) = _statements(mock_cursor)
    params = mock_cursor.execute.call_args.args[1]
    assert (
        "EXISTS (SELECT 1 FROM bots hb WHERE hb.bot_id = %(bot)s AND hb.user_id = %(holder)s"
        " AND hb.workspace_id = %(home)s::uuid)"
    ) in statement
    assert (params["holder"], params["home"]) == (HOME_HOLDER, HOME_WS)
