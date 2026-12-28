"""Who may post in a shared workspace's group chat, and what a retry gets back
(``services/thread_posts/service.py``). Proven against Postgres in
``tests/integration/test_bot_seats_posts_db.py``."""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from types import SimpleNamespace

from src.server.contracts.group_chat import GroupBot
from src.server.database.shared_workspaces import SharedRow
from src.server.models.thread_post import ThreadPostIn
from src.server.services.account_contract import Team
from src.server.services.shared_workspaces.access import Access, Seat, SharedAccess
from src.server.services.thread_posts import service

from tests.unit.server.thread_rows import thread_row

THREAD = "11111111-1111-4111-8111-111111111111"
WS = "22222222-2222-4222-8222-222222222222"
BOT = "33333333-3333-4333-8333-333333333333"
ME, OTHER = "u-me", "u-other"


CHAT = thread_row(workspace_id=WS, group_chat=True, user_id="shared-x")
SHARED = SharedRow(WS, "shared-x", "org-1", False, ME, "members")


def _row(**overrides) -> dict:
    row = {
        "post_id": "44444444-4444-4444-8444-444444444444", "post_seq": 7, "number": 7, "thread_id": THREAD,
        "author_kind": "member", "user_id": ME, "user_name": "Me", "bot_id": None,
        "bot_name": None, "bot_handle": None, "to_bots": [{"bot_id": BOT, "name": "Mira",
        "handle": "mira"}], "text": "@mira hi", "created_at": datetime.now(timezone.utc),
    }
    row.update(overrides)
    return row


def _access(row: SharedRow = SHARED) -> Access:
    return Access("shared-x", SharedAccess(row, ME, "member", caller_teams=(Team("t-1", "Desk", "member"),)))


@pytest.fixture
def reached():
    with (
        patch.object(service, "get_thread_auth_meta", AsyncMock(return_value=CHAT)),
        patch.object(service.access, "shared_access", AsyncMock(return_value=_access())),
        patch.object(service.seats, "may_act", AsyncMock(return_value=True)),
        patch.object(service.seats, "may_read", return_value=True),
        # Every bot the caller's unless a test says otherwise.
        patch.object(service.posts_db, "bot_owners", AsyncMock(return_value={})) as owners,
        patch.object(service, "_publish", AsyncMock()),
        patch.object(service, "_nudge") as nudge,
    ):
        yield SimpleNamespace(nudge=nudge, owners=owners)


def _written(**overrides) -> service.posts_db.Written:
    return service.posts_db.Written(_row(**overrides), created=True)


def _refusing(reason: str) -> AsyncMock:
    return AsyncMock(side_effect=service.posts_db.PostRefused(reason))


async def _refused(call) -> tuple[int, str]:
    with pytest.raises(HTTPException) as caught:
        await call
    return caught.value.status_code, caught.value.detail["type"]


@pytest.mark.asyncio
async def test_a_member_writes_under_their_own_reach_of_the_workspace(reached):
    """The write holds the rows that grant the caller's reach, so a member
    removed while their files are copied posts nothing."""
    with patch.object(service.posts_db, "write_post", AsyncMock(return_value=_written())) as write:
        await service.post_as_member(ME, THREAD, ThreadPostIn(text="hi", bot_id=BOT))
    (post,) = write.await_args.args
    assert post.reach == service.posts_db.Reach("shared-x", "org-1", ("t-1",))
    assert post.author == service.posts_db.Member(ME, calls=(BOT,), join=False)
    reached.nudge.assert_called_once()


@pytest.mark.asyncio
async def test_a_member_removed_before_the_write_is_no_thread(reached):
    with patch.object(service.posts_db, "write_post", _refusing("thread")):
        with pytest.raises(HTTPException) as caught:
            await service.post_as_member(ME, THREAD, ThreadPostIn(text="hi"))
    assert caught.value.status_code == 404


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reason, member_bots, answer",
    [
        ("seat", True, (403, "bot_not_seated")),
        ("seat", False, (403, "member_bots_off")),
        ("not_your_bot", True, (403, "not_your_bot")),
        ("member_bots_off", True, (403, "member_bots_off")),
    ],
)
async def test_a_call_is_refused_under_the_posts_locks(reached, reason, member_bots, answer):
    """A bot not in the chat is the caller's to add, a workspace whose
    managers turned members' bots off is theirs to turn on, and a bot is
    called by its owner alone; each settled where the post is written."""
    row = SharedRow(WS, "shared-x", "org-1", False, ME, "members", member_bots=member_bots)
    with (
        patch.object(service.access, "shared_access", AsyncMock(return_value=_access(row))),
        patch.object(service.posts_db, "write_post", _refusing(reason)),
    ):
        assert await _refused(
            service.post_as_member(ME, THREAD, ThreadPostIn(text="hi", bot_id=BOT))
        ) == answer
    reached.nudge.assert_not_called()


@pytest.mark.asyncio
async def test_joining_a_bot_goes_with_the_post(reached):
    """The browser no longer seats the bot first: the post does, in its
    transaction, so a refused post leaves no seat."""
    body = ThreadPostIn(text="hi", bot_id=BOT, join_bot=True)
    with patch.object(service.posts_db, "write_post", AsyncMock(return_value=_written())) as write:
        await service.post_as_member(ME, THREAD, body)
    assert write.await_args.args[0].author == service.posts_db.Member(ME, calls=(BOT,), join=True)


@pytest.mark.asyncio
async def test_a_member_calls_several_bots_each_once_in_the_order_named(reached):
    """Ids are compared as the column holds them, so one bot named twice in
    two spellings is called once."""
    rex = "88888888-8888-4888-8888-888888888888"
    body = ThreadPostIn(text="hi", bot_ids=[rex, BOT.upper(), BOT], join_bot=True)
    with patch.object(service.posts_db, "write_post", AsyncMock(return_value=_written())) as write:
        await service.post_as_member(ME, THREAD, body)
    assert write.await_args.args[0].author == service.posts_db.Member(
        ME, calls=(rex, BOT), join=True
    )


@pytest.mark.asyncio
async def test_a_bot_id_that_is_no_id_refuses_the_whole_post(reached):
    body = ThreadPostIn(text="hi", bot_ids=[BOT, "not-an-id"])
    with patch.object(service.posts_db, "write_post", AsyncMock()) as write:
        assert await _refused(service.post_as_member(ME, THREAD, body)) == (403, "bot_not_seated")
    write.assert_not_awaited()


@pytest.fixture
def others_bot(reached):
    """BOT is OTHER's, seated where it covers the chat; ``allows`` says
    whether OTHER lets others call it."""
    reached.owners.return_value = {BOT: OTHER}
    seat = {"owner_id": OTHER, "bot_name": "Mira", "bot_handle": "mira"}
    with (
        patch.object(service.seats, "seat_counts", AsyncMock(return_value=seat)) as counts,
        patch.object(service.calling, "others_may_call", AsyncMock(return_value=True)) as allows,
        patch.object(service.calling, "denied_by", AsyncMock(return_value=None)) as denied_by,
    ):
        yield SimpleNamespace(counts=counts, allows=allows, denied_by=denied_by)


@pytest.mark.asyncio
async def test_a_member_calls_anothers_bot_its_owner_lets_them_call(others_bot):
    """No bots of their own needed: only the chat, the seat and the owner's
    leave, which the write is told of."""
    with (
        patch.object(service.seats, "may_act", AsyncMock(return_value=False)) as may_act,
        patch.object(service.posts_db, "write_post", AsyncMock(return_value=_written())) as write,
    ):
        await service.post_as_member(ME, THREAD, ThreadPostIn(text="hi", bot_ids=[BOT]))
    assert write.await_args.args[0].author == service.posts_db.Member(
        ME, calls=(BOT,), others=frozenset({BOT})
    )
    may_act.assert_not_awaited()
    others_bot.allows.assert_awaited_once_with(OTHER)
    others_bot.counts.assert_awaited_once_with(BOT, WS, THREAD)


@pytest.mark.asyncio
async def test_anothers_bot_whose_owner_does_not_let_others_call_it_is_refused(others_bot):
    others_bot.allows.return_value = False
    with patch.object(service.posts_db, "write_post", AsyncMock()) as write:
        with pytest.raises(HTTPException) as caught:
            await service.post_as_member(ME, THREAD, ThreadPostIn(text="hi", bot_ids=[BOT]))
    assert (caught.value.status_code, caught.value.detail["type"]) == (403, "not_your_bot")
    assert "has not let others call it" in caught.value.detail["message"]
    write.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "setter, who", [("organization", "Your organization"), ("deployment", "This deployment")]
)
async def test_a_call_a_rule_blocks_is_not_put_on_the_bots_owner(others_bot, setter, who):
    """The owner cannot lift the rule, so the refusal does not send anyone
    to ask them."""
    others_bot.allows.return_value = False
    others_bot.denied_by.return_value = setter
    with patch.object(service.posts_db, "write_post", AsyncMock()) as write:
        with pytest.raises(HTTPException) as caught:
            await service.post_as_member(ME, THREAD, ThreadPostIn(text="hi", bot_ids=[BOT]))
    assert (caught.value.status_code, caught.value.detail["type"]) == (403, "not_your_bot")
    assert caught.value.detail["message"].startswith(f"{who} does not let")
    assert "owner" not in caught.value.detail["message"]
    # The caller's own organization's rule: the owner's may be another's.
    others_bot.denied_by.assert_awaited_once_with(ME)
    write.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "join, answer", [(True, (403, "join_not_your_bot")), (False, (403, "bot_not_seated"))]
)
async def test_anothers_bot_is_called_only_where_it_sits(others_bot, join, answer):
    """Only its owner places it, so a join that would seat it is refused as
    such, and without one it is not in the chat."""
    others_bot.counts.return_value = None
    body = ThreadPostIn(text="hi", bot_ids=[BOT], join_bot=join)
    with patch.object(service.posts_db, "write_post", AsyncMock()) as write:
        assert await _refused(service.post_as_member(ME, THREAD, body)) == answer
    write.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_join_with_anothers_bot_already_here_seats_only_the_callers(others_bot):
    rex = "88888888-8888-4888-8888-888888888888"
    body = ThreadPostIn(text="hi", bot_ids=[rex, BOT], join_bot=True)
    with patch.object(service.posts_db, "write_post", AsyncMock(return_value=_written())) as write:
        await service.post_as_member(ME, THREAD, body)
    assert write.await_args.args[0].author == service.posts_db.Member(
        ME, calls=(rex, BOT), join=True, others=frozenset({BOT})
    )


@pytest.mark.asyncio
async def test_a_call_of_the_callers_own_bot_still_needs_their_bots_on(others_bot):
    """Calling another's bot beside one's own does not lift the own bot's rule."""
    rex = "88888888-8888-4888-8888-888888888888"
    with (
        patch.object(service.seats, "may_act", AsyncMock(return_value=False)),
        patch.object(service.posts_db, "write_post", AsyncMock()) as write,
    ):
        with pytest.raises(HTTPException) as caught:
            await service.post_as_member(ME, THREAD, ThreadPostIn(text="hi", bot_ids=[rex, BOT]))
    assert caught.value.status_code == 404
    write.assert_not_awaited()


def test_joining_takes_a_bot_to_call():
    with pytest.raises(ValueError):
        ThreadPostIn(text="hi", join_bot=True)


@pytest.mark.asyncio
async def test_a_bot_id_that_is_no_uuid_is_no_bot_here(reached):
    with patch.object(service.posts_db, "write_post", AsyncMock()) as write:
        assert await _refused(
            service.post_as_member(ME, THREAD, ThreadPostIn(text="hi", bot_id="nope"))
        ) == (403, "bot_not_seated")
    write.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_retry_gets_the_first_post_and_writes_nothing(reached):
    with (
        patch.object(service.posts_db, "by_request_key", AsyncMock(return_value=_row())),
        patch.object(service.posts_db, "write_post", AsyncMock()) as write,
    ):
        got = await service.post_as_member(
            ME, THREAD, ThreadPostIn(text="hi", bot_id=BOT, request_key="k")
        )
    assert not got.created and got.post.to_bots[0].handle == "mira"
    write.assert_not_awaited()
    service._publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_plain_post_calls_no_bot_and_asks_nothing_of_the_bots_feature(reached):
    """A message to the room needs no seat, so a person with bots off posts."""
    plain = _written(to_bots=[])
    with (
        patch.object(service.seats, "may_act", AsyncMock(return_value=False)) as may_act,
        patch.object(service.posts_db, "write_post", AsyncMock(return_value=plain)) as write,
    ):
        got = await service.post_as_member(ME, THREAD, ThreadPostIn(text="hello all"))
    assert got.created
    may_act.assert_not_awaited()
    reached.nudge.assert_not_called()
    assert write.await_args.args[0].author == service.posts_db.Member(ME)


@pytest.mark.asyncio
async def test_calling_a_bot_needs_the_callers_bots_on(reached):
    with (
        patch.object(service.seats, "may_act", AsyncMock(return_value=False)),
        patch.object(service.posts_db, "write_post", AsyncMock()) as write,
    ):
        with pytest.raises(HTTPException) as caught:
            await service.post_as_member(ME, THREAD, ThreadPostIn(text="hi", bot_id=BOT))
    assert caught.value.status_code == 404
    write.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_thread_that_is_no_group_chat_takes_no_posts():
    with (
        patch.object(service, "get_thread_auth_meta", AsyncMock(return_value={"workspace_id": WS, "group_chat": False})),
        patch.object(service.access, "thread_access", AsyncMock(return_value=Access("x"))),
        patch.object(service.posts_db, "write_post", AsyncMock()) as write,
    ):
        assert await _refused(service.post_as_member(ME, THREAD, ThreadPostIn(text="hi"))) == (
            409, "not_a_group_chat"
        )
        assert await _refused(service.read_posts(ME, THREAD)) == (409, "not_a_group_chat")
    write.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_group_chat_is_reached_as_its_shared_workspace_is():
    """Always shared with its workspace, so no thread rule is read for it;
    one the caller does not reach answers as no thread."""
    lost = service.access.NoAccess(status_code=404, detail="Thread not found")
    with (
        patch.object(service, "get_thread_auth_meta", AsyncMock(return_value=CHAT)),
        patch.object(service.access, "shared_access", AsyncMock(side_effect=lost)) as shared,
        patch.object(service.access, "thread_access", AsyncMock()) as thread_rule,
    ):
        with pytest.raises(HTTPException) as caught:
            await service.reach_chat(ME, THREAD)
    assert (caught.value.status_code, caught.value.detail) == (404, "Thread not found")
    shared.assert_awaited_once_with(WS, "shared-x", ME, noun="Thread")
    thread_rule.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_bot_may_not_post_in_a_thread_that_is_no_group_chat():
    with patch.object(service, "get_thread_auth_meta", AsyncMock(return_value={"workspace_id": WS, "group_chat": False})):
        assert await service.bot_may_post(BOT, ME, THREAD) == "thread_not_found"


@pytest.fixture
def seated():
    """A group chat the bot's seat covers and counts in, for its owner, where
    no member has called it."""
    with (
        patch.object(service, "get_thread_auth_meta", AsyncMock(return_value=CHAT)) as meta,
        patch.object(service.seats, "seat_counts",
                     AsyncMock(return_value={"bot_id": BOT, "owner_id": ME})) as counts,
        patch.object(service.posts_db, "was_called", AsyncMock(return_value=False)) as called,
    ):
        yield SimpleNamespace(meta=meta, counts=counts, called=called)


@pytest.mark.asyncio
async def test_a_seat_alone_lets_a_bot_post(seated):
    assert await service.bot_may_post(BOT, ME, THREAD) is None
    seated.called.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "meta, seat, refusal",
    [
        ({"workspace_id": WS, "group_chat": False}, None, "thread_not_found"),
        (CHAT, None, "not_seated"),
        (CHAT, {"bot_id": BOT, "owner_id": OTHER}, "not_seated"),
    ],
    ids=["no-group-chat", "no-seat", "another-owners-seat"],
)
async def test_a_bot_that_may_not_post_may_not_read_and_its_calls_are_not_read(
    seated, meta, seat, refusal
):
    seated.meta.return_value = meta
    seated.counts.return_value = seat
    assert await service.bot_may_read(BOT, ME, THREAD) == refusal
    seated.called.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("called, refusal", [(False, "not_called"), (True, None)])
async def test_a_seated_bot_reads_only_a_chat_it_was_called_in(seated, called, refusal):
    seated.called.return_value = called
    assert await service.bot_may_read(BOT, ME, THREAD.upper()) == refusal
    seated.called.assert_awaited_once_with(BOT, THREAD)


# -- a bot's post ----------------------------------------------------------------


GROUP_BOT = GroupBot(BOT, ME, workspace_id="w-bot", answers="55555555-5555-4555-8555-555555555555")


@pytest.fixture
def bot_reaches():
    with (
        patch.object(service, "get_thread_auth_meta", AsyncMock(return_value=CHAT)),
        patch.object(service.seats, "seat_of",
                     AsyncMock(return_value=Seat("org-1", (Team("t-1", "Desk", "member"),)))) as seat_of,
        patch.object(service, "_publish", AsyncMock()),
    ):
        yield seat_of


@pytest.mark.asyncio
async def test_a_bots_post_is_written_under_its_owners_reach_and_names_its_call(bot_reaches):
    """Its seat, the call and its owner's reach are checked once, where the
    post is written, and the post names the call it answers."""
    answer = _written(author_kind="bot", bot_id=BOT, bot_name="Mira", bot_handle="mira",
                      to_bots=[])
    with (
        patch.object(service.seats, "seat_counts", AsyncMock()) as counts,
        patch.object(service.posts_db, "was_called", AsyncMock()) as called,
        patch.object(service.posts_db, "write_post", AsyncMock(return_value=answer)) as write,
    ):
        await service.write_bot_post(GROUP_BOT, THREAD, "done", request_key="k")
    (post,) = write.await_args.args
    assert post.author is GROUP_BOT and post.reach == service.posts_db.Reach(
        "shared-x", "org-1", ("t-1",)
    )
    bot_reaches.assert_awaited_once_with(ME, unknown_raises=False)
    counts.assert_not_awaited()
    called.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("quote_id, parent_id", [(None, None), ("q-1", None), ("q-1", "p-1")])
async def test_a_bots_post_carries_the_post_it_quotes_and_the_message_it_is_under(
    bot_reaches, quote_id, parent_id
):
    answer = _written(author_kind="bot", bot_id=BOT, to_bots=[])
    with patch.object(service.posts_db, "write_post", AsyncMock(return_value=answer)) as write:
        await service.write_bot_post(GROUP_BOT, THREAD, "done", quote_id=quote_id, parent_id=parent_id)
    (post,) = write.await_args.args
    assert (post.quote_post_id, post.parent_id) == (quote_id, parent_id)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reason, answer",
    [("thread", "thread_not_found"), ("seat", "not_seated"),
     ("parent_not_found", "message_not_found"), ("comment_on_comment", "message_not_found"),
     ("quote_not_found", "quote_not_found"), ("quote_elsewhere", "quote_not_found"),
     ("held_bytes", "files_held_full")],
)
async def test_a_bots_post_refused_under_its_locks_says_why(bot_reaches, reason, answer):
    with patch.object(service.posts_db, "write_post", _refusing(reason)):
        with pytest.raises(service.BotMayNotPost) as caught:
            await service.write_bot_post(GROUP_BOT, THREAD, "done")
    assert caught.value.reason == answer


@pytest.mark.asyncio
async def test_a_bot_whose_owner_may_not_have_bots_posts_nothing(bot_reaches):
    bot_reaches.return_value = None
    with patch.object(service.posts_db, "write_post", AsyncMock()) as write:
        with pytest.raises(service.BotMayNotPost) as caught:
            await service.write_bot_post(GROUP_BOT, THREAD, "done")
    assert caught.value.reason == "not_seated"
    write.assert_not_awaited()


# -- files stored for a post ----------------------------------------------------------


NEW_FILE = service.posts_db.NewFile("66666666-6666-4666-8666-666666666666", "a.csv", "text/csv", 3,
                                    object_key="k")


def _with_file() -> service.posts_db.NewPost:
    return service.posts_db.NewPost(
        thread_id=THREAD, workspace_id=WS, author=service.posts_db.Member(ME),
        reach=service.posts_db.Reach("shared-x", "org-1"), text="", new_files=(NEW_FILE,),
    )


@pytest.mark.asyncio
async def test_a_write_whose_end_is_unknown_keeps_the_files_it_may_hold():
    """A commit whose answer is lost may have taken the files: deleting them
    would leave a post with no bytes. An orphan object is the lesser loss."""
    with (
        patch.object(service.posts_db, "write_post", AsyncMock(side_effect=OSError("reset"))),
        patch.object(service.stored_files, "discard", AsyncMock()) as discard,
    ):
        with pytest.raises(OSError):
            await service._written(_with_file())
    discard.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["refused", "retry"])
async def test_files_no_post_took_are_deleted(outcome):
    write = (_refusing("held_bytes") if outcome == "refused" else AsyncMock(
        return_value=service.posts_db.Written(_row(), created=False)))
    with (
        patch.object(service.posts_db, "write_post", write),
        patch.object(service.stored_files, "discard", AsyncMock()) as discard,
    ):
        try:
            await service._written(_with_file())
        except service.posts_db.PostRefused:
            pass
    discard.assert_awaited_once_with((NEW_FILE,))


@pytest.mark.asyncio
async def test_posts_are_read_a_page_at_a_time(reached):
    """The page's comment lines in one read, and on the newest page the
    messages with comments the reader has not seen."""
    page = AsyncMock(return_value=([_row(), _row(post_id="p-2", number=8)], True))
    summary = {
        "count": 2, "last_at": datetime.now(timezone.utc), "last_post_id": "c-2", "last_seq": 9,
        "people": [{"author_kind": "member", "user_id": OTHER, "user_name": "Other"}],
    }
    sums = AsyncMock(return_value={"p-2": summary})
    unseen = AsyncMock(return_value=[{"post_id": "p-2", "count": 1, "first_seq": 9}])
    with (
        patch.object(service.posts_db, "page", page),
        patch.object(service.posts_db, "comment_summaries", sums),
        patch.object(service.posts_db, "unseen_comments", unseen),
    ):
        got = await service.read_posts(ME, THREAD, limit=7)
    assert got.has_more and [p.comments for p in got.posts][0] is None
    assert [p.number for p in got.posts] == [7, 8]
    assert got.posts[1].comments.count == 2 and got.posts[1].comments.people[0].name == "Other"
    assert [u.model_dump() for u in got.unseen_comments] == [{"post_id": "p-2", "count": 1, "first_seq": 9}]
    page.assert_awaited_once_with(THREAD, limit=7, before_post=None, parent=None)
    sums.assert_awaited_once_with([_row()["post_id"], "p-2"])
    unseen.assert_awaited_once_with(THREAD, ME)


@pytest.mark.asyncio
async def test_an_older_page_names_no_unseen_comments(reached):
    with (
        patch.object(service.posts_db, "has_post", AsyncMock(return_value=True)) as has,
        patch.object(service.posts_db, "page", AsyncMock(return_value=([], False))),
        patch.object(service.posts_db, "comment_summaries", AsyncMock(return_value={})),
        patch.object(service.posts_db, "unseen_comments", AsyncMock()) as unseen,
    ):
        got = await service.read_posts(ME, THREAD, before=THREAD)
    assert got.unseen_comments == []
    unseen.assert_not_awaited()
    # The page's before must be a message of the chat, not a comment.
    has.assert_awaited_once_with(THREAD, THREAD, parent=None)


@pytest.mark.asyncio
async def test_a_before_that_is_no_post_of_the_chat_is_refused(reached):
    with patch.object(service.posts_db, "has_post", AsyncMock(return_value=False)):
        assert await _refused(service.read_posts(ME, THREAD, before=THREAD)) == (404, "post_not_found")


@pytest.mark.asyncio
async def test_a_messages_comments_are_its_own_page(reached):
    parent = _row(post_id="p-1")
    with (
        patch.object(service.posts_db, "top_post", AsyncMock(return_value=parent)) as top,
        patch.object(service.posts_db, "has_post", AsyncMock(return_value=True)) as has,
        patch.object(
            service.posts_db, "page",
            AsyncMock(return_value=([_row(post_id="c-1", parent_id="p-1")], False)),
        ) as page,
        patch.object(service.posts_db, "comment_summaries", AsyncMock(return_value={})),
    ):
        post, comments, more = await service.read_comments(ME, THREAD, "p-1", before=WS, limit=3)
    top.assert_awaited_once_with(THREAD, "p-1")
    has.assert_awaited_once_with(THREAD, WS, parent="p-1")
    page.assert_awaited_once_with(THREAD, limit=3, before_post=WS, parent="p-1")
    assert (post.post_id, [c.parent_id for c in comments], more) == ("p-1", ["p-1"], False)


@pytest.mark.asyncio
async def test_a_comment_or_a_stranger_has_no_comments_to_read(reached):
    with patch.object(service.posts_db, "top_post", AsyncMock(return_value=None)):
        assert await _refused(service.read_comments(ME, THREAD, "c-1")) == (404, "post_not_found")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "refusal, answer",
    [
        ("parent_not_found", (404, "post_not_found")),
        ("quote_not_found", (404, "post_not_found")),
        ("comment_on_comment", (409, "comment_on_comment")),
        ("quote_elsewhere", (409, "quote_elsewhere")),
    ],
)
async def test_what_a_post_points_at_is_refused_by_its_kind(reached, refusal, answer):
    body = ThreadPostIn(text="hi", parent_id=THREAD, quote={"post_id": BOT, "text": "w"})
    with patch.object(service.posts_db, "write_post", _refusing(refusal)) as write:
        assert await _refused(service.post_as_member(ME, THREAD, body)) == answer
    post = write.await_args.args[0]
    assert (post.parent_id, post.quote_post_id, post.quote_text) == (THREAD, BOT, "w")


@pytest.mark.asyncio
@pytest.mark.parametrize("body", [{"parent_id": "nope"}, {"quote": {"post_id": "nope"}}])
async def test_an_id_that_is_no_post_is_refused_before_the_write(reached, body):
    with patch.object(service.posts_db, "write_post", AsyncMock()) as write:
        got = await _refused(service.post_as_member(ME, THREAD, ThreadPostIn(text="hi", **body)))
    assert got == (404, "post_not_found")
    write.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_comment_goes_out_with_its_messages_new_line():
    parent = "55555555-5555-4555-8555-555555555555"
    row = _row(to_bots=[], parent_id=parent)
    summary = {
        "count": 3, "last_at": datetime.now(timezone.utc), "last_post_id": row["post_id"],
        "last_seq": 7, "people": [],
    }
    with (
        patch.object(service.posts_db, "comment_summaries", AsyncMock(return_value={parent: summary})),
        patch.object(service, "publish_user_event", AsyncMock()) as publish,
    ):
        await service._publish(service.thread_post(row), WS, "org-1")
    event = publish.await_args.args[1]
    assert event["post"]["parent_id"] == parent
    assert event["parent"]["post_id"] == parent and event["parent"]["comments"]["count"] == 3


@pytest.mark.asyncio
async def test_a_members_post_goes_out_with_the_key_its_page_sent_it_under():
    """The event may reach the sender's page before the request's answer: by
    the key, that page knows the post for the message it is still sending.
    The key rides beside the post, never in it, as the post's own fields
    are what every reader is shown."""
    row = _row(to_bots=[])
    with patch.object(service, "publish_user_event", AsyncMock()) as publish:
        await service._publish(service.thread_post(row), WS, "org-1", request_key="k-1")
        keyed = publish.await_args.args[1]
        await service._publish(service.thread_post(row), WS, "org-1")
        unkeyed = publish.await_args.args[1]
    assert keyed["request_key"] == "k-1"
    assert "request_key" not in keyed["post"]
    assert "request_key" not in unkeyed


@pytest.mark.asyncio
async def test_a_member_post_publishes_its_key_and_a_bot_post_none(reached):
    plain = _written(to_bots=[])
    with (
        patch.object(service.posts_db, "by_request_key", AsyncMock(return_value=None)),
        patch.object(service.posts_db, "write_post", AsyncMock(return_value=plain)),
    ):
        await service.post_as_member(ME, THREAD, ThreadPostIn(text="hello all", request_key="k-1"))
    assert service._publish.await_args.kwargs == {"request_key": "k-1"}

    answer = _written(author_kind="bot", bot_id=BOT, bot_name="Mira", bot_handle="mira",
                      to_bots=[])
    with (
        patch.object(service, "get_thread_auth_meta", AsyncMock(return_value=CHAT)),
        patch.object(service.seats, "seat_of",
                     AsyncMock(return_value=Seat("org-1", (Team("t-1", "Desk", "member"),)))),
        patch.object(service, "_publish", AsyncMock()) as published,
        patch.object(service.posts_db, "write_post", AsyncMock(return_value=answer)),
    ):
        await service.write_bot_post(GROUP_BOT, THREAD, "done", request_key="k-2")
    assert "request_key" not in published.await_args.kwargs


def test_a_quote_names_a_post_and_may_carry_words():
    assert ThreadPostIn(text="hi", quote={"post_id": BOT}).quote.text is None
    with pytest.raises(ValueError):
        ThreadPostIn(text="hi", quote={"post_id": BOT, "text": "w", "whole": True})


@pytest.mark.parametrize("text", ["", "   \n", "x" * 20001])
def test_a_post_is_one_to_twenty_thousand_characters_of_something(text):
    with pytest.raises(ValueError):
        ThreadPostIn(text=text, bot_id=BOT)




def _quoting(**more) -> dict:
    return _row(**{
        "quote_post_id": "q-1", "quote_author_kind": "bot", "quote_user_id": OTHER,
        "quote_user_name": "Other", "quote_bot_id": "b-9", "quote_bot_name": "Kit",
        "quote_bot_handle": "kit", "quote_text": None, "quote_post_text": "x" * 1000,
        "quote_post_chars": 4000, **more,
    })


def test_a_whole_quote_shows_the_posts_start_and_its_writer():
    from src.server.models.thread_post import QUOTE_WHOLE_CHARS, thread_post

    quote = thread_post(_quoting()).quote
    assert quote.whole and quote.post_id == "q-1"
    assert len(quote.text) == QUOTE_WHOLE_CHARS == 500 and quote.text.endswith("…")
    assert (quote.author.kind, quote.author.name, quote.author.owner_name) == ("bot", "Kit", "Other")
    words = thread_post(_quoting(quote_text="the words")).quote
    assert (words.text, words.whole) == ("the words", False)
    # The original gone, its words stay and nobody is named.
    gone = thread_post(_quoting(quote_post_id=None, quote_author_kind=None, quote_text="kept")).quote
    assert (gone.post_id, gone.author, gone.text) == (None, None, "kept")
    assert thread_post(_row()).quote is None


def test_a_comment_carries_no_comment_line():
    from src.server.models.thread_post import thread_post

    summary = {"count": 1, "last_at": datetime.now(timezone.utc), "last_post_id": "c", "last_seq": 1, "people": []}
    assert thread_post(_row(parent_id=THREAD), summary).comments is None
    assert thread_post(_row(), summary).comments.count == 1
