"""A seated bot's group chats in ``send_message``: a ``group:`` target, a
message's or comment's address, ``quote``, and the tools of a bot with no
seat left exactly as they were (``conversation.build_conversation_tools``,
``part._tool_sets``). Reading a group chat is ``la groups``
(``tests/unit/server/services/test_bot_group_reads.py``)."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import src.server.agent_runtime.part as part
import src.tools.messaging.conversation as conv
import src.tools.messaging.tools as mtools
from harness.agent.parts import ToolBuild
from src.server.contracts import group_chat as names
from src.server.contracts.group_chat import GroupBot
from src.server.contracts.message_refs import OwnChat
from src.server.database import thread_posts as posts_db
from src.server.services.thread_handles import HandledThread
from src.server.services.thread_posts.service import BotMayNotPost, Posted
from src.tools.messaging import group_chat

THREAD = "11111111-1111-4111-8111-111111111111"
BOT = GroupBot("b-1", "u-alan")
FOUND = HandledThread(thread_id=THREAD, workspace_id="w-1", handle="tsmc-4821", title="TSMC")
#: The bot's own chat, where a send with no target posts.
CHAT = OwnChat("99999999-9999-4999-8999-999999999999", "ada-bots-1234", 3)


def test_the_noun_and_the_address_are_said_in_one_place():
    assert (names.GROUP_CHAT, names.GROUP_CHATS, names.GROUP_PREFIX) == ("group chat", "group chats", "group:")
    assert names.group_address("tsmc-4821") == "group:tsmc-4821"
    assert names.is_group_address(" GROUP:tsmc-4821") and not names.is_group_address("thread:tsmc-4821")
    assert names.group_ref("group: tsmc-4821 ") == "tsmc-4821"
    assert names.message_address("tsmc-4821", 53) == "group:tsmc-4821#53"


def _row(number: int, parent: int | None = None, to_bot: str | None = None) -> dict:
    return {
        "post_id": f"p-{number}", "number": number, "to_bots": [{"bot_id": to_bot}] if to_bot else [],
        "parent_id": f"p-{parent}" if parent else None, "parent_number": parent,
    }


#: The chat's posts by number: #50 and #53 are messages, #60 and #61
#: comments on #53, #70 a comment on #50. #80 and #62 (on #53) call this
#: bot; #81 calls another member's.
POSTS = {
    50: _row(50), 53: _row(53), 60: _row(60, 53), 61: _row(61, 53), 70: _row(70, 50),
    80: _row(80, to_bot="b-1"), 62: _row(62, 53, to_bot="b-1"), 81: _row(81, to_bot="b-other"),
}


@pytest.fixture
def reach():
    """The bot may use the group chat; its post is written as #57."""
    write = AsyncMock(
        return_value=Posted(post=SimpleNamespace(post_id="p-57", number=57, files=[]), created=True)
    )
    with (
        patch("src.server.services.thread_handles.resolve", AsyncMock(return_value=FOUND)) as resolve,
        patch("src.server.services.thread_posts.service.bot_may_post", AsyncMock(return_value=None)) as may,
        # A post never asks whether the bot may read: were it asked, the bot
        # was never called.
        patch(
            "src.server.services.thread_posts.service.bot_may_read",
            AsyncMock(return_value="not_called"),
        ) as may_read,
        patch("src.server.services.thread_posts.service.write_bot_post", write),
        patch.object(
            posts_db, "numbered", AsyncMock(side_effect=lambda thread, n: POSTS.get(n))
        ) as numbered,
        patch.object(posts_db, "moved_on", AsyncMock(return_value=False)) as moved_on,
        patch(
            "src.server.database.agent_messages.read_thread",
            AsyncMock(return_value={"title": "TSMC capex", "workspace_name": "Semis coverage"}),
        ),
    ):
        yield SimpleNamespace(
            resolve=resolve, may=may, may_read=may_read, write=write, numbered=numbered,
            moved_on=moved_on,
        )


def _failed(code: str, line: str) -> tuple[str, None]:
    return f"status: failed\ncode: {code}\n{line}", None


# -- send_message ----------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_post_to_a_group_chat_says_where_it_went_and_its_number(reach):
    text, artifact = await group_chat.post_to_group(
        BOT, "group:tsmc-4821", "the answer", None, "call-1"
    )
    assert text == "status: sent\nto: group:tsmc-4821, as tsmc-4821#57"
    assert artifact == {
        "type": "thread_post", "post_id": "p-57", "thread_id": THREAD,
        "thread_handle": "tsmc-4821", "thread_title": "TSMC capex",
        "workspace_name": "Semis coverage", "parent_post_id": None,
        "files": [],
    }
    reach.resolve.assert_awaited_once_with("u-alan", "tsmc-4821", within=None)
    reach.may.assert_awaited_once_with("b-1", "u-alan", THREAD, caller=None)
    # The seat alone lets it post: whether it was called is never read.
    reach.may_read.assert_not_awaited()
    reach.numbered.assert_not_awaited()
    # The call's id is the post's request key: a retried call writes one post.
    reach.write.assert_awaited_once_with(
        BOT, THREAD, "the answer", request_key="call-1", parent_id=None, quote_id=None,
        files=[],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "text, files, line",
    [
        ("hi", [f"f{i}.csv" for i in range(11)], "11 files given; a message carries at most 10."),
        ("hi", ["x" * 1025], "A file path is 1025 characters; the limit is 1024."),
        ("  ", None, "Nothing to send: pass the message as text."),
        ("\x00", None, "Nothing to send: pass the message as text."),
        ("x" * 20_001, None, "The text is 20001 characters; the limit is 20000. Split it across messages."),
    ],
)
async def test_a_post_refused_before_it_is_written(reach, text, files, line):
    got = await group_chat.post_to_group(BOT, "group:tsmc-4821", text, files, "c")
    assert got == _failed("invalid_request", line)
    reach.write.assert_not_awaited()


def _unreached(ref: str) -> tuple[str, None]:
    return _failed(
        "group_chat_not_found",
        f'No group chat you can reach is "{ref}". `la message targets` lists the ones you can.',
    )


REFUSED = {
    "not_seated": (
        "You are not in that group chat. The user can add you if its workspace allows "
        "members' bots."
    ),
}


@pytest.mark.asyncio
async def test_an_address_no_group_chat_answers_to(reach):
    reach.resolve.return_value = None
    assert await group_chat.post_to_group(BOT, "group:nope-1234", "hi", None, "c") == _unreached("nope-1234")
    reach.resolve.reset_mock()
    # Nothing after the prefix names no chat; nothing is asked of the database.
    assert await group_chat.post_to_group(BOT, "group:", "hi", None, "c") == _unreached("")
    reach.resolve.assert_not_awaited()
    reach.write.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["not_seated", "thread_not_found"])
@pytest.mark.parametrize("where", ["reach", "write"])
async def test_each_refusal_says_what_to_do(reach, reason, where):
    """The same words whether the reach refuses before the write or the
    write under its locks."""
    expected = (
        _unreached("tsmc-4821")
        if reason == "thread_not_found"
        else _failed(reason, REFUSED[reason])
    )
    if where == "reach":
        reach.may.return_value = reason
    else:
        reach.write.side_effect = BotMayNotPost(reason)
    assert await group_chat.post_to_group(BOT, "group:tsmc-4821", "hi", None, "c") == expected


def _no_message(number: int) -> tuple[str, None]:
    return _failed(
        "message_not_found",
        f"group:tsmc-4821 has no message #{number}. `la groups read group:tsmc-4821` shows its latest, "
        "if you were called there.",
    )


@pytest.mark.asyncio
async def test_a_number_that_is_no_message_says_how_to_read_the_chat(reach):
    assert await group_chat.post_to_group(BOT, "group:tsmc-4821#54", "hi", None, "c") == _no_message(54)
    reach.numbered.assert_awaited_once_with(THREAD, 54)
    reach.write.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_bot_that_may_not_use_the_chat_learns_nothing_of_its_messages(reach):
    reach.may.return_value = "not_seated"
    got = await group_chat.post_to_group(BOT, "group:tsmc-4821#53", "hi", None, "c")
    assert got == _failed("not_seated", REFUSED["not_seated"])
    reach.numbered.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "target, where",
    [
        (f"group:{THREAD}", f"group:{THREAD}"),
        (f"group:{THREAD}#53", f"the comments on group:{THREAD}#53"),
    ],
)
async def test_a_chat_named_by_its_id_is_reported_by_its_id(reach, target, where):
    """The listing names a chat by id when its handle would not reach it, so
    what the bot reads back, the new message's id included, names the chat
    the same way and reaches it again."""
    text, artifact = await group_chat.post_to_group(BOT, target, "agreed", None, "c")
    assert text == f"status: sent\nto: {where}, as {THREAD}#57"
    assert artifact["thread_handle"] == "tsmc-4821"


@pytest.mark.asyncio
async def test_a_message_missing_from_a_chat_named_by_its_id_is_refused_by_its_id(reach):
    reach.numbered.return_value = None
    text, _ = await group_chat.post_to_group(BOT, f"group:{THREAD}#99", "agreed", None, "c")
    assert f"group:{THREAD} has no message #99. `la groups read group:{THREAD}`" in text


@pytest.mark.asyncio
@pytest.mark.parametrize("target", ["group:tsmc-4821#53", "GROUP: tsmc-4821 #53", "group:tsmc-4821#60"])
async def test_a_message_or_comment_address_comments_under_the_message(reach, target):
    """``#60`` is a comment on #53: the post goes under #53, as comments
    hold no comments of their own."""
    text, artifact = await group_chat.post_to_group(BOT, target, "agreed", None, "c")
    assert text == "status: sent\nto: the comments on group:tsmc-4821#53, as tsmc-4821#57"
    assert artifact["parent_post_id"] == "p-53"
    assert reach.write.await_args.kwargs["parent_id"] == "p-53"


@pytest.mark.asyncio
async def test_a_write_that_finds_the_message_gone_says_so(reach):
    reach.write.side_effect = BotMayNotPost("message_not_found")
    assert await group_chat.post_to_group(BOT, "group:tsmc-4821#53", "hi", None, "d") == _no_message(53)


# -- quote ------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "target, quote",
    [
        ("group:tsmc-4821", "50"),  # a message quotes a message
        ("group:tsmc-4821", "#53"),
        ("group:tsmc-4821#53", "tsmc-4821#53"),  # a comment quotes its message
        ("group:tsmc-4821#53", "group:tsmc-4821#61"),  # or another comment on it
        ("group:tsmc-4821#60", "61"),  # by a comment's address too
        ("group:tsmc-4821#60", "#53"),
    ],
)
async def test_a_quote_from_the_same_place_is_written_with_the_post(reach, target, quote):
    text, _ = await group_chat.post_to_group(BOT, target, "this", None, "c", quote=quote)
    assert text.startswith("status: sent\n")
    assert reach.write.await_args.kwargs["quote_id"] == f"p-{quote.rpartition('#')[2]}"
    # Nobody's call to this bot: whatever was posted since, it is quoted.
    reach.moved_on.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "target, quote, place",
    [("group:tsmc-4821", 80, None), ("group:tsmc-4821#53", 62, "p-53"), ("group:tsmc-4821#60", 62, "p-53")],
)
@pytest.mark.parametrize("moved_on", [False, True])
async def test_the_bots_own_call_is_quoted_only_when_others_posted_since(
    reach, target, quote, place, moved_on
):
    """With nothing by others since, the call stands right above the answer
    already: no quote is written."""
    reach.moved_on.return_value = moved_on
    text, _ = await group_chat.post_to_group(BOT, target, "answer", None, "c", quote=str(quote))
    assert text.startswith("status: sent\n")
    assert reach.write.await_args.kwargs["quote_id"] == (f"p-{quote}" if moved_on else None)
    reach.moved_on.assert_awaited_once_with(POSTS[quote], "b-1", place)


@pytest.mark.asyncio
async def test_a_call_to_another_bot_is_always_quotable(reach):
    await group_chat.post_to_group(BOT, "group:tsmc-4821", "answer", None, "c", quote="81")
    assert reach.write.await_args.kwargs["quote_id"] == "p-81"
    reach.moved_on.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "target, quote, what, use",
    [
        # A message cannot quote a comment: the comments on its message can.
        ("group:tsmc-4821", 60, "a comment on #53", "group:tsmc-4821#53"),
        # A comment quotes only within its message's comments.
        ("group:tsmc-4821#53", 50, "not in the comments on #53", "group:tsmc-4821"),
        ("group:tsmc-4821#60", 50, "not in the comments on #53", "group:tsmc-4821"),
        ("group:tsmc-4821#53", 70, "a comment on #50", "group:tsmc-4821#50"),
    ],
)
async def test_a_quote_from_elsewhere_is_refused_naming_the_target_that_can(
    reach, target, quote, what, use
):
    got = await group_chat.post_to_group(BOT, target, "this", None, "c", quote=f"#{quote}")
    assert got == _failed(
        "invalid_request",
        f"#{quote} is {what}, so nothing was sent. To quote it, use target {use}.",
    )
    reach.write.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_quote_of_no_message_is_refused(reach):
    got = await group_chat.post_to_group(BOT, "group:tsmc-4821", "this", None, "c", quote="99")
    assert got == _no_message(99)
    reach.write.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "quote, line",
    [
        ("other-chat-1234#50", "other-chat-1234#50 is in another chat, so nothing was sent. "
         "quote takes a message of the chat you are sending to."),
        ("group:other-chat-1234#50", "other-chat-1234#50 is in another chat, so nothing was sent. "
         "quote takes a message of the chat you are sending to."),
        ("the margins one", '"the margins one" is no message id, so nothing was sent. '
         "Pass one such as tsmc-4821#12."),
    ],
)
async def test_a_quote_of_another_chat_or_of_no_id_sends_nothing(reach, quote, line):
    with patch("src.server.database.thread_handles.held_by", AsyncMock(return_value=False)):
        got = await group_chat.post_to_group(BOT, "group:tsmc-4821", "this", None, "c", quote=quote)
    assert got == _failed("invalid_request", line)
    reach.numbered.assert_not_awaited()
    reach.write.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("named", ["TSMC-4821", THREAD, "tsmc-old-1111"])
async def test_a_quote_may_name_the_chat_by_its_handle_its_id_or_a_handle_it_had(reach, named):
    with patch(
        "src.server.database.thread_handles.held_by",
        AsyncMock(side_effect=lambda h, t: h == "tsmc-old-1111" and t == THREAD),
    ):
        text, _ = await group_chat.post_to_group(
            BOT, "group:tsmc-4821", "this", None, "c", quote=f"{named}#50"
        )
    assert text.startswith("status: sent\n")
    assert reach.write.await_args.kwargs["quote_id"] == "p-50"


@pytest.mark.asyncio
@pytest.mark.parametrize("target, quote", [("group:tsmc-4821", 50), ("group:tsmc-4821#53", 61)])
async def test_a_quote_gone_by_the_write_names_the_quote(reach, target, quote):
    reach.write.side_effect = BotMayNotPost("quote_not_found")
    got, _ = await group_chat.post_to_group(BOT, target, "hi", None, "c", quote=str(quote))
    assert "#None" not in got and f"#{quote}" in got


NOT_IN_AN_APP = _failed(
    "invalid_request",
    "quote works in this conversation and in group chats, not in a messaging app, so nothing "
    "was sent. Send it without quote.",
)


@pytest.mark.asyncio
@pytest.mark.parametrize("groups", [False, True])
@pytest.mark.parametrize("role", ["analyst", "chief_of_staff"])
async def test_a_quote_to_a_messaging_app_sends_nothing(role, groups):
    tool = _send(gateway=True, role=role, groups=groups)
    with (
        patch.object(conv, "post_to_group", AsyncMock()) as post,
        patch.object(conv, "send", AsyncMock()) as app,
    ):
        got = await tool.coroutine(text="hi", config={}, target="slack:C123", quote="50")
    assert got == NOT_IN_AN_APP
    post.assert_not_awaited()
    app.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "gateway, role", [(False, "analyst"), (True, "analyst"), (True, "chief_of_staff")]
)
async def test_a_quote_with_no_target_is_one_of_this_conversation(gateway, role):
    tool = _send(gateway=gateway, role=role, groups=True)
    with (
        patch.object(conv, "post_to_group", AsyncMock()) as post,
        patch.object(conv, "post_here", AsyncMock(return_value=("sent", None))) as here,
    ):
        assert await tool.coroutine(text="hi", config={}, quote="#4") == ("sent", None)
    post.assert_not_awaited()
    assert here.await_args.kwargs["quote"] == "#4"


#: Each ``send_message`` a bot that answers in messages may get: (gateway,
#: role, seated), for here only, here or a group chat, and here or an app
#: from a workspace and from Home, seated or not.
SEND_VARIANTS = [
    (False, "analyst", False),
    (False, "analyst", True),
    (True, "analyst", False),
    (True, "analyst", True),
    (True, "chief_of_staff", False),
    (True, "chief_of_staff", True),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("gateway, role, seated", SEND_VARIANTS)
async def test_a_send_with_no_target_posts_in_the_bots_own_chat(gateway, role, seated):
    tool = _send(gateway=gateway, role=role, groups=seated)
    with (
        patch.object(conv, "post_to_group", AsyncMock()) as post,
        patch.object(conv, "send", AsyncMock()) as app,
        patch.object(conv, "post_here", AsyncMock(return_value=("sent", None))) as here,
    ):
        assert await tool.coroutine(text="hi", config={}, quote="#4") == ("sent", None)
    assert here.await_args.args[:2] == (CHAT, "hi")
    assert here.await_args.kwargs["quote"] == "#4"
    post.assert_not_awaited()
    app.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("gateway, role", [(False, "analyst"), (True, "analyst"), (True, "chief_of_staff")])
async def test_a_seated_bots_group_address_posts_in_the_group_chat(gateway, role):
    tool = _send(gateway=gateway, role=role, groups=True)
    with (
        patch.object(conv, "post_to_group", AsyncMock(return_value=("posted", None))) as post,
        patch.object(conv, "send", AsyncMock()) as app,
        patch.object(conv, "post_here", AsyncMock()) as here,
    ):
        got = await tool.coroutine(text="hi", config={}, target="group:tsmc-4821", quote="50")
    assert got == ("posted", None)
    assert post.await_args.args[:3] == (BOT, "group:tsmc-4821", "hi")
    assert post.await_args.kwargs["quote"] == "50"
    here.assert_not_awaited()
    app.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("role", ["analyst", "chief_of_staff"])
@pytest.mark.parametrize("seated", [False, True])
async def test_an_app_target_goes_to_the_gateway(role, seated):
    tool = _send(gateway=True, role=role, groups=seated)
    with (
        patch.object(conv, "post_to_group", AsyncMock()) as post,
        patch.object(conv, "send", AsyncMock(return_value=("sent", None))) as app,
        patch.object(conv, "post_here", AsyncMock()) as here,
    ):
        assert await tool.coroutine(text="hi", config={}, target="slack:C123") == ("sent", None)
    assert app.await_args.kwargs["target"] == "slack:C123"
    post.assert_not_awaited()
    here.assert_not_awaited()


#: The variants that take a target: all but here only.
TARGET_VARIANTS = [v for v in SEND_VARIANTS if v[0] or v[2]]


@pytest.mark.asyncio
@pytest.mark.parametrize("gateway, role, seated", TARGET_VARIANTS)
async def test_the_bots_own_handle_as_a_group_posts_nowhere(gateway, role, seated):
    """Its own chat's handle is in its message ids, and a group address of
    it names no group chat: refused before any lookup, in every variant."""
    tool = _send(gateway=gateway, role=role, groups=seated)
    with (
        patch.object(conv, "post_to_group", AsyncMock()) as post,
        patch.object(conv, "send", AsyncMock()) as app,
        patch.object(conv, "post_here", AsyncMock()) as here,
    ):
        got = await tool.coroutine(text="hi", config={}, target="group:ada-bots-1234")
    assert got == _failed(
        "invalid_request",
        '"ada-bots-1234" is this conversation, your LangAlpha DM with the user, not a group '
        "chat. Omit target to post here.",
    )
    post.assert_not_awaited()
    app.assert_not_awaited()
    here.assert_not_awaited()


@pytest.mark.parametrize("gateway, role, seated", SEND_VARIANTS)
def test_quote_is_an_optional_string_in_every_send(gateway, role, seated):
    quote = _schema(_send(gateway=gateway, role=role, groups=seated))["properties"]["quote"]
    assert quote["anyOf"] == [{"type": "string"}, {"type": "null"}]
    assert quote["default"] is None
    assert "such as tsmc-capex-4248#12, to show quoted above yours. Quote " in quote["description"]


# -- a post's files, and comments on a place in a file --------------------------


@pytest.mark.asyncio
async def test_a_post_carries_files_from_the_bots_workspace_and_lists_them(reach):
    reach.write.return_value = Posted(
        post=SimpleNamespace(post_id="p-57", number=57, files=[SimpleNamespace(
            file_id="f-1", name="q3.xlsx", mime_type="application/vnd.ms-excel", size=12,
        )]),
        created=True,
    )
    text, artifact = await group_chat.post_to_group(
        BOT, "group:tsmc-4821", "", [" out/q3.xlsx", "out/q3.xlsx "], "c"
    )
    assert text.endswith('\nfiles: "q3.xlsx"')
    # The bot's chat draws what it sent from the artifact, not the words.
    assert artifact["files"] == [
        {"file_id": "f-1", "name": "q3.xlsx", "mime_type": "application/vnd.ms-excel", "size": 12}
    ]
    assert reach.write.await_args.kwargs["files"] == ["out/q3.xlsx"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "why, code, line",
    [
        ("missing", "invalid_request",
         'There is no file you can send at "out/x.csv", so nothing was sent.'),
        ("too_large", "invalid_request",
         'With "out/x.csv" the files go past the limit of 20 MB each and 50 MB in all, so '
         'nothing was sent.'),
        ("unavailable", "unavailable",
         "Your files could not be read just now, so nothing was sent. Try again "
         "shortly, or send the text alone."),
    ],
)
async def test_a_file_that_cannot_go_sends_nothing_and_says_which(reach, why, code, line):
    from src.server.services.thread_posts.stored_files import NotRead

    reach.write.side_effect = NotRead("out/x.csv", why)
    got = await group_chat.post_to_group(BOT, "group:tsmc-4821", "hi", ["out/x.csv"], "c")
    assert got == _failed(code, line)


@pytest.mark.asyncio
async def test_files_from_another_workspace_are_refused():
    got, _ = await group_chat.post_to_group(
        BOT, "group:tsmc-4821", "hi", ["a.csv"], "c", files_workspace_id="w-2"
    )
    assert got.endswith("A group chat takes files from Home only, so nothing was sent. Put the "
                        "file in Home and omit workspace_id.")


# -- who gets which tool -------------------------------------------------------------


def _send(gateway: bool, role: str = "analyst", groups: bool = False):
    with patch.object(conv, "channel_gateway_configured", lambda: gateway):
        tools, _ = conv.build_conversation_tools(
            role, CHAT, computers=None, apps=True, group_bot=BOT if groups else None
        )
    return tools[0]


def _schema(tool) -> dict:
    return tool.tool_call_schema.model_json_schema()


@pytest.mark.parametrize("gateway, role", [(False, "analyst"), (True, "analyst"), (True, "chief_of_staff")])
def test_send_message_for_a_seated_bot_names_group_chats_and_quote(gateway, role):
    tool = _send(gateway=gateway, role=role, groups=True)
    props = _schema(tool)["properties"]
    target = props["target"]["description"]
    assert "`group:<handle>`" in target and "`#<number>` to comment" in target
    assert "`la message targets`" in target
    assert props["quote"]["description"]
    # Which group chats is the listing's to say: a seat covers ones the bot
    # was never called in, and it cannot tell that it is "in" those.
    assert "group chat `la message targets` lists" in tool.description
    if gateway:
        assert tool.description == conv.CONVERSATION_APPS_OR_GROUP_DESCRIPTION


@pytest.mark.parametrize("gateway, role", [(False, "analyst"), (True, "analyst"), (True, "chief_of_staff")])
def test_send_message_for_a_bot_outside_group_chats_quotes_only_its_conversation(gateway, role):
    props = _schema(_send(gateway=gateway, role=role, groups=False))["properties"]
    assert props["quote"]["description"]
    assert "group" not in str(props)


@pytest.mark.asyncio
@pytest.mark.parametrize("gateway", [False, True])
async def test_a_posts_request_key_is_its_call_joined_to_the_message_that_made_it(reach, gateway):
    """A provider may use one call id again in a later turn: keyed by the id
    alone, that turn's post would read as the earlier one's retry and never
    be written."""
    from langchain_core.messages import AIMessage

    from src.tools.agent_messages.tool import message_id_for

    made = AIMessage("", id="m-7", tool_calls=[{"name": "send_message", "args": {}, "id": "call-1"}])
    tool = _send(gateway=gateway, groups=True)
    await tool.ainvoke(
        {"type": "tool_call", "name": "send_message", "id": "call-1",
         "args": {"text": "hi", "target": "group:tsmc-4821", "quote": 50,
                  "state": {"messages": [made]}}},
        config={"configurable": {"run_id": "r-1"}},
    )
    assert reach.write.await_args.kwargs["request_key"] == message_id_for("m-7", "r-1", "call-1")
    assert reach.write.await_args.kwargs["quote_id"] == "p-50"
    # The model reads no state argument.
    assert "state" not in _schema(tool)["properties"]


@pytest.mark.asyncio
async def test_a_seated_bot_with_no_gateway_refuses_any_other_target():
    with patch.object(conv, "post_to_group", AsyncMock()) as post:
        here = _send(gateway=False, groups=True)
        got = await here.coroutine(text="hi", config={}, target="thread:tsmc-4821")
    assert got == _failed(
        "invalid_request",
        "A target here is a group chat's address, group:<handle>; omit it to post in this conversation.",
    )
    post.assert_not_awaited()


def _tool_list(
    *, gateway: bool, role: str, messages: bool, seated: bool, bot: GroupBot = BOT,
    chat: OwnChat = CHAT,
) -> list[dict]:
    """Every tool the server's part binds a bot's turn, as the model reads it."""
    build = ToolBuild(
        feature_enabled=lambda *a, **k: True, filesystem_backend=MagicMock(), role=role,
        own_data=True, thread_id="t-1", user_id="u-1", computers=None, tasks=MagicMock(),
        wakeups=True, sandbox=MagicMock(), workspace_id="w-1", on_signed_url=None,
        inputs=part.RuntimeInputs(
            own_chat=chat if messages else None, group_bot=bot if seated else None
        ),
    )
    with (
        patch.object(conv, "channel_gateway_configured", lambda: gateway),
        patch.object(mtools, "channel_gateway_configured", lambda: gateway),
    ):
        sets = part._tool_sets(build)
    return [
        {"set": s.name, "place": s.place, "name": t.name, "description": t.description,
         "schema": _schema(t)}
        for s in sets
        for t in s.tools
    ]


VARIANTS = [
    (gateway, role, messages)
    for gateway in (False, True)
    for role in ("analyst", "chief_of_staff")
    for messages in (True, False)
]


@pytest.mark.parametrize("gateway, role, messages", VARIANTS)
def test_a_seat_adds_a_group_target_and_quote_and_moves_nothing_else(gateway, role, messages):
    """A bot with no seat that counts has its tools as they were before group
    chats: the seated list names the same tools, with only ``send_message``'s
    group wording, its own and its ``quote``'s, on a bot that answers in
    messages."""
    plain = _tool_list(gateway=gateway, role=role, messages=messages, seated=False)
    seated = _tool_list(gateway=gateway, role=role, messages=messages, seated=True)
    assert all("group" not in str(t) for t in plain)
    # Only a bot that answers in messages quotes, in its own conversation.
    assert [t["name"] for t in plain if "quote" in t["schema"]["properties"]] == (
        ["send_message"] if messages else []
    )
    assert [t["name"] for t in seated] == [t["name"] for t in plain]
    for was, now in zip(plain, seated):
        if now["name"] == "send_message" and messages:
            assert "group:<handle>" in now["schema"]["properties"]["target"]["description"]
            assert "quote" in now["schema"]["properties"]
            continue
        # A one-answer bot gets no target to post with, whatever the gateway.
        assert now == was


@pytest.mark.parametrize("gateway, role, messages", VARIANTS)
def test_a_build_between_turns_binds_the_tools_a_turn_does(gateway, role, messages):
    """A compaction builds with the bot alone, no workspace or call: the
    tools it binds must read byte for byte as the turn's, or the prompt
    cache breaks."""
    turn = GroupBot("b-1", "u-alan", workspace_id="w-1", answers="p-1")
    between = _tool_list(
        gateway=gateway, role=role, messages=messages, seated=True,
        chat=OwnChat(CHAT.thread_id, CHAT.handle),
    )
    assert _tool_list(gateway=gateway, role=role, messages=messages, seated=True, bot=turn) == between


@pytest.mark.parametrize("gateway, role, messages", VARIANTS)
def test_a_bot_with_no_seat_keeps_its_send_message(gateway, role, messages):
    tools = {t["name"]: t for t in _tool_list(gateway=gateway, role=role, messages=messages, seated=False)}
    if not gateway:
        if messages:
            assert tools["send_message"]["description"] == conv.CONVERSATION_DESCRIPTION
            assert list(tools["send_message"]["schema"]["properties"]) == ["text", "quote", "final"]
        else:
            assert "send_message" not in tools
        return
    if messages:
        assert tools["send_message"]["schema"]["properties"]["target"]["description"] == (
            "An address from `la message targets`, to send to a messaging app instead. Omit "
            "it to post in this conversation. Address a channel or chat, never a thread: where "
            "the chat has threads, this conversation's messages to it go in its thread there "
            "(made on the first send), and the result says where each one landed."
        )
